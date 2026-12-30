// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Node maintenance and work accounting become visible in one short admission
//! section. Physical producers and undelivered responses share the work lease.
use super::*;
use crate::application::consensus::admission::{Access, Admission, RegistrationRefusal};
use crate::host_services::{ApplicationWork, ApplicationWorkGuard};
use cellule_logic::cell_group::CellHistory;
use std::sync::MutexGuard;

/// Only active callbacks retain entries. A response timeout cannot release the
/// cell while its physical invocation or result still retains node admission.
/// The slot count is fixed at controller start by `max_callbacks`.
pub(super) struct CallbackCells {
    slots: Mutex<Vec<Option<CellHistory>>>,
    /// An effect turn skipped native callback work because its cell or every
    /// slot was retained. A later release then wakes the effect scheduler.
    blocked: std::sync::atomic::AtomicBool,
    released: tokio::sync::Notify,
}

pub(super) struct CallbackCell {
    cells: Arc<CallbackCells>,
    cell: CellHistory,
}

impl CallbackCell {
    pub fn holds(&self, cells: &Arc<CallbackCells>, cell: &CellHistory) -> bool {
        Arc::ptr_eq(&self.cells, cells) && &self.cell == cell
    }
}

/// Why native callback work cannot be admitted for a cell now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Blocked {
    /// This cell already retains a callback.
    Cell,
    /// Every node slot is retained by other cells.
    Full,
}

impl CallbackCells {
    pub fn new(slots: usize) -> Self {
        Self {
            slots: Mutex::new(vec![None; slots]),
            blocked: std::sync::atomic::AtomicBool::new(false),
            released: tokio::sync::Notify::new(),
        }
    }

    #[cfg(test)]
    pub fn contains(&self, cell: &CellHistory) -> Result<bool, RuntimeError> {
        Ok(self
            .slots
            .lock()
            .map_err(|_| RuntimeError::Closed)?
            .iter()
            .any(|value| value.as_ref() == Some(cell)))
    }

    /// Why native callback work for `cell` cannot be admitted now, if it cannot.
    /// This is a scheduling hint only; admission still acquires a free slot
    /// atomically. The mark is set before the check, so a release that races
    /// it still wakes the scheduler, and a check that finds capacity clears it.
    pub fn blocked(&self, cell: &CellHistory) -> Result<Option<Blocked>, RuntimeError> {
        self.blocked
            .store(true, std::sync::atomic::Ordering::Release);
        let blocked = {
            let slots = self.slots.lock().map_err(|_| RuntimeError::Closed)?;
            if slots.iter().any(|value| value.as_ref() == Some(cell)) {
                Some(Blocked::Cell)
            } else if slots.iter().all(Option::is_some) {
                Some(Blocked::Full)
            } else {
                None
            }
        };
        if blocked.is_none() {
            self.blocked
                .store(false, std::sync::atomic::Ordering::Release);
        }
        Ok(blocked)
    }

    /// Consume a skipped turn's mark. True means the next turn need not wait
    /// for the effect interval.
    pub fn take_blocked(&self) -> bool {
        self.blocked
            .swap(false, std::sync::atomic::Ordering::AcqRel)
    }

    /// Completes after a callback releases its slot. A release with no waiter
    /// leaves one permit, so a release before this wait starts is not lost.
    pub async fn released(&self) {
        self.released.notified().await;
    }

    pub fn acquire(self: &Arc<Self>, cell: &CellHistory) -> Result<CallbackCell, RuntimeError> {
        let mut cells = self.slots.lock().map_err(|_| RuntimeError::Closed)?;
        // Acquire the bounded callback slots first. Fixed metadata never
        // grows with idle cells, failed admissions or duplicate discoveries.
        if cells.iter().any(|value| value.as_ref() == Some(cell)) {
            return Err(RuntimeError::Overloaded);
        }
        let slot = cells
            .iter_mut()
            .find(|value| value.is_none())
            .ok_or(RuntimeError::Overloaded)?;
        *slot = Some(cell.clone());
        Ok(CallbackCell {
            cells: self.clone(),
            cell: cell.clone(),
        })
    }
}

impl Drop for CallbackCell {
    fn drop(&mut self) {
        let mut cells = self.cells.slots.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(slot) = cells
            .iter_mut()
            .find(|value| value.as_ref() == Some(&self.cell))
        {
            *slot = None;
        }
        drop(cells);
        // Retention drops its byte permit before this cell, so the woken turn
        // observes both released. Waking is advisory; admission still decides.
        self.cells.released.notify_one();
    }
}

pub(super) struct Public {
    admission: Arc<Admission>,
    work: Arc<ApplicationWork>,
}

pub(super) struct Registration<'a> {
    // Serializes initial binding with standalone admissions. Never crosses an
    // await, filesystem operation or application callback.
    _configuration: MutexGuard<'a, ()>,
    _gate: Option<MutexGuard<'a, ()>>,
    pub work: Option<ApplicationWorkGuard>,
}

pub(super) struct Retention {
    pub _permit: crate::raft::budget::Permit,
    pub _work: Option<ApplicationWorkGuard>,
    pub _callback: Option<CallbackCell>,
    pub binding_turn: Option<CallbackCell>,
}

impl Shared {
    pub(super) fn registration(&self) -> Result<Registration<'_>, RuntimeError> {
        let configuration = self
            .admission_configuration
            .lock()
            .map_err(|_| RuntimeError::Closed)?;
        if self.closing.load(Ordering::Acquire) {
            return Err(RuntimeError::Closed);
        }
        let (gate, work) = match self.public.get() {
            Some(public) => {
                let gate = public
                    .admission
                    .registration_reason(Access::Application)
                    .map_err(|refusal| match refusal {
                        RegistrationRefusal::Closed => RuntimeError::Closed,
                        RegistrationRefusal::Maintenance => RuntimeError::NotReady,
                    })?;
                (Some(gate), Some(public.work.enter()))
            }
            None => (None, None),
        };
        Ok(Registration {
            _configuration: configuration,
            _gate: gate,
            work,
        })
    }

    pub(super) fn application_paused(&self) -> bool {
        self.public
            .get()
            .is_some_and(|public| public.admission.application_paused())
    }
}

impl CellGroupController {
    /// Conservative shutdown observation behind a successful terminal join and
    /// the sealed public barrier. An empty live queue is not a closure proof.
    /// Poison, an unbound owner, held responses, pending provisioning or any
    /// accepted physical application work make this proof unavailable.
    pub(crate) fn local_producers_quiesced(&self) -> bool {
        let shared = &self.handle.0;
        // The terminal result is installed only after the worker, transport,
        // archive, SQL and runtime owners have joined and their charges released.
        // A failed join, poisoned observation or still-running worker supplies
        // no proof, even if its queues happen to be empty at this instant.
        if !shared
            .terminal
            .lock()
            .is_ok_and(|terminal| terminal.as_ref().is_some_and(|result| result.is_ok()))
        {
            return false;
        }
        let Ok(_configuration) = shared.admission_configuration.lock() else {
            return false;
        };
        let Some(public) = shared.public.get() else {
            return false;
        };
        if !public.admission.is_draining()
            || public.admission.is_poisoned()
            || public.work.snapshot().pending_events != 0
            || shared.commands.usage().1 != 0
            || shared.binding_proofs.usage().1 != 0
            || shared.forwarded_binding_proofs.usage().1 != 0
            || shared.source_reads.usage().1 != 0
            || shared.forwarded_source_reads.usage().1 != 0
            || shared.callbacks.usage().1 != 0
            || shared.active_effects.load(Ordering::Acquire) != 0
            || !shared.groups.shutdown_states_valid()
        {
            return false;
        }
        let Ok(provisioning) = shared.provisioning.lock() else {
            return false;
        };
        provisioning.as_ref().is_none_or(|config| {
            config.preparations.usage().1 == 0 && config.waiters.usage().1 == 0
        })
    }

    /// Install the canonical SDK's node admission before exposing ingress. A
    /// different owner, or previously admitted untracked work, cannot be rebound.
    pub(crate) fn bind_public_admission(
        &self,
        admission: Arc<Admission>,
        work: Arc<ApplicationWork>,
    ) -> Result<(), CellGroupControllerError> {
        let shared = &self.handle.0;
        let _configuration = shared
            .admission_configuration
            .lock()
            .map_err(|_| CellGroupControllerError::Closed)?;
        if let Some(old) = shared.public.get() {
            return if Arc::ptr_eq(&old.admission, &admission) && Arc::ptr_eq(&old.work, &work) {
                Ok(())
            } else {
                Err(CellGroupControllerError::Invalid("public admission owner"))
            };
        }
        if shared.closing.load(Ordering::Acquire)
            || shared.commands.usage().1 != 0
            || shared.binding_proofs.usage().1 != 0
            || shared.forwarded_binding_proofs.usage().1 != 0
            || shared.source_reads.usage().1 != 0
            || shared.forwarded_source_reads.usage().1 != 0
            || shared.callbacks.usage().1 != 0
            || shared.active_effects.load(Ordering::Acquire) != 0
        {
            return Err(CellGroupControllerError::Invalid(
                "public admission already active/closed",
            ));
        }
        shared
            .public
            .set(Public { admission, work })
            .map_err(|_| CellGroupControllerError::Invalid("public admission already bound"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cellule_logic::consensus::{ClusterId, IncarnationId, NamespaceId};

    #[test]
    fn callback_cell_survives_waiter_drop_and_preserves_other_cell_progress() {
        let cell = CellHistory {
            cluster: ClusterId::new([1; 16]).unwrap(),
            namespace: NamespaceId::new([2; 16]).unwrap(),
            incarnation: IncarnationId::new([3; 16]).unwrap(),
            cell: cellule_logic::cell_group::CellId::new("first").unwrap(),
        };
        let mut other = cell.clone();
        other.cell = cellule_logic::cell_group::CellId::new("second").unwrap();
        let cells = Arc::new(CallbackCells::new(2));
        let budget = crate::raft::budget::Budget::new(1024, 2);
        let owner = Arc::new(Retention {
            _permit: budget.acquire(64).unwrap(),
            _work: None,
            _callback: Some(cells.acquire(&cell).unwrap()),
            binding_turn: None,
        });
        let physical = owner.clone();
        drop(owner);
        assert!(cells.acquire(&cell).is_err());
        let peer = Arc::new(Retention {
            _permit: budget.acquire(64).unwrap(),
            _work: None,
            _callback: Some(cells.acquire(&other).unwrap()),
            binding_turn: None,
        });
        assert!(cells.contains(&cell).unwrap());
        drop(physical);
        let returned = Arc::new(Retention {
            _permit: budget.acquire(64).unwrap(),
            _work: None,
            _callback: Some(cells.acquire(&cell).unwrap()),
            binding_turn: None,
        });
        drop((peer, returned));
        assert!(!cells.contains(&cell).unwrap());
        assert_eq!(budget.usage().1, 0);
    }

    #[test]
    fn binding_turn_survives_response_drop_and_binds_the_target_bank_and_cell() {
        let mut history = CellHistory {
            cluster: ClusterId::new([1; 16]).unwrap(),
            namespace: NamespaceId::new([2; 16]).unwrap(),
            incarnation: IncarnationId::new([3; 16]).unwrap(),
            cell: cellule_logic::cell_group::CellId::new("Counter:target").unwrap(),
        };
        let turns = Arc::new(CallbackCells::new(2));
        let callbacks = Arc::new(CallbackCells::new(2));
        let turn = turns.acquire(&history).unwrap();
        assert!(turn.holds(&turns, &history));
        assert!(!turn.holds(&callbacks, &history));
        let target = history.clone();
        history.cell = cellule_logic::cell_group::CellId::new("Counter:source").unwrap();
        assert!(!turn.holds(&turns, &history));
        let budget = crate::raft::budget::Budget::new(1024, 2);
        let physical = Arc::new(Retention {
            _permit: budget.acquire(64).unwrap(),
            _work: None,
            _callback: None,
            binding_turn: Some(turn),
        });
        let response = physical.clone();
        drop(response);
        assert!(turns.acquire(&target).is_err());
        let independent = turns.acquire(&history).unwrap();
        drop(physical);
        assert!(turns.acquire(&target).is_ok());
        assert!(independent.holds(&turns, &history));
    }

    #[test]
    fn configured_callback_slots_bound_distinct_cells() {
        let history = |name: &str| CellHistory {
            cluster: ClusterId::new([1; 16]).unwrap(),
            namespace: NamespaceId::new([2; 16]).unwrap(),
            incarnation: IncarnationId::new([3; 16]).unwrap(),
            cell: cellule_logic::cell_group::CellId::new(name).unwrap(),
        };
        let cells = Arc::new(CallbackCells::new(4));
        let mut held: Vec<_> = ["a", "b", "c", "d"]
            .into_iter()
            .map(|name| cells.acquire(&history(name)).unwrap())
            .collect();
        // Every configured slot is in use: a further cell refuses, and a
        // retained cell can never receive a second overlapping callback.
        assert_eq!(cells.blocked(&history("e")).unwrap(), Some(Blocked::Full));
        assert!(matches!(
            cells.acquire(&history("e")),
            Err(RuntimeError::Overloaded)
        ));
        drop(held.remove(1));
        assert!(matches!(
            cells.acquire(&history("a")),
            Err(RuntimeError::Overloaded)
        ));
        // A free slot admits a new cell but never a second callback for a
        // retained one.
        assert_eq!(cells.blocked(&history("e")).unwrap(), None);
        assert_eq!(cells.blocked(&history("a")).unwrap(), Some(Blocked::Cell));
        let reused = cells.acquire(&history("e")).unwrap();
        assert_eq!(cells.blocked(&history("f")).unwrap(), Some(Blocked::Full));
        // A retained cell reports its own callback even while every slot is held.
        assert_eq!(cells.blocked(&history("a")).unwrap(), Some(Blocked::Cell));
        assert!(cells.contains(&history("e")).unwrap());
        assert!(!cells.contains(&history("b")).unwrap());
        drop(reused);
        assert!(!cells.contains(&history("e")).unwrap());
        assert!(cells.contains(&history("a")).unwrap());
        drop(held);
        assert!(!cells.contains(&history("a")).unwrap());
    }

    #[test]
    fn released_slot_wakes_only_a_blocked_scheduler() {
        use futures_util::FutureExt;
        let history = |name: &str| CellHistory {
            cluster: ClusterId::new([1; 16]).unwrap(),
            namespace: NamespaceId::new([2; 16]).unwrap(),
            incarnation: IncarnationId::new([3; 16]).unwrap(),
            cell: cellule_logic::cell_group::CellId::new(name).unwrap(),
        };
        let cells = Arc::new(CallbackCells::new(1));
        // Capacity clears the mark, so a later release does not wake.
        assert_eq!(cells.blocked(&history("a")).unwrap(), None);
        let held = cells.acquire(&history("a")).unwrap();
        assert!(!cells.take_blocked());
        // A turn skips because every slot is held. The release that follows
        // completes a wait started after it and reports the skipped turn once.
        assert_eq!(cells.blocked(&history("b")).unwrap(), Some(Blocked::Full));
        drop(held);
        assert!(cells.released().now_or_never().is_some());
        assert!(cells.take_blocked());
        assert!(!cells.take_blocked());
        // One release leaves one permit; a second wait stays pending.
        assert!(cells.released().now_or_never().is_none());
        // A release without a skipped turn still consumes its notification
        // without reporting blocked work.
        drop(cells.acquire(&history("b")).unwrap());
        assert!(cells.released().now_or_never().is_some());
        assert!(!cells.take_blocked());
    }
}
