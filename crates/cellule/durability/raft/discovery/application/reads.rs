// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A queue, never a cache. Each resolver or bound server owns its own
//! queue. A read leaves the queue before its first authority operation.
use super::*;
use crate::bucket::CatalogPurpose;
use crate::raft::fleet_catalog::{
    Comparison, FleetCatalogError, FleetServiceAvailability, FleetServiceReadMode,
    FleetServiceStatus,
};
use cellule_logic::consensus::NodeId;
use futures_util::{
    future::{BoxFuture, Shared, WeakShared},
    FutureExt,
};
use parking_lot::Mutex;

#[derive(Clone, Copy, Eq, PartialEq)]
pub(super) enum Phase {
    Resolve,
    Confirm,
    Admit([u8; 32]),
}

impl Phase {
    fn purpose(self) -> CatalogPurpose {
        match self {
            Self::Resolve => CatalogPurpose::ClientResolve,
            Self::Confirm => CatalogPurpose::ClientConfirm,
            Self::Admit(_) => CatalogPurpose::ServerAdmit,
        }
    }
}

type Answer = Result<Option<FleetServiceStatus>, Arc<FleetCatalogError>>;
type Read = BoxFuture<'static, Answer>;

struct Pending {
    phase: Phase,
    future: WeakShared<Read>,
    admitted: usize,
}

#[derive(Default)]
struct Queue {
    pending: Vec<Pending>,
    revision: u64,
    epoch: u64,
    generation: u64,
}

const MAX_WAITERS: usize = 64;

impl Queue {
    // Never stack the instance timer on top of the shard timer for a
    // singleton. A partially filled cohort gets one bounded collection
    // interval. Once removed, no caller can join an in-flight observation.
    fn seal(
        &mut self,
        phase: Phase,
        epoch: u64,
        collect: bool,
    ) -> Result<Option<bool>, Arc<FleetCatalogError>> {
        if self.epoch != epoch {
            return Err(Arc::new(FleetCatalogError::Conflict));
        }
        let index = self
            .pending
            .iter()
            .position(|p| p.phase == phase)
            .ok_or_else(|| Arc::new(FleetCatalogError::Conflict))?;
        if collect && (2..MAX_WAITERS).contains(&self.pending[index].admitted) {
            return Ok(None);
        }
        Ok(Some(self.pending.swap_remove(index).admitted > 1))
    }
}

#[derive(Clone, Default)]
pub(super) struct Reads(Arc<Mutex<Queue>>);

impl Reads {
    fn enqueue(
        &self,
        phase: Phase,
        catalog: &FleetCatalog,
        node: NodeId,
        generation: u64,
    ) -> Result<(u64, Shared<Read>), FleetServiceDialError> {
        let mut queue = self.0.lock();
        if generation < queue.generation {
            return Err(FleetServiceDialError::Superseded);
        }
        if generation != queue.generation {
            queue.generation = generation;
            queue.epoch = queue.epoch.wrapping_add(1);
            queue.pending.clear();
        }
        let epoch = queue.epoch;
        queue.pending.retain(|p| p.future.upgrade().is_some());
        if let Some(entry) = queue.pending.iter_mut().find(|p| p.phase == phase) {
            if let Some(future) = entry.future.upgrade() {
                if entry.admitted >= MAX_WAITERS {
                    return Err(FleetServiceDialError::Overloaded);
                }
                entry.admitted += 1;
                return Ok((epoch, future));
            }
        }
        if queue.pending.len() >= 32 {
            return Err(FleetServiceDialError::Overloaded);
        }
        let reader = catalog.owned_client(catalog.service_domain());
        let state = self.clone();
        let read = async move {
            tokio::task::yield_now().await;
            let sealed = state.0.lock().seal(phase, epoch, true)?;
            let grouped = match sealed {
                Some(grouped) => grouped,
                None => {
                    asyncrt::sleep(Duration::from_millis(1)).await;
                    state
                        .0
                        .lock()
                        .seal(phase, epoch, false)?
                        .ok_or_else(|| Arc::new(FleetCatalogError::Conflict))?
                }
            };
            let result = phase
                .purpose()
                .during(async {
                    // A hot endpoint already has a cohort. Issue its fresh
                    // check now. Only singletons collect across endpoints.
                    if reader.service_read_status().mode == FleetServiceReadMode::Granted {
                        reader
                            .granted_application_status(node, LIMIT, generation, phase.purpose())
                            .await
                    } else if grouped {
                        reader.grouped_service_status(node, LIMIT).await
                    } else {
                        reader
                            .shared_service_status(node, LIMIT, phase.purpose(), generation)
                            .await
                    }
                })
                .await
                .map_err(Arc::new);
            let mut q = state.0.lock();
            if epoch != q.epoch {
                return Err(Arc::new(FleetCatalogError::Conflict));
            }
            match &result {
                Ok(Some(status)) if status.endpoint.revision >= q.revision => {
                    q.revision = status.endpoint.revision;
                }
                Ok(Some(_)) => return Err(Arc::new(FleetCatalogError::Conflict)),
                Ok(None) | Err(_) => {
                    q.epoch = q.epoch.wrapping_add(1);
                    q.pending.clear();
                }
            }
            result
        }
        .boxed()
        .shared();
        // A weak reference cannot keep a cancelled read or its timer alive.
        queue.pending.push(Pending {
            phase,
            admitted: 1,
            future: read.downgrade().ok_or(FleetServiceDialError::Overloaded)?,
        });
        Ok((epoch, read))
    }
}

pub(super) async fn status(
    reads: Option<&Reads>,
    phase: Phase,
    catalog: &FleetCatalog,
    node: NodeId,
    timeout: Duration,
) -> Result<Option<FleetServiceStatus>, FleetServiceDialError> {
    let direct = || async {
        phase
            .purpose()
            .during(catalog.service_status(node, timeout))
            .await
            .map_err(FleetServiceDialError::from)
    };
    let Some(reads) = reads else {
        return direct().await;
    };
    let policy = catalog.service_read_status();
    if policy.mode == FleetServiceReadMode::Direct {
        return direct().await;
    }
    let proposed = shared(reads, phase, catalog, node, policy.generation).await;
    if matches!(
        policy.mode,
        FleetServiceReadMode::Configured | FleetServiceReadMode::Granted
    ) {
        if catalog.service_read_status().generation != policy.generation {
            return Err(FleetServiceDialError::Superseded);
        }
        return proposed;
    }
    // Shadowing cannot authorize an assignment. Always perform a later,
    // independent check inside this caller's original handshake budget.
    let mut current = direct().await;
    let comparison = match (&proposed, &mut current) {
        (Ok(None), Ok(None)) => Comparison::Match,
        (Ok(Some(before)), Ok(Some(after))) => compare(before, after),
        (Ok(_), Ok(_)) => Comparison::Disagreement,
        _ => Comparison::Failed,
    };
    if !catalog.finish_shadow_read(policy.generation, comparison) {
        return Err(current
            .err()
            .or_else(|| proposed.err())
            .unwrap_or(FleetServiceDialError::Superseded));
    }
    current
}

// Unrelated head changes and ordinary renewal can occur between the two
// observations. Neither a changed binding nor an older proof is equivalent.
fn compare(before: &FleetServiceStatus, after: &mut FleetServiceStatus) -> Comparison {
    if !successor(&before.endpoint, &after.endpoint) {
        return Comparison::Disagreement;
    }
    use FleetServiceAvailability::Live;
    match (before.availability, after.availability) {
        (
            Live {
                sequence: a,
                expires_at_ms: old,
            },
            Live {
                sequence: b,
                expires_at_ms: new,
            },
        ) => {
            let (Some(first), Some(second)) = (before.deadline, after.deadline) else {
                return Comparison::Failed;
            };
            if !((a == b && old == new) || (a < b && old < new)) {
                return Comparison::Disagreement;
            }
            after.deadline = Some(first.min(second));
            after.wall_end = before.wall_end.min(after.wall_end);
            if after.live_deadline().is_none() {
                return Comparison::Failed;
            }
            Comparison::Match
        }
        (a, b) if a == b => Comparison::Match,
        _ => Comparison::Disagreement,
    }
}

async fn shared(
    reads: &Reads,
    phase: Phase,
    catalog: &FleetCatalog,
    node: NodeId,
    generation: u64,
) -> Result<Option<FleetServiceStatus>, FleetServiceDialError> {
    // Each waiter is already inside its own absolute handshake deadline.
    let (epoch, read) = reads.enqueue(phase, catalog, node, generation)?;
    let result = read.await.map_err(|error| match *error {
        FleetCatalogError::Conflict => FleetServiceDialError::Unauthorized,
        FleetCatalogError::Overloaded => FleetServiceDialError::Overloaded,
        _ => FleetServiceDialError::SharedAuthority(error),
    })?;
    if let Some(status) = &result {
        if status.deadline.is_some() && status.live_deadline().is_none() {
            return Err(FleetServiceDialError::Expired);
        }
        let current = reads.0.lock();
        if epoch != current.epoch || status.endpoint.revision < current.revision {
            return Err(FleetServiceDialError::Superseded);
        }
    }
    Ok(result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn singleton_and_full_groups_seal_without_an_instance_timer() {
        let future: Shared<Read> = async { Ok(None) }.boxed().shared();
        let mut queue = Queue::default();
        for (phase, admitted) in [
            (Phase::Resolve, 1),
            (Phase::Confirm, 2),
            (Phase::Admit([1; 32]), MAX_WAITERS),
        ] {
            queue.pending.push(Pending {
                phase,
                admitted,
                future: future.downgrade().unwrap(),
            });
        }
        assert_eq!(queue.seal(Phase::Resolve, 0, true).unwrap(), Some(false));
        assert!(queue.seal(Phase::Resolve, 0, false).is_err());
        assert_eq!(
            queue.seal(Phase::Admit([1; 32]), 0, true).unwrap(),
            Some(true)
        );
        assert_eq!(queue.seal(Phase::Confirm, 0, true).unwrap(), None);
        assert!(queue.seal(Phase::Confirm, 1, false).is_err());
        assert_eq!(queue.seal(Phase::Confirm, 0, false).unwrap(), Some(true));
        assert!(queue.pending.is_empty());
    }
}
