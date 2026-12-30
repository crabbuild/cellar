// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! When a node looks after the wake entries of a cell.
//!
//! A new alarm leaves the entry of the one before it behind, and an alarm that
//! an older entry finds has none of its own yet. Neither is urgent, and a busy
//! cell installs an alarm with almost every event. The work therefore waits
//! for a quiet moment, and then covers every alarm up to the newest at once.
use cellule_logic::wake::AlarmSnapshot;
use std::collections::hash_map::{Entry, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{oneshot, Notify};

/// How long the newest alarm has to stand first. A scan reads an owner record
/// for each due entry that waits here, so this also bounds the scan's work.
const QUIET_MS: u64 = 1_000;

/// How long a cell whose alarm keeps changing can put the work off.
const LONGEST_MS: u64 = 10_000;

/// When failed work runs again. Until then the cell may have to stay in memory.
const RETRY_MS: u64 = 60_000;

struct Observed {
    alarm: AlarmSnapshot,
    due_ms: u64,
    /// No later alarm moves the work beyond this.
    latest_ms: u64,
    /// The alarm was reported since the last run began. That run may have come
    /// too early, such as before the runtime that reports it had started.
    again: bool,
    /// Tells the waiting maintenance that its work is due earlier.
    hurry: Arc<Notify>,
    /// Evictions that wait for the next run to end.
    evictions: Vec<oneshot::Sender<()>>,
    /// The newest epoch in which the node gave the cell up meanwhile.
    given_up: Option<u64>,
}

/// The newest alarm of each cell that has maintenance ahead or under way.
#[derive(Default)]
pub(crate) struct Schedule(Mutex<HashMap<String, Observed>>);

impl Schedule {
    /// Note a cell's alarm. The first one returns the maintenance to run, and
    /// those that follow join it.
    pub(crate) fn observe(
        self: &Arc<Self>,
        cell: &str,
        alarm: AlarmSnapshot,
        now_ms: u64,
    ) -> Option<Maintenance> {
        // Without a source there is no proof that could retire anything.
        alarm.source()?;
        let due_ms = now_ms.saturating_add(QUIET_MS);
        match self.0.lock().unwrap().entry(cell.to_string()) {
            Entry::Occupied(mut observed) => {
                let observed = observed.get_mut();
                if alarm.is_later_than(observed.alarm) {
                    let due_ms = due_ms.min(observed.latest_ms);
                    if due_ms < observed.due_ms {
                        // The last run failed, and its maintenance waits longer.
                        observed.hurry.notify_one();
                    }
                    observed.alarm = alarm;
                    observed.due_ms = due_ms;
                } else if alarm.same_installation(observed.alarm) {
                    observed.again = true;
                }
                None
            }
            Entry::Vacant(place) => {
                let hurry = Arc::new(Notify::new());
                place.insert(Observed {
                    alarm,
                    due_ms,
                    latest_ms: now_ms.saturating_add(LONGEST_MS),
                    again: false,
                    hurry: hurry.clone(),
                    evictions: Vec::new(),
                    given_up: None,
                });
                Some(Maintenance {
                    schedule: self.clone(),
                    cell: Some(cell.to_string()),
                    begun: None,
                    hurry,
                    given_up: None,
                })
            }
        }
    }

    /// Start the work that a cell has ahead now. The receiver resolves, without
    /// a value, when that work or the one under way has ended.
    pub(crate) fn hurry(&self, cell: &str) -> Option<oneshot::Receiver<()>> {
        let mut cells = self.0.lock().unwrap();
        let observed = cells.get_mut(cell)?;
        let (eviction, ended) = oneshot::channel();
        observed.evictions.push(eviction);
        observed.due_ms = 0;
        observed.hurry.notify_one();
        Some(ended)
    }

    /// Note that the node gave the cell up in `epoch`. No other run of that
    /// epoch then begins. False if the cell has no maintenance.
    pub(crate) fn give_up(&self, cell: &str, epoch: u64) -> bool {
        let mut cells = self.0.lock().unwrap();
        let Some(observed) = cells.get_mut(cell) else {
            return false;
        };
        observed.given_up = observed.given_up.max(Some(epoch));
        observed.hurry.notify_one();
        true
    }
}

#[derive(Debug, PartialEq)]
enum Step {
    Wait(u64),
    Run(AlarmSnapshot),
    End,
}

/// The maintenance of one cell. It holds the cell's place in the schedule until
/// it ends or its task is cancelled.
pub(crate) struct Maintenance {
    schedule: Arc<Schedule>,
    cell: Option<String>,
    /// The alarm of the run that the owner was last told to do.
    begun: Option<AlarmSnapshot>,
    hurry: Arc<Notify>,
    /// Once `next` has returned None: the epoch that the node gave up before.
    pub(crate) given_up: Option<u64>,
}

impl Maintenance {
    /// Wait for the next alarm to look after. None once the cell has had no
    /// other since the last one.
    pub(crate) async fn next(&mut self) -> Option<AlarmSnapshot> {
        loop {
            match self.step(crate::asyncrt::mono_ms()) {
                Step::Wait(ms) => {
                    let wait = Duration::from_millis(ms);
                    let _ = crate::asyncrt::timeout(wait, self.hurry.notified()).await;
                }
                Step::Run(alarm) => return Some(alarm),
                Step::End => return None,
            }
        }
    }

    /// Have the run that just failed again later, unless the alarm changes.
    pub(crate) fn retry(&mut self) {
        self.retry_from(crate::asyncrt::mono_ms());
    }

    fn retry_from(&mut self, now_ms: u64) {
        let mut cells = self.schedule.0.lock().unwrap();
        let observed = self.cell.as_ref().and_then(|cell| cells.get_mut(cell));
        if let Some((observed, begun)) = observed.zip(self.begun.take()) {
            observed.evictions.clear();
            if begun.same_installation(observed.alarm) {
                observed.due_ms = now_ms.saturating_add(RETRY_MS);
                observed.latest_ms = observed.due_ms;
            }
        }
    }

    fn step(&mut self, now_ms: u64) -> Step {
        let mut cells = self.schedule.0.lock().unwrap();
        let Some(observed) = self.cell.as_ref().and_then(|cell| cells.get_mut(cell)) else {
            return Step::End;
        };
        let alarm = observed.alarm;
        let mut ends = observed.given_up >= alarm.source().map(|source| source.id.epoch);
        if let Some(begun) = self.begun.take() {
            observed.evictions.clear();
            if begun.same_installation(alarm) {
                ends |= !observed.again;
                observed.due_ms = now_ms.saturating_add(QUIET_MS);
            }
        }
        if ends {
            // Under the same lock as the check: an alarm observed from here on
            // starts a maintenance of its own.
            self.given_up = observed.given_up;
            cells.remove(&self.cell.take().expect("the cell was found by its name"));
            return Step::End;
        }
        if now_ms < observed.due_ms {
            return Step::Wait(observed.due_ms - now_ms);
        }
        observed.latest_ms = now_ms.saturating_add(LONGEST_MS);
        observed.again = false;
        self.begun = Some(alarm);
        Step::Run(alarm)
    }
}

impl Drop for Maintenance {
    fn drop(&mut self) {
        if let Some(cell) = self.cell.take() {
            self.schedule.0.lock().unwrap().remove(&cell);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cellule_logic::wake::{AlarmSource, PublicationId};
    use oneshot::error::TryRecvError;

    const CELL: &str = "Order:a";

    fn alarm(sequence: u64) -> AlarmSnapshot {
        AlarmSnapshot::committed(
            Some(60_000),
            AlarmSource {
                id: PublicationId { epoch: 1, sequence },
                position: sequence,
            },
        )
    }

    #[test]
    fn a_burst_of_alarms_is_maintained_once_when_it_is_over() {
        let schedule = Arc::new(Schedule::default());
        let mut maintenance = schedule.observe(CELL, alarm(1), 0).unwrap();
        assert!(schedule.observe(CELL, alarm(3), 700).is_none());
        // Reports of one alarm can overtake each other.
        assert!(schedule.observe(CELL, alarm(2), 900).is_none());
        assert_eq!(maintenance.step(1_000), Step::Wait(700));
        assert_eq!(maintenance.step(1_700), Step::Run(alarm(3)));
        assert_eq!(maintenance.step(1_750), Step::End);
        assert!(schedule.observe(CELL, alarm(4), 1_800).is_some());
    }

    #[test]
    fn a_cell_that_never_rests_is_maintained_every_ten_seconds() {
        let schedule = Arc::new(Schedule::default());
        let mut maintenance = schedule.observe(CELL, alarm(1), 0).unwrap();
        let mut runs = Vec::new();
        for now_ms in (0..=30_000).step_by(100) {
            schedule.observe(CELL, alarm(2 + now_ms), now_ms);
            if matches!(maintenance.step(now_ms), Step::Run(_)) {
                runs.push(now_ms);
            }
        }
        assert_eq!(runs, [10_000, 20_000, 30_000]);
    }

    #[test]
    fn an_eviction_waits_for_one_run_and_no_longer() {
        let schedule = Arc::new(Schedule::default());
        assert!(schedule.hurry(CELL).is_none());
        let mut maintenance = schedule.observe(CELL, alarm(1), 0).unwrap();
        assert_eq!(maintenance.step(10), Step::Wait(990));
        let mut waiting = schedule.hurry(CELL).unwrap();
        assert_eq!(maintenance.step(20), Step::Run(alarm(1)));
        // A second one can join while the run is under way.
        let mut late = schedule.hurry(CELL).unwrap();
        assert_eq!(waiting.try_recv(), Err(TryRecvError::Empty));
        maintenance.retry_from(30);
        assert_eq!(waiting.try_recv(), Err(TryRecvError::Closed));
        assert_eq!(late.try_recv(), Err(TryRecvError::Closed));
        // Failed work runs again later, at once for the next eviction, and
        // soon for a new alarm.
        assert_eq!(maintenance.step(40), Step::Wait(RETRY_MS - 10));
        let mut again = schedule.hurry(CELL).unwrap();
        assert_eq!(maintenance.step(50), Step::Run(alarm(1)));
        assert!(schedule.observe(CELL, alarm(2), 60).is_none());
        assert_eq!(maintenance.step(70), Step::Wait(QUIET_MS - 10));
        assert_eq!(again.try_recv(), Err(TryRecvError::Closed));
    }

    #[test]
    fn an_alarm_reported_during_its_run_is_looked_after_once_more() {
        let schedule = Arc::new(Schedule::default());
        let mut maintenance = schedule.observe(CELL, alarm(1), 0).unwrap();
        // A report before the run is one that the run looks after.
        assert!(schedule.observe(CELL, alarm(1), 900).is_none());
        assert_eq!(maintenance.step(1_000), Step::Run(alarm(1)));
        assert!(schedule.observe(CELL, alarm(1), 1_010).is_none());
        assert_eq!(maintenance.step(1_020), Step::Wait(QUIET_MS));
        assert_eq!(maintenance.step(2_020), Step::Run(alarm(1)));
        // The report that follows a failed run does not bring the next forward.
        assert!(schedule.observe(CELL, alarm(1), 2_030).is_none());
        maintenance.retry_from(2_040);
        assert_eq!(maintenance.step(2_050), Step::Wait(RETRY_MS - 10));
        assert_eq!(maintenance.step(62_040), Step::Run(alarm(1)));
        assert_eq!(maintenance.step(62_050), Step::End);
    }

    #[test]
    fn a_writer_that_is_given_up_has_no_other_run() {
        let schedule = Arc::new(Schedule::default());
        assert!(!schedule.give_up(CELL, 1), "nothing is under way");
        let mut waiting = schedule.observe(CELL, alarm(1), 0).unwrap();
        assert!(schedule.give_up(CELL, 1));
        assert_eq!(waiting.step(10), Step::End);
        assert_eq!(waiting.given_up, Some(1));
        // A run under way goes on, but not for the alarms that follow it.
        let mut running = schedule.observe(CELL, alarm(2), 20).unwrap();
        assert_eq!(running.step(1_020), Step::Run(alarm(2)));
        assert!(schedule.observe(CELL, alarm(3), 1_030).is_none());
        assert!(schedule.give_up(CELL, 1));
        assert_eq!(running.step(1_040), Step::End);
        assert_eq!(running.given_up, Some(1));
        // Late news of an earlier writer ends nothing.
        let mut later = schedule.observe(CELL, alarm(4), 1_050).unwrap();
        assert!(schedule.give_up(CELL, 0));
        assert_eq!(later.step(2_050), Step::Run(alarm(4)));
        assert_eq!(later.step(2_060), Step::End);
        assert_eq!(later.given_up, Some(0));
    }

    #[tokio::test]
    async fn a_new_alarm_ends_the_long_wait_after_a_failed_run() -> anyhow::Result<()> {
        let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let result = domain
            .run(async {
                let schedule = Arc::new(Schedule::default());
                let mut maintenance = schedule.observe(CELL, alarm(1), 0).unwrap();
                assert_eq!(maintenance.next().await, Some(alarm(1)));
                maintenance.retry();
                let mut next = std::pin::pin!(maintenance.next());
                let wait = crate::asyncrt::timeout(Duration::from_millis(1), next.as_mut());
                assert!(wait.await.is_err(), "failed work ran again at once");
                let now_ms = crate::asyncrt::mono_ms();
                assert!(schedule.observe(CELL, alarm(2), now_ms).is_none());
                let run = crate::asyncrt::timeout(Duration::from_secs(20), next).await?;
                assert_eq!(run, Some(alarm(2)));
                Ok::<_, anyhow::Error>(())
            })
            .await;
        domain.shutdown().await;
        result?
    }

    #[test]
    fn a_cancelled_maintenance_leaves_its_place_to_the_next_alarm() {
        let schedule = Arc::new(Schedule::default());
        let maintenance = schedule.observe(CELL, alarm(1), 0).unwrap();
        assert!(schedule.observe("Order:b", alarm(1), 0).is_some());
        assert!(schedule.observe(CELL, alarm(2), 0).is_none());
        let mut waiting = schedule.hurry(CELL).unwrap();
        drop(maintenance);
        assert_eq!(waiting.try_recv(), Err(TryRecvError::Closed));
        assert!(schedule.observe(CELL, alarm(3), 0).is_some());
        assert!(schedule
            .observe(CELL, AlarmSnapshot::without_wake(Some(60_000)), 0)
            .is_none());
    }
}
