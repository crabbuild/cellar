// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Background upkeep of the open follower journals.
//!
//! An append replies after one sync. The rest happens here: the rows of a full
//! file move to a batch, a spent file is blanked before its next turn, and the
//! last end is published after a pause or before a planned stop.
//!
//! No append depends on this task. One that finds its upkeep unfinished takes
//! the leader's upkeep lock and does that work itself. Once the task stops,
//! each append also publishes its own end. A stopped task or a failed job
//! therefore costs latency, but no durability.

use super::{
    follower_journal::{Journal, Refill},
    mono_ms, mono_us, FollowerStore,
};
use crate::ltx_repl::{StopToken, TaskGroup};
use anyhow::ensure;
use futures_util::{stream::FuturesUnordered, StreamExt as _};
use std::collections::BTreeSet;
use std::sync::{atomic::Ordering, Arc};
use tokio::sync::OwnedMutexGuard;
use tracing::warn;

#[cfg(test)]
#[path = "follower_upkeep_tests.rs"]
mod tests;

/// An append carries the end of the one before it. After this pause the last
/// one gets a sync of its own.
const PAUSE_MS: u64 = 10;

/// Start the task that serves every journal of this store.
pub(super) fn spawn(store: Arc<FollowerStore>, stop: StopToken, tasks: &TaskGroup) {
    tasks.spawn_owned("follower_journal_upkeep", async move {
        let mut jobs = FuturesUnordered::new();
        let mut busy = BTreeSet::new();
        loop {
            let (due, next_ms) = store.due_upkeep(mono_ms(), &busy);
            for leader in due {
                busy.insert(leader.clone());
                jobs.push(keep_up(store.clone(), stop.clone(), leader));
            }
            let pause = async {
                match next_ms {
                    Some(next_ms) => crate::asyncrt::sleep_until(next_ms).await,
                    None => std::future::pending().await,
                }
            };
            crate::asyncrt::select_biased! {
                "a stop signal that ties other work prevents another upkeep job";
                _ = stop.stopped() => break,
                Some((leader, admitted)) = jobs.next(), if !jobs.is_empty() => {
                    busy.remove(&leader);
                    // A closed domain takes no more work.
                    if !admitted {
                        break;
                    }
                },
                _ = store.upkeep_due.notified() => {},
                _ = pause => {},
            }
        }
        // An append that this comes too late for has its end published below.
        store.upkeep_stopped.store(true, Ordering::SeqCst);
        while jobs.next().await.is_some() {}
        finish(&store).await;
    });
}

/// Publish every end that waits for a pause, because no more upkeep follows.
async fn finish(store: &Arc<FollowerStore>) {
    for leader in store.unpublished() {
        let held = store.settle(&leader).await;
        let store = store.clone();
        let publish = move || {
            let _held = held;
            if let Err(error) = store.publish_end(&leader) {
                warn!(leader, %error, "the last follower journal end stays unpublished");
            }
        };
        let Ok(job) = crate::asyncrt::try_blocking(publish) else {
            return;
        };
        let _ = job.await;
    }
}

/// Run one job, unless the task has to end. Work that began always finishes.
async fn keep_up(store: Arc<FollowerStore>, stop: StopToken, leader: String) -> (String, bool) {
    let held = crate::asyncrt::select_biased! {
        "a stop signal that ties the upkeep lock prevents another job";
        _ = stop.stopped() => return (leader, false),
        held = store.settle(&leader) => held,
    };
    let job = {
        let (store, leader) = (store.clone(), leader.clone());
        // The lock stays with the work, also when nobody waits for it any more.
        move || {
            let _held = held;
            store.keep_up(&leader);
        }
    };
    let Ok(job) = crate::asyncrt::try_blocking(job) else {
        return (leader, false);
    };
    if let Err(error) = job.await {
        warn!(leader, %error, "follower journal upkeep stopped with an error");
        store.require_checkpoint(&leader);
    }
    (leader, true)
}

impl Journal {
    /// A journal that ends early never pays for a second file.
    fn wants_spare(&self) -> bool {
        !self.spare && self.cursor.is_half_full()
    }

    /// When upkeep has something to do, in monotonic milliseconds.
    pub(super) fn due_ms(&self) -> Option<u64> {
        if self.checkpoint_pending() {
            return None;
        }
        // During a burst, retire and refill together at half capacity. A
        // pause still checkpoints the spent file and publishes the last end.
        if self.wants_spare() {
            return Some(0);
        }
        self.unpublished_ms.map(|last| last + PAUSE_MS)
    }
}

impl FollowerStore {
    /// Wait until no upkeep changes the files of this leader, and keep it away.
    /// Take the leader guard first. Whatever replaces state.json or a batch, or
    /// removes a journal, needs both.
    pub(super) async fn settle(&self, leader: &str) -> OwnedMutexGuard<()> {
        let lock = {
            let mut locks = self.upkeep_locks.lock().unwrap();
            locks.entry(leader.to_owned()).or_default().clone()
        };
        lock.lock_owned().await
    }

    /// Move the rows of a full file to a batch, and let recovery start at the
    /// other one. The caller holds the upkeep lock, but appends may continue.
    pub(super) fn retire(&self, leader: &str) -> anyhow::Result<Option<Refill>> {
        let started = mono_us();
        let found = {
            let journals = self.journals.lock().unwrap();
            let journal = journals.get(leader);
            journal.and_then(|journal| Some((journal.retired.clone()?, journal.cursor.clone())))
        };
        let Some((retired, active)) = found else {
            return Ok(None);
        };
        let (entries, refill) = self.reread(leader, &retired)?;
        // An earlier attempt may have replaced state.json before it failed.
        self.check_authority(leader, Some(&retired), &active)?;
        self.publish_rows(leader, retired.state, entries, Some(active.start))?;
        if let Some(journal) = self.journals.lock().unwrap().get_mut(leader) {
            journal.retired = None;
        }
        self.latency
            .retire
            .record(mono_us().saturating_sub(started));
        Ok(Some(refill))
    }

    /// Blank the other file for its next turn, then mark it as ready. The caller
    /// holds the upkeep lock and has retired that file, so no recovery needs its
    /// rows any more.
    pub(super) fn prepare_spare(&self, leader: &str, refill: Option<Refill>) -> anyhow::Result<()> {
        let started = mono_us();
        let active = {
            let journals = self.journals.lock().unwrap();
            match journals.get(leader) {
                Some(journal) if !journal.spare => {
                    ensure!(journal.retired.is_none(), "live follower journal rows");
                    journal.cursor.clone()
                }
                _ => return Ok(()),
            }
        };
        self.check_authority(leader, None, &active)?;
        self.blank_journal(leader, 1 - active.start.file, refill)?;
        self.write_ready(leader, &active)?;
        if let Some(journal) = self.journals.lock().unwrap().get_mut(leader) {
            journal.spare = true;
        }
        self.latency
            .refill
            .record(mono_us().saturating_sub(started));
        Ok(())
    }

    /// Publish the last end. An append can overlap this, since it writes the
    /// same bytes to the same block. The caller holds the upkeep lock.
    pub(super) fn publish_end(&self, leader: &str) -> anyhow::Result<()> {
        let started = mono_us();
        let found = {
            let journals = self.journals.lock().unwrap();
            let journal = journals.get(leader);
            journal
                .filter(|journal| journal.unpublished_ms.is_some())
                .map(|journal| (journal.cursor.clone(), journal.retired.clone()))
        };
        let Some((cursor, retired)) = found else {
            return Ok(());
        };
        self.check_authority(leader, retired.as_ref(), &cursor)?;
        self.write_end(leader, &cursor)?;
        if let Some(journal) = self.journals.lock().unwrap().get_mut(leader) {
            if journal.cursor.chain == cursor.chain {
                journal.unpublished_ms = None;
            }
        }
        self.latency
            .last_end
            .record(mono_us().saturating_sub(started));
        Ok(())
    }

    /// After the last upkeep, publish the end of an append before its reply. A
    /// node can still serve appends from open streams while it stops.
    pub(super) async fn publish_late_end(
        &self,
        leader: &str,
        settled: Option<OwnedMutexGuard<()>>,
    ) -> anyhow::Result<()> {
        if !self.upkeep_stopped.load(Ordering::SeqCst) {
            return Ok(());
        }
        let _settled = match settled {
            Some(settled) => settled,
            None => self.settle(leader).await,
        };
        crate::asyncrt::blocking_region(|| self.publish_end(leader))
    }

    fn unpublished(&self) -> Vec<String> {
        let journals = self.journals.lock().unwrap();
        let journals = journals.iter();
        let unpublished = journals.filter(|(_, journal)| journal.unpublished_ms.is_some());
        unpublished.map(|(leader, _)| leader.clone()).collect()
    }

    /// The journals with upkeep to do now, but not the busy ones, and when to
    /// look at the others again.
    pub(super) fn due_upkeep(
        &self,
        now_ms: u64,
        busy: &BTreeSet<String>,
    ) -> (Vec<String>, Option<u64>) {
        let mut due = Vec::new();
        let mut next_ms = None::<u64>;
        for (leader, journal) in self.journals.lock().unwrap().iter() {
            match journal.due_ms().filter(|_| !busy.contains(leader)) {
                Some(at) if at <= now_ms => due.push(leader.clone()),
                Some(at) => next_ms = Some(next_ms.map_or(at, |next| next.min(at))),
                None => {}
            }
        }
        (due, next_ms)
    }

    /// Do what is due for one journal. The caller holds the upkeep lock.
    pub(super) fn keep_up(&self, leader: &str) {
        let paused_ms = mono_ms().saturating_sub(PAUSE_MS);
        let wanted = {
            let journals = self.journals.lock().unwrap();
            let journal = journals.get(leader);
            journal
                .filter(|journal| !journal.checkpoint_pending())
                .map(|journal| {
                    let paused = journal.unpublished_ms.is_some_and(|last| last <= paused_ms);
                    (journal.wants_spare(), paused)
                })
        };
        let Some((spare, end)) = wanted else {
            return;
        };
        let result = (|| {
            if spare || end {
                let refill = self.retire(leader)?;
                if spare {
                    self.prepare_spare(leader, refill)?;
                }
            }
            if end {
                self.publish_end(leader)?;
            }
            anyhow::Ok(())
        })();
        if let Err(error) = result {
            warn!(leader, %error, "follower journal upkeep failed");
            self.require_checkpoint(leader);
        }
    }

    /// Read everything back into a checkpoint before the next append.
    pub(super) fn require_checkpoint(&self, leader: &str) {
        if let Some(journal) = self.journals.lock().unwrap().get_mut(leader) {
            journal.require_checkpoint();
        }
    }
}
