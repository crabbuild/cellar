// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Publish completed writes together so the native output gate can share a
//! capture. No JS promise, SQLite transaction or durability proof lives here.
use super::{channel, Duration, Event, HashMap, Instant, InvocationState, Life, Ordering};

// A burst often spans several turns with no outstanding SQL between them.
// Flush a full group early. The deadline is measured from the first
// completion and never extended by later arrivals.
const TARGET: usize = 16;
const MAX_WAIT: Duration = Duration::from_millis(2);

// A group of callers released together can return in separate V8 turns.
// Remember contention briefly across the intervening durability wait.
const RECENT: Duration = Duration::from_millis(32);

struct Batch {
    until: Instant,
    owner: Life,
    collecting: bool,
    completions: Vec<(channel::Sender<Event>, Event)>,
}

#[derive(Default)]
pub(super) struct Writes {
    batches: HashMap<u64, Batch>,
    // At most one timestamp per resident activation, removed on retirement.
    last_group: HashMap<u64, Instant>,
}

impl Writes {
    pub(super) fn retire(&mut self, object: u64) {
        self.last_group.remove(&object);
        self.batches.remove(&object);
    }

    pub(super) fn complete(&mut self, invocation: &InvocationState, event: Event) {
        let sender = &invocation.start.sender;
        if let Some(object) = invocation.activation {
            if invocation.wrote && matches!(event, Event::Complete { failed: false, .. }) {
                let batch = self.batches.entry(object).or_insert_with(|| Batch {
                    until: Instant::now() + MAX_WAIT,
                    owner: invocation.start.owner.clone(),
                    collecting: false,
                    completions: Vec::new(),
                });
                batch.completions.push((sender.clone(), event));
                return;
            }
        }
        let _ = sender.try_send(event);
    }

    pub(super) fn flush(
        &mut self,
        live: &HashMap<u64, InvocationState>,
        now: Instant,
    ) -> Option<Instant> {
        if self.batches.is_empty() {
            return None;
        }
        for invocation in live.values().filter(|inv| inv.storage_pending) {
            if let Some(batch) = invocation
                .activation
                .and_then(|id| self.batches.get_mut(&id))
            {
                batch.collecting = true;
            }
        }
        let mut next = None;
        self.batches.retain(|object, batch| {
            if !batch.owner.load(Ordering::Acquire) {
                return false;
            }
            batch.completions.retain(|(sender, _)| !sender.is_closed());
            if batch.completions.is_empty() {
                return false;
            }
            // With only the caller left, a lone write needs no window.
            // Only an actual group can renew the hint, never a lone write.
            batch.collecting |= batch.completions.len() > 1
                || (live.len() > 1
                    && self
                        .last_group
                        .get(object)
                        .is_some_and(|last| now.saturating_duration_since(*last) < RECENT));
            if batch.collecting && batch.completions.len() < TARGET && now < batch.until {
                next = Some(batch.until.min(next.unwrap_or(batch.until)));
                return true;
            }
            if batch.completions.len() > 1 {
                self.last_group.insert(*object, now);
            }
            for (sender, event) in batch.completions.drain(..) {
                let _ = sender.try_send(event);
            }
            false
        });
        next
    }
}

#[cfg(test)]
#[path = "writes_tests.rs"]
mod tests;
