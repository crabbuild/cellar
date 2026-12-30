// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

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

#[derive(Clone, Copy)]
struct Burst {
    released: Instant,
    window: Duration,
}

impl Burst {
    // A high arrival rate is a reason to keep collecting, even if those
    // completions were close together. Give a half-full or larger group
    // the full window. Smaller groups scale it down for the next burst.
    fn observed(released: Instant, count: usize) -> Self {
        let saturation = TARGET / 2;
        let window = MAX_WAIT * count.min(saturation) as u32 / saturation as u32;
        Self { released, window }
    }
}

struct Batch {
    first: Instant,
    window: Duration,
    owner: Life,
    collecting: bool,
    completions: Vec<(channel::Sender<Event>, Event)>,
}

#[derive(Default)]
pub(super) struct Writes {
    batches: HashMap<u64, Batch>,
    // At most one observation per resident activation, removed on retirement.
    last_group: HashMap<u64, Burst>,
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
                let batch = self.batches.entry(object).or_insert_with(|| {
                    let now = Instant::now();
                    let window = self
                        .last_group
                        .get(&object)
                        .filter(|burst| now.saturating_duration_since(burst.released) < RECENT)
                        .map_or(MAX_WAIT, |burst| burst.window);
                    Batch {
                        first: now,
                        window,
                        owner: invocation.start.owner.clone(),
                        collecting: false,
                        completions: Vec::new(),
                    }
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
                        .is_some_and(|last| now.saturating_duration_since(last.released) < RECENT));
            let until = batch.first + batch.window;
            if batch.collecting && batch.completions.len() < TARGET && now < until {
                next = Some(until.min(next.unwrap_or(until)));
                return true;
            }
            if batch.completions.len() > 1 {
                self.last_group
                    .insert(*object, Burst::observed(now, batch.completions.len()));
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
