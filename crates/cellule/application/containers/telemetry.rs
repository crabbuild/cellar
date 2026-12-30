// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Process totals for governed Linux providers. Passive measurement only.
//! No tenant labels, registry entries or callbacks cross the fleet lease.
use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex, Weak};

type Registry = Mutex<Vec<Weak<Mutex<LinuxRuntimeLoad>>>>;

static SOURCES: Registry = Mutex::new(Vec::new());

/// Counters cover the lifetime of currently registered providers in this
/// process. Memory is reserved bytes, including checkpoint payloads, not RSS.
#[derive(Clone, Copy, Default, Debug, Deserialize, Serialize)]
pub struct LinuxRuntimeLoad {
    pub guests: u64,
    pub vcpus: u64,
    pub memory_bytes: u64,
    pub checkpoint_bytes: u64,
    pub refusals: u64,
    pub cpu_interruptions: u64,
    pub commits: u64,
    pub forks: u64,
    pub bytes_read: u64,
    pub bytes_reused: u64,
    pub capture_us: u64,
    /// Managed requests from entry through completion, including queue time.
    /// Finished includes all outcomes. Nonzero exits, missing or fenced
    /// heads, other errors and dropped futures are disjoint subsets.
    pub sandbox_in_flight: u64,
    pub sandbox_finished: u64,
    pub sandbox_elapsed_us: u64,
    pub sandbox_nonzero: u64,
    pub sandbox_fenced: u64,
    pub sandbox_errors: u64,
    pub sandbox_dropped: u64,
}

impl LinuxRuntimeLoad {
    /// Hold one publisher per governed provider. The registry never keeps
    /// the provider alive. Samples are diagnostic and never drive placement.
    pub fn register() -> Arc<Mutex<Self>> {
        Self::register_in(&SOURCES)
    }

    fn register_in(registry: &Registry) -> Arc<Mutex<Self>> {
        let source = Arc::new(Mutex::new(Self::default()));
        let mut entries = registry.lock().unwrap();
        entries.retain(|entry| entry.strong_count() > 0);
        entries.push(Arc::downgrade(&source));
        source
    }

    pub(crate) fn sample() -> Option<Self> {
        Self::aggregate(&SOURCES)
    }

    fn aggregate(registry: &Registry) -> Option<Self> {
        // Lease renewal must not wait on provider work or report a partial sum.
        let sources = registry.try_lock().ok()?;
        let mut total = Self::default();
        let mut reported = false;
        for source in sources.iter().filter_map(Weak::upgrade) {
            let load = source.try_lock().ok()?;
            reported = true;
            macro_rules! add {
                ($($field:ident),*) => { $( total.$field=total.$field.saturating_add(load.$field); )* };
            }
            add!(
                guests,
                vcpus,
                memory_bytes,
                checkpoint_bytes,
                refusals,
                cpu_interruptions,
                commits,
                forks,
                bytes_read,
                bytes_reused,
                capture_us,
                sandbox_in_flight,
                sandbox_finished,
                sandbox_elapsed_us,
                sandbox_nonzero,
                sandbox_fenced,
                sandbox_errors,
                sandbox_dropped
            );
        }
        reported.then_some(total)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reports_only_complete_samples_of_live_sources() {
        let sources = Registry::default();
        let first = LinuxRuntimeLoad::register_in(&sources);
        let second = LinuxRuntimeLoad::register_in(&sources);
        first.lock().unwrap().guests = 3;
        second.lock().unwrap().guests = 2;
        first.lock().unwrap().sandbox_fenced = u64::MAX;
        second.lock().unwrap().sandbox_fenced = 1;
        let sample = || LinuxRuntimeLoad::aggregate(&sources);
        assert_eq!(sample().unwrap().guests, 5);
        assert_eq!(sample().unwrap().sandbox_fenced, u64::MAX);
        let busy = first.lock().unwrap();
        assert!(sample().is_none());
        drop(busy);
        drop(first);
        assert_eq!(sample().unwrap().guests, 2);
        assert_eq!(sample().unwrap().sandbox_fenced, 1);
        drop(second);
        assert!(sample().is_none());
    }
}
