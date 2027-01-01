// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Optional per-Image retention for trusted guests. A Module belongs to the
//! engine, but an InstancePre can hold VM memory and must never enter here.
use std::{collections::VecDeque, sync::Mutex};
use wasmtime::Module;

type Key = [u8; 32];

// Cap bookkeeping and the number of descriptors held by sparse code images
// even when the configured byte limit would allow more tiny modules.
const MAX_ENTRIES: usize = 512;

#[derive(Clone)]
pub(super) struct Unbound {
    pub module: Module,
    pub linked: bool,
    pub chained: bool,
}

impl Unbound {
    pub fn bytes(&self) -> usize {
        let range = self.module.image_range();
        range.end as usize - range.start as usize
    }
}

pub(super) struct Cache {
    limit: usize,
    inner: Mutex<State>,
}

#[derive(Default)]
struct State {
    bytes: usize,
    // Most recently used at the back. Only new installations consult this
    // short list. The VM's slot and live-image lookups remain independent.
    entries: VecDeque<(Key, Unbound)>,
}

impl Cache {
    pub fn new(limit: usize) -> Self {
        Self {
            limit,
            inner: Mutex::default(),
        }
    }

    pub fn get(&self, key: &Key) -> Option<Unbound> {
        let mut state = self.inner.lock().unwrap();
        let i = state.entries.iter().rposition(|(k, _)| k == key)?;
        let entry = state.entries.remove(i)?;
        let hit = entry.1.clone();
        state.entries.push_back(entry);
        Some(hit)
    }

    pub fn insert(&self, key: Key, value: Unbound) {
        let bytes = value.bytes();
        if bytes > self.limit {
            return;
        }
        let mut retired = Vec::new();
        let mut state = self.inner.lock().unwrap();
        // Two guests can finish compiling the same block concurrently.
        if state.entries.iter().any(|(k, _)| *k == key) {
            return;
        }
        while state.bytes > self.limit - bytes || state.entries.len() >= MAX_ENTRIES {
            let (_, old) = state
                .entries
                .pop_front()
                .expect("nonempty translation cache");
            state.bytes -= old.bytes();
            retired.push(old);
        }
        state.entries.push_back((key, value));
        state.bytes += bytes;
        // Dropping the last Module may unmap native code.
        drop(state);
        drop(retired);
    }

    pub fn clear(&mut self) {
        *self.inner.get_mut().unwrap() = State::default();
    }

    pub fn retained(&self) -> usize {
        self.inner.lock().unwrap().bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_limit_and_recency_do_not_invalidate_a_live_module() -> anyhow::Result<()> {
        let engine = wasmtime::Engine::default();
        let value = Unbound {
            module: Module::from_binary(&engine, &wasm_encoder::Module::new().finish())?,
            linked: false,
            chained: false,
        };
        let size = value.bytes();
        let small = Cache::new(size - 1);
        small.insert([0; 32], value.clone());
        assert_eq!(small.retained(), 0);
        let mut cache = Cache::new(size * 2);
        for i in [0, 1, 1] {
            cache.insert([i; 32], value.clone());
        }
        assert_eq!(cache.retained(), size * 2);
        let held = cache.get(&[1; 32]).unwrap();
        assert!(cache.get(&[0; 32]).is_some());
        cache.insert([2; 32], value);
        assert!(cache.get(&[1; 32]).is_none());
        assert!(cache.get(&[0; 32]).is_some());
        assert!(cache.get(&[2; 32]).is_some());
        assert_eq!(cache.retained(), size * 2);
        cache.clear();
        assert_eq!(cache.retained(), 0);
        assert_eq!(held.bytes(), size);
        Ok(())
    }
}
