// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! An optional subscriber to the Linux console, independent of kwtty.
//! The guest never waits on a consumer or retains data for a future session.
use anyhow::{ensure, Result};
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicU8, Ordering},
        Arc, Mutex, Weak,
    },
};

const CAPACITY: usize = 64 << 10;

#[derive(Default)]
struct Buffer {
    data: VecDeque<u8>,
    dropped: u64,
}

#[derive(Clone, Default)]
pub(super) struct Console(Arc<Mutex<Weak<Mutex<Buffer>>>>);

pub(in crate::unkernel) struct Subscription(Arc<Mutex<Buffer>>);

impl Console {
    pub(super) fn subscribe(&self) -> Result<Subscription> {
        let mut slot = self.0.lock().unwrap();
        ensure!(slot.upgrade().is_none(), "console already attached");
        let data = Arc::new(Mutex::new(Buffer::default()));
        *slot = Arc::downgrade(&data);
        Ok(Subscription(data))
    }

    pub(super) fn write(&self, bytes: &[AtomicU8]) {
        let Some(active) = self.0.lock().unwrap().upgrade() else {
            return;
        };
        let mut buffer = active.lock().unwrap();
        let overflow = (buffer.data.len() + bytes.len()).saturating_sub(CAPACITY);
        buffer.dropped = buffer.dropped.saturating_add(overflow as u64);
        let evict = buffer.data.len().min(overflow);
        buffer.data.drain(..evict);
        let keep = &bytes[overflow - evict..];
        buffer
            .data
            .extend(keep.iter().map(|b| b.load(Ordering::Relaxed)));
    }
}

impl Subscription {
    pub(in crate::unkernel) fn take(&self) -> (Vec<u8>, u64) {
        let buffer = std::mem::take(&mut *self.0.lock().unwrap());
        (buffer.data.into(), buffer.dropped)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn console_tail_is_private_bounded_and_reports_lost_bytes() -> Result<()> {
        let device = Console::default();
        let write =
            |v: &[u8]| device.write(&v.iter().copied().map(AtomicU8::new).collect::<Vec<_>>());
        write(b"before");
        let reader = device.subscribe()?;
        assert!(device.subscribe().is_err());
        assert_eq!(reader.take(), (vec![], 0));
        write(b"start");
        write(&vec![4; CAPACITY - 2]);
        let (bytes, dropped) = reader.take();
        assert_eq!(dropped, 3);
        assert_eq!(bytes.len(), CAPACITY);
        assert_eq!(&bytes[..3], b"rt\x04");
        assert_eq!(reader.take(), (vec![], 0));
        write(b"old");
        write(&vec![9; CAPACITY + 7]);
        assert_eq!(reader.take(), (vec![9; CAPACITY], 10));
        write(b"private");
        drop(reader);
        write(b"between");
        assert_eq!(device.subscribe()?.take(), (vec![], 0));
        Ok(())
    }
}
