// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! An optional Linux console attachment, independent of kwtty.
//! The guest never waits on a consumer or retains data for a future session.
use anyhow::{ensure, Result};
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicBool, AtomicU8, Ordering},
        Arc, Mutex, Weak,
    },
};

const CAPACITY: usize = 64 << 10;
const INPUT_CAPACITY: usize = 4096;
const DEFAULT_SIZE: u32 = 80 | (24 << 16);

#[derive(Default)]
struct Buffer {
    readable: Arc<tokio::sync::Notify>,
    data: VecDeque<u8>,
    dropped: u64,
    input: VecDeque<u8>,
    size: Option<u32>,
}

#[derive(Default)]
struct Device {
    slot: Mutex<Weak<Mutex<Buffer>>>,
    changed: AtomicBool,
}

#[derive(Clone, Default)]
pub(super) struct Console(Arc<Device>);

pub(in crate::unkernel) struct Subscription {
    device: Arc<Device>,
    buffer: Arc<Mutex<Buffer>>,
}

impl Console {
    pub(super) fn subscribe(&self) -> Result<Subscription> {
        let mut slot = self.0.slot.lock().unwrap();
        ensure!(slot.upgrade().is_none(), "console already attached");
        let buffer = Arc::new(Mutex::new(Buffer::default()));
        *slot = Arc::downgrade(&buffer);
        Ok(Subscription {
            device: self.0.clone(),
            buffer,
        })
    }

    // Clock reads service the device. Avoid taking the slot lock on every
    // clock call, including inside the Linux console interrupt handler.
    pub(super) fn take_irq(&self) -> bool {
        self.0.changed.load(Ordering::Acquire) && self.0.changed.swap(false, Ordering::AcqRel)
    }

    pub(super) fn size(&self) -> u32 {
        self.0
            .slot
            .lock()
            .unwrap()
            .upgrade()
            .and_then(|active| active.lock().unwrap().size)
            .unwrap_or(DEFAULT_SIZE)
    }

    // Polling must not consume input. Detaching drops the pending bytes
    // with the old attachment, just as it does for a subsequent fd_read.
    pub(super) fn queued(&self) -> usize {
        self.0
            .slot
            .lock()
            .unwrap()
            .upgrade()
            .map_or(0, |active| active.lock().unwrap().input.len())
    }

    pub(super) fn input(&self, max: usize) -> Vec<u8> {
        let Some(active) = self.0.slot.lock().unwrap().upgrade() else {
            return Vec::new();
        };
        let mut buffer = active.lock().unwrap();
        let n = max.min(buffer.input.len());
        let data = buffer.input.drain(..n).collect();
        if n != 0 && !buffer.input.is_empty() {
            self.0.changed.store(true, Ordering::Release);
        }
        data
    }

    pub(super) fn write(&self, bytes: &[AtomicU8]) {
        let Some(active) = self.0.slot.lock().unwrap().upgrade() else {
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
        if !keep.is_empty() {
            buffer.readable.notify_one();
        }
    }
}

impl Subscription {
    pub(in crate::unkernel) async fn next_output(&self) -> (Vec<u8>, u64) {
        // A polling reader may consume bytes between the wake and this
        // read. Recheck the queue on every wake, including stored permits.
        let ready = self.buffer.lock().unwrap().readable.clone();
        loop {
            let output = self.take();
            if !output.0.is_empty() {
                return output;
            }
            ready.notified().await;
        }
    }

    pub(in crate::unkernel) fn take(&self) -> (Vec<u8>, u64) {
        let mut buffer = self.buffer.lock().unwrap();
        let output = std::mem::take(&mut buffer.data);
        (output.into(), std::mem::take(&mut buffer.dropped))
    }

    pub(in crate::unkernel) fn enqueue(&self, bytes: &[u8]) -> Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        let mut buffer = self.buffer.lock().unwrap();
        ensure!(
            bytes.len() <= INPUT_CAPACITY - buffer.input.len(),
            "console input queue full"
        );
        buffer.input.extend(bytes);
        self.device.changed.store(true, Ordering::Release);
        Ok(())
    }

    pub(in crate::unkernel) fn resize(&self, rows: u16, cols: u16) {
        self.buffer.lock().unwrap().size = Some(u32::from(cols) | (u32::from(rows) << 16));
        self.device.changed.store(true, Ordering::Release);
    }
}

impl Drop for Subscription {
    fn drop(&mut self) {
        // Detach before signaling the reset. A later attachment gets fresh queues.
        let mut slot = self.device.slot.lock().unwrap();
        *slot = Weak::new();
        if self.buffer.lock().unwrap().size.is_some() {
            self.device.changed.store(true, Ordering::Release);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn output_wait_handles_early_writes_and_competing_drains() -> Result<()> {
        let console = Console::default();
        let sub = console.subscribe()?;
        console.write(&[AtomicU8::new(1)]);
        assert_eq!(sub.next_output().await, (vec![1], 0));
        console.write(&[AtomicU8::new(2)]);
        assert_eq!(sub.take(), (vec![2], 0));
        let mut pending = std::pin::pin!(sub.next_output());
        assert!(futures_util::poll!(&mut pending).is_pending());
        console.write(&[]);
        assert!(futures_util::poll!(&mut pending).is_pending());
        console.write(&[AtomicU8::new(3)]);
        assert_eq!(pending.await, (vec![3], 0));
        Ok(())
    }

    #[test]
    fn console_input_is_bounded_and_independent_of_output_and_resize() -> Result<()> {
        let device = Console::default();
        assert_eq!(device.size(), DEFAULT_SIZE);
        let tap = device.subscribe()?;
        tap.enqueue(&[0, 0xff, 42])?;
        assert!(tap.enqueue(&vec![0; INPUT_CAPACITY - 2]).is_err());
        tap.resize(31, 107);
        assert!(device.take_irq());
        assert!(!device.take_irq());
        assert_eq!(tap.take(), (vec![], 0));
        assert_eq!(device.size(), 107 | (31 << 16));
        assert_eq!(device.input(2), [0, 0xff]);
        assert!(device.take_irq());
        assert_eq!(device.input(1024), [42]);
        assert!(!device.take_irq());
        tap.enqueue(&vec![1; INPUT_CAPACITY])?;
        assert!(tap.enqueue(b"x").is_err());
        drop(tap);
        assert!(device.take_irq());
        let _next = device.subscribe()?;
        assert!(device.input(4096).is_empty());
        assert_eq!(device.size(), DEFAULT_SIZE);
        Ok(())
    }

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
