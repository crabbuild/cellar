// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded atomic copies between Wasmtime shared memory and host buffers.
//! A guest park request alone is never proof of exclusive access.
use anyhow::{Context as _, Result};
use std::{
    marker::PhantomData,
    sync::atomic::{AtomicU64, AtomicU8, Ordering::Relaxed},
};
use wasmtime::SharedMemory;

#[derive(Clone, Copy)]
pub(super) struct Ram<'a> {
    memory: &'a SharedMemory,
    exclusive: bool,
    local: PhantomData<*const ()>,
}

impl<'a> From<&'a SharedMemory> for Ram<'a> {
    fn from(memory: &'a SharedMemory) -> Self {
        Self {
            memory,
            exclusive: false,
            local: PhantomData,
        }
    }
}

impl<'a> Ram<'a> {
    /// SAFETY: no guest, device or other thread may access this memory
    /// during the lifetime of the view. Never retain it across guest entry.
    pub(super) unsafe fn exclusive(memory: &'a SharedMemory) -> Self {
        Self {
            exclusive: true,
            ..Self::from(memory)
        }
    }

    pub(super) fn memory(self) -> &'a SharedMemory {
        self.memory
    }

    pub(super) fn region(self, at: usize, len: usize) -> Result<&'a [AtomicU8]> {
        let data = self
            .memory
            .data()
            .get(at..)
            .and_then(|s| s.get(..len))
            .context("invalid Linux memory range")?;
        // SAFETY: the fixed allocation outlives the borrow. AtomicU8 and
        // UnsafeCell<u8> have identical size and alignment.
        Ok(unsafe { std::slice::from_raw_parts(data.as_ptr().cast::<AtomicU8>(), len) })
    }

    pub(super) fn read(self, at: usize, len: usize) -> Result<Vec<u8>> {
        let src = self.region(at, len)?;
        let mut bytes = vec![0; len];
        self.load(src, &mut bytes);
        Ok(bytes)
    }

    pub(super) fn read_into(self, at: usize, out: &mut [u8]) -> Result<()> {
        self.load(self.region(at, out.len())?, out);
        Ok(())
    }

    pub(super) fn put(self, at: usize, data: &[u8]) -> Result<()> {
        self.store(self.region(at, data.len())?, data);
        Ok(())
    }

    pub(super) fn write(self, flags: Option<&SharedMemory>, at: usize, data: &[u8]) -> Result<()> {
        self.put(at, data)?;
        super::dirty::mark(flags, at, data.len())
    }

    // Only split a region of this view's memory. Keep both edges byte
    // sized so a transfer can never touch a neighboring descriptor.
    fn split(self, bytes: &'a [AtomicU8]) -> (&'a [AtomicU8], &'a [AtomicU64], &'a [AtomicU8]) {
        if self.exclusive && bytes.len() >= 16 {
            // SAFETY: align_to selects whole, suitably aligned words. Every
            // bit pattern is valid and the view excludes overlapping accesses
            // of different widths. Both sides of the cast are interior mutable.
            unsafe { bytes.align_to::<AtomicU64>() }
        } else {
            (bytes, &[], &[])
        }
    }

    fn load(self, src: &'a [AtomicU8], out: &mut [u8]) {
        if !self.exclusive || src.len() < 16 {
            return load_bytes(src, out);
        }
        let (head, words, tail) = self.split(src);
        let (first, rest) = out.split_at_mut(head.len());
        let (middle, last) = rest.split_at_mut(std::mem::size_of_val(words));
        load_bytes(head, first);
        // Batch aligned words on exclusive scans. Keep every guest
        // access atomic, including the partial final group.
        let (groups, rest) = words.as_chunks::<4>();
        let (bufs, end) = middle.as_chunks_mut::<8>().0.as_chunks_mut::<4>();
        for (src, dst) in groups.iter().zip(bufs) {
            *dst = [
                src[0].load(Relaxed).to_ne_bytes(),
                src[1].load(Relaxed).to_ne_bytes(),
                src[2].load(Relaxed).to_ne_bytes(),
                src[3].load(Relaxed).to_ne_bytes(),
            ];
        }
        for (src, dst) in rest.iter().zip(end) {
            *dst = src.load(Relaxed).to_ne_bytes();
        }
        load_bytes(tail, last);
    }

    fn store(self, dst: &'a [AtomicU8], data: &[u8]) {
        if !self.exclusive || data.len() < 16 {
            return store_bytes(dst, data);
        }
        let (head, words, tail) = self.split(dst);
        let (first, rest) = data.split_at(head.len());
        let (middle, last) = rest.split_at(std::mem::size_of_val(words));
        store_bytes(head, first);
        // Restore aligned runs in groups as on the capture path.
        let (groups, rest) = words.as_chunks::<4>();
        let (bufs, end) = middle.as_chunks::<8>().0.as_chunks::<4>();
        for (dst, src) in groups.iter().zip(bufs) {
            dst[0].store(u64::from_ne_bytes(src[0]), Relaxed);
            dst[1].store(u64::from_ne_bytes(src[1]), Relaxed);
            dst[2].store(u64::from_ne_bytes(src[2]), Relaxed);
            dst[3].store(u64::from_ne_bytes(src[3]), Relaxed);
        }
        for (dst, src) in rest.iter().zip(end) {
            dst.store(u64::from_ne_bytes(*src), Relaxed);
        }
        store_bytes(tail, last);
    }

    pub(super) fn put_pair(self, at: usize, first: &[u8], second: &[u8]) -> Result<()> {
        let len = first
            .len()
            .checked_add(second.len())
            .context("invalid Linux memory range")?;
        let (head, tail) = self.region(at, len)?.split_at(first.len());
        self.store(head, first);
        self.store(tail, second);
        Ok(())
    }
}

fn load_bytes(src: &[AtomicU8], out: &mut [u8]) {
    // Keep byte atomics when other vCPUs may be active. Batch only the
    // stores to the host-owned output buffer.
    let (chunks, tail) = src.as_chunks::<8>();
    let (dest, last) = out.as_chunks_mut::<8>();
    for (s, d) in chunks.iter().zip(dest) {
        *d = [
            s[0].load(Relaxed),
            s[1].load(Relaxed),
            s[2].load(Relaxed),
            s[3].load(Relaxed),
            s[4].load(Relaxed),
            s[5].load(Relaxed),
            s[6].load(Relaxed),
            s[7].load(Relaxed),
        ];
    }
    for (src, dst) in tail.iter().zip(last) {
        *dst = src.load(Relaxed);
    }
}

fn store_bytes(dst: &[AtomicU8], data: &[u8]) {
    for (dst, b) in dst.iter().zip(data) {
        dst.store(*b, Relaxed);
    }
}

#[cfg(test)]
#[path = "ram_tests.rs"]
mod tests;
