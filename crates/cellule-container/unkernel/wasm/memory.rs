// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Immutable runs of guest RAM. Only the parked kernel can identify free pages.
//! The authenticated portable stream still contains exactly the configured RAM
//! length, with zeroes in the holes. Never trust offsets from an artifact.
use super::{
    super::governor::{Account, Pages},
    cow, host,
    ram::Ram,
};
use anyhow::{ensure, Result};
use bytes::Bytes;
use std::io::{Read, Write};
use std::sync::{Arc, Weak};
use wasmtime::SharedMemory;

const PAGE: usize = 4096;
static ZERO: [u8; 65536] = [0; 65536];

const LINE: usize = PAGE / u64::BITS as usize;

// Group consecutive replacements. A dense page needs just one transfer.
fn lines(
    len: usize,
    mut mask: u64,
    mut visit: impl FnMut(std::ops::Range<usize>) -> Result<()>,
) -> Result<()> {
    ensure!(
        (u64::BITS - mask.leading_zeros()) as usize <= len.div_ceil(LINE),
        "invalid workspace line mask"
    );
    while mask != 0 {
        let start = mask.trailing_zeros();
        let end = start + (mask >> start).trailing_ones();
        visit(start as usize * LINE..len.min(end as usize * LINE))?;
        mask &= u64::MAX.checked_shl(end).unwrap_or(0);
    }
    Ok(())
}

pub(super) type Run = (usize, Bytes);

fn same_budget(a: &Option<Account>, b: &Option<Account>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => a.same_budget(b),
        (None, None) => true,
        _ => false,
    }
}

// A sliced run or a COW mapping can outlive its originating checkpoint.
// Keep the reservation on the backing allocation down to its last Bytes view.
struct Payload {
    data: Vec<u8>,
    charge: Pages,
}

impl Payload {
    fn allocate(account: &Option<Account>, size: usize) -> Result<Self> {
        let mut charge = Pages::new(account.clone());
        charge.grow(size)?;
        Ok(Self {
            data: Vec::with_capacity(size),
            charge,
        })
    }

    fn copy(account: &Option<Account>, bytes: &[u8]) -> Result<Bytes> {
        let mut payload = Self::allocate(account, bytes.len())?;
        payload.data.extend_from_slice(bytes);
        Ok(payload.finish())
    }

    fn finish(self) -> Bytes {
        if self.charge.account.is_some() {
            Bytes::from_owner(self)
        } else {
            self.data.into()
        }
    }
}

impl AsRef<[u8]> for Payload {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

pub(in crate::unkernel) struct Memory {
    account: Option<Account>,
    size: usize,
    runs: Vec<Run>,
    image: Option<Arc<cow::Image>>,
    overlay: Vec<Run>,
    // Only metered compute recaptures need to distinguish the runs they
    // borrowed from the old mapping when a save becomes a full rebase.
    borrowed: Option<Vec<usize>>,
    pub(in crate::unkernel) read_bytes: usize,
    pub(in crate::unkernel) reused_bytes: usize,
}

#[cfg(test)]
impl std::fmt::Debug for Memory {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Memory")
            .field("size", &self.size)
            .field("retained", &self.retained())
            .finish()
    }
}

#[cfg(test)]
impl PartialEq for Memory {
    fn eq(&self, other: &Self) -> bool {
        self.size == other.size && self.runs == other.runs
    }
}

// Keep only a weak hint. The workspace supervisor or the template owns
// the immutable backing. Retirement must not pin a discarded generation.
#[derive(Default)]
pub(super) struct Tracker {
    image: Weak<cow::Image>,
    compute: bool,
    // A compute guest has no dirty map. Its comparison source can never
    // authorize skipping a read, even if the profile changes on restore.
    comparison: Option<(Weak<cow::Image>, Option<Account>)>,
}

impl Tracker {
    pub(super) fn compute() -> Self {
        Self {
            compute: true,
            ..Self::default()
        }
    }

    // A hardware guest also has no dirty flags, but the hypervisor can
    // already own a stage-two mapping. Keep untracked RAM pinned by default.
    fn can_remap(&self, flags: Option<&SharedMemory>) -> bool {
        self.compute || flags.is_some()
    }

    fn remember(&mut self, image: &Arc<cow::Image>, account: &Option<Account>) {
        self.comparison = Some((Arc::downgrade(image), account.clone()));
    }

    fn arm(
        &mut self,
        image: &Arc<cow::Image>,
        flags: &SharedMemory,
        free: &[u8],
        bits: usize,
    ) -> Result<()> {
        // A free page can contain stale nonzero RAM. If Linux reallocates
        // it without writing, it must still be sampled on the next capture.
        let mut initial = vec![0; image.data.len().div_ceil(PAGE)];
        for (page, flag) in initial.iter_mut().take(bits).enumerate() {
            *flag = (free[page / 8] >> (page % 8)) & 1;
        }
        host::put(flags, 0, &initial)?;
        self.image = Arc::downgrade(image);
        Ok(())
    }

    pub(super) fn capture<'a>(
        &mut self,
        ram: impl Into<Ram<'a>>,
        flags: Option<&SharedMemory>,
        map: usize,
        bits: usize,
        account: Option<Account>,
    ) -> Result<Memory> {
        let ram = ram.into();
        let size = ram.memory().data_size();
        let bits = if map == 0 { 0 } else { bits.min(size / PAGE) };
        let mut temporary = Pages::new(account.clone());
        temporary.grow(
            ZERO.len()
                + bits.div_ceil(8)
                + if flags.is_some() {
                    size.div_ceil(PAGE)
                } else {
                    0
                },
        )?;
        let free = if bits == 0 {
            Vec::new()
        } else {
            ram.read(map, bits.div_ceil(8))?
        };
        if let (Some(image), Some(flags)) = (self.image.upgrade(), flags) {
            let dirty = host::read(flags, 0, size.div_ceil(PAGE))?;
            let mut runs = Vec::new();
            let mut scratch = vec![0; ZERO.len()];
            // Marks accumulate against this immutable base. Every capture
            // includes all modifications since the base, including clears.
            let (mut read, mut reused) = (0, 0);
            let mut index = 0;
            for range in pages(size, &free, bits) {
                let mut at = range.start;
                while at < range.end {
                    if dirty[at / PAGE] != 0 {
                        let mut end = at + PAGE;
                        while end < range.end && end - at < ZERO.len() && dirty[end / PAGE] != 0 {
                            end += PAGE;
                        }
                        let bytes = &mut scratch[..end - at];
                        read += bytes.len();
                        ram.read_into(at, bytes)?;
                        nonzero(at, bytes, &mut |pos, data| {
                            retain_compared(&mut runs, &account, &image, pos, data)
                        })?;
                        at = end;
                    } else {
                        while index < image.ranges.len() && image.ranges[index].end <= at {
                            index += 1;
                        }
                        if let Some(run) = image.ranges.get(index).filter(|r| r.start <= at) {
                            let mut end = at + PAGE;
                            while end < run.end.min(range.end) && dirty[end / PAGE] == 0 {
                                end += PAGE;
                            }
                            reused += end - at;
                            runs.push((at, image.data.slice(at..end)));
                            at = end;
                        } else {
                            at += PAGE;
                        }
                    }
                }
            }
            let mut saved = Memory::new(size, runs, account);
            saved.read_bytes = read;
            saved.reused_bytes = reused;
            return Ok(saved);
        }
        if self.compute && flags.is_none() {
            let hint = self.comparison.as_ref().and_then(|(weak, owner)| {
                weak.upgrade()
                    .filter(|base| base.data.len() == size && same_budget(owner, &account))
            });
            if let Some(image) = hint {
                // Compare against the original base on every capture. The
                // live guest can have diverged from any previous delta.
                let mut runs = Vec::new();
                let read = scan(ram, &free, bits, |at, data| {
                    retain_compared(&mut runs, &account, &image, at, data)
                })?;
                let mut saved = Memory::new(size, runs, account);
                if saved.account.is_some() {
                    saved.borrowed = Some(
                        saved
                            .runs
                            .iter()
                            .enumerate()
                            .filter_map(|(i, (at, data))| {
                                std::ptr::eq(data.as_ptr(), image.data[*at..].as_ptr()).then_some(i)
                            })
                            .collect(),
                    );
                }
                saved.read_bytes = read;
                return Ok(saved);
            }
        }
        // Building a private mapping does not require write tracking. The
        // compute profile still scans every live page on its next capture.
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        if self.can_remap(flags) {
            if let Some(saved) = Memory::capture_backed(ram, &free, bits, &account)? {
                if let (Some(image), Some(flags)) = (&saved.image, flags) {
                    self.arm(image, flags, &free, bits)?;
                } else if let Some(image) = &saved.image {
                    self.remember(image, &account);
                }
                return Ok(saved);
            }
        }
        // A host may forbid sealed files. The guest remains parked so a
        // failed backing can be dropped before the portable fallback scan.
        Memory::full(ram, &free, bits, account)
    }
}

fn pages(
    size: usize,
    free: &[u8],
    bits: usize,
) -> impl Iterator<Item = std::ops::Range<usize>> + '_ {
    let mut start = None;
    (0..=size.div_ceil(PAGE)).filter_map(move |page| {
        let at = (page * PAGE).min(size);
        // Unreported pages (including a partial last page) must be retained.
        if at == size || (page < bits && free[page / 8] & (1 << (page % 8)) != 0) {
            start.take().map(|begin| begin..at)
        } else {
            start.get_or_insert(at);
            None
        }
    })
}

// Both the compute scan and dirty-page path supply nonzero runs here.
// Flags record writes, not changes. Several CPUs can touch the same page,
// restore its original contents, or dirty a neighboring page conservatively.
// Keep matching pages on the charged, immutable backing. Compare the parked
// copy only, never live RAM. A zero page remains a hole even over a nonzero
// base. Group adjacent pages to avoid allocating a payload per page.
fn retain_compared(
    runs: &mut Vec<Run>,
    account: &Option<Account>,
    image: &cow::Image,
    at: usize,
    data: &[u8],
) -> Result<()> {
    let mut start = 0;
    let mut shared = false;
    let mut index = image.ranges.partition_point(|r| r.end <= at);
    let mut append = |from, end, reuse| -> Result<()> {
        let slice = if reuse {
            image.data.slice(at + from..at + end)
        } else {
            Payload::copy(account, &data[from..end])?
        };
        runs.push((at + from, slice));
        Ok(())
    };
    for (i, page) in data.chunks(PAGE).enumerate() {
        let pos = at + i * PAGE;
        while index < image.ranges.len() && image.ranges[index].end <= pos {
            index += 1;
        }
        // Avoid faulting untouched holes into the base mapping.
        let matches = image.ranges.get(index).is_some_and(|r| r.start <= pos)
            && page == &image.data[pos..pos + page.len()];
        if i > 0 && matches != shared {
            append(start, i * PAGE, shared)?;
            start = i * PAGE;
        }
        shared = matches;
    }
    append(start, data.len(), shared)
}

// Some allocated pages (notably zero-initialized kernel data) are entirely
// zero. Encode them as holes as well. Keep adjacent nonzero pages together
// and bound the temporary copy to one chunk, even without a free map.
fn retain_pages(
    runs: &mut Vec<Run>,
    account: &Option<Account>,
    offset: usize,
    bytes: &[u8],
) -> Result<()> {
    nonzero(offset, bytes, &mut |at, data| {
        runs.push((at, Payload::copy(account, data)?));
        Ok(())
    })
}

fn nonzero(
    offset: usize,
    bytes: &[u8],
    write: &mut impl FnMut(usize, &[u8]) -> Result<()>,
) -> Result<()> {
    let mut start = None;
    for (i, page) in bytes.chunks(PAGE).enumerate() {
        let at = i * PAGE;
        if page == &ZERO[..page.len()] {
            if let Some(begin) = start.take() {
                write(offset + begin, &bytes[begin..at])?;
            }
        } else {
            start.get_or_insert(at);
        }
    }
    if let Some(begin) = start {
        write(offset + begin, &bytes[begin..])?;
    }
    Ok(())
}

fn scan(
    ram: Ram<'_>,
    free: &[u8],
    bits: usize,
    mut write: impl FnMut(usize, &[u8]) -> Result<()>,
) -> Result<usize> {
    let mut buffer = vec![0; ZERO.len()];
    let mut read = 0;
    for range in pages(ram.memory().data_size(), free, bits) {
        read += range.len();
        let end = range.end;
        for at in range.step_by(ZERO.len()) {
            let bytes = &mut buffer[..(end - at).min(ZERO.len())];
            ram.read_into(at, bytes)?;
            nonzero(at, bytes, &mut write)?;
        }
    }
    Ok(read)
}

impl Memory {
    fn new(size: usize, runs: Vec<Run>, account: Option<Account>) -> Self {
        Self {
            account,
            size,
            runs,
            image: None,
            overlay: Vec::new(),
            borrowed: None,
            read_bytes: 0,
            reused_bytes: 0,
        }
    }

    pub(in crate::unkernel) fn freeze(&mut self) -> Result<()> {
        if self.image.is_some() && self.overlay.is_empty() {
            return Ok(());
        }
        // A high-churn compute save used to allocate one independent image.
        // Keep that budget attainable. If a second complete mapping would
        // exceed it, keep the changed payloads and detach only the borrowed
        // runs. This sparse base uses the ordinary copy restore path.
        let retained = self.retained();
        if let (Some(indices), Some(account)) = (&self.borrowed, &self.account) {
            if !account.fits_checkpoint(retained) {
                let mut detached = Vec::with_capacity(indices.len());
                for &i in indices {
                    detached.push((i, Payload::copy(&self.account, &self.runs[i].1)?));
                }
                for (i, data) in detached {
                    self.runs[i].1 = data;
                }
                self.borrowed = None;
                return Ok(());
            }
        }
        // Building the sparse mapping briefly owns both copies. A failed
        // reservation leaves every original run valid and accounted.
        let mut charge = Pages::new(self.account.clone());
        charge.grow(retained)?;
        if let Some(image) = cow::Image::build(self.size, &self.runs, charge) {
            for (at, data) in &mut self.runs {
                *data = image.data.slice(*at..*at + data.len());
            }
            self.image = Some(image);
            self.overlay.clear();
            self.borrowed = None;
        }
        Ok(())
    }

    // Charge each run before touching its backing. A budget refusal is an
    // error, never a reason to retry with an unmetered allocation.
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn capture_backed(
        ram: Ram<'_>,
        free: &[u8],
        bits: usize,
        account: &Option<Account>,
    ) -> Result<Option<Self>> {
        let size = ram.memory().data_size();
        let Some(mut builder) = cow::Builder::new(size) else {
            return Ok(None);
        };
        let mut charge = Pages::new(account.clone());
        let mut valid = true;
        let read = scan(ram, free, bits, |at, bytes| {
            if valid {
                charge.grow(bytes.len())?;
                valid = builder.write(at, bytes).is_some();
            }
            Ok(())
        })?;
        if !valid {
            return Ok(None);
        }
        let Some(image) = builder.finish(charge) else {
            return Ok(None);
        };
        let mut saved = Self::from_image(image, account.clone());
        saved.read_bytes = read;
        Ok(Some(saved))
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn from_image(image: Arc<cow::Image>, account: Option<Account>) -> Self {
        let runs = image
            .ranges
            .iter()
            .map(|r| (r.start, image.data.slice(r.clone())))
            .collect();
        let mut saved = Self::new(image.data.len(), runs, account);
        saved.image = Some(image);
        saved
    }

    fn full<'a>(
        ram: impl Into<Ram<'a>>,
        free: &[u8],
        bits: usize,
        account: Option<Account>,
    ) -> Result<Self> {
        let ram = ram.into();
        let size = ram.memory().data_size();
        let mut runs = Vec::new();
        let read = scan(ram, free, bits, |at, data| {
            runs.push((at, Payload::copy(&account, data)?));
            Ok(())
        })?;
        let mut saved = Self::new(size, runs, account);
        saved.read_bytes = read;
        Ok(saved)
    }

    pub(in crate::unkernel) fn len(&self) -> usize {
        self.size
    }

    pub(in crate::unkernel) fn retained(&self) -> usize {
        self.runs.iter().map(|(_, bytes)| bytes.len()).sum()
    }

    pub(in crate::unkernel) fn exchange(
        size: usize,
        pages: &[(usize, &[u8])],
        account: Option<Account>,
    ) -> Result<Self> {
        let mut runs = Vec::new();
        let mut end = 0;
        for &(start, page) in pages {
            ensure!(
                start >= end
                    && start < size
                    && start.is_multiple_of(PAGE)
                    && !page.is_empty()
                    && page.len().is_multiple_of(PAGE)
                    && page.len() <= size - start,
                "invalid sparse block"
            );
            end = start + page.len();
            retain_pages(&mut runs, &account, start, page)?;
        }
        Ok(Self::new(size, runs, account))
    }

    pub(in crate::unkernel) fn chunks(&self) -> impl Iterator<Item = (usize, &[u8])> + Clone {
        self.runs.iter().flat_map(|(start, data)| {
            data.chunks(PAGE)
                .enumerate()
                .map(move |(i, page)| (start + i * PAGE, page))
        })
    }

    // A missing page in a full capture means zero. In a delta it means
    // unchanged, so clearing a previously occupied page needs an explicit run.
    // Report the current backing too, so a short-lived encoder can reference
    // the captured bytes without allocating another copy of each dirty page.
    fn changes(
        &self,
        current: &Self,
        mut page: impl FnMut(usize, Option<&Run>, &[u8]) -> Result<bool>,
    ) -> Result<bool> {
        ensure!(self.size == current.size, "checkpoint memory size mismatch");
        let mut left = self.chunks().peekable();
        let mut right = current
            .runs
            .iter()
            .flat_map(|run| {
                run.1
                    .chunks(PAGE)
                    .enumerate()
                    .map(move |(i, bytes)| (run.0 + i * PAGE, run, bytes))
            })
            .peekable();
        loop {
            let at = left
                .peek()
                .map_or(self.size, |p| p.0)
                .min(right.peek().map_or(self.size, |p| p.0));
            if at == self.size {
                break;
            }
            let old = left.next_if(|p| p.0 == at).map(|p| p.1);
            let next = right.next_if(|p| p.0 == at);
            let new = next.map(|p| p.2);
            if matches!((old,new),(Some(a),Some(b)) if std::ptr::eq(a,b)) || old == new {
                continue;
            }
            let Some(data) = new.or_else(|| old.map(|page| &ZERO[..page.len()])) else {
                continue;
            };
            if !page(at, next.map(|p| p.1), data)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    // Sealing runs synchronously while the capture and its charges are
    // still alive. Keep only immutable slices and static zeroes. Stop at the
    // existing rebase threshold before building an unpublishable delta.
    pub(in crate::unkernel) fn workspace_delta(&self, current: &Self) -> Result<Option<Self>> {
        let mut remaining = current.retained() / 2;
        if !same_budget(&self.account, &current.account) {
            // Do not transfer reservations between accounts.
            let owned = self.difference(current)?;
            return Ok((owned.retained() <= remaining).then_some(owned));
        }
        let mut runs: Vec<Run> = Vec::new();
        let mut zero = false;
        let complete = self.changes(current, |at, source, data| {
            let Some(rest) = remaining.checked_sub(data.len()) else {
                return Ok(false);
            };
            remaining = rest;
            // Never join across capture allocations or between a cleared
            // page and an adjacent nonzero page. Source runs do not overlap.
            let start = match runs.last() {
                Some((start, bytes))
                    if *start + bytes.len() == at
                        && bytes.len() < ZERO.len()
                        && zero == source.is_none()
                        && source.is_none_or(|(offset, _)| *start >= *offset) =>
                {
                    *start
                }
                _ => at,
            };
            zero = source.is_none();
            let end = at + data.len();
            let bytes = match source {
                Some((offset, bytes)) => bytes.slice(start - offset..end - offset),
                None => Bytes::from_static(&ZERO[..end - start]),
            };
            if start != at {
                runs.pop();
            }
            runs.push((start, bytes));
            Ok(true)
        })?;
        Ok(complete.then(|| Self::new(self.size, runs, self.account.clone())))
    }

    pub(in crate::unkernel) fn difference(&self, current: &Self) -> Result<Self> {
        let mut runs: Vec<(usize, Payload)> = Vec::new();
        self.changes(current, |at, _, page| {
            if let Some((start, data)) = runs.last_mut() {
                if *start + data.data.len() == at && data.data.len() < ZERO.len() {
                    data.charge.grow(page.len())?;
                    data.data.extend_from_slice(page);
                    return Ok(true);
                }
            }
            let mut next = Payload::allocate(&self.account, page.len())?;
            next.data.extend_from_slice(page);
            runs.push((at, next));
            Ok(true)
        })?;
        Ok(Self::new(
            self.size,
            runs.into_iter()
                .map(|(at, bytes)| (at, bytes.finish()))
                .collect(),
            self.account.clone(),
        ))
    }

    pub(in crate::unkernel) fn apply(&self, delta: &Self) -> Result<Self> {
        ensure!(self.size == delta.size, "checkpoint memory size mismatch");
        // Splice changed runs into the immutable view. Untouched intervals
        // share the backing, even when a patch splits a run in the middle.
        // A COW restore already retains the complete delta, including
        // explicit zeroes. Slice that same charged allocation for the
        // nonzero view. Never retain another cell's reservation.
        let same = same_budget(&self.account, &delta.account);
        let share = self.overlay.is_empty() && self.image.is_some() && same;
        let mut runs = Vec::with_capacity(self.runs.len());
        let mut cursor = 0;
        let mut base = self.runs.iter().peekable();
        let end = (self.size, Bytes::new());
        for (start, patch) in delta.runs.iter().chain([&end]) {
            let start = *start;
            while let Some((at, bytes)) = base.peek() {
                if *at >= start {
                    break;
                }
                let end = *at + bytes.len();
                let from = cursor.max(*at);
                let to = end.min(start);
                if from < to {
                    runs.push((from, bytes.slice(from - *at..to - *at)));
                }
                if end > start {
                    break;
                }
                base.next();
            }
            nonzero(start, patch, &mut |at, bytes| {
                // A copying restore can also borrow an entire dense patch.
                // For a patch containing holes, keep only its live pages
                // unless the COW overlay already needs the whole allocation.
                let data = if share || (same && bytes.len() == patch.len()) {
                    patch.slice_ref(bytes)
                } else {
                    Payload::copy(&self.account, bytes)?
                };
                runs.push((at, data));
                Ok(())
            })?;
            cursor = start + patch.len();
        }
        let mut merged = Self::new(self.size, runs, self.account.clone());
        if share {
            merged.image = self.image.clone();
            merged.overlay = delta.runs.clone();
        }
        Ok(merged)
    }

    // The wire stream includes all holes. In fresh RAM only the kernel's
    // initialized prefix needs clearing, regardless of the guest capacity.
    fn visit(
        &self,
        clear_until: usize,
        mut write: impl FnMut(usize, &[u8]) -> Result<()>,
    ) -> Result<()> {
        let mut offset = 0;
        for (start, bytes) in self
            .runs
            .iter()
            .map(|(p, b)| (*p, b.as_ref()))
            .chain([(self.size, &[][..])])
        {
            let end = start.min(clear_until);
            while offset < end {
                let n = (end - offset).min(ZERO.len());
                write(offset, &ZERO[..n])?;
                offset += n;
            }
            if !bytes.is_empty() {
                write(start, bytes)?;
            }
            offset = start + bytes.len();
        }
        Ok(())
    }

    // SAFETY: called only at the initial primary-CPU restore barrier.
    pub(super) unsafe fn restore(
        &self,
        memory: &SharedMemory,
        initialized: usize,
        flags: Option<&SharedMemory>,
        tracker: &mut Tracker,
    ) -> Result<()> {
        ensure!(memory.data_size() == self.size, "snapshot size mismatch");
        // SAFETY: this is the primary's exclusive restore barrier. No
        // secondary CPU, guest continuation or live device accesses RAM.
        let ram = unsafe { Ram::exclusive(memory) };
        if let Some(image) = self.image.as_ref().filter(|_| tracker.can_remap(flags)) {
            // SAFETY: the caller holds the initial barrier. The pinned
            // Wasmtime engine allocates fixed, mmap-backed shared memory.
            unsafe {
                image.install(memory)?;
            }
            if let Some(flags) = flags {
                // No Linux free map on restore. Reset just the flag bytes
                // belonging to guest pages, leaving any paired sentinel
                // untouched. A static zero chunk avoids a VM-sized scratch
                // reservation. Mark explicit erasures like ordinary patches.
                // SAFETY: the initial restore barrier also excludes all
                // writers to the distinct dirty memory. Use the same bounded
                // word stores as RAM and leave the paired sentinel alone.
                let map = unsafe { Ram::exclusive(flags) };
                let count = self.size.div_ceil(PAGE);
                for at in (0..count).step_by(ZERO.len()) {
                    map.put(at, &ZERO[..(count - at).min(ZERO.len())])?;
                }
                for (at, bytes) in &self.overlay {
                    super::dirty::mark(Some(flags), *at, bytes.len())?;
                }
                tracker.image = Arc::downgrade(image);
            } else {
                tracker.remember(image, &self.account);
            }
            for (at, bytes) in &self.overlay {
                ram.put(*at, bytes)?;
            }
            return Ok(());
        }
        self.visit(initialized, |at, bytes| ram.put(at, bytes))
    }

    // Workspaces publish after every zero exit. Avoid processing empty RAM on
    // the command path. The portable ticket format still uses the full stream.
    pub(in crate::unkernel) fn encode_sparse(&self, writer: &mut impl Write) -> Result<()> {
        writer.write_all(&u32::try_from(self.runs.len())?.to_le_bytes())?;
        for (offset, bytes) in &self.runs {
            writer.write_all(&u32::try_from(*offset)?.to_le_bytes())?;
            writer.write_all(&u32::try_from(bytes.len())?.to_le_bytes())?;
            writer.write_all(bytes)?;
        }
        Ok(())
    }

    // A single Linux counter update can dirty an otherwise identical 4 KiB
    // page. Send a bit per 64-byte line followed by only the replacements.
    // Keep the original sparse run boundaries, including explicit erasures.
    pub(in crate::unkernel) fn encode_delta(
        &self,
        writer: &mut impl Write,
        base: &Self,
    ) -> Result<()> {
        ensure!(self.size == base.size, "checkpoint memory size mismatch");
        let mut original = base.chunks().peekable();
        writer.write_all(&u32::try_from(self.runs.len())?.to_le_bytes())?;
        for (offset, bytes) in &self.runs {
            writer.write_all(&u32::try_from(*offset)?.to_le_bytes())?;
            writer.write_all(&u32::try_from(bytes.len())?.to_le_bytes())?;
            for (i, page) in bytes.chunks(PAGE).enumerate() {
                let at = offset + i * PAGE;
                while original.next_if(|p| p.0 < at).is_some() {}
                let old = original
                    .next_if(|p| p.0 == at)
                    .map_or(&ZERO[..page.len()], |p| p.1);
                let mut mask = 0u64;
                for (index, (a, b)) in page.chunks(LINE).zip(old.chunks(LINE)).enumerate() {
                    if a != b {
                        mask |= 1 << index;
                    }
                }
                writer.write_all(&mask.to_le_bytes())?;
                lines(
                    page.len(),
                    mask,
                    |range| Ok(writer.write_all(&page[range])?),
                )?;
            }
        }
        Ok(())
    }

    pub(in crate::unkernel) fn decode_delta(
        &self,
        reader: &mut impl Read,
        account: Option<Account>,
    ) -> Result<Self> {
        let mut runs = Vec::new();
        let mut original = self.chunks().peekable();
        Self::read_sparse(reader, self.size, |reader, offset, len| {
            let mut bytes = Payload::allocate(&account, len)?;
            for at in (offset..offset + len).step_by(PAGE) {
                let n = PAGE.min(offset + len - at);
                while original.next_if(|p| p.0 < at).is_some() {}
                let old = original.next_if(|p| p.0 == at).map_or(&ZERO[..n], |p| p.1);
                let mut mask = [0; 8];
                reader.read_exact(&mut mask)?;
                bytes.data.extend_from_slice(old);
                let page = &mut bytes.data[at - offset..];
                lines(n, u64::from_le_bytes(mask), |range| {
                    Ok(reader.read_exact(&mut page[range])?)
                })?;
            }
            runs.push((offset, bytes.finish()));
            Ok(())
        })?;
        Ok(Self::new(self.size, runs, account))
    }

    // Every decoder uses the same range validation before reserving memory
    // or reading a payload. Zero-filled holes never allocate guest pages.
    fn read_sparse<R: Read>(
        reader: &mut R,
        size: usize,
        mut consume: impl FnMut(&mut R, usize, usize) -> Result<()>,
    ) -> Result<()> {
        fn number(reader: &mut impl Read) -> Result<usize> {
            let mut buf = [0; 4];
            reader.read_exact(&mut buf)?;
            Ok(u32::from_le_bytes(buf) as usize)
        }
        let count = number(reader)?;
        ensure!(count <= size.div_ceil(PAGE), "too many memory runs");
        let mut end = 0;
        for _ in 0..count {
            let offset = number(reader)?;
            let len = number(reader)?;
            ensure!(
                offset >= end
                    && offset < size
                    && offset.is_multiple_of(PAGE)
                    && len > 0
                    && len <= size - offset
                    && (len.is_multiple_of(PAGE) || len == size - offset),
                "invalid memory run"
            );
            end = offset + len;
            consume(reader, offset, len)?;
        }
        Ok(())
    }

    pub(in crate::unkernel) fn decode_sparse(
        reader: &mut impl Read,
        size: usize,
        account: Option<Account>,
    ) -> Result<Self> {
        let mut runs = Vec::new();
        Self::read_sparse(reader, size, |reader, offset, len| {
            let mut bytes = Payload::allocate(&account, len)?;
            bytes.data.resize(len, 0);
            reader.read_exact(&mut bytes.data)?;
            runs.push((offset, bytes.finish()));
            Ok(())
        })?;
        Ok(Self::new(size, runs, account))
    }

    // Decode a workspace base straight into its immutable backing. Only an
    // unavailable OS mapping permits replay through the ordinary sparse
    // decoder. Malformed input and governor refusals always propagate.
    pub(in crate::unkernel) fn decode_base<R: Read>(
        reader: &mut R,
        size: usize,
        account: Option<Account>,
        replay: impl FnOnce() -> Result<R>,
    ) -> Result<Self> {
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            if let Some(image) = Self::decode_backed(reader, size, account.clone())? {
                return Ok(image);
            }
            *reader = replay()?;
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        let _ = replay;
        Self::decode_sparse(reader, size, account)
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    fn decode_backed(
        reader: &mut impl Read,
        size: usize,
        account: Option<Account>,
    ) -> Result<Option<Self>> {
        let Some(mut builder) = cow::Builder::new(size) else {
            return Ok(None);
        };
        let mut temporary = Pages::new(account.clone());
        temporary.grow(ZERO.len())?;
        let mut scratch = vec![0; ZERO.len()];
        let mut charge = Pages::new(account.clone());
        let mut valid = true;
        Self::read_sparse(reader, size, |reader, offset, len| {
            if valid {
                charge.grow(len)?;
            }
            let mut at = offset;
            while at < offset + len {
                let n = scratch.len().min(offset + len - at);
                reader.read_exact(&mut scratch[..n])?;
                if valid {
                    valid = builder.write(at, &scratch[..n]).is_some();
                }
                at += n;
            }
            Ok(())
        })?;
        if !valid {
            return Ok(None);
        }
        Ok(builder
            .finish(charge)
            .map(|image| Self::from_image(image, account)))
    }

    pub(in crate::unkernel) fn sparse_len(&self) -> usize {
        4 + self.runs.len() * 8 + self.retained()
    }

    pub(in crate::unkernel) fn encode(&self, writer: &mut impl Write) -> Result<()> {
        self.visit(self.size, |_, bytes| Ok(writer.write_all(bytes)?))
    }

    pub(in crate::unkernel) fn decode(
        reader: &mut impl Read,
        size: usize,
        account: Option<Account>,
    ) -> Result<Self> {
        let mut temporary = Pages::new(account.clone());
        temporary.grow(ZERO.len())?;
        let mut runs = Vec::new();
        let mut buffer = vec![0; ZERO.len()];
        for at in (0..size).step_by(ZERO.len()) {
            let bytes = &mut buffer[..(size - at).min(ZERO.len())];
            reader.read_exact(bytes)?;
            retain_pages(&mut runs, &account, at, bytes)?;
        }
        Ok(Self::new(size, runs, account))
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
#[path = "memory_tracking_tests.rs"]
mod tracking_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn delta_lines_cover_edges_holes_and_erased_pages() -> Result<()> {
        let size = PAGE * 6 + 37;
        let mut raw = vec![0; size];
        raw[PAGE..4 * PAGE].fill(7);
        raw[size - 1] = 1;
        let base = Memory::decode(&mut raw.as_slice(), size, None)?;
        raw[0] = 3;
        raw[PAGE + LINE - 1..PAGE + LINE + 1].fill(5);
        raw[2 * PAGE - 1] = 6;
        raw[2 * PAGE..3 * PAGE].fill(0);
        raw[4 * PAGE..5 * PAGE].fill(2);
        raw[size - 1] = 9;
        let current = Memory::decode(&mut raw.as_slice(), size, None)?;
        let patch = base.difference(&current)?;
        let mut encoded = Vec::new();
        patch.encode_delta(&mut encoded, &base)?;
        ensure!(encoded.len() < patch.retained());
        let mut input = encoded.as_slice();
        let delta = base.decode_delta(&mut input, None)?;
        assert!(input.is_empty());
        let mut recovered = Vec::new();
        base.apply(&delta)?.encode(&mut recovered)?;
        assert_eq!(recovered, raw);
        encoded.pop();
        assert!(base.decode_delta(&mut encoded.as_slice(), None).is_err());
        // The short last page can only contain line zero.
        let mut invalid = Vec::new();
        for value in [1u32, (size - 37) as u32, 37, 2, 0] {
            invalid.extend(value.to_le_bytes());
        }
        invalid.extend([1; 37]);
        assert!(base.decode_delta(&mut invalid.as_slice(), None).is_err());
        Ok(())
    }

    #[test]
    fn changes_include_erased_pages_and_partial_tail() -> Result<()> {
        let size = 20 * PAGE + 37;
        let mut original = vec![0; size];
        original[..3 * PAGE].fill(2);
        original[size - 1] = 5;
        let base = Memory::decode(&mut &original[..], size, None)?;
        assert_eq!(base.difference(&base)?.retained(), 0);
        let mut changed = original.clone();
        changed[PAGE..2 * PAGE].fill(0);
        changed[2 * PAGE] = 9;
        changed[4 * PAGE..20 * PAGE].fill(7);
        changed[size - 1] = 0;
        let latest = Memory::decode(&mut &changed[..], size, None)?;
        let delta = base.difference(&latest)?;
        assert_eq!(delta.retained(), 18 * PAGE + 37);
        let mut bytes = Vec::new();
        delta.encode_sparse(&mut bytes)?;
        let decoded = Memory::decode_sparse(&mut &bytes[..], size, None)?;
        let mut recovered = Vec::new();
        base.apply(&decoded)?.encode(&mut recovered)?;
        assert_eq!(recovered, changed);
        let small = Memory::decode(&mut &original[..], PAGE, None)?;
        assert!(small.apply(&delta).is_err());
        assert!(small.difference(&latest).is_err());
        Ok(())
    }

    #[test]
    fn borrowed_workspace_deltas_preserve_holes_and_rebase_at_half() -> Result<()> {
        let size = 128 * PAGE + 37;
        let original = vec![4; size];
        let base = Memory::decode(&mut original.as_slice(), size, None)?;
        let mut data = original.clone();
        // Cross the 64 KiB backing boundaries and end with a partial clear.
        data[14 * PAGE..18 * PAGE].fill(8);
        data[18 * PAGE..37 * PAGE].fill(0);
        data[37 * PAGE..50 * PAGE].fill(7);
        data[128 * PAGE..].fill(0);
        let current = Memory::decode(&mut data.as_slice(), size, None)?;
        let delta = base.workspace_delta(&current)?.unwrap();
        assert!(delta
            .runs
            .iter()
            .all(|(_, bytes)| bytes.len() <= ZERO.len()));
        for (at, page) in delta.chunks() {
            if let Some((_, source)) = current.chunks().find(|(offset, _)| *offset == at) {
                assert!(std::ptr::eq(page, source));
            } else {
                assert_eq!(page, &ZERO[..page.len()]);
            }
        }
        let mut encoded = Vec::new();
        delta.encode_sparse(&mut encoded)?;
        let opened = Memory::decode_sparse(&mut encoded.as_slice(), size, None)?;
        // Splicing can split a run without changing the page layout.
        let restored = base.apply(&opened)?;
        assert!(restored.chunks().eq(current.chunks()));
        let mut recovered = Vec::new();
        restored.encode(&mut recovered)?;
        assert_eq!(recovered, data);
        let mut data = original;
        data[..64 * PAGE].fill(1);
        let half = Memory::decode(&mut data.as_slice(), size, None)?;
        assert_eq!(base.workspace_delta(&half)?.unwrap().retained(), 64 * PAGE);
        data[size - 1] = 3;
        let more = Memory::decode(&mut data.as_slice(), size, None)?;
        assert!(base.workspace_delta(&more)?.is_none());
        assert!(base
            .workspace_delta(&Memory::decode(&mut data.as_slice(), PAGE, None)?)
            .is_err());
        Ok(())
    }

    #[test]
    fn free_map_keeps_unreported_tail() {
        assert_eq!(
            pages(11 * PAGE, &[0b1000_0011, 0xff], 9).collect::<Vec<_>>(),
            [2 * PAGE..7 * PAGE, 9 * PAGE..11 * PAGE]
        );
        assert_eq!(pages(PAGE, &[], 0).next(), Some(0..PAGE));
        assert_eq!(pages(PAGE, &[1], 1).next(), None);
    }

    #[test]
    fn copy_restore_skips_only_zero_filled_holes() -> Result<()> {
        let end = 512 * 1024 * 1024;
        let saved = Memory::new(
            end,
            vec![
                (PAGE, Bytes::from_static(&[7; PAGE])),
                (end - PAGE, Bytes::from_static(&[8; PAGE])),
            ],
            None,
        );
        for (initialized, expected) in [
            (0, vec![(PAGE, PAGE), (end - PAGE, PAGE)]),
            (13, vec![(0, 13), (PAGE, PAGE), (end - PAGE, PAGE)]),
            (
                2 * PAGE + 17,
                vec![(0, PAGE), (PAGE, PAGE), (2 * PAGE, 17), (end - PAGE, PAGE)],
            ),
        ] {
            let mut writes = Vec::new();
            saved.visit(initialized, |at, data| {
                writes.push((at, data.len()));
                Ok(())
            })?;
            assert_eq!(writes, expected);
        }
        Ok(())
    }

    #[test]
    fn sparse_restore_clears_initialized_holes_and_preserves_page_boundaries() -> Result<()> {
        let mut config = wasmtime::Config::new();
        config.shared_memory(true).wasm_threads(true);
        let engine = wasmtime::Engine::new(&config)?;
        let memory = || SharedMemory::new(&engine, wasmtime::MemoryType::shared(2, 2)?);
        let source = memory()?;
        let size = source.data_size();
        let mut expected = vec![0; size];
        // Entirely zero pages can occur even when Linux has no free map.
        for at in [0, PAGE - 1, ZERO.len() - 1, ZERO.len(), size - 1] {
            expected[at] = 17;
        }
        host::put(&source, 0, &expected)?;
        let saved = Tracker::default().capture(&source, None, 0, 0, None)?;
        assert_eq!(saved.retained(), 4 * PAGE);
        let mut wire = Vec::new();
        saved.encode(&mut wire)?;
        assert_eq!(wire, expected);
        let decoded = Memory::decode(&mut &wire[..], size, None)?;
        assert_eq!(decoded, saved);
        let restored = memory()?;
        let initialized = 2 * PAGE + 13;
        host::put(&restored, 0, &vec![23; initialized])?;
        // SAFETY: no guest is running on this fresh allocation.
        unsafe {
            decoded.restore(&restored, initialized, None, &mut Tracker::default())?;
        }
        assert_eq!(host::read(&restored, 0, size)?, expected);
        Ok(())
    }

    #[test]
    fn workspace_runs_are_sparse_bounded_and_ordered() -> Result<()> {
        let size = 100 * PAGE;
        let state = Memory::new(
            size,
            vec![
                (PAGE, vec![1; PAGE].into()),
                (99 * PAGE, vec![2; PAGE].into()),
            ],
            None,
        );
        let mut data = Vec::new();
        state.encode_sparse(&mut data)?;
        assert!(data.len() < 3 * PAGE);
        assert_eq!(
            Memory::decode_sparse(&mut data.as_slice(), size, None)?,
            state
        );
        assert!(Memory::decode_sparse(&mut &data[..data.len() - 1], size, None).is_err());
        assert!(Memory::decode_sparse(&mut data.as_slice(), size - PAGE, None).is_err());
        data[12 + PAGE..16 + PAGE].copy_from_slice(&0u32.to_le_bytes());
        assert!(Memory::decode_sparse(&mut data.as_slice(), size, None).is_err());
        Ok(())
    }

    #[test]
    fn portable_holes_preserve_offsets_and_exact_length() -> Result<()> {
        let size = 4 * ZERO.len() + 7;
        let state = Memory::new(
            size,
            vec![(PAGE, vec![12; PAGE].into()), (size - 2, vec![8].into())],
            None,
        );
        let mut wire = Vec::new();
        state.encode(&mut wire)?;
        assert_eq!(wire.len(), size);
        assert_eq!(wire[PAGE], 12);
        assert_eq!(&wire[size - 3..], &[0, 8, 0]);
        let decoded = Memory::decode(&mut &wire[..], size, None)?;
        assert_eq!(decoded.retained(), PAGE + 7);
        let mut copy = Vec::new();
        decoded.encode(&mut copy)?;
        assert_eq!(wire, copy);
        assert!(Memory::decode(&mut &wire[1..], size, None).is_err());
        Ok(())
    }
}
