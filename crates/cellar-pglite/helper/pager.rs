// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The pager exists only inside one single-threaded physical recovery.
//! A pinned file descriptor prevents identity reuse after unlink or rename.
//! A fault completes synchronously before the native read or write starts.

use anyhow::{ensure, Context, Result};
use cellar_pglite::{
    paging::{Plan, Range},
    send, Outcome, Reply,
};
use std::{
    cell::RefCell,
    collections::BTreeMap,
    fs::{File, OpenOptions},
    io::{self, Read},
    os::{
        fd::{AsFd, AsRawFd},
        unix::fs::MetadataExt,
    },
    path::Path,
};

unsafe extern "C" {
    fn cellar_paging(active: i32);

    fn cellar_fill(fd: i32, bytes: *const u8, len: usize, offset: i64) -> isize;
}

struct Relation {
    file: File,
    missing: BTreeMap<u64, (u32, Range)>,
}

struct Pager {
    pipe: File,
    relations: BTreeMap<(u64, u64), Relation>,
}

thread_local! {static PAGER:RefCell<Option<Pager>> = const { RefCell::new(None) };}

pub fn install(root: &Path) -> Result<()> {
    let plan: Plan = serde_json::from_reader(File::open(root.join("lazy.json"))?)?;
    let mut relations = BTreeMap::new();
    let mut paths = BTreeMap::new();
    for (index, range) in plan {
        range.piece.validate()?;
        let key = if let Some(key) = paths.get(&range.path) {
            *key
        } else {
            let file = OpenOptions::new()
                .write(true)
                .open(root.join("data").join(&range.path))?;
            let meta = file.metadata()?;
            let key = (meta.dev(), meta.ino());
            ensure!(
                relations
                    .insert(
                        key,
                        Relation {
                            file,
                            missing: BTreeMap::new()
                        }
                    )
                    .is_none(),
                "duplicate PostgreSQL overlay identity"
            );
            paths.insert(range.path.clone(), key);
            key
        };
        let relation = relations
            .get_mut(&key)
            .context("missing PostgreSQL file identity")?;
        let end = range
            .offset
            .checked_add(u64::from(range.piece.bytes))
            .context("overlay range overflow")?;
        ensure!(
            end <= relation.file.metadata()?.len()
                && relation
                    .missing
                    .insert(range.offset, (index, range))
                    .is_none(),
            "invalid PostgreSQL overlay range"
        );
    }
    ensure!(!relations.is_empty(), "empty PostgreSQL overlay");
    let pipe = File::from(io::stdin().as_fd().try_clone_to_owned()?);
    PAGER.with_borrow_mut(|pager| *pager = Some(Pager { pipe, relations }));
    // SAFETY: called once on the backend thread before the first native read.
    unsafe { cellar_paging(1) }
    Ok(())
}

impl Relation {
    fn hydrate(&mut self, pipe: &mut File, start: u64, end: u64) -> Result<()> {
        let floor = start.saturating_sub(cellar_pglite::archive::PIECE_SIZE as u64 - 1);
        while let Some((&at, _)) = self.missing.range(floor..end).next() {
            let (index, range) = self.missing.remove(&at).context("lost overlay range")?;
            send(
                pipe,
                &Reply {
                    sequence: 0,
                    result: Outcome::Page { index },
                    timing: Default::default(),
                },
            )?;
            let mut bytes = vec![0; range.piece.bytes as usize];
            pipe.read_exact(&mut bytes)?;
            range.piece.check(&bytes)?;
            let mut written = 0;
            while written < bytes.len() {
                let rest = &bytes[written..];
                // SAFETY: descriptor is pinned by self, bytes are live for
                // the call, and the declared range fits this file.
                let n = unsafe {
                    cellar_fill(
                        self.file.as_raw_fd(),
                        rest.as_ptr(),
                        rest.len(),
                        i64::try_from(at + written as u64)?,
                    )
                };
                ensure!(
                    n > 0 && n as usize <= rest.len(),
                    "PostgreSQL page hydration failed"
                );
                written += n as usize;
            }
        }
        Ok(())
    }
}

#[no_mangle]
extern "C" fn cellar_fault(device: u64, inode: u64, start: u64, end: u64) -> i32 {
    // Never unwind into the backend. A failed fault exits the helper in
    // the C caller, before it can observe an unmaterialized sparse extent.
    let loaded = PAGER.try_with(|pager| {
        let mut state = pager.try_borrow_mut()?;
        let pager = state.as_mut().context("inactive PostgreSQL pager")?;
        if let Some(relation) = pager.relations.get_mut(&(device, inode)) {
            relation.hydrate(&mut pager.pipe, start, end)?;
        }
        Ok::<(), anyhow::Error>(())
    });
    i32::from(!matches!(loaded, Ok(Ok(()))))
}

pub fn finish() -> Result<()> {
    PAGER.with_borrow_mut(|state| {
        let pager = state
            .as_mut()
            .context("missing lazy PostgreSQL activation")?;
        for relation in pager.relations.values_mut() {
            relation.hydrate(&mut pager.pipe, 0, u64::MAX)?;
        }
        // SAFETY: all deferred ranges have been checked on the sole thread.
        unsafe { cellar_paging(0) }
        *state = None;
        Ok(())
    })
}
