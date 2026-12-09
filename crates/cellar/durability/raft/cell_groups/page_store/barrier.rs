// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Pack syncs and the directory barrier that deferred page batches owe. A root
//! referencing such a pack must not become durable before its barrier settles.

use super::{pack::Pack, ManifestError};
use cellar_ltx::{FileSystem, HostFile};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, Ordering},
        Arc, Mutex,
    },
};

#[derive(Default)]
struct Owed {
    // A pack whose file sync already ran owes only the directory barrier.
    packs: Vec<(Arc<Pack>, Option<HostFile>)>,
    generation: u64,
}

pub(super) struct PackBarriers {
    directory: PathBuf,
    filesystem: Arc<dyn FileSystem>,
    owed: Mutex<Owed>,
    settled: AtomicU64,
    // Serializes settles; taken before `owed`, never inside it.
    settling: Mutex<()>,
    // A failed settle leaves packs uncertain; the owning store refuses.
    failed: AtomicBool,
}

impl PackBarriers {
    pub(super) fn new(directory: PathBuf, filesystem: Arc<dyn FileSystem>) -> Self {
        Self {
            directory,
            filesystem,
            owed: Mutex::new(Owed::default()),
            settled: AtomicU64::new(0),
            settling: Mutex::new(()),
            failed: AtomicBool::new(false),
        }
    }

    pub(super) fn failed(&self) -> bool {
        self.failed.load(Ordering::Acquire)
    }

    fn owed(&self) -> Result<std::sync::MutexGuard<'_, Owed>, ManifestError> {
        self.owed.lock().map_err(|_| ManifestError::Quarantined)
    }

    pub(super) fn owes(&self, pack: &Arc<Pack>) -> Result<bool, ManifestError> {
        Ok(self
            .owed()?
            .packs
            .iter()
            .any(|(owed, _)| Arc::ptr_eq(owed, pack)))
    }

    pub(super) fn register(
        &self,
        packs: Vec<(Arc<Pack>, Option<HostFile>)>,
    ) -> Result<(), ManifestError> {
        if packs.is_empty() {
            return Ok(());
        }
        let mut owed = self.owed()?;
        owed.packs.extend(packs);
        owed.generation += 1;
        Ok(())
    }

    pub(super) fn barrier(self: &Arc<Self>) -> Result<PageBarrier, ManifestError> {
        Ok(PageBarrier {
            generation: self.owed()?.generation,
            owed: self.clone(),
        })
    }

    pub(super) fn settle_all(&self) -> Result<(), ManifestError> {
        let generation = self.owed()?.generation;
        self.settle_through(generation)
    }

    fn settle_through(&self, generation: u64) -> Result<(), ManifestError> {
        if self.settled.load(Ordering::Acquire) >= generation {
            return Ok(());
        }
        let _turn = self
            .settling
            .lock()
            .map_err(|_| ManifestError::Quarantined)?;
        if self.settled.load(Ordering::Acquire) >= generation {
            return Ok(());
        }
        if self.failed() {
            return Err(ManifestError::Quarantined);
        }
        let (mut packs, through) = {
            let mut owed = self.owed()?;
            (std::mem::take(&mut owed.packs), owed.generation)
        };
        let synced = (|| {
            for (_, file) in &mut packs {
                if let Some(file) = file {
                    file.sync_all()?;
                }
            }
            if !packs.is_empty() {
                self.filesystem.sync_all(&self.directory)?;
            }
            Ok::<_, std::io::Error>(())
        })();
        if let Err(error) = synced {
            self.failed.store(true, Ordering::Release);
            return Err(error.into());
        }
        for (pack, _) in &packs {
            pack.persisted.store(true, Ordering::Release);
        }
        self.settled.fetch_max(through, Ordering::AcqRel);
        Ok(())
    }
}

/// The owed pack syncs of one page store at an observed generation.
#[derive(Clone)]
pub(crate) struct PageBarrier {
    owed: Arc<PackBarriers>,
    generation: u64,
}

impl PageBarrier {
    pub(crate) fn settled(&self) -> bool {
        self.owed.settled.load(Ordering::Acquire) >= self.generation
    }

    /// Sync on the caller's blocking owner. A failure leaves the store failed.
    pub(crate) fn settle(&self) -> Result<(), ManifestError> {
        self.owed.settle_through(self.generation)
    }
}
