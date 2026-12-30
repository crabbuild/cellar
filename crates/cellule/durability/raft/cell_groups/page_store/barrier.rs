// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Pack syncs and the directory barrier that deferred page batches owe. A root
//! referencing such a pack must not become durable before its barrier settles.

use super::{pack::Pack, ManifestError};
use cellule_ltx::{FileSystem, HostFile};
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
    // Totals for this exact queue. Sampling pressure on every apply must
    // stay constant-time as the unsealed suffix grows.
    pages: usize,
    bytes: u64,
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

    pub(super) fn register(
        &self,
        packs: Vec<(Arc<Pack>, Option<HostFile>)>,
    ) -> Result<(), ManifestError> {
        if packs.is_empty() {
            return Ok(());
        }
        let mut owed = self.owed()?;
        for (pack, _) in &packs {
            pack.owed.store(true, Ordering::Release);
            owed.pages += pack.records.len();
            owed.bytes += pack.length;
        }
        owed.packs.extend(packs);
        owed.generation += 1;
        Ok(())
    }

    /// Observe the owed syncs beside the quota the store has left to charge.
    pub(super) fn barrier(
        self: &Arc<Self>,
        free_pages: usize,
        free_bytes: u64,
    ) -> Result<PageBarrier, ManifestError> {
        let owed = self.owed()?;
        Ok(PageBarrier {
            generation: owed.generation,
            crowded: owed.pages != 0 && (owed.pages >= free_pages || owed.bytes >= free_bytes),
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
            owed.pages = 0;
            owed.bytes = 0;
            (std::mem::take(&mut owed.packs), owed.generation)
        };
        let synced = (|| {
            sync_owed_packs(&mut packs)?;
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
            pack.owed.store(false, Ordering::Release);
        }
        self.settled.fetch_max(through, Ordering::AcqRel);
        Ok(())
    }
}

const MAX_PARALLEL_SYNC_WORKERS: usize = 16;

fn sync_owed_packs(packs: &mut [(Arc<Pack>, Option<HostFile>)]) -> std::io::Result<()> {
    let mut handles: Vec<&mut HostFile> = packs
        .iter_mut()
        .filter_map(|(_, file)| file.as_mut())
        .collect();
    if handles.len() < 2 {
        for file in handles {
            file.sync_all()?;
        }
        return Ok(());
    }
    let workers = handles.len().min(MAX_PARALLEL_SYNC_WORKERS);
    let chunk_size = handles.len().div_ceil(workers);
    let failed = AtomicBool::new(false);
    let first_error: Mutex<Option<std::io::Error>> = Mutex::new(None);
    let run_chunk = |chunk: &mut [&mut HostFile]| {
        for file in chunk {
            if failed.load(Ordering::Acquire) {
                break;
            }
            if let Err(error) = file.sync_all() {
                failed.store(true, Ordering::Release);
                if let Ok(mut slot) = first_error.lock() {
                    if slot.is_none() {
                        *slot = Some(error);
                    }
                }
                break;
            }
        }
    };
    let mut chunks = handles.chunks_mut(chunk_size);
    let first = chunks.next();
    std::thread::scope(|scope| {
        for chunk in chunks {
            scope.spawn(move || run_chunk(chunk));
        }
        if let Some(chunk) = first {
            run_chunk(chunk);
        }
    });
    if let Some(error) = first_error
        .into_inner()
        .unwrap_or_else(|error| error.into_inner())
    {
        return Err(error);
    }
    Ok(())
}

/// The owed pack syncs of one page store at an observed generation.
#[derive(Clone)]
pub(crate) struct PageBarrier {
    owed: Arc<PackBarriers>,
    generation: u64,
    crowded: bool,
}

impl PageBarrier {
    pub(crate) fn settled(&self) -> bool {
        self.owed.settled.load(Ordering::Acquire) >= self.generation
    }

    /// Whether the packs still owed here hold at least as much of the store's
    /// page or byte quota as they left free. Live collection skips an owed
    /// pack, so only settling can keep further deferred roots within quota.
    pub(crate) fn crowded(&self) -> bool {
        self.crowded && !self.settled()
    }

    /// Sync on the caller's blocking owner. A failure leaves the store failed.
    pub(crate) fn settle(&self) -> Result<(), ManifestError> {
        self.owed.settle_through(self.generation)
    }
}
