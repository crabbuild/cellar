// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Account for simultaneous restores before claiming an archive. The host
//! owns one data directory, and each new activation must fit alongside all
//! outstanding reservations. The OS can still allocate space to unrelated
//! processes, so admission also checks the free space floor at write time.

use super::Key;
use crate::asyncrt;
use anyhow::{ensure, Context, Result};
use cellar_pglite::limits::StorageLimits;
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex},
};

#[derive(Default, Clone)]
pub(super) struct Pool(Arc<Mutex<HashMap<Key, Allocation>>>);

struct Allocation {
    volume: u128,
    bytes: u64,
}

pub(super) struct Reservation {
    pool: Pool,
    key: Key,
}

impl Drop for Reservation {
    fn drop(&mut self) {
        self.pool
            .0
            .lock()
            .expect("PostgreSQL reservation lock poisoned")
            .remove(&self.key);
    }
}

fn capacity(path: &Path) -> Result<(u128, u64)> {
    let stats = nix::sys::statvfs::statvfs(path).context("read PostgreSQL volume capacity")?;
    let bytes = u128::from(stats.blocks_available()) * u128::from(stats.fragment_size());
    Ok((u128::from(stats.filesystem_id()), u64::try_from(bytes)?))
}

impl Pool {
    pub async fn reserve(
        &self,
        key: Key,
        root: &Path,
        limits: StorageLimits,
        copies: u64,
    ) -> Result<Reservation> {
        let path = root.to_owned();
        let fs = asyncrt::fs();
        let (volume, free) = asyncrt::blocking(move || {
            fs.create_dir_all(&path)?;
            capacity(&path)
        })
        .await??;
        let needed = limits
            .recovery_space()?
            .checked_mul(copies)
            .context("PostgreSQL staging reservation overflow")?;
        self.claim(key, volume, needed, free, limits.min_free_bytes)
    }

    fn claim(
        &self,
        key: Key,
        volume: u128,
        bytes: u64,
        free: u64,
        floor: u64,
    ) -> Result<Reservation> {
        let mut pending = self.0.lock().expect("PostgreSQL reservation lock poisoned");
        ensure!(
            !pending.contains_key(&key),
            "duplicate PostgreSQL activation"
        );
        let required = pending
            .values()
            .filter(|allocation| allocation.volume == volume)
            .try_fold(bytes, |total, allocation| {
                total.checked_add(allocation.bytes)
            })
            .context("PostgreSQL reservations overflow")?;
        ensure!(
            free.saturating_sub(floor) >= required,
            "insufficient PostgreSQL restore space"
        );
        pending.insert(key.clone(), Allocation { volume, bytes });
        Ok(Reservation {
            pool: self.clone(),
            key,
        })
    }
}

pub(super) fn admit_write(path: &Path, limits: StorageLimits) -> Result<bool> {
    Ok(capacity(path)?.1.saturating_sub(limits.min_free_bytes) >= limits.wal_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reservations_exclude_duplicate_owners_and_release_on_drop() -> Result<()> {
        let pool = Pool::default();
        let a = ("a".to_owned(), 1);
        let b = ("b".to_owned(), 1);
        let held = pool.claim(a.clone(), 1, 50, 100, 10)?;
        assert!(pool.claim(a.clone(), 1, 1, 100, 10).is_err());
        assert!(pool.claim(b.clone(), 1, 41, 100, 10).is_err());
        assert!(pool.claim(b.clone(), 1, u64::MAX, u64::MAX, 0).is_err());
        // A separate standby volume has its own space budget.
        let secondary = pool.claim(b.clone(), 2, 90, 100, 10)?;
        drop(secondary);
        drop(held);
        let _second = pool.claim(b, 1, 90, 100, 10)?;
        assert!(pool.claim(a, 1, 1, 100, 10).is_err());
        Ok(())
    }
}
