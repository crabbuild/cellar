// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Admission bounds shared by the host and the matching native backend.
//! SQL database size excludes other databases in the private cluster.
//! Use separate allowances for system files, redo, and working space.

use crate::{archive::MAX_BASE, wal::SEGMENT_SIZE};
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};

const MIB: u64 = 1024 * 1024;
const GIB: u64 = 1024 * MIB;
pub const CLUSTER_HEADROOM: u64 = GIB;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StorageLimits {
    /// Includes the application's tables, indexes, TOAST and database catalogs.
    pub database_bytes: u64,
    /// Maximum WAL distance from the slot before another publication is mandatory.
    pub wal_bytes: u64,
    /// Rebase after this much WAL beyond the latest physical backup.
    pub recovery_wal_bytes: u64,
    /// Free space to leave for the OS and other services on the data volume.
    pub min_free_bytes: u64,
}

impl Default for StorageLimits {
    fn default() -> Self {
        Self {
            database_bytes: 12 * GIB,
            wal_bytes: 256 * MIB,
            recovery_wal_bytes: 2 * GIB,
            min_free_bytes: 512 * MIB,
        }
    }
}

impl StorageLimits {
    pub fn validate(self) -> Result<Self> {
        ensure!(
            (16 * MIB..=MAX_BASE - CLUSTER_HEADROOM).contains(&self.database_bytes),
            "PostgreSQL database quota leaves insufficient cluster headroom"
        );
        ensure!(
            (SEGMENT_SIZE..=GIB).contains(&self.wal_bytes)
                && (self.wal_bytes * 2..=MAX_BASE).contains(&self.recovery_wal_bytes),
            "invalid PostgreSQL WAL limits"
        );
        ensure!(
            self.min_free_bytes >= SEGMENT_SIZE && self.min_free_bytes <= u64::MAX / 2,
            "invalid PostgreSQL free space floor"
        );
        Ok(self)
    }

    /// Includes the last group that trips the rebase threshold, the base's
    /// segment prefix, a possible WAL switch and PostgreSQL scratch files.
    pub fn recovery_space(self) -> Result<u64> {
        self.validate()?;
        Ok(self.database_bytes
            + CLUSTER_HEADROOM
            + self.recovery_wal_bytes
            + self.wal_bytes
            + 3 * SEGMENT_SIZE)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bounds_leave_room_for_the_next_base_and_reject_overflow() {
        let limits = StorageLimits::default();
        assert!(
            limits.recovery_space().unwrap() > limits.database_bytes + limits.recovery_wal_bytes
        );
        for invalid in [
            StorageLimits {
                database_bytes: MAX_BASE,
                ..limits
            },
            StorageLimits {
                wal_bytes: u64::MAX,
                ..limits
            },
            StorageLimits {
                min_free_bytes: 0,
                ..limits
            },
            StorageLimits {
                recovery_wal_bytes: limits.wal_bytes,
                ..limits
            },
        ] {
            assert!(invalid.recovery_space().is_err());
        }
    }
}
