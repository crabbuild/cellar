// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The retained frontier belongs to the physical slot. SQL cannot change it.
//! Check the whole database, including indexes and TOAST, while rollback
//! can still refuse the write. Aborted transactions can also leave WAL.

use crate::{native::Backend, protocol::Failure};
use anyhow::{ensure, Context, Result};
use cellar_pglite::{limits::StorageLimits, wal::Lsn};

pub(super) struct Budget {
    pub retained: Lsn,
    pub limits: StorageLimits,
}

impl Budget {
    pub fn check_database(&self, db: &mut Backend) -> Result<()> {
        let bytes: u64 = db
            .text("SELECT pg_catalog.pg_database_size(pg_catalog.current_database())::text")?
            .parse()?;
        if bytes > self.limits.database_bytes {
            return Err(Failure {
                code: "53100".into(),
                message: "PostgreSQL database quota exceeded".into(),
            }
            .into());
        }
        // One permanent relation may acquire a main, free-space and
        // visibility fork. Count indexes, TOAST and catalogs too. Leave
        // room in the 65,536-entry inventory for segments, shared files,
        // other databases, and two inventories in one delta descriptor.
        let relations: u64 = db
            .text("SELECT count(*)::text FROM pg_catalog.pg_class WHERE relfilenode <> 0")?
            .parse()?;
        if relations > 8192 {
            return Err(Failure {
                code: "53100".into(),
                message: "PostgreSQL physical relation quota exceeded".into(),
            }
            .into());
        }
        Ok(())
    }

    pub fn check_write(&self, db: &mut Backend) -> Result<()> {
        self.check_database(db)?;
        let insert = db
            .text("SELECT pg_catalog.pg_current_wal_insert_lsn()::text")?
            .parse()?;
        // Leave space for commit and page headers. The host also checks the
        // actual flushed end before it can publish a successful outcome.
        let remaining = self.limits.wal_bytes.saturating_sub(self.distance(insert)?);
        if remaining < 1024 * 1024 {
            return Err(Failure {
                code: "53100".into(),
                message: "PostgreSQL retained WAL limit exceeded".into(),
            }
            .into());
        }
        Ok(())
    }

    fn distance(&self, at: Lsn) -> Result<u64> {
        at.0.checked_sub(self.retained.0)
            .context("PostgreSQL WAL behind retention slot")
    }

    pub fn check_flush(&self, flushed: Lsn) -> Result<()> {
        ensure!(
            self.distance(flushed)? <= self.limits.wal_bytes,
            "PostgreSQL commit crossed retained WAL limit"
        );
        Ok(())
    }
}
