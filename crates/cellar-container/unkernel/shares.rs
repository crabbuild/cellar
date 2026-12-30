// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A private 9P working copy per disposable job. SQLite generations fence
//! concurrent writers. Live descriptor grants deliberately bypass this path.
use super::{wasm::Input, Job, Unkernel};
use crate::Validation;
use anyhow::{ensure, Context as _, Result};
use cellar::sdk::{containers::ExecOutput, storage::SqlValue, Context, Storage};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

/// Bounds for one cell-owned 9P tree. Detached files and removed names
/// remain charged until the guest unmounts. Host grants have fixed limits.
#[derive(Clone, Copy, Debug)]
pub struct ShareLimits {
    pub(super) entries: usize,
    pub(super) bytes: usize,
}

impl Default for ShareLimits {
    fn default() -> Self {
        Self {
            entries: 128,
            bytes: 8 << 20,
        }
    }
}

impl ShareLimits {
    /// Permit 1–4,096 names and 1–64 MiB of combined payloads.
    /// Individual files remain limited to 8 MiB. Reserve additional
    /// memory for paths, file handles, SQLite and the guest itself.
    pub fn new(entries: usize, mib: usize) -> Result<Self> {
        ensure!(
            (1..=4096).contains(&entries) && (1..=64).contains(&mib),
            Validation
        );
        Ok(Self {
            entries,
            bytes: mib << 20,
        })
    }
}

fn generation(db: &Storage, name: &str) -> Result<i64> {
    let (_, rows, _) = db.sql(
        "SELECT generation FROM unkernel_shares WHERE name=?",
        &[name.into()],
    )?;
    let Some(row) = rows.first() else {
        return Ok(0);
    };
    row[0]
        .as_i64()
        .filter(|n| *n > 0)
        .context("invalid share generation")
}

impl Unkernel {
    /// Mount a cell-owned directory tree at /mnt/input. A fresh share
    /// starts empty. After a zero exit and clean unmount, atomically commit
    /// up to 128 entries and 8 MiB. Symbolic links resolve inside Linux and
    /// count toward both limits. Hard links share one payload and each
    /// consume a directory entry. Failed calls discard their copies.
    pub async fn run_shared(&self, ctx: &Context, name: &str, job: Job) -> Result<ExecOutput> {
        self.run_shared_with_limits(ctx, name, job, ShareLimits::default())
            .await
    }

    /// Mount a private working tree under explicit admission limits.
    /// A smaller grant refuses an existing oversized tree before guest boot.
    /// A successful unmount publishes only changed rows and a new generation.
    pub async fn run_shared_with_limits(
        &self,
        ctx: &Context,
        name: &str,
        mut job: Job,
        limits: ShareLimits,
    ) -> Result<ExecOutput> {
        super::volume::validate(name)?;
        ensure!(job.input.is_none() && job.volume.is_none(), Validation);
        let authority = ctx.container_provider_authority()?;
        authority.check(ctx)?;
        let db = ctx.storage()?;
        db.sql("CREATE TABLE IF NOT EXISTS unkernel_shares(name TEXT PRIMARY KEY,generation INTEGER NOT NULL)",&[])?;
        db.sql("CREATE TABLE IF NOT EXISTS unkernel_share_files(
            share TEXT NOT NULL,name TEXT NOT NULL,data BLOB NOT NULL,PRIMARY KEY(share,name)) WITHOUT ROWID",&[])?;
        let (version, working, mut original) = db.transaction_sync(|tx| {
            let db = tx.storage();
            let version = generation(db, name)?;
            let mut cursor = db.sql_cursor(
                "SELECT name,data FROM unkernel_share_files WHERE share=? ORDER BY name",
                &[name.into()],
            )?;
            let mut files = Vec::new();
            let mut remaining = limits.bytes;
            let mut original = BTreeMap::new();
            while let Some(row) = cursor.next_raw()? {
                let Ok([SqlValue::Text(file), SqlValue::Blob(bytes)]) = <[_; 2]>::try_from(row)
                else {
                    anyhow::bail!("invalid share entry");
                };
                ensure!(version > 0 && files.len() < limits.entries, Validation);
                remaining = remaining
                    .checked_sub(bytes.len())
                    .context("oversized share")?;
                original.insert(file.clone(), Sha256::digest(&bytes));
                files.push((file, bytes));
            }
            Ok((
                version,
                Input::private_with_limits(files, limits)?,
                original,
            ))
        })?;
        job.input = Some(working.clone());
        let output = self.run(ctx, job).await?;
        if output.exit_code != 0 {
            return Ok(output);
        }
        // Keep only fixed-size digests of the original payloads. A rename
        // or mode change also changes the encoded record name.
        let mut files = working.contents()?;
        files.retain(|(file, bytes)| {
            original
                .remove(file)
                .is_none_or(|old| old != Sha256::digest(bytes))
        });
        authority.before_effect(ctx).await?;
        db.transaction_sync(|tx| {
            let db = tx.storage();
            ensure!(
                generation(db, name)? == version,
                "share changed during execution"
            );
            let next = version
                .checked_add(1)
                .context("share generation exhausted")?;
            db.sql(
                "INSERT INTO unkernel_shares(name,generation) VALUES(?,?)
                    ON CONFLICT(name) DO UPDATE SET generation=excluded.generation",
                &[name.into(), next.into()],
            )?;
            for removed in original.into_keys() {
                let mut delete = db.sql_cursor(
                    "DELETE FROM unkernel_share_files WHERE share=? AND name=?",
                    &[name.into(), removed.into()],
                )?;
                ensure!(
                    delete.next_raw()?.is_none() && delete.rows_written() == 1,
                    "share delete failed"
                );
            }
            for (file, bytes) in files {
                let mut insert = db.sql_cursor(
                    "INSERT INTO unkernel_share_files(share,name,data) VALUES(?,?,?)
                     ON CONFLICT(share,name) DO UPDATE SET data=excluded.data",
                    &[name.into(), file.into(), SqlValue::Blob(bytes)],
                )?;
                ensure!(
                    insert.next_raw()?.is_none() && insert.rows_written() == 1,
                    "share write failed"
                );
            }
            Ok(())
        })?;
        db.sync().await?;
        authority.check(ctx)?;
        Ok(output)
    }
}

#[cfg(unix)]
impl Job {
    /// Pin a host-selected set of existing regular files beneath an already
    /// opened trusted directory. Pass relative paths during host setup.
    /// Ancestors count toward the 128 entries. Links and paths crossing
    /// filesystems are refused. Guest names cannot select additional files.
    /// Live writes survive guest failure or rollback.
    /// Use only with disposable run, never receipts, templates or workspaces.
    pub fn host_files(
        mut self,
        root: &std::fs::File,
        names: &[String],
        writable: bool,
    ) -> Result<Self> {
        ensure!(self.input.is_none(), Validation);
        self.input = Some(Input::live(root, names, writable)?);
        Ok(self)
    }

    /// Grant every existing regular file, including hidden files, below an
    /// open trusted directory. Pin the tree during synchronous host setup.
    /// Up to 128 entries and 8 MiB are allowed. Links, special files and
    /// filesystem crossings are rejected. Contents stay live, names are
    /// fixed. Writable grants survive cancellation and failed commands.
    pub fn host_directory(mut self, root: &std::fs::File, writable: bool) -> Result<Self> {
        ensure!(self.input.is_none(), Validation);
        self.input = Some(Input::directory(root, writable)?);
        Ok(self)
    }
}
