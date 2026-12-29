// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A private 9P working copy per disposable job. SQLite generations fence
//! concurrent writers. Live descriptor grants deliberately bypass this path.
use super::{wasm::Input, Job, Unkernel};
use crate::Validation;
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{containers::ExecOutput, storage::SqlValue, Context, Storage};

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
    pub async fn run_shared(&self, ctx: &Context, name: &str, mut job: Job) -> Result<ExecOutput> {
        super::volume::validate(name)?;
        ensure!(job.input.is_none() && job.volume.is_none(), Validation);
        let authority = ctx.container_provider_authority()?;
        authority.check(ctx)?;
        let db = ctx.storage()?;
        db.sql("CREATE TABLE IF NOT EXISTS unkernel_shares(name TEXT PRIMARY KEY,generation INTEGER NOT NULL)",&[])?;
        db.sql("CREATE TABLE IF NOT EXISTS unkernel_share_files(
            share TEXT NOT NULL,name TEXT NOT NULL,data BLOB NOT NULL,PRIMARY KEY(share,name)) WITHOUT ROWID",&[])?;
        let (version, working) = db.transaction_sync(|tx| {
            let db = tx.storage();
            let version = generation(db, name)?;
            let mut cursor = db.sql_cursor(
                "SELECT name,data FROM unkernel_share_files WHERE share=? ORDER BY name",
                &[name.into()],
            )?;
            let mut files = Vec::new();
            let mut remaining = 8usize << 20;
            while let Some(row) = cursor.next_raw()? {
                let Ok([SqlValue::Text(file), SqlValue::Blob(bytes)]) = <[_; 2]>::try_from(row)
                else {
                    anyhow::bail!("invalid share entry");
                };
                ensure!(version > 0 && files.len() < 128, Validation);
                remaining = remaining
                    .checked_sub(bytes.len())
                    .context("oversized share")?;
                files.push((file, bytes));
            }
            Ok((version, Input::private(files)?))
        })?;
        job.input = Some(working.clone());
        let output = self.run(ctx, job).await?;
        if output.exit_code != 0 {
            return Ok(output);
        }
        authority.before_effect(ctx).await?;
        let files = working.contents()?;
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
            db.sql(
                "DELETE FROM unkernel_share_files WHERE share=?",
                &[name.into()],
            )?;
            for (file, bytes) in files {
                let mut insert = db.sql_cursor(
                    "INSERT INTO unkernel_share_files(share,name,data) VALUES(?,?,?)",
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
