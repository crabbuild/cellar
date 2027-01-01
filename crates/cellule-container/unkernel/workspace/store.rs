// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The cell's SQLite head is authoritative. A fork references the same sealed
//! artifact until either head changes. No VM or async work inside transactions.
use super::{checkpoint::Commit, Claim, Retention, WorkspaceFenced};
use anyhow::{ensure, Context as _, Result};
use cellule::{
    asyncrt,
    sdk::{storage::SqlValue, Storage},
};
use rand::RngCore;
use serde_json::Value;

pub(super) const CHUNK: usize = 1024 * 1024;

pub(super) fn id() -> Result<String> {
    let mut bytes = [0; 16];
    asyncrt::rng("unkernel.workspace").try_fill_bytes(&mut bytes)?;
    Ok(hex::encode(bytes))
}

pub(super) struct Head {
    pub name: String,
    pub generation: i64,
    pub artifact: String,
    epoch: String,
    lease: String,
    pub(super) retention: Option<Retention>,
}

impl Head {
    pub fn claim(
        db: &Storage,
        name: &str,
        epoch: u64,
        claim: Claim<'_>,
        retention: Option<Retention>,
    ) -> Result<Self> {
        let lease = id()?;
        // Fixed-width text preserves ordering over the entire unsigned range.
        let epoch = format!("{epoch:016x}");
        db.transaction_sync(|tx| {
            let db = tx.storage();
            db.sql(
                "CREATE TABLE IF NOT EXISTS unkernel_workspaces (
                name TEXT PRIMARY KEY, epoch TEXT NOT NULL, lease TEXT NOT NULL,
                generation INTEGER NOT NULL, artifact TEXT NOT NULL)",
                &[],
            )?;
            db.sql(
                "CREATE TABLE IF NOT EXISTS unkernel_workspace_parts (
                artifact TEXT NOT NULL, part INTEGER NOT NULL, data BLOB NOT NULL,
                PRIMARY KEY(artifact,part))",
                &[],
            )?;
            db.sql(
                "CREATE TABLE IF NOT EXISTS unkernel_workspace_templates (
                name TEXT PRIMARY KEY, artifact TEXT NOT NULL)",
                &[],
            )?;
            db.sql(
                "CREATE TABLE IF NOT EXISTS unkernel_workspace_deltas (
                 artifact TEXT PRIMARY KEY, base TEXT NOT NULL, data BLOB NOT NULL)", &[],
            )?;
            db.sql(
                "CREATE INDEX IF NOT EXISTS unkernel_workspace_base ON unkernel_workspace_deltas(base)", &[],
            )?;
            let adding_name = match claim {
                Claim::Recover => false,
                Claim::Open if retention.is_some() => {
                    let (_, rows, _) = db.sql(
                        "SELECT 1 FROM unkernel_workspaces WHERE name=?",
                        &[name.into()],
                    )?;
                    rows.is_empty()
                }
                _ => true,
            };
            let mut args = vec![name.into(), epoch.clone().into(), lease.clone().into()];
            let sql = match claim {
                Claim::Create => {
                    "INSERT INTO unkernel_workspaces VALUES(?1,?2,?3,0,'')
                    RETURNING generation,artifact"
                }
                Claim::FromTemplate(template) => {
                    // Pin the same immutable artifact in this transaction.
                    // A missing source must never create a blank workspace.
                    args.push(template.into());
                    "INSERT INTO unkernel_workspaces
                    SELECT ?1,?2,?3,1,artifact FROM unkernel_workspace_templates
                    WHERE name=?4 ON CONFLICT(name) DO NOTHING
                    RETURNING generation,artifact"
                }
                Claim::Recover => {
                    "UPDATE unkernel_workspaces SET epoch=?2,lease=?3
                    WHERE name=?1 AND epoch<=?2 RETURNING generation,artifact"
                }
                Claim::Open => {
                    "INSERT INTO unkernel_workspaces VALUES(?1,?2,?3,0,'')
                    ON CONFLICT(name) DO UPDATE SET epoch=?2,lease=?3
                    WHERE epoch<=?2 RETURNING generation,artifact"
                }
            };
            let (_, rows, _) = db.sql(sql, &args)?;
            let row = rows.first().context(WorkspaceFenced)?;
            let generation = row[0].as_i64().context("invalid workspace generation")?;
            let artifact = row[1].as_str().context("invalid workspace artifact")?;
            ensure!(
                (generation == 0 && artifact.is_empty())
                    || (generation > 0
                        && artifact.len() == 32
                        && artifact.bytes().all(|b| b.is_ascii_hexdigit())),
                "invalid workspace head"
            );
            if let Some(limit) = retention.filter(|_| adding_name) {
                limit.check_names(db)?;
            }
            Ok(Self {
                retention,
                name: name.into(),
                epoch,
                lease,
                generation,
                artifact: artifact.into(),
            })
        })
    }

    fn expected(&self) -> [Value; 5] {
        [
            self.name.as_str().into(),
            self.epoch.as_str().into(),
            self.lease.as_str().into(),
            self.generation.into(),
            self.artifact.as_str().into(),
        ]
    }

    pub fn check(&self, db: &Storage) -> Result<()> {
        let (_, rows, _) = db.sql(
            "SELECT 1 FROM unkernel_workspaces
            WHERE name=? AND epoch=? AND lease=? AND generation=? AND artifact=?",
            &self.expected(),
        )?;
        ensure!(rows.len() == 1, WorkspaceFenced);
        Ok(())
    }

    pub fn read(db: &Storage, artifact: &str, max: usize) -> Result<Vec<u8>> {
        let mut bytes = Vec::new();
        // The cursor owns every blob. Reuse the first allocation, including
        // the common case where the sealed base fits in one SQLite row.
        Self::parts(db, artifact, max, |part| {
            if bytes.is_empty() {
                bytes = part;
            } else {
                bytes.extend_from_slice(&part);
            }
        })?;
        Ok(bytes)
    }

    pub fn parts(
        db: &Storage,
        artifact: &str,
        max: usize,
        mut visit: impl FnMut(Vec<u8>),
    ) -> Result<()> {
        let mut cursor = db.sql_cursor(
            "SELECT part,data FROM unkernel_workspace_parts
            WHERE artifact=? ORDER BY part",
            &[artifact.into()],
        )?;
        let mut total = 0usize;
        while let Some(row) = cursor.next_raw()? {
            let Ok([SqlValue::Integer(index), SqlValue::Blob(part)]) = <[_; 2]>::try_from(row)
            else {
                anyhow::bail!("invalid workspace part");
            };
            ensure!(
                total.is_multiple_of(CHUNK)
                    && index == (total / CHUNK) as i64
                    && (1..=CHUNK).contains(&part.len())
                    && part.len() <= max - total,
                "invalid workspace part"
            );
            total += part.len();
            visit(part);
        }
        ensure!(total > 0, "missing workspace checkpoint");
        Ok(())
    }

    pub fn delta(db: &Storage, artifact: &str) -> Result<Option<(String, Vec<u8>)>> {
        let mut cursor = db.sql_cursor(
            "SELECT base,data FROM unkernel_workspace_deltas WHERE artifact=?",
            &[artifact.into()],
        )?;
        let Some(row) = cursor.next_raw()? else {
            return Ok(None);
        };
        let Ok([SqlValue::Text(id), SqlValue::Blob(data)]) = <[_; 2]>::try_from(row) else {
            anyhow::bail!("invalid workspace delta");
        };
        ensure!(
            id.len() == 32
                && id.bytes().all(|b| b.is_ascii_hexdigit())
                && id != artifact
                && (1..=CHUNK).contains(&data.len()),
            "invalid workspace delta"
        );
        Ok(Some((id, data)))
    }

    pub fn fork_many(&self, db: &Storage, names: &[&str]) -> Result<Vec<Self>> {
        ensure!(self.generation > 0, "no committed workspace checkpoint");
        let mut heads = Vec::with_capacity(names.len());
        for &name in names {
            heads.push(Self {
                retention: self.retention,
                name: name.into(),
                generation: 1,
                epoch: self.epoch.clone(),
                lease: id()?,
                artifact: self.artifact.clone(),
            });
        }
        db.transaction_sync(|tx| {
            let db = tx.storage();
            self.check(db)?;
            for head in &heads {
                db.sql(
                    "INSERT INTO unkernel_workspaces VALUES(?,?,?,?,?)",
                    &head.expected(),
                )?;
            }
            if let Some(limit) = self.retention {
                limit.check_names(db)?;
            }
            Ok(heads)
        })
    }

    // Both publication paths install the sealed parts in the same transaction
    // as the head. A live fork has no previous child artifact to collect.
    fn write_capture(db: &Storage, commit: &Commit) -> Result<()> {
        let artifact = commit.artifact.as_str();
        if commit.base.id != artifact {
            commit.base.verify(db)?;
            let mut insert = db.sql_cursor(
                "INSERT INTO unkernel_workspace_deltas VALUES(?,?,?)",
                &[
                    artifact.into(),
                    commit.base.id.as_str().into(),
                    commit.bytes.clone().into(),
                ],
            )?;
            ensure!(
                insert.next_raw()?.is_none() && insert.rows_written() == 1,
                "workspace delta not written"
            );
        } else {
            for (index, data) in commit.bytes.chunks(CHUNK).enumerate() {
                let mut insert = db.sql_cursor(
                    "INSERT INTO unkernel_workspace_parts VALUES(?,?,?)",
                    &[artifact.into(), (index as i64).into(), data.to_vec().into()],
                )?;
                ensure!(
                    insert.next_raw()?.is_none() && insert.rows_written() == 1,
                    "workspace part not written"
                );
            }
        }
        Ok(())
    }

    pub fn fork_capture(&self, db: &Storage, name: &str, commit: &Commit) -> Result<Self> {
        let child = Self {
            name: name.into(),
            epoch: self.epoch.clone(),
            lease: id()?,
            generation: 1,
            artifact: commit.artifact.clone(),
            retention: self.retention,
        };
        db.transaction_sync(|tx| {
            let db = tx.storage();
            self.check(db)?;
            db.sql(
                "INSERT INTO unkernel_workspaces VALUES(?,?,?,?,?)",
                &child.expected(),
            )?;
            Self::write_capture(db, commit)?;
            if let Some(limit) = self.retention {
                limit.check_names(db)?;
                limit.check_bytes(db)?;
            }
            Ok(child)
        })
    }

    // The compare-and-swap and reclamation run in the same transaction as
    // the chunk inserts. A failed publication leaves the old head intact.
    pub fn publish(&self, db: &Storage, commit: &Commit) -> Result<()> {
        let artifact = commit.artifact.as_str();
        let generation = self
            .generation
            .checked_add(1)
            .context("workspace generation exhausted")?;
        db.transaction_sync(|tx| {
            let db = tx.storage();
            let mut args = self.expected().to_vec();
            args.extend([Value::from(generation), Value::from(artifact)]);
            let (_, rows, _) = db.sql(
                "UPDATE unkernel_workspaces SET generation=?6,artifact=?7
                WHERE name=?1 AND epoch=?2 AND lease=?3 AND generation=?4 AND artifact=?5
                RETURNING generation",
                &args,
            )?;
            ensure!(rows.len() == 1, WorkspaceFenced);
            // Release the old delta's overflow pages before allocating its
            // replacement. The CAS above and the insert below share one
            // rollback boundary. The new base must survive even if no other
            // head or template pins it between these two statements.
            Self::collect_except(db, &self.artifact, Some(&commit.base.id))?;
            Self::write_capture(db, commit)?;
            if let Some(limit) = self.retention {
                limit.check_bytes(db)?;
            }
            Ok(())
        })
    }

    pub fn delete(&self, db: &Storage) -> Result<()> {
        db.transaction_sync(|tx| {
            let db = tx.storage();
            let (_, rows, _) = db.sql(
                "DELETE FROM unkernel_workspaces
                WHERE name=? AND epoch=? AND lease=? AND generation=? AND artifact=?
                RETURNING generation",
                &self.expected(),
            )?;
            ensure!(rows.len() == 1, WorkspaceFenced);
            Self::collect(db, &self.artifact)
        })
    }

    pub fn collect(db: &Storage, artifact: &str) -> Result<()> {
        Self::collect_except(db, artifact, None)
    }

    fn collect_except(db: &Storage, artifact: &str, keep_base: Option<&str>) -> Result<()> {
        if artifact.is_empty() || Some(artifact) == keep_base {
            return Ok(());
        }
        let (_, removed, _) = db.sql(
            "DELETE FROM unkernel_workspace_deltas WHERE artifact=?1
                AND NOT EXISTS (SELECT 1 FROM unkernel_workspaces WHERE artifact=?1)
                AND NOT EXISTS (SELECT 1 FROM unkernel_workspace_templates WHERE artifact=?1)
                RETURNING base",
            &[artifact.into()],
        )?;
        let base = match removed.first() {
            Some(row) => row[0].as_str().context("invalid workspace base")?,
            None => artifact,
        };
        if Some(base) == keep_base {
            return Ok(());
        }
        db.sql(
            "DELETE FROM unkernel_workspace_parts WHERE artifact=?1
                AND NOT EXISTS (SELECT 1 FROM unkernel_workspace_deltas WHERE base=?1)
                AND NOT EXISTS (SELECT 1 FROM unkernel_workspaces WHERE artifact=?1)
                AND NOT EXISTS (SELECT 1 FROM unkernel_workspace_templates WHERE artifact=?1)",
            &[base.into()],
        )?;
        Ok(())
    }
}
