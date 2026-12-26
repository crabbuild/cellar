// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Volume publication is a generation-checked SQLite write in the owning cell.
use super::{
    wasm::{Disk, MAX_IMAGE},
    Unkernel,
};
use crate::Validation;
use anyhow::{ensure, Context as _, Result};
use cellar::sdk::{storage::SqlValue, Context, Storage, TransactionStorage};

// Leave room for row metadata under the default SQLite value and cursor limits.
const CHUNK: usize = 1024 * 1024;

pub(super) fn validate(name: &str) -> Result<()> {
    ensure!(
        (1..=128).contains(&name.len()) && !name.contains('\0'),
        Validation
    );
    Ok(())
}

fn open(context: &Context, name: &str) -> Result<Storage> {
    validate(name)?;
    context.container_provider_authority()?;
    let db = context.storage()?;
    db.sql(
        "CREATE TABLE IF NOT EXISTS unkernel_volumes (
        name TEXT NOT NULL, snapshot TEXT NOT NULL, generation INTEGER NOT NULL,
        part INTEGER NOT NULL, image BLOB NOT NULL, PRIMARY KEY(name,snapshot,part))",
        &[],
    )?;
    Ok(db)
}

fn read(db: &Storage, name: &str, snapshot: &str) -> Result<Option<(i64, Vec<u8>)>> {
    let mut cursor = db.sql_cursor(
        "SELECT generation,part,image FROM unkernel_volumes
         WHERE name=? AND snapshot=? ORDER BY part",
        &[name.into(), snapshot.into()],
    )?;
    let mut bytes = Vec::new();
    let mut generation = None;
    while let Some(row) = cursor.next_raw()? {
        let [SqlValue::Integer(version), SqlValue::Integer(part), SqlValue::Blob(data)] =
            row.as_slice()
        else {
            anyhow::bail!("invalid volume record")
        };
        ensure!(
            *version > 0 && *generation.get_or_insert(*version) == *version,
            "invalid volume generation"
        );
        ensure!(
            bytes.len().is_multiple_of(CHUNK)
                && *part == (bytes.len() / CHUNK) as i64
                && (1..=CHUNK).contains(&data.len())
                && data.len() <= MAX_IMAGE - bytes.len(),
            "invalid volume chunk"
        );
        bytes.extend_from_slice(data);
    }
    Ok(generation.map(|version| (version, bytes)))
}

// A failed generation check or chunk insert rolls the deletion back. Restoring
// a snapshot always advances the current generation, never the snapshot's.
fn replace(tx: &TransactionStorage, name: &str, expected: Option<i64>, bytes: &[u8]) -> Result<()> {
    let db = tx.storage();
    let (_, rows, _) = db.sql(
        "DELETE FROM unkernel_volumes WHERE name=? AND snapshot='' RETURNING generation",
        &[name.into()],
    )?;
    let previous = match rows.first() {
        Some(row) => {
            let version = row[0].as_i64().context("invalid volume generation")?;
            ensure!(
                version > 0 && rows.iter().all(|r| r[0].as_i64() == Some(version)),
                "invalid volume generation"
            );
            version
        }
        None => 0,
    };
    match expected {
        Some(version) => ensure!(version == previous, "volume changed during execution"),
        None => ensure!(previous > 0, "missing current volume"),
    }
    let generation = previous
        .checked_add(1)
        .context("volume generation exhausted")?;
    for (part, chunk) in bytes.chunks(CHUNK).enumerate() {
        let mut insert = db.sql_cursor(
            "INSERT INTO unkernel_volumes (name,snapshot,generation,part,image)
             VALUES (?,'',?,?,?)",
            &[
                name.into(),
                generation.into(),
                (part as i64).into(),
                chunk.to_vec().into(),
            ],
        )?;
        ensure!(
            insert.next_raw()?.is_none() && insert.rows_written() == 1,
            "volume chunk was not written"
        );
    }
    Ok(())
}

pub(super) struct Volume {
    name: String,
    generation: i64,
    pub disk: Disk,
}

impl Volume {
    pub(super) fn load(context: &Context, name: &str) -> Result<Self> {
        let db = open(context, name)?;
        let (generation, disk) = match read(&db, name, "")? {
            Some((generation, bytes)) => (generation, Disk::restore(&bytes)?),
            None => (0, Disk::default()),
        };
        Ok(Self {
            name: name.into(),
            generation,
            disk,
        })
    }

    pub(super) fn publish(self, tx: &TransactionStorage) -> Result<()> {
        replace(tx, &self.name, Some(self.generation), &self.disk.finish())
    }
}

impl Unkernel {
    /// Copy the last committed disk image. Snapshot names are immutable within a volume.
    pub async fn snapshot_volume(context: &Context, name: &str, snapshot: &str) -> Result<()> {
        validate(snapshot)?;
        let db = open(context, name)?;
        let (_, rows, _) = db.sql(
            "INSERT INTO unkernel_volumes
            SELECT name,?,generation,part,image FROM unkernel_volumes WHERE name=? AND snapshot=''
            RETURNING part",
            &[snapshot.into(), name.into()],
        )?;
        ensure!(!rows.is_empty(), "missing volume");
        db.sync().await
    }

    /// Replace the current disk with a saved disk. In-flight writers to the old
    /// generation will fail to publish. Job receipts and other cell state stay intact.
    pub async fn restore_volume(context: &Context, name: &str, snapshot: &str) -> Result<()> {
        validate(snapshot)?;
        let db = open(context, name)?;
        db.transaction_sync(|tx| {
            let (_, bytes) =
                read(tx.storage(), name, snapshot)?.context("missing volume snapshot")?;
            Disk::restore(&bytes)?;
            replace(tx, name, None, &bytes)
        })?;
        db.sync().await
    }

    /// Release a saved disk without changing the current volume.
    pub async fn delete_snapshot(context: &Context, name: &str, snapshot: &str) -> Result<()> {
        validate(snapshot)?;
        let db = open(context, name)?;
        let (_, rows, _) = db.sql(
            "DELETE FROM unkernel_volumes WHERE name=? AND snapshot=? RETURNING generation",
            &[name.into(), snapshot.into()],
        )?;
        ensure!(!rows.is_empty(), "missing volume snapshot");
        db.sync().await
    }
}
