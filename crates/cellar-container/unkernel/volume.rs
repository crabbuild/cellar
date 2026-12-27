// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Volume publication is a generation-checked SQLite write in the owning cell.
use super::{
    wasm::{Disk, Profile, MAX_VOLUME_MIB},
    Unkernel,
};
use crate::Validation;
use anyhow::{ensure, Context as _, Result};
use cellar::sdk::{storage::SqlValue, Context, Storage, TransactionStorage};

use sha2::{Digest, Sha256};

const SNAPSHOTS: i64 = 64;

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
    db.sql(
        "CREATE TABLE IF NOT EXISTS unkernel_volume_chunks (
           digest BLOB PRIMARY KEY, header BLOB NOT NULL, data BLOB NOT NULL) WITHOUT ROWID",
        &[],
    )?;
    db.sql(
        "CREATE INDEX IF NOT EXISTS unkernel_volume_refs ON unkernel_volumes(image)",
        &[],
    )?;
    Ok(db)
}

fn reclaim(db: &Storage) -> Result<()> {
    db.sql(
        "DELETE FROM unkernel_volume_chunks WHERE NOT EXISTS
        (SELECT 1 FROM unkernel_volumes WHERE image=unkernel_volume_chunks.digest)",
        &[],
    )?;
    Ok(())
}

// Part zero checks the ordered list of region checksums. A LEFT JOIN
// keeps a missing last chunk distinguishable from a shorter disk.
fn read(db: &Storage, name: &str, snapshot: &str, limit: usize) -> Result<Option<(i64, Disk)>> {
    let mut cursor = db.sql_cursor(
        "SELECT v.generation,v.part,v.image,c.header,c.data FROM unkernel_volumes v
         LEFT JOIN unkernel_volume_chunks c ON v.part>0 AND v.image=c.digest
         WHERE v.name=? AND v.snapshot=? ORDER BY v.part",
        &[name.into(), snapshot.into()],
    )?;
    let mut disk = None;
    let mut generation = None;
    let mut expected = Vec::new();
    let mut manifest = Sha256::new();
    let mut index = 0;
    while let Some(row) = cursor.next_raw()? {
        let [SqlValue::Integer(version), SqlValue::Integer(part), SqlValue::Blob(key), header, data] =
            row.as_slice()
        else {
            anyhow::bail!("invalid volume record")
        };
        ensure!(
            *version > 0 && *generation.get_or_insert(*version) == *version,
            "invalid volume generation"
        );
        ensure!(*part == index, "invalid volume manifest");
        if index == 0 {
            ensure!(key.len() == 72, "invalid data disk manifest");
            let profile = Profile::decode(&key[..40])?;
            manifest.update(&key[..40]);
            expected.extend_from_slice(&key[40..]);
            disk = Some(Disk::new(limit, profile));
        } else {
            let (SqlValue::Blob(header), SqlValue::Blob(bytes)) = (header, data) else {
                anyhow::bail!("missing volume region")
            };
            disk.as_ref()
                .context("missing data disk profile")?
                .load_region(header, bytes, key)?;
            manifest.update(key);
        }
        index += 1;
    }
    ensure!(
        generation.is_none() || expected.as_slice() == manifest.finalize().as_slice(),
        "invalid volume manifest checksum"
    );
    Ok(generation.zip(disk))
}

// A failed generation check or chunk insert rolls the deletion back. Restoring
// a snapshot always advances the current generation, never the snapshot's.
fn replace(tx: &TransactionStorage, name: &str, expected: Option<i64>, disk: Disk) -> Result<()> {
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
    let insert_ref = |part: i64, key: Vec<u8>| -> Result<()> {
        let mut insert = db.sql_cursor(
            "INSERT INTO unkernel_volumes (name,snapshot,generation,part,image)
             VALUES (?,'',?,?,?)",
            &[name.into(), generation.into(), part.into(), key.into()],
        )?;
        ensure!(
            insert.next_raw()?.is_none() && insert.rows_written() == 1,
            "volume chunk was not written"
        );
        Ok(())
    };
    let mut header = disk.profile.encode();
    let mut manifest = Sha256::new().chain_update(&header);
    let mut part = 0i64;
    disk.finish(|key, header, data| {
        // Avoid rewriting an existing chunk. Reject corrupt content even
        // when its key was present before this transaction.
        let values = [
            SqlValue::Blob(key.clone()),
            SqlValue::Blob(header),
            SqlValue::Blob(data),
        ];
        let mut insert = db.sql_cursor(
            "INSERT INTO unkernel_volume_chunks(digest,header,data)
             VALUES(?,?,?) ON CONFLICT(digest) DO NOTHING",
            &values,
        )?;
        ensure!(insert.next_raw()?.is_none(), "unexpected volume row");
        if insert.rows_written() == 0 {
            drop(insert);
            let mut existing = db.sql_cursor(
                "SELECT 1 FROM unkernel_volume_chunks
                 WHERE digest=? AND header=? AND data=?",
                &values,
            )?;
            ensure!(
                existing.next_raw()?.is_some(),
                "corrupt shared volume region"
            );
        }
        manifest.update(&key);
        part += 1;
        insert_ref(part, key)
    })?;
    header.extend_from_slice(&manifest.finalize());
    insert_ref(0, header)?;
    reclaim(db)
}

pub(super) struct Volume {
    name: String,
    generation: i64,
    pub disk: Disk,
}

impl Volume {
    pub(super) fn load(
        context: &Context,
        name: &str,
        limit: usize,
        profile: Profile,
    ) -> Result<Self> {
        let db = open(context, name)?;
        let (generation, disk) =
            read(&db, name, "", limit)?.unwrap_or_else(|| (0, Disk::new(limit, profile)));
        ensure!(disk.profile == profile, "volume base image mismatch");
        Ok(Self {
            name: name.into(),
            generation,
            disk,
        })
    }

    pub(super) fn publish(self, tx: &TransactionStorage) -> Result<()> {
        replace(tx, &self.name, Some(self.generation), self.disk)
    }
}

impl Unkernel {
    /// Pin the committed regions. Each volume retains up to 64 immutable snapshots.
    pub async fn snapshot_volume(context: &Context, name: &str, snapshot: &str) -> Result<()> {
        validate(snapshot)?;
        let db = open(context, name)?;
        db.transaction_sync(|tx| {
            let db = tx.storage();
            let (_, count, _) = db.sql(
                "SELECT count(DISTINCT snapshot) FROM unkernel_volumes
                 WHERE name=? AND snapshot<>''",
                &[name.into()],
            )?;
            ensure!(
                count[0][0].as_i64().is_some_and(|n| n < SNAPSHOTS),
                "volume snapshot limit reached"
            );
            let (_, rows, _) = db.sql(
                "INSERT INTO unkernel_volumes
                 SELECT name,?,generation,part,image FROM unkernel_volumes
                 WHERE name=? AND snapshot='' RETURNING part",
                &[snapshot.into(), name.into()],
            )?;
            ensure!(!rows.is_empty(), "missing volume");
            Ok(())
        })?;
        db.sync().await
    }

    /// Replace the current disk with a saved disk. In-flight writers to the old
    /// generation will fail to publish. Job receipts and other cell state stay intact.
    pub async fn restore_volume(context: &Context, name: &str, snapshot: &str) -> Result<()> {
        validate(snapshot)?;
        let db = open(context, name)?;
        db.transaction_sync(|tx| {
            let (_, disk) = read(tx.storage(), name, snapshot, MAX_VOLUME_MIB)?
                .context("missing volume snapshot")?;
            replace(tx, name, None, disk)
        })?;
        db.sync().await
    }

    /// Release a saved disk without changing the current volume.
    pub async fn delete_snapshot(context: &Context, name: &str, snapshot: &str) -> Result<()> {
        validate(snapshot)?;
        let db = open(context, name)?;
        db.transaction_sync(|tx| {
            let db = tx.storage();
            let (_, rows, _) = db.sql(
                "DELETE FROM unkernel_volumes WHERE name=? AND snapshot=? RETURNING generation",
                &[name.into(), snapshot.into()],
            )?;
            ensure!(!rows.is_empty(), "missing volume snapshot");
            reclaim(db)
        })?;
        db.sync().await
    }
}
