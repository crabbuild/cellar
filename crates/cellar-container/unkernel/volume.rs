// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Volume publication is a generation-checked SQLite write in the owning cell.
use super::{
    wasm::{Disk, Profile, MAX_VOLUME_MIB},
    Config, ResourceLimit, Unkernel,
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
            let mounted = disk.as_ref().context("missing data disk profile")?;
            if limit <= 8 {
                mounted.load_region(header, bytes, key)?;
            } else {
                mounted.attach(header, bytes, key, Some(db))?;
            }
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
    let mut prior = db.sql_cursor(
        "DELETE FROM unkernel_volumes WHERE name=? AND snapshot='' RETURNING generation",
        &[name.into()],
    )?;
    let mut previous = 0i64;
    while let Some(row) = prior.next_raw()? {
        let [SqlValue::Integer(version)] = row.as_slice() else {
            anyhow::bail!("invalid volume generation")
        };
        ensure!(
            *version > 0 && (previous == 0 || previous == *version),
            "invalid volume generation"
        );
        previous = *version;
    }
    drop(prior);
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
    disk.publish(|key, payload| {
        let Some((header, data)) = payload else {
            // Reuse a previously verified immutable region without copying
            // its payload back into SQLite. The old generation is fenced.
            let mut hit = db.sql_cursor(
                "SELECT 1 FROM unkernel_volume_chunks WHERE digest=?",
                &[SqlValue::Blob(key.clone())],
            )?;
            ensure!(hit.next_raw()?.is_some(), "missing shared volume region");
            drop(hit);
            manifest.update(&key);
            part += 1;
            return insert_ref(part, key);
        };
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

/// Committed payload for one named data disk in the calling cell.
/// Counts distinct regions once across the live disk and its snapshots.
/// SQLite indexes, manifests and WAL overhead are outside this measure.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VolumeUsage {
    pub generation: i64,
    pub snapshots: u64,
    pub retained_bytes: u64,
}

fn usage(db: &Storage, name: &str) -> Result<Option<VolumeUsage>> {
    let (_, rows, _) = db.sql(
        "WITH refs AS (SELECT DISTINCT image FROM unkernel_volumes WHERE name=?1 AND part>0)
         SELECT v.generation,
                (SELECT count(*) FROM unkernel_volumes
                  WHERE name=?1 AND snapshot<>'' AND part=0),
                (SELECT coalesce(sum(length(c.data)),0) FROM refs
                  JOIN unkernel_volume_chunks c ON c.digest=refs.image),
                (SELECT count(*) FROM refs LEFT JOIN unkernel_volume_chunks c
                  ON c.digest=refs.image WHERE c.digest IS NULL)
         FROM unkernel_volumes v WHERE v.name=?1 AND v.snapshot='' AND v.part=0",
        &[name.into()],
    )?;
    rows.first()
        .map(|row| {
            ensure!(row[3] == 0, "missing retained volume region");
            Ok(VolumeUsage {
                generation: row[0].as_i64().context("invalid volume generation")?,
                snapshots: row[1].as_u64().context("invalid snapshot count")?,
                retained_bytes: row[2].as_u64().context("invalid retained bytes")?,
            })
        })
        .transpose()
}

impl Config {
    /// Optional per-volume quota on distinct persisted region payloads, including
    /// snapshots. Checked atomically when a job publishes. A refusal rolls back
    /// this disk update but cannot reverse the command's external effects.
    pub fn volume_retention_mib(mut self, mib: u64) -> Result<Self> {
        ensure!(mib > 0, Validation);
        self.volume_retained_bytes = Some(mib.checked_mul(1 << 20).context(Validation)?);
        Ok(self)
    }
}

pub(super) struct Volume {
    retained_bytes: Option<u64>,
    name: String,
    generation: i64,
    pub disk: Disk,
}

impl Volume {
    pub(super) fn load(
        context: &Context,
        name: &str,
        config: &Config,
        profile: Profile,
    ) -> Result<Self> {
        let db = open(context, name)?;
        let limit = config.volume_mib;
        let (generation, disk) =
            read(&db, name, "", limit)?.unwrap_or_else(|| (0, Disk::new(limit, profile)));
        ensure!(disk.profile == profile, "volume base image mismatch");
        Ok(Self {
            retained_bytes: config.volume_retained_bytes,
            name: name.into(),
            generation,
            disk,
        })
    }

    pub(super) fn publish(self, tx: &TransactionStorage) -> Result<()> {
        replace(tx, &self.name, Some(self.generation), self.disk)?;
        if let Some(limit) = self.retained_bytes {
            let stored = usage(tx.storage(), &self.name)?.context("missing published volume")?;
            ensure!(
                stored.retained_bytes <= limit,
                ResourceLimit::VolumeRetention
            );
        }
        Ok(())
    }
}

impl Unkernel {
    /// Inspect committed storage without booting Linux or reading the disk contents.
    pub fn volume_usage(context: &Context, name: &str) -> Result<Option<VolumeUsage>> {
        usage(&open(context, name)?, name)
    }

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
            let mut insert = db.sql_cursor(
                "INSERT INTO unkernel_volumes
                 SELECT name,?,generation,part,image FROM unkernel_volumes
                 WHERE name=? AND snapshot=''",
                &[snapshot.into(), name.into()],
            )?;
            ensure!(
                insert.next_raw()?.is_none() && insert.rows_written() > 0,
                "missing volume"
            );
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
            let mut delete = db.sql_cursor(
                "DELETE FROM unkernel_volumes WHERE name=? AND snapshot=?",
                &[name.into(), snapshot.into()],
            )?;
            ensure!(
                delete.next_raw()?.is_none() && delete.rows_written() > 0,
                "missing volume snapshot"
            );
            drop(delete);
            reclaim(db)
        })?;
        db.sync().await
    }
}
