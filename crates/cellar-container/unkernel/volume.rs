// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Volume publication is a generation-checked SQLite write in the owning cell.
use super::{
    wasm::{Disk, MAX_IMAGE},
    Unkernel,
};
use crate::Validation;
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellar::sdk::{Context, Storage};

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
        image TEXT NOT NULL, PRIMARY KEY(name,snapshot))",
        &[],
    )?;
    Ok(db)
}

fn decode(data: &str) -> Result<Disk> {
    ensure!(
        data.len() <= MAX_IMAGE.div_ceil(3) * 4,
        "invalid volume record"
    );
    Disk::restore(&STANDARD.decode(data)?)
}

pub(super) struct Volume {
    name: String,
    generation: i64,
    pub disk: Disk,
}

impl Volume {
    pub(super) fn load(context: &Context, name: &str) -> Result<Self> {
        let db = open(context, name)?;
        let (_, rows, _) = db.sql(
            "SELECT generation,image FROM unkernel_volumes WHERE name=? AND snapshot=''",
            &[name.into()],
        )?;
        let (generation, disk) = if let Some(row) = rows.first() {
            let generation = row[0].as_i64().context("invalid volume generation")?;
            let data = row[1].as_str().context("missing volume data")?;
            ensure!(generation > 0, "invalid volume generation");
            (generation, decode(data)?)
        } else {
            (0, Disk::default())
        };
        Ok(Self {
            name: name.into(),
            generation,
            disk,
        })
    }

    pub(super) fn publish(self, db: &Storage) -> Result<()> {
        let bytes = STANDARD.encode(self.disk.finish());
        let (_, rows, _) = if self.generation == 0 {
            db.sql(
                "INSERT INTO unkernel_volumes (name,snapshot,generation,image)
                 VALUES (?,'',1,?) ON CONFLICT DO NOTHING RETURNING generation",
                &[self.name.into(), bytes.into()],
            )?
        } else {
            db.sql(
                "UPDATE unkernel_volumes SET generation=generation+1,image=?
                WHERE name=? AND snapshot='' AND generation=? RETURNING generation",
                &[bytes.into(), self.name.into(), self.generation.into()],
            )?
        };
        ensure!(rows.len() == 1, "volume changed during execution");
        Ok(())
    }
}

impl Unkernel {
    /// Copy the last committed disk image. Snapshot names are immutable within a volume.
    pub async fn snapshot_volume(context: &Context, name: &str, snapshot: &str) -> Result<()> {
        validate(snapshot)?;
        let db = open(context, name)?;
        let (_, rows, _) = db.sql(
            "INSERT INTO unkernel_volumes
            SELECT name,?,generation,image FROM unkernel_volumes WHERE name=? AND snapshot=''
            ON CONFLICT DO NOTHING RETURNING generation",
            &[snapshot.into(), name.into()],
        )?;
        ensure!(rows.len() == 1, "missing volume or duplicate snapshot");
        db.sync().await
    }

    /// Replace the current disk with a saved disk. In-flight writers to the old
    /// generation will fail to publish. Job receipts and other cell state stay intact.
    pub async fn restore_volume(context: &Context, name: &str, snapshot: &str) -> Result<()> {
        validate(snapshot)?;
        let db = open(context, name)?;
        db.transaction_sync(|tx| {
            let (_, rows, _) = tx.storage().sql(
                "SELECT image FROM unkernel_volumes WHERE name=? AND snapshot=?",
                &[name.into(), snapshot.into()],
            )?;
            let image = rows
                .first()
                .and_then(|row| row.first())
                .and_then(|v| v.as_str())
                .context("missing volume snapshot")?;
            // Validate before replacing the last usable disk.
            decode(image)?;
            let (_, rows, _) = tx.storage().sql(
                "UPDATE unkernel_volumes SET generation=generation+1,image=?
                WHERE name=? AND snapshot='' RETURNING generation",
                &[image.into(), name.into()],
            )?;
            ensure!(rows.len() == 1, "missing current volume");
            Ok(())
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
        ensure!(rows.len() == 1, "missing volume snapshot");
        db.sync().await
    }
}
