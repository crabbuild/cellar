// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{checkpoint, store::Head, Workspace};
use crate::unkernel::{portable::Codec, volume::validate, Snapshot, Template, Unkernel};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{Context, Storage};

fn lookup(db: &Storage, name: &str) -> Result<String> {
    let (_, rows, _) = db.sql(
        "SELECT artifact FROM unkernel_workspace_templates WHERE name=?",
        &[name.into()],
    )?;
    Ok(rows
        .first()
        .and_then(|row| row[0].as_str())
        .context("missing workspace template")?
        .to_owned())
}

impl Workspace {
    /// Pin this committed generation under an immutable, cell-local template
    /// name. The template survives later edits and deletion of the workspace.
    pub async fn save_template(&self, context: &Context, name: &str) -> Result<()> {
        validate(name)?;
        let db = self.storage(context)?;
        ensure!(
            self.head.generation > 0,
            "no committed workspace checkpoint"
        );
        let authority = context.container_provider_authority()?;
        authority.before_effect(context).await?;
        db.transaction_sync(|tx| {
            self.head.check(tx.storage())?;
            tx.storage().sql(
                "INSERT INTO unkernel_workspace_templates VALUES(?,?)",
                &[name.into(), self.head.artifact.as_str().into()],
            )?;
            if let Some(limit) = self.head.retention {
                limit.check_names(tx.storage())?;
            }
            Ok(())
        })?;
        db.sync().await?;
        authority.check(context)
    }
}

impl Unkernel {
    /// Load an immutable template from the owning cell, authenticating its
    /// checkpoint and binding the in-memory handle to this activation.
    pub async fn load_template(&self, context: &Context, name: &str) -> Result<Template> {
        validate(name)?;
        let authority = context.container_provider_authority()?;
        let db = context.storage()?;
        let artifact = lookup(&db, name)?;
        let (saved, _) = checkpoint::load(&self.host.config, context, &db, &artifact, None).await?;
        authority.check(context)?;
        ensure!(lookup(&db, name)? == artifact, "workspace template changed");
        Template::from_snapshot(self, Snapshot::bind(self, context, saved)?, false)
    }

    /// Drop a durable template reference. Already loaded handles remain usable.
    pub async fn delete_template(&self, context: &Context, name: &str) -> Result<()> {
        validate(name)?;
        let authority = context.container_provider_authority()?;
        Codec::workspace(&self.host.config, context, "")?;
        let db = context.storage()?;
        authority.before_effect(context).await?;
        db.transaction_sync(|tx| {
            let db = tx.storage();
            let artifact = lookup(db, name)?;
            db.sql(
                "DELETE FROM unkernel_workspace_templates WHERE name=?",
                &[name.into()],
            )?;
            Head::collect(db, &artifact)
        })?;
        db.sync().await?;
        authority.check(context)
    }
}
