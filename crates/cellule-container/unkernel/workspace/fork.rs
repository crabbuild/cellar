// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! An explicit copy between two cells. A transfer carries a complete
//! encrypted checkpoint. It never moves a lease or a SQLite reference.
use super::{checkpoint, CheckpointStats, Claim, Codec, Head, Unkernel, Workspace};
use anyhow::{ensure, Context as _, Result};
use cellule::{asyncrt, sdk::Context};
use rand::RngCore;
use sha2::{Digest, Sha256};
use std::sync::{Arc, Weak};

impl Workspace {
    /// Export the current committed generation to one other cell and name.
    /// Authorize the destination before calling. Convey the opaque bytes via
    /// trusted storage or transport. Advancing the source does not change an
    /// issued copy. For forks in the same cell use [Self::fork].
    pub async fn export_fork(
        &self,
        context: &Context,
        destination_scope: &str,
        destination_name: &str,
    ) -> Result<Vec<u8>> {
        let db = self.storage(context)?;
        ensure!(
            self.head.generation > 0,
            "no committed workspace checkpoint"
        );
        let config = &self.provider.host.config;
        let codec = Codec::fork(
            config,
            context,
            (&self.identity.scope, &self.head.name),
            (destination_scope, destination_name),
        )?;
        let authority = context.container_provider_authority()?;
        authority.before_effect(context).await?;
        self.head.check(&db)?;
        // Flatten the authenticated delta while the source still owns its
        // base. The recipient never needs access to the source's database.
        let (state, _) = checkpoint::load(
            &self.provider,
            context,
            &db,
            &self.head.artifact,
            self.base.upgrade(),
        )
        .await?;
        let mut nonce = [0; 12];
        asyncrt::rng("unkernel.workspace.fork").try_fill_bytes(&mut nonce)?;
        let bytes = asyncrt::try_blocking(move || codec.seal(&state, nonce))?.await??;
        authority.check(context)?;
        self.head.check(&db)?;
        Ok(bytes)
    }
}

impl Unkernel {
    /// Import an authorized cross-cell fork as a new, hibernated generation
    /// one. Both cells need the same deployment key, kernel and image profile.
    /// A receipt in the destination cell rejects reuse even after deletion.
    /// After a lost acknowledgement, inspect the destination before retrying.
    pub async fn import_fork(
        &self,
        context: &Context,
        name: &str,
        source_scope: &str,
        source_name: &str,
        bytes: Vec<u8>,
    ) -> Result<Workspace> {
        let authority = context.container_provider_authority()?;
        authority.check(context)?;
        let identity = context.identity().context(crate::Validation)?.clone();
        let config = &self.host.config;
        let codec = Codec::fork(
            config,
            context,
            (source_scope, source_name),
            (&identity.scope, name),
        )?;
        ensure!(bytes.len() <= codec.max_bytes(), crate::Validation);
        let (state, digest) = asyncrt::try_blocking(move || {
            let digest = hex::encode(Sha256::digest(&bytes));
            Ok::<_, anyhow::Error>((codec.open_base(bytes)?, digest))
        })?
        .await??;
        let stats = CheckpointStats {
            capture: std::time::Duration::ZERO,
            read_bytes: 0,
            reused_bytes: 0,
        };
        // Re-seal under a fresh local artifact ID. All CPU-intensive
        // processing happens before opening the destination transaction.
        let commit = checkpoint::seal(config, context, state, stats, None).await?;
        let db = context.storage()?;
        authority.before_effect(context).await?;
        let head = db.transaction_sync(|tx| {
            let db = tx.storage();
            db.sql("CREATE TABLE IF NOT EXISTS unkernel_workspace_imports (digest TEXT PRIMARY KEY)", &[])?;
            let (_, receipts, _) = db.sql("INSERT INTO unkernel_workspace_imports VALUES (?) ON CONFLICT DO NOTHING RETURNING digest", &[digest.into()])?;
            ensure!(receipts.len() == 1, "workspace fork already imported");
            let mut head = Head::claim(db, name, identity.epoch, Claim::Create, config.retention)?;
            head.publish(db, &commit)?;
            head.generation = 1;
            head.artifact = commit.artifact.clone();
            Ok(head)
        })?;
        drop(commit);
        db.sync().await?;
        authority.check(context)?;
        head.check(&db)?;
        if let Some(governor) = &config.governor {
            let mut metrics = governor.metrics.lock().unwrap();
            metrics.forks = metrics.forks.saturating_add(1);
        }
        Ok(Workspace {
            provider: self.clone(),
            identity,
            domain: Arc::downgrade(&asyncrt::services()) as Weak<dyn Send + Sync>,
            head,
            warm: None,
            publication: None,
            base: Weak::new(),
        })
    }
}
