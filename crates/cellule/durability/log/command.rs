// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Durable monotone minimum for a native command. This object carries no
//! result or claim of execution. Only the cell transaction owns the receipt.

use super::NodeLogManager;
use anyhow::{ensure, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    version: u8,
    digest: String,
    bucket: bool,
}

impl NodeLogManager {
    pub(crate) async fn verify_command_owner(&self, scope: &str, epoch: u64) -> Result<()> {
        let owner = self.ownership.read_owner(scope).await?;
        ensure!(
            owner.is_some_and(|record| record.node.as_deref() == Some(self.node.as_str())
                && record.epoch == epoch
                && record.lineage.as_deref() == self.ownership.lineage()),
            "Fleet command lost its owner"
        );
        Ok(())
    }

    pub(crate) async fn bind_command(
        &self,
        scope: &str,
        id: &str,
        digest: &str,
        bucket: bool,
    ) -> Result<bool> {
        bind(&self.bucket, scope, id, digest, bucket).await
    }
}

async fn bind(
    store: &crate::bucket::Bucket,
    scope: &str,
    id: &str,
    digest: &str,
    bucket: bool,
) -> Result<bool> {
    let identity = Sha256::digest(serde_json::to_vec(&(scope, id))?);
    let key = format!("fleet/commands/{identity:x}.json");
    for _ in 0..4 {
        let token = match store.get_bounded(&key, 512).await? {
            Some((body, token)) => {
                let bound: Intent = serde_json::from_slice(&body)?;
                ensure!(
                    bound.version == 1 && bound.digest == digest,
                    "conflicting Fleet command identity"
                );
                if bound.bucket || !bucket {
                    return Ok(bound.bucket);
                }
                Some(token)
            }
            None => None,
        };
        let body = serde_json::to_vec(&Intent {
            version: 1,
            digest: digest.into(),
            bucket,
        })?;
        // A lost PUT response aborts this dispatch. A caller retries by
        // identity and must perform the authoritative read again.
        if store.put_cas(&key, body, token.as_deref()).await?.is_some() {
            return Ok(bucket);
        }
    }
    anyhow::bail!("concurrent Fleet command admission")
}

#[cfg(test)]
#[path = "command_tests.rs"]
mod tests;
