// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Public reads of an immutable KV value after a retained voter restart.

use super::*;
use futures_util::{future::ready, TryStreamExt};
use object_store::{path::Path, ObjectStore};
use sha2::{Digest as _, Sha256};

pub(super) async fn locate(cluster: &ManagedCluster) -> Result<Path> {
    // The primary binding has published one maximum-sized value at this cut.
    // Find it before the other binding publishes the same bytes independently.
    let store = &cluster.fixtures[0].store;
    let mut objects = store.list(None).try_filter(|entry| {
        let path = entry.location.as_ref();
        ready(
            entry.size == cellule_logic::kv::MAX_VALUE_BYTES as u64
                && path.contains("/cell-payloads-1/")
                && !path.contains("/cell-payloads-1/ownership/"),
        )
    });
    let primary = objects.try_next().await?.context("primary KV payload")?;
    ensure!(
        objects.try_next().await?.is_none(),
        "primary KV payload is ambiguous before the second publication"
    );
    Ok(primary.location)
}

pub(super) async fn qualify(cluster: &ManagedCluster, path: &Path) -> Result<()> {
    let store = &cluster.fixtures[0].store;
    let original = store.get(path).await?.bytes().await?;
    let digest = hex::encode(Sha256::digest(&original));
    ensure!(
        original.len() == cellule_logic::kv::MAX_VALUE_BYTES
            && path.filename().is_some_and(|name| name.ends_with(&digest)),
        "retained object differs from the primary KV allocation"
    );
    let checked = async {
        store.put(path, vec![0; original.len()].into()).await?;
        let (status, body) = public(cluster, 0, "ReadLarge").await?;
        ensure!(
            status == 503 && body.contains("cell-group payload: Invalid"),
            "corrupt KV payload did not cause the expected refusal: {status} {body}"
        );

        store.delete(path).await?;
        let (status, body) = public(cluster, 1, "ReadLarge").await?;
        ensure!(
            status == 503 && body.contains("cell-group payload: Missing"),
            "missing KV payload did not cause the expected refusal: {status} {body}"
        );
        public_ok(cluster, 2, "ReadSideLarge").await
    }
    .await;
    // Restore even when a public refusal differed from the expected outcome.
    let restored = store.put(path, original.into()).await;
    if let Err(error) = restored {
        return match checked {
            Ok(()) => Err(error).context("restore the primary KV payload"),
            Err(check) => Err(check.context(format!("restoring that KV payload failed: {error}"))),
        };
    }
    checked?;
    public_ok(cluster, 2, "ReadLarge").await
}
