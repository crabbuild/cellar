// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Verify real checkpoint bytes with a bounded, ordered download window.

use super::*;
use anyhow::ensure;
use std::sync::atomic::Ordering;

async fn entered(gate: &archive_store::ObjectIoGate) {
    loop {
        let changed = gate.entered.notified();
        tokio::pin!(changed);
        changed.as_mut().enable();
        if gate.started.load(Ordering::Acquire) & 3 == 3 {
            return;
        }
        changed.await;
    }
}

pub(super) async fn qualify(rooted: bool, backend: Arc<dyn ObjectStore>) -> Result<()> {
    let (mut cluster, expected) =
        checkpoint_fixture::populate_images(rooted, true, false, 2, 131072).await?;
    retain_archive_fixture_disks(&mut cluster);
    let store = archive_store::Store::around(backend);
    let archive = new_archive(
        &cluster,
        store.clone(),
        Path::from("checkpoint-read-window"),
        Default::default(),
    )
    .await?;
    let sources = CellGroupCheckpointPool::new(checkpoint_fixture::limits())?;
    let reference = archive
        .upload_checkpoint(&cluster.domain, source(&sources, &cluster)?)
        .await?;
    let (index_path, encoded) = index(store.as_ref(), &reference).await?;
    let (prefix, _) = generation_prefix(&index_path)?;
    let paths = encoded["chunks"]
        .as_array()
        .context("checkpoint chunks")?
        .iter()
        .take(4)
        .map(|chunk| {
            let object = &chunk["object"];
            let digest: Vec<u8> = serde_json::from_value(object["digest"].clone())?;
            Ok(Path::from(format!(
                "{prefix}/generations/{}/chunks/{}-{}",
                object["generation"],
                object["length"],
                hex::encode(digest)
            )))
        })
        .collect::<Result<Vec<_>>>()?;
    ensure!(paths.len() == 4, "expected four real checkpoint chunks");
    ensure!(
        paths
            .iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len()
            == 4,
        "checkpoint gate requires distinct object reads"
    );
    let applier = destination(&cluster).await?;
    let pool = CellGroupCheckpointPool::new(checkpoint_fixture::limits())?;
    let receiver_group = cluster.voters[2]
        .log
        .cell_group(&cluster.birth.route().history)?;
    let selected = receiver_group.group_manifest()?;

    // Hold both headers. A completed second download must wait for the first
    // before physical append, and must not open a third download slot.
    let hold = store.hold_object_reads(paths.clone());
    let mut pending = Box::pin(archive.verify_checkpoint(
        &cluster.domain,
        &reference,
        receiver(&pool, &applier, &cluster)?,
    ));
    cellule::asyncrt::select! {
        result = &mut pending => {
            result?;
            anyhow::bail!("checkpoint verification ended before overlapping reads");
        }
        result = tokio::time::timeout(Duration::from_secs(5), entered(&hold.0)) => {
            result.context("checkpoint verifier serialized independent chunk reads")?;
        }
    }
    assert_eq!(hold.0.started.load(Ordering::Acquire), 3);
    hold.0.release(1);
    assert!(
        tokio::time::timeout(Duration::from_millis(40), &mut pending)
            .await
            .is_err()
    );
    assert_eq!(hold.0.started.load(Ordering::Acquire), 3);
    assert_eq!(archive.usage().operations, 1);
    assert_eq!(pool.usage().sources, 1);
    let charged = archive.usage().retained_bytes;
    assert!(charged > 0 && charged <= CellGroupArchiveLimits::default().max_retained_bytes);
    for n in 0..paths.len() {
        hold.0.release(n);
    }
    let recovered = pending.await?;
    assert_eq!(hold.0.started.load(Ordering::Acquire), 15);
    tail_fixture::check_images(&cluster, recovered.checkpoint().manifest(), &expected).await?;
    assert_eq!(receiver_group.group_manifest()?, selected);
    drop(recovered);
    drop(hold);
    assert_eq!(archive.usage().operations, 0);
    assert_eq!(pool.usage().sources, 0);

    // Keep the original locator and length but corrupt actual remote bytes.
    // Do not refill after failure or release admission before the entered peer
    // and physical receiver finish. Later reads are deliberately allowed.
    let original = store.inner.get(&paths[0]).await?.bytes().await?;
    let mut corrupt = original.to_vec();
    *corrupt.last_mut().context("empty checkpoint chunk")? ^= 1;
    store.inner.put(&paths[0], corrupt.into()).await?;
    let hold = store.hold_object_reads(paths.clone());
    let mut pending = Box::pin(archive.verify_checkpoint(
        &cluster.domain,
        &reference,
        receiver(&pool, &applier, &cluster)?,
    ));
    cellule::asyncrt::select! {
        result = &mut pending => {
            anyhow::bail!("checkpoint verification ended before both reads entered: {}", result.is_ok());
        }
        result = tokio::time::timeout(Duration::from_secs(5), entered(&hold.0)) => result?,
    }
    for n in 2..paths.len() {
        hold.0.release(n);
    }
    hold.0.release(0);
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut pending)
            .await
            .is_err()
    );
    assert_eq!(hold.0.started.load(Ordering::Acquire), 3);
    assert_eq!(archive.usage().operations, 1);
    assert_eq!(archive.usage().retained_bytes, charged);
    assert_eq!(pool.usage().sources, 1);
    hold.0.release(1);
    assert!(matches!(
        pending.await,
        Err(CellGroupArchiveError::Invalid("object digest/length"))
    ));
    assert_eq!(hold.0.started.load(Ordering::Acquire), 3);
    assert_eq!(archive.usage().operations, 0);
    assert_eq!(pool.usage().sources, 0);
    assert_eq!(receiver_group.group_manifest()?, selected);
    drop(hold);
    store.inner.put(&paths[0], original.into()).await?;
    cluster.close().await?;
    Ok(())
}

/// Small extent fragments share a bounded object, without changing physical
/// recovery or allowing a damaged packed body to authorize a checkpoint.
pub(super) async fn packed(rooted: bool, backend: Arc<dyn ObjectStore>) -> Result<()> {
    let (mut cluster, expected) =
        checkpoint_fixture::populate_images(rooted, true, false, 2, 8192).await?;
    retain_archive_fixture_disks(&mut cluster);
    let store = archive_store::Store::around(backend);
    let archive = new_archive(
        &cluster,
        store.clone(),
        Path::from("checkpoint-packed"),
        Default::default(),
    )
    .await?;
    let sources = CellGroupCheckpointPool::new(checkpoint_fixture::limits())?;
    let reference = archive
        .upload_checkpoint(&cluster.domain, source(&sources, &cluster)?)
        .await?;
    let (index_path, encoded) = index(store.as_ref(), &reference).await?;
    let chunks = encoded["chunks"].as_array().context("checkpoint chunks")?;
    let packed = chunks
        .iter()
        .find(|chunk| {
            chunk["parts"]
                .as_array()
                .is_some_and(|parts| parts.len() > 1)
        })
        .context("small checkpoint fragments were uploaded separately")?;
    for chunk in chunks {
        let parts = chunk["parts"].as_array().context("packed parts")?;
        let bytes = parts
            .iter()
            .map(|part| part["bytes"].as_u64().context("part bytes"))
            .collect::<Result<Vec<_>>>()?
            .into_iter()
            .sum::<u64>();
        ensure!(
            bytes
                == chunk["object"]["length"]
                    .as_u64()
                    .context("object length")?
                && bytes <= 65536
        );
    }
    let applier = destination(&cluster).await?;
    let pool = CellGroupCheckpointPool::new(checkpoint_fixture::limits())?;
    let received = archive
        .verify_checkpoint(
            &cluster.domain,
            &reference,
            receiver(&pool, &applier, &cluster)?,
        )
        .await?;
    tail_fixture::check_images(&cluster, received.checkpoint().manifest(), &expected).await?;
    drop(received);
    let (prefix, _) = generation_prefix(&index_path)?;
    let object = &packed["object"];
    let digest: Vec<u8> = serde_json::from_value(object["digest"].clone())?;
    let path = Path::from(format!(
        "{prefix}/generations/{}/chunks/{}-{}",
        object["generation"],
        object["length"],
        hex::encode(digest)
    ));
    let original = store.get(&path).await?.bytes().await?;
    let mut damaged = original.to_vec();
    *damaged.last_mut().context("packed bytes")? ^= 1;
    store.put(&path, damaged.into()).await?;
    assert!(archive
        .verify_checkpoint(
            &cluster.domain,
            &reference,
            receiver(&pool, &applier, &cluster)?
        )
        .await
        .is_err());
    assert_eq!(archive.usage().operations, 0);
    assert_eq!(pool.usage().sources, 0);
    cluster.close().await?;
    Ok(())
}

pub(super) async fn incremental(rooted: bool) -> Result<()> {
    let (mut cluster, mut expected) =
        checkpoint_fixture::populate_images(rooted, true, false, 5, 131072).await?;
    let store = archive_store::Store::new();
    let archive = new_archive(
        &cluster,
        store.clone(),
        Path::from("incremental"),
        Default::default(),
    )
    .await?;
    let sources = CellGroupCheckpointPool::new(checkpoint_fixture::limits())?;
    let first = archive
        .upload_checkpoint(&cluster.domain, source(&sources, &cluster)?)
        .await?;
    let (base_path, base) = index(store.as_ref(), &first).await?;
    let creates = store.puts.load(Ordering::Acquire);
    checkpoint_fixture::advance_partition(
        &mut cluster,
        "alpha",
        &expected["alpha"],
        rooted,
        Some(2),
    )
    .await?;
    expected.insert(
        "alpha".into(),
        images::image(Some(&expected["alpha"]), "UPDATE value SET n=n+1")?,
    );
    let next = archive
        .upload_checkpoint(&cluster.domain, source(&sources, &cluster)?)
        .await?;
    let (path, value) = index(store.as_ref(), &next).await?;
    // One changed payload, one metadata container and one index.
    assert_eq!(store.puts.load(Ordering::Acquire) - creates, 3);
    let chunks = value["chunks"].as_array().context("incremental chunks")?;
    assert_eq!(chunks.len(), 8); // Seven images and one metadata container.
    assert!(chunks
        .iter()
        .any(|c| c["object"]["length"].as_u64().unwrap() > 65536));
    for chunk in chunks {
        assert!(chunk["object"]["length"].as_u64().unwrap() <= 1024 * 1024);
        for part in chunk["parts"].as_array().unwrap() {
            assert!(part["bytes"].as_u64().unwrap() <= 65536);
        }
    }
    for name in expected.keys().filter(|n| *n != "empty") {
        let payload = |chunk: &serde_json::Value| {
            chunk["parts"].as_array().unwrap().iter().any(|p| {
                p["part"]["cell"] == name.as_str()
                    && matches!(p["part"]["kind"].as_str(), Some("Materialized" | "Extent"))
            })
        };
        let old = chunk_objects(&base_path, &base, payload);
        let new = chunk_objects(&path, &value, payload);
        assert_eq!(old.len(), 1);
        assert_eq!(new.len(), 1);
        assert_eq!(old == new, name != "alpha");
    }
    let target = destination(&cluster).await?;
    let receivers = CellGroupCheckpointPool::new(checkpoint_fixture::limits())?;
    // Bundled metadata is already in memory. Holding the first data GET
    // must leave slots for four payloads even when many pages precede them.
    let payloads = chunk_objects(&path, &value, |_| true);
    let hold = store.hold_object_reads(payloads[..4].to_vec());
    let mut pending = Box::pin(archive.verify_checkpoint(
        &cluster.domain,
        &next,
        receiver(&receivers, &target, &cluster)?,
    ));
    cellule::asyncrt::select! {
        result = &mut pending => {
            result?;
            anyhow::bail!("dense checkpoint ended with held data");
        }
        result = tokio::time::timeout(Duration::from_secs(5), hold.0.until_started(15)) => {
            result.context("metadata stalled dense checkpoint reads")?;
        }
    }
    for n in (1..4).rev() {
        hold.0.release(n);
    }
    assert!(
        tokio::time::timeout(Duration::from_millis(40), &mut pending)
            .await
            .is_err()
    );
    drop(hold);
    let recovered = pending.await?;
    tail_fixture::check_images(&cluster, recovered.checkpoint().manifest(), &expected).await?;
    drop(recovered);
    // Forging a fresh digest over out-of-order, truncated or out-of-range
    // metadata positions must not select a partial wire stream.
    for attack in 0..3 {
        let mut forged = value.clone();
        let order = forged["metadata_before"]
            .as_array_mut()
            .context("metadata order")?;
        assert!(order.len() > 2);
        match attack {
            0 => {
                order.pop();
            }
            1 => {
                order[0] = 1.into();
                order[1] = 0.into();
            }
            _ => {
                let fragments = chunks
                    .iter()
                    .map(|chunk| chunk["parts"].as_array().map_or(0, Vec::len))
                    .sum::<usize>();
                *order.last_mut().unwrap() = (fragments + 1).into()
            }
        }
        let bad = forged_index(store.as_ref(), &path, &forged).await?;
        assert!(matches!(
            archive
                .verify_checkpoint(
                    &cluster.domain,
                    &bad,
                    receiver(&receivers, &target, &cluster)?
                )
                .await,
            Err(CellGroupArchiveError::Invalid(
                "checkpoint metadata positions"
            ))
        ));
    }
    let metadata = chunk_objects(&path, &value, |_| true)
        .pop()
        .context("metadata object")?;
    let mut damaged = store.inner.get(&metadata).await?.bytes().await?.to_vec();
    damaged[0] ^= 1;
    store.inner.put(&metadata, damaged.into()).await?;
    assert!(matches!(
        archive
            .verify_checkpoint(
                &cluster.domain,
                &next,
                receiver(&receivers, &target, &cluster)?
            )
            .await,
        Err(CellGroupArchiveError::Invalid("object digest/length"))
    ));
    assert_eq!(archive.usage().operations, 0);
    assert_eq!(receivers.usage().sources, 0);
    cluster.close().await?;
    Ok(())
}
