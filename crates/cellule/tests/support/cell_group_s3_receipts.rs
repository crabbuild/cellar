// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Read-only S3 results at a later cut, with bounded payload allocation.
use super::*;
use cellule::raft::hosting::{VersionKeys, VersionSigningKey};

#[path = "cell_group_s3_covered_prefix.rs"]
mod covered_prefix;
use cellule::raft::verification::cell_groups::{dispatch_fault, DispatchFault};
pub(crate) use covered_prefix::s3_evicted_receipt_ignores_unarchived_sibling;

impl Harness {
    pub(super) fn receipt_request(
        &self,
        sequence: u64,
        input: &[u8],
        durability: Durability,
    ) -> Result<CellReceiptRequest> {
        Ok(CellReceiptRequest {
            id: CommandId::new(ClientId::new([188; 16])?, sequence)?,
            contract: self.class.contract("Add").context("Add")?,
            input: input.to_vec(),
            durability,
        })
    }

    async fn lookup(
        &self,
        request: CellReceiptRequest,
        timeout: Duration,
    ) -> Result<CellReceiptInvocation> {
        let mut invocation = self.dispatcher.lookup_receipt(
            self.cell.clone(),
            request,
            CellRoutingLimits {
                timeout,
                max_attempts: 4,
            },
            None,
        )?;
        invocation.begin().await?;
        Ok(invocation)
    }

    async fn now(&self) -> Result<u64> {
        Ok(self
            .fixture
            .cluster
            .domain
            .run(async { cellule::asyncrt::wall_ms().max(0) as u64 })
            .await?)
    }

    async fn token(&self, response: &CellReceiptResponse) -> Result<()> {
        let keys = VersionKeys::new(
            VersionSigningKey::new([89; 32], u64::MAX)?,
            vec![],
            Duration::from_secs(30),
        )?;
        assert_eq!(
            keys.verify_cell(
                response.token(),
                &self.cell,
                self.class.schema_digest(),
                self.now().await?
            )?,
            *response.observation()
        );
        Ok(())
    }

    async fn published_command(&self, sequence: u64, input: &[u8]) -> Result<()> {
        self.published_with_ceiling(sequence, input, None).await
    }

    async fn published_with_ceiling(
        &self,
        sequence: u64,
        input: &[u8],
        ceiling: Option<usize>,
    ) -> Result<()> {
        let mut options = self.fixture.cell_options(&self.cell).await?;
        if let Some(ceiling) = ceiling {
            match &mut options {
                CellSqlOptions::Materialized(o) => o.limits.max_retained_receipts = ceiling,
                CellSqlOptions::Extents(o) => o.limits.max_retained_receipts = ceiling,
            }
        }
        let response = self
            .command_using(
                sequence,
                input,
                Durability::Quorum,
                Duration::from_secs(15),
                options,
            )
            .await?
            .response()
            .await?;
        let index = response
            .local_receipt()
            .expect("local command receipt")
            .position
            .index;
        drop(response);
        archive_controller::published(&self.controllers[0], self.route.history, index).await
    }
}

/// A verified publication can serve while its journaled predecessor awaits
/// retirement. Cleanup still prevents a third allocation and joins on close.
pub(crate) async fn s3_response_precedes_hold_retirement(
    rooted: bool,
    store: Arc<dyn ObjectStore>,
) -> Result<()> {
    let h = Harness::new(rooted, store, 1).await?;
    let previous = h.controllers[0]
        .archive_status(h.route.history)?
        .context("archive status")?
        .published
        .context("initial archive cut")?
        .position()
        .index;
    let gate = h.remote.hold_retirement_after(previous.get());

    struct Release(Arc<archive_controller::archive_store::Gate>);

    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release.notify_one();
        }
    }

    let release = Release(gate.clone());
    let work = async {
        let response = async {
            Ok::<_, anyhow::Error>(
                h.command(
                    1,
                    b"published-before-cleanup",
                    Durability::S3,
                    Duration::from_secs(5),
                )
                .await?
                .response()
                .await?,
            )
        };
        // Keep polling the actual command while retirement is held. Waiting for
        // both outcomes accepts either scheduling order; the hold is not
        // released to make an otherwise expired S3 response succeed.
        let (entered, response) = futures_util::future::join(
            tokio::time::timeout(Duration::from_secs(5), gate.entered.notified()),
            response,
        )
        .await;
        entered.context("previous archive hold reached retirement")?;
        let response = response.context("verified output waited for predecessor cleanup")?;
        assert_eq!(response.durability(), Durability::S3);
        assert_eq!(response.result(), b"published-before-cleanup");
        let covered = response
            .local_receipt()
            .context("local S3 receipt")?
            .position
            .index;
        assert!(gate.publication_index.load(Ordering::Acquire) >= covered.get());

        let registries = h.remote.inner.list(None).try_collect::<Vec<_>>().await?;
        let registry = registries
            .iter()
            .find(|object| object.location.as_ref().ends_with("/ownership/registry"))
            .context("archive registry")?;
        let bytes = h
            .remote
            .inner
            .get(&registry.location)
            .await?
            .bytes()
            .await?;
        let state: serde_json::Value = serde_json::from_slice(&bytes)?;
        assert_eq!(state["holds"].as_array().context("archive holds")?.len(), 2);
        assert!(state["pending"]
            .as_array()
            .context("archive allocations")?
            .is_empty());
        let published = gate.publication_index.load(Ordering::Acquire);
        let version = response.observation().version;
        drop(response);
        // This request arrives after cleanup has entered the remote CAS. It
        // must share the live cut even with the publication lane still blocked.
        let mut lookup = h
            .lookup(
                h.receipt_request(1, b"published-before-cleanup", Durability::S3)?,
                Duration::from_secs(5),
            )
            .await?;
        let retained = lookup
            .execute(
                &h.fixture.runtimes[0],
                &h.fixture.appliers[&(0, h.route.history)].0,
                h.fixture.cell_options(&h.cell).await?,
            )
            .await?;
        assert_eq!(retained.durability(), Durability::S3);
        assert_eq!(retained.observation().version, version);
        assert_eq!(
            retained.receipt().context("covered late receipt")?.result(),
            b"published-before-cleanup"
        );
        drop((retained, lookup));
        let newer = h
            .command(
                2,
                b"quorum-during-cleanup",
                Durability::Quorum,
                Duration::from_secs(5),
            )
            .await?
            .response()
            .await?;
        assert_eq!(newer.durability(), Durability::Quorum);
        assert_eq!(newer.result(), b"quorum-during-cleanup");
        assert!(h
            .remote
            .publication_cuts
            .lock()
            .unwrap()
            .iter()
            .all(|cut| *cut <= published));
        let bytes = h
            .remote
            .inner
            .get(&registry.location)
            .await?
            .bytes()
            .await?;
        let state: serde_json::Value = serde_json::from_slice(&bytes)?;
        assert_eq!(
            state["holds"]
                .as_array()
                .context("retained archive holds")?
                .len(),
            2
        );
        assert!(state["pending"]
            .as_array()
            .context("blocked third allocation")?
            .is_empty());
        drop(newer);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    if let Err(error) = work {
        drop(release);
        h.close().await?;
        return Err(error);
    }
    let mut closing = Box::pin(h.close());
    let early = tokio::time::timeout(Duration::from_millis(30), closing.as_mut()).await;
    let premature = early.is_ok();
    drop(release);
    let closed = match early {
        Ok(result) => result,
        Err(_) => closing.await,
    };
    anyhow::ensure!(!premature, "close released an entered archive retirement");
    closed
}

/// A newly waiting output must not inherit an older job's maintenance delay.
pub(crate) async fn s3_newer_receipt_bypasses_inflight_maintenance(
    rooted: bool,
    store: Arc<dyn ObjectStore>,
) -> Result<()> {
    let mut h = Harness::configured_resources(
        rooted,
        store,
        2,
        Durability::Quorum,
        None,
        None,
        Some(Resources::SlowMaintenance),
    )
    .await?;
    let previous = h.controllers[0]
        .archive_status(h.route.history)?
        .context("archive status")?
        .published
        .context("initial archived cut")?
        .position()
        .index;
    let gate = h.remote.hold_publication_after(previous.get());

    struct Release(Arc<archive_controller::archive_store::Gate>);

    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release.notify_one();
        }
    }

    let release = Release(gate.clone());
    let mut required = None;
    let work = async {
        let first = h
            .command(1, b"first-cut", Durability::S3, Duration::from_secs(5))
            .await?;
        tokio::time::timeout(Duration::from_secs(5), gate.entered.notified()).await?;
        let newer = h
            .command(2, b"newer-cut", Durability::Quorum, Duration::from_secs(5))
            .await?
            .response()
            .await?;
        let version = newer.observation().version;
        required = Some(
            newer
                .local_receipt()
                .context("newer receipt cut")?
                .position
                .index,
        );
        anyhow::ensure!(
            newer
                .local_receipt()
                .context("newer local receipt")?
                .position
                .index
                .get()
                > gate.publication_index.load(Ordering::Acquire),
            "held publication must not cover the newly waiting receipt"
        );
        drop(newer);
        let mut lookup = h
            .lookup(
                h.receipt_request(2, b"newer-cut", Durability::S3)?,
                Duration::from_secs(5),
            )
            .await?;
        let selection = lookup
            .select(
                &h.fixture.runtimes[0],
                &h.fixture.appliers[&(0, h.route.history)].0,
                h.fixture.cell_options(&h.cell).await?,
            )
            .await?;
        let mut response = Box::pin(selection.response());
        anyhow::ensure!(
            tokio::time::timeout(Duration::from_millis(30), response.as_mut())
                .await
                .is_err(),
            "an older unpublished cut cannot prove the newer receipt"
        );
        // The proof and this command use the same controller channel. Completion
        // establishes admission while the older publication is still held.
        let barrier = h
            .command(
                3,
                b"admission-barrier",
                Durability::Quorum,
                Duration::from_secs(5),
            )
            .await?
            .response()
            .await?;
        drop(barrier);
        gate.release.notify_one();
        let first = first.response().await?;
        anyhow::ensure!(first.durability() == Durability::S3);
        drop(first);
        let response = response
            .await
            .context("new foreground proof inherited the old maintenance delay")?;
        anyhow::ensure!(response.durability() == Durability::S3);
        anyhow::ensure!(response.observation().version.sequence >= version.sequence);
        anyhow::ensure!(
            response.receipt().context("new archived receipt")?.result() == b"newer-cut"
        );
        h.token(&response).await?;
        anyhow::ensure!(h.calls.load(Ordering::Acquire) == 3);
        drop((response, lookup));
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let work = work.with_context(|| {
        let status = h.controllers[0]
            .archive_status(h.route.history)
            .map(|status| {
                status.map(|status| {
                    (
                        status.published.map(|marker| marker.position().index),
                        status.attempts,
                        status.error.map(|error| error.to_string()),
                    )
                })
            });
        format!("inflight archive: extents={rooted}, required={required:?}, status={status:?}")
    });
    drop(release);
    if work.is_err() {
        h.fixture.cluster._root.disable_cleanup(true);
        eprintln!(
            "retained inflight archive disk: {}",
            h.fixture.cluster._root.path().display()
        );
    }
    let closed = h.close().await;
    work?;
    closed
}

/// An idle publisher keeps an already-proved S3 output's physical verification.
/// A background-only cut cannot authorize a later Quorum-to-S3 upgrade.
/// Registry authority remains available; rereading the verified chunks is denied.
pub(crate) async fn s3_idle_observation_reuses_verification(
    rooted: bool,
    store: Arc<dyn ObjectStore>,
) -> Result<()> {
    let mut h = Harness::new(rooted, store, 1).await?;
    let proved = h
        .command(1, b"idle-cut", Durability::S3, Duration::from_secs(5))
        .await?
        .response()
        .await?;
    anyhow::ensure!(proved.durability() == Durability::S3);
    anyhow::ensure!(proved.result() == b"idle-cut");
    let expected = proved.observation().version.clone();
    drop(proved);
    h.remote.deny_chunk_reads.store(true, Ordering::Release);
    let work = async {
        let mut lookup = h
            .lookup(
                h.receipt_request(2, b"not-submitted", Durability::S3)?,
                Duration::from_secs(5),
            )
            .await?;
        let response = lookup
            .execute(
                &h.fixture.runtimes[0],
                &h.fixture.appliers[&(0, h.route.history)].0,
                h.fixture.cell_options(&h.cell).await?,
            )
            .await
            .context("idle observation repeated completed physical verification")?;
        anyhow::ensure!(response.durability() == Durability::S3);
        anyhow::ensure!(response.receipt().is_none());
        anyhow::ensure!(response.observation().version == expected);
        h.token(&response).await?;
        anyhow::ensure!(h.remote.denied_chunk_reads.load(Ordering::Acquire) == 0);
        anyhow::ensure!(h.calls.load(Ordering::Acquire) == 1);
        drop((response, lookup));
        // Wait for the actual predecessor release before counting clean
        // lookups. A proof-only request must not start another publication.
        let registry = h
            .remote
            .inner
            .list(None)
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .find(|object| object.location.as_ref().ends_with("/ownership/registry"))
            .context("idle registry")?;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let bytes = h
                    .remote
                    .inner
                    .get(&registry.location)
                    .await?
                    .bytes()
                    .await?;
                let state: serde_json::Value = serde_json::from_slice(&bytes)?;
                if state["holds"].as_array().context("idle holds")?.len() == 1
                    && state["pending"]
                        .as_array()
                        .context("idle pending")?
                        .is_empty()
                {
                    return Ok::<_, anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await??;
        let attempts = || -> Result<u64> {
            Ok(h.controllers[0]
                .archive_status(h.route.history)?
                .context("idle status")?
                .attempts)
        };
        let before = attempts()?;
        for _ in 0..3 {
            let mut next = h
                .lookup(
                    h.receipt_request(2, b"not-submitted", Durability::S3)?,
                    Duration::from_secs(5),
                )
                .await?;
            let observed = next
                .execute(
                    &h.fixture.runtimes[0],
                    &h.fixture.appliers[&(0, h.route.history)].0,
                    h.fixture.cell_options(&h.cell).await?,
                )
                .await?;
            assert_eq!(observed.durability(), Durability::S3);
            assert!(observed.receipt().is_none());
            assert_eq!(observed.observation().version, expected);
        }
        assert_eq!(before, attempts()?, "proof-only demand started publication");
        assert_eq!(h.remote.denied_chunk_reads.load(Ordering::Acquire), 0);
        h.remote.deny_chunk_reads.store(false, Ordering::Release);
        // A new cut must evict the cached physical admission before recovery.
        let response = h
            .command(2, b"new-cut", Durability::S3, Duration::from_secs(5))
            .await?
            .response()
            .await?;
        anyhow::ensure!(response.durability() == Durability::S3);
        anyhow::ensure!(response.observation().version.sequence > expected.sequence);
        anyhow::ensure!(response.result() == b"new-cut");
        anyhow::ensure!(h.calls.load(Ordering::Acquire) == 2);
        drop(response);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    h.remote.deny_chunk_reads.store(false, Ordering::Release);
    if work.is_err() {
        h.fixture.cluster._root.disable_cleanup(true);
        eprintln!(
            "retained idle-proof disk: {}",
            h.fixture.cluster._root.path().display()
        );
    }
    let closed = h.close().await;
    work?;
    closed
}

/// A proof arriving during background publication must consume its already
/// verified physical cut, without downloading that same checkpoint again.
pub(crate) async fn s3_late_receipt_uses_completed_verification(
    rooted: bool,
    store: Arc<dyn ObjectStore>,
) -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("cellule::raft::group_archive=debug")
        .with_test_writer()
        .try_init();
    let h = Harness::new(rooted, store, 1).await?;
    let previous = h.controllers[0]
        .archive_status(h.route.history)?
        .context("archive status")?
        .published
        .context("initial archived cut")?
        .position()
        .index;
    let gate = h.remote.hold_publication_after(previous.get());

    struct Release(Arc<archive_controller::archive_store::Gate>);

    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release.notify_one();
        }
    }
    let release = Release(gate.clone());
    let work = async {
        let written = h
            .command(1, b"late-proof", Durability::Quorum, Duration::from_secs(5))
            .await?
            .response()
            .await?;
        let version = written.observation().version;
        let written_index = written
            .local_receipt()
            .context("local write")?
            .position
            .index;
        drop(written);
        tokio::time::timeout(Duration::from_secs(5), gate.entered.notified()).await?;
        anyhow::ensure!(
            gate.publication_index.load(Ordering::Acquire) >= written_index.get(),
            "the gated publication must already verify the requested receipt cut"
        );
        // This job began with no proof requests and has already independently
        // recovered its source cut. Queue the lookup only after that recovery.
        let mut lookup = h
            .lookup(
                h.receipt_request(1, b"late-proof", Durability::S3)?,
                Duration::from_secs(5),
            )
            .await?;
        let selection = lookup
            .select(
                &h.fixture.runtimes[0],
                &h.fixture.appliers[&(0, h.route.history)].0,
                h.fixture.cell_options(&h.cell).await?,
            )
            .await?;
        let mut response = Box::pin(selection.response());
        anyhow::ensure!(
            tokio::time::timeout(Duration::from_millis(30), response.as_mut())
                .await
                .is_err(),
            "unpublished archive must not acknowledge a queued S3 proof"
        );
        // This new command follows the proof on the same controller request
        // channel. Its completion establishes that the queued proof was admitted
        // while publication was held, independently of the scheduler's timing.
        // The newer quorum cut need not be covered by this historical lookup.
        let newer = h
            .command(2, b"newer-cut", Durability::Quorum, Duration::from_secs(5))
            .await?
            .response()
            .await?;
        anyhow::ensure!(newer.observation().version.sequence > version.sequence);
        drop(newer);
        // Registry confirmation remains available. A redundant physical replay
        // now fails at the real object-store boundary rather than a timing oracle.
        h.remote.deny_chunk_reads.store(true, Ordering::Release);
        gate.release.notify_one();
        let response = response.await?;
        anyhow::ensure!(response.durability() == Durability::S3);
        anyhow::ensure!(response.observation().version == version);
        anyhow::ensure!(response.receipt().context("archived receipt")?.result() == b"late-proof");
        h.token(&response).await?;
        anyhow::ensure!(
            h.remote.denied_chunk_reads.load(Ordering::Acquire) == 0,
            "late proof must reuse the live completed verification"
        );
        drop((response, lookup));
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let denied_reads = h.remote.denied_chunk_reads.load(Ordering::Acquire);
    let work = work.with_context(|| {
        format!(
            "completed verification handoff: extents={rooted}, denied chunk reads={denied_reads}"
        )
    });
    h.remote.deny_chunk_reads.store(false, Ordering::Release);
    drop(release);
    let closed = h.close().await;
    work?;
    closed
}

pub(crate) async fn s3_receipt_observations(
    rooted: bool,
    store: Arc<dyn ObjectStore>,
) -> Result<()> {
    let h = Harness::new(rooted, store, 1).await?;
    let pool = &h.fixture.appliers[&(0, h.route.history)].0;
    let runtime = &h.fixture.runtimes[0];
    let requested = h.receipt_request(1, b"late", Durability::S3)?;
    let mut unknown = h.lookup(requested.clone(), Duration::from_secs(15)).await?;
    let response = unknown
        .execute(runtime, pool, h.fixture.cell_options(&h.cell).await?)
        .await?;
    assert_eq!(response.durability(), Durability::S3);
    assert!(response.receipt().is_none());
    assert_eq!(response.observation().version.sequence.get(), 1);
    h.token(&response).await?;
    drop(response);
    drop(unknown);
    let mut lookup = h.lookup(requested.clone(), Duration::from_secs(15)).await?;
    let selection = lookup
        .select(runtime, pool, h.fixture.cell_options(&h.cell).await?)
        .await?;
    assert_eq!(h.controllers[0].usage().retained_s3, 1);
    assert_eq!(h.controllers[0].usage().s3_bytes, 8192);
    assert_eq!(pool.usage()?.retained_operations, 0);
    // The original SQL read observed None at version 1. The same one-slot node
    // can now commit and archive the command before proof submission.
    h.published_command(1, b"late").await?;
    let response = selection.response().await?;
    assert_eq!(response.durability(), Durability::S3);
    assert_eq!(
        response
            .receipt()
            .context("later archived receipt")?
            .result(),
        b"late"
    );
    assert_eq!(response.observation().version.sequence.get(), 2);
    assert_eq!(h.archive.tails.usage().operations, 1);
    assert_eq!(h.controllers[0].usage().s3_bytes, 8192 + 2 * b"late".len());
    h.token(&response).await?;
    drop(response);
    drop(lookup);
    // A retained result is exact across newer images, and its token identifies
    // the actually inspected archived image rather than the older SQL selection.
    let mut known = h.lookup(requested, Duration::from_secs(15)).await?;
    let selection = known
        .select(runtime, pool, h.fixture.cell_options(&h.cell).await?)
        .await?;
    h.published_command(2, b"").await?;
    let response = selection.response().await?;
    assert_eq!(
        response.receipt().context("retained result")?.result(),
        b"late"
    );
    assert_eq!(response.observation().version.sequence.get(), 3);
    h.token(&response).await?;
    drop(response);
    drop(known);
    let mut empty = h
        .lookup(
            h.receipt_request(2, b"", Durability::S3)?,
            Duration::from_secs(15),
        )
        .await?;
    let response = empty
        .execute(runtime, pool, h.fixture.cell_options(&h.cell).await?)
        .await?;
    assert_eq!(
        response.receipt().map(|row| row.result()),
        Some(b"".as_slice())
    );
    drop(response);
    drop(empty);
    let mut missing = h.receipt_request(1, b"missing", Durability::S3)?;
    missing.id = CommandId::new(ClientId::new([189; 16])?, 1)?;
    let mut missing = h.lookup(missing, Duration::from_secs(15)).await?;
    let response = missing
        .execute(runtime, pool, h.fixture.cell_options(&h.cell).await?)
        .await?;
    assert!(response.receipt().is_none());
    assert_eq!(response.durability(), Durability::S3);
    assert_eq!(response.observation().version.sequence.get(), 3);
    drop(response);
    drop(missing);
    // A provider in the same domain cannot lend a different runtime's proof.
    let foreign = h.dispatcher.clone().with_s3(&h.controllers[1])?;
    let mut foreign = foreign.lookup_receipt(
        h.cell.clone(),
        h.receipt_request(1, b"late", Durability::S3)?,
        CellRoutingLimits {
            timeout: Duration::from_secs(15),
            max_attempts: 4,
        },
        None,
    )?;
    foreign.begin().await?;
    assert!(matches!(
        foreign
            .select(runtime, pool, h.fixture.cell_options(&h.cell).await?)
            .await
            .as_ref()
            .err()
            .and_then(dispatch_fault),
        Some(DispatchFault::Runtime(RuntimeError::Invalid(_)))
    ));
    drop(foreign);
    assert_eq!(h.calls.load(Ordering::SeqCst), 2);
    assert_eq!(h.initializations.load(Ordering::SeqCst), 0);
    assert_eq!(h.controllers[0].usage().retained_s3, 0);
    assert_eq!(pool.usage()?.retained_operations, 0);
    h.close().await
}

pub(crate) async fn s3_receipt_minimums(rooted: bool, store: Arc<dyn ObjectStore>) -> Result<()> {
    for minimum in [Durability::Quorum, Durability::S3] {
        let backend = Arc::new(object_store::prefix::PrefixStore::new(
            store.clone(),
            ObjectPath::from(if minimum == Durability::S3 {
                "namespace-s3"
            } else {
                "namespace-quorum"
            }),
        ));
        let h = Harness::with_minimum(rooted, backend, 1, minimum).await?;
        let pool = &h.fixture.appliers[&(0, h.route.history)].0;
        let runtime = &h.fixture.runtimes[0];
        let result = h
            .command(1, b"once", Durability::S3, Duration::from_secs(15))
            .await?
            .response()
            .await?;
        drop(result);
        let request = h.receipt_request(1, b"once", Durability::Quorum)?;
        let mut lookup = h.lookup(request, Duration::from_secs(15)).await?;
        let selection = lookup
            .select(runtime, pool, h.fixture.cell_options(&h.cell).await?)
            .await?;
        assert_eq!(h.controllers[0].usage().retained_s3, 1);
        assert_eq!(pool.usage()?.retained_operations, 0);
        drop(selection);
        assert_eq!(h.controllers[0].usage().retained_s3, 0);
        drop(lookup);
        let mut lookup = h
            .lookup(
                h.receipt_request(1, b"once", Durability::Quorum)?,
                Duration::from_secs(15),
            )
            .await?;
        let response = lookup
            .execute(runtime, pool, h.fixture.cell_options(&h.cell).await?)
            .await?;
        assert_eq!(response.durability(), Durability::S3);
        assert_eq!(
            response
                .receipt()
                .context("stored S3 minimum")?
                .minimum_durability(),
            Durability::S3
        );
        assert_eq!(response.receipt().unwrap().result(), b"once");
        h.token(&response).await?;
        drop(response);
        drop(lookup);
        if minimum == Durability::Quorum {
            let gateway = h.fixture.transports[0].install_cell_command_gateway(
                h.dispatcher.clone(),
                h.controllers[0].clone(),
                cellule::raft::verification::cell_groups::CellGroupNamespaceStorage::new(
                    h.fixture.cell_options(&h.cell).await?,
                )?,
            )?;
            let router = super::super::query_origins::Router::start(&h.fixture).await?;
            router
                .transport
                .install_cell_query_group(h.fixture.tcp_route(h.route.history)?)?;
            router.grant(&h.fixture, 1)?;
            h.fixture.transports[0].grant_command_origin(
                cellule::raft::hosting::NamespaceCommandOrigin {
                    cluster: h.route.history.cluster,
                    namespace: h.route.history.namespace,
                    revision: 1,
                    peer: router.peer.clone(),
                },
            )?;
            // A Quorum retry of an S3 command must achieve and report S3
            // through the authenticated wire, without invoking its callback.
            let mut remote = h
                .lookup(
                    h.receipt_request(1, b"once", Durability::Quorum)?,
                    Duration::from_secs(15),
                )
                .await?;
            let response = remote
                .execute_remote(&router.transport, MemberId::new(1)?)
                .await?;
            assert_eq!(response.durability(), Durability::S3);
            assert_eq!(response.result(), Some(b"once".as_slice()));
            drop(response);
            drop(remote);
            controller::wait_for(async || Ok(h.controllers[0].usage().retained_s3 == 0)).await?;
            let mut duplicate = h
                .dispatcher
                .command(
                    h.cell.clone(),
                    CellCommandRequest {
                        id: CommandId::new(ClientId::new([188; 16])?, 1)?,
                        contract: h.class.contract("Add").context("Add")?,
                        input: b"once".to_vec(),
                        durability: Durability::Quorum,
                        retry_until_ms: h.retry_until,
                    },
                    CellRoutingLimits {
                        timeout: Duration::from_secs(15),
                        max_attempts: 4,
                    },
                    None,
                )
                .await?;
            duplicate.begin().await?;
            let response = duplicate
                .execute_remote(&router.transport, MemberId::new(1)?)
                .await?;
            assert_eq!(response.durability(), Durability::S3);
            assert_eq!(response.result(), b"once");
            drop(response);
            drop(duplicate);
            controller::wait_for(async || Ok(h.controllers[0].usage().retained_s3 == 0)).await?;
            assert!(h.controllers[0].group_failure(h.route.history)?.is_none());
            drop(gateway);
            router.close().await?;
        }
        let mut missing = h.receipt_request(1, b"missing", Durability::Quorum)?;
        missing.id = CommandId::new(ClientId::new([189; 16])?, 1)?;
        let mut missing = h.lookup(missing, Duration::from_secs(15)).await?;
        let response = missing
            .execute(runtime, pool, h.fixture.cell_options(&h.cell).await?)
            .await?;
        assert!(response.receipt().is_none());
        assert_eq!(response.durability(), minimum);
        drop(response);
        drop(missing);
        assert_eq!(h.calls.load(Ordering::SeqCst), 1);
        h.close().await?;
    }
    Ok(())
}

pub(crate) async fn s3_receipt_failures(rooted: bool, store: Arc<dyn ObjectStore>) -> Result<()> {
    for profile in ["conflict", "expiry", "allocation"] {
        let backend = Arc::new(object_store::prefix::PrefixStore::new(
            store.clone(),
            ObjectPath::from(profile),
        ));
        let mut h = Harness::configured(
            rooted,
            backend,
            1,
            Durability::Quorum,
            (profile == "allocation").then_some(40 * 1024),
        )
        .await?;
        let mut expiry = None;
        if profile == "expiry" {
            h.retry_until = h.now().await? + 2000;
            expiry = Some(h.retry_until);
            h.published_command(1, b"wanted").await?;
            h.retry_until = h.now().await? + 60_000;
            h.published_command(2, b"protected-latest").await?;
        }
        let pool = &h.fixture.appliers[&(0, h.route.history)].0;
        let runtime = &h.fixture.runtimes[0];
        let mut lookup = h
            .lookup(
                h.receipt_request(1, b"wanted", Durability::S3)?,
                Duration::from_secs(15),
            )
            .await?;
        let selection = lookup
            .select(runtime, pool, h.fixture.cell_options(&h.cell).await?)
            .await?;
        assert_eq!(pool.usage()?.retained_operations, 0);
        if profile == "expiry" {
            let expiry = expiry.context("original retry horizon")?;
            controller::wait_for(async || Ok(h.now().await? > expiry)).await?;
            // Only the retry horizon changes; the selected original operation,
            // inputs and deadline stay sealed in the lookup phase.
            h.retry_until = h.now().await? + 60_000;
            // Two retained rows fill this new scenario's ceiling. Maintenance
            // prunes only the expired prefix; the latest receipt stays protected.
            h.published_with_ceiling(3, b"next", Some(2)).await?;
        } else {
            h.published_command(
                1,
                if profile == "conflict" {
                    b"other"
                } else {
                    b"wanted"
                },
            )
            .await?;
        }
        let error = selection
            .response()
            .await
            .err()
            .context("typed archived refusal")?;
        assert!(
            matches!(dispatch_fault(&error), Some(DispatchFault::Execution(ExecutionError::Refused(failure))) if match profile {
                "conflict" => *failure == CommandFailure::CommandConflict,
                "expiry" => *failure == CommandFailure::CommandExpired,
                _ => *failure == CommandFailure::Overloaded,
            })
        );
        drop(lookup);
        assert_eq!(h.controllers[0].usage().retained_s3, 0);
        assert_eq!(h.controllers[0].usage().s3_bytes, 0);
        assert_eq!(pool.usage()?.retained_operations, 0);
        assert!(h.controllers[0].group_failure(h.route.history)?.is_none());
        if profile == "allocation" {
            // The legitimate 40 KiB result remains readable by Quorum. It must
            // be refused before payload allocation when the 64 KiB S3 budget
            // cannot retain the original and extra read bytes. No quota grows.
            let mut read = h
                .lookup(
                    h.receipt_request(1, b"wanted", Durability::Quorum)?,
                    Duration::from_secs(15),
                )
                .await?;
            let result = read
                .execute(runtime, pool, h.fixture.cell_options(&h.cell).await?)
                .await?;
            assert_eq!(
                result
                    .receipt()
                    .context("intact large result")?
                    .result()
                    .len(),
                40 * 1024
            );
            assert_eq!(result.durability(), Durability::Quorum);
            drop(result);
            drop(read);
        }
        assert_eq!(
            h.calls.load(Ordering::SeqCst),
            if profile == "expiry" { 3 } else { 1 }
        );
        h.close().await?;
    }
    Ok(())
}

pub(crate) async fn s3_receipt_deadline(
    rooted: bool,
    store: Arc<dyn ObjectStore>,
    cancel: bool,
) -> Result<()> {
    let h = Harness::new(rooted, store, 1).await?;
    let pool = &h.fixture.appliers[&(0, h.route.history)].0;
    let runtime = &h.fixture.runtimes[0];
    let request = h.receipt_request(1, b"after", Durability::S3)?;
    let mut lookup = h
        .lookup(request.clone(), Duration::from_millis(800))
        .await?;
    let selection = lookup
        .select(runtime, pool, h.fixture.cell_options(&h.cell).await?)
        .await?;
    h.remote.outage.store(true, Ordering::Release);
    let attempts = h.controllers[0]
        .archive_status(h.route.history)?
        .context("archive registration")?
        .attempts;
    let mut pending = Box::pin(selection.response());
    assert!(futures_util::poll!(pending.as_mut()).is_pending());
    controller::wait_for(async || {
        Ok(h.controllers[0]
            .archive_status(h.route.history)?
            .context("archive status")?
            .attempts
            > attempts
            && h.controllers[0].usage().retained_s3 == 1)
    })
    .await?;
    assert_eq!(pool.usage()?.retained_operations, 0);
    if !cancel {
        assert!(matches!(
            pending
                .as_mut()
                .await
                .as_ref()
                .err()
                .and_then(dispatch_fault),
            Some(DispatchFault::Runtime(RuntimeError::DeadlineExceeded))
        ));
    }
    drop(pending);
    drop(lookup);
    controller::wait_for(async || Ok(h.controllers[0].usage().retained_s3 == 0)).await?;
    assert!(h.controllers[0].group_failure(h.route.history)?.is_none());
    let response = h
        .command(1, b"after", Durability::Quorum, Duration::from_secs(15))
        .await?
        .response()
        .await?;
    drop(response);
    h.remote.outage.store(false, Ordering::Release);
    let mut retry = h.lookup(request, Duration::from_secs(15)).await?;
    let response = retry
        .execute(runtime, pool, h.fixture.cell_options(&h.cell).await?)
        .await?;
    assert_eq!(response.durability(), Durability::S3);
    assert_eq!(
        response.receipt().context("original command")?.result(),
        b"after"
    );
    assert_eq!(h.calls.load(Ordering::SeqCst), 1);
    drop(response);
    drop(retry);
    assert_eq!(pool.usage()?.retained_operations, 0);
    h.close().await
}

/// A newly waiting S3 receipt must precede an unrelated queued background cut.
/// The background gate remains physically held until that receipt is observed.
pub(crate) async fn s3_foreground_receipt_precedes_queued_background_archive(
    rooted: bool,
    store: Arc<dyn ObjectStore>,
) -> Result<()> {
    let h = Harness::configured_resources(
        rooted,
        store,
        2,
        Durability::Quorum,
        None,
        None,
        Some(Resources::QueuedBackgroundArchives),
    )
    .await?;
    let first = &h.background_archives[0];
    let second = &h.background_archives[1];
    let active = first.1.hold_publication();
    let queued = second.1.hold_publication();
    let current = h.controllers[0]
        .archive_status(h.route.history)?
        .context("foreground archive status")?
        .published
        .context("foreground initial publication")?
        .position()
        .index;
    let foreground = h.remote.hold_publication_after(current.get());

    struct Release(Vec<Arc<archive_controller::archive_store::Gate>>);

    impl Drop for Release {
        fn drop(&mut self) {
            for gate in &self.0 {
                gate.release.notify_one();
            }
        }
    }
    let release = Release(vec![active.clone(), queued.clone(), foreground.clone()]);
    let work = async {
        archive_controller::add(&h.fixture, first.0.birth.route(), false, 1).await?;
        tokio::time::timeout(Duration::from_secs(5), active.entered.notified()).await?;
        // This older dirty group enters the same publication queue first.
        archive_controller::add(&h.fixture, second.0.birth.route(), false, 1).await?;
        let command = h.command(1, b"foreground", Durability::Quorum, Duration::from_secs(5)).await?.response().await?;
        let required = command.local_receipt().context("foreground local receipt")?.position.index;
        drop(command);
        let mut lookup = h.lookup(h.receipt_request(1, b"foreground", Durability::S3)?, Duration::from_secs(5)).await?;
        let selection = lookup.select(&h.fixture.runtimes[0], &h.fixture.appliers[&(0, h.route.history)].0,
            h.fixture.cell_options(&h.cell).await?).await?;
        let mut response = Box::pin(selection.response());
        tokio::time::timeout(Duration::from_secs(5), async {
            cellule::asyncrt::select! {
                _ = foreground.entered.notified() => Ok::<_, anyhow::Error>(()),
                result = response.as_mut() => {
                    result.context("foreground proof completed before its required publication")?;
                    anyhow::bail!("an unpublished required cut supplied a receipt")
                }
            }
        }).await.context("required foreground publication never entered")??;
        anyhow::ensure!(tokio::time::timeout(Duration::from_millis(30), response.as_mut()).await.is_err(),
            "held required publication cannot cover the new receipt");
        // Same controller channel: complete a Quorum command after admission of
        // the S3 request, before releasing the active background publication.
        drop(h.command(2, b"barrier", Durability::Quorum, Duration::from_secs(5)).await?.response().await?);
        foreground.release.notify_one();
        active.release.notify_one();
        let response = response.await.with_context(|| format!(
            "foreground receipt waited behind queued background publication: extents={rooted}, required={required:?}, queued_background_entered={}",
            queued.publication_index.load(Ordering::Acquire)))?;
        anyhow::ensure!(response.durability() == Durability::S3);
        anyhow::ensure!(response.receipt().context("archived foreground receipt")?.result() == b"foreground");
        h.token(&response).await?;
        anyhow::ensure!(h.calls.load(Ordering::Acquire) == 2, "business callback replayed");
        drop((response, lookup));
        Ok::<_, anyhow::Error>(())
    }.await;
    drop(release);
    let closed = h.close().await;
    work.and(closed)
}

/// A foreground proof for another group progresses while an older background
/// publication remains physically entered, without adding any pool credit.
pub(crate) async fn s3_foreground_progresses_during_background_publication(
    rooted: bool,
    store: Arc<dyn ObjectStore>,
    join_foreground: bool,
) -> Result<()> {
    let mut h = Harness::configured_resources(
        rooted,
        store,
        2,
        Durability::Quorum,
        None,
        None,
        Some(Resources::QueuedBackgroundArchives),
    )
    .await?;
    h.retain_disks("foreground-held-background");
    let (background, remote) = &h.background_archives[0];
    let group = background.birth.route().history;
    let previous = h.controllers[0]
        .archive_status(group)?
        .context("background archive status")?
        .published
        .context("background initial cut")?
        .position()
        .index;
    let held = remote.hold_publication_after(previous.get());

    struct Release(Vec<Arc<archive_controller::archive_store::Gate>>);

    impl Drop for Release {
        fn drop(&mut self) {
            for gate in &self.0 {
                gate.release.notify_one();
            }
        }
    }
    let release = Release(vec![held.clone()]);
    let work = async {
        let cut = archive_controller::add(&h.fixture, background.birth.route(), false, 1).await?;
        tokio::time::timeout(Duration::from_secs(5), held.entered.notified())
            .await
            .context("background publication did not enter its actual CAS")?;
        anyhow::ensure!(held.publication_waiting.load(Ordering::Acquire));
        anyhow::ensure!(held.publication_index.load(Ordering::Acquire) >= cut.get());
        anyhow::ensure!(h.archive.checkpoints.usage().sources == 0);
        anyhow::ensure!(h.archive.checkpoints.usage().retained_bytes > 0);
        anyhow::ensure!(h.archive.tails.usage().operations == 0);
        anyhow::ensure!(h.archive.tails.usage().retained_bytes > 0);
        let mut last = 0;
        for (sequence, input) in [(1, b"independent".as_slice()), (2, b"continued".as_slice())] {
            let response = h
                .command(sequence, input, Durability::S3, Duration::from_secs(5))
                .await?
                .response()
                .await
                .context(
                    "foreground S3 response waited behind another group's background publication",
                )?;
            anyhow::ensure!(response.durability() == Durability::S3);
            let receipt = response.local_receipt().context("independent receipt")?;
            anyhow::ensure!(receipt.receipt.result() == input);
            anyhow::ensure!(response.observation().version.history == h.cell);
            last = receipt.position.index.get();
            anyhow::ensure!(
                held.publication_waiting.load(Ordering::Acquire),
                "the older background publication escaped its gate"
            );
            anyhow::ensure!(
                h.calls.load(Ordering::Acquire) == sequence as usize,
                "business callback repeated"
            );
        }
        if join_foreground {
            // Hold a newly admitted foreground cut through joined shutdown.
            // This new cut cannot be mistaken for cleanup of the previous cut.
            let gate = h.remote.hold_publication_after(last);

            struct Resume(Arc<archive_controller::archive_store::Gate>);

            impl Drop for Resume {
                fn drop(&mut self) {
                    self.0.release.notify_one();
                }
            }
            let resume = Resume(gate.clone());
            let call = h
                .command(3, b"close-pending", Durability::S3, Duration::from_secs(5))
                .await?;
            tokio::time::timeout(Duration::from_secs(5), gate.entered.notified())
                .await
                .context("foreground publication did not enter its actual CAS")?;
            anyhow::ensure!(gate.publication_waiting.load(Ordering::Acquire));
            held.release.notify_one();
            archive_controller::published(&h.controllers[0], group, cut).await?;
            let error = call
                .response()
                .await
                .err()
                .context("expired foreground call reported success")?;
            anyhow::ensure!(
                error.ambiguous,
                "expiry lost an entered mutation's ambiguity"
            );
            anyhow::ensure!(gate.publication_waiting.load(Ordering::Acquire));
            anyhow::ensure!(
                h.calls.load(Ordering::Acquire) == 3,
                "expired foreground mutation replayed"
            );
            let mut closed = Box::pin(h.controllers[0].close());
            anyhow::ensure!(
                tokio::time::timeout(Duration::from_secs(1), closed.as_mut())
                    .await
                    .is_err(),
                "shutdown abandoned an entered foreground publication"
            );
            anyhow::ensure!(gate.publication_waiting.load(Ordering::Acquire));
            drop(resume);
            closed.await?;
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    if work.is_err() {
        eprintln!(
            "foreground publication pools: io={:?} owners={:?} tails={:?} checkpoints={:?}",
            h.archive.io.usage(),
            h.archive.owners.usage(),
            h.archive.tails.usage(),
            h.archive.checkpoints.usage(),
        );
        for selected in [group, h.route.history] {
            if let Some(status) = h.controllers[0].archive_status(selected)? {
                eprintln!(
                    "foreground publication status: group={:?} attempts={} error={:?}",
                    selected.group, status.attempts, status.error,
                );
            }
        }
    }
    drop(release);
    let resumed = if work.is_ok() && !join_foreground {
        archive_controller::published(
            &h.controllers[0],
            group,
            LogIndex::new(held.publication_index.load(Ordering::Acquire)),
        )
        .await
    } else {
        Ok(())
    };
    let closed = h.close().await;
    work.and(resumed).and(closed)
}

pub(crate) async fn s3_unrelated_publication_precedes_held_retirement(
    rooted: bool,
    store: Arc<dyn ObjectStore>,
) -> Result<()> {
    let mut h = Harness::configured_resources(
        rooted,
        store,
        2,
        Durability::Quorum,
        None,
        None,
        Some(Resources::QueuedBackgroundArchives),
    )
    .await?;
    h.retain_disks("unrelated-retirement");
    let (background, remote) = &h.background_archives[0];
    let group = background.birth.route().history;
    let previous = h.controllers[0]
        .archive_status(group)?
        .context("background archive status")?
        .published
        .context("background initial cut")?
        .position()
        .index;
    let held = remote.hold_retirement_after(previous.get());

    struct Release(Arc<archive_controller::archive_store::Gate>);

    impl Drop for Release {
        fn drop(&mut self) {
            self.0.release.notify_one();
        }
    }
    let release = Release(held.clone());
    let work = async {
        let cut = archive_controller::add(&h.fixture, background.birth.route(), false, 1).await?;
        archive_controller::published(&h.controllers[0], group, cut).await?;
        tokio::time::timeout(Duration::from_secs(5), held.entered.notified())
            .await
            .context("predecessor retirement did not enter its actual CAS")?;
        anyhow::ensure!(held.publication_index.load(Ordering::Acquire) >= cut.get());
        // A different group needs a new archive, not a replay of an already
        // covered receipt. Its original five-second request cannot depend on
        // completion of the other group's predecessor-release operation.
        let response = h
            .command(1, b"independent", Durability::S3, Duration::from_secs(5))
            .await?
            .response()
            .await
            .context("unrelated S3 publication waited behind held retirement")?;
        anyhow::ensure!(response.durability() == Durability::S3);
        anyhow::ensure!(
            response
                .local_receipt()
                .context("independent receipt")?
                .receipt
                .result()
                == b"independent"
        );
        anyhow::ensure!(
            h.calls.load(Ordering::Acquire) == 1,
            "business callback replayed"
        );
        anyhow::ensure!(
            held.retirement_waiting.load(Ordering::Acquire),
            "retirement stopped waiting before the independent response"
        );
        anyhow::ensure!(
            !h.controllers[0]
                .archive_status(group)?
                .context("held archive status")?
                .stopped
        );
        drop(response);
        let second = h
            .command(2, b"continued", Durability::S3, Duration::from_secs(5))
            .await?
            .response()
            .await
            .context("continued independent S3 publication stalled")?;
        anyhow::ensure!(second.durability() == Durability::S3);
        anyhow::ensure!(
            second
                .local_receipt()
                .context("continued receipt")?
                .receipt
                .result()
                == b"continued"
        );
        anyhow::ensure!(
            h.calls.load(Ordering::Acquire) == 2 && held.retirement_waiting.load(Ordering::Acquire),
            "continuation replayed or the held release escaped its gate"
        );
        drop(second);
        Ok::<_, anyhow::Error>(())
    }
    .await;
    drop(release);
    let resumed = async {
        if work.is_ok() {
            let cut =
                archive_controller::add(&h.fixture, background.birth.route(), false, 2).await?;
            archive_controller::published(&h.controllers[0], group, cut)
                .await
                .context("held group failed to resume after predecessor release")?;
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let closed = h.close().await;
    work.and(resumed).and(closed)
}
