// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Cache and owned response-body conformance through the ordinary shared SDK.
use super::*;
use cellule::raft::hosting::RaftHostOptions;
use cellule::sdk::{cache::MatchOptions, http::Response};
use futures_util::Stream;
use std::{
    pin::Pin,
    task::{Context as TaskContext, Poll},
};

#[derive(Default)]
struct Control {
    calls: AtomicUsize,
    pulls: AtomicUsize,
    drops: AtomicUsize,
    pending: Notify,
    dropped: Notify,
    old: Mutex<Option<Context>>,
}

struct Pending(Arc<Control>);

impl Stream for Pending {
    type Item = std::result::Result<Vec<u8>, String>;

    fn poll_next(self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        self.0.pulls.fetch_add(1, Ordering::AcqRel);
        self.0.pending.notify_one();
        Poll::Pending
    }
}

impl Drop for Pending {
    fn drop(&mut self) {
        self.0.drops.fetch_add(1, Ordering::AcqRel);
        self.0.dropped.notify_one();
    }
}

struct Caches(Arc<Control>);

impl Cell for Caches {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc { method, .. } = invocation else {
                anyhow::bail!("ordinary RPC required")
            };
            self.0.calls.fetch_add(1, Ordering::AcqRel);
            let storage = context.storage()?;
            storage.put_json("before", &json!(method))?;
            match method.as_str() {
                "Exercise" => {
                    // Same validation/body/lifetime assertions as the ordinary
                    // Fleet suite, using this deployment's smaller body budget.
                    cache_contract::check(&context, 128).await?;
                    *self.0.old.lock().unwrap() = Some(context.clone());
                }
                "Stale" => {
                    let old = self
                        .0
                        .old
                        .lock()
                        .unwrap()
                        .clone()
                        .context("prior Context")?;
                    let cache = context.caches().default();
                    ensure!(cache
                        .match_request(&old, "https://cache/key", MatchOptions::default())
                        .await
                        .is_err());
                    ensure!(cache
                        .delete(&old, "https://cache/key", MatchOptions::default())
                        .await
                        .is_err());
                    let mut response = Response::new(200, b"safe".to_vec(), vec![]);
                    ensure!(cache
                        .put(&old, "https://cache/key", &mut response)
                        .await
                        .is_err());
                    ensure!(!response.body_used(), "stale put consumed its body");
                    ensure!(response.bytes(&old).await.is_err());
                    ensure!(!response.body_used(), "stale reader consumed its body");
                }
                "Bounded" => {
                    let max = RaftHostOptions::default().execution.max_result_bytes;
                    let stream =
                        futures_util::stream::iter((0..=max / 1024).map(|_| Ok(vec![1; 1024])));
                    let mut response = Response::streaming(200, Box::pin(stream), vec![]);
                    let error = response
                        .bytes(&context)
                        .await
                        .err()
                        .context("oversized body was accepted")?;
                    ensure!(
                        matches!(
                            error.downcast_ref::<CommandFailure>(),
                            Some(CommandFailure::Overloaded)
                        ),
                        "body limit lost typed refusal: {error:#}"
                    );
                    ensure!(response.body_used());
                    ensure!(
                        response.bytes(&context).await.is_err(),
                        "failed stream was replayed"
                    );
                }
                "Cancel" => {
                    let dropped = self.0.dropped.notified();
                    let pending = self.0.pending.notified();
                    let mut response =
                        Response::streaming(200, Box::pin(Pending(self.0.clone())), vec![]);
                    let mut read = Box::pin(response.bytes(&context));
                    cellule::asyncrt::select! {
                        result = &mut read => anyhow::bail!("held body returned before cancellation: {result:?}"),
                        _ = pending => (),
                    }
                    drop(read);
                    cellule::asyncrt::timeout(Duration::from_secs(1), dropped)
                        .await
                        .context("cancelled stream did not join")?;
                    ensure!(
                        self.0.pulls.load(Ordering::Acquire) != 0
                            && self.0.drops.load(Ordering::Acquire) == 1
                    );
                    ensure!(response.body_used() && response.bytes(&context).await.is_err());
                }
                "Atomic" => {
                    let control = self.0.clone();
                    let current = context.clone();
                    storage
                        .transaction(&context, move |tx| async move {
                            tx.put_json("nested", &json!(true))?;
                            let mut response = Response::streaming(
                                200,
                                Box::pin(Pending(control.clone())),
                                vec![],
                            );
                            let before = control.pulls.load(Ordering::Acquire);
                            let error = response
                                .bytes(&current)
                                .await
                                .err()
                                .context("nested I/O was admitted")?;
                            ensure!(matches!(
                                error.downcast_ref::<CommandFailure>(),
                                Some(CommandFailure::UnsupportedCapability)
                            ));
                            ensure!(
                                control.pulls.load(Ordering::Acquire) == before,
                                "nested I/O polled before rejection"
                            );
                            Ok(())
                        })
                        .await?;
                    ensure!(storage.get_json("nested")? == Some(json!(true)));
                }
                _ => anyhow::bail!("unknown Cache method"),
            }
            ensure!(
                storage.get_json("before")? == Some(json!(method)),
                "body I/O did not resume the original writer"
            );
            storage.put_json("after", &json!(method))?;
            Ok(Output::Rpc(RpcData::Json("\"checked\"".into())))
        })
    }
}

pub async fn qualify(real_rustfs: bool) -> Result<()> {
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            let control = Arc::new(Control::default());
            let observed = control.clone();
            let mut class = RaftClass::new("Counter", 1, [115; 32])?
                .initializer([116; 32], |_, tx| {
                    tx.storage()?.put_json("before", &json!(null))
                })?;
            for (i, method) in ["Exercise", "Stale", "Bounded", "Cancel", "Atomic"]
                .iter()
                .enumerate()
            {
                class = class.json_cell_rpc(*method, [117 + i as u8; 32])?;
            }
            let application = Arc::new(
                Registry::new(|_, _| Box::pin(async { Ok(Output::Done) }))
                    .raft_cell(class, move |_, _| Ok(Arc::new(Caches(observed.clone()))))?,
            );
            let config = configuration::options("shared-cache");
            application.validate_configuration(&config)?;
            let store = Arc::new(if real_rustfs {
                catalog_fault::Store::around(rustfs::store(
                    if minimum == Durability::S3 {
                        "cache-s3"
                    } else {
                        "cache-quorum"
                    },
                    rooted,
                )?)
            } else {
                catalog_fault::Store::default()
            });
            let mut fixture =
                Fixture::with_application(rooted, "Counter", application, store).await?;
            fixture.configuration = Some(config);
            fixture.sql_workers = 1;
            let domain = fixture.domain.clone();
            let mut cluster = Box::pin(ManagedCluster::start_with_applications(
                fixture,
                &[],
                ArchiveSetup::Initialized,
                false,
                None,
                FirstGroupSetup::Normal,
            ))
            .await?;
            let work = domain.run(async {
                let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
                let mut saved = Vec::new();
                for index in 0..2u8 {
                    let history = CellHistory { cluster: cluster.history.cluster, namespace: cluster.history.namespace,
                        cell: CellId::new(format!("Counter:cache-{index}"))?, incarnation: IncarnationId::new([115 + index; 16])? };
                    let cell = cluster.hosts[leader].cell(history.clone())?;
                    cell.enroll(CellEnrollmentRequest { creation: ProposalId::new([117 + index; 16])?, durability: minimum }, TIMEOUT).await?;
                    // Each cell runs a fresh conformance call, never another
                    // cell's receipt. All operations keep the existing 5s cap.
                    let options = interleaving::command(119 + index, 1, minimum)?;
                    ensure!(options.timeout == Duration::from_secs(5));
                    let receipt = cell.command(&cell.contract("Exercise")?, b"{}".to_vec(), options.clone()).await?;
                    ensure!(receipt.result == b"\"checked\"" && receipt.durability == minimum && receipt.witness.group == cluster.history);
                    if index == 0 {
                        for (sequence, method) in [(2, "Stale"), (3, "Bounded"), (4, "Cancel"), (5, "Atomic")] {
                            cell.command(&cell.contract(method)?, b"{}".to_vec(), interleaving::command(119, sequence, minimum)?).await.with_context(|| format!("Cache {method}, extents={rooted} minimum={minimum:?}"))?;
                        }
                    }
                    saved.push((history, options, receipt));
                }
                let before = control.calls.load(Ordering::Acquire);
                ensure!(before == 6, "missing ordinary public callbacks");
                control.old.lock().unwrap().take();
                Box::pin(bindings::restart(&mut cluster)).await?;
                let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
                for (history, options, original) in saved {
                    let cell = cluster.hosts[leader].cell(history)?;
                    let replay = cell.command(&cell.contract("Exercise")?, b"{}".to_vec(), options).await?;
                    ensure!(replay.id == original.id && replay.witness.group == original.witness.group && replay.result == original.result && replay.durability == original.durability && replay.version.history == original.version.history);
                }
                ensure!(control.calls.load(Ordering::Acquire) == before, "retained receipts replayed ephemeral work");
                eprintln!("CG17_CACHE_PROFILE extents={rooted} minimum={minimum:?} real_rustfs={real_rustfs} callbacks={before} cells=2 PASSED");
                Ok::<_, anyhow::Error>(())
            }).await.map_err(anyhow::Error::from).and_then(std::convert::identity);
            control.old.lock().unwrap().take();
            let joined = managed_fixture::close_group_nodes(
                std::mem::take(&mut cluster.nodes),
                &cluster.hosts,
            )
            .await;
            if work.is_err() || joined.is_err() {
                for root in std::mem::take(&mut cluster.roots) {
                    eprintln!("retained Cache voter disk: {}", root.keep().display());
                }
            }
            domain.shutdown().await;
            work?;
            joined?;
        }
    }
    Ok(())
}
