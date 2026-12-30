// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Retirement checks are activation-scoped, never time-based negative caching.
use super::*;
use cellule::sdk::containers::SandboxCatalog;
use futures_util::stream::BoxStream;
use object_store::{
    path::Path as ObjectPath, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta,
    ObjectStore, PutMultipartOptions, PutOptions, PutPayload, PutResult,
};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use tokio::sync::Notify;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn local_retirement_storage_is_ready_before_ingress_admission() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let core = Executor::new("retirement-readiness")?;
    let node = start(
        "retirement-readiness",
        "local",
        directory.path(),
        &core,
        None,
        None,
        0,
    )
    .await?;
    // No application request has run. Opening read-only must find the complete
    // durable schema rather than creating it inside the first handler's budget.
    let metadata = rusqlite::Connection::open_with_flags(
        directory.path().join("cell-retirement.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    );
    let ready = metadata.and_then(|connection| {
        connection.query_row(
            "SELECT next_etag FROM __sys_local_sequence WHERE singleton = 1",
            [],
            |row| row.get::<_, i64>(0),
        )
    });
    let stopped = node.shutdown(ShutdownMode::Preserve).await?;
    ensure!(matches!(stopped, NodeOutcome::Stopped(_)));
    ensure!(ready? == 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invalid_local_retirement_storage_refuses_startup_and_releases_directory() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let core = Executor::new("retirement-refusal")?;
    let metadata = directory.path().join("cell-retirement.sqlite");
    std::fs::write(&metadata, b"invalid sqlite metadata")?;
    let first = start(
        "retirement-refusal",
        "local",
        directory.path(),
        &core,
        None,
        None,
        0,
    )
    .await;
    if let Ok(node) = first {
        node.shutdown(ShutdownMode::Preserve).await?;
        anyhow::bail!("invalid retirement backend admitted a node");
    }
    std::fs::remove_file(metadata)?;
    let node = start(
        "retirement-refusal",
        "local",
        directory.path(),
        &core,
        None,
        None,
        0,
    )
    .await?;
    ensure!(matches!(
        node.shutdown(ShutdownMode::Preserve).await?,
        NodeOutcome::Stopped(_)
    ));
    Ok(())
}

#[derive(Debug, Default)]
struct Reads {
    count: AtomicUsize,
    refuse: AtomicBool,
    marker_mode: AtomicU8,
    marker_entered: Notify,
    marker_release: Notify,
}

#[derive(Debug)]
struct RetirementStore {
    inner: Arc<dyn ObjectStore>,
    reads: Arc<Reads>,
}

impl std::fmt::Display for RetirementStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("retirement admission fixture")
    }
}

#[async_trait::async_trait]
impl ObjectStore for RetirementStore {
    async fn put_opts(
        &self,
        path: &ObjectPath,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        if path.as_ref().contains("cell-retirement/records/") {
            if self.reads.marker_mode.load(Ordering::SeqCst) != 0 {
                self.reads.marker_entered.notify_one();
            }
            loop {
                let released = self.reads.marker_release.notified();
                if self.reads.marker_mode.load(Ordering::SeqCst) != 1 {
                    break;
                }
                released.await;
            }
            if self.reads.marker_mode.load(Ordering::SeqCst) == 2 {
                return Err(object_store::Error::Generic {
                    store: "retirement publication fixture",
                    source: "marker publication unavailable".into(),
                });
            }
        }
        self.inner.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &ObjectPath,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    async fn get_opts(
        &self,
        path: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        if path.as_ref().contains("cell-retirement/records/") {
            self.reads.count.fetch_add(1, Ordering::SeqCst);
            if self.reads.refuse.load(Ordering::SeqCst) {
                return Err(object_store::Error::Generic {
                    store: "retirement admission fixture",
                    source: "retirement backend unavailable".into(),
                });
            }
        }
        self.inner.get_opts(path, options).await
    }

    async fn delete(&self, path: &ObjectPath) -> object_store::Result<()> {
        self.inner.delete(path).await
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> object_store::Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
    ) -> object_store::Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}

/// A fleet store that counts erasure-record reads and can refuse them.
fn watched_bucket(directory: &Path, nodes: &[&str]) -> Result<(Bucket, Arc<Reads>)> {
    let mut bucket = durable_bucket::open(directory, nodes)?;
    let reads = Arc::new(Reads::default());
    bucket.store = Arc::new(RetirementStore {
        inner: bucket.store.clone(),
        reads: reads.clone(),
    });
    Ok((bucket, reads))
}

/// The store's owner record for a cell: the node, its epoch and the exact object.
async fn owner_record(bucket: &Bucket, scope: &str) -> Result<(Option<String>, u64, String)> {
    let (body, etag) = bucket
        .get(&format!("cells/{scope}/own.json"))
        .await?
        .context("missing owner record")?;
    let record: serde_json::Value = serde_json::from_slice(&body)?;
    Ok((
        record["node"].as_str().map(Into::into),
        record["epoch"].as_u64().context("missing owner epoch")?,
        etag,
    ))
}

struct ReleaseMarker(Arc<Reads>);

impl Drop for ReleaseMarker {
    fn drop(&mut self) {
        self.0.marker_mode.store(0, Ordering::SeqCst);
        self.0.marker_release.notify_waiters();
    }
}

#[derive(Default)]
struct ErasureSignals {
    entered: Notify,
    release: Notify,
    handlers: AtomicUsize,
    held_completed: AtomicUsize,
    scope: Mutex<Option<String>>,
}

struct Erasable(Arc<ErasureSignals>);

impl Cell for Erasable {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            self.0.handlers.fetch_add(1, Ordering::SeqCst);
            let Invocation::Fetch(request) = event else {
                anyhow::bail!("business cleanup callback must not run");
            };
            let storage = context.storage()?;
            if request.url.ends_with("/seed") {
                storage.put_json("value", &serde_json::json!(1))?;
                *self.0.scope.lock().unwrap() = Some(context.identity().unwrap().scope.clone());
            }
            if request.url.ends_with("/erase") {
                let catalog = SandboxCatalog::open(&context)?;
                catalog.begin_retirement(&context).await?;
                catalog.finish_retirement(&context).await?;
                catalog.request_erasure(&context).await?;
                return Ok(response("erasure requested"));
            }
            let value = storage
                .get_json("value")?
                .context("missing fixture state")?;
            if request.url.ends_with("/hold") {
                self.0.entered.notify_one();
                self.0.release.notified().await;
                self.0.held_completed.fetch_add(1, Ordering::SeqCst);
            }
            Ok(response(value))
        })
    }
}

fn erasing_app(signals: Arc<ErasureSignals>) -> Result<CompiledApplications> {
    CompiledApplications::default().register("embedded-node", "test", move || {
        let signals = signals.clone();
        Ok(Arc::new(
            Registry::new(|context, event| {
                Box::pin(async move {
                    let Invocation::Fetch(request) = event else {
                        anyhow::bail!("HTTP request required")
                    };
                    Ok(Output::Http(
                        context
                            .namespace("ACCOUNTS")?
                            .get_by_name("same-business-id")
                            .fetch(&context, request)
                            .await?,
                    ))
                })
            })
            .cell("Account", move |_, _| {
                Ok(Arc::new(Erasable(signals.clone())))
            })?,
        ))
    })
}

/// Call an erased cell through `node`, and return why the call was refused.
async fn refused(
    client: &reqwest::Client,
    node: &Node,
    signals: &ErasureSignals,
) -> Result<String> {
    let handlers = signals.handlers.load(Ordering::SeqCst);
    let response = client
        .get(format!("http://{}/read", node.info().public_address))
        .send()
        .await?;
    ensure!(!response.status().is_success(), "served an erased cell");
    let body = response.text().await?;
    ensure!(
        signals.handlers.load(Ordering::SeqCst) == handlers,
        "an erased cell ran application code"
    );
    Ok(body)
}

async fn wait_erased(node: &Node, scope: &str) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(20), async {
        while node.sandbox_erasure_status(scope).await? != Some("erased") {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

async fn inspect_source(
    client: &reqwest::Client,
    node: &Node,
    scope: &str,
) -> Result<reqwest::Response> {
    let path = format!("/outbox/{scope}");
    let body = serde_json::to_vec(&serde_json::json!({"op":"inspect"}))?;
    let auth = cellule::peer_auth::PeerAuth::new([11; 32], "erasure-operator")?;
    Ok(auth
        .sign(
            client
                .post(format!("http://{}{path}", node.info().internal_address))
                .body(body.clone()),
            "POST",
            &path,
            &body,
            &node.info().node,
        )?
        .send()
        .await?)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn resident_erasure_closes_new_and_suspended_reads_before_marker_publication() -> Result<()> {
    erasure_case(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_erasure_intent_stays_closed_when_marker_publication_failed() -> Result<()> {
    erasure_case(true).await
}

async fn erasure_case(fail_publication: bool) -> Result<()> {
    let observer = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = observer
        .run(async {
            let directory = tempfile::tempdir()?;
            let mut bucket = Bucket::open_dev(&directory.path().join("fleet.sqlite"))?;
            let reads = Arc::new(Reads::default());
            bucket.store = Arc::new(RetirementStore {
                inner: bucket.store.clone(),
                reads: reads.clone(),
            });
            let core = Executor::new("erasure-admission-core")?;
            let signals = Arc::new(ErasureSignals::default());
            let (mut config, services) = inputs(
                "erasure-owner",
                &directory.path().join("owner"),
                &core,
                Some(bucket.clone()),
                0,
            )
            .await?;
            // The reply's text tells a local refusal from a remote one.
            config.expose_errors = true;
            let node =
                Node::start(config, services, graph(), erasing_app(signals.clone())?).await?;
            let client = client()?;
            let mut requests = tokio::task::JoinSet::new();
            let release = ReleaseMarker(reads.clone());
            let scope = async {
                ready(&node).await?;
                ensure!(call(&client, &node, reqwest::Method::GET, "/seed").await? == "1");
                let scope = signals
                    .scope
                    .lock()
                    .unwrap()
                    .clone()
                    .context("fixture scope missing")?;
                let url = format!("http://{}", node.info().public_address);
                let inspected = inspect_source(&client, &node, &scope).await?;
                ensure!(
                    inspected.status().is_success(),
                    "source operator fixture failed: {}",
                    inspected.text().await?
                );
                let held_client = client.clone();
                let held_url = url.clone();
                requests.spawn(async move {
                    let response = held_client.get(format!("{held_url}/hold")).send().await?;
                    Ok::<_, anyhow::Error>((true, response.status(), response.text().await?))
                });
                tokio::time::timeout(Duration::from_secs(5), signals.entered.notified()).await?;
                // Hold every publisher (including repair) while measuring the
                // foreground admission path; background readback is not a read.
                reads.marker_mode.store(1, Ordering::SeqCst);
                let erase_client = client.clone();
                let erase_url = url.clone();
                // The erasure reply may race irreversible admission closure. The
                // actual marker publication, not that potentially ambiguous reply,
                // establishes that framework cleanup reached its sealed request.
                requests.spawn(async move {
                    let response = erase_client
                        .get(format!("{erase_url}/erase"))
                        .send()
                        .await?;
                    Ok::<_, anyhow::Error>((false, response.status(), response.text().await?))
                });
                tokio::time::timeout(Duration::from_secs(5), reads.marker_entered.notified())
                    .await?;
                let before = reads.count.load(Ordering::SeqCst);
                let handlers = signals.handlers.load(Ordering::SeqCst);
                let inspected = inspect_source(&client, &node, &scope).await?;
                ensure!(
                    inspected.status() == reqwest::StatusCode::SERVICE_UNAVAILABLE,
                    "privileged source operator bypassed erasure closure"
                );
                // The RPC boundary deliberately reports an unproven result as
                // ambiguous; it does not expose the executor's admission error.
                let inspected: serde_json::Value = inspected.json().await?;
                ensure!(
                    inspected["error"] == "Ambiguous: event RPC did not return a proven result",
                    "source operator returned an unexpected failure: {inspected}"
                );
                for _ in 0..3 {
                    let response = client.get(format!("{url}/read")).send().await?;
                    ensure!(
                        !response.status().is_success(),
                        "erasing resident served a business read"
                    );
                    let body = response.text().await?;
                    ensure!(
                        body.contains("source business admission"),
                        "read was not refused by local admission: {body}"
                    );
                }
                ensure!(
                    signals.handlers.load(Ordering::SeqCst) == handlers,
                    "closed admission entered application code"
                );
                ensure!(
                    reads.count.load(Ordering::SeqCst) == before,
                    "closed resident queried remote admission"
                );
                signals.release.notify_one();
                if fail_publication {
                    reads.marker_mode.store(2, Ordering::SeqCst);
                    reads.marker_release.notify_waiters();
                }
                while let Some(joined) = requests.join_next().await {
                    let (held, status, body) = joined??;
                    if held {
                        ensure!(
                            !status.is_success() && body.contains("source business admission"),
                            "suspended read escaped erasure closure: {status} {body}"
                        );
                    }
                }
                ensure!(
                    signals.held_completed.load(Ordering::SeqCst) == 0,
                    "suspended handler resumed after closure"
                );
                if !fail_publication {
                    reads.marker_mode.store(0, Ordering::SeqCst);
                    reads.marker_release.notify_waiters();
                    wait_erased(&node, &scope).await?;
                }
                Ok::<_, anyhow::Error>(scope)
            }
            .await;
            requests.abort_all();
            while requests.join_next().await.is_some() {}
            // Failed publication remains failed through the first shutdown and
            // the replacement read; this proves recovery uses the SQLite intent.
            if scope.is_err() {
                drop(release);
                let _ = node.shutdown(ShutdownMode::Preserve).await;
                return scope.map(|_| ());
            }
            let scope = scope?;
            node.shutdown(ShutdownMode::Preserve).await?;
            // Preserve leaves the old owner lease in shared storage. Let this
            // fixture's 1 s authority expire before a differently named owner.
            tokio::time::sleep(Duration::from_millis(1_100)).await;
            let (mut config, services) = inputs(
                "erasure-replacement",
                &directory.path().join("replacement"),
                &core,
                Some(bucket.clone()),
                0,
            )
            .await?;
            config.expose_errors = true;
            let node =
                Node::start(config, services, graph(), erasing_app(signals.clone())?).await?;
            let restarted = async {
                ready(&node).await?;
                let handlers = signals.handlers.load(Ordering::SeqCst);
                let before = owner_record(&bucket, &scope).await?;
                let response = client
                    .get(format!("http://{}/read", node.info().public_address))
                    .send()
                    .await?;
                ensure!(
                    !response.status().is_success(),
                    "replacement served erased state"
                );
                ensure!(
                    signals.handlers.load(Ordering::SeqCst) == handlers,
                    "replacement entered erased business code"
                );
                if fail_publication {
                    ensure!(
                        response.text().await?.contains("source business admission"),
                        "replacement did not restore closed SQLite intent"
                    );
                } else {
                    ensure!(
                        owner_record(&bucket, &scope).await? == before,
                        "replacement claimed an erased cell"
                    );
                }
                drop(release);
                wait_erased(&node, &scope).await?;
                Ok::<_, anyhow::Error>(())
            }
            .await;
            let stopped = node.shutdown(ShutdownMode::Preserve).await;
            restarted?;
            stopped?;
            Ok::<_, anyhow::Error>(())
        })
        .await;
    observer.shutdown().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn warm_retirement_admission_reuses_residency_but_restart_rechecks_storage() -> Result<()> {
    let observer = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = observer
        .run(async {
            let directory = tempfile::tempdir()?;
            let mut bucket = Bucket::open_dev(&directory.path().join("fleet.sqlite"))?;
            let reads = Arc::new(Reads::default());
            bucket.store = Arc::new(RetirementStore {
                inner: bucket.store.clone(),
                reads: reads.clone(),
            });
            let core = Executor::new("retirement-admission-core")?;
            let path = directory.path().join("owner");
            let (config, services) =
                inputs("retirement-owner", &path, &core, Some(bucket.clone()), 0).await?;
            let node =
                Node::start(config, services, graph(), applications("admission", None)?).await?;
            let client = client()?;
            let warm = async {
                ready(&node).await?;
                ensure!(
                    call(&client, &node, reqwest::Method::POST, "/write").await? == "admission:1"
                );
                let before = reads.count.load(Ordering::SeqCst);
                ensure!(
                    before > 0,
                    "cold activation never checked retirement storage"
                );
                reads.refuse.store(true, Ordering::SeqCst);
                for _ in 0..8 {
                    ensure!(
                        call(&client, &node, reqwest::Method::GET, "/read").await? == "admission:1"
                    );
                }
                ensure!(
                    reads.count.load(Ordering::SeqCst) == before,
                    "resident reads consulted remote retirement storage"
                );
                Ok::<_, anyhow::Error>(())
            }
            .await;
            let stop = node.shutdown(ShutdownMode::Preserve).await;
            warm?;
            stop?;

            // Preserve retains the predecessor's 1 s ownership lease.
            tokio::time::sleep(Duration::from_millis(1_100)).await;

            // The same durable state on a fresh host has no resident admission.
            // A failed lookup must refuse business execution, never reuse a prior
            // host's successful absence observation.
            let (config, services) = inputs(
                "retirement-replacement",
                &directory.path().join("replacement"),
                &core,
                Some(bucket.clone()),
                0,
            )
            .await?;
            let node =
                Node::start(config, services, graph(), applications("admission", None)?).await?;
            let cold = async {
                ready(&node).await?;
                let id = cellule_native::cell_id::for_name(
                    "cells:v1:13:embedded-node:Account",
                    "same-business-id",
                );
                let scope = format!("Account:{}", cellule_native::cell_id::encode_hex(&id));
                let owner = owner_record(&bucket, &scope).await?;
                let before = reads.count.load(Ordering::SeqCst);
                let response = client
                    .get(format!("http://{}/read", node.info().public_address))
                    .send()
                    .await?;
                ensure!(
                    !response.status().is_success(),
                    "cold request ignored unavailable retirement storage"
                );
                ensure!(
                    reads.count.load(Ordering::SeqCst) > before,
                    "cold request reused old residency"
                );
                ensure!(
                    owner_record(&bucket, &scope).await? == owner,
                    "cold request claimed a cell it could not admit"
                );
                reads.refuse.store(false, Ordering::SeqCst);
                ensure!(
                    call(&client, &node, reqwest::Method::GET, "/read").await? == "admission:1"
                );
                Ok::<_, anyhow::Error>(())
            }
            .await;
            reads.refuse.store(false, Ordering::SeqCst);
            let stop = node.shutdown(ShutdownMode::Preserve).await;
            cold?;
            stop?;
            Ok::<_, anyhow::Error>(())
        })
        .await;
    observer.shutdown().await;
    result?
}

/// The owner checked the record when it activated the cell. Checking again on
/// every calling node would cost each call a store round trip, and fail calls
/// that need nothing from the store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn calls_to_a_live_owner_on_another_node_need_no_retirement_record() -> Result<()> {
    let observer = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = observer
        .run(async {
            let directory = tempfile::tempdir()?;
            let (bucket, reads) = watched_bucket(directory.path(), &["owner", "caller"])?;
            let cores = [
                Executor::new("retirement-owner-core")?,
                Executor::new("retirement-caller-core")?,
            ];
            let client = client()?;
            let owner = start(
                "owner",
                "owner",
                &directory.path().join("owner"),
                &cores[0],
                Some(bucket.clone()),
                None,
                0,
            )
            .await?;
            ready(&owner).await?;
            ensure!(call(&client, &owner, reqwest::Method::POST, "/write").await? == "owner:1");
            let caller = start(
                "caller",
                "caller",
                &directory.path().join("caller"),
                &cores[1],
                Some(bucket),
                None,
                0,
            )
            .await?;
            let called = async {
                ready(&caller).await?;
                let before = reads.count.load(Ordering::SeqCst);
                reads.refuse.store(true, Ordering::SeqCst);
                for count in 2..10 {
                    ensure!(
                        call(&client, &caller, reqwest::Method::POST, "/write").await?
                            == format!("owner:{count}"),
                        "another node ran the owner's cell"
                    );
                }
                ensure!(
                    reads.count.load(Ordering::SeqCst) == before,
                    "a call to a live owner read its retirement record"
                );
                Ok::<_, anyhow::Error>(())
            }
            .await;
            reads.refuse.store(false, Ordering::SeqCst);
            let stopped = [
                caller.shutdown(ShutdownMode::Preserve).await,
                owner.shutdown(ShutdownMode::Preserve).await,
            ];
            called?;
            for outcome in stopped {
                outcome?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await;
    observer.shutdown().await;
    result?
}

struct ErasureFleet {
    bucket: Bucket,
    reads: Arc<Reads>,
    signals: Arc<ErasureSignals>,
    client: reqwest::Client,
    scope: String,
    owner: Node,
    peer: Node,
    _cores: [Executor; 2],
}

/// Two nodes, the first of which owns one seeded cell that can be erased.
async fn erasure_fleet(directory: &Path) -> Result<ErasureFleet> {
    let names = ["erasure-owner", "erasure-peer"];
    let (bucket, reads) = watched_bucket(directory, &names)?;
    let signals = Arc::new(ErasureSignals::default());
    let cores = [Executor::new(names[0])?, Executor::new(names[1])?];
    let client = client()?;
    let mut nodes = Vec::new();
    for (name, core) in names.into_iter().zip(&cores) {
        let (mut config, services) =
            inputs(name, &directory.join(name), core, Some(bucket.clone()), 0).await?;
        // A reply's text tells which check refused the call.
        config.expose_errors = true;
        let node = Node::start(config, services, graph(), erasing_app(signals.clone())?).await?;
        ready(&node).await?;
        if nodes.is_empty() {
            ensure!(call(&client, &node, reqwest::Method::GET, "/seed").await? == "1");
        }
        nodes.push(node);
    }
    let scope = signals
        .scope
        .lock()
        .unwrap()
        .clone()
        .context("fixture scope missing")?;
    let peer = nodes.pop().context("missing peer node")?;
    let owner = nodes.pop().context("missing owner node")?;
    ensure!(call(&client, &peer, reqwest::Method::GET, "/read").await? == "1");
    ensure!(owner_record(&bucket, &scope).await?.0.as_deref() == Some(names[0]));
    Ok(ErasureFleet {
        bucket,
        reads,
        signals,
        client,
        scope,
        owner,
        peer,
        _cores: cores,
    })
}

impl ErasureFleet {
    /// Ask the owner to erase the cell, then wait for the erasure receipt. Read
    /// it from the store: a node that is asked would remember the record.
    async fn erase(&self) -> Result<()> {
        // Closure can overtake this reply, so only the receipt is evidence.
        let _ = self
            .client
            .get(format!("http://{}/erase", self.owner.info().public_address))
            .send()
            .await?;
        let receipt = format!("cell-retirement/erased/{}.json", self.scope);
        tokio::time::timeout(Duration::from_secs(20), async {
            while self.bucket.get(&receipt).await?.is_none() {
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }
}

/// A call that reaches the core is demand, and demand holds off the eviction
/// that erasure waits for. The node that erases a cell must refuse its calls
/// before that, however many arrive and whichever node they come from.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn steady_calls_from_every_node_cannot_hold_off_an_erasure() -> Result<()> {
    let observer = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = observer
        .run(async {
            let directory = tempfile::tempdir()?;
            let fleet = erasure_fleet(directory.path()).await?;
            let before = owner_record(&fleet.bucket, &fleet.scope).await?;
            let mut calls = tokio::task::JoinSet::new();
            for node in [&fleet.owner, &fleet.peer] {
                let url = format!("http://{}/read", node.info().public_address);
                for _ in 0..4 {
                    let (client, url) = (fleet.client.clone(), url.clone());
                    calls.spawn(async move {
                        loop {
                            let _ = client.get(&url).send().await;
                            tokio::time::sleep(Duration::from_millis(2)).await;
                        }
                    });
                }
            }
            let erased = async {
                fleet.erase().await?;
                // The owner must remember its own erasure and refuse at once,
                // for its peer's calls as well: with the record unreadable, a
                // call that reached the core would fail to claim instead.
                fleet.reads.refuse.store(true, Ordering::SeqCst);
                for node in [&fleet.owner, &fleet.peer] {
                    let refusal = refused(&fleet.client, node, &fleet.signals).await?;
                    ensure!(
                        refusal.contains("RuntimeFailed"),
                        "a call to an erased cell reached the core: {refusal}"
                    );
                }
                ensure!(
                    owner_record(&fleet.bucket, &fleet.scope).await? == before,
                    "a refused call claimed an erased cell"
                );
                Ok::<_, anyhow::Error>(())
            }
            .await;
            calls.shutdown().await;
            fleet.reads.refuse.store(false, Ordering::SeqCst);
            let stopped = [
                fleet.peer.shutdown(ShutdownMode::Preserve).await,
                fleet.owner.shutdown(ShutdownMode::Preserve).await,
            ];
            erased?;
            for outcome in stopped {
                outcome?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await;
    observer.shutdown().await;
    result?
}

/// A handover runs nothing, so a leaving node can give away an erased cell. If
/// its successor refused, the leaving node would offer it until its deadline.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_leaving_node_hands_over_an_erased_cell_that_still_never_runs() -> Result<()> {
    let observer = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = observer
        .run(async {
            let directory = tempfile::tempdir()?;
            let fleet = erasure_fleet(directory.path()).await?;
            fleet.erase().await?;
            let (_, epoch, _) = owner_record(&fleet.bucket, &fleet.scope).await?;
            let ErasureFleet {
                bucket,
                signals,
                client,
                scope,
                owner,
                peer,
                _cores,
                ..
            } = fleet;
            let handed_over = stopped(owner)
                .await
                .context("drain the erased cell's owner");
            let after = owner_record(&bucket, &scope).await?;
            let called = async {
                ensure!(
                    after.0.as_deref() == Some("erasure-peer") && after.1 > epoch,
                    "the successor did not take the erased cell: {after:?}"
                );
                refused(&client, &peer, &signals).await?;
                ensure!(
                    owner_record(&bucket, &scope).await? == after,
                    "a refused call claimed an erased cell"
                );
                Ok::<_, anyhow::Error>(())
            }
            .await;
            let peer_stopped = peer.shutdown(ShutdownMode::Preserve).await;
            handed_over?;
            called?;
            peer_stopped?;
            Ok::<_, anyhow::Error>(())
        })
        .await;
    observer.shutdown().await;
    result?
}
