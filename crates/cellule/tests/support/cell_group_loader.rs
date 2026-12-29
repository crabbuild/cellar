// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Shared-group Worker Loader through the ordinary SDK, auxiliary API
//! increment 3. The cell's activation owns the loader, and every load, fetch
//! and RPC is owned I/O after the invocation's source proof.
use super::*;
use cellule::raft::hosting::RaftCellsOperator;
use cellule::sdk::clone::{decode, encode, StructuredValue};
use cellule::sdk::events::{AbortReason, AbortSignal, DomException};
use cellule::sdk::http::{Headers, Response};
use cellule::sdk::loader::{Entrypoint, Worker, WorkerCode};
use cellule::sdk::streams::IdentityTransformStream;
use cellule::sdk::Request;
use cellule::WorkerRpcOperation;

const SCRIPT: &str = "shared-loader";
const CLASS: &str = "Loaders";
const LOADER: &str = "LOADER";
/// The fixture's ordinary result bound.
const RESULT_BYTES: usize = 64 * 1024;
/// Past the fixture's 16-MiB source checkpoint envelope.
const OVER_CHECKPOINT_BYTES: usize = 17 * 1024 * 1024;
/// Long enough for an S3 source proof before the timer fires, and far below
/// the call's own deadline.
const ABORT_MS: f64 = 6000.0;

#[derive(Default)]
struct Control {
    /// Code callbacks that ran, including ones whose invocation later failed.
    codes: AtomicUsize,
    /// Loaded workers constructed from loaded code.
    started: AtomicUsize,
    /// Events that reached loaded code.
    events: AtomicUsize,
    /// The code callback run of each destroyed loaded application.
    released: Mutex<Vec<u64>>,
    pending_entered: AtomicUsize,
    pending_dropped: AtomicUsize,
    changed: Notify,
}

impl Control {
    fn released(&self, runs: u64) -> bool {
        self.released.lock().unwrap().contains(&runs)
    }
}

/// Records the destruction of the application loaded by callback run `runs`.
struct Release(Arc<Control>, u64);

impl Drop for Release {
    fn drop(&mut self) {
        self.0.released.lock().unwrap().push(self.1);
        self.0.changed.notify_waiters();
    }
}

/// Loaded code. Constructing a loaded worker reads its application's RPC
/// catalog once, which counts the workers that a load actually started.
struct Loaded {
    inner: Arc<Registry>,
    control: Arc<Control>,
}

impl Application for Loaded {
    fn rpc_catalog(&self) -> Option<&cellule::sdk::rpc::Catalog> {
        self.control.started.fetch_add(1, Ordering::AcqRel);
        self.inner.rpc_catalog()
    }

    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        self.inner.clone().invoke(context, invocation)
    }

    fn supports_cell(&self, class: &str) -> bool {
        self.inner.supports_cell(class)
    }

    fn create_cell(
        &self,
        context: Context,
        identity: &cellule::sdk::CellIdentity,
    ) -> Result<Arc<dyn Cell>> {
        self.inner.create_cell(context, identity)
    }
}

/// Counts a loaded RPC dropped by its caller's abort.
struct Pending(Arc<Control>);

impl Drop for Pending {
    fn drop(&mut self) {
        self.0.pending_dropped.fetch_add(1, Ordering::AcqRel);
        self.0.changed.notify_waiters();
    }
}

/// The loaded code: a fetch reports its environment and properties, echoes a
/// body or answers past the result bound; an RPC echoes or never answers.
fn child(control: Arc<Control>, runs: u64) -> Arc<dyn Application> {
    let release = Arc::new(Release(control.clone(), runs));
    let inner = Arc::new(Registry::new(move |context, invocation| {
        let release = release.clone();
        Box::pin(async move {
            let control = release.0.clone();
            control.events.fetch_add(1, Ordering::AcqRel);
            match invocation {
                Invocation::Fetch(request) => {
                    let path = url::Url::parse(&request.url)?.path().to_owned();
                    let entry = request.entrypoint.clone().context("loaded entrypoint")?;
                    ensure!(entry.name == "entry", "loaded entrypoint {}", entry.name);
                    let body = match path.as_str() {
                        "/hello" => json!({
                            "environment": context
                                .loaded_environment()?
                                .context("loaded environment")?
                                .to_json()?,
                            "props": decode(&entry.props)?.to_json()?,
                        })
                        .to_string()
                        .into_bytes(),
                        "/echo" => {
                            let mut reader = request.into_body_reader(&context)?;
                            reader.bytes(&context).await?
                        }
                        "/oversized" => vec![7; RESULT_BYTES + 1],
                        _ => anyhow::bail!("unknown loaded path {path}"),
                    };
                    Ok(Output::Http(
                        Response::new(200, body, Vec::new()).into_http(&context)?,
                    ))
                }
                Invocation::Rpc {
                    entrypoint,
                    operation: WorkerRpcOperation::Call { path, args },
                    ..
                } => {
                    ensure!(entrypoint == "entry", "loaded RPC entrypoint {entrypoint}");
                    if path == ["pending"] {
                        let _pending = Pending(control.clone());
                        control.pending_entered.fetch_add(1, Ordering::AcqRel);
                        control.changed.notify_waiters();
                        // Only the caller's abort ends this call.
                        std::future::pending::<()>().await;
                    }
                    ensure!(path == ["echo"], "loaded RPC path {path:?}");
                    Ok(Output::Bytes(args))
                }
                _ => anyhow::bail!("unexpected loaded invocation"),
            }
        })
    }));
    Arc::new(Loaded { inner, control })
}

struct Loaders {
    storage: Storage,
    control: Arc<Control>,
    /// Keeps the named load alive between invocations of this activation.
    worker: Mutex<Option<Worker>>,
}

fn request(path: &str, body: Vec<u8>) -> Request {
    Request {
        url: format!("https://loaded.test{path}"),
        method: "POST".into(),
        headers: Vec::new(),
        body: body.into(),
        entrypoint: None,
    }
}

fn refusal(error: &anyhow::Error) -> Option<CommandFailure> {
    error
        .chain()
        .find_map(|cause| cause.downcast_ref::<CommandFailure>().cloned())
}

/// The abort's exact reason, as a timeout DOMException.
fn timed_out(reason: &AbortReason, signal: &AbortSignal) -> Result<()> {
    let latched = signal.reason().context("the signal was not aborted")?;
    ensure!(reason.ptr_eq(&latched), "the call lost the signal's reason");
    let exception = reason.dom_exception().context("timeout DOMException")?;
    ensure!(
        exception.name() == "TimeoutError" && exception.code() == DomException::TIMEOUT_ERR,
        "unexpected abort reason {exception}"
    );
    Ok(())
}

impl Loaders {
    /// The activation's named load. The callback runs inside the invocation,
    /// so it can count its runs in the cell's storage.
    fn worker(&self, context: &Context) -> Result<Worker> {
        let mut retained = self.worker.lock().unwrap();
        let control = self.control.clone();
        let worker = context
            .loader(LOADER)?
            .get(context, "child", move |context| {
                Box::pin(async move {
                    let storage = context.storage()?;
                    let runs = storage
                        .get_json("code-runs")?
                        .and_then(|runs| runs.as_u64())
                        .unwrap_or(0)
                        + 1;
                    storage.put_json("code-runs", &json!(runs))?;
                    control.codes.fetch_add(1, Ordering::AcqRel);
                    let mut code = WorkerCode::new(child(control, runs));
                    code.environment = Some(StructuredValue::from_json(json!({"runs": runs}))?);
                    Ok(code)
                })
            })?;
        *retained = Some(worker.clone());
        Ok(worker)
    }

    fn entry(&self, context: &Context) -> Result<Entrypoint> {
        self.worker(context)?
            .entrypoint("entry")
            .with_props(&StructuredValue::from_json(json!({"from": "parent"}))?)
    }

    /// Fetch `/hello` and return what the loaded code reported.
    async fn hello(&self, context: &Context, entry: &Entrypoint) -> Result<serde_json::Value> {
        self.storage.put_json("before-call", &json!(true))?;
        let response = entry.fetch(context, request("/hello", Vec::new())).await?;
        ensure!(response.status == 200, "loaded status {}", response.status);
        // The call returns to the same private writer before ordinary SQL.
        ensure!(self.storage.get_json("before-call")? == Some(json!(true)));
        Ok(serde_json::from_slice(&response.body)?)
    }
}

impl Cell for Loaders {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc { method, .. } = invocation else {
                anyhow::bail!("unexpected invocation");
            };
            let value = match method.as_str() {
                "Load" => {
                    ensure!(
                        context.loader("UNDECLARED").is_err(),
                        "an undeclared loader was admitted"
                    );
                    let entry = self.entry(&context)?;
                    let reported = self.hello(&context, &entry).await?;
                    self.storage.put_json("reported", &reported)?;
                    reported
                }
                "Rpc" => {
                    let entry = self.entry(&context)?;
                    let graph = StructuredValue::from_json(json!({"nested": [1, 2, 3]}))?;
                    let bytes = entry
                        .rpc(
                            &context,
                            WorkerRpcOperation::Call {
                                path: vec!["echo".into()],
                                args: encode(&graph)?,
                            },
                        )
                        .await?;
                    ensure!(decode(&bytes)? == graph, "loaded RPC echo changed");
                    let tailed = entry.fetch_with_tail(&context, request("/hello", Vec::new()));
                    ensure!(tailed.response.await?.status == 200);
                    let report: serde_json::Value = serde_json::from_str(&tailed.report.await?)?;
                    ensure!(report[0]["outcome"] == "ok", "loaded tail {report}");
                    json!("rpc")
                }
                "Stream" => {
                    // A streamed body is read inside the invocation first.
                    let entry = self.entry(&context)?;
                    let pipe = IdentityTransformStream::new();
                    let writer = pipe.writable.get_writer()?;
                    let producer = context.clone();
                    context.wait_until_byte_stream(&pipe.readable, async move {
                        for chunk in 1..=3u8 {
                            producer
                                .write_stream_chunk(&writer, vec![chunk; 100])
                                .await?;
                        }
                        producer.finish_stream(&writer).await
                    })?;
                    let request = Request::with_byte_stream(
                        &context,
                        "https://loaded.test/echo",
                        "POST",
                        &Headers::new(),
                        &pipe.readable,
                    )?;
                    let response = entry.fetch(&context, request).await?;
                    let expected: Vec<u8> = (1..=3u8).flat_map(|chunk| vec![chunk; 100]).collect();
                    ensure!(response.body == expected, "loaded stream echo changed");
                    json!(response.body.len())
                }
                "Bounds" => {
                    let entry = self.entry(&context)?;
                    let events = self.control.events.load(Ordering::Acquire);
                    let refused = entry
                        .fetch(&context, request("/echo", vec![0; OVER_CHECKPOINT_BYTES]))
                        .await
                        .err()
                        .context("an over-bound request was sent")?;
                    ensure!(
                        refusal(&refused) == Some(CommandFailure::Overloaded),
                        "over-bound request: {refused:?}"
                    );
                    ensure!(
                        self.control.events.load(Ordering::Acquire) == events,
                        "an over-bound request reached loaded code"
                    );
                    let oversized = entry
                        .fetch(&context, request("/oversized", Vec::new()))
                        .await
                        .err()
                        .context("an over-bound response was admitted")?;
                    ensure!(
                        refusal(&oversized) == Some(CommandFailure::Overloaded),
                        "over-bound response: {oversized:?}"
                    );
                    let large = StructuredValue::from_json(json!("x".repeat(RESULT_BYTES)))?;
                    let echoed = entry
                        .rpc(
                            &context,
                            WorkerRpcOperation::Call {
                                path: vec!["echo".into()],
                                args: encode(&large)?,
                            },
                        )
                        .await
                        .err()
                        .context("an over-bound RPC result was admitted")?;
                    ensure!(
                        refusal(&echoed) == Some(CommandFailure::Overloaded),
                        "over-bound RPC result: {echoed:?}"
                    );
                    json!("bounded")
                }
                "Abort" => {
                    let entry = self.entry(&context)?;
                    let signal = context.abort_timeout(ABORT_MS)?;
                    let error = entry
                        .rpc_with_signal(
                            &context,
                            WorkerRpcOperation::Call {
                                path: vec!["pending".into()],
                                args: encode(&StructuredValue::from_json(json!(null))?)?,
                            },
                            signal.clone(),
                        )
                        .await
                        .err()
                        .context("a pending loaded RPC returned")?;
                    let reason = error
                        .downcast_ref::<AbortReason>()
                        .with_context(|| format!("abort reason: {error:?}"))?;
                    timed_out(reason, &signal)?;
                    json!("aborted")
                }
                "Dispose" => {
                    let disposed = self.worker(&context)?;
                    disposed.dispose(&context)?;
                    self.worker.lock().unwrap().take();
                    ensure!(
                        disposed.wait_ready().await.is_err(),
                        "a disposed worker stayed callable"
                    );
                    let entry = self.entry(&context)?;
                    self.hello(&context, &entry).await?
                }
                "Fresh" => {
                    // An unnamed load whose source proof cannot complete must
                    // not start: neither the load nor its call leaves the group.
                    let worker = context
                        .loader(LOADER)?
                        .load(&context, WorkerCode::new(child(self.control.clone(), 0)))?;
                    let entry = worker
                        .entrypoint("entry")
                        .with_props(&StructuredValue::from_json(json!({"from": "fresh"}))?)?;
                    self.hello(&context, &entry).await?
                }
                _ => anyhow::bail!("unknown loader method {method}"),
            };
            Ok(Output::Rpc(RpcData::Json(value.to_string())))
        })
    }
}

fn identity(name: &str) -> Result<CellId> {
    let namespace = cellule_native::cell_id::Namespace::new(
        CLASS,
        format!("cells:v1:{}:{SCRIPT}:{CLASS}", SCRIPT.len()),
    );
    Ok(CellId::new(namespace.id_from_name(name).scope())?)
}

async fn enroll(
    host: &RaftCells,
    history: CellHistory,
    incarnation: u8,
    minimum: Durability,
) -> Result<RaftCellHandle> {
    let cell = host.cell(history)?;
    cell.enroll(
        CellEnrollmentRequest {
            creation: ProposalId::new([incarnation; 16])?,
            durability: minimum,
        },
        TIMEOUT,
    )
    .await?;
    Ok(cell)
}

/// Each call has its own client, so an expected failure leaves no sequence
/// gap for a later call.
async fn call(
    cell: &RaftCellHandle,
    method: &str,
    client: u8,
    timeout: Duration,
    minimum: Durability,
) -> Result<serde_json::Value> {
    let mut options = interleaving::command(client, 1, minimum)?;
    options.timeout = timeout;
    let receipt = cell
        .command(&cell.contract(method)?, b"{}".to_vec(), options)
        .await
        .with_context(|| format!("loader {method}"))?;
    ensure!(receipt.durability >= minimum);
    Ok(serde_json::from_slice(&receipt.result)?)
}

async fn read(cell: &RaftCellHandle, key: &str, id: u8) -> Result<serde_json::Value> {
    let result = cell
        .query(
            ProposalId::new([id; 16])?,
            &cell.contract("Read")?,
            key.as_bytes().to_vec(),
            QueryOptions {
                consistency: QueryConsistency::Linearizable,
                ..Default::default()
            },
        )
        .await?;
    Ok(serde_json::from_slice(&result.result)?)
}

/// Wait, within the host bound, until `ready` holds.
async fn eventually(control: &Control, ready: impl Fn(&Control) -> bool) -> Result<()> {
    cellule::asyncrt::timeout(TIMEOUT, async {
        loop {
            let changed = control.changed.notified();
            if ready(control) {
                return;
            }
            // Wake periodically too: deferred loader cleanup runs on the domain.
            let _ = cellule::asyncrt::timeout(Duration::from_millis(100), changed).await;
        }
    })
    .await
    .map_err(|_| anyhow::anyhow!("loader observation timed out"))
}

async fn leader(cluster: &ManagedCluster, members: &[u64]) -> Result<usize> {
    managed_fixture::movement::current_leader(&cluster.hosts, members, cluster.history).await
}

async fn transfer(cluster: &ManagedCluster, members: &[u64], from: usize, to: usize) -> Result<()> {
    let group = RaftCellsOperator::new(&cluster.hosts[from]).group(cluster.history)?;
    let status = group.replication_status(TIMEOUT).await?;
    group
        .transfer_leadership(
            LeadershipTransfer {
                target: MemberId::new(members[to])?,
                expected_term: status.term,
                expected_revision: status.membership_revision,
            },
            TIMEOUT,
        )
        .await?;
    cellule::asyncrt::timeout(TIMEOUT, async {
        while leader(cluster, members).await? != to {
            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

async fn run(rooted: bool, minimum: Durability, store: Arc<catalog_fault::Store>) -> Result<()> {
    let control = Arc::new(Control::default());
    let mut class = RaftClass::new(CLASS, 1, [191; 32])?
        .initializer([192; 32], |_, tx| {
            tx.storage()?.put_json("init", &json!(true))
        })?
        .query("Read", [193; 32], |query, input| {
            let key = std::str::from_utf8(input)?;
            Ok(serde_json::to_vec(
                &query.storage().get_json(key)?.unwrap_or(json!(null)),
            )?)
        })?;
    for (i, method) in [
        "Load", "Rpc", "Stream", "Bounds", "Abort", "Dispose", "Fresh",
    ]
    .iter()
    .enumerate()
    {
        class = class.json_cell_rpc(*method, [194 + i as u8; 32])?;
    }
    let observed = control.clone();
    let application = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
            class,
            move |context, _| {
                Ok(Arc::new(Loaders {
                    storage: context.storage()?,
                    control: observed.clone(),
                    worker: Mutex::new(None),
                }))
            },
        )?,
    );
    let mut declared = configuration::options(SCRIPT);
    declared.do_classes = vec![CLASS.into()];
    let mut deployment = configuration::deployment(declared.clone());
    deployment.loader_bindings = vec![LOADER.into()];
    application.validate_deployment(&deployment)?;
    let mut fixture = Fixture::with_application(rooted, CLASS, application, store.clone()).await?;
    fixture.configuration = Some(declared);
    fixture.loaders = deployment.loader_bindings;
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
    let work = domain
        .run(async {
            let members: Vec<u64> = (1..=cluster.hosts.len() as u64).collect();
            let first = leader(&cluster, &members).await?;
            let history = CellHistory {
                cluster: cluster.history.cluster,
                namespace: cluster.history.namespace,
                cell: identity("parent")?,
                incarnation: IncarnationId::new([201; 16])?,
            };
            let cell = enroll(&cluster.hosts[first], history.clone(), 201, minimum).await?;
            // Bounded by the host, not by these calls' budgets.
            let generous = Duration::from_secs(15);

            // The callback runs inside the invocation; the load and the call
            // follow its source proof. A second invocation reuses the load.
            let reported = call(&cell, "Load", 211, generous, minimum).await?;
            ensure!(
                reported == json!({"environment": {"runs": 1}, "props": {"from": "parent"}}),
                "first load reported {reported}"
            );
            ensure!(read(&cell, "code-runs", 231).await? == json!(1));
            ensure!(read(&cell, "reported", 232).await? == reported);
            call(&cell, "Load", 212, generous, minimum).await?;
            ensure!(
                control.codes.load(Ordering::Acquire) == 1
                    && control.started.load(Ordering::Acquire) == 1,
                "a named load did not persist on its activation"
            );

            call(&cell, "Rpc", 213, generous, minimum).await?;
            ensure!(call(&cell, "Stream", 214, generous, minimum).await? == json!(300));
            call(&cell, "Bounds", 215, generous, minimum).await?;

            // An abort ends the parked loaded RPC and cancels its event.
            call(&cell, "Abort", 216, generous, minimum).await?;
            ensure!(
                control.pending_entered.load(Ordering::Acquire) == 1,
                "the abort ended the call before loaded code ran"
            );
            eventually(&control, |control| {
                control.pending_dropped.load(Ordering::Acquire) == 1
            })
            .await
            .context("the aborted loaded RPC kept running")?;

            // Disposal destroys the loaded worker; the next get loads again.
            let reported = call(&cell, "Dispose", 217, generous, minimum).await?;
            ensure!(reported["environment"] == json!({"runs": 2}), "{reported}");
            ensure!(control.started.load(Ordering::Acquire) == 2);
            eventually(&control, |control| control.released(1))
                .await
                .context("a disposed load kept its application")?;

            // Each leader's activation owns its loads. A new leader loads
            // afresh, and when the first leader returns, its old activation
            // retires with its loaded worker before a new one loads again.
            let runs = read(&cell, "code-runs", 233)
                .await?
                .as_u64()
                .context("code runs")?;
            let next = (first + 1) % members.len();
            transfer(&cluster, &members, first, next).await?;
            let moved = cluster.hosts[next].cell(history.clone())?;
            let reported = call(&moved, "Load", 219, generous, minimum).await?;
            ensure!(
                reported["environment"] == json!({"runs": runs + 1}),
                "{reported}"
            );
            transfer(&cluster, &members, next, first).await?;
            let returned = cluster.hosts[first].cell(history)?;
            let reported = call(&returned, "Load", 220, generous, minimum).await?;
            ensure!(
                reported["environment"] == json!({"runs": runs + 2}),
                "{reported}"
            );
            eventually(&control, |control| control.released(runs))
                .await
                .context("a retired activation kept its loaded worker")?;

            // An unavailable S3 source checkpoint refuses before the load
            // starts or a byte reaches loaded code, although Quorum is healthy.
            if minimum == Durability::S3 {
                let (started, events) = (
                    control.started.load(Ordering::Acquire),
                    control.events.load(Ordering::Acquire),
                );
                store
                    .deny_group_archive_writes
                    .store(true, Ordering::Release);
                let refused = call(&returned, "Fresh", 221, Duration::from_secs(10), minimum).await;
                store
                    .deny_group_archive_writes
                    .store(false, Ordering::Release);
                ensure!(refused.is_err(), "S3 outage acknowledged a load");
                ensure!(store.denied_group_archive_writes.load(Ordering::Acquire) > 0);
                ensure!(
                    control.started.load(Ordering::Acquire) == started
                        && control.events.load(Ordering::Acquire) == events,
                    "a load or call left the group before its source proof"
                );
            }
            Ok::<_, anyhow::Error>(runs + 2)
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    let mut cleanup =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    if let (Ok(last), Ok(())) = (&work, &cleanup) {
        // Node shutdown retires every activation, and with it every load.
        let last = *last;
        cleanup = domain
            .run(eventually(&control, |control| {
                (1..=last).all(|runs| control.released(runs))
            }))
            .await
            .map_err(anyhow::Error::from)
            .and_then(std::convert::identity)
            .context("a loaded worker outlived its node");
    }
    if work.is_err() || cleanup.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!("retained Worker Loader disk: {}", root.keep().display());
        }
    }
    domain.shutdown().await;
    work?;
    cleanup
}

pub async fn qualify(real_rustfs: bool) -> Result<()> {
    let mut failures = Vec::new();
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            let store = Arc::new(if real_rustfs {
                catalog_fault::Store::around(rustfs::store(
                    if minimum == Durability::S3 {
                        "loader-s3"
                    } else {
                        "loader-quorum"
                    },
                    rooted,
                )?)
            } else {
                catalog_fault::Store::default()
            });
            match Box::pin(run(rooted, minimum, store)).await {
                Ok(()) => eprintln!("loader extents={rooted} minimum={minimum:?}: PASSED"),
                Err(error) => {
                    eprintln!("loader extents={rooted} minimum={minimum:?}: FAILED: {error:?}");
                    failures.push(error.context(format!(
                        "loader RustFS={real_rustfs} extents={rooted} minimum={minimum:?}"
                    )));
                }
            }
        }
    }
    let count = failures.len();
    match failures.into_iter().next() {
        None => Ok(()),
        Some(error) => Err(error.context(format!("{count} of four loader configurations failed"))),
    }
}
