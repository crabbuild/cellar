// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Shared-group abort timers, request streams and drained streamed responses
//! through the ordinary SDK, auxiliary API increment 2.
use super::*;
use cellule::engine_api::RequestBody;
use cellule::raft::verification::cell_groups::{dispatch_fault, DispatchFault};
use cellule::sdk::events::{AbortReason, AbortSignal, DomException};
use cellule::sdk::html_rewriter::{ElementHandlers, HtmlRewriter};
use cellule::sdk::http::{Headers, OutboundRequest, Response};
use cellule::sdk::streams::IdentityTransformStream;
use cellule::sdk::Request;
use futures_util::Stream;
use std::pin::Pin;
use std::sync::atomic::AtomicBool;
use std::task::{Context as TaskContext, Poll};
use tokio::io::AsyncReadExt;

const SCRIPT: &str = "shared-streams";
const SERVICE: &str = "shared-streams-service";
const CLASS: &str = "Streams";
/// The fixture's source checkpoint envelope is 16 MiB; this body exceeds it.
const OVER_CHECKPOINT_CHUNKS: usize = 17;
const MIB: usize = 1024 * 1024;
/// Long enough for an S3 source proof and a target's birth to finish before
/// the timer fires, and far below the calls' own deadlines.
const ABORT_MS: f64 = 6000.0;

#[derive(Default)]
struct Control {
    unused: Mutex<Option<(AbortSignal, AbortSignal)>>,
    hold_entered: Notify,
    hold_release: Notify,
    hang_entered: Notify,
    hang_release: Notify,
    binding_aborted: Notify,
    probes: AtomicUsize,
    endless_polls: AtomicUsize,
    endless_dropped: AtomicBool,
}

struct Streams {
    storage: Storage,
    control: Arc<Control>,
    service: cellule::sdk::service::Fetcher,
}

/// A response body that never finishes. The drain's deadline must end it.
struct Endless(Arc<Control>);

impl Stream for Endless {
    type Item = std::result::Result<Vec<u8>, String>;

    fn poll_next(self: Pin<&mut Self>, _: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        self.0.endless_polls.fetch_add(1, Ordering::AcqRel);
        Poll::Pending
    }
}

impl Drop for Endless {
    fn drop(&mut self) {
        self.0.endless_dropped.store(true, Ordering::Release);
    }
}

fn rewriter() -> HtmlRewriter {
    HtmlRewriter::new().on(
        "a",
        ElementHandlers::new().element(|context, element| {
            Box::pin(async move {
                context.storage()?.put_json("rewritten", &json!(true))?;
                element.set_attribute("href", "new")
            })
        }),
    )
}

/// A joined producer of `chunks` chunks of `size` bytes, numbered from one.
/// It counts its acknowledged chunks under `key` in the invocation's storage.
fn produce(
    context: &Context,
    storage: &Storage,
    key: &'static str,
    chunks: usize,
    size: usize,
) -> Result<IdentityTransformStream> {
    let pipe = IdentityTransformStream::new();
    let writer = pipe.writable.get_writer()?;
    let producer = context.clone();
    let storage = storage.clone();
    context.wait_until_byte_stream(&pipe.readable, async move {
        for chunk in 0..chunks {
            producer
                .write_stream_chunk(&writer, vec![chunk as u8 + 1; size])
                .await?;
            storage.put_json(key, &json!(chunk + 1))?;
        }
        producer.finish_stream(&writer).await
    })?;
    Ok(pipe)
}

fn expected(chunks: usize, size: usize) -> Vec<u8> {
    (0..chunks)
        .flat_map(|chunk| vec![chunk as u8 + 1; size])
        .collect()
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

/// The child failure that a binding call reports, if it was a typed refusal.
fn child_refusal(error: &anyhow::Error) -> Option<CommandFailure> {
    let call = error.downcast_ref::<cellule::sdk::cells::CallError>()?;
    let child = call.cause.downcast_ref::<Arc<CellCommandError>>()?;
    child.cause.refusal().cloned()
}

impl Cell for Streams {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let (method, args) = match invocation {
                Invocation::CellRpc {
                    method,
                    args: RpcData::Json(args),
                } => (method, serde_json::from_str::<serde_json::Value>(&args)?),
                Invocation::Fetch(request) => return self.fetch(context, request).await,
                _ => anyhow::bail!("unexpected invocation"),
            };
            let cells = context.namespace("CELLS")?;
            let value = match method.as_str() {
                "Probe" => {
                    self.control.probes.fetch_add(1, Ordering::AcqRel);
                    json!("probe")
                }
                "Hold" => {
                    // A critical section keeps the writer until it is released.
                    let control = self.control.clone();
                    context
                        .block_concurrency_while(move |_| async move {
                            control.hold_entered.notify_one();
                            control.hold_release.notified().await;
                            Ok(())
                        })
                        .await?;
                    json!("held")
                }
                "Hang" => {
                    self.control.hang_entered.notify_one();
                    self.control.hang_release.notified().await;
                    self.storage.put_json("hang", &json!(true))?;
                    json!("hang")
                }
                "Unused" => {
                    let short = context.abort_timeout(50.0)?;
                    // Pending far beyond the command's deadline: a timer
                    // that extended the command would fail it.
                    let long = context.abort_timeout(60_000.0)?;
                    let observed = short.clone();
                    // Joined work outlives the root, but the root's timers end
                    // with it, so this block never observes the abort.
                    drop(context.block_concurrency_while(move |context| async move {
                        cellule::asyncrt::sleep(Duration::from_millis(300)).await;
                        context
                            .storage()?
                            .put_json("unused-short", &json!(observed.aborted()))?;
                        Ok(())
                    }));
                    *self.control.unused.lock().unwrap() = Some((short, long));
                    json!("unused")
                }
                "CheckUnused" => {
                    let (short, long) = self
                        .control
                        .unused
                        .lock()
                        .unwrap()
                        .clone()
                        .context("unused timers")?;
                    ensure!(
                        !short.aborted() && !long.aborted(),
                        "a timer fired after its root returned"
                    );
                    json!("checked")
                }
                "AbortHttp" => {
                    let signal = context.abort_timeout(ABORT_MS)?;
                    let url = args["url"].as_str().context("hang URL")?;
                    let error = context
                        .fetch_with_signal(OutboundRequest::get(url), signal.clone())
                        .await
                        .err()
                        .context("a hung fetch returned")?;
                    timed_out(
                        error
                            .downcast_ref::<AbortReason>()
                            .context("the fetch lost its abort reason")?,
                        &signal,
                    )?;
                    // The writer resumed after the abort; this write commits.
                    self.storage.put_json("abort-http", &json!(true))?;
                    json!("abort-http")
                }
                "AbortBinding" => {
                    let signal = context.abort_timeout(ABORT_MS)?;
                    let error = cells
                        .get_by_name("hang-target")
                        .rpc_with_signal(
                            &context,
                            "Hang",
                            RpcData::Json("{}".into()),
                            signal.clone(),
                        )
                        .await
                        .err()
                        .context("a hung binding returned")?;
                    let call = error
                        .downcast_ref::<cellule::sdk::cells::CallError>()
                        .context("the abort lost its child identity")?;
                    // The admitted child keeps running; its outcome is unknown here.
                    ensure!(call.ambiguous, "an aborted child was reported definite");
                    timed_out(
                        call.cause
                            .downcast_ref::<AbortReason>()
                            .context("the binding lost its abort reason")?,
                        &signal,
                    )?;
                    // The root returns the abort while the child still runs;
                    // this command's receipt waits for that admitted child.
                    self.control.binding_aborted.notify_one();
                    self.storage.put_json("abort-binding", &json!(true))?;
                    json!("abort-binding")
                }
                "RequestStream" => {
                    let headers = Headers::new();
                    headers.set("x-test", "shared")?;
                    let pipe = produce(&context, &self.storage, "service-produced", 3, 100)?;
                    let request = Request::with_byte_stream(
                        &context,
                        "https://service/echo",
                        "PATCH",
                        &headers,
                        &pipe.readable,
                    )?;
                    let response = self.service.fetch(&context, request).await?;
                    ensure!(
                        response.status == 201 && response.body == expected(3, 100),
                        "service echo: {} {:?}",
                        response.status,
                        response.body.len()
                    );
                    let pipe = produce(&context, &self.storage, "binding-produced", 3, 64)?;
                    let request = Request::with_byte_stream(
                        &context,
                        "https://cellule.test/echo",
                        "POST",
                        &Headers::new(),
                        &pipe.readable,
                    )?;
                    let response = cells
                        .get_by_name("echo-target")
                        .fetch(&context, request)
                        .await?;
                    ensure!(
                        response.status == 200 && response.body == expected(3, 64),
                        "binding echo: {} {:?}",
                        response.status,
                        response.body.len()
                    );
                    // Both producers' writes preceded their calls' proofs.
                    ensure!(self.storage.get_json("service-produced")? == Some(json!(3)));
                    ensure!(self.storage.get_json("binding-produced")? == Some(json!(3)));
                    json!("request-stream")
                }
                "RequestOverBound" => {
                    let pipe = produce(
                        &context,
                        &self.storage,
                        "over-produced",
                        OVER_CHECKPOINT_CHUNKS,
                        MIB,
                    )?;
                    let request = Request::with_byte_stream(
                        &context,
                        "https://service/echo",
                        "PATCH",
                        &Headers::new(),
                        &pipe.readable,
                    )?;
                    let error = self
                        .service
                        .fetch(&context, request)
                        .await
                        .err()
                        .context("a request over the checkpoint bound was sent")?;
                    ensure!(
                        matches!(
                            error.downcast_ref::<CommandFailure>(),
                            Some(CommandFailure::Overloaded)
                        ),
                        "request bound lost its typed refusal: {error:#}"
                    );
                    json!("request-over-bound")
                }
                "Drained" => {
                    let target = cells.get_by_name("drain-target");
                    for (path, body) in [
                        ("/produce", expected(3, 1000)),
                        ("/rewrite", b"<a href=\"new\">link</a>".to_vec()),
                    ] {
                        let response = target
                            .fetch(
                                &context,
                                Request {
                                    url: format!("https://cellule.test{path}"),
                                    method: "GET".into(),
                                    headers: Vec::new(),
                                    body: RequestBody::Bytes(Vec::new().into()),
                                    entrypoint: None,
                                },
                            )
                            .await?;
                        ensure!(
                            response.status == 200
                                && response.body == body
                                && response.stream.is_none(),
                            "{path} drained {} bytes",
                            response.body.len()
                        );
                    }
                    json!("drained")
                }
                "OverBound" => {
                    self.storage.put_json("over-bound", &json!(true))?;
                    let error = cells
                        .get_by_name("oversize-target")
                        .fetch(
                            &context,
                            Request {
                                url: "https://cellule.test/oversized".into(),
                                method: "GET".into(),
                                headers: Vec::new(),
                                body: RequestBody::Bytes(Vec::new().into()),
                                entrypoint: None,
                            },
                        )
                        .await
                        .err()
                        .context("an over-bound stream reached the receipt")?;
                    ensure!(
                        child_refusal(&error) == Some(CommandFailure::Overloaded),
                        "response bound lost its typed refusal: {error:#}"
                    );
                    json!("over-bound")
                }
                "OverDeadline" => {
                    cells
                        .get_by_name("endless-target")
                        .fetch(
                            &context,
                            Request {
                                url: "https://cellule.test/endless".into(),
                                method: "GET".into(),
                                headers: Vec::new(),
                                body: RequestBody::Bytes(Vec::new().into()),
                                entrypoint: None,
                            },
                        )
                        .await?;
                    anyhow::bail!("an endless stream finished")
                }
                _ => anyhow::bail!("unknown streams method {method}"),
            };
            Ok(Output::Rpc(RpcData::Json(value.to_string())))
        })
    }
}

impl Streams {
    async fn fetch(self: Arc<Self>, context: Context, request: Request) -> Result<Output> {
        let path = url::Url::parse(&request.url)?.path().to_owned();
        let response = match path.as_str() {
            "/echo" => {
                let mut reader = request.into_body_reader(&context)?;
                Response::new(200, reader.bytes(&context).await?, Vec::new())
            }
            "/produce" => {
                let pipe = produce(&context, &self.storage, "target-produced", 3, 1000)?;
                Response::from_byte_stream(200, &pipe.readable, &Headers::new())?
            }
            "/rewrite" => rewriter().transform(
                &context,
                Response::new(
                    200,
                    "<a href=\"old\">link</a>",
                    vec![("content-type".into(), "text/html".into())],
                ),
            )?,
            "/oversized" => {
                self.storage.put_json("oversized-entered", &json!(true))?;
                // One chunk past the 64 KiB result bound.
                let chunks = futures_util::stream::iter((0..65).map(|_| Ok(vec![1; 1024])));
                Response::streaming(200, Box::pin(chunks), Vec::new())
            }
            "/endless" => {
                self.storage.put_json("endless-entered", &json!(true))?;
                Response::streaming(200, Box::pin(Endless(self.control.clone())), Vec::new())
            }
            _ => anyhow::bail!("unknown streams path {path}"),
        };
        Ok(Output::Http(response.into_http(&context)?))
    }
}

fn service(calls: Arc<AtomicUsize>) -> Arc<dyn Application> {
    Arc::new(Registry::new(move |context, invocation| {
        let calls = calls.clone();
        Box::pin(async move {
            calls.fetch_add(1, Ordering::AcqRel);
            let Invocation::Fetch(request) = invocation else {
                anyhow::bail!("service fetch required");
            };
            ensure!(request.method == "PATCH");
            let mut reader = request.into_body_reader(&context)?;
            let body = reader.bytes(&context).await?;
            Ok(Output::Http(
                Response::new(201, body, Vec::new()).into_http(&context)?,
            ))
        })
    }))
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
    group: GroupHistory,
    name: &str,
    incarnation: u8,
    minimum: Durability,
) -> Result<RaftCellHandle> {
    let cell = host.cell(CellHistory {
        cluster: group.cluster,
        namespace: group.namespace,
        cell: identity(name)?,
        incarnation: IncarnationId::new([incarnation; 16])?,
    })?;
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

/// A target auto-enrolled by a binding call.
async fn resolve(host: &RaftCells, group: GroupHistory, name: &str) -> Result<RaftCellHandle> {
    let history = host
        .resolve_cell_history(
            group.cluster,
            group.namespace,
            identity(name)?,
            QueryOptions::default(),
        )
        .await?
        .with_context(|| format!("auto-enrolled {name}"))?;
    Ok(host.cell(history)?)
}

/// Each call has its own client, so an expected failure leaves no sequence
/// gap for a later call.
async fn call(
    cell: &RaftCellHandle,
    method: &str,
    input: serde_json::Value,
    client: u8,
    timeout: Duration,
    minimum: Durability,
) -> Result<serde_json::Value> {
    let mut options = interleaving::command(client, 1, minimum)?;
    options.timeout = timeout;
    let receipt = cell
        .command(
            &cell.contract(method)?,
            input.to_string().into_bytes(),
            options,
        )
        .await
        .with_context(|| format!("streams {method}"))?;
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

/// A deadline failure, whether the dispatcher or the cell's SQL owner reports it.
fn expired(error: &CellDispatchError) -> bool {
    match dispatch_fault(error) {
        Some(DispatchFault::Runtime(RuntimeError::DeadlineExceeded)) => true,
        Some(DispatchFault::Execution(ExecutionError::Storage(error))) => deadline_in(error),
        _ => false,
    }
}

fn deadline_in(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<RuntimeError>(),
            Some(RuntimeError::DeadlineExceeded)
        ) || cause
            .downcast_ref::<CellDispatchError>()
            .is_some_and(expired)
            || matches!(
                cause.downcast_ref::<ExecutionError>(),
                Some(ExecutionError::Storage(inner)) if deadline_in(inner)
            )
    })
}

/// A local HTTP peer that accepts requests and never answers them. It
/// reports when a request arrives and when its connection is dropped.
struct Hanging {
    accepted: Notify,
    closed: Notify,
}

async fn hang(listener: tokio::net::TcpListener, peer: Arc<Hanging>) -> Result<()> {
    loop {
        let (mut socket, _) = listener.accept().await?;
        let mut request = Vec::new();
        while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
            let mut chunk = [0; 1024];
            let n = socket.read(&mut chunk).await?;
            ensure!(n != 0 && request.len() + n <= 8192, "bounded HTTP head");
            request.extend_from_slice(&chunk[..n]);
        }
        ensure!(std::str::from_utf8(&request)?.starts_with("GET /hang HTTP/1.1"));
        peer.accepted.notify_one();
        let mut chunk = [0; 1024];
        // Never answer. The caller's abort is the only way this read ends.
        while socket.read(&mut chunk).await.is_ok_and(|n| n != 0) {}
        peer.closed.notify_one();
    }
}

async fn run(rooted: bool, minimum: Durability, store: Arc<catalog_fault::Store>) -> Result<()> {
    let control = Arc::new(Control::default());
    let service_calls = Arc::new(AtomicUsize::new(0));
    let mut class = RaftClass::new(CLASS, 1, [161; 32])?
        .initializer([162; 32], |_, tx| {
            tx.storage()?.put_json("init", &json!(true))
        })?
        .query("Read", [163; 32], |query, input| {
            let key = std::str::from_utf8(input)?;
            Ok(serde_json::to_vec(
                &query.storage().get_json(key)?.unwrap_or(json!(null)),
            )?)
        })?
        .cell_fetch([164; 32])?;
    for (i, method) in [
        "Probe",
        "Hold",
        "Hang",
        "Unused",
        "CheckUnused",
        "AbortHttp",
        "AbortBinding",
        "RequestStream",
        "RequestOverBound",
        "Drained",
        "OverBound",
        "OverDeadline",
    ]
    .iter()
    .enumerate()
    {
        class = class.json_cell_rpc(*method, [165 + i as u8; 32])?;
    }
    let observed = control.clone();
    let application = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
            class,
            move |context, _| {
                Ok(Arc::new(Streams {
                    storage: context.storage()?,
                    control: observed.clone(),
                    service: context.service("TARGET")?,
                }))
            },
        )?,
    );
    let mut declared = configuration::options(SCRIPT);
    declared.do_classes = vec![CLASS.into()];
    declared.bindings = vec![("CELLS".into(), CLASS.into())];
    let mut deployment = configuration::deployment(declared.clone());
    deployment.services = vec![("TARGET".into(), SERVICE.into(), None)];
    application.validate_deployment(&deployment)?;
    let mut fixture = Fixture::with_application(rooted, CLASS, application, store).await?;
    fixture.configuration = Some(declared);
    fixture.services = deployment.services;
    fixture.cohosted = vec![(
        configuration::options(SERVICE),
        service(service_calls.clone()),
    )];
    fixture.sql_workers = 1;
    // A waiting binding's parent and child occupy the original two request
    // slots. Admit the probe that forces the parent to park as a third
    // request within the unchanged 64-KiB bank, as the binding-writer case does.
    fixture.ordinary_admission = Some((3, 64 * 1024));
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
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let hang_url = format!("http://{}/hang", listener.local_addr()?);
    let peer = Arc::new(Hanging {
        accepted: Notify::new(),
        closed: Notify::new(),
    });
    let server = domain.spawn(hang(listener, peer.clone()))?;
    let work = domain
        .run(async {
            let group = cluster.history;
            let leader = managed_fixture::leader(&cluster.hosts, group).await?;
            let host = &cluster.hosts[leader];
            let source = enroll(host, group, "source", 171, minimum).await?;
            // Bounded by the host, not by these calls' budgets.
            let generous = Duration::from_secs(15);

            // Timers dropped at the root's return never fire and never hold
            // the command open, even while joined work continues.
            let started = cellule::asyncrt::instant();
            call(&source, "Unused", json!({}), 181, TIMEOUT, minimum).await?;
            ensure!(
                started.elapsed() < TIMEOUT,
                "an unused timer extended the command"
            );
            ensure!(
                read(&source, "unused-short", 201).await? == json!(false),
                "joined work observed an abort after its root returned"
            );
            cellule::asyncrt::sleep(Duration::from_millis(150)).await;
            call(&source, "CheckUnused", json!({}), 182, TIMEOUT, minimum).await?;

            // Request streams are read inside the invocation before the proof.
            call(&source, "RequestStream", json!({}), 183, generous, minimum).await?;
            ensure!(service_calls.load(Ordering::Acquire) == 1);
            let calls = service_calls.load(Ordering::Acquire);
            call(
                &source,
                "RequestOverBound",
                json!({}),
                184,
                generous,
                minimum,
            )
            .await?;
            ensure!(
                service_calls.load(Ordering::Acquire) == calls,
                "an over-bound request entered the service"
            );
            let produced = read(&source, "over-produced", 202).await?;
            ensure!(
                produced
                    .as_u64()
                    .is_some_and(|n| (n as usize) < OVER_CHECKPOINT_CHUNKS),
                "the over-bound reader kept consuming: {produced}"
            );

            // Streamed responses drain into their receipts.
            call(&source, "Drained", json!({}), 185, generous, minimum).await?;
            let drain = resolve(host, group, "drain-target").await?;
            ensure!(read(&drain, "target-produced", 203).await? == json!(3));
            ensure!(read(&drain, "rewritten", 204).await? == json!(true));
            call(&source, "OverBound", json!({}), 186, generous, minimum).await?;
            let oversize = resolve(host, group, "oversize-target").await?;
            ensure!(
                read(&oversize, "oversized-entered", 205).await? == json!(null),
                "an over-bound response committed its invocation"
            );
            ensure!(read(&source, "over-bound", 206).await? == json!(true));

            // An abort ends a parked external call. Another invocation holds
            // the writer while the timer and the owned I/O run without it.
            let pending = call(
                &source,
                "AbortHttp",
                json!({ "url": hang_url }),
                187,
                Duration::from_secs(20),
                minimum,
            );
            let (aborted, held) = tokio::join!(pending, async {
                let abort = Duration::from_millis(ABORT_MS as u64);
                cellule::asyncrt::timeout(abort, peer.accepted.notified())
                    .await
                    .context("the fetch did not start before its abort")?;
                let hold = call(&source, "Hold", json!({}), 188, generous, minimum);
                let (held, closed) = tokio::join!(hold, async {
                    cellule::asyncrt::timeout(TIMEOUT, control.hold_entered.notified())
                        .await
                        .context("the parked writer was not yielded")?;
                    let closed = cellule::asyncrt::timeout(abort + TIMEOUT, peer.closed.notified())
                        .await
                        .context("the abort did not end the parked call");
                    control.hold_release.notify_one();
                    closed
                });
                closed?;
                held
            });
            held?;
            ensure!(aborted? == json!("abort-http"));
            ensure!(read(&source, "abort-http", 207).await? == json!(true));

            // An abort ends a parked binding call: the caller's root returns
            // the abort while the target still hangs. An abort never cancels
            // admitted work, so the child still commits and the parent's
            // receipt waits for it.
            let pending = call(
                &source,
                "AbortBinding",
                json!({}),
                189,
                Duration::from_secs(30),
                minimum,
            );
            let (aborted, observed) = tokio::join!(pending, async {
                let abort = Duration::from_millis(ABORT_MS as u64);
                cellule::asyncrt::timeout(abort, control.hang_entered.notified())
                    .await
                    .context("the binding target did not start before its abort")?;
                // Contention makes the waiting source yield its writer.
                call(&source, "Probe", json!({}), 190, generous, minimum).await?;
                let observed =
                    cellule::asyncrt::timeout(abort + TIMEOUT, control.binding_aborted.notified())
                        .await
                        .context("the abort did not end the parked binding call");
                control.hang_release.notify_one();
                observed
            });
            observed?;
            ensure!(aborted? == json!("abort-binding"));
            ensure!(control.probes.load(Ordering::Acquire) == 1);
            let hang = resolve(host, group, "hang-target").await?;
            ensure!(
                read(&hang, "hang", 210).await? == json!(true),
                "an abort cancelled admitted work"
            );

            // An endless response fails at the original deadline, with the
            // binding source that waits for it. The target's writes roll back.
            let deadline = enroll(host, group, "deadline-source", 172, minimum).await?;
            // Long enough for the target's birth and drain to start under S3.
            let failure = call(
                &deadline,
                "OverDeadline",
                json!({}),
                191,
                Duration::from_secs(8),
                minimum,
            )
            .await
            .err()
            .context("an endless response reached a receipt")?;
            let failure = failure
                .downcast_ref::<Arc<CellCommandError>>()
                .context("typed command failure")?;
            ensure!(
                expired(&failure.cause),
                "the endless response lost its deadline failure: {failure}"
            );
            ensure!(control.endless_polls.load(Ordering::Acquire) >= 1);
            cellule::asyncrt::timeout(TIMEOUT, async {
                while !control.endless_dropped.load(Ordering::Acquire) {
                    cellule::asyncrt::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .context("the drained stream was never dropped")?;
            let endless = resolve(host, group, "endless-target").await?;
            ensure!(read(&endless, "endless-entered", 209).await? == json!(null));
            eprintln!("CG17_STREAMS_PROFILE extents={rooted} minimum={minimum:?} PASSED");
            Ok::<_, anyhow::Error>(())
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    server.abort();
    let _ = server.await;
    let joined =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    if work.is_err() || joined.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!("retained streams voter disk: {}", root.keep().display());
        }
    }
    domain.shutdown().await;
    work?;
    joined
}

pub async fn qualify(real_rustfs: bool) -> Result<()> {
    let mut failures = Vec::new();
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            let store = Arc::new(if real_rustfs {
                catalog_fault::Store::around(rustfs::store(
                    if minimum == Durability::S3 {
                        "streams-s3"
                    } else {
                        "streams-quorum"
                    },
                    rooted,
                )?)
            } else {
                catalog_fault::Store::default()
            });
            if let Err(error) = Box::pin(run(rooted, minimum, store)).await {
                eprintln!("streams extents={rooted} minimum={minimum:?}: FAILED: {error:?}");
                failures.push(error.context(format!(
                    "streams RustFS={real_rustfs} extents={rooted} minimum={minimum:?}"
                )));
            }
        }
    }
    let count = failures.len();
    match failures.into_iter().next() {
        None => Ok(()),
        Some(error) => Err(error.context(format!("{count} of four streams configurations failed"))),
    }
}
