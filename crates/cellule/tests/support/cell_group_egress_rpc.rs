// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Ordinary SDK adapters through RF3, real HTTP and native service dispatch.
use super::*;
use cellule::sdk::{http::OutboundRequest, rpc, Request};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

#[path = "../../../../tools/rpc/native_counter.rs"]
mod counter;
#[allow(dead_code)]
#[path = "../../../../tools/rpc/fixtures/generated/rust/example.counter.v1.rs"]
mod generated;

const SCRIPT: &str = "quorum-egress-rpc";
const SERVICE: &str = "quorum-service";
const CLASS: &str = "AdapterCell";
static TRACE_IO: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

#[path = "cell_group_egress_rpc_trace.rs"]
pub(super) mod trace;

struct Adapter {
    storage: Storage,
    router: Arc<dyn Cell>,
    service: cellule::sdk::service::Fetcher,
}

impl Cell for Adapter {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        let Invocation::CellRpc { method, args } = invocation else {
            return Box::pin(async { anyhow::bail!("unexpected invocation") });
        };
        if method != "Exercise" {
            if context
                .identity()
                .is_some_and(|identity| identity.name.as_deref() == Some("forged-target"))
            {
                return Box::pin(async move {
                    let mut catalog = rpc::Catalog::new();
                    catalog.register(
                        CLASS,
                        "example.counter.v1.Counter",
                        Arc::new(rpc::Contract::from_descriptor(
                            include_bytes!("../../../../tools/rpc/fixtures/counter.binpb"),
                            rpc::Limits::default(),
                        )?),
                    )?;
                    let forged = catalog
                        .refusal(CLASS, "undeclared", &args)?
                        .context("forged typed refusal")?;
                    Ok(Output::Rpc(forged))
                });
            }
            return self
                .router
                .clone()
                .invoke(context, Invocation::CellRpc { method, args });
        }
        Box::pin(async move {
            let RpcData::Json(args) = args else {
                anyhow::bail!("JSON operation");
            };
            let args: serde_json::Value = serde_json::from_str(&args)?;
            let operation = args["operation"].as_str().context("operation")?;
            self.storage.put_json("before", &json!(operation))?;
            let value = match operation {
                "drop-http" => {
                    let call =
                        context.fetch(OutboundRequest::get(args["url"].as_str().context("URL")?));
                    drop(call);
                    "drop-http".into()
                }
                "budget" => {
                    let budget = rpc::BudgetSource::capture(&context)?.start()?;
                    ensure!(
                        budget.remaining_ms()? <= 1000,
                        "RPC codec budget exceeded its parent"
                    );
                    "budget".into()
                }
                "oversized-service-rpc" => {
                    // The unchanged fixture has a 16-MiB checkpoint envelope.
                    // This call is refused before source scheduling or service
                    // entry, even though its caller's command input is small.
                    let refused = self
                        .service
                        .rpc(
                            &context,
                            cellule::WorkerRpcOperation::Call {
                                path: vec!["echo".into()],
                                args: vec![0; 17 * 1024 * 1024],
                            },
                        )
                        .await
                        .err()
                        .context("oversized service RPC must refuse")?;
                    ensure!(matches!(
                        refused.downcast_ref::<CommandFailure>(),
                        Some(CommandFailure::Overloaded)
                    ));
                    "oversized-service-rpc".into()
                }
                "http" => {
                    let response = context
                        .fetch(OutboundRequest::get(args["url"].as_str().context("URL")?))
                        .await?;
                    ensure!(response.status == 200 && response.stream.is_none());
                    String::from_utf8(response.body)?
                }
                "service" => {
                    let response = self
                        .service
                        .fetch(
                            &context,
                            Request {
                                url: "https://service/echo".into(),
                                method: "PATCH".into(),
                                body: vec![0, 255, 42].into(),
                                headers: vec![("x-test".into(), "shared".into())],
                                entrypoint: None,
                            },
                        )
                        .await?;
                    ensure!(
                        response.status == 201
                            && response.body == [0, 255, 42]
                            && response.stream.is_none()
                    );
                    "service".into()
                }
                "service-rpc" => {
                    let response = self
                        .service
                        .rpc(
                            &context,
                            cellule::WorkerRpcOperation::Call {
                                path: vec!["echo".into()],
                                args: vec![0, 255, 42],
                            },
                        )
                        .await?;
                    ensure!(response == [0, 255, 42]);
                    "service-rpc".into()
                }
                "typed" => {
                    let client = context.cell_ref::<generated::CounterClient>("CELLS", "target")?;
                    let started = cellule::asyncrt::instant();
                    eprintln!("CG17_TYPED_STEP increment begin");
                    let response = client
                        .increment(generated::IncrementRequest {
                            delta: Some(7),
                            operation_id: "increment-once".into(),
                        })
                        .await?;
                    eprintln!(
                        "CG17_TYPED_STEP increment complete elapsed_ms={}",
                        started.elapsed().as_millis()
                    );
                    let Some(generated::increment_response::Result::Count(count)) = response.result
                    else {
                        anyhow::bail!("typed response");
                    };
                    ensure!(count.value == 7);
                    eprintln!("CG17_TYPED_STEP get-count begin");
                    let read = client.get_count(generated::GetCountRequest {}).await?;
                    eprintln!(
                        "CG17_TYPED_STEP get-count complete elapsed_ms={}",
                        started.elapsed().as_millis()
                    );
                    ensure!(read.count.context("typed read")?.value == 7);
                    let forged =
                        generated::CounterClient::bind(&context, "CELLS", "forged-target")?;
                    eprintln!("CG17_TYPED_STEP forged-refusal begin");
                    let failure = forged
                        .get_count(generated::GetCountRequest {})
                        .await
                        .err()
                        .context("entered forged refusal")?;
                    eprintln!(
                        "CG17_TYPED_STEP forged-refusal complete elapsed_ms={}",
                        started.elapsed().as_millis()
                    );
                    ensure!(
                        failure.code() == rpc::Code::MethodNotFound
                            && failure.outcome() == rpc::EffectOutcome::Unknown
                    );
                    "typed".into()
                }
                "invalid-typed" => {
                    let malformed = rpc::encode_envelope(&"0".repeat(64), Vec::new(), 1024)?;
                    let response = context
                        .namespace("CELLS")?
                        .get_by_name("invalid-target")
                        .rpc(&context, "example.counter.v1.Counter/GetCount", malformed)
                        .await?;
                    let failure =
                        rpc::decode_reply(&"0".repeat(64), &response, rpc::Limits::default())
                            .unwrap_err();
                    ensure!(failure.outcome() == rpc::EffectOutcome::NotCommitted);
                    "invalid-typed".into()
                }
                _ => anyhow::bail!("unknown operation"),
            };
            // I/O must return to the same private writer before ordinary SQL.
            ensure!(self.storage.get_json("before")? == Some(json!(operation)));
            self.storage.put_json("after", &json!(value))?;
            Ok(Output::Rpc(RpcData::Json(serde_json::to_string(&value)?)))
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

fn service(count: Arc<AtomicUsize>) -> Arc<dyn Application> {
    Arc::new(Registry::new(move |context, invocation| {
        let count = count.clone();
        Box::pin(async move {
            count.fetch_add(1, Ordering::AcqRel);
            match invocation {
                Invocation::Fetch(request) => {
                    ensure!(
                        request.method == "PATCH"
                            && request.headers == [("x-test".into(), "shared".into())]
                    );
                    let mut reader = request.into_body_reader(&context)?;
                    let body = reader.bytes(&context).await?;
                    Ok(Output::Http(
                        cellule::sdk::http::Response::new(201, body, vec![]).into_http(&context)?,
                    ))
                }
                Invocation::Rpc {
                    entrypoint,
                    operation,
                    ..
                } => {
                    ensure!(entrypoint == "default");
                    let cellule::WorkerRpcOperation::Call { path, args } = operation else {
                        anyhow::bail!("service RPC");
                    };
                    ensure!(path == ["echo"]);
                    Ok(Output::Bytes(args))
                }
                _ => anyhow::bail!("service invocation"),
            }
        })
    }))
}

pub(super) async fn run(rooted: bool, minimum: Durability, real_rustfs: bool) -> Result<()> {
    tracing::debug!(target: "cellule::raft::binding", phase = "diagnostic-profile-begin",
        rooted, ?minimum, real_rustfs);
    eprintln!(
        "CG17_ADAPTER_PROFILE extents={rooted} minimum={minimum:?} real_rustfs={real_rustfs}"
    );
    let count = Arc::new(AtomicUsize::new(0));
    let factories = Arc::new(AtomicUsize::new(0));
    let counted = factories.clone();
    let class = RaftClass::new(CLASS, 1, [241; 32])?
        .initializer([242; 32], |_, tx| {
            tx.storage()?.put_json("before", &json!(null))
        })?
        .json_cell_rpc("Exercise", [243; 32])?;
    let contract = Arc::new(rpc::Contract::from_descriptor(
        include_bytes!("../../../../tools/rpc/fixtures/counter.binpb"),
        rpc::Limits::default(),
    )?);
    let application = Arc::new(
        Registry::new(|context, invocation| {
            Box::pin(async move {
                ensure!(matches!(invocation, Invocation::Fetch(_)));
                let client = context.cell_ref::<generated::CounterClient>("CELLS", "target")?;
                let read = client.get_count(generated::GetCountRequest {}).await?;
                ensure!(read.count.context("public typed count")?.value == 7);
                Ok(Output::Http(
                    cellule::sdk::http::Response::new(200, b"typed-public".to_vec(), vec![])
                        .into_http(&context)?,
                ))
            })
        })
        .raft_cell(class, move |context, _| {
            counted.fetch_add(1, Ordering::AcqRel);
            Ok(Arc::new(Adapter {
                service: context.service("TARGET")?,
                storage: context.storage()?,
                router: Arc::new(generated::CounterRegistration::register(
                    rpc::Router::new(),
                    Arc::new(counter::Counter),
                )?),
            }))
        })?
        .rpc_service(CLASS, "example.counter.v1.Counter", contract)?,
    );
    let mut declared = configuration::options(SCRIPT);
    declared.do_classes = vec![CLASS.into()];
    declared.bindings = vec![("CELLS".into(), CLASS.into())];
    let mut deployment = configuration::deployment(declared.clone());
    deployment.services = vec![("TARGET".into(), SERVICE.into(), None)];
    application
        .validate_deployment(&deployment)
        .context("validate public adapter deployment")?;
    let store = if real_rustfs {
        Arc::new(catalog_fault::Store::around(rustfs::store(
            if minimum == Durability::S3 {
                "http-services-typed-rpc-s3"
            } else {
                "http-services-typed-rpc-quorum"
            },
            rooted,
        )?))
    } else {
        Arc::new(catalog_fault::Store::default())
    };
    store.observe_group_archive_io.store(
        rooted && minimum == Durability::S3 && TRACE_IO.load(Ordering::Acquire),
        Ordering::Release,
    );
    let fixture = Fixture::with_application(rooted, CLASS, application, store.clone()).await?;
    let mut fixture = fixture;
    fixture.configuration = Some(declared);
    fixture.services = deployment.services;
    fixture.cohosted = vec![(configuration::options(SERVICE), service(count.clone()))];
    fixture.sql_workers = 1;
    fixture.ordinary_admission = Some((3, 64 * 1024));
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await
    .context("start public adapter voters")?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?;
    let http_calls = Arc::new(AtomicUsize::new(0));
    let observed = http_calls.clone();
    let domain = cluster.fixtures[0].domain.clone();
    let server = domain.spawn(async move {
        loop {
            let (mut socket, _) = listener.accept().await?;
            let mut request = Vec::new();
            while !request.windows(4).any(|bytes| bytes == b"\r\n\r\n") {
                let mut chunk = [0; 1024];
                let n = socket.read(&mut chunk).await?;
                ensure!(
                    n != 0 && request.len() + n <= 8192,
                    "bounded complete HTTP request"
                );
                request.extend_from_slice(&chunk[..n]);
            }
            ensure!(std::str::from_utf8(&request)?.starts_with("GET /hello HTTP/1.1"));
            observed.fetch_add(1, Ordering::AcqRel);
            socket
                .write_all(
                    b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello",
                )
                .await?;
        }
        #[allow(unreachable_code)]
        Ok::<_, anyhow::Error>(())
    })?;
    let result = domain
        .run(async {
            let group = cluster.history;
            let leader = managed_fixture::leader(&cluster.hosts, group).await?;
            let source = cluster.hosts[leader].cell(CellHistory {
                cluster: group.cluster,
                namespace: group.namespace,
                cell: identity("source")?,
                incarnation: IncarnationId::new([244; 16])?,
            })?;
            source
                .enroll(
                    CellEnrollmentRequest {
                        creation: ProposalId::new([245; 16])?,
                        durability: minimum,
                    },
                    TIMEOUT,
                )
                .await?;
            let operation = source.contract("Exercise")?;
            let mut last_request = None;
            for (index, kind) in [
                "http",
                "service",
                "service-rpc",
                "drop-http",
                "invalid-typed",
                "typed",
            ]
            .into_iter()
            .enumerate()
            {
                let before = factories.load(Ordering::Acquire);
                let input = serde_json::to_vec(
                    &json!({"operation":kind,"url":format!("http://{address}/hello")}),
                )?;
                let options = bindings::options(index as u64 + 1, minimum)?;
                ensure!(options.timeout == Duration::from_secs(5));
                last_request = Some((input.clone(), options.clone()));
                let observations = trace::before(&cluster, index as u64 + 1);
                let started = cellule::asyncrt::instant();
                let response = source
                    .command(&operation, input.clone(), options.clone())
                    .await;
                eprintln!(
                    "CG17_ADAPTER_REQUEST sequence={} operation={kind} elapsed_ms={} ok={}",
                    index + 1,
                    started.elapsed().as_millis(),
                    response.is_ok()
                );
                trace::after(&cluster, index as u64 + 1, observations);
                let response = response
                    .with_context(|| format!("{kind} extents={rooted} minimum={minimum:?}"))?;
                let value = if kind == "http" { "hello" } else { kind };
                ensure!(
                    response.result == serde_json::to_vec(value)? && response.durability >= minimum
                );
                if kind == "invalid-typed" {
                    ensure!(
                        factories.load(Ordering::Acquire) == before,
                        "invalid typed input entered cold factory"
                    );
                }
                let replay = source.command(&operation, input, options).await?;
                ensure!(replay.result == response.result);
            }
            ensure!(count.load(Ordering::Acquire) == 2 && http_calls.load(Ordering::Acquire) == 1);
            let history = source.history().clone();
            drop(source);
            Box::pin(bindings::restart(&mut cluster)).await?;
            let leader = managed_fixture::leader(&cluster.hosts, group).await?;
            let source = cluster.hosts[leader].cell(history)?;
            let (input, options) = last_request.context("original typed request")?;
            let replay = source.command(&operation, input, options).await?;
            ensure!(
                replay.result == b"\"typed\""
                    && http_calls.load(Ordering::Acquire) == 1
                    && count.load(Ordering::Acquire) == 2
            );
            // Exercise new operations, not only saved receipts, after all
            // voter handles and native service runtimes have been reopened.
            for (sequence, kind) in [(7, "typed"), (8, "http"), (9, "service")] {
                let input = serde_json::to_vec(
                    &json!({"operation":kind,"url":format!("http://{address}/hello")}),
                )?;
                let observations = trace::before(&cluster, sequence);
                let started = cellule::asyncrt::instant();
                let response = source
                    .command(&operation, input, bindings::options(sequence, minimum)?)
                    .await;
                eprintln!("CG17_ADAPTER_REQUEST sequence={sequence} operation={kind} retained=true elapsed_ms={} ok={}",
                    started.elapsed().as_millis(), response.is_ok());
                trace::after(&cluster, sequence, observations);
                let response = response
                    .with_context(|| format!("retained {kind} sequence={sequence}"))?;
                ensure!(response.durability >= minimum);
            }
            ensure!(http_calls.load(Ordering::Acquire) == 2 && count.load(Ordering::Acquire) == 3);
            // Ordinary stateless SDK callers enter through the node's public
            // native HTTP path and must resolve this Raft class, without Fleet.
            let public = reqwest::Client::builder()
                .timeout(TIMEOUT)
                .build()?
                .get(format!(
                    "http://{}/typed",
                    cluster.nodes[leader].info().public_address
                ))
                .send()
                .await?;
            ensure!(public.status().is_success() && public.bytes().await? == "typed-public");
            let bounds_source = cluster.hosts[leader].cell(CellHistory {
                cluster: group.cluster,
                namespace: group.namespace,
                cell: identity("bounds-source")?,
                incarnation: IncarnationId::new([246; 16])?,
            })?;
            bounds_source
                .enroll(
                    CellEnrollmentRequest {
                        creation: ProposalId::new([247; 16])?,
                        durability: minimum,
                    },
                    TIMEOUT,
                )
                .await?;
            let bounded = bounds_source
                .command(
                    &operation,
                    serde_json::to_vec(&json!({"operation":"oversized-service-rpc"}))?,
                    bindings::options(1, minimum)?,
                )
                .await?;
            ensure!(bounded.result == b"\"oversized-service-rpc\"");
            ensure!(count.load(Ordering::Acquire) == 3);
            if minimum == Durability::Quorum {
                let mut options = bindings::options(10, minimum)?;
                options.timeout = Duration::from_secs(1);
                let response = source
                    .command(
                        &operation,
                        serde_json::to_vec(&json!({"operation":"budget"}))?,
                        options,
                    )
                    .await?;
                ensure!(response.result == b"\"budget\"");
            }
            // An unavailable S3 source checkpoint must refuse before a single
            // external byte is sent, even though local Quorum is healthy.
            if minimum == Durability::S3 {
                store
                    .deny_group_archive_writes
                    .store(true, Ordering::Release);
                let input = serde_json::to_vec(
                    &json!({"operation":"http","url":format!("http://{address}/hello")}),
                )?;
                let refused = source
                    .command(&operation, input, bindings::options(10, minimum)?)
                    .await;
                store
                    .deny_group_archive_writes
                    .store(false, Ordering::Release);
                ensure!(refused.is_err(), "S3 outage acknowledged external request");
                ensure!(store.denied_group_archive_writes.load(Ordering::Acquire) > 0);
                ensure!(
                    http_calls.load(Ordering::Acquire) == 2 && count.load(Ordering::Acquire) == 3
                );
            }
            Ok::<_, anyhow::Error>(())
        })
        .await?;
    server.abort();
    let _ = server.await;
    let cleanup =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    if result.is_err() || cleanup.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!("retained HTTP/service/RPC disk: {}", root.keep().display());
        }
    }
    cluster.fixtures[0].domain.shutdown().await;
    tracing::debug!(target: "cellule::raft::binding", phase = "diagnostic-profile-joined",
        rooted, ?minimum, real_rustfs);
    eprintln!(
        "CG17_ADAPTER_JOIN extents={rooted} minimum={minimum:?} alive_tasks={}",
        tokio::runtime::Handle::current()
            .metrics()
            .num_alive_tasks()
    );
    result?;
    cleanup
}

pub(super) async fn qualify(real_rustfs: bool) -> Result<()> {
    let mut failures = Vec::new();
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            match Box::pin(run(rooted, minimum, real_rustfs)).await {
                Ok(()) => eprintln!("CG17_HTTP_SERVICE_RPC_PASS extents={rooted} minimum={minimum:?} real_rustfs={real_rustfs}"),
                Err(error) => failures.push(format!("extents={rooted} minimum={minimum:?}: {error:#}")),
            }
        }
    }
    ensure!(failures.is_empty(), "{}", failures.join("\n"));
    Ok(())
}

pub(super) async fn trace_extent_s3() -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("cellule::raft::binding=debug,cellule::raft::group_archive=debug")
        .try_init();
    TRACE_IO.store(true, Ordering::Release);
    run(true, Durability::S3, false).await
}

pub(super) async fn trace_four_profiles() -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("cellule::raft::binding=debug,cellule::raft::group_archive=debug")
        .try_init();
    TRACE_IO.store(true, Ordering::Release);
    qualify(false).await
}
