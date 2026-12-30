// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Ordinary named EventStream activation, outbox, public reads and inbox/ack.

use super::*;
use cellule::raft::hosting::RaftCellsOperator;
use cellule::raft::verification::cell_groups::{dispatch_fault, DispatchFault};
use cellule::sdk::event_stream::{self as events, Event};
use serde::{Deserialize, Serialize};

#[path = "cell_group_events_profile.rs"]
mod profile;
#[path = "cell_group_events_work_proof.rs"]
pub mod work_proof;

const SCRIPT: &str = "shared-events";

#[derive(Serialize, Deserialize)]
struct Order {
    key: String,
}

impl Event for Order {
    const FAMILY: &'static str = "orders";
    const VERSION: u32 = 1;

    fn key(&self) -> &str {
        &self.key
    }
}

fn binding() -> events::Binding {
    events::Binding {
        environment: "EVENTS".into(),
        resource: events::Resource {
            tenant: "tenant".into(),
            application: "shop".into(),
            id: "00000000000000000000000000000001".into(),
            name: "orders".into(),
            family: "orders".into(),
        },
        principal: SCRIPT.into(),
        grant: "owner".into(),
        publish: true,
        read: true,
        subscriptions: vec!["consumer".into()],
        administer: true,
    }
}

fn definition() -> events::Definition {
    events::Definition {
        resource: binding().resource,
        revision: 1,
        retention: events::Retention::Bounded,
        max_bytes: 64 << 10,
        max_records: 100,
        max_age_ms: 3_600_000,
        grants: vec![events::Grant::from_binding(&binding())],
        subscriptions: vec![events::SubscriptionDefinition {
            name: "consumer".into(),
            start: events::Start::Earliest,
            required: false,
        }],
    }
}

struct Producer;

impl Cell for Producer {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc { method, .. } = invocation else {
                anyhow::bail!("RPC required")
            };
            let stream = context.stream::<Order>("EVENTS")?;
            let storage = context.storage()?;
            let result = match method.as_str() {
                "Emit" => {
                    storage.tx(|tx| {
                        let n = tx
                            .get_json("emitted")?
                            .and_then(|value| value.as_u64())
                            .unwrap_or(0)
                            + 1;
                        tx.put_json("emitted", &json!(n))?;
                        tx.emit(
                            &stream,
                            Order {
                                key: format!("order-{n}"),
                            },
                        )?;
                        Ok(())
                    })?;
                    json!(true)
                }
                "Consume" => {
                    let subscription = stream.subscription("consumer")?;
                    let batch = subscription
                        .next_with_id(
                            &context,
                            "00000000000000000000000000000011",
                            events::BatchOptions {
                                max_records: 10,
                                max_bytes: 4096,
                                wait_ms: 0,
                            },
                        )
                        .await?
                        .context("pending event batch")?;
                    storage.tx(|tx| {
                        let inbox = tx.inbox("orders")?;
                        for record in &batch.records {
                            ensure!(inbox.accept(record)?, "first delivery was already present");
                            ensure!(!inbox.accept(record)?, "inbox repeated the business effect");
                        }
                        tx.put_json("consumed", &json!(batch.records.len()))?;
                        Ok(())
                    })?;
                    storage.sync().await?;
                    ensure!(batch.ack(&context).await? == events::Acknowledgment::Acknowledged);
                    ensure!(
                        batch.ack(&context).await? == events::Acknowledgment::AlreadyAcknowledged
                    );
                    json!(batch.records.len())
                }
                _ => anyhow::bail!("unknown event test operation"),
            };
            Ok(Output::Rpc(RpcData::Json(result.to_string())))
        })
    }
}

fn application() -> Result<(Arc<Registry>, cellule::engine_api::WorkerConfigOptions)> {
    let class = RaftClass::new("Counter", 1, [221; 32])?
        .initializer([222; 32], |_, _| Ok(()))?
        .json_cell_rpc("Emit", [223; 32])?
        .json_cell_rpc("Consume", [224; 32])?
        .query("Counts", [225; 32], |query, _| {
            let storage = query.storage();
            Ok(serde_json::to_vec(&json!([
                storage.get_json("emitted")?,
                storage.get_json("consumed")?
            ]))?)
        })?;
    let app = Arc::new(
        Registry::new(|context, invocation| {
            Box::pin(async move {
                let Invocation::Fetch(request) = invocation else {
                    anyhow::bail!("HTTP required")
                };
                ensure!(context.identity().is_none());
                let operation = request.url.rsplit('/').next().context("event operation")?;
                let result: Result<serde_json::Value> = async {
                    if matches!(operation, "emit" | "consume") {
                        let producer = context
                            .exported_namespace("Counter")?
                            .get_by_name("producer");
                        let method = if operation == "emit" {
                            "Emit"
                        } else {
                            "Consume"
                        };
                        let reply = producer
                            .rpc(&context, method, RpcData::Json("[]".into()))
                            .await?;
                        return cellule::application::decode_rpc_result(&reply)?.to_json();
                    }
                    let stream = context.stream::<Order>("EVENTS")?;
                    if operation == "status" {
                        return Ok(serde_json::to_value(
                            stream.subscription("consumer")?.status(&context).await?,
                        )?);
                    }
                    let page = stream
                        .read(
                            &context,
                            None,
                            events::ReadOptions {
                                max_records: 10,
                                max_bytes: 4096,
                            },
                        )
                        .await?;
                    Ok(json!(page
                        .records
                        .iter()
                        .map(|record| &record.event)
                        .collect::<Vec<_>>()))
                }
                .await;
                let (status, body) = match result {
                    Ok(value) => (200, serde_json::to_vec(&value)?),
                    Err(error) => (
                        503,
                        serde_json::to_vec(&json!({"error": format!("{error:#}")}))?,
                    ),
                };
                Ok(Output::Http(cellule::engine_api::HttpResponse {
                    status,
                    headers: vec![],
                    body,
                    stream: None,
                    websocket: None,
                    write_position: None,
                    observed_position: None,
                }))
            })
        })
        .raft_cell(class, |_, _| Ok(Arc::new(Producer)))?
        .raft_event_stream(definition())?,
    );
    let mut options = configuration::options(SCRIPT);
    options.do_classes = vec!["Counter".into()];
    let mut named: events::BindingConfig = binding().into();
    named.resource.id = None;
    options.stream_bindings = vec![named];
    let mut deployment = configuration::deployment(options.clone());
    deployment.event_streams = vec![definition()];
    app.validate_deployment(&deployment)?;
    Ok((app, options))
}

async fn public_request(
    cluster: &ManagedCluster,
    node: usize,
    operation: &str,
) -> Result<(reqwest::StatusCode, String)> {
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT)
        .build()?;
    let url = format!(
        "http://{}/{operation}",
        cluster.nodes[node].info().public_address
    );
    let request = if matches!(operation, "emit" | "consume") {
        client.post(url)
    } else {
        client.get(url)
    };
    let response = request.send().await?;
    let status = response.status();
    Ok((status, response.text().await?))
}

async fn public_value(
    cluster: &ManagedCluster,
    node: usize,
    operation: &str,
) -> Result<serde_json::Value> {
    let (status, body) = public_request(cluster, node, operation).await?;
    ensure!(
        status == 200,
        "public EventStream {operation}: {status} {body}"
    );
    Ok(serde_json::from_str(&body)?)
}

/// Submit `Emit`, resending only a definite refusal before admission. Such a
/// refusal did not commit and leaves the client sequence unconsumed, so the
/// resend keeps the original command identity and exact-replay oracle. An
/// ambiguous failure keeps its error: a lost reply never proves non-commit.
async fn emit(cell: &RaftCellHandle, options: &CommandOptions) -> Result<CommandReceipt> {
    let contract = cell.contract("Emit")?;
    // Each attempt keeps its own command deadline; only resends are bounded.
    let resend_until = cellule::asyncrt::mono_ms().saturating_add(TIMEOUT.as_millis() as u64);
    let mut delay = Duration::from_millis(10);
    loop {
        match cell
            .command(&contract, b"[]".to_vec(), options.clone())
            .await
        {
            Ok(receipt) => return Ok(receipt),
            Err(error)
                if !error.ambiguous
                    && matches!(
                        dispatch_fault(&error.cause),
                        Some(DispatchFault::Runtime(RuntimeError::Overloaded))
                    )
                    && cellule::asyncrt::mono_ms() < resend_until =>
            {
                cellule::asyncrt::sleep(delay).await;
                delay = (delay * 2).min(Duration::from_millis(200));
            }
            Err(error) => return Err(anyhow::Error::from(error)),
        }
    }
}

async fn read(cluster: &ManagedCluster, node: usize) -> Result<serde_json::Value> {
    public_value(cluster, node, "events").await
}

pub async fn qualify(real_rustfs: bool) -> Result<()> {
    qualify_host(real_rustfs, false, Durability::Quorum, Scope::Full).await
}

pub async fn qualify_axum(real_rustfs: bool) -> Result<()> {
    qualify_host(real_rustfs, true, Durability::Quorum, Scope::Full).await
}

pub async fn qualify_target_s3(external: bool) -> Result<()> {
    qualify_host(true, external, Durability::S3, Scope::Full).await
}

pub async fn qualify_enrollment(real_rustfs: bool) -> Result<()> {
    for minimum in [Durability::Quorum, Durability::S3] {
        qualify_host(real_rustfs, false, minimum, Scope::Enrollment)
            .await
            .with_context(|| format!("catalog enrollment minimum={minimum:?}"))?;
    }
    Ok(())
}

pub async fn trace_cold_activation() -> Result<()> {
    qualify_host(false, false, Durability::Quorum, Scope::ColdActivation).await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Scope {
    Full,
    Enrollment,
    ColdActivation,
}

async fn qualify_host(
    real_rustfs: bool,
    external: bool,
    target_minimum: Durability,
    scope: Scope,
) -> Result<()> {
    let default_filter = "cellule::raft::sql_ingress=debug,cellule::raft::enrollment=debug,cellule::raft::execution_readiness=debug,cellule::raft::binding=debug,cellule::raft::checkpoint=debug,cellule::raft::resource_read=debug,cellule::raft::cell_groups::controller::effects=debug,cellule::raft::read_refusal=debug,cellule::raft::name_discovery=debug,cellule::raft::startup_election=debug";
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new(default_filter)),
        )
        .with_test_writer()
        .try_init();
    let cold_only = scope == Scope::ColdActivation;
    let image_profiles: &[bool] = if cold_only { &[false] } else { &[false, true] };
    for &rooted in image_profiles {
        let label = match (scope == Scope::Enrollment, external, target_minimum) {
            (true, false, Durability::Quorum) => "events-genesis",
            (true, true, Durability::Quorum) => "events-axum-genesis",
            (true, false, Durability::S3) => "events-genesis-target-s3",
            (true, true, Durability::S3) => "events-axum-genesis-target-s3",
            (false, false, Durability::Quorum) => "events",
            (false, true, Durability::Quorum) => "events-axum",
            (false, false, Durability::S3) => "events-target-s3",
            (false, true, Durability::S3) => "events-axum-target-s3",
        };
        let store = Arc::new(if real_rustfs {
            catalog_fault::Store::around(rustfs::store(label, rooted)?)
        } else {
            catalog_fault::Store::default()
        });
        let (application, declared) = application()?;
        let definitions = [
            "Counter",
            cellule::deploy::EVENT_STREAM_CLASS,
            cellule::deploy::EVENT_CATALOG_CLASS,
        ]
        .into_iter()
        .map(|name| {
            Ok((
                application.resolve_raft_class(name)?,
                if name == "Counter" {
                    Durability::Quorum
                } else {
                    target_minimum
                },
            ))
        })
        .collect::<Result<Vec<_>>>()?;
        let mut fixture =
            Fixture::with_definition_policies(rooted, definitions, application, store).await?;
        fixture.configuration = Some(declared);
        fixture.event_streams = vec![definition()];
        // The producer, broker and catalog share a 16-MiB namespace bank.
        // Reserve space for binding recovery alongside their directory caches.
        fixture.directory_cache_bytes = Some(3 << 20);
        fixture.sql_workers = 1;
        // The unchanged 1-MiB invocation bank holds two input copies plus
        // framing. This profile also fits the maximum definition envelope.
        fixture.max_input_bytes = 384 << 10;
        fixture.directory_cache_bytes = Some(2 << 20);
        fixture.cell_limits.events.max_event_bytes = 2048;
        fixture.cell_limits.events.max_batch_bytes = 4096;
        fixture.cell_limits.events.max_outbox_bytes = 64 << 10;
        fixture.effects = Some(RaftEffectOptions {
            callback_timeout_ms: 5000,
            ..Default::default()
        });
        let http = external.then(|| Arc::new(managed_fixture::http::Owner::default()));
        fixture.external_http = http.clone();
        let domain = fixture.domain.clone();
        let started = Box::pin(ManagedCluster::start_with_applications(
            fixture,
            &[],
            ArchiveSetup::Initialized,
            false,
            None,
            FirstGroupSetup::Normal,
        ))
        .await;
        let mut cluster = match started {
            Ok(cluster) => cluster,
            Err(error) => {
                if let Some(http) = http {
                    http.close()
                        .await
                        .context(format!("EventStream startup: {error:#}"))?;
                }
                return Err(error);
            }
        };
        let work = domain
            .run(async {
                let stream_group = named_service::activate_namespace(&cluster, 0, "stream-archive").await.context("provision stream service group")?;
                let catalog_group = named_service::activate_namespace(&cluster, 1, "catalog-archive").await.context("provision catalog service group")?;
                if cold_only {
                    let started = cellule::asyncrt::mono_ms();
                    eprintln!("Cold EventStream activation node=0 minimum={target_minimum:?} start_ms={started}");
                    let result = cluster.nodes[0].activate_event_resources().await;
                    let elapsed = cellule::asyncrt::mono_ms().saturating_sub(started);
                    eprintln!("Cold EventStream activation node=0 minimum={target_minimum:?} ok={} elapsed_ms={elapsed}", result.is_ok());
                    return result.context("cold materialized Quorum EventStream activation node=0");
                }
                for (index, node) in cluster.nodes.iter().enumerate() {
                    node.activate_event_resources().await.with_context(|| format!("initial event activation node={index} extents={rooted} Axum={external}"))?;
                }
                if scope == Scope::Enrollment {
                    // Use the same persisted catalog address as ordinary Fleet
                    // conformance. The existing private sequence query reads
                    // an immutable image under the normal public SDK barrier.
                    let resource = definition().resource;
                    let name = serde_json::to_string(&(&resource.tenant, &resource.application))?;
                    let id = cellule_native::cell_id::for_name("cells:v1:event-catalog:__EventCatalog", &name);
                    let scope = CellId::new(format!("{}:{}", cellule::deploy::EVENT_CATALOG_CLASS, cellule_native::cell_id::encode_hex(&id)))?;
                    let history = cluster.hosts[0].resolve_cell_history(
                        catalog_group.cluster, catalog_group.namespace, scope, QueryOptions::default(),
                    ).await?.context("activated catalog history")?;
                    let cell = cluster.hosts[0].cell(history)?;
                    let selected = cell.query(
                        ProposalId::new([240;16])?, &cell.contract("__sqlIngressSequence")?,
                        0u64.to_be_bytes().to_vec(), QueryOptions::default(),
                    ).await?;
                    let mut untouched = 1u64.to_be_bytes().to_vec(); untouched.push(0);
                    ensure!(selected.result == untouched,
                        "fresh catalog activation allocated a foreground ingress command");
                    let name = serde_json::to_string(&(&resource.tenant, &resource.application, &resource.id, 0u32))?;
                    let id = cellule_native::cell_id::for_name("cells:v1:event-stream:__EventStream", &name);
                    let scope = CellId::new(format!("{}:{}", cellule::deploy::EVENT_STREAM_CLASS, cellule_native::cell_id::encode_hex(&id)))?;
                    let history = cluster.hosts[0].resolve_cell_history(
                        stream_group.cluster, stream_group.namespace, scope, QueryOptions::default(),
                    ).await?.context("activated broker history")?;
                    let cell = cluster.hosts[0].cell(history)?;
                    let selected = cell.query(
                        ProposalId::new([241;16])?, &cell.contract("__sqlIngressSequence")?,
                        0u64.to_be_bytes().to_vec(), QueryOptions::default(),
                    ).await?;
                    ensure!(selected.version.sequence.get() == 1 && selected.result == untouched,
                        "fresh broker configuration appended a command after its initialized enrollment: {:?}", selected.version);
                    return Ok::<_, anyhow::Error>(());
                }
                let group = cluster.history;
                let leader = managed_fixture::leader(&cluster.hosts, group).await?;
                let scope = cellule_native::cell_id::Namespace::new(
                    "Counter",
                    format!("cells:v1:{}:{SCRIPT}:Counter", SCRIPT.len()),
                )
                .id_from_name("producer")
                .scope();
                let history = CellHistory {
                    cluster: group.cluster,
                    namespace: group.namespace,
                    cell: CellId::new(scope)?,
                    incarnation: IncarnationId::new([226; 16])?,
                };
                let cell = cluster.hosts[leader].cell(history.clone())?;
                cell.enroll(
                    CellEnrollmentRequest {
                        creation: ProposalId::new([227; 16])?,
                        durability: Durability::Quorum,
                    },
                    TIMEOUT,
                )
                .await?;
                ensure!(public_value(&cluster, (leader + 1) % 3, "emit").await? == json!(true));
                let retry = u64::try_from(cellule::asyncrt::wall_ms())? + 60_000;
                let options =
                    CommandOptions::new(CommandId::new(ClientId::new([228; 16])?, 1)?, retry);
                let receipt = emit(&cell, &options).await.context("canonical source emission")?;
                let replay = emit(&cell, &options).await.context("canonical source replay")?;
                ensure!(replay.result == receipt.result && replay.id == receipt.id);
                cellule::asyncrt::timeout(Duration::from_secs(20), async {
                    loop {
                        let value = read(&cluster, (leader + 1) % 3).await?;
                        if value.as_array().is_some_and(|records| records.len() == 2) {
                            return Ok::<_, anyhow::Error>(());
                        }
                        cellule::asyncrt::sleep(Duration::from_millis(25)).await;
                    }
                })
                .await
                .context("autonomous shared outbox delivery deadline")??;
                let published = read(&cluster, (leader + 1) % 3).await?;
                let envelopes: Vec<events::Envelope> = serde_json::from_value(published.clone())?;
                ensure!(envelopes.iter().map(|event| event.key.as_str()).collect::<Vec<_>>() == ["order-1", "order-2"]);
                ensure!(envelopes[0].id != envelopes[1].id && envelopes[0].sequence == 1 && envelopes[1].sequence == 2);
                let before = profile::before(&cluster);
                let consumed = public_value(&cluster, (leader + 1) % 3, "consume").await;
                profile::after(&cluster, before, rooted, external, real_rustfs);
                ensure!(consumed? == json!(2));
                let accepted: events::SubscriptionStatus = serde_json::from_value(public_value(&cluster, (leader + 1) % 3, "status").await?)?;
                ensure!(accepted.checkpoint == 2 && accepted.lease.is_none() && accepted.observation.lag_records == 0);
                named_service::restart_with_groups(&mut cluster, 3).await?;
                for (index, node) in cluster.nodes.iter().enumerate() {
                    node.activate_event_resources().await.with_context(|| format!("retained event activation node={index} extents={rooted} Axum={external}"))?;
                }
                let leader = managed_fixture::leader(&cluster.hosts, group).await?;
                let cell = cluster.hosts[leader].cell(history)?;
                let replay = emit(&cell, &options).await.context("retained source replay")?;
                ensure!(replay.result == receipt.result && replay.id == receipt.id);
                let counts = cell
                    .query(
                        ProposalId::new([230; 16])?,
                        &cell.contract("Counts")?,
                        vec![],
                        QueryOptions::default(),
                    )
                    .await?;
                ensure!(
                    serde_json::from_slice::<serde_json::Value>(&counts.result)? == json!([2, 2])
                );
                ensure!(read(&cluster, (leader + 1) % 3).await? == published, "retained restart changed accepted event bytes or order");
                let restored: events::SubscriptionStatus = serde_json::from_value(public_value(&cluster, (leader + 1) % 3, "status").await?)?;
                ensure!(restored.identity == accepted.identity && restored.checkpoint == accepted.checkpoint
                    && restored.lease.is_none() && restored.observation.lag_records == 0);
                let stopped = cluster.nodes.split_off(1);
                managed_fixture::close_group_nodes_with_groups(stopped, &cluster.hosts[1..], 3).await?;
                cluster.hosts.truncate(1);
                for operation in ["events", "emit"] {
                    let (status, body) = public_request(&cluster, 0, operation).await?;
                    // A stateless command reads nothing first, so its own
                    // refusal says that the last replica cannot lead.
                    ensure!(status == 503 && ["DeadlineExceeded", "Unavailable", "NotReady", "NotLeader", "Timeout"].iter().any(|code| body.contains(code)),
                        "quorum EventStream refusal {operation}: {status} {body}");
                }
                Ok::<_, anyhow::Error>(())
            })
            .await
            .map_err(anyhow::Error::from)
            .and_then(std::convert::identity);
        let mut cleanup = Vec::new();
        if work.is_err() {
            for (index, host) in cluster.hosts.iter().enumerate() {
                eprintln!(
                    "EventStream failure node={index}: {:?}",
                    RaftCellsOperator::new(host).performance()
                );
            }
        }
        for node in std::mem::take(&mut cluster.nodes) {
            if let Err(error) = node.shutdown(cellule::sdk::ShutdownMode::Preserve).await {
                cleanup.push(error.to_string());
            }
        }
        for host in &cluster.hosts {
            if let Err(error) = RaftCellsOperator::new(host).close().await {
                cleanup.push(error.to_string());
            }
        }
        if let Some(http) = http {
            if let Err(error) = http.close().await {
                cleanup.push(error.to_string());
            }
        }
        if work.is_err() || !cleanup.is_empty() {
            for root in std::mem::take(&mut cluster.roots) {
                eprintln!("retained EventStream disk: {}", root.keep().display());
            }
        }
        domain.shutdown().await;
        work?;
        ensure!(cleanup.is_empty(), "EventStream cleanup: {cleanup:?}");
    }
    Ok(())
}

pub async fn refuse_startup() -> Result<()> {
    let (application, declared) = application()?;
    let mut fixture = Fixture::with_namespaces(
        false,
        &[
            "Counter",
            cellule::deploy::EVENT_STREAM_CLASS,
            cellule::deploy::EVENT_CATALOG_CLASS,
        ],
        application,
        Arc::new(catalog_fault::Store::default()),
    )
    .await?;
    fixture.configuration = Some(declared);
    fixture.event_streams = vec![definition()];
    fixture.max_input_bytes = 512 << 10;
    fixture.cell_limits.events.max_event_bytes = 2048;
    fixture.cell_limits.events.max_batch_bytes = 4096;
    fixture.cell_limits.events.max_outbox_bytes = 64 << 10;
    fixture.effects = Some(RaftEffectOptions {
        callback_timeout_ms: 5000,
        ..Default::default()
    });
    let domain = fixture.domain.clone();
    let result = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await;
    let error = match result {
        Err(error) => error,
        Ok(mut cluster) => {
            for node in std::mem::take(&mut cluster.nodes) {
                node.cancel().await?;
            }
            anyhow::bail!("incoherent EventStream profile opened its host");
        }
    };
    ensure!(
        error.chain().any(|cause| matches!(
            cause.downcast_ref::<CellDispatchError>(),
            Some(CellDispatchError::Invalid("invocation limits"))
        )),
        "unexpected startup refusal: {error:#}"
    );
    managed_fixture::verify_failed_startup_joined(&error)?;
    domain.shutdown().await;
    Ok(())
}

pub async fn refuse_resource_ownership() -> Result<()> {
    for (classes, expected) in [
        (
            vec!["Counter", cellule::deploy::EVENT_STREAM_CLASS],
            "event service namespace is missing",
        ),
        (
            vec![
                "Counter",
                cellule::deploy::EVENT_STREAM_CLASS,
                cellule::deploy::EVENT_CATALOG_CLASS,
                cellule::deploy::EVENT_CATALOG_CLASS,
            ],
            "event service namespace is ambiguous",
        ),
    ] {
        let (application, declared) = application()?;
        let mut fixture = Fixture::with_namespaces(
            false,
            &classes,
            application,
            Arc::new(catalog_fault::Store::default()),
        )
        .await?;
        fixture.configuration = Some(declared);
        fixture.event_streams = vec![definition()];
        fixture.max_input_bytes = 384 << 10;
        // Before ownership validation, each namespace reserves its 1-MiB
        // invocation bank, 1 MiB of binding proof and target-route banks, and
        // its route and directory caches. With default directory caches, four
        // namespaces reserve over 25 MiB against the fixture's 16-MiB node
        // bank. Bound each directory cache to 1 MiB, about 13 MiB in all;
        // keep invocation banks and operation deadlines.
        fixture.directory_cache_bytes = Some(1 << 20);
        fixture.cell_limits.events.max_event_bytes = 2048;
        fixture.cell_limits.events.max_batch_bytes = 4096;
        fixture.cell_limits.events.max_outbox_bytes = 64 << 10;
        fixture.effects = Some(RaftEffectOptions {
            callback_timeout_ms: 5000,
            ..Default::default()
        });
        let domain = fixture.domain.clone();
        let result = Box::pin(ManagedCluster::start_with_applications(
            fixture,
            &[],
            ArchiveSetup::Initialized,
            false,
            None,
            FirstGroupSetup::Normal,
        ))
        .await;
        let error = match result {
            Err(error) => error,
            Ok(mut cluster) => {
                for node in std::mem::take(&mut cluster.nodes) {
                    node.cancel().await?;
                }
                anyhow::bail!("missing or ambiguous EventStream owner admitted startup");
            }
        };
        ensure!(
            error
                .chain()
                .any(|cause| matches!(cause.downcast_ref::<CellDispatchError>(),
            Some(CellDispatchError::Invalid(reason)) if *reason == expected)),
            "unexpected resource ownership refusal: {error:#}"
        );
        managed_fixture::verify_failed_startup_joined(&error)?;
        domain.shutdown().await;
    }
    Ok(())
}
