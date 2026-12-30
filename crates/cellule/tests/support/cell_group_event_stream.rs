// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Public publication, leased delivery and source/inbox recovery on shared RF3.

use super::*;
use cellule::raft::hosting::{RaftCellsOperator, RaftPerformanceSnapshot};

#[path = "cell_group_event_ack_recovery.rs"]
mod ack_recovery;
#[path = "cell_group_event_activation.rs"]
mod activation;
#[path = "cell_group_event_stream_retention.rs"]
mod retention;

pub async fn qualify_ack_recovery(real: bool, minimum: Durability) -> Result<()> {
    Box::pin(ack_recovery::qualify(real, minimum)).await
}
pub use activation::qualify as qualify_retained_metadata;
use cellule::raft::verification::cell_groups::{dispatch_fault, DispatchFault};
use cellule::sdk::event_stream::{self as events, BatchOptions, Event, Stream};
use cellule::sdk::OutboxOptions;
pub use retention::qualify as qualify_retention;
use serde::Serialize;

const SCRIPT: &str = "quorum-event-stream";

#[derive(Serialize)]
struct Order {
    id: String,
    value: String,
}

impl Event for Order {
    const FAMILY: &'static str = "orders";
    const VERSION: u32 = 1;

    fn key(&self) -> &str {
        &self.id
    }
}

fn binding() -> events::Binding {
    events::Binding {
        environment: "ORDERS".into(),
        resource: events::Resource {
            tenant: "tenant".into(),
            application: SCRIPT.into(),
            id: "01010101010101010101010101010101".into(),
            name: "orders".into(),
            family: Order::FAMILY.into(),
        },
        principal: SCRIPT.into(),
        grant: "orders-owner".into(),
        publish: true,
        read: true,
        subscriptions: vec!["fulfillment".into()],
        administer: true,
    }
}

fn definition() -> events::Definition {
    events::Definition {
        resource: binding().resource,
        revision: 1,
        retention: events::Retention::Required,
        max_bytes: 1024 * 1024,
        max_records: 1000,
        max_age_ms: 3_600_000,
        grants: vec![events::Grant::from_binding(&binding())],
        subscriptions: vec![events::SubscriptionDefinition {
            name: "fulfillment".into(),
            start: events::Start::Earliest,
            required: true,
        }],
    }
}

pub fn registration() -> Result<()> {
    let owner = Registry::new(|_, _| Box::pin(async { Ok(Output::Done) }))
        .raft_event_stream(definition())?;
    let mut declared = configuration::options(SCRIPT);
    declared.do_classes = vec![
        cellule::deploy::EVENT_STREAM_CLASS.into(),
        cellule::deploy::EVENT_CATALOG_CLASS.into(),
    ];
    owner.validate_configuration(&declared)?;
    for name in &declared.do_classes {
        owner.resolve_raft_class(name)?;
    }
    ensure!(owner.raft_event_stream(definition()).is_err());
    let (_, valid) = application()?;
    let (named, named_options) = application_with_selector(true)?;
    named.validate_configuration(&named_options)?;
    ensure!(
        named.validate_configuration(&valid).is_err(),
        "admitted a changed binding after registration"
    );

    for fault in ["principal", "duplicate"] {
        let (candidate, _) = application_with_selector(false)?;
        let mut invalid = valid.clone();
        match fault {
            "principal" => invalid.stream_bindings[0].principal = "other-application".into(),
            "duplicate" => invalid
                .stream_bindings
                .push(invalid.stream_bindings[0].clone()),
            _ => unreachable!(),
        }
        ensure!(
            candidate.validate_configuration(&invalid).is_err(),
            "admitted {fault}"
        );
    }
    let mut replacement = definition();
    replacement.resource.id = "02020202020202020202020202020202".into();
    let original = definition();
    let registry = || Registry::new(|_, _| Box::pin(async { Ok(Output::Done) }));
    let legacy = registry().raft_event_stream(original.clone())?;
    let compatible = || {
        registry()
            .raft_event_stream(original.clone())?
            .raft_event_stream_successor(&original.resource, replacement.clone())
    };
    let mut launch = configuration::deployment(declared);
    legacy.validate_deployment(&launch)?;
    let initial = compatible()?;
    initial.validate_deployment(&launch)?;
    launch.event_streams = vec![replacement.clone()];
    let successor = compatible()?;
    successor.validate_deployment(&launch)?;
    for name in &launch.options.do_classes {
        let schema = initial.resolve_raft_class(name)?.schema_digest();
        ensure!(successor.resolve_raft_class(name)?.schema_digest() == schema);
        ensure!(legacy.resolve_raft_class(name)?.schema_digest() != schema);
    }
    ensure!(legacy.validate_deployment(&launch).is_err());
    launch.event_streams[0].max_bytes += 1;
    ensure!(compatible()?.validate_deployment(&launch).is_err());
    launch.event_streams = vec![original, replacement];
    ensure!(successor.validate_deployment(&launch).is_err());
    Ok(())
}

struct Caller(Stream<Order>, Option<Arc<ack_recovery::AckCut>>);

impl Cell for Caller {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc { method, args } = invocation else {
                anyhow::bail!("framework work entered application code")
            };
            let RpcData::Json(args) = args else {
                anyhow::bail!("JSON required")
            };
            let args: serde_json::Value = serde_json::from_str(&args)?;
            let storage = context.storage()?;
            let value = match method.as_str() {
                "Publish" | "PublishS3" | "Rollback" | "Oversized" => {
                    let old = storage
                        .get_json("business")?
                        .and_then(|v| v.as_u64())
                        .unwrap_or(0);
                    let result: Result<()> = storage.tx(|tx| {
                        tx.put_json("business", &json!(old + 1))?;
                        tx.emit(
                            &self.0,
                            Order {
                                id: format!("order-{old}"),
                                value: if method == "Oversized" {
                                    "x".repeat(20 * 1024)
                                } else {
                                    args.as_str().context("event value")?.into()
                                },
                            },
                        )?;
                        ensure!(
                            tx.storage().sql("SELECT random()", &[]).is_err(),
                            "event emission replaced the command authorizer"
                        );
                        if method == "Rollback" {
                            anyhow::bail!("rollback event and business state")
                        }
                        Ok(())
                    });
                    if method == "Publish" || method == "PublishS3" {
                        result?;
                    } else {
                        let error = result.err().context("expected emission refusal")?;
                        if method == "Oversized" {
                            ensure!(
                                error
                                    .downcast_ref::<events::DeliveryError>()
                                    .is_some_and(|e| e.code == events::ErrorCode::PayloadTooLarge),
                                "{error:#}"
                            );
                        }
                        ensure!(
                            storage
                                .get_json("business")?
                                .and_then(|v| v.as_u64())
                                .unwrap_or(0)
                                == old
                        );
                    }
                    json!(storage.get_json("business")?)
                }
                "Inspect" => json!(storage.outbox(&OutboxOptions::default())?),
                "Effects" => json!(storage.get_json("effects")?),
                "Read" => {
                    let page = self
                        .0
                        .read(&context, None, events::ReadOptions::default())
                        .await
                        .inspect_err(|error| {
                            // Capture the original failure before private execution
                            // converts its typed refusal into a command result.
                            eprintln!(
                                "EventStream read failure cell={:?}: {error:?}",
                                context.identity().map(|identity| &identity.scope)
                            );
                        })?;
                    json!(page
                        .records
                        .iter()
                        .map(|record| &record.event)
                        .collect::<Vec<_>>())
                }
                "RetentionPage" => retention::read_page(&self.0, &context, &args).await?,
                "RecoveryReady" => {
                    let mut clear = false;
                    let attempted: Result<()> = storage.transaction_sync(|tx| {
                        tx.delete_all()?;
                        clear = true;
                        anyhow::bail!("rollback business and framework recovery probe")
                    });
                    ensure!(attempted.is_err());
                    json!(clear)
                }
                "Consume" | "HoldAck" => {
                    if method == "HoldAck" {
                        self.1
                            .as_ref()
                            .context("Ack cut observer")?
                            .calls
                            .fetch_add(1, Ordering::AcqRel);
                    }
                    let subscription = self.0.subscription("fulfillment")?;
                    let mut options = BatchOptions {
                        wait_ms: 0,
                        ..Default::default()
                    };
                    if let Some(limit) = args.get("max_records") {
                        options.max_records = serde_json::from_value(limit.clone())?;
                    }
                    let Some(batch) = subscription
                        .next_with_id(
                            &context,
                            args["fetch"].as_str().context("fetch id")?,
                            options,
                        )
                        .await?
                    else {
                        return Ok(Output::Rpc(RpcData::Json("null".into())));
                    };
                    storage.tx(|tx| {
                        for record in &batch.records {
                            if tx.inbox("fulfillment")?.accept(record)? {
                                let count = tx
                                    .get_json("effects")?
                                    .and_then(|v| v.as_u64())
                                    .unwrap_or(0);
                                tx.put_json("effects", &json!(count + 1))?;
                            }
                        }
                        Ok(())
                    })?;
                    // No acknowledgement can precede local Quorum/S3 proof.
                    storage.sync().await?;
                    let receipt = batch.receipt().encode()?;
                    if args["ack"].as_bool() == Some(true) {
                        let outcome = batch.ack(&context).await?;
                        if method == "HoldAck" {
                            ensure!(outcome == events::Acknowledgment::Acknowledged);
                            let cut = self.1.as_ref().context("Ack cut observer")?;
                            *cut.receipt.lock().unwrap() = Some(receipt.clone());
                            cut.committed.notify_one();
                            // Lose only the parent response, after the actual
                            // child Ack satisfied its independent durability.
                            return std::future::pending().await;
                        }
                    }
                    json!({
                        "receipt": receipt,
                        "expires_ms": batch.expires_at_ms,
                        "effects": storage.get_json("effects")?,
                        "records": batch.records.iter().map(|record| &record.event).collect::<Vec<_>>(),
                        "encoded": batch.records.iter().map(|record| hex::encode(record.encoded())).collect::<Vec<_>>(),
                    })
                }
                "Ack" => {
                    let receipt = events::Receipt::decode(args.as_str().context("receipt")?)?;
                    match self
                        .0
                        .subscription("fulfillment")?
                        .ack(&context, &receipt)
                        .await
                    {
                        Ok(outcome) => json!(format!("{outcome:?}")),
                        Err(error) => {
                            let Some(delivery) = error.downcast_ref::<events::DeliveryError>()
                            else {
                                return Err(error);
                            };
                            match delivery.code {
                                events::ErrorCode::LeaseExpired
                                | events::ErrorCode::StaleReceipt
                                | events::ErrorCode::SubscriptionReset
                                | events::ErrorCode::DestinationDeleted => {
                                    json!(delivery.code.as_str())
                                }
                                _ => return Err(error),
                            }
                        }
                    }
                }
                "Extend" => {
                    let receipt =
                        events::Receipt::decode(args["receipt"].as_str().context("receipt")?)?;
                    json!(
                        self.0
                            .subscription("fulfillment")?
                            .extend_until(
                                &context,
                                &receipt,
                                args["expires"].as_i64().context("expiry")?
                            )
                            .await?
                    )
                }
                "Retry" => {
                    let receipt = events::Receipt::decode(args.as_str().context("receipt")?)?;
                    self.0
                        .subscription("fulfillment")?
                        .retry(&context, &receipt, 0)
                        .await?;
                    json!(true)
                }
                "Change" => {
                    let change: events::Change = serde_json::from_value(args)?;
                    json!(
                        self.0
                            .subscription("fulfillment")?
                            .change(&context, &change)
                            .await?
                    )
                }
                "Status" => json!(self.0.subscription("fulfillment")?.status(&context).await?),
                "PruneInbox" => json!(storage.inbox("fulfillment")?.prune_before(i64::MAX, 1)?),
                "RetentionConfigure" => {
                    let definition = serde_json::from_value(args["definition"].clone())?;
                    let operation = args["operation"]
                        .as_str()
                        .context("configuration operation")?;
                    match self.0.configure(&context, &definition, operation).await {
                        Ok(status) => json!(status),
                        Err(error)
                            if error.downcast_ref::<events::DeliveryError>().is_some_and(
                                |failure| failure.code == events::ErrorCode::DestinationDeleted,
                            ) =>
                        {
                            json!({"error":"DestinationDeleted"})
                        }
                        Err(error) => return Err(error),
                    }
                }
                "Retire" | "RetirementStatus" => {
                    let status = if method == "Retire" {
                        self.0
                            .retire(&context, &serde_json::from_value(args)?)
                            .await
                    } else {
                        self.0
                            .retirement_status(
                                &context,
                                args.as_str().context("retirement operation")?,
                            )
                            .await
                    };
                    match status {
                        Ok(status) => serde_json::to_value(status)?,
                        Err(error) => {
                            let Some(delivery) = error.downcast_ref::<events::DeliveryError>()
                            else {
                                return Err(error);
                            };
                            match delivery.code {
                                events::ErrorCode::PendingDelivery
                                | events::ErrorCode::OperationUnknown
                                | events::ErrorCode::ConfigConflict => {
                                    json!({"error":delivery.code.as_str()})
                                }
                                _ => return Err(error),
                            }
                        }
                    }
                }
                "Configuration" => json!(self.0.configuration_status(&context).await?),
                "Seal" => {
                    json!(storage.tx(|tx| tx.seal(&self.0, args.as_str().context("operation")?))?)
                }
                "Untrusted" => {
                    let scope = cellule_native::cell_id::for_name(
                        "cells:v1:event-stream:__EventStream",
                        &serde_json::to_string(&(
                            binding().resource.tenant,
                            binding().resource.application,
                            binding().resource.id,
                            0u32,
                        ))?,
                    );
                    let scope = format!(
                        "{}:{}",
                        cellule::deploy::EVENT_STREAM_CLASS,
                        cellule_native::cell_id::encode_hex(&scope)
                    );
                    json!(context
                        .rpc_cell(
                            scope,
                            None,
                            "__streamAppend".into(),
                            RpcData::Json("[{\"authority\":{\"principal\":\"forged\"}}]".into())
                        )
                        .await
                        .is_err())
                }
                _ => anyhow::bail!("unknown stream test operation"),
            };
            Ok(Output::Rpc(RpcData::Json(value.to_string())))
        })
    }
}

fn application() -> Result<(Arc<Registry>, cellule::engine_api::WorkerConfigOptions)> {
    let (app, options) = application_with_selector(false)?;
    app.validate_configuration(&options)?;
    Ok((app, options))
}

fn application_with_selector(
    named: bool,
) -> Result<(Arc<Registry>, cellule::engine_api::WorkerConfigOptions)> {
    application_for_selector(named, None, None, None)
}

fn application_with_ack_cut(
    cut: Option<Arc<ack_recovery::AckCut>>,
) -> Result<(Arc<Registry>, cellule::engine_api::WorkerConfigOptions)> {
    let (app, options) = application_for_selector(false, cut, None, None)?;
    // Configuration validation installs the compiled stream/catalog classes,
    // exactly as in the ordinary application fixture, before resolving them.
    app.validate_configuration(&options)?;
    Ok((app, options))
}

fn application_for_selector(
    named: bool,
    cut: Option<Arc<ack_recovery::AckCut>>,
    retained_definition: Option<events::Definition>,
    successor: Option<events::Definition>,
) -> Result<(Arc<Registry>, cellule::engine_api::WorkerConfigOptions)> {
    let mut class =
        RaftClass::new("Counter", 1, [171; 32])?.initializer([172; 32], |_, _| Ok(()))?;
    for (index, name) in [
        "Publish",
        "PublishS3",
        "Rollback",
        "Oversized",
        "Inspect",
        "Read",
        "Consume",
        "Ack",
        "Status",
        "Configuration",
        "Seal",
        "Untrusted",
        "Extend",
        "Retry",
        "Change",
        "Effects",
        "PruneInbox",
    ]
    .into_iter()
    .enumerate()
    {
        class = class.json_cell_rpc(name, [u8::try_from(index + 173)?; 32])?;
    }
    if retained_definition.is_some() {
        class = class
            .json_cell_rpc("RetentionPage", [231; 32])?
            .json_cell_rpc("RetentionConfigure", [232; 32])?
            .json_cell_rpc("Retire", [236; 32])?
            .json_cell_rpc("RetirementStatus", [237; 32])?;
    }
    if cut.is_some() {
        class = class
            .json_cell_rpc("HoldAck", [229; 32])?
            .json_cell_rpc("RecoveryReady", [230; 32])?;
    }
    let primary = retained_definition.unwrap_or_else(definition);
    let registry = Registry::new(|context, invocation| {
        Box::pin(async move {
            let Invocation::Fetch(request) = invocation else {
                anyhow::bail!("HTTP required")
            };
            ensure!(context.identity().is_none());
            let result: Result<serde_json::Value> = async {
                let stream = context.stream::<Order>("ORDERS")?;
                match request.url.rsplit('/').next().context("HTTP operation")? {
                    "Read" => Ok(json!(stream
                        .read(&context, None, events::ReadOptions::default())
                        .await?
                        .records
                        .iter()
                        .map(|record| &record.event)
                        .collect::<Vec<_>>())),
                    "Empty" => Ok(json!(stream
                        .subscription("fulfillment")?
                        .next(
                            &context,
                            BatchOptions {
                                wait_ms: 200,
                                ..Default::default()
                            },
                        )
                        .await?
                        .is_none())),
                    _ => anyhow::bail!("unknown HTTP stream operation"),
                }
            }
            .await;
            let (status, body) = match result {
                Ok(value) => (200, value.to_string().into_bytes()),
                Err(error) => (503, format!("{error:#}").into_bytes()),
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
    .raft_event_stream(primary.clone())?;
    let registry = if let Some(successor) = successor {
        registry.raft_event_stream_successor(&primary.resource, successor)?
    } else {
        registry
    };
    let app = Arc::new(registry.raft_cell(class, move |context, _| {
        Ok(Arc::new(Caller(context.stream("ORDERS")?, cut.clone())))
    })?);
    let mut options = configuration::options(SCRIPT);
    options.do_classes = vec!["Counter".into()];
    options.stream_bindings = vec![binding().into()];
    if named {
        options.stream_bindings[0].resource.id = None;
    }
    Ok((app, options))
}

async fn call(
    cluster: &ManagedCluster,
    history: &CellHistory,
    sequence: &mut std::collections::BTreeMap<String, u64>,
    method: &str,
    input: serde_json::Value,
) -> Result<CommandReceipt> {
    Ok(call_options(cluster, history, sequence, method, input)
        .await?
        .0)
}

async fn seal_source(
    cluster: &ManagedCluster,
    history: &CellHistory,
    sequence: &mut std::collections::BTreeMap<String, u64>,
    operation: &str,
) -> Result<()> {
    call(cluster, history, sequence, "Seal", json!(operation)).await?;
    cellule::asyncrt::timeout(Duration::from_secs(20), async {
        loop {
            let observed = call(cluster, history, sequence, "Inspect", json!(null)).await?;
            let state: serde_json::Value = serde_json::from_slice(&observed.result)?;
            if state["lanes"][0]["seal_state"] == "accepted" {
                return Ok::<_, anyhow::Error>(());
            }
            cellule::asyncrt::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .context("terminal seal delivery deadline")?
}

async fn call_options(
    cluster: &ManagedCluster,
    history: &CellHistory,
    sequence: &mut std::collections::BTreeMap<String, u64>,
    method: &str,
    input: serde_json::Value,
) -> Result<(CommandReceipt, CommandOptions)> {
    let readonly = matches!(
        method,
        "Configuration"
            | "Read"
            | "RetentionPage"
            | "Inspect"
            | "Effects"
            | "Status"
            | "RetirementStatus"
    );
    let consumer = method == "Consume"
        && input["ack"].as_bool() == Some(false)
        && input["fetch"].as_str().is_some();
    let recovery_deadline = cellule::asyncrt::mono_ms().saturating_add(20_000);
    loop {
        let node = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
        let cell = cluster.hosts[node].cell(history.clone())?;
        let next = sequence
            .entry(history.cell.as_str().to_owned())
            .or_insert(1);
        let id = CommandId::new(ClientId::new([190; 16])?, *next)?;
        *next += 1;
        let mut options =
            CommandOptions::new(id, u64::try_from(cellule::asyncrt::wall_ms())? + 600_000);
        if method == "PublishS3" || method == "Consume" {
            options.durability = Durability::S3;
        }
        let contract = cell.contract(method)?;
        let encoded = serde_json::to_vec(&input)?;
        let deadline =
            cellule::asyncrt::mono_ms().saturating_add(u64::try_from(options.timeout.as_millis())?);
        let before = cluster
            .hosts
            .iter()
            .map(|host| RaftCellsOperator::new(host).performance())
            .collect::<Vec<_>>();
        eprintln!(
            "EventStream command start cell={} method={method} sequence={} at_ms={}",
            history.cell.as_str(),
            id.sequence(),
            cellule::asyncrt::mono_ms()
        );
        let mut response = cell
            .command(&contract, encoded.clone(), options.clone())
            .await;
        eprintln!(
            "EventStream command response cell={} method={method} sequence={} ok={} at_ms={}",
            history.cell.as_str(),
            id.sequence(),
            response.is_ok(),
            cellule::asyncrt::mono_ms()
        );
        if response.is_err() || cellule::asyncrt::mono_ms().saturating_add(2000) >= deadline {
            report_progress(cluster, &before, method);
        }
        loop {
            let refused = response.as_ref().err().is_some_and(|error| {
                !error.ambiguous
                    && matches!(
                        dispatch_fault(error.cause.as_ref()),
                        Some(DispatchFault::Runtime(RuntimeError::Overloaded))
                    )
            });
            if !refused {
                break;
            }
            // No command entered. Keep its complete identity and consume only
            // its original execution/admission deadline.
            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
            let Some(remaining) = deadline
                .checked_sub(cellule::asyncrt::mono_ms())
                .filter(|remaining| *remaining != 0)
            else {
                break;
            };
            let mut attempt = options.clone();
            attempt.timeout = Duration::from_millis(remaining);
            response = cell.command(&contract, encoded.clone(), attempt).await;
        }
        let response = match response {
            Err(error) if error.ambiguous => {
                // A waiter deadline is not a non-commit proof. Resolve only the
                // original command; receipt lookup cannot execute application SQL.
                let observed = cell
                    .receipt(
                        CellReceiptRequest {
                            id,
                            contract,
                            input: encoded,
                            durability: options.durability,
                        },
                        TIMEOUT,
                    )
                    .await;
                if let Ok(observed) = observed {
                    if let Some(stored) = observed.receipt() {
                        ensure!(
                            observed.command() == id
                                && stored.command() == id
                                && observed.durability() >= options.durability
                                && observed.durability() >= stored.minimum_durability()
                                && observed.observation().version.history == *history,
                            "receipt recovery lost identity or durability"
                        );
                        eprintln!("EventStream receipt-only recovery: {method} {} sequence={} durability={:?}", history.cell.as_str(), id.sequence(), observed.durability());
                        return Ok((
                            CommandReceipt {
                                id,
                                result: stored.result().to_vec(),
                                version: observed.observation().version.clone(),
                                witness: observed.observation().witness,
                                version_token: observed.token().clone(),
                                durability: observed.durability(),
                            },
                            options,
                        ));
                    }
                }
                if (readonly || consumer)
                    && matches!(
                        dispatch_fault(error.cause.as_ref()),
                        Some(DispatchFault::Runtime(RuntimeError::DeadlineExceeded))
                    )
                    && cellule::asyncrt::mono_ms() < recovery_deadline
                {
                    // Replace observations or replay this consumer's fixed fetch
                    // through its transactional inbox. Publication and admin
                    // mutations never take this path.
                    eprintln!(
                        "EventStream observation/fixed-fetch recovery: {method} {} sequence={}",
                        history.cell.as_str(),
                        id.sequence()
                    );
                    cellule::asyncrt::sleep(Duration::from_millis(100)).await;
                    continue;
                }
                Err(error)
            }
            response => response,
        };
        return Ok((
            response.with_context(|| {
                format!(
                    "{method} for {}; admission: {:?}",
                    history.cell.as_str(),
                    cluster
                        .hosts
                        .iter()
                        .map(|host| RaftCellsOperator::new(host).resource_usage())
                        .collect::<Vec<_>>()
                )
            })?,
            options,
        ));
    }
}

fn report_progress(cluster: &ManagedCluster, before: &[RaftPerformanceSnapshot], method: &str) {
    for (node, (before, host)) in before.iter().zip(&cluster.hosts).enumerate() {
        let after = RaftCellsOperator::new(host).performance();
        let operations = before.operations.iter().zip(&after.operations)
            .filter(|(a, b)| a.started != b.started || a.sum_us != b.sum_us)
            .map(|(a, b)| json!({"name":b.name,"started":b.started.checked_sub(a.started),
                "succeeded":b.succeeded.checked_sub(a.succeeded),"failed":b.failed.checked_sub(a.failed),
                "abandoned":b.abandoned.checked_sub(a.abandoned),"sum_us":b.sum_us.checked_sub(a.sum_us)}))
            .collect::<Vec<_>>();
        eprintln!(
            "EventStream progress {}",
            json!({"node":node,"method":method,
            "same_source":before.source==after.source,"available":before.available && after.available,
            "saturated":before.saturated || after.saturated,"operations":operations})
        );
    }
}

async fn replay_after_pruning(
    cluster: &ManagedCluster,
    sink: &CellHistory,
    sequence: &mut std::collections::BTreeMap<String, u64>,
    identity: events::SubscriptionIdentity,
    first: &serde_json::Value,
) -> Result<()> {
    let pruned = call(cluster, sink, sequence, "PruneInbox", json!(null)).await?;
    ensure!(
        serde_json::from_slice::<usize>(&pruned.result)? == 1,
        "bounded pruning did not remove exactly one inbox receipt"
    );

    let reset = events::Change {
        operation: "08080808080808080808080808080808".into(),
        expected: identity.clone(),
        action: events::ChangeAction::Reset {
            cursor: events::Cursor {
                resource: identity.resource.clone(),
                partition: 0,
                next: 1,
            },
        },
        reason: "replay after pruning one inbox receipt".into(),
    };
    let reset = call(cluster, sink, sequence, "Change", json!(reset)).await?;
    let reset: events::LifecycleReceipt = serde_json::from_slice(&reset.result)?;
    ensure!(reset.checkpoint == 0 && reset.current.generation != identity.generation);
    let fresh = call(
        cluster,
        sink,
        sequence,
        "Consume",
        json!({"fetch":"09090909090909090909090909090909","ack":false,"max_records":1}),
    )
    .await?;
    let fresh: serde_json::Value = serde_json::from_slice(&fresh.result)?;
    let original = first["encoded"]
        .as_array()
        .filter(|records| records.len() == 2)
        .context("two original event records")?;
    ensure!(
        fresh["encoded"] == json!([original[0]]) && fresh["receipt"] != first["receipt"],
        "reset did not replay the first original record"
    );
    let stale = call(cluster, sink, sequence, "Ack", first["receipt"].clone()).await?;
    ensure!(
        serde_json::from_slice::<String>(&stale.result)? == "SubscriptionReset",
        "the old generation could settle a replayed delivery"
    );
    let current = call(cluster, sink, sequence, "Status", json!(null)).await?;
    let current: events::SubscriptionStatus = serde_json::from_slice(&current.result)?;
    ensure!(
        current.identity == reset.current
            && current.checkpoint == 0
            && current.lease.is_some_and(|lease| {
                lease.first == 1
                    && lease.last == 1
                    && Some(lease.expires_ms) == fresh["expires_ms"].as_i64()
            }),
        "a stale acknowledgment changed the new generation's checkpoint or lease"
    );
    let acknowledged = call(cluster, sink, sequence, "Ack", fresh["receipt"].clone()).await?;
    ensure!(serde_json::from_slice::<String>(&acknowledged.result)? == "Acknowledged");
    let replay = call(cluster, sink, sequence, "Ack", fresh["receipt"].clone()).await?;
    ensure!(serde_json::from_slice::<String>(&replay.result)? == "AlreadyAcknowledged");

    let next = call(
        cluster,
        sink,
        sequence,
        "Consume",
        json!({"fetch":"0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a0a","ack":false,"max_records":1}),
    )
    .await?;
    let next: serde_json::Value = serde_json::from_slice(&next.result)?;
    ensure!(
        next["encoded"] == json!([original[1]])
            && next["receipt"] != fresh["receipt"]
            && next["effects"] == 3,
        "reset must replay the second original record and repeat exactly one pruned inbox effect"
    );
    let acknowledged = call(cluster, sink, sequence, "Ack", next["receipt"].clone()).await?;
    ensure!(serde_json::from_slice::<String>(&acknowledged.result)? == "Acknowledged");

    // The latest acknowledgment replaces the exact replay receipt while
    // keeping the high-water mark that makes the earlier receipt obsolete.
    for (receipt, expected) in [
        (&fresh["receipt"], "Obsolete"),
        (&next["receipt"], "AlreadyAcknowledged"),
    ] {
        let replay = call(cluster, sink, sequence, "Ack", receipt.clone()).await?;
        ensure!(serde_json::from_slice::<String>(&replay.result)? == expected);
    }
    let current = call(cluster, sink, sequence, "Status", json!(null)).await?;
    let current: events::SubscriptionStatus = serde_json::from_slice(&current.result)?;
    ensure!(
        current.identity == reset.current && current.checkpoint == 2 && current.lease.is_none(),
        "acknowledgment receipt rollover changed the settled checkpoint or left a lease"
    );
    let effects = call(cluster, sink, sequence, "Effects", json!(null)).await?;
    ensure!(
        serde_json::from_slice::<usize>(&effects.result)? == 3,
        "replaying an acknowledgment changed committed inbox effects"
    );
    Ok(())
}

pub async fn qualify(real_rustfs: bool, external: bool) -> Result<()> {
    qualify_profiles(real_rustfs, external, false).await
}

pub async fn trace_cold_s3_activation() -> Result<()> {
    qualify_profiles(true, false, true).await
}

async fn qualify_profiles(real_rustfs: bool, external: bool, cold_only: bool) -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("cellule::raft::sql_ingress=debug,cellule::raft::enrollment=debug,cellule::raft::execution_readiness=debug,cellule::raft::binding=debug,cellule::raft::checkpoint=debug,cellule::raft::resource_read=debug,cellule::raft::sql_publish=trace,cellule::raft::cell_reconciliation=trace,cellule::raft::group_archive=debug")
        .try_init();
    let image_profiles: &[bool] = if cold_only { &[false] } else { &[false, true] };
    for &rooted in image_profiles {
        eprintln!("EventStream RustFS={real_rustfs} extents={rooted} Axum={external}: START");
        let store = Arc::new(if real_rustfs {
            catalog_fault::Store::around(rustfs::store(
                if external {
                    "event-stream-axum"
                } else {
                    "event-stream"
                },
                rooted,
            )?)
        } else {
            catalog_fault::Store::default()
        });
        let (app, options) = application()?;
        let definitions = [
            "Counter",
            cellule::deploy::EVENT_STREAM_CLASS,
            cellule::deploy::EVENT_CATALOG_CLASS,
        ]
        .into_iter()
        .map(|name| {
            Ok((
                app.resolve_raft_class(name)?,
                if name == "Counter" {
                    Durability::Quorum
                } else {
                    Durability::S3
                },
            ))
        })
        .collect::<Result<Vec<_>>>()?;
        let mut fixture =
            Fixture::with_definition_policies(rooted, definitions, app, store.clone()).await?;
        fixture.configuration = Some(options);
        let http = external.then(|| Arc::new(managed_fixture::http::Owner::default()));
        fixture.external_http = http.clone();
        // The producer, broker and catalog share a 16-MiB namespace bank.
        // Reserve space for binding recovery alongside their directory caches.
        fixture.directory_cache_bytes = Some(3 << 20);
        fixture.sql_workers = 1;
        fixture.max_input_bytes = 16 * 1024;
        fixture.directory_cache_bytes = Some(2 << 20);
        fixture.effects = Some(RaftEffectOptions {
            callback_timeout_ms: 5000,
            ..Default::default()
        });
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
                named_service::activate_at(&cluster, "stream-archive", 0).await?;
                named_service::activate_at(&cluster, "catalog-archive", 1).await?;
                let node_count = if cold_only { 1 } else { cluster.nodes.len() };
                for (index, node) in cluster.nodes.iter().take(node_count).enumerate() {
                    let before = cluster.hosts.iter().map(|host| RaftCellsOperator::new(host).performance()).collect::<Vec<_>>();
                    eprintln!("EventStream activation node={index}: START at_ms={}", cellule::asyncrt::mono_ms());
                    let activated = node.activate_event_resources().await;
                    eprintln!("EventStream activation node={index}: ok={} at_ms={}", activated.is_ok(), cellule::asyncrt::mono_ms());
                    report_progress(&cluster, &before, "activation");
                    activated.with_context(|| format!("initial explicit event activation node={index}"))?;
                }
                if cold_only {
                    return Ok(());
                }
                let source = CellHistory {
                    cluster: cluster.history.cluster,
                    namespace: cluster.history.namespace,
                    cell: CellId::new("Counter:event-source")?,
                    incarnation: IncarnationId::new([191; 16])?,
                };
                let sink = CellHistory {
                    cell: CellId::new("Counter:event-sink")?,
                    incarnation: IncarnationId::new([192; 16])?,
                    ..source.clone()
                };
                for (index, history) in [&source, &sink].into_iter().enumerate() {
                    let node = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
                    cluster.hosts[node]
                        .cell(history.clone())?
                        .enroll(
                            CellEnrollmentRequest {
                                creation: ProposalId::new([193 + index as u8; 16])?,
                                durability: Durability::Quorum,
                            },
                            TIMEOUT,
                        )
                        .await?;
                }
                let mut sequence = std::collections::BTreeMap::new();
                let mut configuration = serde_json::Value::Null;
                cellule::asyncrt::timeout(Duration::from_secs(20), async {
                    loop {
                        let configured = call(
                            &cluster,
                            &source,
                            &mut sequence,
                            "Configuration",
                            json!(null),
                        )
                        .await?;
                        let configured: serde_json::Value =
                            serde_json::from_slice(&configured.result)?;
                        configuration = configured.clone();
                        if configured["state"] == "active" {
                            return Ok::<_, anyhow::Error>(());
                        }
                        cellule::asyncrt::sleep(Duration::from_millis(100)).await;
                    }
                })
                .await
                .with_context(|| {
                    format!("autonomous catalog provisioning deadline: {configuration}; admission: {:?}", cluster.hosts.iter().map(|host| RaftCellsOperator::new(host).resource_usage()).collect::<Vec<_>>())
                })??;
                call(
                    &cluster,
                    &source,
                    &mut sequence,
                    "Rollback",
                    json!("uncommitted"),
                )
                .await?;
                call(&cluster, &source, &mut sequence, "Oversized", json!(null)).await?;
                let before = call(&cluster, &source, &mut sequence, "Inspect", json!(null)).await?;
                ensure!(
                    serde_json::from_slice::<serde_json::Value>(&before.result)?["pending_rows"]
                        == "0"
                );
                let refused =
                    call(&cluster, &sink, &mut sequence, "Untrusted", json!(null)).await?;
                ensure!(
                    serde_json::from_slice::<bool>(&refused.result)?,
                    "application arguments supplied event authority"
                );
                store
                    .deny_group_archive_writes
                    .store(true, Ordering::Release);
                let (published, publish_options) = call_options(
                    &cluster,
                    &source,
                    &mut sequence,
                    "Publish",
                    json!("committed"),
                )
                .await?;
                ensure!(serde_json::from_slice::<serde_json::Value>(&published.result)? == 1);
                cellule::asyncrt::timeout(Duration::from_secs(20), async {
                    while store.denied_group_archive_writes.load(Ordering::Acquire) == 0 {
                        cellule::asyncrt::sleep(Duration::from_millis(50)).await;
                    }
                })
                .await
                .context("archive refusal was not observed")?;
                let pending =
                    call(&cluster, &source, &mut sequence, "Inspect", json!(null)).await?;
                ensure!(
                    serde_json::from_slice::<serde_json::Value>(&pending.result)?["pending_rows"]
                        == "1",
                    "unproved destination settled the source"
                );
                // Retain the original source obligation across a complete node restart.
                Box::pin(named_service::restart_after_close(&mut cluster, || {
                    store
                        .deny_group_archive_writes
                        .store(false, Ordering::Release)
                }))
                .await?;
                for (index, node) in cluster.nodes.iter().enumerate() {
                    node.activate_event_resources().await.with_context(|| format!("outbox recovery event activation node={index}"))?;
                }
                let records = cellule::asyncrt::timeout(Duration::from_secs(20), async {
                    loop {
                        let observed =
                            call(&cluster, &sink, &mut sequence, "Read", json!(null)).await?;
                        let records: serde_json::Value = serde_json::from_slice(&observed.result)?;
                        if records.as_array().is_some_and(|r| r.len() == 1) {
                            return Ok::<_, anyhow::Error>(records);
                        }
                        cellule::asyncrt::sleep(Duration::from_millis(100)).await;
                    }
                })
                .await
                .context("autonomous event recovery deadline")??;
                ensure!(
                    records[0]["payload"]["value"] == "committed" && records[0]["sequence"] == "1"
                );
                call(
                    &cluster,
                    &sink,
                    &mut sequence,
                    "PublishS3",
                    json!("independent"),
                )
                .await?;
                cellule::asyncrt::timeout(Duration::from_secs(20), async {
                    loop {
                        let observed =
                            call(&cluster, &sink, &mut sequence, "Read", json!(null)).await?;
                        let records: serde_json::Value = serde_json::from_slice(&observed.result)?;
                        if records.as_array().is_some_and(|r| r.len() == 2) {
                            ensure!(
                                records[0]["lane"] != records[1]["lane"]
                                    && records[0]["sequence"] == "1"
                                    && records[1]["sequence"] == "1",
                                "logical sources share lane identity"
                            );
                            return Ok::<_, anyhow::Error>(());
                        }
                        cellule::asyncrt::sleep(Duration::from_millis(100)).await;
                    }
                })
                .await
                .context("S3 source delivery deadline")??;
                let public = reqwest::Client::builder()
                    .no_proxy()
                    .timeout(Duration::from_secs(10))
                    .build()?;
                let observed = public
                    .get(format!(
                        "http://{}/Read",
                        cluster.nodes[1].info().public_address
                    ))
                    .send()
                    .await?;
                let status = observed.status();
                let body = observed.text().await?;
                ensure!(status == 200, "public EventStream read: {status}: {body}");
                ensure!(serde_json::from_str::<Vec<serde_json::Value>>(&body)?.len() == 2);
                let first = call(
                    &cluster,
                    &sink,
                    &mut sequence,
                    "Consume",
                    json!({"fetch":"02020202020202020202020202020202","ack":false}),
                )
                .await?;
                let first: serde_json::Value = serde_json::from_slice(&first.result)?;
                ensure!(first["effects"] == 2);
                let duplicate = call(
                    &cluster,
                    &sink,
                    &mut sequence,
                    "Consume",
                    json!({"fetch":"02020202020202020202020202020202","ack":false}),
                )
                .await?;
                let duplicate: serde_json::Value = serde_json::from_slice(&duplicate.result)?;
                ensure!(
                    duplicate == first,
                    "leased replay changed receipt or repeated inbox effects"
                );
                let lease = call(&cluster, &sink, &mut sequence, "Status", json!(null)).await?;
                let lease: serde_json::Value = serde_json::from_slice(&lease.result)?;
                let expiry = lease["lease"]["expires_ms"]
                    .as_str()
                    .context("lease expiry")?
                    .parse::<i64>()?
                    + 1000;
                for _ in 0..2 {
                    let extended = call(
                        &cluster,
                        &sink,
                        &mut sequence,
                        "Extend",
                        json!({"receipt":first["receipt"],"expires":expiry}),
                    )
                    .await?;
                    ensure!(serde_json::from_slice::<i64>(&extended.result)? == expiry);
                }
                call(
                    &cluster,
                    &sink,
                    &mut sequence,
                    "Retry",
                    first["receipt"].clone(),
                )
                .await?;
                let redelivered = call(
                    &cluster,
                    &sink,
                    &mut sequence,
                    "Consume",
                    json!({"fetch":"04040404040404040404040404040404","ack":false}),
                )
                .await?;
                let redelivered: serde_json::Value = serde_json::from_slice(&redelivered.result)?;
                ensure!(
                    redelivered["effects"] == 2
                        && redelivered["records"] == first["records"]
                        && redelivered["receipt"] != first["receipt"],
                    "retry did not issue a new lease over deduplicated effects"
                );
                let mut first = redelivered;
                Box::pin(named_service::restart(&mut cluster)).await?;
                for (index, node) in cluster.nodes.iter().enumerate() {
                    node.activate_event_resources().await.with_context(|| format!("inbox recovery event activation node={index}"))?;
                }
                let effects = call(&cluster, &sink, &mut sequence, "Effects", json!(null)).await?;
                ensure!(
                    serde_json::from_slice::<u64>(&effects.result)? == 2,
                    "proved inbox effects did not survive retained restart"
                );
                let mut ack = call(
                    &cluster, &sink, &mut sequence, "Ack", first["receipt"].clone(),
                ).await?;
                if matches!(serde_json::from_slice::<String>(&ack.result)?.as_str(), "LeaseExpired" | "StaleReceipt") {
                    ensure!(cellule::asyncrt::wall_ms() >= first["expires_ms"].as_i64().context("original lease expiry")?,
                        "a live receipt became stale across restart");
                    let status = call(&cluster, &sink, &mut sequence, "Status", json!(null)).await?;
                    let status: serde_json::Value = serde_json::from_slice(&status.result)?;
                    ensure!(status["checkpoint"] == "0" && status["identity"] == lease["identity"],
                        "expired acknowledgement advanced the checkpoint or changed subscription identity");
                    let recovered = call(&cluster, &sink, &mut sequence, "Consume",
                        json!({"fetch":"07070707070707070707070707070707","ack":false})).await?;
                    let recovered: serde_json::Value = serde_json::from_slice(&recovered.result)?;
                    ensure!(recovered["effects"] == 2 && recovered["records"] == first["records"]
                        && recovered["receipt"] != first["receipt"],
                        "expired lease recovery repeated effects or changed records");
                    eprintln!("EventStream expired lease redelivered after retained restart");
                    first = recovered;
                    ack = call(&cluster, &sink, &mut sequence, "Ack", first["receipt"].clone()).await?;
                }
                ensure!(serde_json::from_slice::<String>(&ack.result)? == "Acknowledged");
                let replay = call(
                    &cluster,
                    &sink,
                    &mut sequence,
                    "Ack",
                    first["receipt"].clone(),
                )
                .await?;
                ensure!(serde_json::from_slice::<String>(&replay.result)? == "AlreadyAcknowledged");
                let status = call(&cluster, &sink, &mut sequence, "Status", json!(null)).await?;
                let subscription_status: serde_json::Value =
                    serde_json::from_slice(&status.result)?;
                ensure!(subscription_status["checkpoint"] == "2");
                let start = cellule::asyncrt::mono_ms();
                let empty = public
                    .get(format!(
                        "http://{}/Empty",
                        cluster.nodes[2].info().public_address
                    ))
                    .send()
                    .await?;
                let status = empty.status();
                let body = empty.text().await?;
                ensure!(
                    status == 200 && body == "true",
                    "public subscription poll: {status}: {body}"
                );
                ensure!(
                    cellule::asyncrt::mono_ms() - start >= 200,
                    "empty poll did not honor its wait"
                );
                for (operation, action, expected_state) in [
                    (
                        "05050505050505050505050505050505",
                        events::ChangeAction::Pause,
                        "paused",
                    ),
                    (
                        "06060606060606060606060606060606",
                        events::ChangeAction::Resume,
                        "active",
                    ),
                ] {
                    let identity: events::SubscriptionIdentity =
                        serde_json::from_value(subscription_status["identity"].clone())?;
                    let change = events::Change {
                        operation: operation.into(),
                        expected: identity,
                        action,
                        reason: "shared Raft lifecycle qualification".into(),
                    };
                    let changed =
                        call(&cluster, &sink, &mut sequence, "Change", json!(change)).await?;
                    let replayed =
                        call(&cluster, &sink, &mut sequence, "Change", json!(change)).await?;
                    let changed: serde_json::Value = serde_json::from_slice(&changed.result)?;
                    ensure!(
                        changed["state"] == expected_state
                            && serde_json::from_slice::<serde_json::Value>(&replayed.result)?
                                == changed
                    );
                }
                replay_after_pruning(
                    &cluster,
                    &sink,
                    &mut sequence,
                    serde_json::from_value(subscription_status["identity"].clone())?,
                    &first,
                )
                .await?;
                let node = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
                let original = cluster.hosts[node].cell(source.clone())?;
                let retry = original
                    .command(
                        &original.contract("Publish")?,
                        serde_json::to_vec(&json!("committed"))?,
                        publish_options,
                    )
                    .await?;
                ensure!(retry.result == published.result && retry.id == published.id);
                cellule::asyncrt::timeout(Duration::from_secs(20), async {
                    loop {
                        let observed =
                            call(&cluster, &source, &mut sequence, "Inspect", json!(null)).await?;
                        let observed: serde_json::Value = serde_json::from_slice(&observed.result)?;
                        if observed["pending_rows"] == "0" {
                            return Ok::<_, anyhow::Error>(());
                        }
                        cellule::asyncrt::sleep(Duration::from_millis(100)).await;
                    }
                })
                .await
                .context("outbox settlement deadline")??;
                seal_source(
                    &cluster,
                    &source,
                    &mut sequence,
                    "03030303030303030303030303030303",
                )
                .await?;
                let survivor = cluster.hosts[0].cell(sink)?;
                for node in cluster.nodes.split_off(1) {
                    node.shutdown(cellule::sdk::ShutdownMode::Preserve).await?;
                }
                ensure!(
                    survivor
                        .command(
                            &survivor.contract("Publish")?,
                            b"\"refused\"".to_vec(),
                            CommandOptions::new(
                                CommandId::new(ClientId::new([195; 16])?, 1)?,
                                u64::try_from(cellule::asyncrt::wall_ms())? + 60_000
                            )
                        )
                        .await
                        .is_err(),
                    "event emission bypassed quorum"
                );
                Ok::<_, anyhow::Error>(())
            })
            .await
            .map_err(anyhow::Error::from)
            .and_then(std::convert::identity);
        store
            .deny_group_archive_writes
            .store(false, Ordering::Release);
        let mut cleanup = Vec::new();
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
                eprintln!("retained event-stream disk: {}", root.keep().display());
            }
        }
        domain.shutdown().await;
        work?;
        ensure!(cleanup.is_empty(), "event cleanup: {cleanup:?}");
        eprintln!("EventStream RustFS={real_rustfs} extents={rooted} Axum={external}: PASS");
    }
    Ok(())
}
