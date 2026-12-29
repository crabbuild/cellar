// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The measuring application owns its process, executors, clients and signals.
//! No CLI host or environment-resolving framework constructors are used here.

// These operations belong to the embedding application, outside the node's
// execution domain. In particular, post-stop tasks check the caller's runtimes.
#![allow(clippy::disallowed_methods)]

use anyhow::{ensure, Context, Result};
use base64::Engine;
use cellule::sdk::{
    ActorIdentity, ActorOptions, ActorPolicy, Application, CompiledApplications, DeploymentGraph,
    FenceReason, LogOptions, LogWindowOptions, Node, NodeConfig, NodeFleet, NodeOutcome,
    NodeServices, OwnershipOnEvict, PeerAuth, PeerProbeSigner, ReplicaStorage,
    ReplicaStorageOptions, ReplicationOptions, ShutdownMode, ShutdownPolicy,
};
use object_store::aws::{AmazonS3Builder, S3ConditionalPut};
use object_store::RetryConfig;
use serde::Deserialize;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Arguments {
    bucket: String,
    endpoint: String,
    region: String,
    listen: String,
    internal_listen: String,
    advertise: String,
}

impl Arguments {
    fn parse() -> Result<Self> {
        let mut arguments = std::env::args().skip(1);
        let mut values = serde_json::Map::new();
        while let Some(option) = arguments.next() {
            let name = option
                .strip_prefix("--")
                .context("expected --OPTION VALUE")?;
            let value = arguments.next().context("missing option value")?;
            ensure!(
                !value.starts_with("--"),
                "missing option value for {option}"
            );
            ensure!(
                values
                    .insert(name.replace('-', "_"), value.into())
                    .is_none(),
                "duplicate option {option}"
            );
        }
        serde_json::from_value(values.into()).context("invalid embedded benchmark arguments")
    }
}

pub(super) fn setting<T: std::str::FromStr>(name: &str, default: T) -> Result<T>
where
    T::Err: std::error::Error + Send + Sync + 'static,
{
    match std::env::var(name) {
        Ok(value) => value.parse().with_context(|| format!("invalid {name}")),
        Err(std::env::VarError::NotPresent) => Ok(default),
        Err(error) => Err(error).with_context(|| format!("invalid {name}")),
    }
}

fn report(value: serde_json::Value) -> Result<()> {
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text)
        .line(format_args!("{value}"))
}

fn failed_outcome(outcome: &NodeOutcome, executors_alive: bool) -> serde_json::Value {
    let mut value = serde_json::json!({
        "event": "embedded_node_stopped", "caller_executors_alive": executors_alive,
    });
    match outcome {
        NodeOutcome::Fenced { code, reason } => {
            value["outcome"] = "fenced".into();
            value["fence_code"] = (*code).into();
            value["reason"] = match reason {
                FenceReason::NodeLeaseExpired => "node_lease_expired",
                FenceReason::NodeLeaseMissing => "node_lease_missing",
                FenceReason::NodeLeaseMismatch => "node_lease_mismatch",
            }
            .into();
        }
        NodeOutcome::CoreFailed { error } => {
            value["outcome"] = "core_failed".into();
            value["error_present"] = (!error.is_empty()).into();
        }
        NodeOutcome::ReplicationFailed { error } => {
            value["outcome"] = "replication_failed".into();
            value["error_present"] = (!error.is_empty()).into();
        }
        NodeOutcome::Cancelled => value["outcome"] = "cancelled".into(),
        NodeOutcome::Stopped(_) => value["outcome"] = "stopped".into(),
    }
    value
}

pub(super) fn run(
    graph: DeploymentGraph,
    factory: fn(Arc<str>) -> Result<Arc<dyn Application>>,
) -> Result<()> {
    run_observed(graph, factory, std::future::pending(), |_| {})
}

/// The same host for an embedded adapter: its stop signal participates in node
/// shutdown, and its supervisor records the actual joined native outcome.
pub(super) fn run_observed(
    graph: DeploymentGraph,
    factory: impl Fn(Arc<str>) -> Result<Arc<dyn Application>> + Send + Sync + 'static,
    shutdown: impl std::future::Future<Output = ()>,
    observe: impl FnOnce(NodeOutcome),
) -> Result<()> {
    let arguments = Arguments::parse()?;
    let node: Arc<str> = std::env::var("CELLULE_PERF_NODE")?.into();
    let directory = PathBuf::from(std::env::var("CELLULE_PERF_DATA_DIR")?);
    let threads = setting("CELLULE_PERF_THREADS", 1usize)?;
    // Zero runs the core on the application's executor.
    let core_threads = setting("CELLULE_PERF_CORE_THREADS", threads)?;
    let rebalance = setting("CELLULE_PERF_REBALANCE", false)?;
    let resident = setting("CELLULE_PERF_MAX_RESIDENT", 256usize)?;
    let cached_routes = setting("CELLULE_PERF_MAX_CACHED_ROUTES", 2_048usize)?;
    let requests = setting("CELLULE_PERF_MAX_REQUESTS", 512usize)?;
    let shutdown_ms = setting("CELLULE_PERF_SHUTDOWN_MS", 30_000u64)?;
    // For example `info,timing=debug`.
    let log_filter = setting(
        "CELLULE_PERF_LOG_LEVEL",
        tracing_subscriber::EnvFilter::new("warn"),
    )?;
    let log_level = log_filter.to_string();
    ensure!(
        threads > 0 && resident > 0 && requests > 0 && shutdown_ms > 0,
        "invalid node limits"
    );
    let transport = setting("CELLULE_PERF_LOG_TRANSPORT", String::from("http"))?;
    let pipeline_depth = setting(
        "CELLULE_PERF_LOG_PIPELINE",
        LogOptions::default().pipeline_depth,
    )?;
    ensure!(
        (1..=32).contains(&pipeline_depth),
        "invalid log pipeline depth"
    );
    let window = match setting("CELLULE_PERF_LOG_WINDOW", 0usize)? {
        0 => LogOptions::default().window,
        max_appends => Some(LogWindowOptions {
            max_appends,
            max_bytes: 8 << 20,
        }),
    };
    let mut replication = ReplicationOptions::default();
    if let Ok(pages) = std::env::var("CELLULE_PERF_TRUNCATE_PAGES") {
        replication.truncate_pages = pages.parse()?;
    }
    let ordered_streams = match transport.as_str() {
        "http" => false,
        "stream" => true,
        _ => anyhow::bail!("CELLULE_PERF_LOG_TRANSPORT must be http or stream"),
    };
    let fleet_durability = match std::env::var("CELLULE_PERF_DURABILITY")?.as_str() {
        "fleet" => true,
        "bucket" => false,
        _ => anyhow::bail!("CELLULE_PERF_DURABILITY must be fleet or bucket"),
    };
    // The explicit three-node primitive comparison uses the same actor policy
    // as its Raft frontend. Historical workload profiles keep their defaults.
    let primitive = std::env::var_os("CELLULE_PERF_PRIMITIVE").is_some();
    let operation_ms = if primitive { 5_000 } else { 30_000 };
    let lease_ms = setting(
        "CELLULE_PERF_LEASE_MS",
        if primitive { 5_000 } else { 10_000 },
    )?;
    let peer_key: [u8; 32] = base64::engine::general_purpose::STANDARD
        .decode(std::env::var("CELLULE_PERF_PEER_KEY")?)
        .context("invalid CELLULE_PERF_PEER_KEY encoding")?
        .try_into()
        .map_err(|_| anyhow::anyhow!("CELLULE_PERF_PEER_KEY must encode 32 bytes"))?;
    // Credentials are supplied to clients by this application. The library
    // receives the clients themselves and never resolves the AWS environment.
    let builder = AmazonS3Builder::new()
        .with_bucket_name(&arguments.bucket)
        .with_region(&arguments.region)
        .with_endpoint(&arguments.endpoint)
        .with_virtual_hosted_style_request(false)
        .with_allow_http(true)
        .with_access_key_id(std::env::var("AWS_ACCESS_KEY_ID")?)
        .with_secret_access_key(std::env::var("AWS_SECRET_ACCESS_KEY")?)
        .with_conditional_put(S3ConditionalPut::ETagMatch);
    // A retried conditional write could hide an ambiguous ownership outcome.
    let crate::object_clients::Clients {
        data: bucket,
        lease: lease_bucket,
    } = crate::object_clients::connect(
        builder,
        RetryConfig {
            max_retries: 0,
            retry_timeout: Duration::from_secs(30),
            ..Default::default()
        },
        arguments.bucket,
    )?;
    tracing_subscriber::fmt()
        .with_env_filter(log_filter)
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .try_init()
        .map_err(|error| anyhow::anyhow!("could not install application logger: {error}"))?;
    let host = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(threads)
        .thread_name("perf-application")
        .enable_all()
        .build()?;
    let core = match core_threads {
        0 => None,
        threads => Some(
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(threads)
                .thread_name("perf-core")
                .enable_all()
                .build()?,
        ),
    };
    host.block_on(async {
        let signer = Arc::new(PeerProbeSigner::generate());
        let auth = Arc::new(PeerAuth::new(peer_key, node.as_ref())?);
        let peer_http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10))
            .tcp_nodelay(true)
            .build()?;
        let stream_http = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(5))
            .tcp_nodelay(true)
            .build()?;
        let replica_storage = ReplicaStorage::new(bucket.store.clone(), ReplicaStorageOptions::default())?;
        let fleet = NodeFleet {
            lease_bucket,
            bucket,
            replica_storage,
            replication,
            log_transport: Arc::new(cellule::sdk::SignedPeerTransport::from_clients(
                peer_http.clone(), stream_http, auth.clone(),
            )),
            log: LogOptions {
                ordered_streams,
                pipeline_depth,
                window,
                ..LogOptions::default()
            },
            fleet_durability,
        };
        let actor = ActorOptions {
            core: ActorPolicy {
                max_resident: resident,
                max_cached_routes: cached_routes,
                max_activations: 64,
                max_evictions: 4,
                max_releases: 32,
                max_outbound_websockets: 32,
                ownership_on_evict: OwnershipOnEvict::Release,
                require_node_lease: true,
                peer_protocol: cellule::peer_auth::PROTOCOL_VERSION,
                operation_deadline_ms: Some(operation_ms),
                owner_log_recovery_backoff_ms: 1_000,
                owner_log_recovery_attempts: 240,
                alarm_resident_ms: 3_600_000,
                idle_evict_ms: rebalance.then_some(2000),
                pressure: Default::default(),
            },
            lease_ttl_ms: lease_ms,
            placement_weight: 1,
            generation: signer.public_key_hex(),
            resume_generation: None,
        };
        let mut config = NodeConfig::new(
            ActorIdentity { node: node.to_string(), advertise: arguments.advertise, region: arguments.region },
            actor,
            directory,
        );
        config.maintenance.rebalance = rebalance;
        // The fault campaigns count outcomes by the text of a failed reply.
        config.expose_errors = true;
        // Root requests retain admission while nested cell calls settle. Size
        // this finite application limit for the offered benchmark concurrency.
        config.runtime.max_stateless_requests = Some(requests);
        config.shutdown = ShutdownPolicy {
            total_ms: shutdown_ms,
            token_wait_ms: 0,
            no_progress_ms: shutdown_ms.min(25_000),
        };
        let services = NodeServices {
            wall_clock: None,
            http_client: None,
            host_executor: host.handle().clone(),
            core_executor: core.as_ref().unwrap_or(&host).handle().clone(),
            listener: tokio::net::TcpListener::bind(arguments.listen).await?,
            internal_listener: tokio::net::TcpListener::bind(arguments.internal_listen).await?,
            peer_http,
            peer_auth: auth,
            probe_signer: signer,
            fleet: Some(fleet),
            containers: None,
            metrics: None,
        };
        let applications = CompiledApplications::default()
            .register("perf-cells", "v1", move || factory(node.clone()))?;
        // Signals are the embedding application's policy. Internal /shutdown
        // also completes run_until through the returned node outcome.
        #[cfg(unix)]
        let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        let node = match std::env::var_os("CELLULE_PERF_FLEET_POLICY") {
            Some(value) => {
                let policy:cellule::sdk::FleetDurabilityPolicy=serde_json::from_str(value.to_str().context("invalid Fleet policy encoding")?)?;
                policy.provision(&services.fleet.as_ref().context("missing lab fleet")?.bucket).await?;
                Node::start_with_fleet_policy(config,services,graph,applications,policy).await?
            }
            None => Node::start(config,services,graph,applications).await?,
        };
        report(serde_json::json!({
            "event": "embedded_node_started", "executors": "caller_owned",
            "max_resident": resident, "max_cached_routes": cached_routes,
            "max_requests": requests,
            "lease_ttl_ms": lease_ms, "log_transport": transport, "log_pipeline": pipeline_depth,
            "operation_deadline_ms": operation_ms,
            "lease_generation": node.info().lease_generation,
            "log_level": log_level,
        }))?;
        let outcome = node.run_until(async {
            #[cfg(unix)]
            cellule::asyncrt::select! {
                _ = terminate.recv() => {},
                _ = tokio::signal::ctrl_c() => {},
                _ = shutdown => {},
            }
            #[cfg(not(unix))]
            cellule::asyncrt::select! {
                _ = tokio::signal::ctrl_c() => {},
                _ = shutdown => {},
            }
            if primitive { ShutdownMode::Preserve } else { ShutdownMode::Handoff }
        }).await?;
        observe(outcome.clone());
        let executors_alive = tokio::time::timeout(Duration::from_secs(2), async {
            Ok::<_, anyhow::Error>(host.handle().spawn(async { true }).await?
                && core.as_ref().unwrap_or(&host).handle().spawn(async { true }).await?)
        }).await??;
        let NodeOutcome::Stopped(stopped) = outcome else {
            report(failed_outcome(&outcome, executors_alive))?;
            anyhow::bail!("embedded node failed: {outcome:?}");
        };
        report(serde_json::json!({
            "event": "embedded_node_stopped", "outcome": "stopped",
            "mode": match stopped.mode { ShutdownMode::Handoff => "handoff", ShutdownMode::Preserve => "preserve" },
            "ingress_drained": stopped.ingress_drained,
            "application_work_drained": stopped.application_work_drained,
            "pending_application_events": stopped.pending_application_events,
            "cells_drained": stopped.cells_drained,
            "pending_dispatches": stopped.pending_dispatches,
            "log_quiesced": stopped.log_quiesced,
            "local_durability_closed": stopped.local_durability_closed,
            "clean_reload_prepared": stopped.clean_reload_prepared,
            "drain_timed_out": stopped.drain_timed_out,
            "deadline_elapsed": stopped.deadline_elapsed,
            "caller_executors_alive": executors_alive,
        }))?;
        ensure!(executors_alive, "node stopped a caller-owned executor");
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_fencing_report_preserves_exact_reason_and_code() {
        for (reason, text) in [
            (FenceReason::NodeLeaseExpired, "node_lease_expired"),
            (FenceReason::NodeLeaseMissing, "node_lease_missing"),
            (FenceReason::NodeLeaseMismatch, "node_lease_mismatch"),
        ] {
            let value = failed_outcome(&NodeOutcome::Fenced { code: 3, reason }, true);
            assert_eq!(value["outcome"], "fenced");
            assert_eq!(value["reason"], text);
            assert_eq!(value["fence_code"], 3);
            assert_eq!(value["caller_executors_alive"], true);
        }
    }

    #[test]
    fn component_failure_never_fabricates_authority_loss() {
        for outcome in [
            NodeOutcome::CoreFailed {
                error: "core stopped".into(),
            },
            NodeOutcome::ReplicationFailed {
                error: "replication stopped".into(),
            },
        ] {
            let value = failed_outcome(&outcome, true);
            assert!(value.get("reason").is_none());
            assert!(value.get("fence_code").is_none());
            assert_eq!(value["error_present"], true);
        }
    }
}
