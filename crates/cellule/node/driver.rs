// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Adapted for Cellule from Celld's production node loop.

//! Production dispatch and bounded drain without signals or process exits.

use super::*;
use crate::node_lifecycle::{FenceReport, NodeOutcome, ShutdownPolicy, ShutdownReport};

pub(super) struct RunPolicy {
    pub defer_raft_events: bool,
    pub shutdown: ShutdownPolicy,
    pub sandbox_erasure: SandboxErasurePolicy,
    pub local_cache_max_bytes: Option<u64>,
    pub local_cache_prune_period: std::time::Duration,
}

pub(super) struct Channels {
    pub shutdown_tx: mpsc::UnboundedSender<ShutdownMode>,
    pub shutdown_rx: mpsc::UnboundedReceiver<ShutdownMode>,
    pub do_call_rx: mpsc::UnboundedReceiver<DoCallReq>,
    pub gate_rx: mpsc::UnboundedReceiver<crate::host_channels::GateReq>,
    pub facet_rx: mpsc::UnboundedReceiver<crate::host_channels::FacetReq>,
    pub rpc_call_rx: mpsc::UnboundedReceiver<RpcCallReq>,
    pub service_call_rx: mpsc::UnboundedReceiver<SvcCallReq>,
    pub service_rpc_rx: mpsc::UnboundedReceiver<SvcRpcReq>,
    pub queue_dispatch_rx: mpsc::UnboundedReceiver<QueueDispatchReq>,
    pub asset_call_rx: mpsc::UnboundedReceiver<AssetCallReq>,
    pub websocket_rx: mpsc::UnboundedReceiver<WebSocketFuture>,
    pub outbound_ws_rx: mpsc::UnboundedReceiver<crate::ws_registry::OutboundWsReq>,
}

impl Channels {
    /// Install dispatch once in the owning domain, after predecessor recovery.
    /// The daemon's Raft stop reporter can start before the driver first polls.
    pub(super) fn install(websocket_rx: mpsc::UnboundedReceiver<WebSocketFuture>) -> Self {
        let (tx, do_call_rx) = mpsc::unbounded_channel();
        crate::host_channels::set_do_call_tx(tx);
        let (tx, gate_rx) = mpsc::unbounded_channel();
        crate::host_channels::set_gate_tx(tx);
        let (tx, facet_rx) = mpsc::unbounded_channel();
        crate::host_channels::set_facet_tx(tx);
        let (tx, rpc_call_rx) = mpsc::unbounded_channel();
        crate::host_channels::set_rpc_call_tx(tx);
        let (tx, service_call_rx) = mpsc::unbounded_channel();
        crate::host_channels::set_svc_call_tx(tx);
        let (tx, service_rpc_rx) = mpsc::unbounded_channel();
        crate::host_channels::set_svc_rpc_tx(tx);
        let (tx, queue_dispatch_rx) = mpsc::unbounded_channel();
        crate::host_channels::set_queue_dispatch_tx(tx);
        let (tx, asset_call_rx) = mpsc::unbounded_channel();
        crate::host_channels::set_asset_call_tx(tx);
        let (tx, outbound_ws_rx) = mpsc::unbounded_channel();
        crate::host_channels::set_outbound_ws_tx(tx);
        let (shutdown_tx, shutdown_rx) = mpsc::unbounded_channel();
        crate::asyncrt::services()
            .raft_lifecycle()
            .configure_shutdown(shutdown_tx.clone());
        Self {
            shutdown_tx,
            shutdown_rx,
            do_call_rx,
            gate_rx,
            facet_rx,
            rpc_call_rx,
            service_call_rx,
            service_rpc_rx,
            queue_dispatch_rx,
            asset_call_rx,
            outbound_ws_rx,
            websocket_rx,
        }
    }
}

pub(super) struct PreparedDriver {
    pub app: AppHandle,
    pub listener: Option<tokio::net::TcpListener>,
    pub external_ingress: Option<mpsc::UnboundedReceiver<super::ingress::IngressCall>>,
    pub internal_listener: tokio::net::TcpListener,
    pub channels: Channels,
    pub fence_rx: mpsc::UnboundedReceiver<FenceReport>,
    pub actor_exit_rx: mpsc::UnboundedReceiver<Result<(), String>>,
    pub ready_ownership: Option<Arc<BucketOwnership>>,
    pub fleet_bucket: Option<Bucket>,
    pub clean_reload_node: String,
    pub process_generation: String,
    pub data_dir: std::path::PathBuf,
    pub durability_owner: Option<crate::node_log::DurabilityOwner>,
    pub policy: RunPolicy,
    #[cfg(all(test, cellule_internal_tests))]
    pub shutdown_accept_failure_test_active: bool,
}

struct AdmissionFence {
    draining: Arc<std::sync::atomic::AtomicBool>,
    raft: Arc<crate::raft::operations::NodeLifecycle>,
}

impl Drop for AdmissionFence {
    fn drop(&mut self) {
        self.draining
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.raft.quiesce(None, false);
    }
}

pub(super) fn fence_outcome(report: Option<FenceReport>) -> NodeOutcome {
    // Forced closure aborts monitor owners. EOF in an already-entered driver
    // poll is cancellation; an actual report still preserves its fence cause.
    if report.is_none() && crate::asyncrt::services().is_closed() {
        return NodeOutcome::Cancelled;
    }
    match report {
        Some(FenceReport { code, reason }) => NodeOutcome::Fenced { code, reason },
        None => NodeOutcome::CoreFailed {
            error: "the core fencing report channel closed without an authority report".into(),
        },
    }
}

pub(super) fn core_outcome(report: Option<Result<(), String>>) -> NodeOutcome {
    // Domain closure can retire the monitor before the root poll notices it.
    // Its empty channel alone is not evidence that the core actor panicked.
    if report.is_none() && crate::asyncrt::services().is_closed() {
        return NodeOutcome::Cancelled;
    }
    let error = match report {
        Some(Err(error)) => error,
        Some(Ok(())) => "the core actor stopped unexpectedly".to_string(),
        None => "the core actor thread panicked".to_string(),
    };
    tracing::error!(
        event = "core_actor_exit",
        %error,
        "SELF-FENCE: the core actor exited unexpectedly"
    );
    NodeOutcome::CoreFailed { error }
}

/// Shared production dispatch and drain path for node adapters.
/// The caller supplies a stop future and supervises the returned outcome.
pub(super) fn run<F>(
    prepared: PreparedDriver,
    stop: F,
) -> impl std::future::Future<Output = anyhow::Result<NodeOutcome>> + Send
where
    F: std::future::Future<Output = ShutdownMode> + Send,
{
    // Capture before the first poll, so dropping an unstarted driver also
    // closes admission. Its host still owns joining the execution domain.
    let raft = crate::asyncrt::services().raft_lifecycle();
    let runtime = prepared.app.runtime.clone();
    let admission_fence = AdmissionFence {
        draining: prepared.app.draining.clone(),
        raft: raft.clone(),
    };
    async move {
        let _admission_fence = admission_fence;
        let mut shutdown_deadline = None;
        let mut result = run_inner(prepared, stop, &mut shutdown_deadline).await;
        if let Some(runtime) = runtime {
            runtime.retirements.close_scans().await;
        }
        // Both host adapters retain the entered root while closing the actual
        // registered Raft host, then join the whole domain outside this root.
        let closed = raft.close().await;
        if let Ok(NodeOutcome::Stopped(report)) = &mut result {
            report.raft = closed.map(Box::new);
            // Physical closure retains ownership beyond the semantic budget.
            // It must not erase that elapsed original deadline from the proof.
            report.deadline_elapsed |=
                shutdown_deadline.is_none_or(|deadline| tokio::time::Instant::now() >= deadline);
        }
        if let Some(operations) = crate::asyncrt::services().node_operations() {
            operations.drained(&result);
        }
        result
    }
}

fn bounded_stall_deadline(
    window: std::time::Duration,
    absolute: tokio::time::Instant,
) -> tokio::time::Instant {
    tokio::time::Instant::now()
        .checked_add(window)
        .unwrap_or(absolute)
        .min(absolute)
}

async fn run_inner<F>(
    prepared: PreparedDriver,
    stop: F,
    shutdown_deadline: &mut Option<tokio::time::Instant>,
) -> anyhow::Result<NodeOutcome>
where
    F: std::future::Future<Output = ShutdownMode> + Send,
{
    let PreparedDriver {
        app,
        listener,
        mut external_ingress,
        internal_listener,
        channels,
        mut fence_rx,
        mut actor_exit_rx,
        ready_ownership,
        fleet_bucket,
        clean_reload_node,
        process_generation,
        data_dir,
        mut durability_owner,
        policy,
        #[cfg(all(test, cellule_internal_tests))]
        shutdown_accept_failure_test_active,
    } = prepared;
    policy.shutdown.validate()?;
    anyhow::ensure!(
        tokio::time::Instant::now()
            .checked_add(std::time::Duration::from_millis(policy.shutdown.total_ms))
            .is_some(),
        "shutdown total_ms exceeds the host clock range"
    );
    anyhow::ensure!(
        !policy.local_cache_prune_period.is_zero(),
        "local cache prune period must be positive"
    );
    anyhow::ensure!(
        tokio::time::Instant::now()
            .checked_add(policy.local_cache_prune_period)
            .is_some(),
        "local cache prune period exceeds the host clock range"
    );
    let local_cache_replication = app
        .runtime
        .as_ref()
        .and_then(|runtime| runtime.replication());
    let local_cache_max_bytes = policy.local_cache_max_bytes;
    let Channels {
        shutdown_tx,
        mut shutdown_rx,
        mut do_call_rx,
        mut gate_rx,
        mut facet_rx,
        mut rpc_call_rx,
        mut service_call_rx,
        mut service_rpc_rx,
        mut queue_dispatch_rx,
        mut asset_call_rx,
        mut websocket_rx,
        mut outbound_ws_rx,
    } = channels;
    let mut stop = std::pin::pin!(stop);
    #[cfg(all(test, cellule_internal_tests))]
    if shutdown_accept_failure_test_active {
        let _ = shutdown_tx.send(ShutdownMode::Handoff);
    }
    // Caller-directed stops and authenticated operator stops use the same
    // bounded ownership and durability drain.
    let (connection_drain_tx, connection_drain) = watch::channel(false);
    let drain_ms = policy.shutdown.no_progress_ms;
    let shutdown_total_ms = policy.shutdown.total_ms;
    let drain_token_wait_ms = policy.shutdown.token_wait_ms;
    // A hung connection must not consume the whole preserve budget: the
    // semantic drain and the clean-reload certificate come out of the same
    // deadline.
    let connection_grace =
        CONNECTION_DRAIN_GRACE.min(std::time::Duration::from_millis(drain_ms / 4));
    let mut connections: FuturesUnordered<ConnectionFuture> = FuturesUnordered::new();
    let mut ingress_calls: FuturesUnordered<DoCallFuture> = FuturesUnordered::new();
    let mut do_calls: FuturesUnordered<DoCallFuture> = FuturesUnordered::new();
    let mut gate_calls: FuturesUnordered<DoCallFuture> = FuturesUnordered::new();
    let mut service_calls: FuturesUnordered<DoCallFuture> = FuturesUnordered::new();
    let mut queue_calls: FuturesUnordered<DoCallFuture> = FuturesUnordered::new();
    let mut facet_calls: FuturesUnordered<DoCallFuture> = FuturesUnordered::new();
    let mut asset_calls: FuturesUnordered<AssetCallFuture> = FuturesUnordered::new();
    // The calls that a stop waits for, whichever set held them before.
    let mut accepted_calls: FuturesUnordered<DoCallFuture> = FuturesUnordered::new();
    let application_work = crate::asyncrt::services().application_work_registry();
    macro_rules! queued_dispatches {
        () => {
            external_ingress
                .as_ref()
                .map_or(0, |receiver| receiver.len())
                + do_call_rx.len()
                + gate_rx.len()
                + rpc_call_rx.len()
                + service_call_rx.len()
                + service_rpc_rx.len()
                + queue_dispatch_rx.len()
                + facet_rx.len()
                + asset_call_rx.len()
        };
    }
    // Queued requests are work too: a channel receive and the future it
    // creates must not expose an empty interval to the shutdown barrier.
    macro_rules! pending_dispatches {
        () => {
            ingress_calls.len()
                + do_calls.len()
                + gate_calls.len()
                + service_calls.len()
                + queue_calls.len()
                + facet_calls.len()
                + asset_calls.len()
                + accepted_calls.len()
                + queued_dispatches!()
        };
    }
    let mut websockets: FuturesUnordered<WebSocketFuture> = FuturesUnordered::new();
    let mut cache_prunes: FuturesUnordered<CachePruneFuture> = FuturesUnordered::new();
    let erasure = super::sandbox_erasure::Collector::new(policy.sandbox_erasure.clone())?;
    let mut erasure_tick = tokio::time::interval(policy.sandbox_erasure.scan_period);
    erasure_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut replication_health = tokio::time::interval(std::time::Duration::from_millis(250));
    let mut local_cache_prune = tokio::time::interval_at(
        tokio::time::Instant::now() + policy.local_cache_prune_period,
        policy.local_cache_prune_period,
    );
    local_cache_prune.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let generation = app.runtime.as_ref().map(|runtime| runtime.generation());
    let mut resources_ready = generation.as_ref().is_none_or(|generation| {
        generation.event_streams().is_empty() && generation.event_bindings().is_empty()
    });
    let activation_app = app.clone();
    let mut activation = std::pin::pin!(async move {
        if let Some(generation) = generation {
            if policy.defer_raft_events && generation.has_raft_event_resources() {
                // Embedded hosts install Raft and provision managed groups
                // through their returned Node handle, then explicitly activate.
                // The peer/control listeners run while public ingress stays shut.
                generation.event_readiness.wait().await?;
            } else {
                event_resources::activate(activation_app, &generation).await?;
            }
        }
        Ok::<(), anyhow::Error>(())
    });
    let lifecycle = crate::asyncrt::services().raft_lifecycle();
    let mut maintenance_rx = app.runtime.as_ref().and_then(|runtime| {
        Arc::ptr_eq(runtime.host_services(), &crate::asyncrt::services())
            .then(|| lifecycle.maintenance_receiver())
            .flatten()
    });
    let mut public_acceptor = super::accept::Acceptor::new(HttpSurface::Public);
    let mut internal_acceptor = super::accept::Acceptor::new(HttpSurface::Internal);
    let mut maintenance = super::maintenance::Driver::new(lifecycle);
    let mut maintenance_tick = crate::asyncrt::interval(std::time::Duration::from_millis(5));
    maintenance_tick.set_missed_tick_behavior(crate::asyncrt::MissedTickBehavior::Skip);
    let shutdown_mode = loop {
        maintenance.pump(
            &app,
            pending_dispatches!(),
            application_work.snapshot().pending_events,
        );
        crate::asyncrt::select! {
            command = async { match &mut maintenance_rx {
                Some(receiver) => receiver.recv().await,
                None => std::future::pending().await,
            } }, if maintenance_rx.is_some() => {
                match command { Some(command) => maintenance.accept(command), None => maintenance_rx = None }
            }
            _ = maintenance_tick.tick(), if maintenance.pending() => {}
            activated = &mut activation, if !resources_ready => {
                activated?;
                resources_ready = true;
            }
            stream = async {
                match &listener {
                    Some(listener) => public_acceptor.accept(|| listener.accept()).await,
                    None => std::future::pending().await,
                }
            }, if resources_ready => {
                connections.push(serve_http_connection(
                    stream?,
                    HttpSurface::Public,
                    app.clone(),
                    shutdown_tx.clone(),
                    connection_drain.clone(),
                    connection_grace,
                ));
            }
            stream = internal_acceptor.accept(|| internal_listener.accept()) => {
                connections.push(serve_http_connection(
                    stream?,
                    HttpSurface::Internal,
                    app.clone(),
                    shutdown_tx.clone(),
                    connection_drain.clone(),
                    connection_grace,
                ));
            }
            call = receive_ingress(&mut external_ingress), if resources_ready && external_ingress.is_some() => {
                match call {
                    Some(call) => ingress_calls.push(on_runtime(call.dispatch(app.clone()))),
                    None => external_ingress = None,
                }
            }
            Some(()) = ingress_calls.next(), if !ingress_calls.is_empty() => {}
            Some(()) = connections.next(), if !connections.is_empty() => {}
            call = do_call_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("Durable Object call channel closed");
                };
                do_calls.push(on_runtime(dispatch_do_call(app.clone(), call)));
            }
            Some(()) = do_calls.next(), if !do_calls.is_empty() => {}
            req = gate_rx.recv() => {
                let Some(req) = req else {
                    anyhow::bail!("output-gate channel closed");
                };
                gate_calls.push(on_runtime(dispatch_gate(app.clone(), req)));
            }
            Some(()) = gate_calls.next(), if !gate_calls.is_empty() => {}
            call = service_call_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("service call channel closed");
                };
                service_calls.push(on_runtime(dispatch_service_call(app.clone(), call)));
            }
            call = service_rpc_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("service RPC channel closed");
                };
                service_calls.push(on_runtime(dispatch_service_rpc(app.clone(), call)));
            }
            Some(()) = service_calls.next(), if !service_calls.is_empty() => {}
            facet = facet_rx.recv() => {
                let Some(facet) = facet else {
                    anyhow::bail!("facet dispatch channel closed");
                };
                facet_calls.push(on_runtime(dispatch_facet(app.clone(), facet)));
            }
            Some(()) = facet_calls.next(), if !facet_calls.is_empty() => {}
            call = queue_dispatch_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("Queue dispatch channel closed");
                };
                queue_calls.push(on_runtime(dispatch_queue_batch(app.clone(), call)));
            }
            Some(()) = queue_calls.next(), if !queue_calls.is_empty() => {}
            call = rpc_call_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("Durable Object RPC channel closed");
                };
                do_calls.push(on_runtime(dispatch_rpc_call(app.clone(), call)));
            }
            call = asset_call_rx.recv() => {
                let Some(call) = call else {
                    anyhow::bail!("asset call channel closed");
                };
                asset_calls.push(on_runtime(dispatch_asset_call(app.clone(), call)));
            }
            Some(()) = asset_calls.next(), if !asset_calls.is_empty() => {}
            socket = websocket_rx.recv() => {
                let Some(socket) = socket else {
                    anyhow::bail!("WebSocket channel closed");
                };
                websockets.push(on_runtime(socket));
            }
            Some(()) = websockets.next(), if !websockets.is_empty() => {}
            _ = erasure_tick.tick() => {
                if let Some(work) = erasure.schedule(app.clone(), ready_ownership.clone()) {
                    facet_calls.push(work);
                }
            }
            _ = local_cache_prune.tick(), if local_cache_replication.is_some()
                && local_cache_max_bytes.is_some() && cache_prunes.is_empty() => {
                let replication = local_cache_replication.clone().unwrap();
                let max_bytes = local_cache_max_bytes.unwrap();
                cache_prunes.push(Box::pin(async move {
                    let result = crate::asyncrt::blocking(move || {
                        replication.prune_local_cache(max_bytes)
                    }).await;
                    (max_bytes, result)
                }));
            }
            Some((max_bytes, result)) = cache_prunes.next(), if !cache_prunes.is_empty() => {
                match result {
                    Ok(Ok((kept, evicted, bytes))) if evicted > 0 => {
                        tracing::info!(
                            event = "local_cache_pruned",
                            kept,
                            evicted,
                            bytes,
                            max_bytes,
                            "pruned least-recently-used eviction snapshots"
                        );
                    }
                    Ok(Ok(_)) => {}
                    Ok(Err(error)) => {
                        tracing::warn!(%error, "local cache inventory failed");
                    }
                    Err(error) => {
                        tracing::warn!(%error, "local cache pruning task failed");
                    }
                }
            }
            outbound = outbound_ws_rx.recv() => {
                let Some(outbound) = outbound else {
                    anyhow::bail!("outbound WebSocket channel closed");
                };
                let app = app.clone();
                websockets.push(on_runtime(async move {
                    if let Err(error) = outbound_websocket_task(app, outbound).await {
                        tracing::warn!("cellule outbound WebSocket failed: {error:#}");
                    }
                }));
            }
            mode = shutdown_rx.recv() => break mode.unwrap_or(ShutdownMode::Handoff),
            mode = &mut stop => break mode,
            report = fence_rx.recv() => {
                return Ok(fence_outcome(report));
            }
            actor_exit = actor_exit_rx.recv() => {
                return Ok(core_outcome(actor_exit));
            }
            _ = replication_health.tick() => {
                if let Some(runtime) = &app.runtime {
                    match runtime.replication_status() {
                        Ok(None) => {}
                        Ok(Some(status)) => {
                            tracing::warn!("SELF-FENCE: replication process exited unexpectedly: {status}");
                            return Ok(NodeOutcome::ReplicationFailed { error: status.to_string() });
                        }
                        Err(error) => {
                            tracing::warn!("SELF-FENCE: replication process health check failed: {error}");
                            return Ok(NodeOutcome::ReplicationFailed { error: error.to_string() });
                        }
                    }
                }
            }
        }
    };
    // This deadline starts at the stop signal and covers token acquisition,
    // request drain, ownership handoff, transport flush, and local durability
    // shutdown. Progress can extend only the inner stall deadline. The
    // absolute bound leaves the orchestrator time to observe an orderly exit
    // instead of replacing a progressing donor with SIGKILL.
    let shutdown_started = tokio::time::Instant::now();
    let process_deadline = shutdown_started
        .checked_add(std::time::Duration::from_millis(shutdown_total_ms))
        .context("shutdown budget exceeds the host clock range")?;
    *shutdown_deadline = Some(process_deadline);
    // Includes authenticated operator stops from shutdown_rx as well as the
    // caller/signal future. Seal and register the same original budget before
    // sampling any application work. Admission sealing consumes that budget.
    crate::asyncrt::services().raft_lifecycle().quiesce(
        Some(shutdown_total_ms),
        shutdown_mode == ShutdownMode::Handoff,
    );
    // External HTTP ingress keeps its request admission until the body ends.
    // The session owner closes SSE before waiting for those admissions.
    crate::asyncrt::services()
        .websockets()
        .shared()
        .sse_draining
        .cancel();
    super::operations::phase("draining_ingress");
    // A donor normally spends its complete budget making safe handoff
    // progress. Reserve at most one second, and never more than ten percent of
    // a short configured budget, for the token CAS. Otherwise a deadline-cut
    // donor leaves the replacement behind the 120-second token TTL and turns
    // serialization into artificial rollout recovery.
    let token_release_reserve_ms = if shutdown_mode == ShutdownMode::Handoff
        && fleet_bucket.is_some()
        && drain_token_wait_ms > 0
    {
        (shutdown_total_ms / 10).min(1_000)
    } else {
        0
    };
    let handoff_deadline =
        process_deadline - std::time::Duration::from_millis(token_release_reserve_ms);
    // Stop public admission immediately. Before either stop mode changes cell
    // lifecycle, finish admitted responses, complete application event drivers
    // (including waitUntil), and their queued SDK dispatches. A cell call
    // reaches its output gate only after it writes, so
    // beginning the final durability cut first would let that call cross the
    // cut without a core activity pin. Peer connections stay open:
    // cells outside the current batch must remain reachable during handoff.
    app.draining
        .store(true, std::sync::atomic::Ordering::SeqCst);
    // Peers keep sending requests, so a loaded node never has an idle instant
    // to wait for. It waits for a closed set of work instead: first for what
    // it had accepted, then once more for what began in the meantime, such as
    // background work of a nested call. The core settles anything newer cell
    // by cell, because it admits no request to a cell that it hands off. A
    // preserve stop hands off nothing: it ends every cell at once, and with it
    // the calls of an event that still runs. It refuses its peers before the
    // second wait, which then lasts until no work is left. That also refuses a
    // call which a running event makes by way of another node, because nothing
    // tells it from a new request.
    macro_rules! close_running_work {
        () => {{
            for calls in [
                &mut ingress_calls,
                &mut do_calls,
                &mut gate_calls,
                &mut service_calls,
                &mut queue_calls,
                &mut facet_calls,
                &mut asset_calls,
            ] {
                accepted_calls.extend(std::mem::take(calls));
            }
            application_work.close_cohort()
        }};
    }
    let mut accepted_events = close_running_work!();
    let stall_window = std::time::Duration::from_millis(drain_ms);
    // New drain-time connections need a fresh watch version. A receiver cloned
    // from `connection_drain` after its signal would close immediately, before
    // it could serve a health response or authenticated peer request.
    let (drain_connection_tx, drain_connection) = watch::channel(false);
    let mut drain_connections: FuturesUnordered<ConnectionFuture> = FuturesUnordered::new();
    // Each acceptor waits until this loop receives its previous connection.
    // One surface therefore cannot occupy both slots and block the other.
    let (shutdown_connection_tx, mut shutdown_connection_rx) = mpsc::channel(2);
    #[cfg(all(test, cellule_internal_tests))]
    let mut shutdown_accept_failure_recovered_for_test = !shutdown_accept_failure_test_active;
    #[cfg(all(test, cellule_internal_tests))]
    shutdown_accept_failure_test_checkpoint(
        shutdown_accept_failure_test_active,
        "listener failure armed",
    );
    // Forced closure can win during this poll. Refused shutdown work means
    // cancellation and must never produce a graceful completion proof.
    #[cfg(all(test, cellule_internal_tests))]
    {
        if let Some(listener) = listener {
            if spawn_shutdown_acceptor(
                listener,
                HttpSurface::Public,
                shutdown_connection_tx.clone(),
                shutdown_accept_failure_test_active,
            )
            .is_err()
            {
                return Ok(NodeOutcome::Cancelled);
            }
        }
        if spawn_shutdown_acceptor(
            internal_listener,
            HttpSurface::Internal,
            shutdown_connection_tx,
            false,
        )
        .is_err()
        {
            return Ok(NodeOutcome::Cancelled);
        }
    }
    #[cfg(not(all(test, cellule_internal_tests)))]
    {
        if let Some(listener) = listener {
            if spawn_shutdown_acceptor(
                listener,
                HttpSurface::Public,
                shutdown_connection_tx.clone(),
            )
            .is_err()
            {
                return Ok(NodeOutcome::Cancelled);
            }
        }
        if spawn_shutdown_acceptor(
            internal_listener,
            HttpSurface::Internal,
            shutdown_connection_tx,
        )
        .is_err()
        {
            return Ok(NodeOutcome::Cancelled);
        }
    }
    let mut drain_token_hold: Option<crate::drain_token::Hold> = None;
    let (admitted_work_drained, ingress_drained_before_cut) = {
        // Serialize donors: claim the fleet drain token beside the
        // admitted-request drain, so simultaneous stop signals hand off one
        // node at a time. A waiting donor keeps serving peers and refuses
        // new handoffs because it is already draining. The wait has its own
        // bound inside the task; the pre-drain deadline never covers it.
        let drain_token: Arc<std::sync::Mutex<Option<crate::drain_token::Outcome>>> =
            Arc::new(std::sync::Mutex::new(None));
        match &fleet_bucket {
            Some(bucket) if shutdown_mode == ShutdownMode::Handoff && drain_token_wait_ms > 0 => {
                let bucket = bucket.clone();
                let slot = drain_token.clone();
                let token_node = clean_reload_node.clone();
                let baseline_ownership = ready_ownership.clone();
                let wait = std::time::Duration::from_millis(drain_token_wait_ms)
                    .min(handoff_deadline.saturating_duration_since(tokio::time::Instant::now()));
                let task = crate::asyncrt::try_spawn(async move {
                    let now_ms = crate::ownership_store::now_ms();
                    let restoration_baseline = match baseline_ownership {
                        Some(ownership) => match ownership.read_capacity_peers().await {
                            Ok(peers) => {
                                let mut baseline = peers
                                    .into_iter()
                                    .filter(|peer| peer.expires_ms > now_ms)
                                    .map(|peer| cellule_logic::drain::RestorationBaseline {
                                        node: peer.node,
                                        restoring: peer.restoring,
                                    })
                                    .collect::<Vec<_>>();
                                baseline.sort_by(|left, right| left.node.cmp(&right.node));
                                baseline
                            }
                            Err(error) => {
                                tracing::warn!(
                                    event = "drain_restoration_baseline_unavailable",
                                    %error,
                                    "the donor could not snapshot the pre-drain restore baseline"
                                );
                                Vec::new()
                            }
                        },
                        None => Vec::new(),
                    };
                    tracing::info!(
                        event = "drain_restoration_baseline",
                        nodes = restoration_baseline.len(),
                        maximum = restoration_baseline
                            .iter()
                            .map(|baseline| baseline.restoring)
                            .max()
                            .unwrap_or(0),
                        "captured the pre-drain restore baseline"
                    );
                    let outcome = crate::drain_token::acquire(
                        &bucket,
                        &token_node,
                        wait,
                        restoration_baseline,
                    )
                    .await;
                    *slot.lock().expect("drain token slot") = Some(outcome);
                });
                match task {
                    Ok(task) => task.detach(),
                    Err(_) => return Ok(NodeOutcome::Cancelled),
                }
            }
            _ => {
                *drain_token.lock().expect("drain token slot") =
                    Some(crate::drain_token::Outcome::Disabled);
            }
        }
        let mut pre_drain_deadline = bounded_stall_deadline(stall_window, handoff_deadline);
        let mut pre_drain_tick = tokio::time::interval(std::time::Duration::from_millis(5));
        let mut admitted = None;
        // Set while the stop waits the second time, which must not use up the
        // time that the handoff needs.
        let mut settle_deadline = None;
        // A call that was queued when the stop began has been received once
        // the queues were empty.
        let mut queues_received = false;
        let mut token_finished = false;
        let mut previous_work = application_work.snapshot();
        let mut previous_public = app.public_in_flight();
        let mut previous_dispatches = pending_dispatches!();
        let admitted_drained = loop {
            if !token_finished {
                let outcome = drain_token.lock().expect("drain token slot").take();
                if let Some(outcome) = outcome {
                    token_finished = true;
                    if let crate::drain_token::Outcome::Acquired(hold) = outcome {
                        drain_token_hold = Some(hold);
                    }
                }
            }
            // Event progress can keep this phase alive past the claim TTL.
            // Renew while draining accepted work as well as during handoff.
            if drain_token_hold.as_ref().is_some_and(|hold| {
                crate::drain_token::renew_due(hold, crate::ownership_store::now_ms())
            }) {
                if let (Some(bucket), Some(hold)) = (&fleet_bucket, drain_token_hold.as_mut()) {
                    let Some(renewed) = before_process_deadline(
                        handoff_deadline,
                        crate::drain_token::renew(bucket, &clean_reload_node, hold),
                    )
                    .await
                    else {
                        break false;
                    };
                    if !renewed {
                        drain_token_hold = None;
                    }
                }
            }
            // A request can leave an event behind, and an event a queued call.
            // Read them in this order to miss neither.
            let public = app.public_in_flight();
            let late_requests = application_work.late_requests();
            let work = application_work.snapshot();
            let dispatches = pending_dispatches!();
            if work.retired_events != previous_work.retired_events
                || public < previous_public
                || dispatches < previous_dispatches
            {
                pre_drain_deadline = bounded_stall_deadline(stall_window, handoff_deadline);
            }
            previous_work = work;
            previous_public = public;
            previous_dispatches = dispatches;
            queues_received |= queued_dispatches!() == 0;
            let finished = if application_work.peers_refused() {
                public + late_requests + work.pending_events + dispatches == 0
            } else {
                public == 0
                    && queues_received
                    && application_work.cohort_pending(accepted_events) == 0
                    && accepted_calls.is_empty()
            };
            if admitted.is_none() && finished {
                admitted = Some(true);
            }
            if let Some(admitted_drained) = admitted {
                let token_ready = token_finished;
                #[cfg(all(test, cellule_internal_tests))]
                let token_ready = token_ready && shutdown_accept_failure_recovered_for_test;
                if token_ready {
                    if !admitted_drained {
                        break false;
                    }
                    let now = tokio::time::Instant::now();
                    match settle_deadline {
                        None => {
                            accepted_events = close_running_work!();
                            if shutdown_mode == ShutdownMode::Preserve {
                                application_work.refuse_peers();
                            }
                            let left = handoff_deadline.saturating_duration_since(now);
                            settle_deadline = Some(now + left / 2);
                            continue;
                        }
                        Some(deadline) if finished || now >= deadline => break true,
                        Some(_) => {}
                    }
                }
            }
            crate::asyncrt::select! {
                _ = tokio::time::sleep_until(pre_drain_deadline), if admitted.is_none() => {
                    admitted = Some(false);
                }
                _ = tokio::time::sleep_until(handoff_deadline) => break false,
                _ = pre_drain_tick.tick() => {}
                connection = shutdown_connection_rx.recv() => {
                    let Some(connection) = connection else {
                        anyhow::bail!("shutdown listener tasks stopped during pre-drain");
                    };
                    drain_connections.push(serve_http_connection(
                        connection.stream,
                        connection.surface,
                        app.clone(),
                        shutdown_tx.clone(),
                        drain_connection.clone(),
                        connection_grace,
                    ));
                    #[cfg(all(test, cellule_internal_tests))]
                    if connection.recovered_after_error {
                        shutdown_accept_failure_recovered_for_test = true;
                    }
                    let _ = connection.received.send(());
                }
                Some(_) = drain_connections.next(), if !drain_connections.is_empty() => {}
                Some(()) = accepted_calls.next(), if !accepted_calls.is_empty() => {}
                call = receive_ingress(&mut external_ingress), if external_ingress.is_some() => {
                    match call {
                        Some(call) => ingress_calls.push(on_runtime(call.dispatch(app.clone()))),
                        None => external_ingress = None,
                    }
                }
                Some(()) = ingress_calls.next(), if !ingress_calls.is_empty() => {}
                Some(_) = connections.next(), if !connections.is_empty() => {}
                call = do_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("Durable Object call channel closed during shutdown pre-drain");
                    };
                    do_calls.push(on_runtime(dispatch_do_call(app.clone(), call)));
                }
                Some(_) = do_calls.next(), if !do_calls.is_empty() => {}
                req = gate_rx.recv() => {
                    let Some(req) = req else {
                        anyhow::bail!("output-gate channel closed during shutdown pre-drain");
                    };
                    gate_calls.push(on_runtime(dispatch_gate(app.clone(), req)));
                }
                Some(_) = gate_calls.next(), if !gate_calls.is_empty() => {}
                call = service_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("service call channel closed during shutdown pre-drain");
                    };
                    service_calls.push(on_runtime(dispatch_service_call(app.clone(), call)));
                }
                call = service_rpc_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("service RPC channel closed during shutdown pre-drain");
                    };
                    service_calls.push(on_runtime(dispatch_service_rpc(app.clone(), call)));
                }
                Some(_) = service_calls.next(), if !service_calls.is_empty() => {}
                facet = facet_rx.recv() => {
                    let Some(facet) = facet else {
                        anyhow::bail!("facet dispatch channel closed");
                    };
                    facet_calls.push(on_runtime(dispatch_facet(app.clone(), facet)));
                }
                Some(()) = facet_calls.next(), if !facet_calls.is_empty() => {}
                call = queue_dispatch_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("Queue dispatch channel closed during shutdown pre-drain");
                    };
                    queue_calls.push(on_runtime(dispatch_queue_batch(app.clone(), call)));
                }
                Some(_) = queue_calls.next(), if !queue_calls.is_empty() => {}
                call = rpc_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("Durable Object RPC channel closed during shutdown pre-drain");
                    };
                    do_calls.push(on_runtime(dispatch_rpc_call(app.clone(), call)));
                }
                call = asset_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("asset call channel closed during shutdown pre-drain");
                    };
                    asset_calls.push(on_runtime(dispatch_asset_call(app.clone(), call)));
                }
                Some(_) = asset_calls.next(), if !asset_calls.is_empty() => {}
                socket = websocket_rx.recv() => {
                    let Some(socket) = socket else {
                        anyhow::bail!("WebSocket channel closed during shutdown pre-drain");
                    };
                    websockets.push(on_runtime(socket));
                }
                outbound = outbound_ws_rx.recv() => {
                    let Some(outbound) = outbound else {
                        anyhow::bail!("outbound WebSocket channel closed during shutdown pre-drain");
                    };
                    let app = app.clone();
                    websockets.push(on_runtime(async move {
                        if let Err(error) = outbound_websocket_task(app, outbound).await {
                            tracing::warn!("cellule outbound WebSocket failed: {error:#}");
                        }
                    }));
                }
                Some(_) = websockets.next(), if !websockets.is_empty() => {}
                report = fence_rx.recv() => return Ok(fence_outcome(report)),
                actor_exit = actor_exit_rx.recv() => {
                    return Ok(core_outcome(actor_exit));
                }
            }
        };
        if !admitted_drained {
            tracing::warn!(
                event = "shutdown_pre_drain_forced",
                public_in_flight = app.public_in_flight(),
                accepted_events = application_work.cohort_pending(accepted_events),
                accepted_calls = accepted_calls.len(),
                application_events = application_work.snapshot().pending_events,
                late_requests = application_work.late_requests(),
                do_calls = do_calls.len(),
                gate_calls = gate_calls.len(),
                service_calls = service_calls.len(),
                queue_calls = queue_calls.len(),
                asset_calls = asset_calls.len(),
                grace_ms = stall_window.as_millis(),
                "shutdown reached its accepted-work deadline before changing cell lifecycle"
            );
        }
        // Capture response completion before connection shutdown can cancel
        // an unfinished request and retire its ingress count.
        let ingress_drained = app.public_in_flight() == 0;
        if admitted_drained {
            let message = match shutdown_mode {
                ShutdownMode::Handoff => Message::ReleaseAll,
                ShutdownMode::Preserve => Message::BeginPreserve,
            };
            let _ = app.tx.send(message);
        }
        if shutdown_mode == ShutdownMode::Preserve {
            let _ = connection_drain_tx.send(true);
        }
        // Shared-group sessions do not follow cells: this process owns their
        // transports, so draining ends them and each cell's leader reports
        // the loss through its close callback.
        crate::asyncrt::services()
            .websockets()
            .shared()
            .close_all(1012, "service restart");
        (admitted_drained, ingress_drained)
    };
    // Progress extends the stall deadline, but never the complete process
    // deadline. A deadline-cut cell keeps its durable owner record and follows
    // the same lease-expiry recovery path as an abrupt process loss.
    let mut stall_deadline = bounded_stall_deadline(stall_window, handoff_deadline);
    let mut settled_handoffs = 0;
    let mut process_deadline_fired = false;
    let mut handoff = tokio::time::interval(std::time::Duration::from_millis(50));
    let mut containers_reaped = false;
    super::operations::phase("draining_cells");
    let drained = if !admitted_work_drained {
        false
    } else {
        loop {
            let requests_drained = connections.is_empty()
                && pending_dispatches!() == 0
                && application_work.snapshot().pending_events == 0;
            let shell_drained = requests_drained && websockets.is_empty();
            // The actor can be busy driving an immediate-effect failure loop, so
            // a status request is not itself allowed to bypass the drain deadline.
            let status = before_process_deadline(
                handoff_deadline,
                tokio::time::timeout(std::time::Duration::from_millis(50), app.drain_status()),
            )
            .await
            .and_then(Result::ok);
            if shutdown_mode == ShutdownMode::Handoff
                && status.is_some_and(|status| status.settled_handoffs > settled_handoffs)
            {
                settled_handoffs = status.expect("checked drain status").settled_handoffs;
                stall_deadline = bounded_stall_deadline(stall_window, handoff_deadline);
            }
            // A drain that makes progress can outlive the token TTL, so the
            // holder renews and only a dead holder lets the token lapse.
            let renew_due = drain_token_hold.as_ref().is_some_and(|hold| {
                crate::drain_token::renew_due(hold, crate::ownership_store::now_ms())
            });
            if renew_due {
                let mut lost = false;
                if let (Some(bucket), Some(hold)) = (&fleet_bucket, drain_token_hold.as_mut()) {
                    let Some(renewed) = before_process_deadline(
                        handoff_deadline,
                        crate::drain_token::renew(bucket, &clean_reload_node, hold),
                    )
                    .await
                    else {
                        process_deadline_fired = true;
                        break false;
                    };
                    lost = !renewed;
                }
                if lost {
                    drain_token_hold = None;
                }
            }
            let core_drained = status.is_some_and(|status| match shutdown_mode {
                ShutdownMode::Handoff => {
                    status.occupied == 0
                        && status.activating == 0
                        && status.quiescing == 0
                        && status.evicting == 0
                        && status.releasing == 0
                        && status.adopting == 0
                }
                ShutdownMode::Preserve => status.activating == 0 && status.evicting == 0,
            });
            let completely_drained = match shutdown_mode {
                ShutdownMode::Handoff => {
                    core_drained
                        && pending_dispatches!() == 0
                        && application_work.snapshot().pending_events == 0
                }
                ShutdownMode::Preserve => shell_drained && core_drained,
            };
            if completely_drained {
                break true;
            }
            // A preserve drain keeps its objects resident, so a socket an
            // object holds into its container never ends on its own and
            // the drain would sit out its whole deadline on it (the Sandbox
            // SDK's RPC transport is one such socket). The containers are
            // destroyed at exit anyway; destroying them once every request
            // has answered ends those sockets now.
            if !containers_reaped
                && shutdown_mode == ShutdownMode::Preserve
                && requests_drained
                && core_drained
            {
                containers_reaped = true;
                before_process_deadline(handoff_deadline, crate::container::shutdown()).await;
                continue;
            }
            crate::asyncrt::select! {
                _ = tokio::time::sleep_until(stall_deadline) => {
                    process_deadline_fired = tokio::time::Instant::now() >= handoff_deadline;
                    break false;
                },
                _ = handoff.tick() => {}
                connection = shutdown_connection_rx.recv() => {
                    let Some(connection) = connection else {
                        anyhow::bail!("shutdown listener tasks stopped during drain");
                    };
                    drain_connections.push(serve_http_connection(
                        connection.stream,
                        connection.surface,
                        app.clone(),
                        shutdown_tx.clone(),
                        drain_connection.clone(),
                        connection_grace,
                    ));
                    let _ = connection.received.send(());
                }
                Some(_) = drain_connections.next(), if !drain_connections.is_empty() => {}
                Some(()) = accepted_calls.next(), if !accepted_calls.is_empty() => {}
                call = receive_ingress(&mut external_ingress), if external_ingress.is_some() => {
                    match call {
                        Some(call) => ingress_calls.push(on_runtime(call.dispatch(app.clone()))),
                        None => external_ingress = None,
                    }
                }
                Some(()) = ingress_calls.next(), if !ingress_calls.is_empty() => {}
                Some(_) = connections.next(), if !connections.is_empty() => {}
                call = do_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("Durable Object call channel closed during shutdown");
                    };
                    do_calls.push(on_runtime(dispatch_do_call(app.clone(), call)));
                }
                Some(_) = do_calls.next(), if !do_calls.is_empty() => {}
                req = gate_rx.recv() => {
                    let Some(req) = req else {
                        anyhow::bail!("output-gate channel closed during shutdown");
                    };
                    gate_calls.push(on_runtime(dispatch_gate(app.clone(), req)));
                }
                Some(_) = gate_calls.next(), if !gate_calls.is_empty() => {}
                call = service_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("service call channel closed during shutdown");
                    };
                    service_calls.push(on_runtime(dispatch_service_call(app.clone(), call)));
                }
                call = service_rpc_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("service RPC channel closed during shutdown");
                    };
                    service_calls.push(on_runtime(dispatch_service_rpc(app.clone(), call)));
                }
                Some(_) = service_calls.next(), if !service_calls.is_empty() => {}
                facet = facet_rx.recv() => {
                    let Some(facet) = facet else {
                        anyhow::bail!("facet dispatch channel closed");
                    };
                    facet_calls.push(on_runtime(dispatch_facet(app.clone(), facet)));
                }
                Some(()) = facet_calls.next(), if !facet_calls.is_empty() => {}
                call = queue_dispatch_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("Queue dispatch channel closed during shutdown");
                    };
                    queue_calls.push(on_runtime(dispatch_queue_batch(app.clone(), call)));
                }
                Some(_) = queue_calls.next(), if !queue_calls.is_empty() => {}
                call = rpc_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("Durable Object RPC channel closed during shutdown");
                    };
                    do_calls.push(on_runtime(dispatch_rpc_call(app.clone(), call)));
                }
                call = asset_call_rx.recv() => {
                    let Some(call) = call else {
                        anyhow::bail!("asset call channel closed during shutdown");
                    };
                    asset_calls.push(on_runtime(dispatch_asset_call(app.clone(), call)));
                }
                Some(_) = asset_calls.next(), if !asset_calls.is_empty() => {}
                socket = websocket_rx.recv() => {
                    let Some(socket) = socket else {
                        anyhow::bail!("WebSocket channel closed during shutdown");
                    };
                    websockets.push(on_runtime(socket));
                }
                outbound = outbound_ws_rx.recv() => {
                    let Some(outbound) = outbound else {
                        anyhow::bail!("outbound WebSocket channel closed during shutdown");
                    };
                    let app = app.clone();
                    websockets.push(on_runtime(async move {
                        if let Err(error) = outbound_websocket_task(app, outbound).await {
                            tracing::warn!("cellule outbound WebSocket failed: {error:#}");
                        }
                    }));
                }
                Some(_) = websockets.next(), if !websockets.is_empty() => {}
                report = fence_rx.recv() => return Ok(fence_outcome(report)),
                actor_exit = actor_exit_rx.recv() => {
                    return Ok(core_outcome(actor_exit));
                }
            }
        }
    };
    let _ = connection_drain_tx.send(true);
    let _ = drain_connection_tx.send(true);
    // Release the token whether or not the drain completed: the process is
    // about to exit either way, and the next donor must not wait out the TTL.
    // The connection flush below needs nothing from the token, so releasing
    // first keeps the next donor off the TTL during the flush grace.
    if let (Some(bucket), Some(hold)) = (&fleet_bucket, drain_token_hold.take()) {
        if before_process_deadline(
            process_deadline,
            crate::drain_token::release(bucket, &clean_reload_node, hold),
        )
        .await
        .is_none()
        {
            tracing::warn!(
                event = "drain_token_release_deadline",
                "the process deadline skipped or cancelled the drain token release; the TTL bounds the residue"
            );
        }
    }
    #[cfg(all(test, cellule_internal_tests))]
    shutdown_accept_failure_test_checkpoint(
        shutdown_accept_failure_test_active,
        "drain token release finished",
    );
    if !admitted_work_drained {
        tracing::error!(
            event = "shutdown_handoff_not_started",
            drain_ms,
            admitted_public = app.public_in_flight(),
            "the shutdown pre-drain did not finish"
        );
    } else if !drained && shutdown_mode == ShutdownMode::Handoff {
        let drain_state = before_process_deadline(
            process_deadline,
            tokio::time::timeout(std::time::Duration::from_millis(50), app.snapshot()),
        )
        .await
        .and_then(Result::ok)
        .unwrap_or_else(|| "{\"error\":\"process_deadline\"}".to_string());
        match before_process_deadline(
            process_deadline,
            tokio::time::timeout(
                std::time::Duration::from_millis(50),
                app.drain_status(),
            ),
        )
        .await
        .and_then(Result::ok)
        {
            Some(status) => tracing::error!(
                event = "shutdown_handoff_stalled",
                drain_ms,
                shutdown_total_ms,
                process_deadline_fired,
                occupied = status.occupied,
                activating = status.activating,
                quiescing = status.quiescing,
                evicting = status.evicting,
                releasing = status.releasing,
                adopting = status.adopting,
                handed_off = status.handed_off,
                settled_handoffs = status.settled_handoffs,
                drain_state,
                "the shutdown handoff made no progress"
            ),
            None => tracing::error!(
                event = "shutdown_handoff_stalled",
                drain_ms,
                shutdown_total_ms,
                process_deadline_fired,
                drain_state,
                "the shutdown handoff made no observable progress because the core status was unavailable"
            ),
        }
    } else if !drained {
        tracing::warn!(
            "cellule preserve drain reached its {drain_ms}ms deadline: connections={} do_calls={} gate_calls={} service_calls={} queue_calls={} asset_calls={} websockets={}",
            connections.len(),
            do_calls.len(),
            gate_calls.len(),
            service_calls.len(),
            queue_calls.len(),
            asset_calls.len(),
            websockets.len(),
        );
    }
    // Let accepted connections finish their current responses before returning
    // to the host supervisor. A quiet node can drain in milliseconds; without
    // this wait, the supervisor could close the domain while a diagnostic
    // response or WebSocket close frame is still being written. The watches
    // above already told each connection to close after the response it is
    // serving, so this drains fast; the grace only bounds a stuck peer. The
    // dispatch sets (do_calls, gate_calls, service_calls, asset_calls) run on
    // the runtime, so a response that depends on one can still arrive within
    // the grace. Nothing new reaches a cell here: /state, /health, and
    // /peer/abort answer from the shell.
    // The backstop for a handoff cut by its deadline: a cell left behind
    // must not leave its container running until the next start of this
    // node reaps it. Idempotent after the preserve drain's own call.
    before_process_deadline(process_deadline, crate::container::shutdown()).await;
    let flush_connections = async {
        while drain_connections.next().await.is_some() {}
        while connections.next().await.is_some() {}
        while websockets.next().await.is_some() {}
    };
    flush_shutdown_connections(
        process_deadline,
        crate::ws_registry::ws_await_all_flushes(),
        flush_connections,
    )
    .await;
    // Retaining shutdown must publish each resident cell's final per-cell
    // position before the log seal scans retained bundles. Bundle credits prove
    // bucket durability, but do not satisfy the seal's per-cell coverage guard.
    // Admission and application work are already drained; the certificate is
    // still withheld until the subsequent durability quiesce succeeds.
    let prepared_reload = if drained && shutdown_mode == ShutdownMode::Preserve {
        let presence = before_process_deadline(process_deadline, app.presence()).await;
        match (&app.runtime, presence) {
            (Some(runtime), Some(Some(presence))) => {
                before_process_deadline(
                    process_deadline,
                    runtime.prepare_clean_reload(&presence.cells),
                )
                .await
            }
            (_, Some(None)) | (None, Some(Some(_))) => Some(Err(anyhow::anyhow!(
                "clean reload requires a runtime and a resident snapshot"
            ))),
            (_, None) => None,
        }
    } else {
        None
    };
    // The graceful-shutdown drain point: seal our node-log record so the
    // next incarnation starts with no gather. Guarded inside — it seals
    // only when every shipped frame is bucket-covered.
    super::operations::phase("closing_durability");
    let durability_quiesced = if let Some(owner) = &mut durability_owner {
        let remaining = process_deadline.saturating_duration_since(tokio::time::Instant::now());
        let completed = if remaining.is_zero() {
            owner.stop_local_now();
            false
        } else {
            owner.quiesce_and_seal_within(remaining).await
        };
        if !completed {
            tracing::warn!("cellule durability quiesce exceeded the process deadline");
        }
        completed
    } else {
        true
    };
    #[cfg(all(test, cellule_internal_tests))]
    shutdown_accept_failure_test_checkpoint(
        shutdown_accept_failure_test_active,
        "durability quiesce finished",
    );
    // Preparation captures and uploads each stopped cell's exact database
    // position. A failed proof abandons the marker and leaves normal startup
    // to reconcile the preserved files against bucket coverage.
    let mut clean_reload_prepared = false;
    if clean_reload_is_eligible(durability_quiesced, drained, shutdown_mode) {
        match prepared_reload {
            Some(Ok(pruned)) => {
                match before_process_deadline(process_deadline, app.healthy()).await {
                    Some(true) => match crate::runtime::write_clean_reload_marker(
                        &data_dir,
                        &clean_reload_node,
                        &process_generation,
                    ) {
                        Ok(()) => {
                            clean_reload_prepared = true;
                            tracing::info!(
                                event = "clean_reload_prepared",
                                stale_live_databases_pruned = pruned,
                                "prepared local cells for an exact-generation reload"
                            );
                        }
                        Err(error) => tracing::warn!(
                            event = "clean_reload_abandoned",
                            %error,
                            "could not publish the clean local reload certificate"
                        ),
                    },
                    Some(false) => tracing::warn!(
                        event = "clean_reload_abandoned",
                        "node authority was lost while local cells were closing"
                    ),
                    None => tracing::warn!(
                        event = "clean_reload_abandoned",
                        "the process deadline skipped the final authority check"
                    ),
                }
            }
            Some(Err(error)) => tracing::warn!(
                event = "clean_reload_abandoned",
                %error,
                "local reload preparation failed; replacement will use normal recovery"
            ),
            None => tracing::warn!(
                event = "clean_reload_abandoned",
                "local reload preparation exceeded the shutdown deadline"
            ),
        }
    }
    let local_durability_closed = if let Some(owner) = &mut durability_owner {
        let remaining = process_deadline.saturating_duration_since(tokio::time::Instant::now());
        let completed = if remaining.is_zero() {
            owner.stop_local_now();
            false
        } else {
            owner.shutdown_local_within(remaining).await
        };
        if !completed {
            tracing::warn!("cellule local durability shutdown exceeded the node deadline");
        }
        completed
    } else {
        true
    };
    #[cfg(all(test, cellule_internal_tests))]
    shutdown_accept_failure_test_checkpoint(
        shutdown_accept_failure_test_active,
        "local durability shutdown finished",
    );
    // Return the observed proof phases to the host supervisor. A cell cut off
    // by its deadline retains its owner record for ordinary recovery. The
    // enclosing host still owns stopping and joining its execution domain.
    #[cfg(all(test, cellule_internal_tests))]
    shutdown_accept_failure_test_checkpoint(
        shutdown_accept_failure_test_active,
        "final log flush reached",
    );
    let remaining_work = application_work.snapshot();
    Ok(NodeOutcome::Stopped(ShutdownReport {
        raft: None,
        mode: shutdown_mode,
        ingress_drained: ingress_drained_before_cut && app.public_in_flight() == 0,
        application_work_drained: admitted_work_drained
            && drained
            && remaining_work.pending_events == 0,
        pending_application_events: remaining_work.pending_events,
        cells_drained: drained,
        pending_dispatches: pending_dispatches!(),
        log_quiesced: durability_quiesced,
        local_durability_closed,
        clean_reload_prepared,
        drain_timed_out: !admitted_work_drained || !drained,
        deadline_elapsed: process_deadline_fired || tokio::time::Instant::now() >= process_deadline,
        // The core renews until its domain joins, so only the host can read
        // the final bound (`HostServices::report_node_lease`).
        node_lease_expires_ms: None,
    }))
}

#[cfg(all(test, not(cellule_internal_tests)))]
#[path = "driver_tests.rs"]
mod tests;

/// Run one dispatch on the runtime, and wait for it here.
///
/// The driver is one task. Dispatches polled inside it would share one core,
/// so routing and reply work would limit the whole node. The wait keeps the
/// pending count exact, because it ends after the dispatch dropped everything
/// it held. Dropping the wait cancels the dispatch.
fn on_runtime(dispatch: impl std::future::Future<Output = ()> + Send + 'static) -> DoCallFuture {
    struct CancelOnDrop(crate::asyncrt::TaskHandle<()>);

    impl Drop for CancelOnDrop {
        fn drop(&mut self) {
            self.0.abort();
        }
    }

    // A domain that closes during this poll refuses the dispatch. Its caller
    // sees a closed reply channel, as after any other cancellation.
    let task = crate::asyncrt::try_spawn(dispatch).map(CancelOnDrop);
    Box::pin(async move {
        let Ok(mut task) = task else { return };
        if let Err(error) = (&mut task.0).await {
            assert!(task.0.was_cancelled(), "a dispatch panicked: {error}");
        }
    })
}

async fn receive_ingress(
    receiver: &mut Option<mpsc::UnboundedReceiver<super::ingress::IngressCall>>,
) -> Option<super::ingress::IngressCall> {
    match receiver {
        Some(receiver) => receiver.recv().await,
        None => std::future::pending().await,
    }
}
