// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exercise refused calls through the real authenticated peer tunnel.
use super::*;
use std::time::Duration;

pub(super) fn app(name: &str) -> anyhow::Result<(AppHandle, mpsc::UnboundedReceiver<Message>)> {
    let (tx, messages) = mpsc::unbounded_channel();
    let (websockets, _) = mpsc::unbounded_channel();
    Ok((
        AppHandle {
            tx,
            runtime: None,
            #[cfg(all(test, cellule_internal_tests))]
            scripted_activity_host: None,
            reload: crate::generation::reload_channel().0,
            peer_http: reqwest::Client::builder().no_proxy().build()?,
            peer_auth: Arc::new(PeerAuth::new([0; 32], name)?),
            advertise: "127.0.0.1:1".into(),
            websockets,
            max_outbound_websockets: 1,
            draining: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            fleet_ready: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            public_in_flight: Arc::new(AtomicUsize::new(0)),
            drain_pins: Default::default(),
            follower: None,
            trust_forwarded_headers: false,
            expose_errors: false,
            max_request_body_bytes: 1024,
            operation_deadline_ms: 80,
        },
        messages,
    ))
}

/// Accept the tunnels of `peer` until its domain closes. Returns its address.
async fn serve(peer: AppHandle) -> anyhow::Result<String> {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let address = listener.local_addr()?.to_string();
    crate::asyncrt::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let app = peer.clone();
            crate::asyncrt::spawn(async move {
                let service = service_fn(move |request| {
                    let reply = peer_tunnel::accept(request, app.clone());
                    async move { Ok::<_, Infallible>(reply) }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .with_upgrades()
                    .await;
            })
            .detach();
        }
    })
    .detach();
    Ok(address)
}

fn fetch(
    body: crate::engine_api::RequestBody,
) -> (
    DoCallReq,
    oneshot::Receiver<anyhow::Result<crate::engine_api::HttpResponse>>,
) {
    let (reply, receive) = oneshot::channel();
    let call = DoCallReq {
        request_id: None,
        cancel: None,
        deliver_abort_to_handler: false,
        scope: "Order:a".into(),
        name: None,
        url: "http://test/mutation".into(),
        method: "POST".into(),
        body_guard: crate::http_streams::RequestBodyGuard::of(&body),
        body,
        headers: vec![],
        reply,
        order: None,
        parent: None,
    };
    (call, receive)
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Call {
    Fetch,
    Upload,
    Rpc,
}

async fn dispatch(app: AppHandle, call: Call) -> anyhow::Result<()> {
    if call == Call::Rpc {
        let (reply, receive) = oneshot::channel();
        let call = RpcCallReq {
            reservation: None,
            parent_cancellation: None,
            signal: None,
            deadline_ms: None,
            authority: None,
            request_id: None,
            cancel: None,
            scope: "Order:a".into(),
            name: None,
            method: "place".into(),
            args: crate::engine_api::RpcData::Json("[]".into()),
            reply,
        };
        dispatch_rpc_call(app, call).await;
        return receive.await?.map(drop);
    }
    let (call, receive) = fetch(if call == Call::Upload {
        let parts = futures_util::stream::iter([Ok(b"mutation".to_vec())]);
        let stream = crate::http_streams::register_body_stream(Box::pin(parts));
        crate::engine_api::RequestBody::Stream(stream.map_err(anyhow::Error::msg)?)
    } else {
        crate::engine_api::RequestBody::Bytes(Bytes::from_static(b"mutation"))
    });
    dispatch_do_call(app, call).await;
    let status = receive.await??.status;
    anyhow::ensure!(status < 400, "answered with {status}");
    Ok(())
}

/// An application host. A node looks up the owner of an RPC only if it has one.
fn host(data_dir: &std::path::Path) -> anyhow::Result<RuntimeManager> {
    use crate::application::{Application, Output, Registry};
    let script = "idle".to_string();
    let deployment = fleet::LoadedDeployment {
        event_streams: vec![],
        native: None,
        options: WorkerConfigOptions {
            stream_bindings: vec![],
            src: String::new(),
            script_name: script.clone(),
            do_classes: vec![],
            bindings: vec![],
            blob_bindings: vec![],
            sql_bindings: vec![],
            kv_bindings: vec![],
            queue_bindings: vec![],
            queue_consumers: vec![],
            workflow_bindings: vec![],
            vars: vec![],
            node: "peer".into(),
            modules: vec![],
            compat: Compat::default(),
        },
        script_name: script.clone(),
        version: "test".into(),
        prefix: "idle/".into(),
        asset_binding: None,
        loader_bindings: vec![],
        assets: None,
        services: vec![],
        crons: vec![],
        cron_revision: None,
        containers: vec![],
        fence_image: None,
        container_images: vec![],
    };
    let application = Registry::new(|_, _| Box::pin(async { Ok(Output::Done) }));
    let application: Arc<dyn Application> = Arc::new(application);
    let generation = Generation::build_native(
        FIRST_GENERATION,
        DeploymentGraph::single(deployment),
        GenerationOptions {
            node: "peer".into(),
            region: "test".into(),
        },
        std::collections::HashMap::from([(script, application)]),
    )?;
    RuntimeManager::start(
        generation,
        RuntimeOptions {
            data_dir: data_dir.into(),
            replication: None,
            wake: None,
            alarm_observer: Arc::new(|_, _| {}),
            node: "peer".into(),
            region: "test".into(),
            bucket: None,
        },
    )
}

/// What one call asked of the routes of its own node and of the node behind them.
#[derive(Debug, Default, PartialEq)]
struct Traffic {
    lookups: usize,
    discarded: Vec<u64>,
    doubted: Vec<u64>,
    placements: Vec<bool>,
}

/// Route a call to a live peer that refuses it. Every further lookup fails.
async fn refuse(
    host: &RuntimeManager,
    call: Call,
    epoch: u64,
    peer_protocol: u16,
    refusal: Result<(), RequestError>,
) -> anyhow::Result<Traffic> {
    let (mut origin, mut routes) = app("origin")?;
    let (mut peer, mut requests) = app("peer")?;
    peer.runtime = Some(host.clone());
    origin.operation_deadline_ms = 10_000;
    peer.operation_deadline_ms = 10_000;
    let route = Route::Remote {
        node: "peer".into(),
        addr: serve(peer).await?,
        epoch,
        peer_protocol,
        capacity_sample_ms: (epoch == 0).then_some(100),
    };
    let elsewhere = route.clone();
    let asked = crate::asyncrt::spawn(async move {
        let mut placements = Vec::new();
        while let Some(message) = requests.recv().await {
            let Message::Request {
                request,
                capacity_handoff,
                reply,
                ..
            } = message
            else {
                continue;
            };
            placements.push(capacity_handoff);
            let route = elsewhere.clone();
            let _ = reply.send(refusal.map(|()| Routed { request, route }));
            break;
        }
        placements
    });
    let routing = crate::asyncrt::spawn(async move {
        let mut traffic = Traffic::default();
        while let Some(message) = routes.recv().await {
            match message {
                Message::Request { request, reply, .. } => {
                    traffic.lookups += 1;
                    let _ = reply.send(if traffic.lookups == 1 {
                        let route = route.clone();
                        Ok(Routed { request, route })
                    } else {
                        Err(RequestError::RuntimeFailed)
                    });
                }
                Message::InvalidateRemote { epoch, reply, .. } => {
                    traffic.discarded.push(epoch);
                    let _ = reply.send(());
                }
                Message::DoubtRemote { epoch, .. } => traffic.doubted.push(epoch),
                _ => {}
            }
        }
        traffic
    });
    let outcome = dispatch(origin, call).await;
    anyhow::ensure!(outcome.is_err(), "the refused {call:?} succeeded");
    // The origin is gone, so its channel closes behind the last message.
    let mut traffic = routing.await?;
    if peer_protocol == peer_auth::PROTOCOL_VERSION {
        let asked = crate::asyncrt::timeout(Duration::from_secs(10), asked);
        traffic.placements = asked.await.context("the peer asked for no owner")??;
    }
    Ok(traffic)
}

#[tokio::test]
async fn a_refused_call_discards_its_route_even_when_it_cannot_be_replayed() -> anyhow::Result<()> {
    let directory = tempfile::tempdir()?;
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let host = &host(directory.path())?;
            let current = peer_auth::PROTOCOL_VERSION;
            for call in [Call::Fetch, Call::Upload, Call::Rpc] {
                let lookups = if call == Call::Upload { 1 } else { 2 };
                // Another node owns the cell, or this one is about to stop. A
                // call that waits for the owner to change asks before and after.
                for refusal in [Ok(()), Err(RequestError::NodeUnavailable)] {
                    let expected = Traffic {
                        lookups,
                        discarded: vec![7; lookups],
                        doubted: vec![],
                        placements: vec![false],
                    };
                    let traffic = refuse(host, call, 7, current, refusal).await?;
                    assert_eq!(traffic, expected, "{call:?} refused with {refusal:?}");
                }
                // The node could not find out who owns the cell.
                let expected = Traffic {
                    lookups: 1,
                    discarded: vec![],
                    doubted: vec![7],
                    placements: vec![false],
                };
                let unknown = Err(RequestError::ResolveFailed);
                let traffic = refuse(host, call, 7, current, unknown).await?;
                assert_eq!(traffic, expected, "{call:?} to a node without its store");
                let expected = Traffic {
                    lookups: 1,
                    discarded: vec![7],
                    doubted: vec![],
                    placements: vec![],
                };
                let traffic = refuse(host, call, 7, current + 1, Ok(())).await?;
                assert_eq!(traffic, expected, "{call:?} to an incompatible node");
                let expected = Traffic {
                    lookups,
                    discarded: vec![0; if call == Call::Rpc { 2 } else { 1 }],
                    doubted: vec![],
                    placements: vec![true],
                };
                let full = Err(RequestError::CapacityExhausted);
                let traffic = refuse(host, call, 0, current, full).await?;
                assert_eq!(traffic, expected, "{call:?} placed on a full node");
            }
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}

#[tokio::test]
async fn capacity_refusals_stop_at_the_original_fetch_deadline() -> anyhow::Result<()> {
    refused(false).await
}

#[tokio::test]
async fn capacity_refusal_backoff_observes_caller_cancellation() -> anyhow::Result<()> {
    refused(true).await
}

async fn refused(cancel: bool) -> anyhow::Result<()> {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let (mut origin, mut routes) = app("origin")?;
            if cancel {
                origin.operation_deadline_ms = 60_000;
            }
            let (peer, mut requests) = app("peer")?;
            let address = serve(peer).await?;
            let attempts = Arc::new(AtomicUsize::new(0));
            let count = attempts.clone();
            let invalidations = Arc::new(AtomicUsize::new(0));
            let invalidation_count = invalidations.clone();
            let (canceller, cancelled) = oneshot::channel();
            let mut canceller = Some(canceller);
            let actor = crate::asyncrt::spawn(async move {
                while let Some(message) = requests.recv().await {
                    if let Message::Request {
                        reply,
                        capacity_handoff,
                        ..
                    } = message
                    {
                        assert!(capacity_handoff);
                        count.fetch_add(1, Ordering::SeqCst);
                        let _ = reply.send(Err(RequestError::CapacityExhausted));
                    }
                }
            });
            let routing = crate::asyncrt::spawn(async move {
                while let Some(message) = routes.recv().await {
                    match message {
                        Message::Request { request, reply, .. } => {
                            let _ = reply.send(Ok(Routed {
                                request,
                                route: Route::Remote {
                                    node: "peer".into(),
                                    addr: address.clone(),
                                    epoch: 0,
                                    peer_protocol: peer_auth::PROTOCOL_VERSION,
                                    capacity_sample_ms: Some(100),
                                },
                            }));
                        }
                        Message::InvalidateRemote {
                            reply,
                            capacity_sample_ms,
                            ..
                        } => {
                            assert_eq!(capacity_sample_ms, Some(100));
                            invalidation_count.fetch_add(1, Ordering::SeqCst);
                            let _ = reply.send(());
                            if cancel {
                                if let Some(sender) = canceller.take() {
                                    let _ = sender.send(());
                                }
                            }
                        }
                        _ => {}
                    }
                }
            });
            let body = crate::engine_api::RequestBody::Bytes(Bytes::from_static(b"mutation"));
            let (mut call, receive) = fetch(body);
            call.cancel = cancel.then_some(cancelled);
            let outcome =
                crate::asyncrt::timeout(Duration::from_secs(2), dispatch_do_call(origin, call))
                    .await;
            actor.abort();
            routing.abort();
            let _ = actor.await;
            let _ = routing.await;
            outcome.with_context(|| {
                format!(
                    "capacity refusal ignored the original deadline/cancellation: cancel={cancel}, peer_refusals={}, invalidations={}",
                    attempts.load(Ordering::SeqCst),
                    invalidations.load(Ordering::SeqCst)
                )
            })?;
            let error = receive
                .await?
                .err()
                .context("refused request unexpectedly succeeded")?;
            assert!(
                attempts.load(Ordering::SeqCst) > 0,
                "test never reached a capacity refusal"
            );
            if cancel {
                assert!(error.to_string().contains("cancelled"), "{error:#}");
            } else {
                assert!(
                    error
                        .downcast_ref::<crate::engine_api::CellOverloaded>()
                        .is_some(),
                    "{error:#}"
                );
            }
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}
