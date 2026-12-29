// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Opt-in signed loopback comparison. Each sample gets a fresh follower
//! session and reopens its log before reporting throughput.
use super::*;
use axum::{body::Body, http::StatusCode, response::Response};
use cellule::node_log::{decode_append, encode_append, serve_log_stream, AppendReq};
use std::{path::Path, time::Instant};

const APPENDS: u64 = 128;
const PAYLOAD: usize = 4096;
const LEADER: &str = "leader/11111111111111111111111111111111/generation";

struct Endpoint {
    auth: PeerAuth,
    domain: Arc<ExecutionDomain>,
    store: Arc<FollowerStore>,
    finished: tokio::sync::mpsc::Sender<Result<()>>,
}

async fn serve(
    axum::extract::State(endpoint): axum::extract::State<Arc<Endpoint>>,
    mut request: axum::extract::Request,
) -> Result<Response, StatusCode> {
    let upgrade = hyper::upgrade::on(&mut request);
    let (parts, body) = request.into_parts();
    let body = axum::body::to_bytes(body, 1 << 20)
        .await
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let path = parts.uri.path();
    endpoint
        .auth
        .verify(&parts.method, path, &parts.headers, &body, "follower")
        .map_err(|e| e.status())?;
    let response = Response::builder().header(RESPONSE_VERSION_HEADER, PROTOCOL_VERSION_TEXT);
    match path {
        "/peer/log/append" => {
            let req = decode_append(&body).map_err(|_| StatusCode::BAD_REQUEST)?;
            let answer = endpoint
                .domain
                .run(endpoint.store.append(req))
                .await
                .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
            response.body(Body::from(serde_json::to_vec(&answer).unwrap()))
        }
        "/peer/log/stream" => {
            let store = endpoint.store.clone();
            let finished = endpoint.finished.clone();
            endpoint
                .domain
                .spawn(async move {
                    let result = async {
                        let io = hyper_util::rt::TokioIo::new(upgrade.await?);
                        serve_log_stream(io, store).await
                    }
                    .await;
                    let _ = finished.send(result).await;
                })
                .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
                .detach();
            response
                .status(StatusCode::SWITCHING_PROTOCOLS)
                .header("connection", "upgrade")
                .header("upgrade", "cellule-log-stream")
                .body(Body::empty())
        }
        _ => return Err(StatusCode::NOT_FOUND),
    }
    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
}

fn frame(seq: u64) -> Vec<u8> {
    encode_append(&AppendReq {
        leader: LEADER.into(),
        epoch: 7,
        truncate_to: 0,
        entries: vec![Entry {
            seq,
            cell: "test".into(),
            cell_epoch: 1,
            txid: seq,
            bytes: vec![seq as u8; PAYLOAD],
        }],
    })
}

async fn sample(root: &Path, domain: &Arc<ExecutionDomain>, window: usize) -> Result<()> {
    let key = [42; 32];
    let store = Arc::new(FollowerStore::new(root, None, "follower"));
    store.persist(
        LEADER,
        FollowerState {
            fragment_epoch: 7,
            base: 0,
            end: 0,
            sealed_to: 0,
        },
    )?;
    let (finished, mut close) = tokio::sync::mpsc::channel(1);
    let endpoint = Arc::new(Endpoint {
        auth: PeerAuth::new(key, "follower")?,
        domain: domain.clone(),
        store,
        finished,
    });
    let router = axum::Router::new().fallback(serve).with_state(endpoint);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?.to_string();
    let client = || reqwest::Client::builder().http1_only().no_proxy().build();
    let transport = SignedPeerTransport::from_clients(
        client()?,
        client()?,
        Arc::new(PeerAuth::new(key, "leader")?),
    );
    let server = tokio::spawn(async move { axum::serve(listener, router).await });
    let run = async {
        let mut stream = if window == 0 {
            None
        } else {
            Some(
                transport
                    .open_stream("follower", &addr, "/peer/log/stream")
                    .await?,
            )
        };
        // Establish the connection and sync the first namespace outside
        // the timed interval. Both modes prove the same number of entries.
        let mut started = Instant::now();
        let mut latencies = Vec::new();
        let width = window.max(1) as u64;
        for first in (1..=APPENDS + 1).step_by(width as usize) {
            let before = Instant::now();
            if let Some(io) = stream.as_mut() {
                for seq in first..first + width {
                    write_frame(io, &frame(seq)).await?;
                }
                for seq in first..first + width {
                    let reply = read_frame(io)
                        .await?
                        .ok_or_else(|| anyhow::anyhow!("stream closed early"))?;
                    let ack: AppendResp = serde_json::from_slice(&reply)?;
                    ensure!(
                        ack.ok && ack.epoch == Some(7) && ack.end >= seq,
                        "bad stream proof for {seq}"
                    );
                }
            } else {
                let reply = transport
                    .post(
                        "follower",
                        &addr,
                        "/peer/log/append",
                        frame(first),
                        Some(Duration::from_secs(10)),
                    )
                    .await?;
                let ack: AppendResp = serde_json::from_slice(&reply)?;
                ensure!(
                    ack.ok && ack.epoch == Some(7) && ack.end >= first,
                    "bad HTTP proof for {first}"
                );
            }
            if first == 1 {
                started = Instant::now();
            } else {
                latencies.push(before.elapsed().as_micros());
            }
        }
        let elapsed = started.elapsed();
        if let Some(io) = stream {
            drop(io);
            close
                .recv()
                .await
                .ok_or_else(|| anyhow::anyhow!("missing stream close"))??;
        }
        let recovered = FollowerStore::new(root, None, "follower")
            .tail(&TailReq {
                leader: LEADER.into(),
            })
            .await?;
        ensure!(recovered.range.complete && recovered.range.end == APPENDS + width);
        ensure!(recovered.entries.len() as u64 == APPENDS + width);
        for (seq, entry) in (1..).zip(recovered.entries) {
            ensure!(entry.seq == seq && entry.bytes == vec![seq as u8; PAYLOAD]);
        }
        let mut batches = 0;
        for file in std::fs::read_dir(root.join("peerlog").join(LEADER))? {
            if file?.path().extension().is_some_and(|ext| ext == "batch") {
                batches += 1;
            }
        }
        latencies.sort_unstable();
        eprintln!("transport={} window={width} n={APPENDS} bytes={PAYLOAD} elapsed_us={} window_p50_us={} window_p95_us={} batches_with_warmup={batches}",
            if window==0 {"http"} else {"stream"},elapsed.as_micros(),latencies[latencies.len()/2],latencies[(latencies.len()*95).div_ceil(100)-1]);
        Ok::<_, anyhow::Error>(())
    };
    let outcome = tokio::time::timeout(Duration::from_secs(60), run).await;
    server.abort();
    let _ = server.await;
    outcome?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "local signed transport benchmark with filesystem barriers"]
async fn signed_follower_transport_comparison() -> Result<()> {
    let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
    let result = domain
        .run(async {
            for order in [[0, 1, 8], [1, 8, 0], [8, 0, 1]] {
                for window in order {
                    let dir = tempfile::tempdir()?;
                    sample(dir.path(), &domain, window).await?;
                }
            }
            Ok::<_, anyhow::Error>(())
        })
        .await;
    domain.shutdown().await;
    result?
}
