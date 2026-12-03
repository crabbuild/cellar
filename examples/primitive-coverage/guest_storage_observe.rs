// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Authenticated physical group observation for the guest storage voter.
use crate::configuration::{Config, Namespace, TIMEOUT};
use anyhow::Result;
use axum::{extract::State, http::HeaderMap, http::StatusCode, routing::get, Json, Router};
use cellar::sdk::consensus::RaftCells;
use serde::Serialize;
use std::sync::Arc;
use subtle::ConstantTimeEq as _;
use tokio::{runtime::Runtime, sync::oneshot, task::JoinHandle};

struct Observer {
    config: Arc<Config>,
    service: RaftCells,
    authorization: String,
}

#[derive(Serialize)]
struct Group {
    history: String,
    voters: Vec<u64>,
    cells: u32,
}

#[derive(Serialize)]
struct Observation {
    slot: usize,
    mode: &'static str,
    image: String,
    minimum: String,
    groups: Vec<Group>,
}

async fn observe(
    State(observer): State<Arc<Observer>>,
    headers: HeaderMap,
) -> Result<Json<Observation>, StatusCode> {
    let mut supplied = headers.get_all("authorization").iter();
    if !matches!((supplied.next(), supplied.next()), (Some(value), None)
        if bool::from(value.as_bytes().ct_eq(observer.authorization.as_bytes())))
    {
        return Err(StatusCode::UNAUTHORIZED);
    }
    let unavailable = |_| StatusCode::SERVICE_UNAVAILABLE;
    let local = observer
        .config
        .peer(observer.config.slot)
        .map_err(unavailable)?;
    let mut groups = Vec::new();
    for namespace in [Namespace::Probe, Namespace::Sql] {
        let history = namespace.group().map_err(unavailable)?;
        let handle = observer
            .service
            .group(history)
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let proof = handle
            .quorum_membership(TIMEOUT)
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let replica = proof.replica();
        if (replica.node, replica.disk, replica.process) != (local.node, local.disk, local.process)
        {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        groups.push(Group {
            history: format!(
                "{}/{}/{}",
                namespace.name(),
                hex::encode(replica.scope.group.bytes()),
                hex::encode(replica.scope.incarnation.bytes()),
            ),
            voters: proof.configuration().get_voters().to_vec(),
            cells: proof.root().root().cells(),
        });
    }
    Ok(Json(Observation {
        slot: observer.config.slot,
        mode: "unmanaged",
        image: observer.config.image.clone(),
        minimum: observer.config.minimum.clone(),
        groups,
    }))
}

/// The fixture's observer owns its listener and accepted connections.
pub struct Server {
    runtime: Runtime,
    stop: oneshot::Sender<()>,
    task: JoinHandle<std::io::Result<()>>,
}

impl Server {
    /// Reserve the listener before starting the host. The host supplies the
    /// service when its Raft startup hook runs.
    pub fn prepare(config: Arc<Config>) -> Result<(Self, oneshot::Sender<RaftCells>)> {
        let listener = std::net::TcpListener::bind(config.ingress)?;
        listener.set_nonblocking(true)?;
        let authorization = format!("Bearer {}", config.token()?);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let (bind, ready) = oneshot::channel();
        let (stop, mut stopping) = oneshot::channel();
        let task = runtime.spawn(async move {
            let service = tokio::select! {
                result = ready => match result {
                    Ok(service) => service,
                    Err(_) => return Ok(()),
                },
                _ = &mut stopping => return Ok(()),
            };
            let listener = tokio::net::TcpListener::from_std(listener)?;
            let state = Arc::new(Observer {
                config,
                service,
                authorization,
            });
            let router = Router::new()
                .route("/observe", get(observe))
                .with_state(state);
            axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = stopping.await;
                })
                .await
        });
        Ok((
            Self {
                runtime,
                stop,
                task,
            },
            bind,
        ))
    }

    /// Stop admission and join the server and its connections after Host exits.
    pub fn shutdown(self) -> Result<()> {
        let _ = self.stop.send(());
        self.runtime.block_on(self.task)??;
        Ok(())
    }
}
