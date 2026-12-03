// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Authenticated physical group observation for the guest storage voter.
use crate::configuration::{Config, Namespace, TIMEOUT};
use crate::guest_storage_archive as archive;
use anyhow::Result;
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use cellar::sdk::{consensus::RaftCells, ExecutionDomain};
use serde::Serialize;
use std::{sync::Arc, time::Duration};
use subtle::ConstantTimeEq as _;
use tokio::{
    runtime::Runtime,
    sync::{oneshot, Mutex},
    task::JoinHandle,
};

pub use archive::ArchiveLocation;

/// Supplied only after the fixture's host has opened its retained group.
pub struct Ready {
    pub service: RaftCells,
    pub archive: Option<ArchiveLocation>,
}

struct Observer {
    config: Arc<Config>,
    service: RaftCells,
    authorization: String,
    archive: Option<ArchiveLocation>,
    archive_owner: Arc<ExecutionDomain>,
    archive_admission: Arc<Mutex<()>>,
}

impl Observer {
    fn authorize(&self, headers: &HeaderMap) -> Result<(), StatusCode> {
        let mut supplied = headers.get_all("authorization").iter();
        match (supplied.next(), supplied.next()) {
            (Some(value), None)
                if bool::from(value.as_bytes().ct_eq(self.authorization.as_bytes())) =>
            {
                Ok(())
            }
            _ => Err(StatusCode::UNAUTHORIZED),
        }
    }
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
    observer.authorize(&headers)?;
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

#[derive(Serialize)]
struct LifecycleOwner {
    slot: usize,
    history: String,
    member: u64,
    leader: u64,
    term: u64,
    applied: u64,
    cells: u32,
    ready: bool,
}

async fn observe_lifecycle_owner(
    State(observer): State<Arc<Observer>>,
    headers: HeaderMap,
) -> Result<Json<LifecycleOwner>, StatusCode> {
    observer.authorize(&headers)?;
    let unavailable = |_| StatusCode::SERVICE_UNAVAILABLE;
    let history = Namespace::Probe.group().map_err(unavailable)?;
    let local = observer
        .config
        .peer(observer.config.slot)
        .map_err(unavailable)?;
    let observation = observer
        .service
        .group(history)
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .observe(TIMEOUT)
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let Some(leader) = observation.status.leader else {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    };
    let replica = observation.replica;
    if (replica.node, replica.disk, replica.process) != (local.node, local.disk, local.process)
        || replica.scope != history
    {
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    Ok(Json(LifecycleOwner {
        slot: observer.config.slot,
        history: format!(
            "probe/{}/{}",
            hex::encode(history.group.bytes()),
            hex::encode(history.incarnation.bytes())
        ),
        member: replica.member.get(),
        leader,
        term: observation.status.term.get(),
        applied: observation.status.applied.index.get(),
        cells: observation.cells,
        ready: observation.status.ready,
    }))
}

async fn observe_archive(
    State(observer): State<Arc<Observer>>,
    Path(stage): Path<archive::Stage>,
    headers: HeaderMap,
) -> Result<Json<archive::Evidence>, StatusCode> {
    observer.authorize(&headers)?;
    let location = observer.archive.clone().ok_or(StatusCode::NOT_FOUND)?;
    let permit = observer
        .archive_admission
        .clone()
        .try_lock_owned()
        .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
    let owner = observer.archive_owner.clone();
    let task = observer
        .archive_owner
        .spawn({
            let observer = observer.clone();
            async move {
                // A disconnected caller cannot start another acquisition. The
                // observer owns the entered work and joins it on shutdown.
                let _permit = permit;
                archive::observe(
                    &owner,
                    &observer.config,
                    &observer.service,
                    &location,
                    stage,
                )
                .await
            }
        })
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let evidence = tokio::time::timeout(Duration::from_secs(20), task)
        .await
        .map_err(|_| StatusCode::GATEWAY_TIMEOUT)?
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(evidence))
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
    pub fn prepare(config: Arc<Config>) -> Result<(Self, oneshot::Sender<Ready>)> {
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
            let Ready { service, archive } = tokio::select! {
                result = ready => match result {
                    Ok(service) => service,
                    Err(_) => return Ok(()),
                },
                _ = &mut stopping => return Ok(()),
            };
            let listener = tokio::net::TcpListener::from_std(listener)?;
            let archive_owner = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
            let archive_admission = Arc::new(Mutex::new(()));
            let state = Arc::new(Observer {
                config,
                service,
                authorization,
                archive,
                archive_owner: archive_owner.clone(),
                archive_admission: archive_admission.clone(),
            });
            let router = Router::new()
                .route("/observe", get(observe))
                .route("/observe/lifecycle-owner", get(observe_lifecycle_owner))
                .route("/observe/archive/{stage}", post(observe_archive))
                .with_state(state);
            let result = axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    let _ = stopping.await;
                })
                .await;
            // Entered verification must release its hold and private stores
            // even if the authenticated HTTP caller left or timed out.
            let _archive = archive_admission.lock().await;
            archive_owner.shutdown().await;
            result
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
