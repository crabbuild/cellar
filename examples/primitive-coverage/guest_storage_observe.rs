// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Authenticated physical group observation for the guest storage voter.
#[path = "guest_alarm_observe.rs"]
mod alarm;
#[path = "guest_standby_observe.rs"]
mod standby;

use crate::configuration::{Config, Mode, Namespace, INITIAL_VOTERS, TIMEOUT};
#[cfg(feature = "qualification-sql-reply-loss")]
use crate::guest_sql_reply_loss as reply_loss;
use crate::guest_storage_archive as archive;
use crate::{
    guest_named_receipt as named_receipt, guest_queue_receipt as queue_receipt,
    guest_sql_receipt as sql_receipt,
};
use crate::{managed, replacement};
use anyhow::Result;
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use cellule::raft::hosting::{
    FleetCapacityAttestation, RaftCellsOperator, RaftNamespaceRegistration, RuntimeError,
};
use cellule::sdk::{
    consensus::{CellId, NodeIdentity, RaftCells},
    ExecutionDomain,
};
use futures_util::future::{select, Either};
use serde::Serialize;
use std::{
    future::Future,
    net::{SocketAddr, TcpListener},
    sync::Arc,
    time::Duration,
};
use subtle::ConstantTimeEq as _;
use tokio::{
    runtime::Runtime,
    sync::{oneshot, watch, Mutex},
    task::JoinHandle,
};

pub use alarm::alarm_observer_url;
pub use archive::ArchiveLocation;

/// The installed Raft host can serve capacity before its first groups start.
pub struct Ready {
    pub service: RaftCells,
    pub archive: Option<ArchiveLocation>,
    pub declarations: Option<Vec<RaftNamespaceRegistration>>,
}

/// Counts held by the runtime's native admission bridge.
#[derive(Serialize)]
pub struct AdmissionUsage {
    pub active_invocations: usize,
    pub retained_bytes: usize,
}

/// A live native bridge sample for the opted-in fixture.
pub struct AdmissionProbe {
    limit: usize,
    sample: Box<dyn Fn() -> AdmissionUsage + Send + Sync>,
}

impl AdmissionProbe {
    pub fn new(limit: usize, sample: impl Fn() -> AdmissionUsage + Send + Sync + 'static) -> Self {
        Self {
            limit,
            sample: Box::new(sample),
        }
    }
}

struct Observer {
    config: Arc<Config>,
    service: RaftCells,
    authorization: String,
    sql_source: Option<CellId>,
    queue_source: Option<CellId>,
    named_cells: Option<named_receipt::Cells>,
    alarm: Option<alarm::Collector>,
    admission: Option<AdmissionProbe>,
    #[cfg(feature = "qualification-sql-reply-loss")]
    reply_loss: reply_loss::Fault,
    archive: Option<ArchiveLocation>,
    domain: Arc<ExecutionDomain>,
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

    fn local_identity(&self) -> Result<NodeIdentity, StatusCode> {
        if RaftCellsOperator::new(&self.service).is_closed() {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        let configured = self
            .config
            .peer(self.config.slot)
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let local = RaftCellsOperator::new(&self.service).identity();
        if (local.node, local.disk) != (configured.node, configured.disk)
            || (self.config.mode == Mode::Unmanaged && local.process != configured.process)
        {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        Ok(local)
    }

    async fn read_archive<T, F>(
        self: Arc<Self>,
        read: impl FnOnce(Arc<Self>, ArchiveLocation) -> F,
    ) -> Result<Json<T>, StatusCode>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, StatusCode>> + Send + 'static,
    {
        let location = self.archive.clone().ok_or(StatusCode::NOT_FOUND)?;
        let permit = self
            .archive_admission
            .clone()
            .try_lock_owned()
            .map_err(|_| StatusCode::TOO_MANY_REQUESTS)?;
        let domain = self.domain.clone();
        let read = read(self, location);
        let task = domain
            .spawn(async move {
                // A disconnected caller cannot start another acquisition. The
                // observer owns the entered work and joins it on shutdown.
                let _permit = permit;
                read.await
            })
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let evidence = tokio::time::timeout(Duration::from_secs(20), task)
            .await
            .map_err(|_| StatusCode::GATEWAY_TIMEOUT)?
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)??;
        Ok(Json(evidence))
    }
}

#[derive(Serialize)]
struct AdmissionObservation {
    limit: usize,
    #[serde(flatten)]
    usage: AdmissionUsage,
}

async fn observe_guest_admission(
    State(observer): State<Arc<Observer>>,
    headers: HeaderMap,
) -> Result<Json<AdmissionObservation>, StatusCode> {
    observer.authorize(&headers)?;
    observer.local_identity()?;
    let probe = observer.admission.as_ref().ok_or(StatusCode::NOT_FOUND)?;
    Ok(Json(AdmissionObservation {
        limit: probe.limit,
        usage: (probe.sample)(),
    }))
}

#[derive(Serialize)]
struct Group {
    /// The deployment namespace, which the shared leader schedule selects by.
    namespace: &'static str,
    history: String,
    voters: Vec<u64>,
    cells: u32,
}

#[derive(Serialize)]
struct Observation {
    slot: usize,
    node: String,
    process: String,
    standby: bool,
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
    let local = observer.local_identity()?;
    let managed = observer.config.mode == Mode::Managed;
    let standby = observer.config.is_standby();
    let mut groups = Vec::new();
    for &namespace in observer.config.target.namespaces() {
        let history = namespace.group().map_err(unavailable)?;
        let handle = match RaftCellsOperator::new(&observer.service).group(history) {
            Ok(handle) => handle,
            Err(RuntimeError::NotFound) if standby => continue,
            Err(_) => return Err(StatusCode::SERVICE_UNAVAILABLE),
        };
        let proof = handle
            .quorum_membership(TIMEOUT)
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        let replica = proof.replica();
        if (replica.node, replica.disk, replica.process) != (local.node, local.disk, local.process)
            || proof.membership().fleet_status().is_some() != managed
        {
            return Err(StatusCode::SERVICE_UNAVAILABLE);
        }
        groups.push(Group {
            namespace: namespace.name(),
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
        node: hex::encode(local.node.bytes()),
        process: hex::encode(local.process.bytes()),
        standby,
        mode: if managed { "managed" } else { "unmanaged" },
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
    let local = observer.local_identity()?;
    let observation = RaftCellsOperator::new(&observer.service)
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

async fn capacity(
    State(observer): State<Arc<Observer>>,
    headers: HeaderMap,
    Json(request): Json<managed::CapacityRequest>,
) -> Result<Json<FleetCapacityAttestation>, StatusCode> {
    observer.authorize(&headers)?;
    if observer.config.mode != Mode::Managed {
        return Err(StatusCode::NOT_FOUND);
    }
    let node = observer.local_identity()?.node;
    Ok(Json(
        managed::attestation(&observer.service, node, request)
            .await
            .map_err(|error| {
                tracing::warn!(%error, "guest capacity attestation unavailable");
                StatusCode::SERVICE_UNAVAILABLE
            })?,
    ))
}

async fn observe_sql_receipt(
    State(observer): State<Arc<Observer>>,
    Path(stage): Path<sql_receipt::Stage>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, StatusCode> {
    observer.authorize(&headers)?;
    observer.local_identity()?;
    let source = observer.sql_source.clone().ok_or(StatusCode::NOT_FOUND)?;
    let minimum = observer
        .config
        .durability()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    sql_receipt::observe(&observer.service, source, stage, minimum)
        .await
        .map(Json)
        .map_err(|error| {
            tracing::warn!(%error, "guest SQL receipt observation unavailable");
            StatusCode::SERVICE_UNAVAILABLE
        })
}

async fn observe_queue_receipt(
    State(observer): State<Arc<Observer>>,
    Path(stage): Path<queue_receipt::Stage>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, StatusCode> {
    observer.authorize(&headers)?;
    observer.local_identity()?;
    let source = observer.queue_source.clone().ok_or(StatusCode::NOT_FOUND)?;
    let minimum = observer
        .config
        .durability()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    queue_receipt::observe(&observer.service, source, stage, minimum)
        .await
        .map(Json)
        .map_err(|error| {
            tracing::warn!(%error, "guest Queue receipt observation unavailable");
            StatusCode::SERVICE_UNAVAILABLE
        })
}

async fn observe_named_receipt(
    State(observer): State<Arc<Observer>>,
    Path(stage): Path<named_receipt::Stage>,
    headers: HeaderMap,
) -> Result<Json<serde_json::Value>, StatusCode> {
    observer.authorize(&headers)?;
    observer.local_identity()?;
    let cells = observer.named_cells.as_ref().ok_or(StatusCode::NOT_FOUND)?;
    let minimum = observer
        .config
        .durability()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    named_receipt::observe(&observer.service, cells, stage, minimum)
        .await
        .map(Json)
        .map_err(|error| {
            tracing::warn!(%error, "guest named child receipt observation unavailable");
            StatusCode::SERVICE_UNAVAILABLE
        })
}

#[cfg(feature = "qualification-sql-reply-loss")]
impl Observer {
    fn authorize_reply_loss(&self, headers: &HeaderMap) -> Result<(), StatusCode> {
        self.authorize(headers)?;
        self.local_identity()?;
        if !reply_loss::supported(&self.config)
            || (self.sql_source.is_none() && self.named_cells.is_none())
        {
            return Err(StatusCode::NOT_FOUND);
        }
        Ok(())
    }

    fn reply_loss_cells(
        &self,
        probe: reply_loss::Probe,
    ) -> Result<reply_loss::Cells<'_>, StatusCode> {
        match probe {
            reply_loss::Probe::Sql => self.sql_source.as_ref().map(|source| reply_loss::Cells {
                source,
                named_target: None,
            }),
            reply_loss::Probe::NamedBuffered | reply_loss::Probe::NamedStream => {
                self.named_cells.as_ref().map(|cells| reply_loss::Cells {
                    source: &cells.source,
                    named_target: Some(&cells.target),
                })
            }
        }
        .ok_or(StatusCode::NOT_FOUND)
    }
}

#[cfg(feature = "qualification-sql-reply-loss")]
fn reply_loss_error(error: anyhow::Error) -> StatusCode {
    tracing::warn!(%error, "guest reply-loss control refused");
    StatusCode::CONFLICT
}

#[cfg(feature = "qualification-sql-reply-loss")]
async fn observe_reply_loss_topology(
    State(observer): State<Arc<Observer>>,
    headers: HeaderMap,
) -> Result<Json<reply_loss::Topology>, StatusCode> {
    observer.authorize_reply_loss(&headers)?;
    reply_loss::topology(&observer.config, &observer.service)
        .await
        .map(Json)
        .map_err(reply_loss_error)
}

#[cfg(feature = "qualification-sql-reply-loss")]
async fn transfer_reply_loss_source(
    State(observer): State<Arc<Observer>>,
    headers: HeaderMap,
    Json(request): Json<reply_loss::Transfer>,
) -> Result<StatusCode, StatusCode> {
    observer.authorize_reply_loss(&headers)?;
    observer
        .reply_loss
        .transfer(&observer.config, &observer.service, request)
        .await
        .map_err(reply_loss_error)?;
    Ok(StatusCode::ACCEPTED)
}

#[cfg(feature = "qualification-sql-reply-loss")]
async fn arm_reply_loss(
    State(observer): State<Arc<Observer>>,
    headers: HeaderMap,
    Json(request): Json<reply_loss::Selection>,
) -> Result<Json<reply_loss::Armed>, StatusCode> {
    observer.authorize_reply_loss(&headers)?;
    let cells = observer.reply_loss_cells(request.probe)?;
    observer
        .reply_loss
        .arm(&observer.config, &observer.service, cells, request)
        .await
        .map(Json)
        .map_err(reply_loss_error)
}

#[cfg(feature = "qualification-sql-reply-loss")]
async fn observe_reply_loss(
    State(observer): State<Arc<Observer>>,
    headers: HeaderMap,
    axum::extract::Query(request): axum::extract::Query<reply_loss::Witness>,
) -> Result<Json<reply_loss::Evidence>, StatusCode> {
    observer.authorize_reply_loss(&headers)?;
    observer.reply_loss_cells(request.probe)?;
    observer
        .reply_loss
        .evidence(request.probe)
        .map(Json)
        .map_err(reply_loss_error)
}

#[cfg(feature = "qualification-sql-reply-loss")]
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct ChildArchiveRequest {
    #[serde(default)]
    probe: reply_loss::Probe,
    dropped: cellule::raft::verification::sql_reply_loss_probe::ArchiveWitness,
}

#[cfg(feature = "qualification-sql-reply-loss")]
async fn observe_reply_loss_archive(
    State(observer): State<Arc<Observer>>,
    headers: HeaderMap,
    Json(request): Json<ChildArchiveRequest>,
) -> Result<Json<archive::ChildEvidence>, StatusCode> {
    observer.authorize_reply_loss(&headers)?;
    observer
        .read_archive(move |observer, location| async move {
            let cells = observer.reply_loss_cells(request.probe)?;
            archive::observe_child(
                &observer.domain,
                &observer.config,
                &observer.service,
                &location,
                cells,
                request.probe,
                request.dropped,
            )
            .await
            .map_err(reply_loss_error)
        })
        .await
}

async fn observe_archive(
    State(observer): State<Arc<Observer>>,
    Path(stage): Path<archive::Stage>,
    headers: HeaderMap,
) -> Result<Json<archive::Evidence>, StatusCode> {
    observer.authorize(&headers)?;
    observer
        .read_archive(move |observer, location| async move {
            archive::observe(
                &observer.domain,
                &observer.config,
                &observer.service,
                &location,
                stage,
            )
            .await
            .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)
        })
        .await
}

fn listener(address: SocketAddr) -> std::io::Result<TcpListener> {
    let listener = TcpListener::bind(address)?;
    listener.set_nonblocking(true)?;
    Ok(listener)
}

async fn serve(
    listener: TcpListener,
    router: Router,
    mut stopping: watch::Receiver<bool>,
) -> std::io::Result<()> {
    axum::serve(
        tokio::net::TcpListener::from_std(listener)?,
        router.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        let _ = stopping.wait_for(|stop| *stop).await;
    })
    .await
}

/// The guest fixture owns its observation and operator listeners.
pub struct Server {
    runtime: Runtime,
    domain: Arc<ExecutionDomain>,
    stop: watch::Sender<bool>,
    task: JoinHandle<std::io::Result<()>>,
}

/// Select the package diagnostic served by the authenticated observer.
pub enum BindingObservation<'a> {
    Sql {
        script: &'a str,
        source: &'a str,
    },
    Queue {
        script: &'a str,
        source: &'a str,
    },
    Named {
        script: &'a str,
        source: &'a str,
        peer: &'a str,
    },
    Alarm,
}

impl Server {
    /// Reserve the listener before starting the host. The host supplies the
    /// service when its Raft startup hook runs.
    pub fn prepare(
        config: Arc<Config>,
        binding: Option<BindingObservation<'_>>,
        admission: Option<AdmissionProbe>,
    ) -> Result<(Self, oneshot::Sender<Ready>)> {
        let alarm = match binding {
            Some(BindingObservation::Alarm) if config.slot == 0 => {
                Some(alarm::Collector::new(&config)?)
            }
            _ => None,
        };
        let (sql_source, queue_source, named_cells) = match binding {
            Some(BindingObservation::Sql { script, source }) => {
                (Some(archive::probe_cell(script, source)?), None, None)
            }
            Some(BindingObservation::Queue { script, source }) => {
                (None, Some(archive::probe_cell(script, source)?), None)
            }
            Some(BindingObservation::Named {
                script,
                source,
                peer,
            }) => (
                None,
                None,
                Some(named_receipt::Cells {
                    source: archive::probe_cell(script, source)?,
                    target: archive::probe_cell(script, peer)?,
                }),
            ),
            Some(BindingObservation::Alarm) | None => (None, None, None),
        };
        let ingress = listener(config.ingress)?;
        let admin = config
            .admin
            .as_ref()
            .map(|admin| listener(admin.listen))
            .transpose()?;
        let authorization = format!("Bearer {}", config.token()?);
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        let domain = Arc::new(ExecutionDomain::new(runtime.handle().clone()));
        let service_domain = domain.clone();
        let (bind, ready) = oneshot::channel();
        let (stop, mut stopping) = watch::channel(false);
        let task = runtime.spawn(async move {
            let Either::Left((
                Ok(Ready {
                    service,
                    archive,
                    declarations,
                }),
                _,
            )) = select(ready, Box::pin(stopping.changed())).await
            else {
                return Ok(());
            };
            let archive_admission = Arc::new(Mutex::new(()));
            let state = Arc::new(Observer {
                config,
                service,
                authorization,
                sql_source,
                queue_source,
                named_cells,
                alarm,
                admission,
                #[cfg(feature = "qualification-sql-reply-loss")]
                reply_loss: reply_loss::Fault::default(),
                archive,
                domain: service_domain,
                archive_admission: archive_admission.clone(),
            });
            let router = Router::new()
                .route("/observe", get(observe))
                .route("/observe/lifecycle-owner", get(observe_lifecycle_owner))
                .route("/observe/archive/{stage}", post(observe_archive))
                .route("/observe/sql-retry/{stage}", get(observe_sql_receipt))
                .route("/observe/queue-retry/{stage}", get(observe_queue_receipt))
                .route("/observe/named-retry/{stage}", get(observe_named_receipt))
                .route("/capacity", post(capacity));
            #[cfg(feature = "qualification-sql-reply-loss")]
            let router = router.merge(
                Router::new()
                    .route(
                        "/observe/sql-fault/topology",
                        get(observe_reply_loss_topology),
                    )
                    .route(
                        "/observe/sql-fault/transfer",
                        post(transfer_reply_loss_source),
                    )
                    .route(
                        "/observe/sql-fault",
                        get(observe_reply_loss).post(arm_reply_loss),
                    )
                    .layer(axum::extract::DefaultBodyLimit::max(1024))
                    .route(
                        "/observe/sql-fault/archive",
                        post(observe_reply_loss_archive)
                            .layer(axum::extract::DefaultBodyLimit::max(2048)),
                    ),
            );
            let router = if state.alarm.is_some() {
                router.merge(alarm::routes())
            } else {
                router
            };
            let router = if state.config.voters.len() == INITIAL_VOTERS + 1 {
                router.merge(standby::routes())
            } else {
                router
            };
            let router = if state.admission.is_some() {
                router.route("/observe/guest-admission", get(observe_guest_admission))
            } else {
                router
            };
            let router = router.with_state(state.clone());
            let result = if let Some(admin_listener) = admin {
                let operate = async {
                    let admin = state.config.admin.as_ref().ok_or_else(|| {
                        std::io::Error::other("missing guest operator configuration")
                    })?;
                    let declarations = declarations.as_deref().ok_or_else(|| {
                        std::io::Error::other("missing guest operator declarations")
                    })?;
                    let operator = managed::operator(
                        &state.config,
                        admin,
                        &state.domain,
                        &state.service,
                        declarations,
                    )
                    .await
                    .map_err(std::io::Error::other)?;
                    let movements = replacement::router(
                        &state.config,
                        state.config.token().map_err(std::io::Error::other)?,
                        &state.domain,
                        &state.service,
                        declarations,
                    )
                    .await
                    .map_err(std::io::Error::other)?;
                    let operator = operator.merge(movements);
                    serve(admin_listener, operator, stopping.clone()).await
                };
                tokio::try_join!(serve(ingress, router, stopping.clone()), operate).map(|_| ())
            } else {
                serve(ingress, router, stopping).await
            };
            // Entered verification releases its archive hold before shutdown.
            let _archive = archive_admission.lock().await;
            result
        });
        Ok((
            Self {
                runtime,
                domain,
                stop,
                task,
            },
            bind,
        ))
    }

    /// Managed startup uses the listener's independent execution domain.
    pub fn domain(&self) -> Arc<ExecutionDomain> {
        self.domain.clone()
    }

    /// Stop admission and join the listeners and their connections after Host exits.
    pub fn shutdown(self) -> Result<()> {
        self.stop.send_replace(true);
        self.runtime.block_on(async {
            let served = self.task.await;
            self.domain.shutdown().await;
            served??;
            Ok(())
        })
    }
}
