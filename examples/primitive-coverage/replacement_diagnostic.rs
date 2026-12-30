// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Managed voter replacement controls for the primitive fixture's operator.
use crate::configuration::{Config, INITIAL_VOTERS};
use anyhow::{ensure, Context as _, Result};
use axum::{
    extract::{Path, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
    Json, Router,
};
use cellule::raft::hosting::{
    Catalog, DirectoryLimits, FleetCatalog, FleetCatalogError, FleetMovementExecutionRequest,
    FleetMovementRequest, FleetRequestIdentity, FleetResourceAttestation, FleetResourceBounds,
    FleetResourceRequest, JoiningMember, RaftCellsOperator, RaftNamespaceRegistration,
    RaftPeerNode, RepairPlan,
};
use cellule::raft::verification::cell_groups::RangeDirectory;
use cellule::sdk::{consensus::*, ExecutionDomain};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};
use subtle::ConstantTimeEq as _;

const TIMEOUT: Duration = Duration::from_secs(30);

type Reply = (StatusCode, Json<Value>);

struct Operator {
    config: Config,
    token: String,
    catalog: FleetCatalog,
    directories: Vec<RangeDirectory>,
    observer: RaftCells,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reserve {
    reservation: [u8; 16],
    operation: [u8; 16],
    source_slot: usize,
    obsolete: u64,
    expected_membership_revision: u64,
    expected_fleet_revision: u64,
    attestation: FleetResourceAttestation,
    peak: FleetResourceBounds,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reconcile {
    reservation: [u8; 16],
    attestation: FleetResourceAttestation,
}

pub async fn router(
    config: &Config,
    domain: &ExecutionDomain,
    observer: &RaftCells,
    declarations: &[RaftNamespaceRegistration],
) -> Result<Router> {
    let catalog = config.fleet(domain)?;
    let adapter = Catalog::new(config.store()?, config.catalog())?;
    let mut directories = Vec::new();
    for declaration in declarations {
        directories.push(RangeDirectory::new(
            adapter
                .existing_namespace(declaration.namespace.clone())
                .await?,
            DirectoryLimits::default(),
        )?);
    }
    Ok(Router::new()
        .route(
            "/primitive/replacement/{namespace}/membership",
            get(membership),
        )
        .route("/primitive/replacement/{namespace}/reserve", post(reserve))
        .route("/primitive/replacement/reconcile", post(reconcile))
        .layer(axum::extract::DefaultBodyLimit::max(16 * 1024))
        .with_state(Arc::new(Operator {
            config: config.clone(),
            token: config.token()?,
            catalog,
            directories,
            observer: observer.clone(),
        })))
}

impl Operator {
    fn authorized(&self, headers: &HeaderMap) -> bool {
        let mut credentials = headers.get_all("authorization").iter();
        matches!((credentials.next(), credentials.next()), (Some(value), None)
            if bool::from(value.as_bytes().ct_eq(format!("Bearer {}", self.token).as_bytes())))
    }

    fn standby(&self, attestation: &FleetResourceAttestation) -> Result<RaftPeerNode> {
        ensure!(self.config.voters.len() > INITIAL_VOTERS, "no standby slot");
        let peer = self.config.peer(INITIAL_VOTERS)?;
        ensure!(
            attestation.boot.node == peer.node.bytes()
                && attestation.boot.disk == peer.disk.bytes(),
            "replacement attestation names another standby"
        );
        Ok(peer)
    }

    fn movement(&self, name: &str, request: Reserve) -> Result<FleetMovementRequest> {
        let namespace = self
            .config
            .target
            .namespaces()
            .iter()
            .copied()
            .find(|namespace| namespace.name() == name)
            .context("unknown primitive namespace")?;
        ensure!(
            request.source_slot < INITIAL_VOTERS,
            "replacement source is not an initial voter"
        );
        let standby = self.standby(&request.attestation)?;
        let source = self.config.node(request.source_slot)?;
        Ok(FleetMovementRequest {
            resources: FleetResourceRequest {
                identity: FleetRequestIdentity {
                    id: request.reservation,
                    operation: request.operation,
                    principal: self.config.principal().into(),
                    expected_revision: request.expected_fleet_revision,
                },
                group: namespace.group()?,
                attestation: request.attestation,
                peak: request.peak,
            },
            source,
            plan: RepairPlan {
                id: ProposalId::new(request.operation)?,
                policy_revision: 1,
                expected_revision: LogIndex::new(request.expected_membership_revision),
                obsolete: MemberId::new(request.obsolete)?,
                replacement: JoiningMember {
                    member: MemberId::new(INITIAL_VOTERS as u64 + 1)?,
                    node: standby.node,
                    disk: standby.disk,
                },
            },
        })
    }
}

fn refusal(status: StatusCode, error: impl std::fmt::Display) -> Reply {
    (status, Json(json!({"error": error.to_string()})))
}

fn catalog_refusal(error: FleetCatalogError) -> Reply {
    let status = match error {
        FleetCatalogError::Invalid(_) => StatusCode::BAD_REQUEST,
        FleetCatalogError::Conflict | FleetCatalogError::PayloadConflict => StatusCode::CONFLICT,
        _ => StatusCode::SERVICE_UNAVAILABLE,
    };
    refusal(status, error)
}

async fn membership(
    State(operator): State<Arc<Operator>>,
    Path(name): Path<String>,
    headers: HeaderMap,
) -> Reply {
    if !operator.authorized(&headers) {
        return refusal(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    let Some(namespace) = operator
        .config
        .target
        .namespaces()
        .iter()
        .copied()
        .find(|namespace| namespace.name() == name)
    else {
        return refusal(StatusCode::NOT_FOUND, "unknown primitive namespace");
    };
    let observed = async {
        Ok::<_, anyhow::Error>(
            RaftCellsOperator::new(&operator.observer)
                .group(namespace.group()?)?
                .quorum_membership(TIMEOUT)
                .await?,
        )
    }
    .await;
    match observed {
        Ok(observed) => (
            StatusCode::OK,
            Json(json!({
                "membership_revision": observed.membership().revision().get(),
                "voters": &observed.configuration().voters,
                "outgoing_voters": &observed.configuration().voters_outgoing,
            })),
        ),
        Err(error) => refusal(StatusCode::SERVICE_UNAVAILABLE, error),
    }
}

async fn reserve(
    State(operator): State<Arc<Operator>>,
    Path(namespace): Path<String>,
    headers: HeaderMap,
    Json(request): Json<Reserve>,
) -> Reply {
    if !operator.authorized(&headers) {
        return refusal(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    let request = match operator.movement(&namespace, request) {
        Ok(request) => request,
        Err(error) => return refusal(StatusCode::BAD_REQUEST, error),
    };
    let result = async {
        let snapshot = operator.catalog.read(TIMEOUT).await?;
        operator
            .catalog
            .reserve_movement(
                &snapshot,
                &request,
                &operator.observer,
                &operator.directories,
                TIMEOUT,
            )
            .await
    }
    .await;
    match result {
        Ok(admitted) => (
            StatusCode::OK,
            Json(json!({
                "reservation": hex::encode(request.resources.identity.id),
                "applied_revision": admitted.resources().applied_revision(),
            })),
        ),
        Err(error) => catalog_refusal(error),
    }
}

async fn reconcile(
    State(operator): State<Arc<Operator>>,
    headers: HeaderMap,
    Json(request): Json<Reconcile>,
) -> Reply {
    if !operator.authorized(&headers) {
        return refusal(StatusCode::UNAUTHORIZED, "unauthorized");
    }
    if let Err(error) = operator.standby(&request.attestation) {
        return refusal(StatusCode::BAD_REQUEST, error);
    }
    let from_s3 = match operator.config.durability() {
        Ok(minimum) => minimum == Durability::S3,
        Err(error) => return refusal(StatusCode::BAD_REQUEST, error),
    };
    let request = FleetMovementExecutionRequest {
        reservation: request.reservation,
        attestation: request.attestation,
        from_s3,
    };
    let result = async {
        let snapshot = operator.catalog.read(TIMEOUT).await?;
        operator
            .catalog
            .reconcile_movement(&snapshot, &request, &operator.observer, TIMEOUT)
            .await
    }
    .await;
    match result {
        Ok(progress) => (
            StatusCode::OK,
            Json(json!({
                "reservation": hex::encode(progress.reservation),
                "phase": format!("{:?}", progress.phase),
                "settled": progress.settled,
                "observed_revision": progress.observed_revision,
            })),
        ),
        Err(error) => catalog_refusal(error),
    }
}
