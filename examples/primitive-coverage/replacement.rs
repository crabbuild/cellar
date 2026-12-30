// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Fixture operator for exact, resource-backed managed voter replacement.
use crate::configuration::{id, Config, Namespace, INITIAL_VOTERS, TIMEOUT};
use anyhow::{ensure, Context as _, Result};
use axum::{
    extract::State,
    http::{HeaderMap, StatusCode},
    routing::post,
    Json, Router,
};
use cellule::raft::hosting::{
    Catalog, DirectoryLimits, FleetCatalog, FleetMovementExecutionRequest, FleetMovementRequest,
    FleetRequestIdentity, FleetResourceAttestation, FleetResourceBounds, FleetResourceRequest,
    JoiningMember, RaftHostOptions, RaftNamespaceRegistration, RepairPlan,
};
use cellule::raft::verification::cell_groups::RangeDirectory;
use cellule::sdk::{consensus::*, ExecutionDomain};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::Arc;
use subtle::ConstantTimeEq as _;

struct Operator {
    authorization: String,
    principal: &'static str,
    fleet: FleetCatalog,
    observer: RaftCells,
    namespaces: &'static [Namespace],
    directories: Vec<RangeDirectory>,
    nodes: Vec<NodeId>,
    standby_disk: DiskLineage,
    peak: FleetResourceBounds,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Reserve {
    namespace: String,
    source_slot: usize,
    removed_slot: usize,
    reservation: String,
    operation: String,
    fleet_revision: u64,
    membership_revision: u64,
    attestation: FleetResourceAttestation,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Advance {
    reservation: String,
    attestation: FleetResourceAttestation,
    from_s3: bool,
}

impl Operator {
    fn authorized(&self, headers: &HeaderMap) -> bool {
        let mut values = headers.get_all("authorization").iter();
        match (values.next(), values.next()) {
            (Some(value), None) => {
                bool::from(value.as_bytes().ct_eq(self.authorization.as_bytes()))
            }
            _ => false,
        }
    }

    fn validate_standby(&self, attestation: &FleetResourceAttestation) -> Result<()> {
        ensure!(
            attestation.boot.node == self.nodes[INITIAL_VOTERS].bytes()
                && attestation.boot.disk == self.standby_disk.bytes(),
            "the attestation must identify the configured standby"
        );
        Ok(())
    }

    fn movement(&self, request: Reserve) -> Result<FleetMovementRequest> {
        self.validate_standby(&request.attestation)?;
        let namespace = self
            .namespaces
            .iter()
            .copied()
            .find(|namespace| namespace.name() == request.namespace)
            .context("unknown deployment namespace")?;
        ensure!(
            request.source_slot < INITIAL_VOTERS && request.removed_slot < INITIAL_VOTERS,
            "source and removed slots must be initial voters"
        );
        let operation = id(&request.operation)?;
        Ok(FleetMovementRequest {
            resources: FleetResourceRequest {
                identity: FleetRequestIdentity {
                    id: id(&request.reservation)?,
                    operation,
                    principal: self.principal.into(),
                    expected_revision: request.fleet_revision,
                },
                group: namespace.group()?,
                attestation: request.attestation,
                peak: self.peak,
            },
            source: self.nodes[request.source_slot],
            plan: RepairPlan {
                id: ProposalId::new(operation)?,
                policy_revision: 1,
                expected_revision: LogIndex::new(request.membership_revision),
                obsolete: MemberId::new(request.removed_slot as u64 + 1)?,
                replacement: JoiningMember {
                    member: MemberId::new(INITIAL_VOTERS as u64 + 1)?,
                    node: self.nodes[INITIAL_VOTERS],
                    disk: self.standby_disk,
                },
            },
        })
    }
}

type Reply = (StatusCode, Json<Value>);

fn failure(status: StatusCode, message: &str, ambiguous: bool) -> Reply {
    (
        status,
        Json(json!({"failure": message, "ambiguous": ambiguous})),
    )
}

fn bad_request(error: anyhow::Error) -> Reply {
    failure(StatusCode::BAD_REQUEST, &format!("{error:#}"), false)
}

async fn reserve(
    State(operator): State<Arc<Operator>>,
    headers: HeaderMap,
    Json(request): Json<Reserve>,
) -> Reply {
    if !operator.authorized(&headers) {
        return failure(StatusCode::UNAUTHORIZED, "unauthorized", false);
    }
    let request = match operator.movement(request) {
        Ok(request) => request,
        Err(error) => return bad_request(error),
    };
    let result = async {
        let cut = operator.fleet.read(TIMEOUT).await?;
        operator
            .fleet
            .reserve_movement(
                &cut,
                &request,
                &operator.observer,
                &operator.directories,
                TIMEOUT,
            )
            .await
    }
    .await;
    match result {
        Ok(admission) => (
            StatusCode::OK,
            Json(json!({
                "reservation": hex::encode(admission.resources().request()),
                "applied_revision": admission.resources().applied_revision(),
            })),
        ),
        Err(error) => failure(StatusCode::SERVICE_UNAVAILABLE, &error.to_string(), true),
    }
}

async fn advance(
    State(operator): State<Arc<Operator>>,
    headers: HeaderMap,
    Json(request): Json<Advance>,
) -> Reply {
    if !operator.authorized(&headers) {
        return failure(StatusCode::UNAUTHORIZED, "unauthorized", false);
    }
    let execution = (|| -> Result<_> {
        operator.validate_standby(&request.attestation)?;
        Ok(FleetMovementExecutionRequest {
            reservation: id(&request.reservation)?,
            attestation: request.attestation,
            from_s3: request.from_s3,
        })
    })();
    let execution = match execution {
        Ok(execution) => execution,
        Err(error) => return bad_request(error),
    };
    let result = async {
        let cut = operator.fleet.read(TIMEOUT).await?;
        operator
            .fleet
            .reconcile_movement(&cut, &execution, &operator.observer, TIMEOUT)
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
        Err(error) => failure(StatusCode::SERVICE_UNAVAILABLE, &error.to_string(), true),
    }
}

pub async fn router(
    config: &Config,
    token: String,
    domain: &ExecutionDomain,
    service: &RaftCells,
    declarations: &[RaftNamespaceRegistration],
) -> Result<Router> {
    if config.voters.len() == INITIAL_VOTERS {
        return Ok(Router::new());
    }
    let catalog = Catalog::new(config.store()?, config.catalog())?;
    let mut directories = Vec::with_capacity(declarations.len());
    for registration in declarations {
        let namespace = domain
            .run(catalog.existing_namespace(registration.namespace.clone()))
            .await??;
        directories.push(RangeDirectory::new(namespace, DirectoryLimits::default())?);
    }
    let operator = Operator {
        authorization: format!("Bearer {token}"),
        principal: config.principal(),
        fleet: config.fleet(domain)?,
        observer: service.clone(),
        namespaces: config.target.namespaces(),
        directories,
        nodes: (0..config.voters.len())
            .map(|slot| config.node(slot))
            .collect::<Result<_>>()?,
        standby_disk: config.peer(INITIAL_VOTERS)?.disk,
        peak: FleetResourceBounds {
            engine_slots: 1,
            durable_bytes: RaftHostOptions::default().images.max_bytes,
            memory_bytes: 8 * 1024 * 1024,
        },
    };
    Ok(Router::new()
        .route("/primitive/replacement/reserve", post(reserve))
        .route("/primitive/replacement/advance", post(advance))
        .with_state(Arc::new(operator)))
}
