// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use crate::{api::ApiError, audit::Begin, Console, Permission, Principal};
use axum::{
    extract::{Path, State},
    Extension, Json,
};
use cellule::fleet::management::NodeAction;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::sync::Arc;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Request {
    generation: String,
    action: NodeAction,
    operation_id: String,
}

pub(crate) async fn action(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, node)): Path<(String, String)>,
    Json(mut request): Json<Request>,
) -> Result<Json<Value>, ApiError> {
    let readonly = matches!(request.action, NodeAction::State | NodeAction::Cells { .. });
    principal.require(
        &fleet,
        if readonly {
            Permission::MetadataRead
        } else {
            Permission::Operate
        },
    )?;
    let client = &console
        .fleets
        .get(&fleet)
        .ok_or_else(ApiError::forbidden)?
        .client;
    if let NodeAction::Stop { operation_id, .. } = &request.action {
        if operation_id != &request.operation_id {
            return Err(anyhow::anyhow!("stop operation IDs must match").into());
        }
    }
    if let NodeAction::FleetStop { request: stop } = &request.action {
        if stop.request_id() != request.operation_id {
            return Err(
                anyhow::anyhow!("fleet stop guard and audit request IDs must match").into(),
            );
        }
    }
    let mut operation = if readonly {
        None
    } else {
        let fingerprint = format!(
            "{:x}",
            Sha256::digest(serde_json::to_vec(&request).map_err(anyhow::Error::from)?)
        );
        let label = serde_json::to_value(&request.action).map_err(anyhow::Error::from)?;
        let target = match &request.action {
            NodeAction::Evict { scope, epoch } => {
                format!("cell/{scope}@{epoch} on node/{node}@{}", request.generation)
            }
            _ => format!("node/{node}@{}", request.generation),
        };
        match console.audit.begin(
            &request.operation_id,
            &fleet,
            &principal.id,
            &target,
            match &request.action {
                NodeAction::Stop { .. } => "stop",
                NodeAction::FleetStop { request } => match request.action() {
                    cellule::raft::hosting::FleetStopAction::Stop => "fleet_stop",
                    cellule::raft::hosting::FleetStopAction::Fence => "fleet_stop_fence",
                    cellule::raft::hosting::FleetStopAction::Quiesce => "fleet_quiesce",
                    cellule::raft::hosting::FleetStopAction::ObserveQuiescence => {
                        "fleet_observe_quiescence"
                    }
                    cellule::raft::hosting::FleetStopAction::ObserveResume => {
                        "fleet_observe_resume"
                    }
                    cellule::raft::hosting::FleetStopAction::Resume => "fleet_resume",
                },
                _ => label.as_str().unwrap_or("evict"),
            },
            &fingerprint,
        )? {
            Begin::Started(operation) => Some(operation),
            Begin::Existing(operation) => {
                return Ok(Json(json!({"operation":operation,"replayed":true})))
            }
        }
    };
    if let NodeAction::Stop { operation_id, .. } = &mut request.action {
        *operation_id = stop_id(&fleet, &principal.id, &request.operation_id);
    }
    let result = client
        .node_action(&node, &request.generation, request.action)
        .await;
    let result = match &mut operation {
        Some(operation) => {
            let status = match &result {
                Ok(value) if value.get("propagation").is_some() => "accepted",
                Ok(_) => "succeeded",
                Err(error) => crate::audit::failed(error),
            };
            console.audit.record(operation, status, result)
        }
        None => result,
    };
    match result {
        Ok(result) => Ok(Json(json!({"result":result,"operation":operation}))),
        Err(error) => Ok(Json(
            json!({"error":error.to_string(),"operation":operation}),
        )),
    }
}

fn stop_id(fleet: &str, actor: &str, operation: &str) -> String {
    format!(
        "{:x}",
        Sha256::digest(format!("{fleet}\0{actor}\0{operation}").as_bytes())
    )
}

pub(crate) async fn receipt(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, node, generation, actor, operation)): Path<(
        String,
        String,
        String,
        String,
        String,
    )>,
) -> Result<Json<Value>, ApiError> {
    principal.require(&fleet, Permission::MetadataRead)?;
    let client = &console
        .fleets
        .get(&fleet)
        .ok_or_else(ApiError::forbidden)?
        .client;
    let receipt = client
        .stop_receipt(&node, &generation, &stop_id(&fleet, &actor, &operation))
        .await?;
    if let Some(receipt) = &receipt {
        console
            .audit
            .reconcile_stop(&fleet, &actor, &operation, receipt)?;
    }
    Ok(Json(json!({"receipt":receipt})))
}

pub(crate) async fn retirement(
    State(console): State<Arc<Console>>,
    Extension(principal): Extension<Principal>,
    Path((fleet, node)): Path<(String, String)>,
    Json(request): Json<cellule::fleet::management::RetirementRequest>,
) -> Result<Json<Value>, ApiError> {
    use cellule::fleet::management::RetirementRequest::*;
    let mutation = matches!(request, Begin { .. } | Resume { .. });
    principal.require(
        &fleet,
        if mutation {
            Permission::FleetRetire
        } else {
            Permission::MetadataRead
        },
    )?;
    let client = &console
        .fleets
        .get(&fleet)
        .ok_or_else(ApiError::forbidden)?
        .client;
    // Each attempt is audited separately. The durable receipt owns replay
    // semantics, including a retry after an ambiguous management response.
    let mut audit = None;
    if mutation {
        let digest = hex_digest(&serde_json::to_vec(&request).map_err(anyhow::Error::from)?);
        let mut attempt = [0; 16];
        getrandom::fill(&mut attempt).map_err(|_| anyhow::anyhow!("audit ID unavailable"))?;
        let id = hex_digest(&attempt);
        let crate::audit::Begin::Started(operation) = console.audit.begin(
            &id,
            &fleet,
            &principal.id,
            &format!("node/{node}"),
            "fleet_retire",
            &digest,
        )?
        else {
            return Err(anyhow::anyhow!("audit ID collision").into());
        };
        audit = Some(operation);
    }
    let result = client.retirement(&node, &principal.id, request).await;
    let result = match &mut audit {
        Some(operation) => {
            // One attempt can have taken several steps, so the error of its last
            // step says nothing about the ones before it.
            let status = if result.is_ok() {
                "succeeded"
            } else {
                "outcome_unknown"
            };
            console.audit.record(operation, status, result)
        }
        None => result,
    };
    match (result, audit) {
        (Ok(state), _) => Ok(Json(state)),
        (Err(error), None) => Err(error.into()),
        // An error status would say that nothing was sent.
        (Err(error), operation) => Ok(Json(
            json!({"error":error.to_string(),"operation":operation}),
        )),
    }
}

fn hex_digest(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}
