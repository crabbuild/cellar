// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Private immutable EventStream inspection, distinct from public queries and
//! event commands. Only host-minted query admission can invoke this contract.

use super::{native_event_rpc, native_rpc, OperationContract, OperationKind, QueryContext};
use crate::application::{event_stream, Output};
use crate::raft::cell_groups::{DispatchFailure, DispatchFault};
use sha2::{Digest, Sha256};

const OPERATION: &str = "__sys_raft_event_query";

/// Activation waits without archiving intermediate reconciliation states. Only
/// a successful selection enters the ordinary target-minimum proof path.
pub(crate) const CATALOG_READY: &str = "__catalogReady";

/// Only a logical activation refusal can be repaired by a cell mutation.
/// Generic SQL/read-authority unavailability must obtain fresh read authority.
#[derive(Debug)]
pub(crate) struct ActivationPending;

impl std::fmt::Display for ActivationPending {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("event activation is pending")
    }
}

impl std::error::Error for ActivationPending {}

pub(crate) fn is_metadata(method: &str) -> bool {
    matches!(
        method,
        "__catalogStatus"
            | "__catalogRetirementStatus"
            | CATALOG_READY
            | "__catalogConfigureReceipt"
            | "__catalogResolveName"
            | "__catalogResolve"
            | "__streamConfigureReceipt"
            | "__streamResolve"
            | "__streamRead"
            | "__streamSubscriptionStatus"
            | "__streamRetirementCheck"
            | "__streamAckReceipt"
    )
}

/// Only a host provisioning receipt may lazily initialize a broker. Validate
/// its bounded definition, exact operation and target before creation; ordinary
/// metadata reads retain their missing-name refusal.
pub(crate) fn broker_genesis(scope: &str, input: &[u8]) -> anyhow::Result<bool> {
    let request = native_event_rpc::decode(scope, input)?;
    if request.method != "__streamConfigureReceipt" {
        return Ok(false);
    }
    let native_event_rpc::Authority::Event(caller) = request.authority else {
        anyhow::bail!(super::CommandFailure::UnsupportedCapability);
    };
    event_stream::raft::validate_broker_genesis(
        scope,
        &caller,
        &event_stream::broker::body(&request.rpc.args)?,
    )?;
    Ok(true)
}

/// Only a coherent selected receipt's typed absence permits a configuration
/// mutation. Malformed responses and proof/authorization failures remain errors.
pub(crate) fn configuration_operation_absent(
    response: &crate::engine_api::RpcData,
) -> anyhow::Result<bool> {
    let value = crate::application::decode_rpc_result(response)?.to_json()?;
    let Some(error) = value.get("error") else {
        return Ok(false);
    };
    anyhow::ensure!(
        value.as_object().is_some_and(|object| object.len() == 1),
        "malformed configuration probe response"
    );
    let error: event_stream::DeliveryError = serde_json::from_value(error.clone())?;
    Ok(matches!(
        error.code,
        event_stream::ErrorCode::OperationUnknown | event_stream::ErrorCode::NotInitialized
    ))
}

/// A read can discover a missing name before an image exists. The ordinary
/// enrollment path must independently confirm absence and prove creation.
pub(crate) fn configuration_target_missing(error: &anyhow::Error) -> bool {
    use crate::raft::{cell_groups::CellDispatchError, completion::RuntimeError};
    matches!(
        error.downcast_ref::<RuntimeError>(),
        Some(RuntimeError::NotFound)
    ) || matches!(
        error.downcast_ref::<CellDispatchError>(),
        Some(CellDispatchError::Failed(DispatchFailure(
            DispatchFault::Runtime(RuntimeError::NotFound)
        )))
    ) || error
        .downcast_ref::<std::sync::Arc<CellDispatchError>>()
        .is_some_and(|error| {
            matches!(
                error.as_ref(),
                CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                    RuntimeError::NotFound
                )))
            )
        })
}

pub(crate) fn contract(class: &str) -> OperationContract {
    let mut hash = Sha256::new();
    hash.update(b"cellule-raft-private-event-query-1");
    if class == crate::deploy::EVENT_CATALOG_CLASS {
        hash.update(b"catalog-retirement-status");
    } else if class == crate::deploy::EVENT_STREAM_CLASS {
        hash.update(b"stream-retirement-check");
    }
    hash.update((class.len() as u64).to_be_bytes());
    hash.update(class.as_bytes());
    OperationContract {
        operation: OPERATION.into(),
        kind: OperationKind::Query,
        digest: hash.finalize().into(),
    }
}

pub(crate) fn invoke(context: &QueryContext<'_>, input: &[u8]) -> anyhow::Result<Vec<u8>> {
    let scope = context.identity().cell.as_str();
    let request = native_event_rpc::decode(scope, input)?;
    anyhow::ensure!(
        is_metadata(&request.method),
        super::CommandFailure::UnsupportedCapability
    );
    let result = event_stream::broker::body(&request.rpc.args).and_then(|body| {
        event_stream::metadata::read(
            &context.storage(),
            scope,
            &request.method,
            &request.authority,
            &body,
            context.result_limit(),
        )
    });
    // A pending activation has no successful output to prove. Keep this typed
    // refusal outside the application response envelope so the destination can
    // park this invocation for cell progress within its original deadline.
    let result = match result {
        Err(error)
            if request.method == CATALOG_READY
                && matches!(
                    error.downcast_ref::<crate::raft::completion::RuntimeError>(),
                    Some(crate::raft::completion::RuntimeError::NotReady)
                ) =>
        {
            // Authorization and the logical catalog read have already joined.
            // This marker, not a generic reader refusal, permits a version wait.
            tracing::debug!(target: "cellule::raft::resource_read", phase = "activation-pending", cell = scope);
            return Err(ActivationPending.into());
        }
        result => result,
    };
    let Output::Rpc(result) = event_stream::broker::reply(result, false)? else {
        anyhow::bail!("invalid event metadata response");
    };
    native_rpc::encode_response(&result)
}
