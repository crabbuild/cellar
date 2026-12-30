// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Host-authorized operator inspection of a quorum-proven cell image:
//! filesystem browsing, outbox observation, event state and inventory, and
//! replicated WebSocket sessions. Ordinary query bytes confer no operator
//! grant; only the node's peer-authenticated entrances mint this admission.

use super::{native_rpc, CommandFailure, OperationContract, OperationKind, QueryContext};
use crate::application::encode_rpc;
use crate::filesystem_state::FilesystemRequest;
use anyhow::{ensure, Context as _, Result};
use cellule_native::clone::StructuredValue;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const MAGIC: &[u8; 5] = b"COPQ\x01";
const MAX_REQUEST_BYTES: usize = 16 << 10;
/// The largest reply any inspection family produces.
const MAX_REPLY_BYTES: usize = 1 << 20;

/// One inspection of the selected cell's committed image.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum OperatorQuery {
    Filesystem {
        request: FilesystemRequest,
    },
    /// An outbox observation; mutations require the owning turn.
    Outbox {
        operator: String,
        request: crate::runtime::source_control::Request,
    },
    EventState,
    EventInventory {
        request: crate::event_inventory::InventoryRequest,
    },
    WebSockets {
        #[serde(default)]
        after: Option<String>,
        limit: usize,
    },
}

impl OperatorQuery {
    pub(crate) fn validate(&self) -> Result<()> {
        match self {
            Self::Filesystem { request } => request.validate(),
            Self::Outbox { operator, request } => {
                ensure!(
                    !operator.is_empty() && operator.len() <= 256,
                    "invalid source operator identity"
                );
                ensure!(
                    !request.mutates(),
                    "source mutations require the owning turn"
                );
                request.validate()
            }
            Self::EventState => Ok(()),
            Self::EventInventory { .. } => Ok(()),
            Self::WebSockets { after, limit } => {
                ensure!(
                    (1..=crate::storage::websocket_sessions::MAX_OPERATOR_PAGE).contains(limit),
                    "invalid WebSocket session page limit"
                );
                if let Some(after) = after {
                    let position: i64 = after.parse()?;
                    ensure!(
                        position.to_string() == *after,
                        "noncanonical WebSocket session cursor"
                    );
                }
                Ok(())
            }
        }
    }
}

pub(crate) fn contract() -> OperationContract {
    OperationContract {
        operation: "__sys_raft_operator_query".into(),
        kind: OperationKind::Query,
        digest: Sha256::digest(b"cellule-private-operator-inspection-1").into(),
    }
}

pub(crate) fn encode(request: &OperatorQuery, limit: usize) -> Result<Vec<u8>> {
    request.validate()?;
    let mut output = MAGIC.to_vec();
    serde_json::to_writer(&mut output, request)?;
    ensure!(
        output.len() <= limit.min(MAX_REQUEST_BYTES + MAGIC.len()),
        CommandFailure::Overloaded
    );
    Ok(output)
}

/// `filesystem` is whether the class was registered with a filesystem policy.
pub(crate) fn invoke(
    context: &QueryContext<'_>,
    input: &[u8],
    filesystem: bool,
) -> Result<Vec<u8>> {
    let input = input
        .strip_prefix(MAGIC)
        .context(CommandFailure::UnsupportedCapability)?;
    ensure!(
        input.len() <= MAX_REQUEST_BYTES,
        CommandFailure::UnsupportedCapability
    );
    let request: OperatorQuery = serde_json::from_slice(input)?;
    request.validate()?;
    let scope = context.identity().cell.as_str();
    let (value, limit) = match request {
        OperatorQuery::Filesystem { request } => {
            ensure!(filesystem, CommandFailure::UnsupportedCapability);
            let reply = crate::storage::filesystem::browse(
                context.connection(),
                crate::application::limits::current().filesystem,
                &request,
            )?;
            (
                serde_json::to_value(reply)?,
                crate::filesystem_state::MAX_REPLY_BYTES,
            )
        }
        OperatorQuery::Outbox { operator, request } => (
            crate::runtime::source_control::read(&context.storage(), &operator, request)?,
            crate::runtime::source_control::MAX_REPLY_BYTES,
        ),
        OperatorQuery::EventState => {
            let (allocated, used) = crate::storage::connection_page_usage(context.connection())?;
            (
                crate::runtime::event_state::sample_image(
                    &context.storage(),
                    scope,
                    (i64::try_from(allocated)?, i64::try_from(used)?),
                )?,
                crate::runtime::event_state::MAX_REPLY_BYTES,
            )
        }
        OperatorQuery::EventInventory { request } => (
            crate::runtime::event_inventory::read_image(&context.storage(), scope, &request)?,
            crate::runtime::event_inventory::MAX_REPLY_BYTES,
        ),
        OperatorQuery::WebSockets { after, limit } => (
            crate::storage::websocket_sessions::operator_page(
                context.connection(),
                after.map(|after| after.parse()).transpose()?,
                limit,
            )?,
            MAX_REPLY_BYTES,
        ),
    };
    ensure!(
        serde_json::to_vec(&value)?.len() <= limit.min(MAX_REPLY_BYTES),
        CommandFailure::Overloaded
    );
    native_rpc::encode_response(&encode_rpc(&StructuredValue::from_json(value)?)?)
}

#[cfg(all(test, not(cellule_internal_tests)))]
mod tests {
    use super::*;

    #[test]
    fn requests_carry_their_private_marker_and_bounds() -> Result<()> {
        let request = OperatorQuery::Filesystem {
            request: FilesystemRequest::List {
                path: "/notes".into(),
                after: None,
            },
        };
        let encoded = encode(&request, 1 << 20)?;
        assert!(encoded.starts_with(MAGIC));
        assert_eq!(
            serde_json::to_value(serde_json::from_slice::<OperatorQuery>(
                &encoded[MAGIC.len()..]
            )?)?,
            serde_json::to_value(&request)?
        );
        assert!(encode(&request, MAGIC.len() + 4).is_err());
        let relative = OperatorQuery::Filesystem {
            request: FilesystemRequest::List {
                path: "notes".into(),
                after: None,
            },
        };
        assert!(encode(&relative, 1 << 20).is_err());
        let oversized = OperatorQuery::Filesystem {
            request: FilesystemRequest::Read {
                path: "/a".into(),
                offset: 0,
                length: crate::filesystem_state::MAX_READ_BYTES + 1,
            },
        };
        assert!(encode(&oversized, 1 << 20).is_err());
        assert_ne!(contract(), super::super::native_queue_query::contract());
        Ok(())
    }

    #[test]
    fn observations_refuse_mutations_and_noncanonical_cursors() -> Result<()> {
        let retry: crate::runtime::source_control::Request = serde_json::from_value(
            serde_json::json!({"op":"retry","change":{"operation":"0".repeat(32),"reason":"r",
                "expected":{"source":"Order:1","incarnation":"0".repeat(32),"lane":"0".repeat(64),
                "dispatch_generation":"0","next_sequence":"1","settled_through":"0"}}}),
        )?;
        let outbox = |request| OperatorQuery::Outbox {
            operator: "ops".into(),
            request,
        };
        assert!(encode(&outbox(retry), 1 << 20).is_err());
        let inspect = serde_json::from_value(serde_json::json!({"op":"inspect"}))?;
        encode(&outbox(inspect), 1 << 20)?;
        let sockets = |after: &str, limit| OperatorQuery::WebSockets {
            after: Some(after.into()),
            limit,
        };
        encode(&sockets("-7", 10), 1 << 20)?;
        assert!(encode(&sockets("007", 10), 1 << 20).is_err());
        assert!(encode(&sockets("1", 0), 1 << 20).is_err());
        assert!(encode(&sockets("1", 101), 1 << 20).is_err());
        Ok(())
    }
}
