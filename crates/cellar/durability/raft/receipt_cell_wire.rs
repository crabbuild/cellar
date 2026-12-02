// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Receipt inspection has a distinct authenticated purpose and never stages a command.
use super::*;
use crate::raft::cell_groups::{CellReceiptRequest, CellReceiptResponse};
use cellar_logic::{
    cell_group::CellHistory,
    consensus::{CommandId, Durability},
};

pub(in crate::raft) struct CellReceiptCall {
    pub request: CellReceiptRequest,
    pub timeout_ms: u64,
    pub route_epoch: u64,
    pub birth_digest: [u8; 32],
}

pub(in crate::raft) struct CellReceiptValue {
    pub retained: bool,
    pub minimum_durability: Option<Durability>,
    pub value: command::CellCommandValue,
}

impl CellReceiptCall {
    pub fn encode(&self, limit: usize) -> Result<Vec<u8>, TransportError> {
        let r = &self.request;
        if self.route_epoch == 0 || self.birth_digest == [0; 32] {
            return Err(TransportError::Identity);
        }
        if r.contract.kind != OperationKind::Command
            || r.contract.operation.is_empty()
            || r.contract.operation.len() > 128
            || r.contract.operation.chars().any(char::is_control)
            || !(1..=3_600_000).contains(&self.timeout_ms)
        {
            return Err(TransportError::Protocol);
        }
        let mut body = b"CLGCRQ01".to_vec();
        body.extend_from_slice(&r.id.client.bytes());
        body.extend_from_slice(&r.id.sequence().to_be_bytes());
        body.extend_from_slice(&self.route_epoch.to_be_bytes());
        body.extend_from_slice(&self.birth_digest);
        string(&mut body, &r.contract.operation)?;
        body.extend_from_slice(&r.contract.digest);
        body.push(durability_code(r.durability));
        body.extend_from_slice(&self.timeout_ms.to_be_bytes());
        let length = u32::try_from(r.input.len()).map_err(|_| TransportError::Limit)?;
        if body
            .len()
            .checked_add(4)
            .and_then(|n| n.checked_add(r.input.len()))
            .is_none_or(|n| n > limit)
        {
            return Err(TransportError::Limit);
        }
        body.extend_from_slice(&length.to_be_bytes());
        body.extend_from_slice(&r.input);
        Ok(body)
    }

    pub fn decode(bytes: &[u8], limit: usize) -> Result<Self, TransportError> {
        if bytes.len() > limit {
            return Err(TransportError::Limit);
        }
        let mut body = Reader(bytes);
        if body.take(8)? != b"CLGCRQ01" {
            return Err(TransportError::Protocol);
        }
        let id = command::command_id(&mut body)?;
        let route_epoch = u64::from_be_bytes(body.array()?);
        let birth_digest = body.array()?;
        if route_epoch == 0 || birth_digest == [0; 32] {
            return Err(TransportError::Identity);
        }
        let operation = body.string(128)?;
        if operation.is_empty() || operation.chars().any(char::is_control) {
            return Err(TransportError::Protocol);
        }
        let contract = OperationContract {
            operation,
            kind: OperationKind::Command,
            digest: body.array()?,
        };
        let durability = read_durability(&mut body)?;
        let timeout_ms = u64::from_be_bytes(body.array()?);
        if !(1..=3_600_000).contains(&timeout_ms) {
            return Err(TransportError::Protocol);
        }
        let length = u32::from_be_bytes(body.array()?) as usize;
        let input = body.take(length)?.to_vec();
        if !body.0.is_empty() {
            return Err(TransportError::Protocol);
        }
        Ok(Self {
            request: CellReceiptRequest {
                id,
                contract,
                input,
                durability,
            },
            timeout_ms,
            route_epoch,
            birth_digest,
        })
    }
}

pub(in crate::raft) fn encode_result(
    result: &Result<CellReceiptResponse, CommandFailure>,
    limit: usize,
) -> Result<Vec<u8>, TransportError> {
    let mut body = b"CLGCRS01".to_vec();
    match result {
        Ok(response) => {
            let receipt = response.receipt();
            let checkpoints = receipt.and_then(|row| row.interrupted_checkpoints());
            body.push(match (receipt, checkpoints) {
                (_, Some(_)) => command::INTERRUPTED,
                (Some(_), None) => 0,
                (None, None) => 13,
            });
            body.push(durability_code(response.durability()));
            body.extend_from_slice(&response.command().client.bytes());
            body.extend_from_slice(&response.command().sequence().to_be_bytes());
            string(&mut body, response.token().as_str())?;
            if let Some(receipt) = receipt {
                body.push(durability_code(receipt.minimum_durability()));
                body.extend_from_slice(&receipt.retry_until_ms().to_be_bytes());
                command::encode_retained_result(&mut body, checkpoints, receipt.result(), limit)?;
            }
        }
        Err(CommandFailure::Interrupted { .. }) => return Err(TransportError::Protocol),
        Err(CommandFailure::Uncertain) => body.push(command::UNCERTAIN),
        Err(CommandFailure::CommandConflict) => body.push(9),
        Err(CommandFailure::CommandExpired) => body.push(10),
        Err(CommandFailure::SequenceGap { next }) => {
            body.push(11);
            body.extend_from_slice(&next.to_be_bytes());
        }
        Err(CommandFailure::NotLeader { leader }) => {
            body.push(12);
            body.extend_from_slice(&leader.map_or(0, MemberId::get).to_be_bytes());
        }
        Err(error) => body.push(failure_code(error)),
    }
    if body.len() > limit {
        return Err(TransportError::Limit);
    }
    Ok(body)
}

pub(in crate::raft) fn decode_result(
    bytes: &[u8],
    expected: (CommandId, &CellHistory, Durability),
    schema: [u8; 32],
    keys: &VersionKeys,
    now: u64,
    limit: usize,
    served_by: MemberId,
) -> Result<Result<CellReceiptValue, CommandFailure>, TransportError> {
    if bytes.len() > limit {
        return Err(TransportError::Limit);
    }
    let mut body = Reader(bytes);
    if body.take(8)? != b"CLGCRS01" {
        return Err(TransportError::Protocol);
    }
    let result = match body.byte()? {
        status @ (0 | 13 | command::INTERRUPTED) => {
            let durability = read_durability(&mut body)?;
            if durability < expected.2 {
                return Err(TransportError::Authentication);
            }
            let command = command::command_id(&mut body)?;
            if command != expected.0 {
                return Err(TransportError::Authentication);
            }
            let token = crate::raft::version::CellVersionToken::from_encoded(&body.string(4096)?)
                .map_err(|_| TransportError::Authentication)?;
            let version = keys
                .authenticate_cell(&token, expected.1, schema, now)
                .map_err(|_| TransportError::Authentication)?;
            let retained = status != 13;
            let (minimum_durability, retry_until_ms, interrupted_checkpoints, result) = if retained
            {
                let minimum = read_durability(&mut body)?;
                if minimum > durability {
                    return Err(TransportError::Authentication);
                }
                let retry = u64::from_be_bytes(body.array()?);
                let (checkpoints, result) = command::decode_retained_result(&mut body, status)?;
                (Some(minimum), retry, checkpoints, result)
            } else {
                (None, 0, None, vec![])
            };
            Ok(CellReceiptValue {
                retained,
                minimum_durability,
                value: command::CellCommandValue {
                    command,
                    durability,
                    retry_until_ms,
                    interrupted_checkpoints,
                    value: cell::CellQueryValue {
                        result,
                        version,
                        token,
                        served_by,
                    },
                },
            })
        }
        command::UNCERTAIN => Err(CommandFailure::Uncertain),
        9 => Err(CommandFailure::CommandConflict),
        10 => Err(CommandFailure::CommandExpired),
        11 => Err(CommandFailure::SequenceGap {
            next: u64::from_be_bytes(body.array()?),
        }),
        12 => {
            let id = u64::from_be_bytes(body.array()?);
            Err(CommandFailure::NotLeader {
                leader: if id == 0 {
                    None
                } else {
                    Some(MemberId::new(id).map_err(|_| TransportError::Identity)?)
                },
            })
        }
        status => Err(decode_failure(status)?),
    };
    if !body.0.is_empty() {
        return Err(TransportError::Protocol);
    }
    Ok(result)
}
