// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Command payloads are accepted only under an authenticated command-purpose route.
use super::*;
use crate::raft::cell_groups::{CellCommandRequest, CellCommandResponse};
use crate::raft::leader_advice::{LeaderAdvice, MutationDisposition};
use crate::storage::CommandInputs;
use cellar_logic::{
    cell_group::CellHistory,
    consensus::{ClientId, CommandId, Durability},
};

pub(in crate::raft) struct CellCommandCall {
    pub request: CellCommandRequest,
    pub inputs: CommandInputs,
    pub timeout_ms: u64,
    pub route_epoch: u64,
    pub birth_digest: [u8; 32],
}

/// A read-only probe under the same origin permission as a command.
pub(in crate::raft) struct CellCommandProbe {
    pub timeout_ms: u64,
    pub route_epoch: u64,
    pub birth_digest: [u8; 32],
}

impl CellCommandProbe {
    pub fn encode(&self, limit: usize) -> Result<Vec<u8>, TransportError> {
        self.validate()?;
        if limit < 56 {
            return Err(TransportError::Limit);
        }
        let mut body = b"CLGCPQ01".to_vec();
        body.extend_from_slice(&self.route_epoch.to_be_bytes());
        body.extend_from_slice(&self.birth_digest);
        body.extend_from_slice(&self.timeout_ms.to_be_bytes());
        Ok(body)
    }

    pub fn decode(bytes: &[u8], limit: usize) -> Result<Self, TransportError> {
        if bytes.len() > limit {
            return Err(TransportError::Limit);
        }
        let mut body = Reader(bytes);
        if body.take(8)? != b"CLGCPQ01" {
            return Err(TransportError::Protocol);
        }
        let probe = Self {
            route_epoch: u64::from_be_bytes(body.array()?),
            birth_digest: body.array()?,
            timeout_ms: u64::from_be_bytes(body.array()?),
        };
        if !body.0.is_empty() {
            return Err(TransportError::Protocol);
        }
        probe.validate()?;
        Ok(probe)
    }

    fn validate(&self) -> Result<(), TransportError> {
        if self.route_epoch == 0 || self.birth_digest == [0; 32] {
            return Err(TransportError::Identity);
        }
        if !(1..=60_000).contains(&self.timeout_ms) {
            return Err(TransportError::Protocol);
        }
        Ok(())
    }
}

pub(in crate::raft) fn encode_probe_result(
    leader: bool,
    advice: Option<&LeaderAdvice>,
    limit: usize,
) -> Result<Vec<u8>, TransportError> {
    let mut body = b"CLGCPS01".to_vec();
    body.push(u8::from(leader));
    super::advice::encode(&mut body, advice)?;
    if body.len() > limit {
        return Err(TransportError::Limit);
    }
    Ok(body)
}

pub(in crate::raft) fn decode_probe_result(
    bytes: &[u8],
    limit: usize,
) -> Result<(bool, Option<LeaderAdvice>), TransportError> {
    if bytes.len() > limit {
        return Err(TransportError::Limit);
    }
    let mut body = Reader(bytes);
    if body.take(8)? != b"CLGCPS01" {
        return Err(TransportError::Protocol);
    }
    let leader = match body.byte()? {
        0 => false,
        1 => true,
        _ => return Err(TransportError::Protocol),
    };
    let advice = super::advice::decode(&mut body)?;
    if !body.0.is_empty() {
        return Err(TransportError::Protocol);
    }
    Ok((leader, advice))
}

pub(in crate::raft) struct CellCommandReply {
    pub result: Result<CellCommandValue, CommandFailure>,
    pub disposition: MutationDisposition,
    pub advice: Option<LeaderAdvice>,
}

pub(in crate::raft) struct CellCommandValue {
    pub command: CommandId,
    pub durability: Durability,
    pub retry_until_ms: u64,
    pub interrupted_checkpoints: Option<u64>,
    pub value: cell::CellQueryValue,
}

pub(super) const INTERRUPTED: u8 = 14;
pub(super) const UNCERTAIN: u8 = 15;

impl CellCommandCall {
    pub fn encode(&self, limit: usize) -> Result<Vec<u8>, TransportError> {
        self.encode_kind(limit, b"CLGCCQ01")
    }

    pub fn encode_event(&self, limit: usize) -> Result<Vec<u8>, TransportError> {
        self.encode_kind(limit, b"CLGCEQ01")
    }

    fn encode_kind(&self, limit: usize, magic: &[u8; 8]) -> Result<Vec<u8>, TransportError> {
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
        let mut body = magic.to_vec();
        body.extend_from_slice(&r.id.client.bytes());
        body.extend_from_slice(&r.id.sequence().to_be_bytes());
        body.extend_from_slice(&self.route_epoch.to_be_bytes());
        body.extend_from_slice(&self.birth_digest);
        string(&mut body, &r.contract.operation)?;
        body.extend_from_slice(&r.contract.digest);
        body.push(durability_code(r.durability));
        body.extend_from_slice(&r.retry_until_ms.to_be_bytes());
        body.extend_from_slice(&self.inputs.now_unix_millis.to_be_bytes());
        body.extend_from_slice(&self.inputs.random);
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
        Self::decode_kind(bytes, limit, b"CLGCCQ01")
    }

    pub fn decode_event(bytes: &[u8], limit: usize) -> Result<Self, TransportError> {
        Self::decode_kind(bytes, limit, b"CLGCEQ01")
    }

    fn decode_kind(bytes: &[u8], limit: usize, magic: &[u8; 8]) -> Result<Self, TransportError> {
        if bytes.len() > limit {
            return Err(TransportError::Limit);
        }
        let mut body = Reader(bytes);
        if body.take(8)? != magic {
            return Err(TransportError::Protocol);
        }
        let id = command_id(&mut body)?;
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
        let retry_until_ms = u64::from_be_bytes(body.array()?);
        let inputs = CommandInputs {
            now_unix_millis: u64::from_be_bytes(body.array()?),
            random: body.array()?,
        };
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
            request: CellCommandRequest {
                id,
                contract,
                input,
                durability,
                retry_until_ms,
            },
            inputs,
            timeout_ms,
            route_epoch,
            birth_digest,
        })
    }
}

pub(super) fn command_id(body: &mut Reader<'_>) -> Result<CommandId, TransportError> {
    let client = ClientId::new(body.array()?).map_err(|_| TransportError::Identity)?;
    CommandId::new(client, u64::from_be_bytes(body.array()?)).map_err(|_| TransportError::Identity)
}

pub(in crate::raft) fn encode_reply(
    result: &Result<CellCommandResponse, CommandFailure>,
    disposition: MutationDisposition,
    advice: Option<&LeaderAdvice>,
    limit: usize,
) -> Result<Vec<u8>, TransportError> {
    let mut body = b"CLGCCS01".to_vec();
    if result.is_ok() != (disposition == MutationDisposition::Applied) {
        return Err(TransportError::Protocol);
    }
    body.push(match disposition {
        MutationDisposition::Applied => 0,
        MutationDisposition::RejectedBeforeAdmission => 1,
        MutationDisposition::AdmittedOrUnknown => 2,
    });
    super::advice::encode(&mut body, advice)?;
    match result {
        Ok(response) => {
            // Incoming commands execute locally; remote output is not a local
            // SQL image or this receiver's archive-settlement proof.
            let receipt = &response
                .local_receipt()
                .ok_or(TransportError::Protocol)?
                .receipt;
            let checkpoints = receipt.interrupted_checkpoints();
            body.push(if checkpoints.is_some() {
                INTERRUPTED
            } else {
                0
            });
            body.push(durability_code(response.durability()));
            body.extend_from_slice(&receipt.command().client.bytes());
            body.extend_from_slice(&receipt.command().sequence().to_be_bytes());
            body.extend_from_slice(&receipt.retry_until_ms().to_be_bytes());
            string(&mut body, response.token().as_str())?;
            encode_retained_result(&mut body, checkpoints, receipt.result(), limit)?;
        }
        Err(CommandFailure::Interrupted { .. }) => return Err(TransportError::Protocol),
        Err(CommandFailure::Uncertain) => {
            if disposition != MutationDisposition::AdmittedOrUnknown {
                return Err(TransportError::Protocol);
            }
            body.push(UNCERTAIN);
        }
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

pub(in crate::raft) fn decode_reply(
    bytes: &[u8],
    expected: (CommandId, &CellHistory, Durability),
    schema: [u8; 32],
    keys: &VersionKeys,
    now: u64,
    limit: usize,
    served_by: MemberId,
) -> Result<CellCommandReply, TransportError> {
    if bytes.len() > limit {
        return Err(TransportError::Limit);
    }
    let mut body = Reader(bytes);
    if body.take(8)? != b"CLGCCS01" {
        return Err(TransportError::Protocol);
    }
    let disposition = match body.byte()? {
        0 => MutationDisposition::Applied,
        1 => MutationDisposition::RejectedBeforeAdmission,
        2 => MutationDisposition::AdmittedOrUnknown,
        _ => return Err(TransportError::Protocol),
    };
    let advice = super::advice::decode(&mut body)?;
    let result = match body.byte()? {
        status @ (0 | INTERRUPTED) => {
            let durability = read_durability(&mut body)?;
            if durability < expected.2 {
                return Err(TransportError::Authentication);
            }
            let command = command_id(&mut body)?;
            if command != expected.0 {
                return Err(TransportError::Authentication);
            }
            let retry_until_ms = u64::from_be_bytes(body.array()?);
            let token = crate::raft::version::CellVersionToken::from_encoded(&body.string(4096)?)
                .map_err(|_| TransportError::Authentication)?;
            let version = keys
                .authenticate_cell(&token, expected.1, schema, now)
                .map_err(|_| TransportError::Authentication)?;
            let (interrupted_checkpoints, result) = decode_retained_result(&mut body, status)?;
            Ok(CellCommandValue {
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
            })
        }
        UNCERTAIN if disposition == MutationDisposition::AdmittedOrUnknown => {
            Err(CommandFailure::Uncertain)
        }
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
    if result.is_ok() != (disposition == MutationDisposition::Applied) {
        return Err(TransportError::Protocol);
    }
    Ok(CellCommandReply {
        result,
        disposition,
        advice,
    })
}

pub(super) fn encode_retained_result(
    body: &mut Vec<u8>,
    checkpoints: Option<u64>,
    result: &[u8],
    limit: usize,
) -> Result<(), TransportError> {
    if let Some(checkpoints) = checkpoints {
        if checkpoints == 0 || !result.is_empty() {
            return Err(TransportError::Protocol);
        }
        body.extend_from_slice(&checkpoints.to_be_bytes());
    } else {
        let length = u32::try_from(result.len()).map_err(|_| TransportError::Limit)?;
        if body
            .len()
            .checked_add(4)
            .and_then(|n| n.checked_add(result.len()))
            .is_none_or(|n| n > limit)
        {
            return Err(TransportError::Limit);
        }
        body.extend_from_slice(&length.to_be_bytes());
        body.extend_from_slice(result);
    }
    Ok(())
}

pub(super) fn decode_retained_result(
    body: &mut Reader<'_>,
    status: u8,
) -> Result<(Option<u64>, Vec<u8>), TransportError> {
    if status == INTERRUPTED {
        let checkpoints = u64::from_be_bytes(body.array()?);
        if checkpoints == 0 {
            return Err(TransportError::Protocol);
        }
        Ok((Some(checkpoints), Vec::new()))
    } else {
        let length = u32::from_be_bytes(body.array()?) as usize;
        Ok((None, body.take(length)?.to_vec()))
    }
}

#[cfg(test)]
pub(in crate::raft) fn encode_result(
    result: &Result<CellCommandResponse, CommandFailure>,
    limit: usize,
) -> Result<Vec<u8>, TransportError> {
    let disposition = if result.is_ok() {
        MutationDisposition::Applied
    } else {
        MutationDisposition::AdmittedOrUnknown
    };
    encode_reply(result, disposition, None, limit)
}

#[cfg(test)]
pub(in crate::raft) fn decode_result(
    bytes: &[u8],
    expected: (CommandId, &CellHistory, Durability),
    schema: [u8; 32],
    keys: &VersionKeys,
    now: u64,
    limit: usize,
    served_by: MemberId,
) -> Result<Result<CellCommandValue, CommandFailure>, TransportError> {
    decode_reply(bytes, expected, schema, keys, now, limit, served_by).map(|reply| reply.result)
}

#[cfg(test)]
#[path = "command_cell_wire_tests.rs"]
mod tests;
