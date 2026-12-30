// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exact private binding maintenance has action-specific authenticated envelopes.
use super::*;
use crate::raft::cell_groups::CellCommandResponse;
use crate::raft::execution::binding_seal::{self, TargetRead};
use crate::raft::leader_advice::MutationDisposition;
use crate::raft::version::CellVersionToken;
use cellule_logic::{
    cell_group::CellHistory,
    consensus::{ClientId, CommandId},
};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::raft) struct Call {
    pub request: binding_seal::Request,
    pub timeout_ms: u64,
    pub route_epoch: u64,
    pub birth_digest: [u8; 32],
}

impl Call {
    pub fn encode(&self, limit: usize) -> Result<Vec<u8>, TransportError> {
        self.validate()?;
        let mut bytes = b"CLGBRQ01".to_vec();
        bytes.extend(serde_json::to_vec(self).map_err(|_| TransportError::Protocol)?);
        if bytes.len() > limit.min(8192) {
            return Err(TransportError::Limit);
        }
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8], limit: usize) -> Result<Self, TransportError> {
        if bytes.len() > limit.min(8192) {
            return Err(TransportError::Limit);
        }
        if !bytes.starts_with(b"CLGBRQ01") {
            return Err(TransportError::Protocol);
        }
        let value: Self =
            serde_json::from_slice(&bytes[8..]).map_err(|_| TransportError::Protocol)?;
        value.validate()?;
        Ok(value)
    }

    fn validate(&self) -> Result<(), TransportError> {
        if self.route_epoch == 0
            || self.birth_digest == [0; 32]
            || !(1..=60_000).contains(&self.timeout_ms)
        {
            return Err(TransportError::Protocol);
        }
        validate_original(&self.request)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(in crate::raft) struct SourceCall {
    pub source: binding_seal::PrepareSource,
    pub timeout_ms: u64,
    pub route_epoch: u64,
    pub birth_digest: [u8; 32],
}

impl SourceCall {
    fn validate(&self, kind: TargetRead) -> Result<(), TransportError> {
        let decision_matches = match kind {
            TargetRead::Reservation => matches!(
                self.source.request.expected,
                binding_seal::ExpectedSourceDecision::Prepared
            ),
            TargetRead::Abort => self.source.abort_claim().is_some(),
            TargetRead::RetireReservation => self.source.retiring_claim().is_some(),
            TargetRead::Retirement => false,
        };
        if self.route_epoch == 0
            || self.birth_digest == [0; 32]
            || !(1..=binding_seal::MAX_PREPARE_WAIT_MS).contains(&self.timeout_ms)
            || !decision_matches
            || self.source.schema == [0; 32]
            || !(1..=2).contains(&self.source.minimum)
            || self.source.request.target_schema == [0; 32]
            || self.source.request.deadline_unix_ms == 0
            || self.source.history().is_err()
        {
            return Err(TransportError::Protocol);
        }
        validate_original(&self.source.request.target)
    }

    pub fn encode(&self, limit: usize, kind: TargetRead) -> Result<Vec<u8>, TransportError> {
        self.validate(kind)?;
        let mut bytes = source_marker(kind)?.to_vec();
        bytes.extend(serde_json::to_vec(self).map_err(|_| TransportError::Protocol)?);
        if bytes.len() > limit.min(8192) {
            return Err(TransportError::Limit);
        }
        Ok(bytes)
    }

    pub fn decode(bytes: &[u8], limit: usize, kind: TargetRead) -> Result<Self, TransportError> {
        if bytes.len() > limit.min(8192) {
            return Err(TransportError::Limit);
        }
        let encoded = bytes
            .strip_prefix(source_marker(kind)?)
            .ok_or(TransportError::Protocol)?;
        let call: Self = serde_json::from_slice(encoded).map_err(|_| TransportError::Protocol)?;
        call.validate(kind)?;
        Ok(call)
    }
}

fn source_marker(kind: TargetRead) -> Result<&'static [u8; 8], TransportError> {
    match kind {
        TargetRead::Reservation => Ok(b"CLGBVR01"),
        TargetRead::Abort => Ok(b"CLGBAR01"),
        TargetRead::RetireReservation => Ok(b"CLGBTR01"),
        TargetRead::Retirement => Err(TransportError::Protocol),
    }
}

pub(in crate::raft) struct TargetCall {
    pub operation: binding_seal::TargetOperation,
    pub timeout_ms: u64,
    pub route_epoch: u64,
    pub birth_digest: [u8; 32],
}

impl TargetCall {
    pub fn decode(bytes: &[u8], limit: usize, kind: TargetRead) -> Result<Self, TransportError> {
        match kind {
            TargetRead::Retirement => {
                let call = Call::decode(bytes, limit)?;
                Ok(Self {
                    operation: binding_seal::TargetOperation::Retire(call.request),
                    timeout_ms: call.timeout_ms,
                    route_epoch: call.route_epoch,
                    birth_digest: call.birth_digest,
                })
            }
            TargetRead::Reservation | TargetRead::Abort | TargetRead::RetireReservation => {
                let call = SourceCall::decode(bytes, limit, kind)?;
                let source = Box::new(call.source);
                let operation = match kind {
                    TargetRead::Reservation => binding_seal::TargetOperation::Reserve(source),
                    TargetRead::Abort => binding_seal::TargetOperation::Abort(source),
                    TargetRead::RetireReservation => {
                        binding_seal::TargetOperation::RetireReservation(source)
                    }
                    TargetRead::Retirement => return Err(TransportError::Protocol),
                };
                Ok(Self {
                    operation,
                    timeout_ms: call.timeout_ms,
                    route_epoch: call.route_epoch,
                    birth_digest: call.birth_digest,
                })
            }
        }
    }

    pub fn encode(&self, limit: usize) -> Result<Vec<u8>, TransportError> {
        match &self.operation {
            binding_seal::TargetOperation::Retire(request) => Call {
                request: request.clone(),
                timeout_ms: self.timeout_ms,
                route_epoch: self.route_epoch,
                birth_digest: self.birth_digest,
            }
            .encode(limit),
            binding_seal::TargetOperation::Reserve(source)
            | binding_seal::TargetOperation::Abort(source)
            | binding_seal::TargetOperation::RetireReservation(source) => SourceCall {
                source: source.as_ref().clone(),
                timeout_ms: self.timeout_ms,
                route_epoch: self.route_epoch,
                birth_digest: self.birth_digest,
            }
            .encode(limit, self.operation.kind()),
        }
    }
}

fn validate_original(request: &binding_seal::Request) -> Result<(), TransportError> {
    if request.format != 1
        || !request.client.starts_with(b"RCB1")
        || request.sequence == 0
        || !(1..=2).contains(&request.durability)
        || request.operation.is_empty()
        || request.operation.len() > 128
    {
        return Err(TransportError::Protocol);
    }
    Ok(())
}

fn digest(operation: &binding_seal::TargetOperation) -> Result<[u8; 32], TransportError> {
    operation
        .proof_digest()
        .map_err(|_| TransportError::Protocol)
}

pub(in crate::raft) fn encode_reply(
    result: &Result<CellCommandResponse, CommandFailure>,
    operation: &binding_seal::TargetOperation,
    limit: usize,
) -> Result<Vec<u8>, TransportError> {
    if !operation.kind().accepts_command_proof() && result.is_ok() {
        return Err(TransportError::Protocol);
    }
    let request = operation.request();
    let mut bytes = command_marker(operation.kind()).to_vec();
    bytes.extend_from_slice(&digest(operation)?);
    let id = match result {
        Ok(response) => response
            .local_receipt()
            .ok_or(TransportError::Protocol)?
            .receipt
            .command(),
        Err(_) => CommandId::new(
            ClientId::new(request.client).map_err(|_| TransportError::Protocol)?,
            request.sequence,
        )
        .map_err(|_| TransportError::Protocol)?,
    };
    bytes.extend_from_slice(&id.client.bytes());
    bytes.extend_from_slice(&id.sequence().to_be_bytes());
    let remaining = limit
        .checked_sub(bytes.len())
        .ok_or(TransportError::Limit)?;
    bytes.extend(super::command::encode_reply(
        result,
        if result.is_ok() {
            MutationDisposition::Applied
        } else {
            MutationDisposition::AdmittedOrUnknown
        },
        None,
        remaining,
    )?);
    Ok(bytes)
}

pub(in crate::raft) fn encode_observation(
    token: &CellVersionToken,
    durability: Durability,
    outcome: &[u8],
    operation: &binding_seal::TargetOperation,
    limit: usize,
) -> Result<Vec<u8>, TransportError> {
    let [state] = outcome else {
        return Err(TransportError::Protocol);
    };
    let kind = operation.kind();
    if !kind.accepts_observation(outcome) {
        return Err(TransportError::Protocol);
    }
    let mut bytes = observation_marker(kind).to_vec();
    bytes.extend_from_slice(&digest(operation)?);
    bytes.push(durability_code(durability));
    bytes.push(*state);
    string(&mut bytes, token.as_str())?;
    if bytes.len() > limit {
        return Err(TransportError::Limit);
    }
    Ok(bytes)
}

pub(in crate::raft) fn decode_reply(
    bytes: &[u8],
    operation: &binding_seal::TargetOperation,
    context: (&CellHistory, [u8; 32], &VersionKeys, u64, usize, MemberId),
) -> Result<binding_seal::TargetReceipt, TransportError> {
    let (cell, schema, keys, now, limit, served_by) = context;
    if bytes.len() > limit {
        return Err(TransportError::Limit);
    }
    let request = operation.request();
    let kind = operation.kind();
    request
        .check_target(cell)
        .map_err(|_| TransportError::Authentication)?;
    let mut reader = Reader(bytes);
    let reply_type = reader.take(8)?;
    let operation_digest = digest(operation)?;
    if reader.array::<32>()? != operation_digest {
        return Err(TransportError::Authentication);
    }
    let minimum = match request.durability {
        1 => Durability::Quorum,
        2 => Durability::S3,
        _ => return Err(TransportError::Protocol),
    };
    if reply_type == observation_marker(kind) {
        let achieved = read_durability(&mut reader)?;
        if achieved < minimum {
            return Err(TransportError::Authentication);
        }
        let state = reader.byte()?;
        if !kind.accepts_observation(&[state]) {
            return Err(TransportError::Protocol);
        }
        let token = CellVersionToken::from_encoded(&reader.string(4096)?)
            .map_err(|_| TransportError::Authentication)?;
        let version = keys
            .authenticate_cell(&token, cell, schema, now)
            .map_err(|_| TransportError::Authentication)?;
        if !reader.0.is_empty() {
            return Err(TransportError::Protocol);
        }
        return Ok(binding_seal::TargetReceipt {
            observation: version.observation().clone(),
            durability: achieved,
            kind,
            operation_digest,
        });
    }
    if reply_type != command_marker(kind) {
        return Err(TransportError::Protocol);
    }
    let id = super::command::command_id(&mut reader)?;
    let reply = super::command::decode_reply(
        reader.0,
        (id, cell, minimum),
        schema,
        keys,
        now,
        limit,
        served_by,
    )?;
    let value = reply.result.map_err(TransportError::Command)?;
    let valid_state = match kind {
        TargetRead::Retirement => matches!(value.value.result.as_slice(), [1 | 2]),
        TargetRead::Reservation => matches!(value.value.result.as_slice(), [0 | 1]),
        TargetRead::Abort | TargetRead::RetireReservation => false,
    };
    if id.client != crate::raft::effects::system_client(cell).map_err(TransportError::Command)?
        || !valid_state
    {
        return Err(TransportError::Authentication);
    }
    Ok(binding_seal::TargetReceipt {
        observation: value.value.version.observation().clone(),
        durability: value.durability,
        kind,
        operation_digest,
    })
}

fn command_marker(kind: TargetRead) -> &'static [u8; 8] {
    match kind {
        TargetRead::Retirement => b"CLGBRS01",
        TargetRead::Reservation => b"CLGBVS01",
        TargetRead::Abort => b"CLGBAS01",
        TargetRead::RetireReservation => b"CLGBTS01",
    }
}

fn observation_marker(kind: TargetRead) -> &'static [u8; 8] {
    match kind {
        TargetRead::Retirement => b"CLGBRD01",
        TargetRead::Reservation => b"CLGBVD01",
        TargetRead::Abort => b"CLGBAD01",
        TargetRead::RetireReservation => b"CLGBTD01",
    }
}
