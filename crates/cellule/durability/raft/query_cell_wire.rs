// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Logical cell query payloads on the existing authenticated query framing.
use super::*;
use crate::application::consensus::QueryAdmission;
use crate::raft::cell_groups::{CellQueryConsistency, CellQueryRequest, CellQueryResponse};
use crate::raft::execution::binding_seal::{MAX_PREPARE_READ, MAX_PREPARE_WAIT_MS};
use crate::raft::leader_advice::{LeaderAdvice, ReadLoad};
use crate::raft::version::{AuthenticatedCellVersion, CellVersionToken};
use cellule_logic::{cell_group::CellHistory, consensus::ProposalId};

#[derive(Clone, Copy)]
enum Family {
    Public,
    Event,
    Queue,
    QueueMetrics,
    BindingPrepare,
    Operator,
}

pub(in crate::raft) struct CellQueryCall {
    pub request: CellQueryRequest,
    pub admission: QueryAdmission,
    /// Issued by an admitted command for its proven source. The receiving
    /// controller admits it in its forwarded source-read lane.
    pub source_proven: bool,
    pub sample_load: bool,
    pub timeout_ms: u64,
    pub route_epoch: u64,
    pub birth_digest: [u8; 32],
}

pub(in crate::raft) struct CellQueryValue {
    pub result: Vec<u8>,
    pub version: AuthenticatedCellVersion,
    pub token: CellVersionToken,
    pub served_by: MemberId,
    pub load: Option<ReadLoad>,
}

impl CellQueryCall {
    pub fn encode(&self, limit: usize) -> Result<Vec<u8>, TransportError> {
        let request = &self.request;
        if self.route_epoch == 0 || self.birth_digest == [0; 32] {
            return Err(TransportError::Identity);
        }
        if request.contract.kind != OperationKind::Query
            || request.contract.operation.is_empty()
            || request.contract.operation.len() > 128
            || request.contract.operation.chars().any(char::is_control)
            || !(1..=3_600_000).contains(&self.timeout_ms)
        {
            return Err(TransportError::Protocol);
        }
        if matches!(self.admission, QueryAdmission::BindingPrepare(_)) {
            // A source decision read has its own proof lane and no marker.
            if self.source_proven {
                return Err(TransportError::Protocol);
            }
            validate_prepare_read(self.timeout_ms, &request.consistency, request.input.len())?;
        }
        let mut body = match self.admission {
            QueryAdmission::Public if self.sample_load => b"CLGCQH01".to_vec(),
            QueryAdmission::Public => b"CLGCQQ01".to_vec(),
            QueryAdmission::Event(_) => b"CLGCEY01".to_vec(),
            QueryAdmission::QueueOperator(_) => b"CLGCQY01".to_vec(),
            QueryAdmission::QueueMetrics(_) => b"CLGQMY01".to_vec(),
            QueryAdmission::BindingPrepare(_) => b"CLGBPQ01".to_vec(),
            QueryAdmission::Operator(_) => b"CLGOPQ01".to_vec(),
        };
        if let Some(minimum) = self.admission.minimum() {
            if !request.consistency.is_linearizable() {
                return Err(TransportError::Protocol);
            }
            body.push(match minimum {
                cellule_logic::consensus::Durability::Quorum => 0,
                cellule_logic::consensus::Durability::S3 => 1,
            });
        }
        body.push(u8::from(self.source_proven));
        body.extend_from_slice(&request.invocation.bytes());
        body.extend_from_slice(&self.route_epoch.to_be_bytes());
        body.extend_from_slice(&self.birth_digest);
        string(&mut body, &request.contract.operation)?;
        body.extend_from_slice(&request.contract.digest);
        match &request.consistency {
            CellQueryConsistency::Stale => body.push(0),
            CellQueryConsistency::RecentSource { max_age_ms } => {
                if !(1..=3_600_000).contains(max_age_ms) {
                    return Err(TransportError::Protocol);
                }
                body.push(3);
                body.extend_from_slice(&max_age_ms.to_be_bytes());
            }
            CellQueryConsistency::Linearizable => body.push(1),
            CellQueryConsistency::AtLeast(token) => {
                body.push(2);
                string(&mut body, token.as_str())?;
            }
            CellQueryConsistency::LinearizableAfter(token) => {
                body.push(4);
                string(&mut body, token.as_str())?;
            }
        }
        body.extend_from_slice(&self.timeout_ms.to_be_bytes());
        let length = u32::try_from(request.input.len()).map_err(|_| TransportError::Limit)?;
        if body
            .len()
            .checked_add(4)
            .and_then(|n| n.checked_add(request.input.len()))
            .is_none_or(|n| n > limit)
        {
            return Err(TransportError::Limit);
        }
        body.extend_from_slice(&length.to_be_bytes());
        body.extend_from_slice(&request.input);
        Ok(body)
    }

    pub fn decode(bytes: &[u8], limit: usize) -> Result<Self, TransportError> {
        Self::decode_inner(bytes, limit, Family::Public)
    }

    pub fn decode_event(bytes: &[u8], limit: usize) -> Result<Self, TransportError> {
        Self::decode_inner(bytes, limit, Family::Event)
    }

    pub fn decode_queue(bytes: &[u8], limit: usize) -> Result<Self, TransportError> {
        Self::decode_inner(bytes, limit, Family::Queue)
    }

    pub fn decode_queue_metrics(bytes: &[u8], limit: usize) -> Result<Self, TransportError> {
        Self::decode_inner(bytes, limit, Family::QueueMetrics)
    }

    pub fn decode_binding_prepare(bytes: &[u8], limit: usize) -> Result<Self, TransportError> {
        Self::decode_inner(bytes, limit, Family::BindingPrepare)
    }

    pub fn decode_operator(bytes: &[u8], limit: usize) -> Result<Self, TransportError> {
        Self::decode_inner(bytes, limit, Family::Operator)
    }

    fn decode_inner(bytes: &[u8], limit: usize, family: Family) -> Result<Self, TransportError> {
        if bytes.len() > limit {
            return Err(TransportError::Limit);
        }
        let mut body = Reader(bytes);
        let expected = match family {
            Family::Public => b"CLGCQQ01",
            Family::Event => b"CLGCEY01",
            Family::Queue => b"CLGCQY01",
            Family::QueueMetrics => b"CLGQMY01",
            Family::BindingPrepare => b"CLGBPQ01",
            Family::Operator => b"CLGOPQ01",
        };
        let marker = body.take(8)?;
        let sample_load = matches!(family, Family::Public) && marker == b"CLGCQH01";
        if !sample_load && marker != expected {
            return Err(TransportError::Protocol);
        }
        let admission = if matches!(family, Family::Public) {
            QueryAdmission::Public
        } else {
            let minimum = match body.byte()? {
                0 => cellule_logic::consensus::Durability::Quorum,
                1 => cellule_logic::consensus::Durability::S3,
                _ => return Err(TransportError::Protocol),
            };
            match family {
                Family::Event => QueryAdmission::Event(minimum),
                Family::Queue => QueryAdmission::QueueOperator(minimum),
                Family::QueueMetrics => QueryAdmission::QueueMetrics(minimum),
                Family::BindingPrepare => QueryAdmission::BindingPrepare(minimum),
                Family::Operator => QueryAdmission::Operator(minimum),
                Family::Public => return Err(TransportError::Protocol),
            }
        };
        let source_proven = match body.byte()? {
            0 => false,
            1 if !matches!(family, Family::BindingPrepare) => true,
            _ => return Err(TransportError::Protocol),
        };
        let invocation = ProposalId::new(body.array()?).map_err(|_| TransportError::Identity)?;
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
            kind: OperationKind::Query,
            digest: body.array()?,
        };
        let consistency = match body.byte()? {
            0 => CellQueryConsistency::Stale,
            1 => CellQueryConsistency::Linearizable,
            2 => CellQueryConsistency::AtLeast(
                CellVersionToken::from_encoded(&body.string(4096)?)
                    .map_err(|_| TransportError::Authentication)?,
            ),
            4 => CellQueryConsistency::LinearizableAfter(
                CellVersionToken::from_encoded(&body.string(4096)?)
                    .map_err(|_| TransportError::Authentication)?,
            ),
            3 => {
                let max_age_ms = u64::from_be_bytes(body.array()?);
                if !(1..=3_600_000).contains(&max_age_ms) {
                    return Err(TransportError::Protocol);
                }
                CellQueryConsistency::RecentSource { max_age_ms }
            }
            _ => return Err(TransportError::Protocol),
        };
        let timeout_ms = u64::from_be_bytes(body.array()?);
        if !matches!(family, Family::Public) && !consistency.is_linearizable() {
            return Err(TransportError::Protocol);
        }
        if !(1..=3_600_000).contains(&timeout_ms) {
            return Err(TransportError::Protocol);
        }
        let length = u32::from_be_bytes(body.array()?) as usize;
        if matches!(family, Family::BindingPrepare) {
            validate_prepare_read(timeout_ms, &consistency, length)?;
        }
        let input = body.take(length)?.to_vec();
        if !body.0.is_empty() {
            return Err(TransportError::Protocol);
        }
        Ok(Self {
            admission,
            source_proven,
            sample_load,
            request: CellQueryRequest {
                invocation,
                contract,
                input,
                consistency,
            },
            timeout_ms,
            route_epoch,
            birth_digest,
        })
    }
}

fn validate_prepare_read(
    timeout_ms: u64,
    consistency: &CellQueryConsistency,
    input_bytes: usize,
) -> Result<(), TransportError> {
    if input_bytes > MAX_PREPARE_READ {
        return Err(TransportError::Limit);
    }
    if timeout_ms > MAX_PREPARE_WAIT_MS
        || !matches!(consistency, CellQueryConsistency::Linearizable)
    {
        return Err(TransportError::Protocol);
    }
    Ok(())
}

pub(in crate::raft) fn encode_cell_result(
    result: &Result<CellQueryResponse, CommandFailure>,
    leader_hint: Option<&LeaderAdvice>,
    limit: usize,
) -> Result<Vec<u8>, TransportError> {
    let mut body = b"CLGCQS01".to_vec();
    match result {
        Ok(value) => {
            body.push(0);
            super::advice::encode(&mut body, leader_hint)?;
            string(&mut body, value.token().as_str())?;
            let length = u32::try_from(value.result().len()).map_err(|_| TransportError::Limit)?;
            if body
                .len()
                .checked_add(4)
                .and_then(|n| n.checked_add(value.result().len()))
                .is_none_or(|n| n > limit)
            {
                return Err(TransportError::Limit);
            }
            body.extend_from_slice(&length.to_be_bytes());
            body.extend_from_slice(value.result());
        }
        Err(error) => {
            body.push(failure_code(error));
            super::advice::encode(&mut body, leader_hint)?;
        }
    }
    if body.len() > limit {
        return Err(TransportError::Limit);
    }
    Ok(body)
}

// Preserve the ordinary reply and the maximum result size when the optional
// observation does not fit. Only successful public reads can carry hints.
pub(in crate::raft) fn append_load(body: &mut Vec<u8>, load: ReadLoad, limit: usize) {
    if limit.saturating_sub(body.len()) >= 12 {
        body[..8].copy_from_slice(b"CLGCSH01");
        body.push(load.sql);
        body.push(load.writes);
        body.extend_from_slice(&load.apply_lag.to_be_bytes());
        body.extend_from_slice(&load.zone.to_be_bytes());
    }
}

pub(in crate::raft) fn decode_cell_reply(
    bytes: &[u8],
    cell: &CellHistory,
    schema: [u8; 32],
    keys: &VersionKeys,
    now: u64,
    limit: usize,
    served_by: MemberId,
) -> Result<(Result<CellQueryValue, CommandFailure>, Option<LeaderAdvice>), TransportError> {
    if bytes.len() > limit {
        return Err(TransportError::Limit);
    }
    let mut body = Reader(bytes);
    let sampled = match body.take(8)? {
        b"CLGCQS01" => false,
        b"CLGCSH01" => true,
        _ => return Err(TransportError::Protocol),
    };
    let status = body.byte()?;
    if sampled && status != 0 {
        return Err(TransportError::Protocol);
    }
    let leader_hint = super::advice::decode(&mut body)?;
    let result = if status == 0 {
        let token = CellVersionToken::from_encoded(&body.string(4096)?)
            .map_err(|_| TransportError::Authentication)?;
        let version = keys
            .authenticate_cell(&token, cell, schema, now)
            .map_err(|_| TransportError::Authentication)?;
        let length = u32::from_be_bytes(body.array()?) as usize;
        Ok(CellQueryValue {
            result: body.take(length)?.to_vec(),
            version,
            token,
            served_by,
            load: if sampled {
                Some(ReadLoad {
                    sql: body.byte()?,
                    writes: body.byte()?,
                    apply_lag: u16::from_be_bytes(body.array()?),
                    zone: u64::from_be_bytes(body.array()?),
                })
            } else {
                None
            },
        })
    } else {
        Err(decode_failure(status)?)
    };
    if !body.0.is_empty() {
        return Err(TransportError::Protocol);
    }
    Ok((result, leader_hint))
}

#[cfg(test)]
pub(in crate::raft) fn decode_cell_result(
    bytes: &[u8],
    cell: &CellHistory,
    schema: [u8; 32],
    keys: &VersionKeys,
    now: u64,
    limit: usize,
    served_by: MemberId,
) -> Result<Result<CellQueryValue, CommandFailure>, TransportError> {
    decode_cell_reply(bytes, cell, schema, keys, now, limit, served_by).map(|(result, _)| result)
}
