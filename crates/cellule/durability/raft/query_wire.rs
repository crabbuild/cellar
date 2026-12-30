// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded query RPC frames. Their MAC domains, exporter and framing are
//! separate from Raft messages; a read RPC can never become a consensus step.

use super::query_identity::QueryRoute as Route;
use super::transport::TransportError;
use super::transport_frame::{FrameHead, PREFIX};
use super::transport_options::TransportOptions;
use crate::application::consensus::{CommandFailure, OperationContract, OperationKind};
use crate::peer_auth::PeerAuth;
use crate::raft::hosting::VersionKeys;
use cellule_logic::consensus::{Durability, MemberId};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

#[path = "leader_advice_wire.rs"]
pub(super) mod advice;
#[path = "binding_cell_wire.rs"]
pub(super) mod binding;
#[path = "query_cell_wire.rs"]
pub(super) mod cell;
#[path = "command_cell_wire.rs"]
pub(super) mod command;
#[path = "enrollment_cell_wire.rs"]
pub(super) mod enrollment;
#[path = "name_cell_wire.rs"]
pub(super) mod name;
#[path = "receipt_cell_wire.rs"]
pub(super) mod receipt;

fn durability_code(value: Durability) -> u8 {
    match value {
        Durability::Quorum => 1,
        Durability::S3 => 2,
    }
}

fn read_durability(body: &mut Reader<'_>) -> Result<Durability, TransportError> {
    match body.byte()? {
        1 => Ok(Durability::Quorum),
        2 => Ok(Durability::S3),
        _ => Err(TransportError::Protocol),
    }
}

pub(super) const EXPORT_LABEL: &[u8] = b"EXPORTER-cellule-raft-query-advice-1";
const REQUEST: &[u8] = b"cellule-raft-query-advice-request-1";
const RESPONSE: &[u8] = b"cellule-raft-query-advice-response-1";
const READ_REFUSED: &[u8] = b"CLQDEN01";
const COMMAND_ORIGIN_REFUSED: &[u8] = b"CLQODN01";

/// The frame MAC authenticates this request's identity and body digest before
/// body bytes can establish a typed read refusal. It grants no write disposition.
#[derive(Debug, PartialEq, Eq)]
pub(super) struct ResponseBody {
    digest: [u8; 32],
    read_refusal_allowed: bool,
    command_origin_refusal_allowed: bool,
}

impl ResponseBody {
    pub(super) fn verify(&self, body: &[u8]) -> Result<(), TransportError> {
        if self.digest != <[u8; 32]>::from(Sha256::digest(body)) {
            return Err(TransportError::Authentication);
        }
        if body == READ_REFUSED {
            return Err(if self.read_refusal_allowed {
                TransportError::Refused
            } else {
                // A peer cannot turn an uncertain write into non-admission by
                // returning a read-only refusal under a command request tag.
                TransportError::Protocol
            });
        }
        if body == COMMAND_ORIGIN_REFUSED {
            return Err(if self.command_origin_refusal_allowed {
                TransportError::CommandOriginRefused
            } else {
                TransportError::Protocol
            });
        }
        Ok(())
    }
}

pub(super) fn read_refusal_body(request: &RequestHead) -> Result<&'static [u8], TransportError> {
    if !request.route.is_query() {
        return Err(TransportError::Protocol);
    }
    Ok(READ_REFUSED)
}

/// These command-origin purposes consume the terminal observation.
/// It is deliberately distinct from both read denial and mutation disposition.
/// Enrollment passes the same namespace write-grant check as commands, so a
/// denied origin learns it was refused instead of seeing an opaque disconnect.
/// Like a command's, the observation never settles an earlier uncertain
/// creation; read and empty refusals still cannot decode on enrollment.
pub(super) fn command_origin_refusal_allowed(request: &RequestHead) -> bool {
    request.route.is_command()
        || request.route.command_admission()
            == Some(crate::application::consensus::CommandAdmission::Binding)
        || request.route.is_command_probe()
        || request.route.is_receipt()
        || request.route.is_enrollment()
}

pub(super) fn command_origin_refusal_body(
    request: &RequestHead,
) -> Result<&'static [u8], TransportError> {
    if !command_origin_refusal_allowed(request) {
        return Err(TransportError::Protocol);
    }
    Ok(COMMAND_ORIGIN_REFUSED)
}

fn failure_code(failure: &CommandFailure) -> u8 {
    match failure {
        CommandFailure::VersionUnavailable => 1,
        CommandFailure::WrongIncarnation => 2,
        CommandFailure::UnsupportedCapability => 3,
        CommandFailure::UnsupportedConsistency => 4,
        CommandFailure::Overloaded => 5,
        CommandFailure::CorruptState => 6,
        CommandFailure::StorageFull => 8,
        _ => 7,
    }
}

fn decode_failure(status: u8) -> Result<CommandFailure, TransportError> {
    Ok(match status {
        1 => CommandFailure::VersionUnavailable,
        2 => CommandFailure::WrongIncarnation,
        3 => CommandFailure::UnsupportedCapability,
        4 => CommandFailure::UnsupportedConsistency,
        5 => CommandFailure::Overloaded,
        6 => CommandFailure::CorruptState,
        7 => CommandFailure::Unavailable,
        8 => CommandFailure::StorageFull,
        _ => return Err(TransportError::Protocol),
    })
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct RequestHead {
    pub route: Route,
    sequence: String,
    digest: [u8; 32],
}

impl RequestHead {
    pub fn new(route: Route, sequence: u64, body: &[u8]) -> Self {
        Self {
            route,
            sequence: sequence.to_string(),
            digest: Sha256::digest(body).into(),
        }
    }

    pub fn sequence(&self) -> Result<u64, TransportError> {
        let sequence: u64 = self
            .sequence
            .parse()
            .map_err(|_| TransportError::Protocol)?;
        if sequence == 0 || sequence.to_string() != self.sequence {
            return Err(TransportError::Replay);
        }
        Ok(sequence)
    }

    pub fn verify_body(&self, bytes: &[u8]) -> Result<(), TransportError> {
        if self.digest != <[u8; 32]>::from(Sha256::digest(bytes)) {
            return Err(TransportError::Authentication);
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
enum ResponseKind {
    Result,
    Refused,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ResponseHead {
    route: Route,
    sequence: String,
    request: [u8; 32],
    kind: ResponseKind,
    digest: [u8; 32],
}

pub(super) fn request_head(
    auth: &PeerAuth,
    exporter: &[u8; 32],
    request: &RequestHead,
    body: &[u8],
    options: &TransportOptions,
) -> Result<FrameHead, TransportError> {
    request.sequence()?;
    request.route.validate()?;
    request.verify_body(body)?;
    make_head(
        auth,
        exporter,
        None,
        b"CLQP",
        &serde_json::to_vec(request).map_err(|_| TransportError::Protocol)?,
        body.len(),
        options,
    )
}

pub(super) fn read_request(
    head: &FrameHead,
    auth: &PeerAuth,
    exporter: &[u8; 32],
    options: &TransportOptions,
) -> Result<RequestHead, TransportError> {
    verify_head(head, auth, exporter, None, options)?;
    let request: RequestHead =
        serde_json::from_slice(&head.header).map_err(|_| TransportError::Protocol)?;
    request.sequence()?;
    request.route.validate()?;
    if serde_json::to_vec(&request).map_err(|_| TransportError::Protocol)? != head.header {
        return Err(TransportError::Protocol);
    }
    Ok(request)
}

pub(super) fn response_head(
    auth: &PeerAuth,
    exporter: &[u8; 32],
    request: &RequestHead,
    request_tag: &[u8; 32],
    body: &[u8],
    options: &TransportOptions,
) -> Result<FrameHead, TransportError> {
    reply_head(auth, exporter, request, request_tag, Some(body), options)
}

fn reply_head(
    auth: &PeerAuth,
    exporter: &[u8; 32],
    request: &RequestHead,
    request_tag: &[u8; 32],
    body: Option<&[u8]>,
    options: &TransportOptions,
) -> Result<FrameHead, TransportError> {
    let header = ResponseHead {
        route: request.route.reversed(),
        sequence: request.sequence.clone(),
        request: *request_tag,
        kind: if body.is_some() {
            ResponseKind::Result
        } else {
            ResponseKind::Refused
        },
        digest: Sha256::digest(body.unwrap_or_default()).into(),
    };
    make_head(
        auth,
        exporter,
        Some(request_tag),
        b"CLQA",
        &serde_json::to_vec(&header).map_err(|_| TransportError::Protocol)?,
        body.map_or(0, <[u8]>::len),
        options,
    )
}

pub(super) fn read_response(
    head: &FrameHead,
    auth: &PeerAuth,
    exporter: &[u8; 32],
    request: &RequestHead,
    request_tag: &[u8; 32],
    options: &TransportOptions,
) -> Result<ResponseBody, TransportError> {
    verify_head(head, auth, exporter, Some(request_tag), options)?;
    let header: ResponseHead =
        serde_json::from_slice(&head.header).map_err(|_| TransportError::Protocol)?;
    if header.route != request.route.reversed()
        || header.sequence != request.sequence
        || header.request != *request_tag
        || serde_json::to_vec(&header).map_err(|_| TransportError::Protocol)? != head.header
    {
        return Err(TransportError::Authentication);
    }
    if matches!(header.kind, ResponseKind::Refused) {
        if !request.route.is_query()
            || head.payload_len != 0
            || header.digest != <[u8; 32]>::from(Sha256::digest([]))
        {
            return Err(TransportError::Protocol);
        }
        return Err(TransportError::Refused);
    }
    Ok(ResponseBody {
        digest: header.digest,
        read_refusal_allowed: request.route.is_query(),
        command_origin_refusal_allowed: command_origin_refusal_allowed(request),
    })
}

fn make_head(
    auth: &PeerAuth,
    exporter: &[u8; 32],
    request: Option<&[u8; 32]>,
    magic: &[u8; 4],
    header: &[u8],
    payload_len: usize,
    options: &TransportOptions,
) -> Result<FrameHead, TransportError> {
    let limit = if request.is_some() {
        options.max_query_response_bytes
    } else {
        options.max_query_request_bytes
    };
    if header.is_empty() || header.len() > options.max_header_bytes || payload_len > limit {
        return Err(TransportError::Limit);
    }
    let mut prefix = [0; PREFIX];
    prefix[..4].copy_from_slice(magic);
    prefix[4..8].copy_from_slice(&1u32.to_be_bytes());
    prefix[8..12].copy_from_slice(&(header.len() as u32).to_be_bytes());
    prefix[12..].copy_from_slice(&(payload_len as u64).to_be_bytes());
    let tag = match request {
        Some(request) => auth.raft_tag(RESPONSE, &[exporter, request, &prefix, header]),
        None => auth.raft_tag(REQUEST, &[exporter, &prefix, header]),
    };
    Ok(FrameHead {
        prefix,
        header: header.to_vec(),
        tag,
        payload_len,
    })
}

fn verify_head(
    head: &FrameHead,
    auth: &PeerAuth,
    exporter: &[u8; 32],
    request: Option<&[u8; 32]>,
    options: &TransportOptions,
) -> Result<(), TransportError> {
    let (header, payload) = parse_prefix(&head.prefix, options, request.is_some())?;
    if header != head.header.len() || payload != head.payload_len {
        return Err(TransportError::Protocol);
    }
    let valid = match request {
        Some(request) => auth.verify_raft_tag(
            RESPONSE,
            &[exporter, request, &head.prefix, &head.header],
            &head.tag,
        ),
        None => auth.verify_raft_tag(REQUEST, &[exporter, &head.prefix, &head.header], &head.tag),
    };
    if !valid {
        return Err(TransportError::Authentication);
    }
    Ok(())
}

pub(super) fn parse_prefix(
    bytes: &[u8; PREFIX],
    options: &TransportOptions,
    response: bool,
) -> Result<(usize, usize), TransportError> {
    if &bytes[..4] != if response { b"CLQA" } else { b"CLQP" } || bytes[4..8] != 1u32.to_be_bytes()
    {
        return Err(TransportError::Protocol);
    }
    let header = u32::from_be_bytes(
        bytes[8..12]
            .try_into()
            .map_err(|_| TransportError::Protocol)?,
    ) as usize;
    let payload = u64::from_be_bytes(
        bytes[12..]
            .try_into()
            .map_err(|_| TransportError::Protocol)?,
    );
    let limit = if response {
        options.max_query_response_bytes
    } else {
        options.max_query_request_bytes
    };
    if header == 0 || header > options.max_header_bytes || payload > limit as u64 {
        return Err(TransportError::Limit);
    }
    Ok((header, payload as usize))
}

fn string(bytes: &mut Vec<u8>, text: &str) -> Result<(), TransportError> {
    let length = u16::try_from(text.len()).map_err(|_| TransportError::Limit)?;
    bytes.extend_from_slice(&length.to_be_bytes());
    bytes.extend_from_slice(text.as_bytes());
    Ok(())
}

struct Reader<'a>(&'a [u8]);

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], TransportError> {
        let (value, rest) = self.0.split_at_checked(n).ok_or(TransportError::Protocol)?;
        self.0 = rest;
        Ok(value)
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], TransportError> {
        self.take(N)?
            .try_into()
            .map_err(|_| TransportError::Protocol)
    }

    fn byte(&mut self) -> Result<u8, TransportError> {
        Ok(self.array::<1>()?[0])
    }

    fn string(&mut self, max: usize) -> Result<String, TransportError> {
        let n = u16::from_be_bytes(self.array()?) as usize;
        if n > max {
            return Err(TransportError::Limit);
        }
        Ok(std::str::from_utf8(self.take(n)?)
            .map_err(|_| TransportError::Protocol)?
            .into())
    }
}

#[cfg(all(test, not(cellule_internal_tests)))]
#[path = "query_wire_tests.rs"]
mod tests;
