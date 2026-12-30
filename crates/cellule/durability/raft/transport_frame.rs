// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded marker-1 frames and authenticated acknowledgements. An accepted frame
//! is never an append response, commit proof or snapshot-install proof.

use super::transport::{Lane, TransportError};
use super::transport_options::TransportOptions;
use crate::peer_auth::PeerAuth;
use ::raft::prelude::{Message, MessageType};
use cellule_logic::cell_group::GroupHistory;
use cellule_logic::consensus::{
    ClusterId, DiskLineage, GroupId, IncarnationId, MemberId, NamespaceId, NodeId,
    ProcessGeneration, ReplicaIdentity,
};
use protobuf::Message as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub(crate) const PREFIX: usize = 20;
pub(crate) const TAG: usize = 32;
pub(crate) const EXPORT_LABEL: &[u8] = b"EXPORTER-cellule-raft-1";
const REQUEST: &[u8] = b"cellule-raft-request-1";
const RESPONSE: &[u8] = b"cellule-raft-response-1";

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct WirePeer {
    node: [u8; 16],
    disk: [u8; 16],
    process: [u8; 16],
    #[serde(with = "decimal_text")]
    member: u64,
    label: String,
}

/// JSON headers of other protocols spell a member as canonical decimal text.
mod decimal_text {
    use serde::{de::Error as _, Deserialize as _, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(value: &u64, out: S) -> Result<S::Ok, S::Error> {
        out.collect_str(value)
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(input: D) -> Result<u64, D::Error> {
        super::decimal(&String::deserialize(input)?).map_err(D::Error::custom)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", content = "identity", deny_unknown_fields)]
enum History {
    Group([[u8; 16]; 4]),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Route {
    scope: History,
    schema: [u8; 32],
    source: WirePeer,
    target: WirePeer,
}

impl Route {
    pub fn new_group(
        source: &ReplicaIdentity<GroupHistory>,
        source_label: &str,
        target: &ReplicaIdentity<GroupHistory>,
        target_label: &str,
        schema: [u8; 32],
    ) -> Result<Self, TransportError> {
        if source.scope != target.scope {
            return Err(TransportError::Identity);
        }
        let history = source.scope;
        Ok(Self {
            scope: History::Group([
                history.cluster.bytes(),
                history.namespace.bytes(),
                history.group.bytes(),
                history.incarnation.bytes(),
            ]),
            schema,
            source: WirePeer::new(source, source_label),
            target: WirePeer::new(target, target_label),
        })
    }

    pub fn decode_group(
        &self,
    ) -> Result<(ReplicaIdentity<GroupHistory>, ReplicaIdentity<GroupHistory>), TransportError>
    {
        let History::Group(ids) = self.scope;
        let scope = GroupHistory {
            cluster: ClusterId::new(ids[0]).map_err(|_| TransportError::Identity)?,
            namespace: NamespaceId::new(ids[1]).map_err(|_| TransportError::Identity)?,
            group: GroupId::new(ids[2]).map_err(|_| TransportError::Identity)?,
            incarnation: IncarnationId::new(ids[3]).map_err(|_| TransportError::Identity)?,
        };
        Ok((self.source.decode(scope)?, self.target.decode(scope)?))
    }

    fn validate(&self) -> Result<(), TransportError> {
        self.decode_group()?;
        Ok(())
    }

    pub fn source_host(
        &self,
    ) -> Result<(NodeId, DiskLineage, ProcessGeneration, String), TransportError> {
        let peer = self.source.decode(())?;
        Ok((
            peer.node,
            peer.disk,
            peer.process,
            self.source.label.clone(),
        ))
    }

    pub fn schema(&self) -> [u8; 32] {
        self.schema
    }

    pub fn source_label(&self) -> &str {
        &self.source.label
    }

    pub fn target_label(&self) -> &str {
        &self.target.label
    }

    pub(super) fn reversed(&self) -> Self {
        Self {
            scope: self.scope.clone(),
            schema: self.schema,
            source: self.target.clone(),
            target: self.source.clone(),
        }
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<(), TransportError> {
        let History::Group(ids) = &self.scope;
        for id in ids {
            out.extend_from_slice(id);
        }
        out.extend_from_slice(&self.schema);
        self.source.encode(out)?;
        self.target.encode(out)
    }

    fn read(bytes: &mut &[u8]) -> Result<Self, TransportError> {
        let mut ids = [[0; 16]; 4];
        for id in &mut ids {
            *id = field(bytes)?;
        }
        Ok(Self {
            scope: History::Group(ids),
            schema: field(bytes)?,
            source: WirePeer::read(bytes)?,
            target: WirePeer::read(bytes)?,
        })
    }
}

impl WirePeer {
    fn new<S>(replica: &ReplicaIdentity<S>, label: &str) -> Self {
        Self {
            node: replica.node.bytes(),
            disk: replica.disk.bytes(),
            process: replica.process.bytes(),
            member: replica.member.get(),
            label: label.into(),
        }
    }

    fn encode(&self, out: &mut Vec<u8>) -> Result<(), TransportError> {
        out.extend_from_slice(&self.node);
        out.extend_from_slice(&self.disk);
        out.extend_from_slice(&self.process);
        out.extend_from_slice(&self.member.to_be_bytes());
        out.push(u8::try_from(self.label.len()).map_err(|_| TransportError::Identity)?);
        out.extend_from_slice(self.label.as_bytes());
        Ok(())
    }

    fn read(bytes: &mut &[u8]) -> Result<Self, TransportError> {
        let (node, disk, process) = (field(bytes)?, field(bytes)?, field(bytes)?);
        let member = u64::from_be_bytes(field(bytes)?);
        let [length] = field(bytes)?;
        let (label, rest) = bytes
            .split_at_checked(length.into())
            .ok_or(TransportError::Protocol)?;
        *bytes = rest;
        Ok(Self {
            node,
            disk,
            process,
            member,
            label: std::str::from_utf8(label)
                .map_err(|_| TransportError::Protocol)?
                .into(),
        })
    }

    fn decode<S>(&self, scope: S) -> Result<ReplicaIdentity<S>, TransportError> {
        crate::machine::validate_node_name(&self.label).map_err(|_| TransportError::Identity)?;
        Ok(ReplicaIdentity {
            scope,
            node: NodeId::new(self.node).map_err(|_| TransportError::Identity)?,
            disk: DiskLineage::new(self.disk).map_err(|_| TransportError::Identity)?,
            process: ProcessGeneration::new(self.process).map_err(|_| TransportError::Identity)?,
            member: MemberId::new(self.member).map_err(|_| TransportError::Identity)?,
        })
    }
}

/// Fixed-width fields around two short labels, because every message has one.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RequestHeader {
    protocol: [u8; 32],
    pub route: Route,
    sequence: u64,
    pub lane: Lane,
    body_digest: [u8; 32],
}

impl RequestHeader {
    pub fn new(route: Route, sequence: u64, lane: Lane, body: &[u8]) -> Self {
        Self {
            protocol: protocol_digest(),
            route,
            sequence,
            lane,
            body_digest: Sha256::digest(body).into(),
        }
    }

    fn encode(&self) -> Result<Vec<u8>, TransportError> {
        let mut out = Vec::with_capacity(384);
        out.extend_from_slice(&self.protocol);
        out.extend_from_slice(&self.sequence.to_be_bytes());
        out.push(match self.lane {
            Lane::Control => 0,
            Lane::Data => 1,
        });
        out.extend_from_slice(&self.body_digest);
        self.route.encode(&mut out)?;
        Ok(out)
    }

    /// Every byte belongs to one field, so a header has a single encoding.
    fn decode(mut bytes: &[u8]) -> Result<Self, TransportError> {
        let bytes = &mut bytes;
        let header = Self {
            protocol: field(bytes)?,
            sequence: u64::from_be_bytes(field(bytes)?),
            lane: match field(bytes)? {
                [0] => Lane::Control,
                [1] => Lane::Data,
                _ => return Err(TransportError::Protocol),
            },
            body_digest: field(bytes)?,
            route: Route::read(bytes)?,
        };
        if !bytes.is_empty() {
            return Err(TransportError::Protocol);
        }
        Ok(header)
    }

    pub fn sequence(&self) -> Result<u64, TransportError> {
        if self.sequence == 0 {
            return Err(TransportError::Replay);
        }
        Ok(self.sequence)
    }

    pub fn set_sequence(&mut self, sequence: u64) {
        self.sequence = sequence;
    }

    pub fn validate(&self) -> Result<(), TransportError> {
        if self.protocol != protocol_digest() {
            return Err(TransportError::Protocol);
        }
        self.sequence()?;
        self.route.validate()?;
        Ok(())
    }

    pub fn verify_body(
        &self,
        bytes: &[u8],
        options: &TransportOptions,
    ) -> Result<Message, TransportError> {
        if bytes.len() > payload_limit(self.lane, options) {
            return Err(TransportError::Limit);
        }
        if self.body_digest != <[u8; 32]>::from(Sha256::digest(bytes)) {
            return Err(TransportError::Authentication);
        }
        // Preflight the protobuf without allocating repeated entries or nested
        // unknown fields. Bounding the encoded bytes alone does not bound the
        // number of decoded Entry objects.
        scan_message(bytes, options.max_entries)?;
        let message = Message::parse_from_bytes(bytes).map_err(|_| TransportError::Protocol)?;
        self.route.validate()?;
        let source = self.route.source.decode(())?;
        let target = self.route.target.decode(())?;
        if message.from != source.member.get()
            || message.to != target.member.get()
            || classify(&message)? != self.lane
        {
            return Err(TransportError::Identity);
        }
        Ok(message)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Disposition {
    Accepted,
    UnknownGroup,
    StalePeer,
    Overloaded,
    Refused,
}

impl Disposition {
    fn code(self) -> u8 {
        match self {
            Self::Accepted => 0,
            Self::UnknownGroup => 1,
            Self::StalePeer => 2,
            Self::Overloaded => 3,
            Self::Refused => 4,
        }
    }

    fn from_header(bytes: &[u8]) -> Result<Self, TransportError> {
        Ok(match bytes {
            [0] => Self::Accepted,
            [1] => Self::UnknownGroup,
            [2] => Self::StalePeer,
            [3] => Self::Overloaded,
            [4] => Self::Refused,
            _ => return Err(TransportError::Protocol),
        })
    }
}

pub(crate) struct FrameHead {
    pub prefix: [u8; PREFIX],
    pub header: Vec<u8>,
    pub tag: [u8; TAG],
    pub payload_len: usize,
}

impl FrameHead {
    pub fn request(
        &self,
        auth: &PeerAuth,
        exporter: &[u8; 32],
    ) -> Result<RequestHeader, TransportError> {
        if &self.prefix[..4] != b"CLRP"
            || !auth.verify_raft_tag(REQUEST, &[exporter, &self.prefix, &self.header], &self.tag)
        {
            return Err(TransportError::Authentication);
        }
        let header = RequestHeader::decode(&self.header)?;
        header.validate()?;
        Ok(header)
    }

    /// The answer to the request with this tag. That tag already binds the
    /// request's protocol, channel, route, sequence and body.
    pub fn response(
        &self,
        auth: &PeerAuth,
        exporter: &[u8; 32],
        request_tag: &[u8; 32],
    ) -> Result<Disposition, TransportError> {
        if &self.prefix[..4] != b"CLRA"
            || self.payload_len != 0
            || !auth.verify_raft_tag(
                RESPONSE,
                &[exporter, request_tag, &self.prefix, &self.header],
                &self.tag,
            )
        {
            return Err(TransportError::Authentication);
        }
        Disposition::from_header(&self.header)
    }
}

pub(crate) fn request_head(
    auth: &PeerAuth,
    exporter: &[u8; 32],
    request: &RequestHeader,
    payload_len: usize,
    options: &TransportOptions,
) -> Result<FrameHead, TransportError> {
    request.validate()?;
    let header = request.encode()?;
    if payload_len > payload_limit(request.lane, options) {
        return Err(TransportError::Limit);
    }
    let prefix = prefix(b"CLRP", header.len(), payload_len, options)?;
    let tag = auth.raft_tag(REQUEST, &[exporter, &prefix, &header]);
    Ok(FrameHead {
        prefix,
        header,
        tag,
        payload_len,
    })
}

pub(crate) fn response_head(
    auth: &PeerAuth,
    exporter: &[u8; 32],
    request_tag: &[u8; 32],
    disposition: Disposition,
    options: &TransportOptions,
) -> Result<FrameHead, TransportError> {
    let header = vec![disposition.code()];
    let prefix = prefix(b"CLRA", header.len(), 0, options)?;
    let tag = auth.raft_tag(RESPONSE, &[exporter, request_tag, &prefix, &header]);
    Ok(FrameHead {
        prefix,
        header,
        tag,
        payload_len: 0,
    })
}

fn prefix(
    magic: &[u8; 4],
    header: usize,
    payload: usize,
    options: &TransportOptions,
) -> Result<[u8; PREFIX], TransportError> {
    if header == 0 || header > options.max_header_bytes || payload > options.max_message_bytes {
        return Err(TransportError::Limit);
    }
    let mut bytes = [0; PREFIX];
    bytes[..4].copy_from_slice(magic);
    bytes[4..8].copy_from_slice(&1_u32.to_be_bytes());
    bytes[8..12].copy_from_slice(&(header as u32).to_be_bytes());
    bytes[12..].copy_from_slice(&(payload as u64).to_be_bytes());
    Ok(bytes)
}

pub(crate) fn parse_prefix(
    bytes: &[u8; PREFIX],
    options: &TransportOptions,
    lane: Lane,
    response: bool,
) -> Result<(usize, usize), TransportError> {
    let magic = if response { b"CLRA" } else { b"CLRP" };
    if &bytes[..4] != magic || bytes[4..8] != 1_u32.to_be_bytes() {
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
    if header == 0
        || header > options.max_header_bytes
        || payload > payload_limit(lane, options) as u64
        || (response && payload != 0)
    {
        return Err(TransportError::Limit);
    }
    Ok((header, payload as usize))
}

pub(crate) fn payload_limit(lane: Lane, options: &TransportOptions) -> usize {
    match lane {
        Lane::Control => options.max_control_bytes,
        Lane::Data => options.max_message_bytes,
    }
}

pub(crate) fn classify(message: &Message) -> Result<Lane, TransportError> {
    use MessageType::*;
    match message.get_msg_type() {
        MsgAppend if !message.entries.is_empty() => Ok(Lane::Data),
        MsgSnapshot => Ok(Lane::Data),
        MsgAppend
        | MsgAppendResponse
        | MsgRequestVote
        | MsgRequestVoteResponse
        | MsgHeartbeat
        | MsgHeartbeatResponse
        | MsgTimeoutNow
        | MsgReadIndex
        | MsgReadIndexResp
        | MsgRequestPreVote
        | MsgRequestPreVoteResponse => {
            if message.has_snapshot()
                || (!message.entries.is_empty()
                    && !matches!(message.get_msg_type(), MsgReadIndex | MsgReadIndexResp))
            {
                return Err(TransportError::Protocol);
            }
            Ok(Lane::Control)
        }
        _ => Err(TransportError::Protocol),
    }
}

/// Whether these bytes start with a whole request, so reading it cannot wait.
pub(crate) fn is_whole(bytes: &[u8], options: &TransportOptions, lane: Lane) -> bool {
    bytes.split_first_chunk().is_some_and(|(prefix, rest)| {
        parse_prefix(prefix, options, lane, false)
            .is_ok_and(|(header, payload)| rest.len() >= header + TAG + payload)
    })
}

fn protocol_digest() -> [u8; 32] {
    static DIGEST: std::sync::OnceLock<[u8; 32]> = std::sync::OnceLock::new();
    *DIGEST.get_or_init(|| {
        Sha256::digest(
            b"cellule-raft-peer-1:typed-history:tls13-exporter:hmac-sha256:fixed-header:protobuf2:bounded-strict:extent-stream",
        )
        .into()
    })
}

/// Take the next `N` header bytes.
fn field<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N], TransportError> {
    let (field, rest) = bytes.split_first_chunk().ok_or(TransportError::Protocol)?;
    *bytes = rest;
    Ok(*field)
}

pub(super) fn decimal(value: &str) -> Result<u64, TransportError> {
    if value.is_empty()
        || value.len() > 20
        || !value.bytes().all(|b| b.is_ascii_digit())
        || (value.len() > 1 && value.starts_with('0'))
    {
        return Err(TransportError::Protocol);
    }
    value.parse().map_err(|_| TransportError::Protocol)
}

/// Strict wire scanner with fixed nesting depth (Message -> Snapshot -> Metadata
/// -> ConfState). Unknown/duplicate singular fields and groups are refused.
pub(crate) fn scan_message(bytes: &[u8], max_entries: usize) -> Result<(), TransportError> {
    scan(bytes, Kind::Message, max_entries)
}

#[derive(Clone, Copy)]
enum Kind {
    Message,
    Entry,
    Snapshot,
    Metadata,
    ConfState,
}

fn scan(mut bytes: &[u8], kind: Kind, max_entries: usize) -> Result<(), TransportError> {
    let mut seen = 0_u32;
    let mut repeated = 0_usize;
    while !bytes.is_empty() {
        let key = varint(&mut bytes)?;
        let field = key >> 3;
        let wire = key & 7;
        if field == 0 || field > 16 {
            return Err(TransportError::Protocol);
        }
        let is_repeated = matches!(kind, Kind::Message) && field == 7
            || matches!(kind, Kind::ConfState) && field <= 4;
        let bit = 1_u32 << field;
        if !is_repeated && seen & bit != 0 {
            return Err(TransportError::Protocol);
        }
        seen |= bit;
        let (allowed, nested) = match kind {
            Kind::Message => (
                matches!(field, 1..=16),
                match field {
                    7 => Some(Kind::Entry),
                    9 => Some(Kind::Snapshot),
                    _ => None,
                },
            ),
            Kind::Entry => (matches!(field, 1..=6), None),
            Kind::Snapshot => (field <= 2, (field == 2).then_some(Kind::Metadata)),
            Kind::Metadata => (field <= 3, (field == 1).then_some(Kind::ConfState)),
            Kind::ConfState => (field <= 5, None),
        };
        if !allowed {
            return Err(TransportError::Protocol);
        }
        let binary = match kind {
            Kind::Message => matches!(field, 7 | 9 | 12),
            Kind::Entry => matches!(field, 4 | 6),
            Kind::Snapshot => true,
            Kind::Metadata => field == 1,
            Kind::ConfState => field <= 4 && wire == 2,
        };
        if binary {
            if wire != 2 {
                return Err(TransportError::Protocol);
            }
            let length = usize::try_from(varint(&mut bytes)?).map_err(|_| TransportError::Limit)?;
            if length > bytes.len() {
                return Err(TransportError::Protocol);
            }
            let value = &bytes[..length];
            bytes = &bytes[length..];
            if matches!(kind, Kind::Message) && field == 7 {
                repeated += 1;
                if repeated > max_entries {
                    return Err(TransportError::Limit);
                }
            }
            if matches!(kind, Kind::Message) && field == 9 && length > 64 * 1024 {
                return Err(TransportError::Limit);
            }
            if matches!(kind, Kind::ConfState) {
                let mut packed = value;
                while !packed.is_empty() {
                    varint(&mut packed)?;
                    repeated += 1;
                    if repeated > 128 {
                        return Err(TransportError::Limit);
                    }
                }
            } else if let Some(nested) = nested {
                scan(value, nested, max_entries)?;
            }
        } else {
            if wire != 0 {
                return Err(TransportError::Protocol);
            }
            let value = varint(&mut bytes)?;
            if matches!(kind, Kind::Message) && field == 1 && value > 18
                || matches!(kind, Kind::Entry) && field == 1 && value > 2
            {
                return Err(TransportError::Protocol);
            }
            if value > 1
                && (matches!(kind, Kind::Message) && field == 10
                    || matches!(kind, Kind::Entry) && field == 5
                    || matches!(kind, Kind::ConfState) && field == 5)
            {
                return Err(TransportError::Protocol);
            }
            if matches!(kind, Kind::ConfState) && field <= 4 {
                repeated += 1;
                if repeated > 128 {
                    return Err(TransportError::Limit);
                }
            }
        }
    }
    Ok(())
}

fn varint(bytes: &mut &[u8]) -> Result<u64, TransportError> {
    let mut value = 0_u64;
    for shift in (0..70).step_by(7) {
        let (&byte, tail) = bytes.split_first().ok_or(TransportError::Protocol)?;
        *bytes = tail;
        if shift == 63 && byte > 1 {
            return Err(TransportError::Protocol);
        }
        value |= ((byte & 127) as u64) << shift;
        if byte & 128 == 0 {
            if shift != 0 && byte == 0 {
                return Err(TransportError::Protocol);
            }
            return Ok(value);
        }
    }
    Err(TransportError::Protocol)
}

#[cfg(test)]
#[path = "transport_frame_tests.rs"]
mod tests;
