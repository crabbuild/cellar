// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Leader-to-owner exchanges of shared-group WebSocket sessions.
//!
//! The leader replica of a cell's group prepares, releases or aborts an output
//! batch, probes a lease or renews it, at the exact process that owns the
//! session. The owner accepts an exchange only for its own process and only
//! from a replica that its routing view lists for that group. Bodies carry
//! frames and ids; the authenticated head binds their digest to the TLS
//! session. See
//! `docs/design/multi-raft/cell-groups/websocket-sessions.md`.
use super::snapshots::{read_bulk_head, Wire};
use super::*;
use crate::ws_registry::WsOut;
use crate::ws_shared::{Action, Batch, Outcome, SharedSessions, Term};
use cellar_logic::consensus::{
    DiskLineage, GroupId, IncarnationId, MemberId, NodeIdentity, ProcessGeneration,
};
use sha2::{Digest, Sha256};

pub(super) const REQUEST_MAGIC: &[u8; 4] = b"CLWQ";
const RESPONSE_MAGIC: &[u8; 4] = b"CLWR";
pub(super) const EXPORT_LABEL: &[u8] = b"EXPORTER-cellar-raft-websocket-sessions-1";
const REQUEST_PURPOSE: &[u8] = b"cellar-websocket-session-request-1";
const RESPONSE_PURPOSE: &[u8] = b"cellar-websocket-session-response-1";
/// Per-frame body overhead: id, kind and length.
const FRAME_OVERHEAD: usize = 8 + 1 + 4;
const MAX_REQUEST_BODY: usize = crate::ws_shared::MAX_BATCH_BYTES
    + crate::ws_shared::MAX_BATCH_IDS * FRAME_OVERHEAD
    + 8 * crate::ws_shared::MAX_BATCH_IDS;
const MAX_REPLY_BODY: usize = crate::ws_shared::MAX_BATCH_IDS * 17;
const MAX_TIMEOUT_MS: u64 = 10_000;

const TEXT: u8 = 1;
const BINARY: u8 = 2;
const CLOSE: u8 = 3;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Endpoint {
    node: [u8; 16],
    disk: [u8; 16],
    process: [u8; 16],
    label: String,
}

impl Endpoint {
    fn new(identity: &NodeIdentity, label: &str) -> Self {
        Self {
            node: identity.node.bytes(),
            disk: identity.disk.bytes(),
            process: identity.process.bytes(),
            label: label.to_owned(),
        }
    }

    fn identity(&self) -> Result<NodeIdentity, TransportError> {
        crate::machine::validate_node_name(&self.label).map_err(|_| TransportError::Identity)?;
        Ok(NodeIdentity {
            node: NodeId::new(self.node).map_err(|_| TransportError::Identity)?,
            disk: DiskLineage::new(self.disk).map_err(|_| TransportError::Identity)?,
            process: ProcessGeneration::new(self.process).map_err(|_| TransportError::Identity)?,
        })
    }
}

/// The leader replica of one group and the owner process it addresses.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct SessionRoute {
    group: [[u8; 16]; 4],
    schema: [u8; 32],
    member: u64,
    source: Endpoint,
    target: Endpoint,
}

impl SessionRoute {
    fn history(&self) -> Result<GroupHistory, TransportError> {
        let [cluster, namespace, group, incarnation] = self.group;
        Ok(GroupHistory {
            cluster: ClusterId::new(cluster).map_err(|_| TransportError::Identity)?,
            namespace: NamespaceId::new(namespace).map_err(|_| TransportError::Identity)?,
            group: GroupId::new(group).map_err(|_| TransportError::Identity)?,
            incarnation: IncarnationId::new(incarnation).map_err(|_| TransportError::Identity)?,
        })
    }

    /// The source replica, with its member, node and process identities.
    fn source(&self) -> Result<ReplicaIdentity<GroupHistory>, TransportError> {
        let node = self.source.identity()?;
        Ok(ReplicaIdentity {
            scope: self.history()?,
            node: node.node,
            member: MemberId::new(self.member).map_err(|_| TransportError::Identity)?,
            disk: node.disk,
            process: node.process,
        })
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", deny_unknown_fields)]
enum Pair {
    Clear,
    Set { request: String, response: String },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", deny_unknown_fields)]
enum Head {
    /// Frames travel in the body.
    Prepare {
        batch: u64,
        opens: Vec<(u64, [u8; 16])>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pair: Option<Pair>,
    },
    Release {
        batch: u64,
    },
    Abort {
        batch: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        close: Option<u16>,
    },
    /// Ids travel in the body.
    Probe {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        pair: Option<(String, String)>,
    },
    /// Ids travel in the body.
    Renew,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Request {
    route: SessionRoute,
    cell: [u8; 32],
    term: u64,
    timeout_ms: u64,
    head: Head,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    body: Option<[u8; 32]>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "status", deny_unknown_fields)]
enum Reply {
    Prepared,
    Released,
    Aborted,
    /// Held ids and timestamps travel in the body.
    Held {
        body: [u8; 32],
    },
    Stale,
    Refused,
}

fn digest(body: &[u8]) -> Option<[u8; 32]> {
    (!body.is_empty()).then(|| Sha256::digest(body).into())
}

/// Encode an action as its authenticated head and its body.
fn encode_action(action: Action) -> Result<(Head, Vec<u8>), TransportError> {
    Ok(match action {
        Action::Prepare(
            batch,
            Batch {
                opens,
                frames,
                auto_response,
            },
        ) => {
            if opens.len() > crate::ws_shared::MAX_BATCH_IDS
                || frames.len()
                    > crate::ws_shared::MAX_BATCH_IDS * crate::ws_shared::MAX_PENDING_FRAMES
            {
                return Err(TransportError::Limit);
            }
            let mut body = Vec::new();
            for (id, frame) in &frames {
                body.extend_from_slice(&id.to_be_bytes());
                let (kind, payload): (u8, std::borrow::Cow<'_, [u8]>) = match frame {
                    WsOut::Text(text) => (TEXT, text.as_bytes().into()),
                    WsOut::Binary(data) => (BINARY, data.as_slice().into()),
                    WsOut::Close(code, reason) => {
                        let mut close = code.to_be_bytes().to_vec();
                        close.extend_from_slice(reason.as_bytes());
                        (CLOSE, close.into())
                    }
                };
                body.push(kind);
                body.extend_from_slice(
                    &u32::try_from(payload.len())
                        .map_err(|_| TransportError::Limit)?
                        .to_be_bytes(),
                );
                body.extend_from_slice(&payload);
                if body.len() > MAX_REQUEST_BODY {
                    return Err(TransportError::Limit);
                }
            }
            let pair = auto_response.map(|pair| match pair {
                Some((request, response)) => Pair::Set { request, response },
                None => Pair::Clear,
            });
            (Head::Prepare { batch, opens, pair }, body)
        }
        Action::Release(batch) => (Head::Release { batch }, Vec::new()),
        Action::Abort(batch, close) => (Head::Abort { batch, close }, Vec::new()),
        Action::Probe(ids, pair) => (Head::Probe { pair }, encode_ids(&ids)?),
        Action::Renew(ids) => (Head::Renew, encode_ids(&ids)?),
    })
}

fn encode_ids(ids: &[u64]) -> Result<Vec<u8>, TransportError> {
    if ids.len() > crate::ws_shared::MAX_BATCH_IDS {
        return Err(TransportError::Limit);
    }
    Ok(ids.iter().flat_map(|id| id.to_be_bytes()).collect())
}

fn decode_ids(body: &[u8]) -> Result<Vec<u64>, TransportError> {
    if !body.len().is_multiple_of(8) || body.len() / 8 > crate::ws_shared::MAX_BATCH_IDS {
        return Err(TransportError::Protocol);
    }
    let (ids, _) = body.as_chunks::<8>();
    Ok(ids.iter().map(|id| u64::from_be_bytes(*id)).collect())
}

fn take<'a>(body: &mut &'a [u8], len: usize) -> Result<&'a [u8], TransportError> {
    let (value, rest) = body.split_at_checked(len).ok_or(TransportError::Protocol)?;
    *body = rest;
    Ok(value)
}

fn decode_action(head: Head, mut body: &[u8]) -> Result<Action, TransportError> {
    let protocol = |_| TransportError::Protocol;
    Ok(match head {
        Head::Prepare { batch, opens, pair } => {
            if opens.len() > crate::ws_shared::MAX_BATCH_IDS || opens.iter().any(|(id, _)| *id == 0)
            {
                return Err(TransportError::Protocol);
            }
            let mut frames = Vec::new();
            while !body.is_empty() {
                let id = u64::from_be_bytes(take(&mut body, 8)?.try_into().map_err(protocol)?);
                let kind = take(&mut body, 1)?[0];
                let len =
                    u32::from_be_bytes(take(&mut body, 4)?.try_into().map_err(protocol)?) as usize;
                let payload = take(&mut body, len)?;
                if id == 0 {
                    return Err(TransportError::Protocol);
                }
                let frame = match kind {
                    TEXT => WsOut::Text(
                        std::str::from_utf8(payload)
                            .map_err(|_| TransportError::Protocol)?
                            .to_owned(),
                    ),
                    BINARY => WsOut::Binary(payload.to_vec()),
                    CLOSE => {
                        let (code, reason) = payload
                            .split_at_checked(2)
                            .ok_or(TransportError::Protocol)?;
                        WsOut::Close(
                            u16::from_be_bytes(code.try_into().map_err(protocol)?),
                            std::str::from_utf8(reason)
                                .map_err(|_| TransportError::Protocol)?
                                .to_owned(),
                        )
                    }
                    _ => return Err(TransportError::Protocol),
                };
                frames.push((id, frame));
            }
            let auto_response = pair.map(|pair| match pair {
                Pair::Set { request, response } => Some((request, response)),
                Pair::Clear => None,
            });
            if let Some(Some((request, response))) = &auto_response {
                crate::storage::websocket_sessions::validate_auto_response(request, response)
                    .map_err(|_| TransportError::Protocol)?;
            }
            Action::Prepare(
                batch,
                Batch {
                    opens,
                    frames,
                    auto_response,
                },
            )
        }
        Head::Release { batch } if body.is_empty() => Action::Release(batch),
        Head::Abort { batch, close } if body.is_empty() => Action::Abort(batch, close),
        Head::Probe { pair } => {
            let ids = decode_ids(body)?;
            if let Some((request, response)) = &pair {
                crate::storage::websocket_sessions::validate_auto_response(request, response)
                    .map_err(|_| TransportError::Protocol)?;
            }
            Action::Probe(ids, pair)
        }
        Head::Renew => Action::Renew(decode_ids(body)?),
        Head::Release { .. } | Head::Abort { .. } => return Err(TransportError::Protocol),
    })
}

fn encode_held(held: &[(u64, Option<f64>)]) -> Vec<u8> {
    let mut body = Vec::with_capacity(held.len() * 17);
    for (id, at) in held {
        body.extend_from_slice(&id.to_be_bytes());
        match at {
            Some(at) => {
                body.push(1);
                body.extend_from_slice(&at.to_bits().to_be_bytes());
            }
            None => {
                body.push(0);
                body.extend_from_slice(&[0; 8]);
            }
        }
    }
    body
}

fn decode_held(body: &[u8]) -> Result<Vec<(u64, Option<f64>)>, TransportError> {
    if !body.len().is_multiple_of(17) || body.len() / 17 > crate::ws_shared::MAX_BATCH_IDS {
        return Err(TransportError::Protocol);
    }
    let (entries, _) = body.as_chunks::<17>();
    entries
        .iter()
        .map(|entry| {
            let (id, rest) = entry.split_at(8);
            let id = u64::from_be_bytes(id.try_into().expect("eight bytes"));
            let at = f64::from_bits(u64::from_be_bytes(
                rest[1..].try_into().expect("eight bytes"),
            ));
            match entry[8] {
                0 => Ok((id, None)),
                1 if at.is_finite() => Ok((id, Some(at))),
                _ => Err(TransportError::Protocol),
            }
        })
        .collect()
}

/// The leader replica, group schema and term that address one cell's owners.
pub(crate) struct SessionSource<'a> {
    pub leader: &'a ReplicaIdentity<GroupHistory>,
    pub schema: [u8; 32],
    pub term: u64,
    pub cell: [u8; 32],
}

/// The owner's endpoint for one exchange.
struct Target {
    peer: RaftPeerNode,
    pool: Arc<Pool>,
}

impl RaftTransport {
    /// This process as a session owner.
    pub(crate) fn session_owner(&self) -> crate::ws_shared::Owner {
        let limits = self.handle.0.runtime.log().limits();
        crate::ws_shared::owner(&NodeIdentity {
            node: limits.node,
            disk: limits.disk,
            process: limits.process,
        })
    }

    /// Deliver session exchanges that this process's routing view authorizes.
    pub(crate) fn install_session_owner(&self, sessions: &Arc<SharedSessions>) {
        if let Ok(mut owner) = self.handle.0.session_owner.lock() {
            *owner = Some(Arc::downgrade(sessions));
        }
    }

    /// Make one exchange with `owner` as the source's leader replica of the
    /// cell's group. `StalePeer` means another process now holds the owner's
    /// node, so the owner's transports are gone.
    pub(crate) async fn session_exchange(
        &self,
        source: SessionSource<'_>,
        owner: &NodeIdentity,
        action: Action,
        deadline: u64,
    ) -> Result<Outcome, TransportError> {
        let SessionSource {
            leader,
            schema,
            term,
            cell,
        } = source;
        let state = self.handle.0.clone();
        let now = state.domain.mono_ms().map_err(|_| TransportError::Closed)?;
        if deadline <= now {
            return Err(TransportError::Timeout);
        }
        let deadline = deadline.min(now + MAX_TIMEOUT_MS);
        let target = state.session_target(&leader.scope, owner)?;
        let (head, body) = encode_action(action)?;
        let local = state.runtime.log().limits();
        let route = SessionRoute {
            group: [
                leader.scope.cluster.bytes(),
                leader.scope.namespace.bytes(),
                leader.scope.group.bytes(),
                leader.scope.incarnation.bytes(),
            ],
            schema,
            member: leader.member.get(),
            source: Endpoint::new(
                &NodeIdentity {
                    node: local.node,
                    disk: local.disk,
                    process: local.process,
                },
                state.auth.source(),
            ),
            target: Endpoint::new(owner, &target.peer.label),
        };
        let request = Request {
            route,
            cell,
            term,
            timeout_ms: deadline - now,
            head,
            body: digest(&body),
        };
        state
            .seed_until(
                deadline,
                state.bounded(
                    Some(&target.pool),
                    state.session_round_trip(&target, &request, &body),
                ),
            )
            .await
    }
}

impl State {
    fn session_charge(&self, body: usize) -> usize {
        2 * (self.options.max_header_bytes + frame::PREFIX + frame::TAG) + body + MAX_REPLY_BODY
    }

    /// Resolve the owner's exact process from the namespace command-origin
    /// grant that admits its commands, else from its peer pool.
    fn session_target(
        &self,
        history: &GroupHistory,
        owner: &NodeIdentity,
    ) -> Result<Target, TransportError> {
        let registry = self.registry.lock().map_err(|_| TransportError::Closed)?;
        self.admit(&registry)?;
        let pool = registry
            .pools
            .get(&owner.node)
            .cloned()
            .ok_or(TransportError::Refused)?;
        let granted = registry
            .command_origins
            .get(&(history.cluster, history.namespace, owner.node))
            .filter(|grant| !*grant.stop.borrow())
            .and_then(|grant| grant.peer.clone())
            .filter(|peer| *peer == pool.peer);
        let peer = granted.unwrap_or_else(|| pool.peer.clone());
        if peer.node != owner.node || peer.disk != owner.disk || peer.process != owner.process {
            return Err(TransportError::StalePeer);
        }
        Ok(Target { peer, pool })
    }

    async fn session_round_trip(
        &self,
        target: &Target,
        request: &Request,
        body: &[u8],
    ) -> Result<Outcome, TransportError> {
        let charge = self.session_charge(body.len());
        let _node = self
            .outgoing
            .control
            .acquire(charge)
            .ok_or(TransportError::Overloaded)?;
        let _peer = target
            .pool
            .outgoing
            .control
            .acquire(charge)
            .ok_or(TransportError::Overloaded)?;
        let _connection = self.outgoing_connections.acquire(Lane::Control);
        let tcp = TcpStream::connect(target.peer.control_address).await?;
        tcp.set_nodelay(true)?;
        let tcp = self.observed_socket(tcp, metrics::Lane::Control);
        let name = rustls::pki_types::ServerName::try_from(target.peer.server_name.clone())
            .map_err(|_| TransportError::Identity)?;
        let mut stream = tokio_rustls::TlsConnector::from(self.tls.client.clone())
            .connect(name, tcp)
            .await
            .map_err(|error| TransportError::Tls(error.to_string()))?;
        let exporter = stream
            .get_ref()
            .1
            .export_keying_material([0; 32], EXPORT_LABEL, None)
            .map_err(|error| TransportError::Tls(error.to_string()))?;
        let wire = Wire {
            auth: &self.auth,
            exporter: &exporter,
            options: &self.options,
            max_body: MAX_REQUEST_BODY,
        };
        let head = wire.encode(REQUEST_MAGIC, REQUEST_PURPOSE, &[], request, body)?;
        write_frame(&mut stream, &head, body).await?;
        stream.flush().await?;
        let response = read_bulk_head(
            &mut stream,
            None,
            RESPONSE_MAGIC,
            MAX_REPLY_BODY,
            &self.options,
        )
        .await?;
        let reply: Reply =
            wire.decode(RESPONSE_MAGIC, RESPONSE_PURPOSE, &response, Some(&head.tag))?;
        let mut reply_body = vec![0; response.payload_len];
        if !reply_body.is_empty() {
            stream.read_exact(&mut reply_body).await?;
        }
        Ok(match reply {
            Reply::Prepared if reply_body.is_empty() => Outcome::Prepared,
            Reply::Released if reply_body.is_empty() => Outcome::Released,
            Reply::Aborted if reply_body.is_empty() => Outcome::Aborted,
            Reply::Stale if reply_body.is_empty() => Outcome::Stale,
            Reply::Refused if reply_body.is_empty() => Outcome::Refused,
            // An empty held list travels with the all-zero digest.
            Reply::Held { body } if digest(&reply_body).unwrap_or([0; 32]) == body => {
                Outcome::Held(decode_held(&reply_body)?)
            }
            _ => return Err(TransportError::Protocol),
        })
    }

    /// Authorize an exchange: this process is the target, and the source is a
    /// replica that this process's routing view lists for the group.
    fn authorize_session(&self, route: &SessionRoute) -> Result<Arc<Pool>, TransportError> {
        let source = route.source()?;
        let target = route.target.identity()?;
        let local = self.runtime.log().limits();
        if target.node != local.node
            || target.disk != local.disk
            || target.process != local.process
            || route.target.label != self.auth.source()
        {
            return Err(TransportError::StalePeer);
        }
        let registry = self.registry.lock().map_err(|_| TransportError::Closed)?;
        self.admit(&registry)?;
        let view = registry
            .physical_groups
            .get(&source.scope)
            .or_else(|| registry.cell_query_groups.get(&source.scope))
            .ok_or(TransportError::UnknownGroup)?;
        if view.schema_digest != route.schema {
            return Err(TransportError::StalePeer);
        }
        let peer = view
            .peers
            .iter()
            .find(|peer| peer.replica == source && peer.label == route.source.label)
            .ok_or(TransportError::StalePeer)?;
        registry
            .pools
            .get(&source.node)
            .filter(|pool| pool.peer.same_host(peer))
            .cloned()
            .ok_or(TransportError::StalePeer)
    }

    pub(super) async fn receive_session<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        stream: &mut S,
        exporter: &[u8; 32],
        prefix: [u8; frame::PREFIX],
        connected_at: u64,
    ) -> Result<(), TransportError> {
        let head = self
            .bounded(
                None,
                read_bulk_head(
                    stream,
                    Some(prefix),
                    REQUEST_MAGIC,
                    MAX_REQUEST_BODY,
                    &self.options,
                ),
            )
            .await?;
        let charge = self.session_charge(head.payload_len);
        let _node = self
            .incoming
            .control
            .acquire(charge)
            .ok_or(TransportError::Overloaded)?;
        let wire = Wire {
            auth: &self.auth,
            exporter,
            options: &self.options,
            max_body: MAX_REQUEST_BODY,
        };
        let request: Request = wire.decode(REQUEST_MAGIC, REQUEST_PURPOSE, &head, None)?;
        let now = self.domain.mono_ms().map_err(|_| TransportError::Closed)?;
        if !(1..=MAX_TIMEOUT_MS).contains(&request.timeout_ms) || now < connected_at {
            return Err(TransportError::Protocol);
        }
        let deadline = connected_at
            .checked_add(request.timeout_ms)
            .filter(|deadline| now < *deadline)
            .ok_or(TransportError::Timeout)?;
        let pool = self.authorize_session(&request.route)?;
        let _peer = pool
            .incoming
            .control
            .acquire(charge)
            .ok_or(TransportError::Overloaded)?;
        self.seed_until(
            deadline,
            self.bounded(Some(&pool), async {
                let mut body = vec![0; head.payload_len];
                if !body.is_empty() {
                    stream.read_exact(&mut body).await?;
                }
                if digest(&body) != request.body {
                    return Err(TransportError::Authentication);
                }
                let action = decode_action(request.head, &body)?;
                let term = Term {
                    group: crate::ws_shared::group_digest(&request.route.history()?),
                    term: request.term,
                };
                let sessions = self
                    .session_owner
                    .lock()
                    .map_err(|_| TransportError::Closed)?
                    .as_ref()
                    .and_then(std::sync::Weak::upgrade);
                let outcome = match sessions {
                    Some(sessions) => sessions.apply(request.cell, term, action),
                    None => Outcome::Refused,
                };
                let (reply, reply_body) = match outcome {
                    Outcome::Prepared => (Reply::Prepared, Vec::new()),
                    Outcome::Released => (Reply::Released, Vec::new()),
                    Outcome::Aborted => (Reply::Aborted, Vec::new()),
                    Outcome::Stale => (Reply::Stale, Vec::new()),
                    Outcome::Refused => (Reply::Refused, Vec::new()),
                    Outcome::Held(held) => {
                        let body = encode_held(&held);
                        (
                            Reply::Held {
                                body: digest(&body).unwrap_or([0; 32]),
                            },
                            body,
                        )
                    }
                };
                let response = Wire {
                    max_body: MAX_REPLY_BODY,
                    ..wire
                }
                .encode(
                    RESPONSE_MAGIC,
                    RESPONSE_PURPOSE,
                    &head.tag,
                    &reply,
                    &reply_body,
                )?;
                write_frame(stream, &response, &reply_body).await?;
                stream.flush().await?;
                Ok(())
            }),
        )
        .await
    }
}

#[cfg(test)]
#[path = "session_transport_tests.rs"]
mod tests;
