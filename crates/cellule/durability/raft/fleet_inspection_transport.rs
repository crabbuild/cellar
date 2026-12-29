//! Purpose-specific remote safe-ReadIndex RPC. Node trust alone never creates
//! group authority; the receiver independently authorizes the rooted history.
use super::inspections::{classify, Delivery, META_BYTES};
use super::node_inspections::{InspectionStart, InspectionTarget};
use super::snapshots::{read_bulk_head, Wire};
use super::*;
use crate::application::consensus::{CommandFailure, RaftCells};
use crate::raft::fleet_catalog::FleetGroupAuthorization;
use crate::raft::fleet_inspection_wire::{self as body, History, LocalObservation};
use crate::raft::fleet_quorum_batch::{Batch, Target, MAX_REQUEST};
use crate::raft::inspection::InspectionError;
use crate::raft::node_inspection_wire::NodeRoute;
use sha2::{Digest, Sha256};
use std::sync::atomic::AtomicU8;

#[cfg(test)]
#[path = "fleet_inspection_auth_tests.rs"]
mod tests;

pub(super) const REQUEST_MAGIC: &[u8; 4] = b"CLFQ";
const RESPONSE_MAGIC: &[u8; 4] = b"CLFR";
pub(super) const EXPORT_LABEL: &[u8] = b"EXPORTER-cellule-raft-fleet-quorum-1";
const REQUEST_PURPOSE: &[u8] = b"cellule-fleet-quorum-request-1";
const RESPONSE_PURPOSE: &[u8] = b"cellule-fleet-quorum-response-1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestHead {
    route: NodeRoute,
    history: History,
    nonce: String,
    timeout_ms: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    batch_digest: Option<[u8; 32]>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplyHead {
    route: NodeRoute,
    history: History,
    nonce: String,
    status: u8,
    digest: [u8; 32],
}

// A single authenticated head commits to the ordered targets. Distinct
// histories and request-bound reply tags identify the exact response slot.
enum Plan {
    One(History),
    Batch(Batch),
}

impl Plan {
    fn first(&self) -> Result<&History, TransportError> {
        match self {
            Self::One(h) => Ok(h),
            Self::Batch(batch) => batch
                .targets
                .first()
                .map(|t| &t.history)
                .ok_or(TransportError::Protocol),
        }
    }

    fn rows(&self) -> Vec<(&History, Option<&Target>)> {
        match self {
            Self::One(h) => vec![(h, None)],
            Self::Batch(batch) => batch
                .targets
                .iter()
                .map(|t| (&t.history, Some(t)))
                .collect(),
        }
    }

    fn validate(&self, route: &NodeRoute) -> Result<(), TransportError> {
        if let Self::Batch(batch) = self {
            let (_, peer) = route.identities()?;
            batch.validate(peer.identity.node)?;
            for t in &batch.targets {
                if t.disk != peer.identity.disk.bytes()
                    || t.engine != peer.storage_instance.bytes()
                    || t.process != peer.identity.process.bytes()
                {
                    return Err(TransportError::Identity);
                }
            }
        }
        for (history, _) in self.rows() {
            validate_history_route(route, history)?;
        }
        Ok(())
    }

    fn payload(&self) -> Result<Vec<u8>, TransportError> {
        match self {
            Self::One(_) => Ok(Vec::new()),
            Self::Batch(batch) => {
                let bytes = serde_json::to_vec(batch).map_err(|_| TransportError::Protocol)?;
                if bytes.len() > MAX_REQUEST {
                    return Err(TransportError::Limit);
                }
                Ok(bytes)
            }
        }
    }

    fn decode(request: &RequestHead, bytes: &[u8]) -> Result<Self, TransportError> {
        let plan = match request.batch_digest {
            None if bytes.is_empty() => Self::One(request.history.clone()),
            Some(digest)
                if !bytes.is_empty()
                    && bytes.len() <= MAX_REQUEST
                    && digest == <[u8; 32]>::from(Sha256::digest(bytes)) =>
            {
                Self::Batch(serde_json::from_slice(bytes).map_err(|_| TransportError::Protocol)?)
            }
            _ => return Err(TransportError::Protocol),
        };
        if plan.first()? != &request.history {
            return Err(TransportError::Identity);
        }
        plan.validate(&request.route)?;
        Ok(plan)
    }
}

pub(crate) struct Received {
    pub observations: Vec<LocalObservation>,
    _node: Permit,
    _peer: Permit,
}

impl RaftTransport {
    pub(crate) fn inspect_fleet_membership(
        &self,
        node: NodeId,
        authorization: &FleetGroupAuthorization,
        minimum_revision: u64,
        deadline: u64,
    ) -> Result<Delivery<Received>, InspectionError> {
        self.begin_fleet_inspection(
            node,
            Plan::One(History::new(authorization)),
            minimum_revision,
            deadline,
        )
        .map_err(|error| classify(error, 0))
    }

    pub(crate) fn inspect_fleet_partition(
        &self,
        node: NodeId,
        authorization: &FleetGroupAuthorization,
        minimum_revision: u64,
        deadline: u64,
    ) -> Result<Delivery<Received>, InspectionError> {
        self.begin_fleet_inspection(
            node,
            Plan::One(History::for_partition(authorization)),
            minimum_revision,
            deadline,
        )
        .map_err(|error| classify(error, 0))
    }

    pub(crate) fn inspect_fleet_batch(
        &self,
        node: NodeId,
        batch: Batch,
        minimum_revision: u64,
        deadline: u64,
    ) -> Result<Delivery<Received>, InspectionError> {
        self.begin_fleet_inspection(node, Plan::Batch(batch), minimum_revision, deadline)
            .map_err(|error| classify(error, 0))
    }

    fn begin_fleet_inspection(
        &self,
        node: NodeId,
        plan: Plan,
        minimum_revision: u64,
        deadline: u64,
    ) -> Result<Delivery<Received>, TransportError> {
        let state = self.handle.0.clone();
        let now = state.domain.mono_ms().map_err(|_| TransportError::Closed)?;
        if deadline <= now || deadline - now > 60_000 {
            return Err(TransportError::Timeout);
        }
        let start = state.start_node_inspection(node, minimum_revision)?;
        if let InspectionStart::Bound(target) = &start {
            plan.validate(&target.route)?;
        }
        let node_memory = state
            .inspection_metadata
            .acquire(META_BYTES)
            .ok_or(TransportError::Overloaded)?;
        let nonce = state
            .sequence
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |n| n.checked_add(1))
            .map_err(|_| TransportError::Closed)?
            + 1;
        let (cancel, mut cancelled) = watch::channel(false);
        let (reply, wait) = oneshot::channel();
        let operation = state.clone();
        state.spawn(async move {
            let stage = Arc::new(AtomicU8::new(0));
            let result = async {
                if *cancelled.borrow() {
                    return Err(TransportError::Closed);
                }
                // Discover only the physical endpoint of the current enrolled
                // boot. The receiver independently authorizes the rooted
                // history and obtains fresh quorum proof. This eager owner
                // retains the original deadline, quota and cancellation.
                let resolve = operation.resolve_node_inspection_target(
                    start, node, minimum_revision, deadline,
                );
                let target = crate::asyncrt::select_biased! { "caller cancellation precedes fleet inspection discovery";
                    _ = cancelled.changed() => return Err(TransportError::Closed),
                    result = operation.seed_until(deadline, resolve) => result?,
                };
                let InspectionTarget { peer, route, epoch, memory } = target;
                plan.validate(&route)?;
                if *cancelled.borrow() {
                    return Err(TransportError::Closed);
                }
                let io = Box::pin(operation.fleet_inspection_exchange(
                    &peer, &route, &plan, nonce, deadline, stage.clone(),
                ));
                let view =
                operation.seed_process_until(&epoch, deadline, async {
                    crate::asyncrt::select_biased! { "caller cancellation precedes node metadata";
                        _ = cancelled.changed() => Err(TransportError::Closed),
                        result = io => result,
                    }
                }).await?;
                for row in &view {
                    operation.validate_node_observation(&row.node, minimum_revision)?;
                }
                if *epoch.borrow() || *cancelled.borrow() {
                    return Err(TransportError::StalePeer);
                }
                Ok(Received {
                    observations: view,
                    _node: node_memory,
                    _peer: memory,
                })
            }.await
                .map_err(|error| classify(error, stage.load(Ordering::Acquire)));
            let _ = reply.send(result);
        })?;
        Ok(Delivery {
            reply: Some(wait),
            cancel,
        })
    }
}

impl State {
    async fn fleet_inspection_exchange(
        &self,
        peer: &RaftPeerNode,
        route: &NodeRoute,
        plan: &Plan,
        nonce: u64,
        deadline: u64,
        stage: Arc<AtomicU8>,
    ) -> Result<Vec<LocalObservation>, TransportError> {
        stage.store(1, Ordering::Release);
        let _connection = self.outgoing_connections.acquire(Lane::Control);
        let tcp = TcpStream::connect(peer.control_address).await?;
        stage.store(2, Ordering::Release);
        tcp.set_nodelay(true)?;
        let tcp = self.observed_socket(tcp, metrics::Lane::Control);
        let name = rustls::pki_types::ServerName::try_from(peer.server_name.clone())
            .map_err(|_| TransportError::Identity)?;
        let mut stream = tokio_rustls::TlsConnector::from(self.tls.client.clone())
            .connect(name, tcp)
            .await
            .map_err(|e| TransportError::Tls(e.to_string()))?;
        let exporter = stream
            .get_ref()
            .1
            .export_keying_material([0; 32], EXPORT_LABEL, None)
            .map_err(|e| TransportError::Tls(e.to_string()))?;
        let remaining = deadline
            .checked_sub(self.domain.mono_ms().map_err(|_| TransportError::Closed)?)
            .filter(|ms| *ms > 0)
            .ok_or(TransportError::Timeout)?;
        let wire = Wire {
            auth: &self.auth,
            exporter: &exporter,
            options: &self.options,
            max_body: body::MAX_BODY.max(MAX_REQUEST),
        };
        let payload = plan.payload()?;
        let request = RequestHead {
            route: route.clone(),
            history: plan.first()?.clone(),
            batch_digest: (!payload.is_empty()).then(|| Sha256::digest(&payload).into()),
            nonce: nonce.to_string(),
            timeout_ms: remaining,
        };
        let head = wire.encode(REQUEST_MAGIC, REQUEST_PURPOSE, &[], &request, &payload)?;
        write_frame(&mut stream, &head, &payload).await?;
        read_replies(&mut stream, &wire, &head.tag, &request, plan).await
    }

    pub(super) async fn receive_fleet_inspection<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        stream: &mut S,
        exporter: &[u8; 32],
        prefix: [u8; frame::PREFIX],
    ) -> Result<(), TransportError> {
        let admitted = self.domain.mono_ms().map_err(|_| TransportError::Closed)?;
        let _node = self
            .inspection_metadata
            .acquire(META_BYTES)
            .ok_or(TransportError::Overloaded)?;
        let head = self
            .bounded(
                None,
                read_bulk_head(
                    stream,
                    Some(prefix),
                    REQUEST_MAGIC,
                    MAX_REQUEST,
                    &self.options,
                ),
            )
            .await?;
        let wire = Wire {
            auth: &self.auth,
            exporter,
            options: &self.options,
            max_body: body::MAX_BODY.max(MAX_REQUEST),
        };
        let request: RequestHead = wire.decode(REQUEST_MAGIC, REQUEST_PURPOSE, &head, None)?;
        if frame::decimal(&request.nonce)? == 0 || !(1..=60_000).contains(&request.timeout_ms) {
            return Err(TransportError::Protocol);
        }
        let deadline = admitted
            .checked_add(request.timeout_ms)
            .ok_or(TransportError::Limit)?;
        if request.batch_digest.is_some() != (head.payload_len != 0) {
            return Err(TransportError::Protocol);
        }
        let mut payload = vec![0; head.payload_len];
        if !payload.is_empty() {
            crate::asyncrt::timeout_at(
                deadline,
                self.bounded(None, async {
                    stream.read_exact(&mut payload).await?;
                    Ok(())
                }),
            )
            .await
            .map_err(|_| TransportError::Timeout)??;
        }
        let authorized = match validate_history_route(&request.route, &request.history) {
            Ok(()) => {
                self.authorize_current_node_inspection(&request.route, deadline)
                    .await
            }
            Err(error) => Err(error),
        };
        let (peer, peer_budget) = match authorized {
            Ok(result) => result,
            Err(error) => {
                let status = match error {
                    TransportError::Overloaded => 1,
                    TransportError::StalePeer => 3,
                    _ => 2,
                };
                let response = wire.encode(
                    RESPONSE_MAGIC,
                    RESPONSE_PURPOSE,
                    &head.tag,
                    &ReplyHead {
                        route: request.route,
                        history: request.history,
                        nonce: request.nonce,
                        status,
                        digest: Sha256::digest([]).into(),
                    },
                    &[],
                )?;
                return crate::asyncrt::timeout_at(
                    deadline,
                    self.bounded(None, write_head(stream, &response)),
                )
                .await
                .map_err(|_| TransportError::Timeout)?;
            }
        };
        let _peer = peer_budget
            .acquire(META_BYTES)
            .ok_or(TransportError::Overloaded)?;
        let plan = Plan::decode(&request, &payload)?;
        drop(payload);
        let epoch = self.seed_peer_epoch(&peer)?;
        let handle = self
            .fleet_gateway
            .lock()
            .map_err(|_| TransportError::Closed)?
            .as_ref()
            .and_then(|h| h.upgrade())
            .ok_or(TransportError::Refused)?;
        let cells = RaftCells::from_internal_handle(handle);
        self.seed_process_until(&epoch, deadline, async {
            for (history, expected) in plan.rows() {
                self.authorize_node_inspection(&request.route)?;
                let remaining = deadline
                    .checked_sub(self.domain.mono_ms().map_err(|_| TransportError::Closed)?)
                    .filter(|ms| *ms > 0)
                    .ok_or(TransportError::Timeout)?;
                let work = cells.observe_local_fleet_membership(
                    history.clone(), request.route.minimum_revision()?, std::time::Duration::from_millis(remaining),
                );
                let mut extra = [0; 1];
                // The connection cannot pipeline. EOF/unexpected input drops the
                // nested SDK waiter, including a blocked quorum read or catalog IO.
                let result = crate::asyncrt::select_biased! { "cancel remote quorum work on disconnect";
                    read = stream.read(&mut extra) => { let _ = read?; return Err(TransportError::Closed); },
                    result = work => result,
                };
                let (status, bytes) = match result {
                    Ok(view) => {
                        self.validate_node_observation(&view.node, request.route.minimum_revision()?)?;
                        if expected.is_some_and(|check| check.confirm(&view).is_err()) {
                            (2, vec![])
                        } else {
                            (0, body::encode(&view)?)
                        }
                    }
                    Err(CommandFailure::Overloaded) => (1, vec![]),
                    Err(CommandFailure::UnsupportedCapability | CommandFailure::CommandConflict
                        | CommandFailure::CorruptState) => (2, vec![]),
                    _ => (4, vec![]),
                };
                self.authorize_node_inspection(&request.route)?;
                let reply = ReplyHead {
                    route: request.route.clone(),
                    history: history.clone(),
                    nonce: request.nonce.clone(),
                    status,
                    digest: Sha256::digest(&bytes).into(),
                };
                let response =
                    wire.encode(RESPONSE_MAGIC, RESPONSE_PURPOSE, &head.tag, &reply, &bytes)?;
                write_frame(stream, &response, &bytes).await?;
                if status != 0 {
                    break;
                }
            }
            Ok(())
        })
        .await
    }
}

// Never return a prefix of an interrupted or refused batch. The caller
// revalidates installed trust for every observation before delivery.
async fn read_replies<S: AsyncRead + Unpin>(
    stream: &mut S,
    wire: &Wire<'_>,
    tag: &[u8; 32],
    request: &RequestHead,
    plan: &Plan,
) -> Result<Vec<LocalObservation>, TransportError> {
    let route = &request.route;
    let mut observations = Vec::new();
    for (history, expected) in plan.rows() {
        let response =
            read_bulk_head(stream, None, RESPONSE_MAGIC, body::MAX_BODY, wire.options).await?;
        let received: ReplyHead =
            wire.decode(RESPONSE_MAGIC, RESPONSE_PURPOSE, &response, Some(tag))?;
        if received.route != *route
            || received.history != *history
            || received.nonce != request.nonce
        {
            return Err(TransportError::Replay);
        }
        let mut bytes = vec![0; response.payload_len];
        stream.read_exact(&mut bytes).await?;
        if received.digest != <[u8; 32]>::from(Sha256::digest(&bytes)) {
            return Err(TransportError::Protocol);
        }
        match received.status {
            0 => (),
            1 if bytes.is_empty() => return Err(TransportError::Overloaded),
            2 if bytes.is_empty() => return Err(TransportError::Refused),
            3 if bytes.is_empty() => return Err(TransportError::StalePeer),
            4 if bytes.is_empty() => return Err(TransportError::Closed),
            _ => return Err(TransportError::Protocol),
        }
        let view = body::decode(&bytes)?;
        let (_, target) = route.identities()?;
        if view.node.node.identity != target.identity
            || view.node.node.storage_instance != target.storage_instance
        {
            return Err(TransportError::Identity);
        }
        if let Some(check) = expected {
            check.confirm(&view)?;
        }
        observations.push(view);
    }
    Ok(observations)
}

fn validate_history_route(route: &NodeRoute, history: &History) -> Result<(), TransportError> {
    let scope = history.scope()?;
    if history.binding.fleet() != route.fleet()
        || history.binding.catalog() != route.catalog()
        || scope.cluster.bytes() != route.cluster()
    {
        return Err(TransportError::Identity);
    }
    Ok(())
}
