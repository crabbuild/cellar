// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Owned, bounded read-only fleet metadata RPC; no group or member is invented.
use super::inspections::{classify, Delivery, META_BYTES};
use super::snapshots::{read_bulk_head, Wire};
use super::*;
use crate::application::consensus::{CommandFailure, RaftCells};
use crate::raft::completion::RuntimeError;
use crate::raft::fleet_stop::BootBinding;
use crate::raft::group_host::{RouterRefreshClient, RouterRefreshKey, RouterRefreshOutcome};
use crate::raft::host::RaftHostObservation;
use crate::raft::hosting::RaftCellsOperator;
use crate::raft::inspection::InspectionError;
use crate::raft::inspection_identity::PhysicalNode;
use crate::raft::node_inspection_wire::{self as body, NodeRoute};
use cellule_logic::consensus::NodeIdentity;
use sha2::{Digest, Sha256};
use std::sync::atomic::AtomicU8;

#[cfg(test)]
#[path = "node_inspection_auth_tests.rs"]
mod tests;

pub(super) const REQUEST_MAGIC: &[u8; 4] = b"CLNQ";
const RESPONSE_MAGIC: &[u8; 4] = b"CLNR";
pub(super) const EXPORT_LABEL: &[u8] = b"EXPORTER-cellule-raft-node-inspection-1";
const REQUEST_PURPOSE: &[u8] = b"cellule-node-inspection-request-1";
const RESPONSE_PURPOSE: &[u8] = b"cellule-node-inspection-response-1";

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RequestHead {
    route: NodeRoute,
    nonce: String,
    timeout_ms: u64,
    physical: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    witness: Option<Box<BootBinding>>,
}

enum InspectionKind {
    Metadata,
    Physical,
    Witness(Box<BootBinding>),
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReplyHead {
    route: NodeRoute,
    nonce: String,
    status: u8,
    digest: [u8; 32],
}

pub(crate) struct Received {
    pub view: Box<RaftHostObservation>,
    pub inventory: Option<Box<crate::raft::physical_inventory::RaftPhysicalInventory>>,
    _node: Permit,
    _peer: Permit,
}

pub(super) struct InspectionTarget {
    pub(super) peer: RaftPeerNode,
    pub(super) route: NodeRoute,
    pub(super) epoch: watch::Receiver<bool>,
    pub(super) memory: Permit,
}

pub(super) enum InspectionStart {
    Bound(Box<InspectionTarget>),
    Refresh(Box<crate::raft::fleet_catalog::FleetTrustSnapshot>),
    Discover(Box<(RouterRefreshClient, RouterRefreshKey)>),
}

impl RaftTransport {
    pub(crate) fn install_group_fleet_gateway(
        &self,
        cells: &RaftCells,
    ) -> Result<(), TransportError> {
        let state = &self.handle.0;
        let mut gateway = state
            .fleet_gateway
            .lock()
            .map_err(|_| TransportError::Closed)?;
        let registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
        state.admit(&registry)?;
        if gateway
            .as_ref()
            .and_then(std::sync::Weak::upgrade)
            .is_some()
            || RaftCellsOperator::new(cells).is_closed()
            || !cells.handle.domain.same_owner(&state.domain)
            || !cells.uses_transport(self)
        {
            return Err(TransportError::Refused);
        }
        *gateway = Some(Arc::downgrade(&cells.handle));
        Ok(())
    }

    /// Read the exact complete trust cut already installed in this transport.
    /// A separate catalog refresh cannot acknowledge installed routing state.
    pub(crate) fn installed_fleet_node(
        &self,
        node: NodeId,
    ) -> Result<crate::raft::fleet_catalog::FleetHostAuthorization, TransportError> {
        let state = &self.handle.0;
        let registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
        state.admit(&registry)?;
        registry
            .fleet_trust
            .as_ref()
            .and_then(|trust| trust.current_authorization(node))
            .ok_or(TransportError::Refused)
    }

    pub(crate) fn inspect_fleet_node(
        &self,
        node: NodeId,
        minimum_revision: u64,
        deadline: u64,
        physical: bool,
    ) -> Result<Delivery<Received>, InspectionError> {
        self.begin_node_inspection(
            node,
            minimum_revision,
            deadline,
            if physical {
                InspectionKind::Physical
            } else {
                InspectionKind::Metadata
            },
        )
        .map_err(|error| classify(error, 0))
    }

    /// Only a successful, authenticated witness response counts. An error
    /// connecting to the witness says nothing about the target.
    pub(crate) async fn witness_failure(
        &self,
        witness: NodeId,
        target: &BootBinding,
        revision: u64,
        deadline: u64,
    ) -> Result<Box<RaftHostObservation>, InspectionError> {
        let reply = self
            .begin_node_inspection(
                witness,
                revision,
                deadline,
                InspectionKind::Witness(Box::new(target.clone())),
            )
            .map_err(|error| classify(error, 0))?
            .receive()
            .await?;
        Ok(reply.view)
    }

    /// A local inspection needs the same installed revision floor as a remote
    /// receiver. Clone a refresh basis only when the current cut is behind.
    pub(crate) fn lagging_inspection_trust(
        &self,
        minimum_revision: u64,
    ) -> Result<Option<crate::raft::fleet_catalog::FleetTrustSnapshot>, InspectionError> {
        self.handle
            .0
            .lagging_node_inspection_trust(minimum_revision)
            .map_err(|error| classify(error, 0))
    }

    pub(crate) fn validate_fleet_node_observation(
        &self,
        view: &RaftHostObservation,
        minimum_revision: u64,
    ) -> Result<(), InspectionError> {
        self.handle
            .0
            .validate_node_observation(view, minimum_revision)
            .map_err(|error| classify(error, 0))
    }

    fn begin_node_inspection(
        &self,
        node: NodeId,
        minimum_revision: u64,
        deadline: u64,
        kind: InspectionKind,
    ) -> Result<Delivery<Received>, TransportError> {
        let state = self.handle.0.clone();
        let now = state.domain.mono_ms().map_err(|_| TransportError::Closed)?;
        if deadline <= now || deadline - now > 60_000 {
            return Err(TransportError::Timeout);
        }
        let start = state.start_node_inspection(node, minimum_revision)?;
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
                // The original eager transport owner retains discovery, quota
                // and expiry even before the response future is polled.
                let resolve = operation.resolve_node_inspection_target(
                    start, node, minimum_revision, deadline,
                );
                let target = crate::asyncrt::select_biased! { "caller cancellation precedes inspection discovery";
                    _ = cancelled.changed() => return Err(TransportError::Closed),
                    result = operation.seed_until(deadline, resolve) => result?,
                };
                let InspectionTarget { peer, route, epoch, memory } = target;
                let io = Box::pin(operation.node_inspection_exchange(
                    &peer, &route, nonce, deadline, stage.clone(), kind,
                ));
                let (view, inventory) = if *cancelled.borrow() {
                    return Err(TransportError::Closed);
                } else {
                    operation.seed_process_until(&epoch, deadline, async {
                        crate::asyncrt::select_biased! { "caller cancellation precedes node metadata";
                            _ = cancelled.changed() => Err(TransportError::Closed),
                            result = io => result,
                        }
                    }).await?
                };
                operation.validate_node_observation(&view, minimum_revision)?;
                if *epoch.borrow() || *cancelled.borrow() {
                    return Err(TransportError::StalePeer);
                }
                Ok(Received {
                    view,
                    inventory,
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
    /// Physical discovery is shared by node and group inspections. It grants
    /// neither rooted group authority nor a weaker process/engine binding.
    pub(super) fn start_node_inspection(
        &self,
        node: NodeId,
        minimum_revision: u64,
    ) -> Result<InspectionStart, TransportError> {
        match self.bind_node_inspection(node, minimum_revision) {
            Ok(target) => Ok(InspectionStart::Bound(Box::new(target))),
            Err(TransportError::StalePeer) => Ok(InspectionStart::Refresh(Box::new(
                self.lagging_node_inspection_trust(minimum_revision)?
                    .ok_or(TransportError::StalePeer)?,
            ))),
            Err(TransportError::Refused) => {
                let discovery = self
                    .outbound_node_inspection_refresh(node, minimum_revision)?
                    .ok_or(TransportError::Refused)?;
                Ok(InspectionStart::Discover(Box::new(discovery)))
            }
            Err(error) => Err(error),
        }
    }

    pub(super) async fn resolve_node_inspection_target(
        &self,
        start: InspectionStart,
        node: NodeId,
        minimum_revision: u64,
        deadline: u64,
    ) -> Result<InspectionTarget, TransportError> {
        match start {
            InspectionStart::Bound(target) => return Ok(*target),
            InspectionStart::Refresh(previous) => {
                self.refresh_node_inspection_trust(*previous, minimum_revision, deadline)
                    .await?;
            }
            InspectionStart::Discover(discovery) => {
                let (client, key) = *discovery;
                self.refresh_node_inspection_endpoint(client, key, deadline)
                    .await?;
                return self.bind_node_inspection(node, minimum_revision);
            }
        }
        match self.bind_node_inspection(node, minimum_revision) {
            Err(TransportError::Refused) => {
                let (client, key) = self
                    .outbound_node_inspection_refresh(node, minimum_revision)?
                    .ok_or(TransportError::Refused)?;
                self.refresh_node_inspection_endpoint(client, key, deadline)
                    .await?;
                self.bind_node_inspection(node, minimum_revision)
            }
            result => result,
        }
    }

    // A catalog-enrolled current boot can have no cached process view yet.
    // Discover its endpoint from the node directory, never from caller input.
    // Discovery is advice: binding and response validation still use current
    // installed trust, exact process/engine identity and epoch fencing.
    fn outbound_node_inspection_refresh(
        &self,
        node: NodeId,
        minimum_revision: u64,
    ) -> Result<Option<(RouterRefreshClient, RouterRefreshKey)>, TransportError> {
        let registry = self.registry.lock().map_err(|_| TransportError::Closed)?;
        self.admit(&registry)?;
        let trust = registry
            .fleet_trust
            .as_ref()
            .ok_or(TransportError::Refused)?;
        if trust.revision() < minimum_revision {
            return Err(TransportError::StalePeer);
        }
        crate::raft::group_host::require_local_fleet_boot(trust, self.runtime.log())
            .map_err(|_| TransportError::Refused)?;
        let enrolled = trust.node(node).ok_or(TransportError::Refused)?;
        if !enrolled.permits_transport() || node == self.local_physical()?.identity.node {
            return Ok(None);
        }
        let boot = enrolled
            .boot_binding()
            .map_err(|_| TransportError::Refused)?;
        let identity = NodeIdentity {
            node: NodeId::new(boot.node).map_err(|_| TransportError::Identity)?,
            disk: cellule_logic::consensus::DiskLineage::new(boot.disk)
                .map_err(|_| TransportError::Identity)?,
            process: cellule_logic::consensus::ProcessGeneration::new(boot.process)
                .map_err(|_| TransportError::Identity)?,
        };
        let storage = cellule_logic::consensus::EngineInstanceId::new(boot.engine)
            .map_err(|_| TransportError::Identity)?;
        let view = registry.node_views.get(&node);
        if view.is_some_and(|view| {
            view.cluster() == trust.cluster()
                && view.storage_instance() == storage
                && view.peer().node == identity.node
                && view.peer().disk == identity.disk
                && view.peer().process == identity.process
                && view.peer().label == enrolled.label()
                && registry.check_node_view(view.peer()).is_ok()
        }) {
            return Ok(None);
        }
        let client = registry
            .router_refresh
            .clone()
            .ok_or(TransportError::Refused)?;
        let key = RouterRefreshKey::endpoint(
            trust.cluster(),
            identity,
            view.map(|view| (view.storage_instance(), view.revision())),
        );
        Ok(Some((client, key)))
    }

    async fn refresh_node_inspection_endpoint(
        &self,
        client: RouterRefreshClient,
        key: RouterRefreshKey,
        deadline: u64,
    ) -> Result<(), TransportError> {
        self.performance
            .increment(crate::raft::performance::Counter::CellEndpointRefreshes, 1);
        self.seed_until(deadline, async {
            match client
                .request(key, deadline)
                .await
                .map_err(|error| match error {
                    RuntimeError::Overloaded => TransportError::Overloaded,
                    RuntimeError::Closed => TransportError::Closed,
                    RuntimeError::DeadlineExceeded => TransportError::Timeout,
                    _ => TransportError::StalePeer,
                })? {
                RouterRefreshOutcome::Current => Ok(()),
                RouterRefreshOutcome::StalePlacement => Err(TransportError::StalePeer),
            }
        })
        .await
    }

    pub(super) fn bind_node_inspection(
        &self,
        node: NodeId,
        minimum_revision: u64,
    ) -> Result<InspectionTarget, TransportError> {
        let (peer, route, budget) = self.node_metadata_route(node, minimum_revision)?;
        let epoch = self.seed_peer_epoch(&peer)?;
        let memory = budget
            .acquire(META_BYTES)
            .ok_or(TransportError::Overloaded)?;
        Ok(InspectionTarget {
            peer,
            route,
            epoch,
            memory,
        })
    }

    pub(super) fn lagging_node_inspection_trust(
        &self,
        minimum_revision: u64,
    ) -> Result<Option<crate::raft::fleet_catalog::FleetTrustSnapshot>, TransportError> {
        let registry = self.registry.lock().map_err(|_| TransportError::Closed)?;
        self.admit(&registry)?;
        let trust = registry
            .fleet_trust
            .as_ref()
            .ok_or(TransportError::Refused)?;
        Ok((trust.revision() < minimum_revision).then(|| trust.as_ref().clone()))
    }

    pub(super) async fn refresh_node_inspection_trust(
        &self,
        previous: crate::raft::fleet_catalog::FleetTrustSnapshot,
        minimum_revision: u64,
        deadline: u64,
    ) -> Result<(), TransportError> {
        let handle = self
            .fleet_gateway
            .lock()
            .map_err(|_| TransportError::Closed)?
            .as_ref()
            .and_then(|handle| handle.upgrade())
            .ok_or(TransportError::Refused)?;
        RaftCells::from_internal_handle(handle)
            .refresh_inspection_trust(previous, minimum_revision, deadline)
            .await
            .map_err(|error| match error {
                CommandFailure::Overloaded => TransportError::Overloaded,
                _ => TransportError::StalePeer,
            })
    }

    /// Catch up trust and a current enrolled caller's process view on demand.
    /// Endpoint discovery supplies no group or application authority.
    pub(super) async fn authorize_current_node_inspection(
        &self,
        route: &NodeRoute,
        deadline: u64,
    ) -> Result<(RaftPeerNode, Arc<Budget>), TransportError> {
        let mut authorized = self.authorize_node_inspection(route);
        if !matches!(
            &authorized,
            Err(TransportError::StalePeer | TransportError::Refused)
        ) {
            return authorized;
        }
        let (_, target) = route.identities()?;
        if target != self.local_physical()? || route.target_label() != self.auth.source() {
            return authorized;
        }
        let previous = {
            let registry = self.registry.lock().map_err(|_| TransportError::Closed)?;
            self.admit(&registry)?;
            let trust = registry
                .fleet_trust
                .as_ref()
                .ok_or(TransportError::Refused)?;
            if trust.fleet() != route.fleet()
                || trust.catalog() != route.catalog()
                || trust.cluster().bytes() != route.cluster()
            {
                return authorized;
            }
            (trust.revision() < route.minimum_revision()?).then(|| trust.as_ref().clone())
        };
        if let Some(previous) = previous {
            self.refresh_node_inspection_trust(previous, route.minimum_revision()?, deadline)
                .await?;
            authorized = self.authorize_node_inspection(route);
        }
        if matches!(
            &authorized,
            Err(TransportError::StalePeer | TransportError::Refused)
        ) {
            if let Some((client, key)) = self.node_inspection_peer_refresh(route)? {
                self.refresh_node_inspection_endpoint(client, key, deadline)
                    .await?;
                return self.authorize_node_inspection(route);
            }
        }
        authorized
    }

    /// Repair only the view of an independently enrolled, exact current boot.
    /// A request never supplies endpoint addresses or substitutes for Fleet trust.
    fn node_inspection_peer_refresh(
        &self,
        route: &NodeRoute,
    ) -> Result<Option<(RouterRefreshClient, RouterRefreshKey)>, TransportError> {
        let (source, target) = route.identities()?;
        if target != self.local_physical()? || route.target_label() != self.auth.source() {
            return Ok(None);
        }
        let registry = self.registry.lock().map_err(|_| TransportError::Closed)?;
        self.admit(&registry)?;
        let trust = registry
            .fleet_trust
            .as_ref()
            .ok_or(TransportError::Refused)?;
        if trust.revision() < route.minimum_revision()?
            || trust.fleet() != route.fleet()
            || trust.catalog() != route.catalog()
            || trust.cluster().bytes() != route.cluster()
        {
            return Ok(None);
        }
        let Some(enrolled) = trust.node(source.identity.node) else {
            return Ok(None);
        };
        let Ok(boot) = enrolled.boot_binding() else {
            return Ok(None);
        };
        if !enrolled.permits_transport()
            || boot.node != source.identity.node.bytes()
            || boot.disk != source.identity.disk.bytes()
            || boot.process != source.identity.process.bytes()
            || boot.engine != source.storage_instance.bytes()
            || enrolled.label() != route.source_label()
        {
            return Ok(None);
        }
        let view = registry.node_views.get(&source.identity.node);
        if view.is_some_and(|view| {
            let peer = view.peer();
            view.cluster() == trust.cluster()
                && view.storage_instance() == source.storage_instance
                && peer.disk == source.identity.disk
                && peer.process == source.identity.process
                && peer.label == route.source_label()
                && registry.check_node_view(peer).is_ok()
        }) {
            return Ok(None);
        }
        let client = registry
            .router_refresh
            .clone()
            .ok_or(TransportError::Refused)?;
        let key = RouterRefreshKey::endpoint(
            trust.cluster(),
            source.identity,
            view.map(|view| (view.storage_instance(), view.revision())),
        );
        Ok(Some((client, key)))
    }

    pub(super) fn node_metadata_route(
        &self,
        node: NodeId,
        minimum_revision: u64,
    ) -> Result<(RaftPeerNode, NodeRoute, Arc<Budget>), TransportError> {
        let mut registry = self.registry.lock().map_err(|_| TransportError::Closed)?;
        self.admit(&registry)?;
        registry.request_view(node);
        let trust = registry
            .fleet_trust
            .as_ref()
            .ok_or(TransportError::Refused)?;
        if minimum_revision == 0 || trust.revision() < minimum_revision {
            return Err(TransportError::StalePeer);
        }
        let view = registry
            .node_views
            .get(&node)
            .ok_or(TransportError::Refused)?;
        let peer = view.peer().clone();
        registry.check_node_view(&peer)?;
        if trust
            .node(node)
            .is_none_or(|n| n.storage_instance() != Some(view.storage_instance()))
        {
            return Err(TransportError::Identity);
        }
        let route = NodeRoute::new(
            trust,
            minimum_revision,
            &self.local_physical()?,
            self.auth.source(),
            &PhysicalNode {
                identity: NodeIdentity {
                    node: peer.node,
                    disk: peer.disk,
                    process: peer.process,
                },
                storage_instance: view.storage_instance(),
            },
            &peer.label,
        )?;
        let budget = registry.inspection_peer_budget(node, self.options.max_peers)?;
        Ok((peer, route, budget))
    }

    pub(super) fn local_physical(&self) -> Result<PhysicalNode, TransportError> {
        let local = self.runtime.log().limits();
        Ok(PhysicalNode {
            identity: NodeIdentity {
                node: local.node,
                disk: local.disk,
                process: local.process,
            },
            storage_instance: self
                .runtime
                .log()
                .storage_instance()
                .map_err(|_| TransportError::Closed)?,
        })
    }

    pub(super) fn validate_node_observation(
        &self,
        view: &RaftHostObservation,
        minimum_revision: u64,
    ) -> Result<(), TransportError> {
        body::validate(view)?;
        let registry = self.registry.lock().map_err(|_| TransportError::Closed)?;
        self.admit(&registry)?;
        let trust = registry
            .fleet_trust
            .as_ref()
            .ok_or(TransportError::Refused)?;
        if trust.revision() < minimum_revision {
            return Err(TransportError::StalePeer);
        }
        let node = trust
            .node(view.node.identity.node)
            .ok_or(TransportError::Refused)?;
        let process = registry
            .node_views
            .get(&node.node())
            .ok_or(TransportError::Refused)?;
        registry.check_node_view(process.peer())?;
        let current = view
            .current_enrollment
            .as_ref()
            .ok_or(TransportError::Identity)?;
        if view.node.identity
            != (NodeIdentity {
                node: process.peer().node,
                disk: process.peer().disk,
                process: process.peer().process,
            })
            || view.node.storage_instance != process.storage_instance()
            || node.storage_instance() != Some(view.node.storage_instance)
            || current.revision < minimum_revision
            || current.fleet != trust.fleet()
            || current.epoch != node.epoch()
            || current.physical_host != node.physical_host()
            || current.state != node.state()
            || current.capability_digest != node.capability_digest()
        {
            return Err(TransportError::StalePeer);
        }
        Ok(())
    }

    async fn node_inspection_exchange(
        &self,
        peer: &RaftPeerNode,
        route: &NodeRoute,
        nonce: u64,
        deadline: u64,
        stage: Arc<AtomicU8>,
        kind: InspectionKind,
    ) -> Result<
        (
            Box<RaftHostObservation>,
            Option<Box<crate::raft::physical_inventory::RaftPhysicalInventory>>,
        ),
        TransportError,
    > {
        let physical = matches!(kind, InspectionKind::Physical);
        let witness = match kind {
            InspectionKind::Witness(target) => Some(target),
            _ => None,
        };
        let _connection = self.outgoing_connections.acquire(Lane::Control);
        let tcp = super::inspections::dial(
            &self.domain,
            deadline,
            &stage,
            TcpStream::connect(peer.control_address),
        )
        .await?;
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
            max_body: if physical {
                crate::raft::physical_inventory::MAX_BODY
            } else {
                body::MAX_BODY
            },
        };
        let request = RequestHead {
            route: route.clone(),
            nonce: nonce.to_string(),
            timeout_ms: remaining,
            physical,
            witness,
        };
        let head = wire.encode(REQUEST_MAGIC, REQUEST_PURPOSE, &[], &request, &[])?;
        write_head(&mut stream, &head).await?;
        let response = read_bulk_head(
            &mut stream,
            None,
            RESPONSE_MAGIC,
            if physical {
                crate::raft::physical_inventory::MAX_BODY
            } else {
                body::MAX_BODY
            },
            &self.options,
        )
        .await?;
        let received: ReplyHead =
            wire.decode(RESPONSE_MAGIC, RESPONSE_PURPOSE, &response, Some(&head.tag))?;
        if received.route != *route || received.nonce != request.nonce {
            return Err(TransportError::Replay);
        }
        let mut bytes = vec![0; response.payload_len];
        stream.read_exact(&mut bytes).await?;
        if received.digest != <[u8; 32]>::from(Sha256::digest(&bytes)) {
            return Err(TransportError::Protocol);
        }
        match received.status {
            0 if request.witness.is_none() => (),
            4 if request.witness.is_some() => (),
            1 if bytes.is_empty() => return Err(TransportError::Overloaded),
            2 if bytes.is_empty() => return Err(TransportError::Refused),
            3 if bytes.is_empty() => return Err(TransportError::StalePeer),
            _ => return Err(TransportError::Protocol),
        }
        let (view, inventory) = if physical {
            let (view, inventory) = crate::raft::physical_inventory::decode(&bytes)?;
            (view, Some(inventory))
        } else {
            (body::decode(&bytes)?, None)
        };
        let (_, target) = route.identities()?;
        if view.node.identity != target.identity
            || view.node.storage_instance != target.storage_instance
        {
            return Err(TransportError::Identity);
        }
        self.validate_node_observation(&view, route.minimum_revision()?)?;
        Ok((view, inventory))
    }

    pub(super) fn authorize_node_inspection(
        &self,
        route: &NodeRoute,
    ) -> Result<(RaftPeerNode, Arc<Budget>), TransportError> {
        let (source, target) = route.identities()?;
        if target != self.local_physical()? || route.target_label() != self.auth.source() {
            return Err(TransportError::StalePeer);
        }
        let mut registry = self.registry.lock().map_err(|_| TransportError::Closed)?;
        self.admit(&registry)?;
        let trust = registry
            .fleet_trust
            .as_ref()
            .ok_or(TransportError::Refused)?;
        if trust.fleet() != route.fleet()
            || trust.catalog() != route.catalog()
            || trust.cluster().bytes() != route.cluster()
        {
            return Err(TransportError::Refused);
        }
        if trust.revision() < route.minimum_revision()? {
            return Err(TransportError::StalePeer);
        }
        let view = registry
            .node_views
            .get(&source.identity.node)
            .ok_or(TransportError::Refused)?;
        let peer = view.peer().clone();
        registry.check_node_view(&peer)?;
        if source.identity
            != (NodeIdentity {
                node: peer.node,
                disk: peer.disk,
                process: peer.process,
            })
            || source.storage_instance != view.storage_instance()
            || route.source_label() != peer.label
            || trust
                .node(peer.node)
                .is_none_or(|n| n.storage_instance() != Some(source.storage_instance))
        {
            return Err(TransportError::StalePeer);
        }
        let budget = registry.inspection_peer_budget(peer.node, self.options.max_peers)?;
        Ok((peer, budget))
    }

    pub(super) async fn receive_node_inspection<S: AsyncRead + AsyncWrite + Unpin>(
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
                read_bulk_head(stream, Some(prefix), REQUEST_MAGIC, 0, &self.options),
            )
            .await?;
        let wire = Wire {
            auth: &self.auth,
            exporter,
            options: &self.options,
            max_body: crate::raft::physical_inventory::MAX_BODY,
        };
        let request: RequestHead = wire.decode(REQUEST_MAGIC, REQUEST_PURPOSE, &head, None)?;
        if (request.physical && request.witness.is_some())
            || frame::decimal(&request.nonce)? == 0
            || !(1..=60_000).contains(&request.timeout_ms)
        {
            return Err(TransportError::Protocol);
        }
        let deadline = admitted
            .checked_add(request.timeout_ms)
            .ok_or(TransportError::Limit)?;
        let authorized = self
            .authorize_current_node_inspection(&request.route, deadline)
            .await;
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
        let epoch = self.seed_peer_epoch(&peer)?;
        let handle = self
            .fleet_gateway
            .lock()
            .map_err(|_| TransportError::Closed)?
            .as_ref()
            .and_then(|h| h.upgrade())
            .ok_or(TransportError::Refused)?;
        self.seed_process_until(&epoch, deadline, async {
            let remaining = deadline
                .checked_sub(self.domain.mono_ms().map_err(|_| TransportError::Closed)?)
                .filter(|ms| *ms > 0)
                .ok_or(TransportError::Timeout)?;
            let result = if request.physical {
                match RaftCells::from_internal_handle(handle)
                    .observe_physical_node(std::time::Duration::from_millis(remaining))
                    .await
                {
                    Ok((node, inventory)) => {
                        self.validate_node_observation(&node, request.route.minimum_revision()?)?;
                        Ok(crate::raft::physical_inventory::encode(&node, &inventory)?)
                    }
                    Err(error) => Err(error),
                }
            } else {
                let cells = RaftCells::from_internal_handle(handle);
                let witness_ok = match request.witness.as_deref() {
                    None => true,
                    Some(target) => {
                        let (source, _) = request.route.identities()?;
                        let revision = request.route.minimum_revision()?;
                        let timeout = std::time::Duration::from_millis(remaining.min(500));
                        Box::pin(confirm_unreachable(
                            &cells,
                            source.identity.node,
                            target,
                            revision,
                            timeout,
                        ))
                        .await
                    }
                };
                match RaftCellsOperator::new(&cells)
                    .observe_node(std::time::Duration::from_millis(remaining))
                    .await
                {
                    Ok(_) if !witness_ok => Err(CommandFailure::Unavailable),
                    Ok(node) => {
                        self.validate_node_observation(&node, request.route.minimum_revision()?)?;
                        Ok(body::encode(&node)?)
                    }
                    Err(error) => Err(error),
                }
            };
            let (status, bytes) = match result {
                Ok(bytes) if request.witness.is_some() => (4, bytes),
                Ok(bytes) => (0, bytes),
                Err(CommandFailure::Overloaded) => (1, vec![]),
                _ => (2, vec![]),
            };
            self.authorize_node_inspection(&request.route)?;
            let reply = ReplyHead {
                route: request.route,
                nonce: request.nonce,
                status,
                digest: Sha256::digest(&bytes).into(),
            };
            let response =
                wire.encode(RESPONSE_MAGIC, RESPONSE_PURPOSE, &head.tag, &reply, &bytes)?;
            write_head(stream, &response).await?;
            stream.write_all(&bytes).await?;
            stream.flush().await?;
            Ok(())
        })
        .await
    }
}

// An authenticated request names an enrolled boot, never a dial address.
// The nested request is ordinary metadata, so forwarding stops after one hop.
async fn confirm_unreachable(
    cells: &RaftCells,
    source: NodeId,
    target: &BootBinding,
    revision: u64,
    timeout: std::time::Duration,
) -> bool {
    let Ok(node) = NodeId::new(target.node) else {
        return false;
    };
    let operator = RaftCellsOperator::new(cells);
    let Ok(controller) = cells.transport().installed_fleet_node(source) else {
        return false;
    };
    if controller.state() != crate::raft::fleet_catalog::FleetNodeState::Active
        || controller.revision() < revision
    {
        return false;
    }
    let current = || {
        cells
            .transport()
            .installed_fleet_node(node)
            .is_ok_and(|owner| {
                owner.state() == crate::raft::fleet_catalog::FleetNodeState::Active
                    && owner.revision() >= revision
                    && owner.boot_binding().as_ref().ok() == Some(target)
            })
    };
    node != source
        && node != operator.identity().node
        && current()
        && matches!(
            operator.inspect_peer_node(node, revision, timeout).await,
            Err(InspectionError::Unreachable)
        )
        && current()
}
