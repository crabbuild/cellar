//! Rooted host enrollment is independent of any business-cell birth.
use super::*;
use cellule_logic::consensus::{DiskLineage, EngineInstanceId, NodeId, ProposalId};
use serde::Deserialize;
use std::collections::BTreeSet;

pub(super) const NODE_KIND: u8 = 47;

// One live roster. Only journaled terminal removals leave it.
const MAX_NODES: usize = cellule_logic::raft_fleet::MAX_FLEET_NODES;
const NODE_PAGE: usize = 64;

// One compact cache per enrollment client. Its sole authority is the exact
// immutable table root already verified by this client. Never publish it for
// an ambiguous write or advance it past an intervening mutation.
#[derive(Default)]
pub(super) struct NodeClaims {
    root: Option<[u8; 32]>,
    ids: BTreeSet<[u8; 16]>,
    disks: BTreeSet<[u8; 16]>,
    engines: BTreeSet<[u8; 16]>,
    labels: BTreeSet<String>,
}

impl NodeClaims {
    // A sole boot mutation can add an engine pin to an existing node.
    // An intervening mutation invalidates the shortcut.
    pub(super) fn follow_boot(
        &mut self,
        previous: &FleetSnapshot,
        commit: &FleetCommit,
        instance: EngineInstanceId,
    ) {
        let slot = FleetTable::Nodes.slot();
        if self.root == previous.head.tables[slot]
            && previous.revision().checked_add(1) == Some(commit.applied_revision)
            && commit.snapshot.revision() == commit.applied_revision
        {
            self.engines.insert(instance.bytes());
            self.root = commit.snapshot.head.tables[slot];
        }
    }

    fn insert(&mut self, record: &NodeRecord) -> bool {
        self.ids.insert(record.node)
            && self.disks.insert(record.disk)
            && record
                .storage_instance
                .is_none_or(|id| self.engines.insert(id))
            && (record.state == FleetNodeState::Removed || self.labels.insert(record.label.clone()))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum FleetNodeState {
    Registered,
    Ready,
    Active,
    RestartPending,
    ResizePending,
    Draining,
    Finalizing,
    Evacuated,
    Removed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetNodeEligibility {
    pub receive_replicas: bool,
    pub receive_leadership: bool,
    pub evacuate_memberships: bool,
}

impl FleetNodeState {
    // Only callers that independently check an already admitted permit and
    // its exact original boot may use this. It grants no new placement.
    pub(super) fn permits_admitted_movement(self) -> bool {
        matches!(self, Self::Active | Self::Draining | Self::RestartPending)
    }

    pub fn eligibility(self) -> FleetNodeEligibility {
        FleetNodeEligibility {
            receive_replicas: self == Self::Active,
            receive_leadership: self == Self::Active,
            evacuate_memberships: self == Self::Draining,
        }
    }

    pub(super) fn permits_boot(self) -> bool {
        !matches!(self, Self::Finalizing | Self::Evacuated | Self::Removed)
    }
}

/// Trusted deployment identity; registration alone grants no capacity or votes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetNodeSpec {
    pub node: NodeId,
    pub disk: DiskLineage,
    pub physical_host: IncarnationId,
    pub label: String,
    pub server_name: String,
    pub capability_digest: [u8; 32],
    /// Pin an already known engine on import. Fresh engines are permanently
    /// pinned during startup before their endpoint can be published.
    pub storage_instance: Option<EngineInstanceId>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetRequestIdentity {
    pub id: [u8; 16],
    pub operation: [u8; 16],
    pub principal: String,
    pub expected_revision: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct NodeRecord {
    fleet: [u8; 16],
    cluster: [u8; 16],
    pub(super) node: [u8; 16],
    disk: [u8; 16],
    pub(super) physical_host: [u8; 16],
    label: String,
    server_name: String,
    capability_digest: [u8; 32],
    registration: [u8; 16],
    pub(super) registration_operation: [u8; 16],
    pub(super) state: FleetNodeState,
    pub(super) epoch: u64,
    #[serde(deserialize_with = "required_nullable")]
    operation: Option<[u8; 16]>,
    #[serde(deserialize_with = "required_nullable")]
    pub(super) storage_instance: Option<[u8; 16]>,
    #[serde(deserialize_with = "required_nullable")]
    pub(super) boot: Option<super::boots::Boot>,
    /// Permanent exact-boot quarantine, linked to its admitted isolation record.
    #[serde(deserialize_with = "required_nullable")]
    pub(super) isolation: Option<[u8; 16]>,
}

fn required_nullable<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(
    decoder: D,
) -> std::result::Result<Option<T>, D::Error> {
    Option::<T>::deserialize(decoder)
}

impl NodeRecord {
    pub(super) fn reservation(&self) -> Result<FleetNodeReservation> {
        if self.state != FleetNodeState::Registered || self.epoch != 1 || self.boot.is_some() {
            return Err(FleetCatalogError::Corrupt("reservation state"));
        }
        Ok(FleetNodeReservation {
            id: self.registration,
            spec: FleetNodeSpec {
                node: NodeId::new(self.node).map_err(|_| FleetCatalogError::Corrupt("node"))?,
                disk: self.disk_identity()?,
                physical_host: IncarnationId::new(self.physical_host)
                    .map_err(|_| FleetCatalogError::Corrupt("physical host"))?,
                label: self.label.clone(),
                server_name: self.server_name.clone(),
                capability_digest: self.capability_digest,
                storage_instance: self
                    .storage_instance
                    .map(EngineInstanceId::new)
                    .transpose()
                    .map_err(|_| FleetCatalogError::Corrupt("storage instance"))?,
            },
        })
    }

    pub(super) fn reservation_claims(&self) -> Vec<String> {
        let mut keys = vec![
            format!("disk/{}", hex::encode(self.disk)),
            format!("label/{}", self.label),
        ];
        if let Some(id) = self.storage_instance {
            keys.push(format!("engine/{}", hex::encode(id)));
        }
        keys
    }

    pub(super) fn view(&self) -> super::FleetNodeView {
        super::FleetNodeView {
            node: self.node,
            disk: self.disk,
            physical_host: self.physical_host,
            label: self.label.clone(),
            server_name: self.server_name.clone(),
            state: self.state,
            epoch: self.epoch,
            operation: self.operation,
            process: self.boot.as_ref().map(|boot| boot.process),
            isolated: self.isolation.is_some(),
            // Read from the capacity record, not from this one.
            qualified: false,
        }
    }

    pub(super) fn activate_capacity(&mut self, state: FleetNodeState) -> Result<()> {
        if !matches!(
            self.state,
            FleetNodeState::Registered | FleetNodeState::Ready | FleetNodeState::Active
        ) || !matches!(state, FleetNodeState::Ready | FleetNodeState::Active)
            || self.boot.is_none()
            || self.operation.is_some()
        {
            return Err(FleetCatalogError::Conflict);
        }
        self.epoch = self.epoch.checked_add(1).ok_or(FleetCatalogError::Limit)?;
        self.state = state;
        Ok(())
    }

    pub(super) fn boot_binding(
        &self,
        catalog: [u8; 32],
    ) -> Result<crate::raft::fleet_stop::BootBinding> {
        let boot = self
            .boot
            .as_ref()
            .ok_or(FleetCatalogError::Corrupt("missing boot binding"))?;
        let binding = crate::raft::fleet_stop::BootBinding {
            catalog,
            fleet: self.fleet,
            node: self.node,
            disk: self.disk,
            engine: self
                .storage_instance
                .ok_or(FleetCatalogError::Corrupt("missing boot engine"))?,
            boot: boot.id,
            process: boot.process,
            epoch: boot.epoch,
            join_key: boot.join_key,
        };
        binding
            .validate()
            .map_err(|_| FleetCatalogError::Corrupt("invalid boot binding"))?;
        Ok(binding)
    }

    pub(super) fn disk_identity(&self) -> Result<DiskLineage> {
        DiskLineage::new(self.disk).map_err(|_| FleetCatalogError::Corrupt("node disk"))
    }

    pub(super) fn validate(&self, inner: &Inner) -> Result<()> {
        let identity = || FleetCatalogError::Corrupt("node identity");
        NodeId::new(self.node).map_err(|_| identity())?;
        DiskLineage::new(self.disk).map_err(|_| identity())?;
        IncarnationId::new(self.physical_host).map_err(|_| identity())?;
        ProposalId::new(self.registration).map_err(|_| identity())?;
        ProposalId::new(self.registration_operation).map_err(|_| identity())?;
        if let Some(id) = self.operation {
            ProposalId::new(id).map_err(|_| identity())?;
        }
        if let Some(id) = self.storage_instance {
            EngineInstanceId::new(id).map_err(|_| identity())?;
        }
        if let Some(boot) = &self.boot {
            boot.validate(self.epoch)?;
            if self.storage_instance.is_none() {
                return Err(FleetCatalogError::Corrupt("boot without engine"));
            }
        }
        if let Some(id) = self.isolation {
            ProposalId::new(id).map_err(|_| identity())?;
            if self.boot.is_none()
                || !matches!(
                    self.state,
                    FleetNodeState::Draining
                        | FleetNodeState::Finalizing
                        | FleetNodeState::Evacuated
                        | FleetNodeState::Removed
                )
            {
                return Err(FleetCatalogError::Corrupt("isolated node state"));
            }
        }
        let operating = matches!(
            self.state,
            FleetNodeState::RestartPending
                | FleetNodeState::ResizePending
                | FleetNodeState::Draining
                | FleetNodeState::Finalizing
                | FleetNodeState::Evacuated
                | FleetNodeState::Removed
        );
        if self.fleet != inner.incarnation
            || self.cluster != inner.cluster
            || self.capability_digest == [0; 32]
            || self.epoch == 0
            || self.epoch >= u64::MAX - 2
            || operating != self.operation.is_some()
            || self.state != FleetNodeState::Registered && self.storage_instance.is_none()
            || crate::machine::validate_node_name(&self.label).is_err()
            || self.server_name.is_empty()
            || self.server_name.len() > 255
            || rustls::pki_types::ServerName::try_from(self.server_name.clone()).is_err()
        {
            return Err(FleetCatalogError::Corrupt("node descriptor"));
        }
        Ok(())
    }

    pub(super) fn begin_restart(&mut self, operation: [u8; 16]) -> Result<()> {
        if self.state != FleetNodeState::Active || self.boot.is_none() || self.isolation.is_some() {
            return Err(FleetCatalogError::Conflict);
        }
        self.state = FleetNodeState::RestartPending;
        self.operation = Some(operation);
        self.epoch = self.epoch.checked_add(1).ok_or(FleetCatalogError::Limit)?;
        Ok(())
    }

    pub(super) fn advance_restart_gate(&mut self, operation: [u8; 16]) -> Result<()> {
        if self.state != FleetNodeState::RestartPending
            || self.operation != Some(operation)
            || self.boot.is_none()
            || self.isolation.is_some()
        {
            return Err(FleetCatalogError::Conflict);
        }
        self.epoch = self.epoch.checked_add(1).ok_or(FleetCatalogError::Limit)?;
        Ok(())
    }

    pub(super) fn cancel_restart(&mut self, operation: [u8; 16]) -> Result<()> {
        if self.state != FleetNodeState::RestartPending
            || self.operation != Some(operation)
            || self.isolation.is_some()
        {
            return Err(FleetCatalogError::Conflict);
        }
        self.state = FleetNodeState::Ready;
        self.operation = None;
        self.epoch = self.epoch.checked_add(1).ok_or(FleetCatalogError::Limit)?;
        Ok(())
    }

    pub(super) fn resume_restart(
        &mut self,
        operation: [u8; 16],
        quiescence_epoch: u64,
    ) -> Result<()> {
        if self.state != FleetNodeState::RestartPending
            || self.operation != Some(operation)
            || self.isolation.is_some()
            || self.epoch.checked_add(1) != Some(quiescence_epoch)
        {
            return Err(FleetCatalogError::Conflict);
        }
        self.epoch = quiescence_epoch
            .checked_add(1)
            .ok_or(FleetCatalogError::Limit)?;
        self.state = FleetNodeState::Active;
        self.operation = None;
        Ok(())
    }

    pub(super) fn begin_evacuation(&mut self, operation: [u8; 16]) -> Result<()> {
        if self.state != FleetNodeState::Active || self.storage_instance.is_none() {
            return Err(FleetCatalogError::Conflict);
        }
        self.state = FleetNodeState::Draining;
        self.operation = Some(operation);
        self.epoch = self.epoch.checked_add(1).ok_or(FleetCatalogError::Limit)?;
        Ok(())
    }

    pub(super) fn operation(&self) -> Option<[u8; 16]> {
        self.operation
    }

    pub(super) fn boot_origin_matches(&self, origin: &Self) -> bool {
        let mut normalized = self.clone();
        normalized.state = origin.state;
        normalized.operation = origin.operation;
        normalized.epoch = origin.epoch;
        normalized.isolation = origin.isolation;
        normalized == *origin
    }

    pub(super) fn draining_successor(&self, origin: &Self) -> bool {
        let mut normalized = self.clone();
        normalized.epoch = origin.epoch;
        normalized.boot = origin.boot.clone();
        normalized.isolation = origin.isolation;
        normalized == *origin && self.epoch >= origin.epoch
    }

    pub(super) fn begin_finalization(&mut self, operation: [u8; 16]) -> Result<()> {
        if self.state != FleetNodeState::Draining
            || self.operation != Some(operation)
            || self.boot.is_none()
            || self.storage_instance.is_none()
        {
            return Err(FleetCatalogError::Conflict);
        }
        self.state = FleetNodeState::Finalizing;
        self.epoch = self.epoch.checked_add(1).ok_or(FleetCatalogError::Limit)?;
        Ok(())
    }

    pub(super) fn cancel_evacuation(&mut self, operation: [u8; 16]) -> Result<()> {
        if !matches!(
            self.state,
            FleetNodeState::Draining | FleetNodeState::Finalizing
        ) || self.operation != Some(operation)
            || self.isolation.is_some()
            || self.storage_instance.is_none()
        {
            return Err(FleetCatalogError::Conflict);
        }
        self.state = FleetNodeState::Ready;
        self.operation = None;
        self.epoch = self.epoch.checked_add(1).ok_or(FleetCatalogError::Limit)?;
        Ok(())
    }

    pub(super) fn complete_removal(&mut self, operation: [u8; 16]) -> Result<()> {
        if self.state != FleetNodeState::Finalizing
            || self.operation != Some(operation)
            || self.boot.is_none()
        {
            return Err(FleetCatalogError::Conflict);
        }
        self.state = FleetNodeState::Removed;
        self.epoch = self.epoch.checked_add(1).ok_or(FleetCatalogError::Limit)?;
        Ok(())
    }
}

/// Opaque authorization from a rooted node record. Host startup refreshes the
/// record; a saved capability is not a lease or placement-ready certificate.
#[derive(Clone)]
pub struct FleetHostAuthorization {
    pub(super) catalog: FleetCatalog,
    pub(super) record: Arc<NodeRecord>,
    revision: u64,
    node: NodeId,
    discovery_partition: u16,
    disk: DiskLineage,
    physical_host: IncarnationId,
    cluster: ClusterId,
    storage_instance: Option<EngineInstanceId>,
}

impl fmt::Debug for FleetHostAuthorization {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FleetHostAuthorization")
            .field("node", &self.node)
            .field("revision", &self.revision)
            .field("state", &self.record.state)
            .finish()
    }
}

impl FleetHostAuthorization {
    /// Stable zero-based gossip partition for this registration.
    pub fn discovery_partition(&self) -> u16 {
        self.discovery_partition
    }

    pub(super) fn into_record(self) -> NodeRecord {
        Arc::unwrap_or_clone(self.record)
    }

    pub(crate) fn same_boot_owner(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.catalog.inner, &other.catalog.inner)
            && self
                .boot_binding()
                .ok()
                .zip(other.boot_binding().ok())
                .is_some_and(|(left, right)| left == right)
    }

    pub(crate) fn is_isolated(&self) -> bool {
        self.record.isolation.is_some()
    }

    pub(crate) fn boot_binding(&self) -> Result<crate::raft::fleet_stop::BootBinding> {
        self.record
            .boot_binding(self.catalog.birth_owner()?.catalog)
    }

    pub(crate) fn stop_catalog(&self) -> FleetCatalog {
        self.catalog.clone()
    }

    pub(crate) fn check_namespace(
        &self,
        config: &crate::raft::catalog::NamespaceConfig,
    ) -> Result<()> {
        if config.cluster != self.cluster()
            || config.managed_fleet.is_some()
                && self.catalog.bind_namespace(config.clone())? != *config
        {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(())
    }

    /// Give a metadata owner a private bounded catalog turn. Sharing the
    /// mutation adapter's turn would let discovery or a remote read reject
    /// foreground work while waiting on storage. The owner retains its metadata
    /// reservation through the read.
    pub(crate) fn trust_reader(&self) -> FleetTrustReader {
        let source = &self.catalog.inner;
        let mut authorization = self.clone();
        authorization.catalog = FleetCatalog {
            inner: Arc::new(Inner {
                bucket: source.bucket.clone(),
                domain: source.domain.clone(),
                prefix: source.prefix.clone(),
                cluster: source.cluster,
                incarnation: source.incarnation,
                turn: Mutex::new(()),
                heartbeat_io: source.heartbeat_io.clone(),
                managed_polls: source.managed_polls.clone(),
                service_reads: source.service_reads.clone(),
                service_batches: None,
                node_claims: Default::default(),
            }),
        };
        FleetTrustReader { authorization }
    }

    /// One current, complete rooted node cut. Process-view objects cannot add
    /// entries. Released identities remain in the permanent Nodes table.
    pub(crate) async fn trust_snapshot(&self, timeout: Duration) -> Result<FleetTrustSnapshot> {
        self.refresh_trust(None, timeout).await
    }

    /// Startup may omit an isolated peer's endpoint after checking its permanent
    /// root-admitted isolation receipt. This never changes durable membership.
    pub(crate) async fn verified_transport_exclusions(
        &self,
        trust: &FleetTrustSnapshot,
        timeout: Duration,
    ) -> Result<FleetIsolatedTransportPeers> {
        if !trust.nodes().iter().any(|host| host.is_isolated()) {
            // Empty exclusions grant no exception and need no extra root read.
            return Ok(FleetIsolatedTransportPeers {
                nodes: Default::default(),
            });
        }
        self.catalog
            .run(timeout, async {
                let cut = self.catalog.inner.current().await?;
                if trust.catalog != self.catalog.birth_owner()?.catalog
                    || trust.fleet != self.fleet()
                    || trust.cluster != self.cluster()
                    || trust.revision != cut.revision()
                    || trust.root_digest != hash(&encode(HEAD_KIND, &cut.head, ROOT_LIMIT)?)
                {
                    return Err(FleetCatalogError::Conflict);
                }
                let local = trust.node(self.node).ok_or(FleetCatalogError::Conflict)?;
                self.require_running_successor(local)?;
                let mut nodes = std::collections::BTreeSet::new();
                for host in trust.nodes().iter().filter(|host| host.is_isolated()) {
                    let proof = self
                        .catalog
                        .confirm_node_isolation(&cut, &host.record)
                        .await?;
                    if proof.boot.node != host.node.bytes() || proof.boot.disk != host.disk.bytes()
                    {
                        return Err(FleetCatalogError::Conflict);
                    }
                    nodes.insert(host.node);
                }
                Ok(FleetIsolatedTransportPeers { nodes })
            })
            .await
    }

    pub(crate) async fn refresh_trust(
        &self,
        previous: Option<&FleetTrustSnapshot>,
        timeout: Duration,
    ) -> Result<FleetTrustSnapshot> {
        let verified = crate::bucket::CatalogPurpose::ManagedTrust
            .during(self.catalog.base_trust(previous, timeout))
            .await?;
        self.check_running_trust(verified)
    }

    fn check_running_trust(&self, verified: FleetTrustSnapshot) -> Result<FleetTrustSnapshot> {
        self.require_running_successor(
            verified
                .node(self.node)
                .ok_or(FleetCatalogError::Conflict)?,
        )?;
        Ok(verified)
    }

    pub(crate) fn permits_transport(&self) -> bool {
        self.state() != FleetNodeState::Removed
            && self.storage_instance.is_some()
            && self.record.isolation.is_none()
    }

    pub(crate) fn matches_peer(&self, peer: &crate::raft::transport_options::RaftPeerNode) -> bool {
        self.matches_registration(peer)
            && self
                .record
                .boot
                .as_ref()
                .is_none_or(|boot| boot.process == peer.process.bytes())
    }

    pub(crate) fn matches_registration(
        &self,
        peer: &crate::raft::transport_options::RaftPeerNode,
    ) -> bool {
        self.permits_transport() && self.check_boot_endpoint(peer).is_ok()
    }

    /// Validate the immutable host descriptor before claiming a new boot. The
    /// process and advertised addresses belong to that boot; transport admission
    /// independently requires a currently pinned, permitted process.
    pub(crate) fn check_boot_endpoint(
        &self,
        peer: &crate::raft::transport_options::RaftPeerNode,
    ) -> Result<()> {
        if peer.node != self.node
            || peer.disk != self.disk
            || peer.label != self.record.label
            || peer.server_name != self.record.server_name
        {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(())
    }

    pub fn node(&self) -> NodeId {
        self.node
    }

    pub fn disk(&self) -> DiskLineage {
        self.disk
    }

    pub fn physical_host(&self) -> IncarnationId {
        self.physical_host
    }

    pub fn cluster(&self) -> ClusterId {
        self.cluster
    }

    pub fn fleet(&self) -> [u8; 16] {
        self.record.fleet
    }

    pub fn storage_instance(&self) -> Option<EngineInstanceId> {
        self.storage_instance
    }

    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn state(&self) -> FleetNodeState {
        self.record.state
    }

    pub(crate) fn epoch(&self) -> u64 {
        self.record.epoch
    }

    pub fn eligibility(&self) -> FleetNodeEligibility {
        self.state().eligibility()
    }

    pub(crate) fn label(&self) -> &str {
        &self.record.label
    }

    pub(crate) fn server_name(&self) -> &str {
        &self.record.server_name
    }

    pub(crate) fn capability_digest(&self) -> [u8; 32] {
        self.record.capability_digest
    }

    pub(crate) async fn group_authorization(
        &self,
        scope: &cellule_logic::cell_group::GroupHistory,
        timeout: Duration,
    ) -> Result<FleetGroupAuthorization> {
        self.group_authorization_at_least(scope, 0, timeout).await
    }

    pub(crate) async fn group_authorization_at_least(
        &self,
        scope: &cellule_logic::cell_group::GroupHistory,
        minimum_revision: u64,
        timeout: Duration,
    ) -> Result<FleetGroupAuthorization> {
        let start = self
            .catalog
            .inner
            .domain
            .mono_ms()
            .map_err(|_| FleetCatalogError::Closed)?;
        let snapshot = self
            .catalog
            .run(timeout, async {
                let snapshot = self.catalog.inner.current().await?;
                let current = self.catalog.host_from_record(&snapshot, self.node).await?;
                self.require_running_successor(&current)?;
                Ok(snapshot)
            })
            .await?;
        if snapshot.revision() < minimum_revision {
            return Err(FleetCatalogError::Conflict);
        }
        let elapsed = self
            .catalog
            .inner
            .domain
            .mono_ms()
            .map_err(|_| FleetCatalogError::Closed)?
            .saturating_sub(start);
        let remaining = timeout
            .checked_sub(Duration::from_millis(elapsed))
            .filter(|d| !d.is_zero())
            .ok_or(FleetCatalogError::Unconfirmed)?;
        self.catalog
            .authorize_group(&snapshot, scope, remaining)
            .await
    }

    pub(crate) async fn refresh(&self, timeout: Duration) -> Result<Self> {
        self.catalog
            .run(timeout, async {
                let snapshot = self.catalog.inner.current().await?;
                let current = self.catalog.host_from(&snapshot, self.node).await?;
                self.require_successor(&current)?;
                Ok(current)
            })
            .await
    }

    pub(super) fn require_successor(&self, current: &Self) -> Result<()> {
        let a = &self.record;
        let b = &current.record;
        if a.node != b.node
            || self.discovery_partition != current.discovery_partition
            || a.disk != b.disk
            || a.physical_host != b.physical_host
            || a.label != b.label
            || a.server_name != b.server_name
            || a.capability_digest != b.capability_digest
            || a.registration != b.registration
            || a.registration_operation != b.registration_operation
            || a.storage_instance.is_some() && a.storage_instance != b.storage_instance
            || b.epoch < a.epoch
            || a.isolation.is_some() && a.isolation != b.isolation
        {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(())
    }

    // Trust readers may skip epochs, but any change requires a new epoch.
    // A retired node cannot reclaim a label now owned by another node.
    fn require_trust_successor(&self, current: &Self) -> Result<()> {
        self.require_successor(current)?;
        if self.record.epoch == current.record.epoch && self.record != current.record
            || self.state() == FleetNodeState::Removed && current.state() != FleetNodeState::Removed
        {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(())
    }

    pub(super) fn require_running_successor(&self, current: &Self) -> Result<()> {
        self.require_successor(current)?;
        if current.record.isolation.is_some() {
            return Err(FleetCatalogError::Conflict);
        }
        if self.record.boot.is_some() && self.record.boot != current.record.boot {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(())
    }
}

// Only recurring safety probes share a slot. Wake before the next
// boundary on the catalog clock. Budget collection inside the old 250 ms
// sleep, including on a single-host catalog or after a missed slot.
const POLL_MS: u64 = 250;
pub(super) const POLL_COLLECT_MS: u64 = 10;

fn poll_delay(now: u64) -> Duration {
    Duration::from_millis((POLL_MS - now % POLL_MS).saturating_sub(POLL_COLLECT_MS))
}

/// Separately budgeted metadata adapter with boot-scoped discovery renewal.
#[derive(Clone)]
pub(crate) struct FleetTrustReader {
    pub(super) authorization: FleetHostAuthorization,
}

impl FleetTrustReader {
    pub(crate) fn service_reader(&self) -> FleetCatalog {
        self.independent().authorization.stop_catalog()
    }

    /// Keep the freshness probe independent of router authorization turns.
    pub(crate) fn independent(&self) -> Self {
        self.authorization.trust_reader()
    }

    /// Conservative complete-cut memory envelope shared with directory reads.
    pub(crate) const RESERVATION_BYTES: usize = 4 * 1024 * 1024;

    pub(crate) async fn refresh(
        &self,
        previous: Option<&FleetTrustSnapshot>,
        timeout: Duration,
    ) -> Result<FleetTrustSnapshot> {
        self.authorization.refresh_trust(previous, timeout).await
    }

    pub(crate) fn next_poll_delay(&self) -> Result<Duration> {
        self.authorization
            .catalog
            .inner
            .domain
            .mono_ms()
            .map(poll_delay)
            .map_err(|_| FleetCatalogError::Closed)
    }

    // Only a complete pin/head pair can renew trust. Direct refresh,
    // startup and recovery never enter either timer queue.
    pub(crate) async fn poll(
        &self,
        previous: &FleetTrustSnapshot,
        timeout: Duration,
    ) -> Result<FleetTrustSnapshot> {
        self.poll_inner(previous, timeout, false)
            .await?
            .ok_or(FleetCatalogError::Unconfirmed)
    }

    // A negative change check cannot install a new authorization or move
    // its clock. Any change requires a complete read in the same turn.
    pub(crate) async fn probe(
        &self,
        previous: &FleetTrustSnapshot,
        timeout: Duration,
    ) -> Result<Option<FleetTrustSnapshot>> {
        self.poll_inner(previous, timeout, true).await
    }

    async fn poll_inner(
        &self,
        previous: &FleetTrustSnapshot,
        timeout: Duration,
        probe: bool,
    ) -> Result<Option<FleetTrustSnapshot>> {
        use crate::bucket::CatalogPurpose;
        let catalog = &self.authorization.catalog;
        let inner = catalog.inner.clone();
        // Keep incomplete observations separate. Seal before the first
        // GET, including when a changed head forces a second observation.
        let observe = |head_only: bool| {
            let source = inner.clone();
            let group = service_observations::Group {
                phase: CatalogPurpose::ManagedTrust,
                generation: u64::from(head_only),
            };
            inner
                .managed_polls
                .enqueue(&inner.domain, group, None, async move {
                    if head_only {
                        return source
                            .read_head()
                            .await?
                            .ok_or(FleetCatalogError::MissingRoot);
                    }
                    let cut = source.current().await?;
                    Ok((cut.head, cut.token))
                })
        };
        let read = catalog.run(timeout, async {
            let (head, token) = observe(probe)?
                .await
                .map_err(service_observations::failure)?;
            let mut snapshot = inner.snapshot(head, token)?;
            if probe {
                if snapshot.revision() < previous.revision {
                    return Err(FleetCatalogError::Conflict);
                }
                if snapshot.revision() == previous.revision {
                    // trust_at checks catalog, identity, partitions and the
                    // canonical digest before returning the previous view.
                    let same = catalog.trust_at(&snapshot, Some(previous)).await?;
                    self.authorization.check_running_trust(same)?;
                    return Ok(None);
                }
                let (head, token) = observe(false)?
                    .await
                    .map_err(service_observations::failure)?;
                if head.revision < snapshot.revision()
                    || (head.revision == snapshot.revision() && head != snapshot.head)
                {
                    return Err(FleetCatalogError::Conflict);
                }
                snapshot = inner.snapshot(head, token)?;
            }
            let verified = catalog.trust_at(&snapshot, Some(previous)).await?;
            self.authorization.check_running_trust(verified).map(Some)
        });
        inner
            .domain
            .run(CatalogPurpose::ManagedTrust.during(read))
            .await
            .map_err(|_| FleetCatalogError::Closed)?
    }

    pub(crate) async fn authorize_group_at_least(
        &self,
        scope: &cellule_logic::cell_group::GroupHistory,
        minimum_revision: u64,
        timeout: Duration,
    ) -> Result<FleetGroupAuthorization> {
        self.authorization
            .group_authorization_at_least(scope, minimum_revision, timeout)
            .await
    }

    /// Reauthorize membership inspection independently on the receiver. Normal
    /// live histories retain their existing metadata path, including sealed
    /// parents needed by retirement. Reserved children require exact published
    /// transition ownership and a selected birth; this is not enrollment.
    pub(crate) async fn authorize_router_observation_at_least(
        &self,
        directory: &crate::raft::cell_groups::RangeDirectory,
        scope: &cellule_logic::cell_group::GroupHistory,
        minimum_revision: u64,
        timeout: Duration,
    ) -> Result<FleetGroupAuthorization> {
        let catalog = &self.authorization.catalog;
        catalog
            .run(timeout, async {
                let cut = catalog.inner.current().await?;
                let current = catalog
                    .host_from_record(&cut, self.authorization.node)
                    .await?;
                self.authorization.require_running_successor(&current)?;
                if cut.revision() < minimum_revision {
                    return Err(FleetCatalogError::Conflict);
                }
                let expected = catalog.binding(scope)?;
                let key = expected
                    .key()
                    .map_err(|_| FleetCatalogError::Invalid("group binding"))?;
                match catalog
                    .authorize_live_group(&cut, expected.clone(), &key)
                    .await
                {
                    Ok(authorization) => Ok(authorization),
                    Err(FleetCatalogError::Conflict) => {
                        let birth = catalog
                            .inner
                            .domain
                            .run(directory.materialize_selected_history(*scope))
                            .await
                            .map_err(|_| FleetCatalogError::Closed)?
                            .map_err(super::histories::catalog_error)?;
                        catalog
                            .authorize_router_history(&cut, expected, &key, directory, &birth)
                            .await
                    }
                    Err(error) => Err(error),
                }
            })
            .await
    }

    /// Resolve one router group using the directory's isolated read turn.
    pub(crate) async fn authorize_router_group(
        &self,
        trust: &FleetTrustSnapshot,
        directory: &crate::raft::cell_groups::RangeDirectory,
        birth: &crate::raft::cell_groups::CellGroupBirth,
        timeout: Duration,
    ) -> Result<Option<super::permits::RouterDiscovery>> {
        let catalog = &self.authorization.catalog;
        let expected = catalog.binding(&birth.route().history)?;
        let key = expected
            .key()
            .map_err(|_| FleetCatalogError::Invalid("group binding"))?;
        catalog
            .run(timeout, async {
                let cut = catalog.inner.current().await?;
                if cut.revision() != trust.revision {
                    return Ok(None);
                }
                if hash(&encode(HEAD_KIND, &cut.head, ROOT_LIMIT)?) != trust.root_digest {
                    return Err(FleetCatalogError::Conflict);
                }
                catalog
                    .authorize_router_discovery(&cut, expected, &key, directory, birth)
                    .await
                    .map(Some)
            })
            .await
    }
}

/// Opaque complete node-table cut, produced only by a bounded current-root read.
/// Eligibility is deliberately separate: restart, resize and evacuation keep
/// transport available until final removal has resolved membership work.
#[derive(Clone, Debug)]
pub(crate) struct FleetTrustSnapshot {
    pub(crate) discovery_partitions: NonZeroU16,
    pub(super) service_root: Option<[u8; 32]>,
    pub(crate) service_count: u32,
    // A scheduling hint only. These identities cannot be contacted or voted.
    pub(crate) reservation_count: u64,
    pub(crate) services: Arc<ServicePartition>,
    pub(super) partitions: Arc<super::discovery_index::Partitions>,
    pub(crate) disruption_held: bool,
    pub(super) revocations: super::revocation::Revocations,
    pub(crate) rollout: Option<Box<super::trust_rollout::Rollout>>,
    revision: u64,
    fleet: [u8; 16],
    catalog: [u8; 32],
    cluster: ClusterId,
    replica_separation: FleetReplicaSeparation,
    pub(super) root_digest: [u8; 32],
    node_root: Option<[u8; 32]>,
    node_delta: Option<Arc<NodeDelta>>,
    pub(super) discovery: super::discovery_index::Index,
    nodes: Arc<[FleetHostAuthorization]>,
}

// Produced only after checking all changed records against this exact
// immutable predecessor. A lifecycle transition need not change any route.
#[derive(Debug)]
struct NodeDelta {
    from: Option<[u8; 32]>,
    discovery: Vec<NodeId>,
}

/// Verified endpoint exclusions only. Configuration and quorum stay in the log.
pub(crate) struct FleetIsolatedTransportPeers {
    nodes: std::collections::BTreeSet<NodeId>,
}

impl FleetIsolatedTransportPeers {
    pub(crate) fn contains(&self, node: NodeId) -> bool {
        self.nodes.contains(&node)
    }
}

impl FleetTrustSnapshot {
    pub(crate) fn replica_separation(&self) -> FleetReplicaSeparation {
        self.replica_separation
    }

    pub(crate) fn catalog(&self) -> [u8; 32] {
        self.catalog
    }

    pub(crate) fn fleet(&self) -> [u8; 16] {
        self.fleet
    }

    pub(crate) fn cluster(&self) -> ClusterId {
        self.cluster
    }

    pub(crate) fn revision(&self) -> u64 {
        self.revision
    }

    pub(crate) fn nodes(&self) -> &[FleetHostAuthorization] {
        &self.nodes
    }

    pub(crate) fn node(&self, node: NodeId) -> Option<&FleetHostAuthorization> {
        self.nodes
            .binary_search_by_key(&node, |entry| entry.node)
            .ok()
            .map(|index| &self.nodes[index])
    }

    // A reused immutable roster can predate the head. An inspection attests
    // to the installed head, even when the node index did not change.
    pub(crate) fn current_authorization(&self, node: NodeId) -> Option<FleetHostAuthorization> {
        let mut host = self.node(node)?.clone();
        host.revision = self.revision;
        Some(host)
    }

    pub(super) fn changed_bindings(&self, previous: &Self) -> Option<&[NodeId]> {
        let delta = self.node_delta.as_ref()?;
        (self.fleet == previous.fleet
            && self.catalog == previous.catalog
            && self.cluster == previous.cluster
            && self.revision > previous.revision
            && delta.from == previous.node_root)
            .then_some(delta.discovery.as_slice())
    }

    pub(crate) fn check_successor(&self, previous: &Self) -> Result<()> {
        if self.fleet != previous.fleet
            || self.catalog != previous.catalog
            || self.cluster != previous.cluster
            || self.discovery_partitions != previous.discovery_partitions
            || self.revision < previous.revision
        {
            return Err(FleetCatalogError::Conflict);
        }
        self.revocations.latest(&previous.revocations)?;
        self.check_discovery_successor(previous)?;
        if Arc::ptr_eq(&self.nodes, &previous.nodes) || self.changed_bindings(previous).is_some() {
            if self.revision == previous.revision && self.root_digest != previous.root_digest {
                return Err(FleetCatalogError::Conflict);
            }
            return Ok(());
        }
        for old in previous.nodes.iter() {
            let current = self.node(old.node).ok_or(FleetCatalogError::Conflict)?;
            old.require_trust_successor(current)?;
        }
        if self.revision == previous.revision
            && (self.root_digest != previous.root_digest
                || self.nodes.len() != previous.nodes.len()
                || self.nodes.iter().any(|current| {
                    previous
                        .node(current.node)
                        .is_none_or(|old| old.record != current.record)
                }))
        {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(())
    }
}

/// Descriptive metadata only; never a host/boot authorization.
pub(crate) struct NodeDescription {
    pub spec: FleetNodeSpec,
    pub state: FleetNodeState,
}

impl FleetCatalog {
    // Called only for a first pin. host_from has already validated all
    // claims at this cut, but another reader may have displaced the cache.
    pub(super) async fn require_unclaimed_engine(
        &self,
        snapshot: &FleetSnapshot,
        instance: EngineInstanceId,
    ) -> Result<()> {
        let root = snapshot.head.tables[FleetTable::Nodes.slot()];
        let claimed = |claims: &NodeClaims| claims.engines.contains(&instance.bytes());
        let cached = self
            .inner
            .node_claims
            .lock()
            .as_ref()
            .filter(|c| c.root == root)
            .map(claimed);
        let taken = match cached {
            Some(taken) => taken,
            None => claimed(&self.read_node_records(snapshot).await?.1),
        };
        if taken {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(())
    }

    pub(super) fn registration_record(
        &self,
        request: &FleetRequestIdentity,
        spec: &FleetNodeSpec,
    ) -> Result<NodeRecord> {
        if spec.label.len() > 128 || spec.server_name.len() > 255 || request.principal.len() > 256 {
            return Err(FleetCatalogError::Limit);
        }
        let record = NodeRecord {
            fleet: self.inner.incarnation,
            cluster: self.inner.cluster,
            node: spec.node.bytes(),
            disk: spec.disk.bytes(),
            physical_host: spec.physical_host.bytes(),
            label: spec.label.clone(),
            server_name: spec.server_name.clone(),
            capability_digest: spec.capability_digest,
            registration: request.id,
            registration_operation: request.operation,
            state: FleetNodeState::Registered,
            epoch: 1,
            operation: None,
            storage_instance: spec.storage_instance.map(|id| id.bytes()),
            boot: None,
            isolation: None,
        };
        record
            .validate(&self.inner)
            .map_err(|_| FleetCatalogError::Invalid("node descriptor"))?;
        Ok(record)
    }

    // The managed roster stays bounded. An unchanged root lets a stream of
    // reservations reuse the same verified managed claims without rescans.
    pub(super) async fn check_new_identity(
        &self,
        snapshot: &FleetSnapshot,
        record: &NodeRecord,
        admitting: bool,
    ) -> Result<()> {
        let root = snapshot.head.tables[FleetTable::Nodes.slot()];
        let check = |c: &NodeClaims| {
            if admitting && c.ids.len() >= MAX_NODES {
                return Err(FleetCatalogError::Limit);
            }
            if c.ids.contains(&record.node)
                || c.disks.contains(&record.disk)
                || c.labels.contains(&record.label)
                || record
                    .storage_instance
                    .is_some_and(|id| c.engines.contains(&id))
            {
                return Err(FleetCatalogError::Conflict);
            }
            Ok(())
        };
        if let Some(result) = self
            .inner
            .node_claims
            .lock()
            .as_ref()
            .filter(|c| c.root == root)
            .map(check)
        {
            return result;
        }
        let claims = self.read_node_records(snapshot).await?.1;
        let result = check(&claims);
        *self.inner.node_claims.lock() = Some(claims);
        result
    }

    pub async fn register_node(
        &self,
        snapshot: &FleetSnapshot,
        request: &FleetRequestIdentity,
        spec: &FleetNodeSpec,
        timeout: Duration,
    ) -> Result<FleetCommit> {
        self.check_snapshot(snapshot)?;
        let record = self.registration_record(request, spec)?;
        let mutation = FleetMutation {
            id: request.id,
            operation: request.operation,
            expected_revision: request.expected_revision,
            principal: request.principal.clone(),
            changes: vec![FleetChange {
                table: FleetTable::Nodes,
                key: hex::encode(record.node),
                value: Some(encode(NODE_KIND, &record, 4096)?),
            }],
        };
        mutation.validate()?;
        self.run(timeout, async {
            // Reconciliation precedes uniqueness checks: an exact retry can
            // observe its own registered node even after later lifecycle work.
            let digest = hash(&encode(REQUEST_KIND, &mutation, REQUEST_LIMIT)?);
            if self
                .inner
                .committed(&snapshot.head, &hex::encode(mutation.id), digest)
                .await?
                .is_some()
            {
                return self.commit_inner(snapshot, &mutation).await;
            }
            let root = snapshot.head.tables[FleetTable::Nodes.slot()];
            let cached = self.inner.node_claims.lock().take();
            let mut claims = match cached.filter(|c| c.root == root) {
                Some(claims) => claims,
                None => self.read_node_records(snapshot).await?.1,
            };
            if claims.ids.len() >= MAX_NODES {
                return Err(FleetCatalogError::Limit);
            }
            if !claims.insert(&record) {
                return Err(FleetCatalogError::Refused(
                    "Another node already has this node ID, disk ID, storage instance or label.",
                ));
            }
            let commit = self.commit_inner(snapshot, &mutation).await?;
            if commit.applied_revision == commit.snapshot.revision()
                && snapshot.revision().checked_add(1) == Some(commit.applied_revision)
            {
                claims.root = commit.snapshot.head.tables[FleetTable::Nodes.slot()];
                *self.inner.node_claims.lock() = Some(claims);
            }
            Ok(commit)
        })
        .await
    }

    pub(crate) async fn describe_node(
        &self,
        snapshot: &FleetSnapshot,
        node: NodeId,
        timeout: Duration,
    ) -> Result<NodeDescription> {
        self.check_snapshot(snapshot)?;
        self.run(timeout, async {
            let host = self.host_from_record(snapshot, node).await?;
            Ok(NodeDescription {
                spec: FleetNodeSpec {
                    node: host.node(),
                    disk: host.disk(),
                    physical_host: host.physical_host(),
                    label: host.label().into(),
                    server_name: host.server_name().into(),
                    capability_digest: host.capability_digest(),
                    storage_instance: host.storage_instance(),
                },
                state: host.state(),
            })
        })
        .await
    }

    pub async fn authorize_host(
        &self,
        snapshot: &FleetSnapshot,
        node: NodeId,
        timeout: Duration,
    ) -> Result<FleetHostAuthorization> {
        self.check_snapshot(snapshot)?;
        self.run(timeout, self.host_from(snapshot, node)).await
    }

    // A read-only view used by both roles. Managed hosts additionally
    // require their own exact running boot before accepting this cut.
    pub(crate) async fn base_trust(
        &self,
        previous: Option<&FleetTrustSnapshot>,
        timeout: Duration,
    ) -> Result<FleetTrustSnapshot> {
        self.read_trust(previous, timeout, false).await
    }

    pub(crate) async fn periodic_service_trust(
        &self,
        previous: &FleetTrustSnapshot,
        timeout: Duration,
    ) -> Result<FleetTrustSnapshot> {
        self.read_trust(Some(previous), timeout, true).await
    }

    async fn read_trust(
        &self,
        previous: Option<&FleetTrustSnapshot>,
        timeout: Duration,
        periodic_service: bool,
    ) -> Result<FleetTrustSnapshot> {
        self.run(timeout, async {
            let snapshot = if periodic_service {
                self.maintenance_cut(crate::bucket::CatalogPurpose::Other)
                    .await?
            } else {
                self.inner.current().await?
            };
            let read = self.trust_at(&snapshot, previous);
            if periodic_service {
                snapshot.with_service_pages(read).await
            } else {
                read.await
            }
        })
        .await
    }

    async fn trust_at(
        &self,
        snapshot: &FleetSnapshot,
        previous: Option<&FleetTrustSnapshot>,
    ) -> Result<FleetTrustSnapshot> {
        let catalog = self.birth_owner()?.catalog;
        let cluster = ClusterId::new(self.inner.cluster)
            .map_err(|_| FleetCatalogError::Corrupt("cluster"))?;
        let root_digest = hash(&encode(HEAD_KIND, &snapshot.head, ROOT_LIMIT)?);
        if let Some(previous) = previous {
            if previous.fleet != self.inner.incarnation
                || previous.cluster != cluster
                || previous.catalog != catalog
                || previous.discovery_partitions != snapshot.discovery_partitions()
            {
                return Err(FleetCatalogError::Conflict);
            }
            if previous.revision == snapshot.revision() {
                if previous.root_digest != root_digest {
                    return Err(FleetCatalogError::Conflict);
                }
                return Ok(previous.clone());
            }
        }
        let node_root = snapshot.head.tables[FleetTable::Nodes.slot()];
        // Unrelated catalog traffic must not cause a full roster read.
        // The immutable node index is bound by the freshly verified head.
        if let Some(old) = previous.filter(|old| old.node_root == node_root) {
            if snapshot.revision() < old.revision {
                return Err(FleetCatalogError::Conflict);
            }
            let mut refreshed = old.clone();
            refreshed.disruption_held = snapshot.disruption_held();
            refreshed.revocations = snapshot.revocations(previous).await?;
            refreshed.rollout = snapshot.head.trust_rollout.clone();
            refreshed.revision = snapshot.revision();
            refreshed.service_root = snapshot.head.services;
            refreshed.service_count = snapshot.head.service_count;
            refreshed.reservation_count = snapshot.head.reservation_count;
            refreshed.services = Arc::default();
            refreshed.replica_separation = snapshot.replica_separation();
            refreshed.root_digest = root_digest;
            refreshed.discovery =
                super::discovery_index::Index::load(self, snapshot, &old.nodes, Some(old), None)
                    .await?;
            refreshed.refresh_partitions(old);
            return Ok(refreshed);
        }
        let (nodes, node_delta) = self.trust_roster(snapshot, previous).await?;
        Ok(FleetTrustSnapshot {
            disruption_held: snapshot.disruption_held(),
            revocations: snapshot.revocations(previous).await?,
            rollout: snapshot.head.trust_rollout.clone(),
            revision: snapshot.revision(),
            fleet: self.inner.incarnation,
            catalog,
            cluster,
            replica_separation: snapshot.replica_separation(),
            discovery_partitions: snapshot.discovery_partitions(),
            partitions: Arc::default(),
            service_root: snapshot.head.services,
            service_count: snapshot.head.service_count,
            reservation_count: snapshot.head.reservation_count,
            services: Arc::default(),
            root_digest,
            node_root,
            discovery: super::discovery_index::Index::load(
                self,
                snapshot,
                &nodes,
                previous,
                node_delta.as_ref().map(|d| d.discovery.as_slice()),
            )
            .await?,
            node_delta,
            nodes: nodes.into(),
        })
    }

    // Compare immutable radix paths before falling back to a full scan.
    // Only reuse records verified for the caller's exact fleet and catalog.
    // Insertions must recheck claims across pages. Replacements pin every
    // claim in require_trust_successor and can only release a label.
    async fn trust_roster(
        &self,
        cut: &FleetSnapshot,
        previous: Option<&FleetTrustSnapshot>,
    ) -> Result<(Vec<FleetHostAuthorization>, Option<Arc<NodeDelta>>)> {
        let root = cut.head.tables[FleetTable::Nodes.slot()];
        if let Some(old) = previous {
            if cut.revision() <= old.revision() {
                return Err(FleetCatalogError::Conflict);
            }
            if let Some(changed) = crate::raft::coordination_index::Index::new(self.inner.as_ref())
                .append_delta(old.node_root, root, NODE_PAGE)
                .await?
            {
                let mut hosts = old.nodes.to_vec();
                let mut discovery = Vec::new();
                let mut check_claims = false;
                for entry in changed {
                    let record: NodeRecord = decode(NODE_KIND, &entry.value, 4096)?;
                    record.validate(&self.inner)?;
                    if entry.key != hex::encode(record.node) {
                        return Err(FleetCatalogError::Corrupt("node index key mismatch"));
                    }
                    let current = self.host_record(cut, record)?;
                    let position = hosts.binary_search_by_key(&current.node, |h| h.node);
                    if current.state() == FleetNodeState::Removed
                        && cut.head.retirements.is_some()
                        && self
                            .inner
                            .lookup(cut.head.roster_root(), &entry.key)
                            .await?
                            .is_none()
                    {
                        // A transport-ineligible row alone is not a release.
                        // Require its permanent tombstone and claim paths.
                        let removed = self.retired_host(cut, current.node).await?;
                        if let Ok(i) = position {
                            hosts[i].require_trust_successor(&removed)?;
                            hosts.remove(i);
                            discovery.push(current.node);
                        }
                        continue;
                    }
                    match position {
                        Ok(i) => {
                            let prior = &hosts[i];
                            prior.require_trust_successor(&current)?;
                            check_claims |= prior.storage_instance() != current.storage_instance();
                            if prior.permits_transport() != current.permits_transport()
                                || prior.record.boot != current.record.boot
                            {
                                discovery.push(current.node);
                            }
                            hosts[i] = current;
                        }
                        Err(i) => {
                            // Radix order can put a replacement before the
                            // retirement. The delta itself is page bounded.
                            check_claims = true;
                            discovery.push(current.node);
                            hosts.insert(i, current);
                        }
                    }
                }
                if hosts.len() > MAX_NODES {
                    return Err(FleetCatalogError::Limit);
                }
                if check_claims {
                    let mut claims = NodeClaims::default();
                    if hosts.iter().any(|host| !claims.insert(&host.record)) {
                        return Err(FleetCatalogError::Corrupt("duplicate node identity"));
                    }
                }
                for host in &mut hosts {
                    host.revision = cut.revision();
                }
                return Ok((
                    hosts,
                    Some(Arc::new(NodeDelta {
                        from: old.node_root,
                        discovery,
                    })),
                ));
            }
        }
        let mut nodes = self
            .node_records(cut)
            .await?
            .into_iter()
            .map(|record| self.host_record(cut, record))
            .collect::<Result<Vec<_>>>()?;
        nodes.sort_unstable_by_key(|host| host.node);
        // A reader that skipped more than a page can still prove every
        // disappearance against permanent claims. Do not infer removal
        // from the absence of a live row.
        if let Some(old) = previous {
            let mut changed = Vec::new();
            for prior in old.nodes() {
                match nodes.binary_search_by_key(&prior.node, |h| h.node) {
                    Ok(i) => {
                        let current = &nodes[i];
                        prior.require_trust_successor(current)?;
                        if prior.permits_transport() != current.permits_transport()
                            || prior.record.boot != current.record.boot
                        {
                            changed.push(prior.node);
                        }
                    }
                    Err(_) => {
                        let removed = self.retired_host(cut, prior.node).await?;
                        prior.require_trust_successor(&removed)?;
                        changed.push(prior.node);
                    }
                }
            }
            changed.extend(
                nodes
                    .iter()
                    .filter(|n| old.node(n.node).is_none())
                    .map(|n| n.node),
            );
            return Ok((
                nodes,
                Some(Arc::new(NodeDelta {
                    from: old.node_root,
                    discovery: changed,
                })),
            ));
        }
        Ok((nodes, None))
    }

    pub(super) async fn node_records(&self, snapshot: &FleetSnapshot) -> Result<Vec<NodeRecord>> {
        Ok(self.read_node_records(snapshot).await?.0)
    }

    async fn read_node_records(
        &self,
        snapshot: &FleetSnapshot,
    ) -> Result<(Vec<NodeRecord>, NodeClaims)> {
        let index = snapshot.head.roster_root();
        let mut cursor = None;
        let mut nodes = Vec::new();
        let mut claims = NodeClaims {
            root: snapshot.head.tables[FleetTable::Nodes.slot()],
            ..Default::default()
        };
        loop {
            let page = self.inner.scan(index, cursor.as_ref(), NODE_PAGE).await?;
            if nodes.len() + page.entries.len() > MAX_NODES {
                return Err(FleetCatalogError::Limit);
            }
            for entry in page.entries {
                let record: NodeRecord = decode(NODE_KIND, &entry.value, 4096)?;
                record.validate(&self.inner)?;
                if entry.key != hex::encode(record.node) || !claims.insert(&record) {
                    return Err(FleetCatalogError::Corrupt("duplicate node identity"));
                }
                nodes.push(record);
            }
            // A full last page has a cursor too. Read its successor to prove EOF.
            let Some(next) = page.next else { break };
            cursor = Some(next);
        }
        Ok((nodes, claims))
    }

    pub(super) async fn host_from(
        &self,
        snapshot: &FleetSnapshot,
        node: NodeId,
    ) -> Result<FleetHostAuthorization> {
        let current = self.host_from_record(snapshot, node).await?;
        if !current.state().permits_boot() || current.record.isolation.is_some() {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(current)
    }

    pub(super) async fn host_from_record(
        &self,
        snapshot: &FleetSnapshot,
        node: NodeId,
    ) -> Result<FleetHostAuthorization> {
        // A point read is sufficient only after validating all cross-record
        // uniqueness constraints at this exact root.
        let root = snapshot.head.tables[FleetTable::Nodes.slot()];
        if !self
            .inner
            .node_claims
            .lock()
            .as_ref()
            .is_some_and(|c| c.root == root)
        {
            let (nodes, claims) = self.read_node_records(snapshot).await?;
            *self.inner.node_claims.lock() = Some(claims);
            if let Some(record) = nodes.into_iter().find(|n| n.node == node.bytes()) {
                return self.host_record(snapshot, record);
            }
            if snapshot.head.retirements.is_none() {
                return Err(FleetCatalogError::Conflict);
            }
        }
        let bytes = self
            .inner
            .lookup(
                snapshot.head.tables[FleetTable::Nodes.slot()],
                &hex::encode(node.bytes()),
            )
            .await?
            .ok_or(FleetCatalogError::Conflict)?;
        let record: NodeRecord = decode(NODE_KIND, &bytes, 4096)?;
        record.validate(&self.inner)?;
        if record.node != node.bytes() {
            return Err(FleetCatalogError::Corrupt("node index key mismatch"));
        }
        self.host_record(snapshot, record)
    }

    pub(super) fn host_record(
        &self,
        snapshot: &FleetSnapshot,
        record: NodeRecord,
    ) -> Result<FleetHostAuthorization> {
        let node = NodeId::new(record.node).map_err(|_| FleetCatalogError::Corrupt("node"))?;
        Ok(FleetHostAuthorization {
            node,
            discovery_partition: snapshot.discovery_partition(node),
            disk: DiskLineage::new(record.disk).map_err(|_| FleetCatalogError::Corrupt("disk"))?,
            physical_host: IncarnationId::new(record.physical_host)
                .map_err(|_| FleetCatalogError::Corrupt("physical host"))?,
            cluster: ClusterId::new(record.cluster)
                .map_err(|_| FleetCatalogError::Corrupt("cluster"))?,
            storage_instance: record
                .storage_instance
                .map(EngineInstanceId::new)
                .transpose()
                .map_err(|_| FleetCatalogError::Corrupt("storage instance"))?,
            catalog: self.clone(),
            record: Arc::new(record),
            revision: snapshot.revision(),
        })
    }
}
