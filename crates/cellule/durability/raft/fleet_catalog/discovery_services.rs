// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A provisioned service can exchange discovery packets without becoming a
//! storage host. No service record is ever converted to a host authorization.
use super::{resources::Authority, *};
use crate::raft::discovery::{Advertisement, RaftFocaOptions};
use cellule_logic::consensus::{NodeId, ProcessGeneration, ProposalId};
use serde::Deserialize;
use std::{
    collections::{BTreeMap, VecDeque},
    net::SocketAddr,
    num::NonZeroU64,
};
use tokio::sync::OnceCell;

const PREFIX: &str = "discovery-service/";
const SERVICE: u8 = 194;
const PARTITION: u8 = 195;
const PARTITION_LIMIT: usize = 512;

pub(super) fn reserved(change: &FleetChange) -> bool {
    change.table == FleetTable::Operations && change.key.starts_with(PREFIX)
}

/// A trusted provisioner binds the service address to a reserved identity.
/// On replacement supply the exact prior publication ID and a fresh TLS leaf.
#[derive(Clone, Debug)]
pub struct FleetServiceRegistration {
    pub reservation: FleetNodeReservation,
    pub process: ProcessGeneration,
    pub address: SocketAddr,
    pub replaces: Option<ProposalId>,
}

/// Authority at one catalog revision. Authenticate the application protocol
/// and process before use. The fingerprint covers the gossip listener only.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetServiceEndpoint {
    pub catalog: [u8; 32],
    pub revision: u64,
    pub partition: u16,
    pub node: NodeId,
    pub boot: ProposalId,
    pub process: ProcessGeneration,
    pub address: SocketAddr,
    pub server_name: String,
    pub capability_digest: [u8; 32],
    pub discovery_certificate: [u8; 32],
    /// Independent application TLS leaf for verified, single-use connections.
    pub application_certificate: Option<[u8; 32]>,
    pub(crate) batch: Option<service_batches::Grant>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Partition {
    root: [u8; 32],
    size: u16,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Binding {
    node: [u8; 16],
    reservation: [u8; 16],
    pub(crate) boot: [u8; 16],
    pub(crate) process: [u8; 16],
    pub(crate) epoch: u64,
    pub(crate) generation: NonZeroU64,
    pub(crate) server_name: String,
    capability_digest: [u8; 32],
    address: SocketAddr,
    pub(crate) ad: Advertisement,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(crate) application_certificate: Option<[u8; 32]>,
    #[serde(skip_serializing_if = "Option::is_none")]
    batch: Option<service_batches::Grant>,
}

fn valid_address(address: SocketAddr) -> bool {
    address.port() != 0 && !address.ip().is_unspecified() && !address.ip().is_multicast()
}

impl Binding {
    fn read(bytes: &[u8], key: &str, revision: u64) -> Result<(NodeId, Self)> {
        let value: Self = decode(SERVICE, bytes, 4096)?;
        let bad = || FleetCatalogError::Corrupt("service publication");
        let id = NodeId::new(value.node).map_err(|_| bad())?;
        if hex::encode(value.node) != key
            || value.reservation == [0; 16]
            || ProposalId::new(value.boot).is_err()
            || ProcessGeneration::new(value.process).is_err()
            || !(2..=revision).contains(&value.epoch)
            || value.generation.get() - 1 > revision - value.epoch
            || value.capability_digest == [0; 32]
            || value.batch.is_some_and(|grant| !grant.valid(id))
            || !valid_address(value.address)
            || value.address == value.ad.address
            || !value.ad.valid()
            || value
                .application_certificate
                .is_some_and(|pin| pin == [0; 32] || pin == value.ad.certificate)
            || value.server_name.len() > 255
            || rustls::pki_types::ServerName::try_from(value.server_name.as_str()).is_err()
        {
            return Err(bad());
        }
        Ok((id, value))
    }
}

/// The storage safety poll carries only the directory root. The Foca owner
/// projects one partition on its own read budget and keeps unchanged pages.
#[derive(Debug, Default)]
pub(crate) struct ServicePartition {
    pub(super) root: Option<[u8; 32]>,
    // A base storage cut has no projection, even when the requested
    // partition happens to be zero.
    partition: Option<u16>,
    pub(crate) entries: BTreeMap<NodeId, Binding>,
}

// A changed catalog head can wake many listeners at once. Share only the
// immutable directory lookup and the fully validated projection. Both are
// scoped to an exact verified head, including issuer, node and denial roots.
// Each caller supplies its own deadline. Cancellation or failure leaves the
// cell uninitialized so a remaining caller can perform the read.
struct Projection {
    owner: DomainToken,
    digest: [u8; 32],
    partition: u16,
    shard: OnceCell<Option<Partition>>,
    verified: OnceCell<Arc<ServicePartition>>,
}

#[derive(Default)]
pub(super) struct Projections(parking_lot::Mutex<VecDeque<Arc<Projection>>>);

impl Projections {
    fn entry(&self, owner: &DomainToken, digest: [u8; 32], partition: u16) -> Arc<Projection> {
        let mut slots = self.0.lock();
        if let Some(slot) = slots.iter().find(|slot| {
            slot.digest == digest && slot.partition == partition && slot.owner.same_owner(owner)
        }) {
            return slot.clone();
        }
        // Limit retained data even when old revisions still have live readers.
        if slots.len() == 32 {
            slots.pop_front();
        }
        let slot = Arc::new(Projection {
            owner: owner.clone(),
            digest,
            partition,
            shard: OnceCell::new(),
            verified: OnceCell::new(),
        });
        slots.push_back(slot.clone());
        slot
    }
}

impl FleetTrustSnapshot {
    pub(crate) fn has_services(&self) -> bool {
        self.service_root.is_some()
    }

    pub(crate) fn partition_of(&self, node: NodeId) -> u16 {
        discovery_index::partition(self.discovery_partitions, node)
    }
}

impl FleetSnapshot {
    /// Published bindings, including unreachable or subsequently revoked boots.
    pub fn discovery_service_count(&self) -> u32 {
        self.head.service_count
    }
}

impl FleetCatalog {
    pub(crate) fn service_domain(&self) -> DomainToken {
        self.inner.domain.clone()
    }

    async fn service_partition(
        &self,
        directory: Option<[u8; 32]>,
        p: u16,
    ) -> Result<Option<Partition>> {
        let Some(directory) = directory else {
            return Ok(None);
        };
        let Some(bytes) = self.inner.lookup(Some(directory), &p.to_string()).await? else {
            return Ok(None);
        };
        let shard: Partition = decode(PARTITION, &bytes, 4096)?;
        if shard.root == [0; 32] || !(1..=PARTITION_LIMIT).contains(&usize::from(shard.size)) {
            return Err(FleetCatalogError::Corrupt("service partition"));
        }
        Ok(Some(shard))
    }

    // Validate every publication before capturing the mixed-role barrier.
    // No remote-count estimate or local gossip sample can replace this walk.
    pub(super) async fn validate_service_issuers(
        &self,
        cut: &FleetSnapshot,
        policy: &trust_rollout::Rollout,
    ) -> Result<()> {
        let mut total = 0u32;
        let mut cursor = None;
        loop {
            let page = self
                .inner
                .scan(cut.head.services, cursor.as_ref(), 64)
                .await?;
            for entry in page.entries {
                let index: u16 = entry
                    .key
                    .parse()
                    .map_err(|_| FleetCatalogError::Corrupt("service partition key"))?;
                if index >= cut.discovery_partitions().get() || index.to_string() != entry.key {
                    return Err(FleetCatalogError::Conflict);
                }
                let part: Partition = decode(PARTITION, &entry.value, 4096)?;
                let mut after = None;
                let mut count = 0usize;
                loop {
                    let rows = self.inner.scan(Some(part.root), after.as_ref(), 64).await?;
                    for item in rows.entries {
                        let (id, row) = Binding::read(&item.value, &item.key, cut.revision())?;
                        if cut.discovery_partition(id) != index
                            || policy.stage(row.ad)? != TrustStage::Original
                            || count >= PARTITION_LIMIT
                        {
                            return Err(FleetCatalogError::Conflict);
                        }
                        count += 1;
                    }
                    after = rows.next;
                    if after.is_none() {
                        break;
                    }
                }
                if count == 0 || count != usize::from(part.size) {
                    return Err(FleetCatalogError::Conflict);
                }
                total = total
                    .checked_add(count as u32)
                    .ok_or(FleetCatalogError::Limit)?;
            }
            cursor = page.next;
            if cursor.is_none() {
                break;
            }
        }
        if total != cut.discovery_service_count() {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(())
    }

    pub(super) async fn service_at(
        &self,
        cut: &FleetSnapshot,
        id: NodeId,
    ) -> Result<Option<Binding>> {
        let Some(shard) = self
            .service_partition(cut.head.services, cut.discovery_partition(id))
            .await?
        else {
            return Ok(None);
        };
        let key = hex::encode(id.bytes());
        self.inner
            .lookup(Some(shard.root), &key)
            .await?
            .map(|v| Binding::read(&v, &key, cut.revision()).map(|(_, row)| row))
            .transpose()
    }

    /// Read the current head and the requested service by key, even when no
    /// gossip listener is running. A revoked binding is unavailable. Publication
    /// metadata survives a crash. Use service_status to also check liveness.
    pub async fn resolve_service(
        &self,
        id: NodeId,
        timeout: Duration,
    ) -> Result<Option<FleetServiceEndpoint>> {
        self.run(timeout, self.service_endpoint(id)).await
    }

    pub(super) async fn service_endpoint(
        &self,
        id: NodeId,
    ) -> Result<Option<FleetServiceEndpoint>> {
        let cut = self.inner.current().await?;
        self.endpoint_at(&cut, id).await
    }

    pub(super) async fn endpoint_at(
        &self,
        cut: &FleetSnapshot,
        id: NodeId,
    ) -> Result<Option<FleetServiceEndpoint>> {
        let Some(row) = self.service_at(cut, id).await? else {
            return Ok(None);
        };
        cut.require_discovery_issuer(row.ad)?;
        if !self
            .allows_service_leaves(
                cut.head.discovery_denials,
                row.ad.certificate,
                row.application_certificate,
            )
            .await?
        {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(Some(FleetServiceEndpoint {
            catalog: self.catalog_id()?,
            revision: cut.revision(),
            partition: cut.discovery_partition(id),
            node: id,
            boot: ProposalId::new(row.boot)
                .map_err(|_| FleetCatalogError::Corrupt("service boot"))?,
            process: ProcessGeneration::new(row.process)
                .map_err(|_| FleetCatalogError::Corrupt("service process"))?,
            address: row.address,
            server_name: row.server_name,
            capability_digest: row.capability_digest,
            discovery_certificate: row.ad.certificate,
            application_certificate: row.application_certificate,
            batch: row.batch,
        }))
    }

    pub(crate) async fn project_services(
        &self,
        local: NodeId,
        cut: &mut FleetTrustSnapshot,
        old: Option<&FleetTrustSnapshot>,
        timeout: Duration,
    ) -> Result<()> {
        if cut.service_root.is_none() {
            return Ok(());
        }
        if self.catalog_id()? != cut.catalog() {
            return Err(FleetCatalogError::Conflict);
        }
        let partition = cut.partition_of(local);
        let prior = old.filter(|o| {
            o.services.partition == Some(partition)
                && o.catalog() == cut.catalog()
                && o.discovery_partitions == cut.discovery_partitions
        });
        if let Some(prior) = prior.filter(|o| o.service_root == cut.service_root) {
            cut.services = prior.services.clone();
            return Ok(());
        }
        cut.services = self
            .run(timeout, async {
                let projection = self.inner.heartbeat_io.projections.entry(
                    &self.inner.domain,
                    cut.root_digest,
                    partition,
                );
                let Some(shard) = projection
                    .shard
                    .get_or_try_init(|| self.service_partition(cut.service_root, partition))
                    .await?
                else {
                    return Ok(Arc::new(ServicePartition {
                        partition: Some(partition),
                        ..Default::default()
                    }));
                };
                if let Some(prior) = prior.filter(|o| o.services.root == Some(shard.root)) {
                    if prior.services.entries.len() != usize::from(shard.size) {
                        return Err(FleetCatalogError::Corrupt("service partition count"));
                    }
                    return Ok(prior.services.clone());
                }
                projection
                    .verified
                    .get_or_try_init(|| self.load_service_partition(cut, partition, shard))
                    .await
                    .cloned()
            })
            .await?;
        Ok(())
    }

    async fn load_service_partition(
        &self,
        cut: &FleetTrustSnapshot,
        partition: u16,
        shard: &Partition,
    ) -> Result<Arc<ServicePartition>> {
        let mut entries = BTreeMap::new();
        let root = Some(shard.root);
        let mut cursor = None;
        loop {
            let page = self.inner.scan(root, cursor.as_ref(), 64).await?;
            for entry in page.entries {
                let (id, row) = Binding::read(&entry.value, &entry.key, cut.revision())?;
                if let Some(policy) = &cut.rollout {
                    policy.stage(row.ad)?;
                } else if row.ad.bundle != row.ad.verified_by {
                    return Err(FleetCatalogError::Conflict);
                }
                if entries.len() >= usize::from(shard.size)
                    || cut.partition_of(id) != partition
                    || cut.node(id).is_some()
                    || entries.insert(id, row).is_some()
                {
                    return Err(FleetCatalogError::Corrupt("service partition assignment"));
                }
            }
            cursor = page.next;
            if cursor.is_none() {
                break;
            }
        }
        if entries.len() != usize::from(shard.size) || entries.len() > cut.service_count as usize {
            return Err(FleetCatalogError::Corrupt("service partition size"));
        }
        Ok(Arc::new(ServicePartition {
            partition: Some(partition),
            root,
            entries,
        }))
    }

    /// The request ID becomes the service boot ID. Start the listener only
    /// after this CAS succeeds. Reconcile an unknown reply with the same inputs.
    pub async fn publish_discovery_service(
        &self,
        cut: &FleetSnapshot,
        request: &FleetRequestIdentity,
        service: &FleetServiceRegistration,
        options: &RaftFocaOptions,
        timeout: Duration,
    ) -> Result<FleetCommit> {
        self.submit_service(
            cut,
            Self::service_publication(request, service, options, None, None)?,
            Some((options, service.reservation.spec.server_name.clone())),
            timeout,
        )
        .await
    }

    pub(super) fn service_publication(
        request: &FleetRequestIdentity,
        service: &FleetServiceRegistration,
        options: &RaftFocaOptions,
        application_certificate: Option<[u8; 32]>,
        batch: Option<service_batches::Grant>,
    ) -> Result<FleetMutation> {
        let spec = &service.reservation.spec;
        if spec.server_name.len() > 255
            || !valid_address(service.address)
            || service.address == options.advertise.address
        {
            return Err(FleetCatalogError::Invalid("service endpoint"));
        }
        let row = Binding {
            node: spec.node.bytes(),
            reservation: service.reservation.id,
            boot: request.id,
            process: service.process.bytes(),
            generation: NonZeroU64::MIN,
            epoch: request
                .expected_revision
                .checked_add(1)
                .ok_or(FleetCatalogError::Limit)?,
            server_name: spec.server_name.clone(),
            capability_digest: spec.capability_digest,
            address: service.address,
            ad: options.advertise,
            application_certificate,
            batch,
        };
        let change = service_change(
            spec.node,
            service.replaces,
            Some(encode(SERVICE, &row, 4096)?),
        );
        service_mutation(request, change)
    }

    // A cancelled publication may still be in flight. Advance exactly its
    // expected head without touching the predecessor, pins or service table.
    pub(super) async fn fence_service_publication(
        &self,
        cut: &FleetSnapshot,
        request: &FleetRequestIdentity,
        digest: [u8; 32],
        timeout: Duration,
    ) -> Result<FleetCommit> {
        let key = hash(&[b"service-fence-1".as_slice(), &self.catalog_id()?, &digest].concat());
        let fence = FleetRequestIdentity {
            id: key[..16].try_into().map_err(|_| FleetCatalogError::Limit)?,
            ..request.clone()
        };
        let change = FleetChange {
            table: FleetTable::Operations,
            key: format!("{PREFIX}fence/{}", hex::encode(request.id)),
            value: None,
        };
        self.submit_service(cut, service_mutation(&fence, change)?, None, timeout)
            .await
    }

    /// Remove only the named boot. This keeps the underlying reservation.
    pub async fn withdraw_discovery_service(
        &self,
        cut: &FleetSnapshot,
        request: &FleetRequestIdentity,
        node: NodeId,
        boot: ProposalId,
        timeout: Duration,
    ) -> Result<FleetCommit> {
        self.submit_service(
            cut,
            service_mutation(request, service_change(node, Some(boot), None))?,
            None,
            timeout,
        )
        .await
    }

    pub(super) async fn submit_service(
        &self,
        cut: &FleetSnapshot,
        mutation: FleetMutation,
        proof: Option<(&RaftFocaOptions, String)>,
        timeout: Duration,
    ) -> Result<FleetCommit> {
        self.check_snapshot(cut)?;
        self.run(timeout, async {
            if let Some((options, name)) = proof {
                let digest = hash(&encode(REQUEST_KIND, &mutation, REQUEST_LIMIT)?);
                if self
                    .inner
                    .committed(&cut.head, &hex::encode(mutation.id), digest)
                    .await?
                    .is_none()
                {
                    options.preflight(name).await.map_err(|_| {
                        FleetCatalogError::Invalid("service discovery TLS identity")
                    })?;
                }
            }
            Box::pin(self.commit_with_disruption(
                cut,
                &mutation,
                None,
                Authority::DiscoveryService,
                || Ok(()),
            ))
            .await
        })
        .await
    }

    // Only a listener holding the private key for the exact published leaf
    // may advance its generation. The caller retains the base cut across
    // uncertain results so the journal identity and payload remain identical.
    pub(crate) async fn renew_service(
        &self,
        base: &FleetTrustSnapshot,
        node: NodeId,
        tls: &RaftFocaOptions,
        stopped: impl Fn() -> bool,
        timeout: Duration,
    ) -> Result<u64> {
        let mut row = base
            .services
            .entries
            .get(&node)
            .cloned()
            .ok_or(FleetCatalogError::Conflict)?;
        if self.catalog_id()? != base.catalog()
            || row.ad != tls.advertise
            || base.revoked(row.ad.certificate)
            || base.disruption_held
        {
            return Err(FleetCatalogError::Conflict);
        }
        row.generation = row
            .generation
            .checked_add(1)
            .ok_or(FleetCatalogError::Limit)?;
        let bytes = encode(SERVICE, &row, 4096)?;
        let digest = hash(&[base.root_digest.as_slice(), bytes.as_slice()].concat());
        let boot =
            ProposalId::new(row.boot).map_err(|_| FleetCatalogError::Corrupt("service boot"))?;
        let mutation = FleetMutation {
            id: digest[..16]
                .try_into()
                .map_err(|_| FleetCatalogError::Limit)?,
            operation: row.boot,
            principal: "service-foca".into(),
            expected_revision: base.revision(),
            changes: vec![service_change(node, Some(boot), Some(bytes))],
        };
        mutation.validate()?;
        let renewal = self.run(timeout, async {
            let cut = self.inner.current().await?;
            if cut.revision() == base.revision() {
                if hash(&encode(HEAD_KIND, &cut.head, ROOT_LIMIT)?) != base.root_digest {
                    return Err(FleetCatalogError::Conflict);
                }
                tls.preflight(row.server_name)
                    .await
                    .map_err(|_| FleetCatalogError::Invalid("service renewal identity"))?;
            }
            let commit = Box::pin(self.commit_with_disruption(
                &cut,
                &mutation,
                None,
                Authority::ServiceRenewal,
                || {
                    if stopped() {
                        Err(FleetCatalogError::Conflict)
                    } else {
                        Ok(())
                    }
                },
            ))
            .await?;
            Ok(commit.applied_revision)
        });
        crate::bucket::CatalogPurpose::DiscoveryRenewal
            .during(renewal)
            .await
    }

    pub(super) async fn apply_service_change(
        &self,
        cut: &FleetSnapshot,
        next: &mut Head,
        mutation: &FleetMutation,
        authority: Authority,
    ) -> Result<()> {
        if !matches!(
            authority,
            Authority::DiscoveryService | Authority::ServiceRenewal
        ) {
            return if mutation.changes.iter().any(reserved) {
                Err(FleetCatalogError::Invalid("reserved service key"))
            } else {
                Ok(())
            };
        }
        let invalid = || FleetCatalogError::Invalid("discovery service command");
        let [change] = mutation.changes.as_slice() else {
            return Err(invalid());
        };
        if !reserved(change) {
            return Err(invalid());
        }
        let (key, prior) = change
            .key
            .strip_prefix(PREFIX)
            .and_then(|s| s.split_once('/'))
            .ok_or_else(invalid)?;
        let mut bytes = [0; 16];
        if key == "fence" && authority == Authority::DiscoveryService && change.value.is_none() {
            hex::decode_to_slice(prior, &mut bytes).map_err(|_| invalid())?;
            ProposalId::new(bytes).map_err(|_| invalid())?;
            return Ok(());
        }
        hex::decode_to_slice(key, &mut bytes).map_err(|_| invalid())?;
        let id = NodeId::new(bytes).map_err(|_| invalid())?;
        let partition = cut.discovery_partition(id);
        let shard = self.service_partition(cut.head.services, partition).await?;
        let root = shard.as_ref().map(|s| s.root);
        let mut size = shard.map_or(0, |s| s.size);
        let old = self
            .inner
            .lookup(root, key)
            .await?
            .map(|bytes| Binding::read(&bytes, key, cut.revision()).map(|(_, v)| v))
            .transpose()?;
        if hex::encode(old.as_ref().map_or([0; 16], |v| v.boot)) != prior {
            return Err(FleetCatalogError::Conflict);
        }
        if authority == Authority::ServiceRenewal {
            let value = change.value.as_deref().ok_or_else(invalid)?;
            let mut expected = old.ok_or(FleetCatalogError::Conflict)?;
            expected.generation = expected
                .generation
                .checked_add(1)
                .ok_or(FleetCatalogError::Limit)?;
            let revision = cut
                .revision()
                .checked_add(1)
                .ok_or(FleetCatalogError::Limit)?;
            let (_, row) = Binding::read(value, key, revision)?;
            if row != expected || cut.disruption_held() || row.boot != mutation.operation {
                return Err(FleetCatalogError::Conflict);
            }
            cut.require_discovery_boot(Some(row.ad)).await?;
        } else if let Some(value) = &change.value {
            let revision = cut
                .revision()
                .checked_add(1)
                .ok_or(FleetCatalogError::Limit)?;
            let (_, row) = Binding::read(value, key, revision)?;
            let reservation = self
                .reservation_at(cut, id)
                .await?
                .ok_or(FleetCatalogError::Conflict)?;
            if row.reservation != reservation.id
                || row.server_name != reservation.spec.server_name
                || row.capability_digest != reservation.spec.capability_digest
                || row.boot != mutation.id
                || row.epoch != revision
                || row.generation != NonZeroU64::MIN
            {
                return Err(FleetCatalogError::Conflict);
            }
            cut.require_discovery_boot(Some(row.ad)).await?;
            // Both leaves are permanent, single-boot claims. A service key
            // cannot later impersonate a managed owner or switch TLS roles.
            let owner = [row.node, row.boot].concat();
            if let Some(pin) = row.application_certificate {
                cut.require_allowed_leaf(pin).await?;
            }
            for certificate in
                std::iter::once(row.ad.certificate).chain(row.application_certificate)
            {
                let pin = hex::encode(certificate);
                if self
                    .inner
                    .lookup(next.discovery_pins, &pin)
                    .await?
                    .is_some()
                {
                    return Err(FleetCatalogError::Conflict);
                }
                next.discovery_pins = self
                    .inner
                    .update(next.discovery_pins, &pin, Some(owner.clone()), 0)
                    .await?;
            }
            // A publisher grant or format change needs a new process as
            // well as the fresh boot and single-use certificates above.
            if old.as_ref().is_some_and(|previous| {
                previous.capability_digest != row.capability_digest
                    || (previous.batch != row.batch && previous.process == row.process)
            }) {
                return Err(FleetCatalogError::Conflict);
            }
            self.update_service_stage(cut, next, old.as_ref().map(|r| r.ad), Some(row.ad))
                .await?;
            if row.application_certificate.is_some()
                || old
                    .as_ref()
                    .is_some_and(|prior| prior.application_certificate.is_some())
            {
                self.index_service(
                    next,
                    row.capability_digest,
                    key,
                    row.application_certificate.map(|_| row.boot),
                )
                .await?;
            }
            if old.is_none() {
                if usize::from(size) >= PARTITION_LIMIT {
                    return Err(FleetCatalogError::Limit);
                }
                size += 1;
                next.service_count = next
                    .service_count
                    .checked_add(1)
                    .ok_or(FleetCatalogError::Limit)?;
            }
        } else {
            let prior = old.ok_or(FleetCatalogError::Conflict)?;
            if prior.application_certificate.is_some() {
                self.index_service(next, prior.capability_digest, key, None)
                    .await?;
            }
            size = size
                .checked_sub(1)
                .ok_or(FleetCatalogError::Corrupt("service partition size"))?;
            next.service_count = next
                .service_count
                .checked_sub(1)
                .ok_or(FleetCatalogError::Corrupt("service count"))?;
            self.update_service_stage(cut, next, Some(prior.ad), None)
                .await?;
        }
        let updated = self
            .inner
            .update(root, key, change.value.clone(), 0)
            .await?;
        if updated.is_some() != (size > 0) {
            return Err(FleetCatalogError::Corrupt("service partition size"));
        }
        let pointer = updated
            .map(|root| encode(PARTITION, &Partition { root, size }, 4096))
            .transpose()?;
        next.services = self
            .inner
            .update(next.services, &partition.to_string(), pointer, 0)
            .await?;
        if next.services.is_some() != (next.service_count > 0)
            || u64::from(next.service_count) > next.reservation_count
        {
            return Err(FleetCatalogError::Corrupt("service directory size"));
        }
        Ok(())
    }
}

fn service_change(node: NodeId, prior: Option<ProposalId>, value: Option<Vec<u8>>) -> FleetChange {
    let predecessor = prior.map_or([0; 16], |p| p.bytes());
    FleetChange {
        table: FleetTable::Operations,
        key: format!(
            "{PREFIX}{}/{}",
            hex::encode(node.bytes()),
            hex::encode(predecessor)
        ),
        value,
    }
}

fn service_mutation(request: &FleetRequestIdentity, change: FleetChange) -> Result<FleetMutation> {
    histories::validate_request(request)?;
    let mutation = FleetMutation {
        id: request.id,
        operation: request.operation,
        expected_revision: request.expected_revision,
        principal: request.principal.clone(),
        changes: vec![change],
    };
    mutation.validate()?;
    Ok(mutation)
}

pub(super) fn checked_publication(
    node: NodeId,
    mutation: &FleetMutation,
) -> Result<FleetRequestIdentity> {
    mutation.validate()?;
    let invalid = || FleetCatalogError::Corrupt("service journal publication");
    let [change] = mutation.changes.as_slice() else {
        return Err(invalid());
    };
    let key = hex::encode(node.bytes());
    let prefix = format!("{PREFIX}{key}/");
    let prior = change.key.strip_prefix(&prefix).ok_or_else(invalid)?;
    let mut bytes = [0; 16];
    hex::decode_to_slice(prior, &mut bytes).map_err(|_| invalid())?;
    let epoch = mutation
        .expected_revision
        .checked_add(1)
        .ok_or_else(invalid)?;
    let (_, row) = Binding::read(change.value.as_deref().ok_or_else(invalid)?, &key, epoch)?;
    if change.table != FleetTable::Operations
        || prior != hex::encode(bytes)
        || row.boot != mutation.id
        || row.epoch != epoch
        || row.generation != NonZeroU64::MIN
    {
        return Err(invalid());
    }
    Ok(FleetRequestIdentity {
        id: mutation.id,
        operation: mutation.operation,
        principal: mutation.principal.clone(),
        expected_revision: mutation.expected_revision,
    })
}

impl FleetCatalog {
    // One conditional register per member. Boot changes fence older writers
    // even if a delayed write arrives after a replacement was published.
    fn instance_key(&self, endpoint: &FleetServiceEndpoint, id: &str) -> String {
        self.inner.key(&format!(
            "instances/{}/{}/{}",
            hex::encode(self.inner.incarnation),
            hex::encode(endpoint.node.bytes()),
            hex::encode(id)
        ))
    }

    pub(crate) async fn publish_instance(
        &self,
        endpoint: &FleetServiceEndpoint,
        id: &str,
        record: [u8; 32],
    ) -> Result<()> {
        let key = self.instance_key(endpoint, id);
        let bucket = &self.inner.bucket;
        let previous = bucket
            .get_bounded(&key, 32)
            .await
            .map_err(FleetCatalogError::Storage)?;
        let current = self
            .resolve_service(endpoint.node, Duration::from_secs(3))
            .await?
            .ok_or(FleetCatalogError::Conflict)?;
        if current.boot != endpoint.boot
            || current.process != endpoint.process
            || current.catalog != endpoint.catalog
            || current.capability_digest != endpoint.capability_digest
            || record[..16] != current.boot.bytes()
        {
            return Err(FleetCatalogError::Conflict);
        }
        let token = previous.as_ref().map(|(_, token)| token.as_str());
        let result = bucket.put_cas(&key, record.to_vec(), token).await;
        // Reconcile a lost response only against the exact readiness nonce.
        if bucket
            .get_bounded(&key, 32)
            .await
            .map_err(FleetCatalogError::Storage)?
            .is_some_and(|(bytes, _)| bytes.as_ref() == record)
        {
            return Ok(());
        }
        result.map_err(FleetCatalogError::Storage)?;
        Err(FleetCatalogError::Unconfirmed)
    }

    pub(crate) async fn instance_record(
        &self,
        endpoint: &FleetServiceEndpoint,
        id: &str,
    ) -> Result<Option<[u8; 32]>> {
        let Some((bytes, _)) = self
            .inner
            .bucket
            .get_bounded(&self.instance_key(endpoint, id), 32)
            .await
            .map_err(FleetCatalogError::Storage)?
        else {
            return Ok(None);
        };
        let record: [u8; 32] = bytes
            .as_ref()
            .try_into()
            .map_err(|_| FleetCatalogError::Corrupt("instance readiness"))?;
        Ok((record[..16] == endpoint.boot.bytes() && record[16..] != [0; 16]).then_some(record))
    }
}
