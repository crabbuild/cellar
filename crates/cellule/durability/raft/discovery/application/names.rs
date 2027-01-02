// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Provisioned names bind the application's namespace and protocol to
//! the capability granted by the catalog. Candidate lists are advisory.
use super::*;
use crate::discovery::routing::{Refusal, Router, ServiceRouting};
use crate::raft::fleet_catalog::{FleetCatalogError, ServiceSelection};
use cellule_logic::consensus::{NodeId, ProposalId};
use std::{collections::BTreeMap, num::NonZeroU16};
use tokio::sync::Semaphore;

type Error = FleetServiceDialError;

/// A host-provisioned name. Use the derived digest for every reservation
/// serving this namespace, service, protocol and application capability.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct FleetServiceName {
    protocol: NonZeroU16,
    digest: [u8; 32],
}

impl FleetServiceName {
    pub(crate) fn group(digest: [u8; 32]) -> Self {
        Self {
            digest,
            protocol: NonZeroU16::MIN,
        }
    }

    pub fn new(
        namespace: &str,
        service: &str,
        protocol: NonZeroU16,
        capability: [u8; 32],
    ) -> Result<Self, Error> {
        let mut hash = Sha256::new();
        hash.update(b"cellule-service-name-v1");
        for label in [namespace, service] {
            if !(1..=63).contains(&label.len())
                || label.starts_with('-')
                || label.ends_with('-')
                || !label
                    .bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
            {
                return Err(Error::Invalid);
            }
            hash.update([label.len() as u8]);
            hash.update(label.as_bytes());
        }
        if capability == [0; 32] {
            return Err(Error::Invalid);
        }
        hash.update(protocol.get().to_be_bytes());
        hash.update(capability);
        Ok(Self {
            protocol,
            digest: hash.finalize().into(),
        })
    }

    pub fn capability_digest(&self) -> [u8; 32] {
        self.digest
    }
}

/// Complete publication snapshot for one scoped name. Presence does not
/// establish health, permission or readiness. Recheck on each connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetServiceInstances {
    pub revision: u64,
    pub instances: BTreeMap<NodeId, ProposalId>,
}

/// Pull watch with a single bounded snapshot. Skipped changes resynchronize
/// from one current immutable index. Failed reads leave the cursor intact.
pub struct FleetServiceWatch {
    resolver: Option<FleetNamedService>,
    last: Option<FleetServiceInstances>,
    pub(crate) owner:
        Option<tokio::sync::watch::Receiver<Option<crate::raft::discovery::FleetServiceBoot>>>,
}

impl FleetServiceWatch {
    pub(crate) fn unsupported() -> Self {
        Self {
            resolver: None,
            last: None,
            owner: None,
        }
    }

    pub async fn refresh(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<FleetServiceInstances>, Error> {
        let live = || {
            if self
                .owner
                .as_ref()
                .is_some_and(|owner| owner.has_changed().is_err())
            {
                return Err(Error::Unauthorized);
            }
            Ok(())
        };
        live()?;
        let next = self
            .resolver
            .as_ref()
            .ok_or(Error::IncompatibleProtocol)?
            .snapshot(timeout)
            .await?;
        live()?;
        if let Some(last) = &self.last {
            if next.revision < last.revision
                || (next.revision == last.revision && next.instances != last.instances)
            {
                return Err(Error::Superseded);
            }
            if next.instances == last.instances {
                self.last = Some(next);
                return Ok(None);
            }
        }
        self.last = Some(next.clone());
        Ok(Some(next))
    }
}

fn route_key(id: NodeId, boot: ProposalId) -> [u8; 32] {
    let mut key = [0; 32];
    key[..16].copy_from_slice(&id.bytes());
    key[16..].copy_from_slice(&boot.bytes());
    key
}

/// One authorized named dependency. Clones share the assignment budget
/// and candidate cursor. No gossip traffic is required for resolution.
#[derive(Clone)]
pub struct FleetNamedService {
    pub(crate) router: Router,
    catalog: FleetCatalog,
    name: FleetServiceName,
    tls: FleetServiceCredentials,
    cursor: Arc<tokio::sync::Mutex<ServiceSelection>>,
    readers: Arc<parking_lot::Mutex<InstanceReaders>>,
    slots: Arc<Semaphore>,
}

type InstanceReaders = BTreeMap<(NodeId, ProposalId), reads::Reads>;

impl FleetNamedService {
    pub fn new(
        catalog: &FleetCatalog,
        name: FleetServiceName,
        tls: FleetServiceCredentials,
        max_dials: NonZeroU16,
    ) -> Self {
        Self {
            router: Default::default(),
            catalog: catalog.owned_client(catalog.service_domain()),
            name,
            tls,
            cursor: Default::default(),
            readers: Default::default(),
            slots: Arc::new(Semaphore::new(usize::from(max_dials.get()))),
        }
    }

    /// Configure this dependency before cloning it for concurrent callers.
    pub fn with_routing(mut self, policy: ServiceRouting) -> Self {
        self.router = Router::new(&policy);
        self.cursor = Default::default();
        self
    }

    pub fn watch(&self) -> FleetServiceWatch {
        FleetServiceWatch {
            resolver: Some(self.clone()),
            last: None,
            owner: None,
        }
    }

    pub(crate) async fn snapshot(&self, timeout: Duration) -> Result<FleetServiceInstances, Error> {
        self.watch_partition(timeout, (0, 1), &mut None).await
    }

    pub(crate) async fn watch_partition(
        &self,
        timeout: Duration,
        partition: (u16, u16),
        cache: &mut Option<([u8; 32], FleetServiceInstances)>,
    ) -> Result<FleetServiceInstances, Error> {
        if timeout < Duration::from_millis(1) || timeout > LIMIT {
            return Err(Error::Invalid);
        }
        let domain = self.catalog.service_domain();
        let reader = self.catalog.owned_client(domain.clone());
        let prior = cache
            .as_ref()
            .map(|(root, snapshot)| (*root, &snapshot.instances));
        let (revision, root, instances) = domain
            .run(reader.service_candidates(self.name.digest, timeout, partition, prior))
            .await
            .map_err(|_| Error::Authority(FleetCatalogError::Closed))??;
        if cache.as_ref().is_some_and(|(prior, old)| {
            revision < old.revision || (revision == old.revision && prior != &root)
        }) {
            return Err(Error::Superseded);
        }
        let result = FleetServiceInstances {
            revision,
            instances,
        };
        *cache = Some((root, result.clone()));
        Ok(result)
    }

    /// Try up to eight distinct candidates within the original deadline.
    /// Only a missing or explicitly unready target permits another attempt.
    pub async fn connect(&self, timeout: Duration) -> Result<FleetServiceConnection, Error> {
        self.connect_observed(timeout, None, &[]).await
    }

    pub(crate) async fn connect_observed(
        &self,
        timeout: Duration,
        observer: Option<&crate::raft::discovery::FleetServiceBoot>,
        excluded: &[(NodeId, ProposalId)],
    ) -> Result<FleetServiceConnection, Error> {
        if timeout < Duration::from_millis(1) || timeout > LIMIT {
            return Err(Error::Invalid);
        }
        let _permit = self.slots.try_acquire().map_err(|_| {
            self.router.reject();
            Error::Overloaded
        })?;
        let domain = self.catalog.service_domain();
        domain
            .run(async {
                let end = asyncrt::mono_ms().saturating_add(timeout.as_millis() as u64);
                asyncrt::timeout_at(end, async {
                    let mut candidates = self
                        .catalog
                        .select_service_candidates(
                            self.name.digest,
                            &self.cursor,
                            observer.map(|b| b.node),
                            self.router.reuse_candidates(),
                            timeout,
                        )
                        .await?;
                    if candidates.is_empty() {
                        return Err(Error::NotFound);
                    }
                    // Keep rotating order for ties. A grouped service can be
                    // drained on the preferred boot but live on a remote one.
                    if let Some(boot) = observer {
                        boot.monitor.prefer_observed(&mut candidates[1..]);
                    }
                    candidates.retain(|pair| !excluded.contains(pair));
                    candidates.sort_by_cached_key(|&(id, boot)| {
                        self.router
                            .rank(&hex::encode(id.bytes()), route_key(id, boot))
                    });
                    let mut busy = false;
                    for (id, boot) in candidates {
                        let mut permit =
                            match self.router.admit(route_key(id, boot), asyncrt::mono_ms()) {
                                Ok(permit) => permit,
                                Err(Refusal::Busy) => {
                                    busy = true;
                                    continue;
                                }
                                Err(Refusal::Open) => continue,
                            };
                        let remaining = end.saturating_sub(asyncrt::mono_ms());
                        if remaining == 0 {
                            return Err(Error::Deadline);
                        }
                        let mut resolver = FleetServiceResolver::new(
                            &self.catalog,
                            id,
                            self.name.protocol,
                            self.name.digest,
                            self.tls.clone(),
                            NonZeroU16::MIN,
                        )?;
                        // Each exact boot has its own phase queues. The resolver
                        // remains scoped to one name and caller credential.
                        resolver.reads = Some({
                            let mut readers = self.readers.lock();
                            if readers.len() >= 1024 && !readers.contains_key(&(id, boot)) {
                                readers.pop_first();
                            }
                            readers.entry((id, boot)).or_default().clone()
                        });
                        let connected = Box::pin(
                            resolver.connect_boot(Duration::from_millis(remaining), Some(boot)),
                        )
                        .await;
                        if connected.is_err() && self.router.reuse_candidates() {
                            if let Ok(mut cursor) = self.cursor.try_lock() {
                                cursor.invalidate();
                            }
                        }
                        match connected {
                            Ok(mut connection) => {
                                permit.verified();
                                connection.assignment = Some(permit);
                                return Ok(connection);
                            }
                            Err(Error::NotFound | Error::NotReady) => {
                                permit.failed(asyncrt::mono_ms())
                            }
                            Err(error @ (Error::Transport(_) | Error::Deadline)) => {
                                permit.failed(asyncrt::mono_ms());
                                return Err(error);
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    Err(if busy {
                        Error::Overloaded
                    } else {
                        Error::NotReady
                    })
                })
                .await
                .map_err(|_| Error::Deadline)?
            })
            .await
            .map_err(|_| Error::Authority(FleetCatalogError::Closed))?
    }
}
