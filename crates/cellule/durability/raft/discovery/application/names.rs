// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Provisioned names bind the application's namespace and protocol to
//! the capability granted by the catalog. Candidate lists are advisory.
use super::*;
use crate::discovery::routing::{Refusal, Router, ServiceRouting};
use crate::raft::fleet_catalog::{FleetCatalogError, ServiceSelection};
use cellule_logic::consensus::{NodeId, ProposalId};
use futures_util::FutureExt;
use std::{
    collections::BTreeMap,
    num::NonZeroU16,
    sync::atomic::{AtomicU64, Ordering},
};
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
/// and candidate cursor. Standalone resolvers start at independent random
/// positions in the name index, then rotate through the registered boots.
/// No gossip traffic is required for resolution.
#[derive(Clone)]
pub struct FleetNamedService {
    pub(crate) router: Router,
    catalog: FleetCatalog,
    name: FleetServiceName,
    tls: CallerCredentials,
    cursor: Arc<tokio::sync::Mutex<ServiceSelection>>,
    readers: Arc<parking_lot::Mutex<InstanceReaders>>,
    dials: Arc<DialBudget>,
}

struct DialBudget {
    active: Semaphore,
    waiting: Semaphore,
    queued: AtomicU64,
}

type InstanceReaders = BTreeMap<(u64, NodeId, ProposalId), reads::Reads>;

impl FleetNamedService {
    pub fn new(
        catalog: &FleetCatalog,
        name: FleetServiceName,
        tls: FleetServiceCredentials,
        max_dials: NonZeroU16,
    ) -> Self {
        Self::build(catalog, name, CallerCredentials::fixed(tls), max_dials)
    }

    /// Follow the platform's credential updates without recreating the resolver.
    pub fn rotating(
        catalog: &FleetCatalog,
        name: FleetServiceName,
        source: &FleetServiceCredentialSource,
        max_dials: NonZeroU16,
    ) -> Result<Self, Error> {
        Self::from_caller(
            catalog,
            name,
            CallerCredentials::subscribe(source),
            max_dials,
        )
    }

    pub(crate) fn from_caller(
        catalog: &FleetCatalog,
        name: FleetServiceName,
        tls: CallerCredentials,
        max_dials: NonZeroU16,
    ) -> Result<Self, Error> {
        tls.validate(catalog, name)?;
        Ok(Self::build(catalog, name, tls, max_dials))
    }

    fn build(
        catalog: &FleetCatalog,
        name: FleetServiceName,
        tls: CallerCredentials,
        max_dials: NonZeroU16,
    ) -> Self {
        let limit = usize::from(max_dials.get());
        Self {
            router: Default::default(),
            catalog: catalog.owned_client(catalog.service_domain()),
            name,
            tls,
            cursor: Default::default(),
            readers: Default::default(),
            dials: Arc::new(DialBudget {
                active: Semaphore::new(limit),
                waiting: Semaphore::new(limit),
                queued: AtomicU64::new(0),
            }),
        }
    }

    /// Configure this dependency before cloning it for concurrent callers.
    pub fn with_routing(mut self, policy: ServiceRouting) -> Self {
        self.router = Router::new(&policy);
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
            .run(self.tls.checkout(|_, _| async {
                reader
                    .service_candidates(self.name.digest, timeout, partition, prior)
                    .await
                    .map_err(Error::Authority)
            }))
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
    /// Return `Overloaded` immediately when all dial slots are occupied.
    pub async fn connect(&self, timeout: Duration) -> Result<FleetServiceConnection, Error> {
        self.connect_observed(timeout, None, &[]).await
    }

    /// Wait for a dial slot within the same deadline as resolution and TLS.
    /// Clones share a FIFO queue of at most `max_dials` additional waiters.
    /// A full queue returns `Overloaded`. Dropping the future cancels the wait.
    /// Credentials and candidates are selected only after admission.
    pub async fn connect_queued(&self, timeout: Duration) -> Result<FleetServiceConnection, Error> {
        self.dial(timeout, None, &[], true).await
    }

    /// Cumulative entries into the shared dial queue, including waits that
    /// were cancelled or timed out. Immediate admissions and refusals are excluded.
    pub fn queued_dials(&self) -> u64 {
        self.dials.queued.load(Ordering::Relaxed)
    }

    pub(crate) async fn connect_observed(
        &self,
        timeout: Duration,
        observer: Option<&crate::raft::discovery::FleetServiceBoot>,
        excluded: &[(NodeId, ProposalId)],
    ) -> Result<FleetServiceConnection, Error> {
        self.dial(timeout, observer, excluded, false).await
    }

    async fn dial(
        &self,
        timeout: Duration,
        observer: Option<&crate::raft::discovery::FleetServiceBoot>,
        excluded: &[(NodeId, ProposalId)],
        queue: bool,
    ) -> Result<FleetServiceConnection, Error> {
        if timeout < Duration::from_millis(1) || timeout > LIMIT {
            return Err(Error::Invalid);
        }
        let domain = self.catalog.service_domain();
        domain
            .run(async {
                let end = asyncrt::mono_ms().saturating_add(timeout.as_millis() as u64);
                asyncrt::timeout_at(end, async {
                    let overloaded = || {
                        self.router.reject();
                        Error::Overloaded
                    };
                    let _permit = match self.dials.active.try_acquire() {
                        Ok(permit) => permit,
                        Err(_) if queue => {
                            let _ticket =
                                self.dials.waiting.try_acquire().map_err(|_| overloaded())?;
                            self.dials.queued.fetch_add(1, Ordering::Relaxed);
                            self.dials
                                .active
                                .acquire()
                                .await
                                .map_err(|_| overloaded())?
                        }
                        Err(_) => return Err(overloaded()),
                    };
                    // A late wakeup can deliver both the slot and the timer.
                    if asyncrt::mono_ms() >= end {
                        return Err(Error::Deadline);
                    }
                    self.tls
                        .checkout(|credentials, generation| {
                            // Keep page scans and exact dials behind one Send
                            // boundary for downstream application futures.
                            self.assign(credentials, generation, observer, excluded, end)
                                .boxed()
                        })
                        .await
                })
                .await
                .map_err(|_| Error::Deadline)?
            })
            .await
            .map_err(|_| Error::Authority(FleetCatalogError::Closed))?
    }

    async fn assign(
        &self,
        credentials: FleetServiceCredentials,
        generation: u64,
        observer: Option<&crate::raft::discovery::FleetServiceBoot>,
        excluded: &[(NodeId, ProposalId)],
        end: u64,
    ) -> Result<FleetServiceConnection, Error> {
        let remaining = || {
            let ms = end.saturating_sub(asyncrt::mono_ms());
            if ms == 0 {
                return Err(Error::Deadline);
            }
            Ok(Duration::from_millis(ms))
        };
        let mut hint = crate::bucket::CatalogPurpose::ClientResolve
            .during(async {
                let mut cursor = self.cursor.lock().await;
                let hint = cursor
                    .hint(&self.catalog, generation, remaining()?)
                    .await
                    .map_err(Error::from)?;
                if hint.is_some() {
                    return Ok::<_, Error>(hint);
                }
                cursor
                    .relay_hint(
                        &self.catalog,
                        self.name.digest,
                        observer.map(|b| b.node),
                        generation,
                    )
                    .await
                    .map_err(Error::from)
            })
            .await?;
        // The first exact read validates the entire candidate page. A changed
        // root or a vanished first node costs one fresh selection before TLS.
        // After that point only the original eight candidates are eligible.
        'select: loop {
            let (mut index, mut candidates) = match hint.take() {
                Some((index, candidates)) => (Some(index), candidates),
                None => {
                    // The resolver semaphore bounds concurrent assignments.
                    // Give each admitted lookup a turn independent of a stalled
                    // pin read. The cursor serializes only page advancement.
                    let reader = self.catalog.owned_client(self.catalog.service_domain());
                    let candidates = crate::bucket::CatalogPurpose::ClientResolve
                        .during(reader.select_service_candidates(
                            self.name.digest,
                            &self.cursor,
                            observer.map(|b| b.node),
                            generation,
                            remaining()?,
                        ))
                        .await?;
                    (None, candidates)
                }
            };
            if candidates.is_empty() {
                return Err(Error::NotFound);
            }
            // Keep the rotating first choice for ties. Group retries must
            // exclude attempted boots even when the page came from a relay.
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
                let mut permit = match self.router.admit(route_key(id, boot), asyncrt::mono_ms()) {
                    Ok(permit) => permit,
                    Err(Refusal::Busy) => {
                        busy = true;
                        continue;
                    }
                    Err(Refusal::Open) => continue,
                };
                let mut resolver = FleetServiceResolver::new(
                    &self.catalog,
                    id,
                    self.name.protocol,
                    self.name.digest,
                    credentials.clone(),
                    NonZeroU16::MIN,
                )?;
                resolver.reads = Some({
                    let mut readers = self.readers.lock();
                    let key = (generation, id, boot);
                    if readers.len() >= 1024 && !readers.contains_key(&key) {
                        readers.pop_first();
                    }
                    readers.entry(key).or_default().clone()
                });
                match resolver
                    .connect_boot(remaining()?, Some(boot), index.take())
                    .await
                {
                    Ok(Some(mut connection)) => {
                        permit.verified();
                        connection.assignment = Some(permit);
                        return Ok(connection);
                    }
                    Ok(None) => continue 'select,
                    Err(Error::NotFound | Error::NotReady) => permit.failed(asyncrt::mono_ms()),
                    Err(error @ (Error::Transport(_) | Error::Deadline)) => {
                        permit.failed(asyncrt::mono_ms());
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                }
            }
            // A page with only excluded, busy or isolated boots may have
            // missed a new registration. Refresh once without opening TLS.
            if index.is_some() {
                continue 'select;
            }
            return Err(if busy {
                Error::Overloaded
            } else {
                Error::NotReady
            });
        }
    }
}
