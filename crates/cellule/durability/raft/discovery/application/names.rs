// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Provisioned names bind the application's namespace and protocol to
//! the capability granted by the catalog. Candidate lists are advisory.
use super::*;
use crate::raft::fleet_catalog::FleetCatalogError;
use cellule_logic::consensus::{NodeId, ProposalId};
use std::{
    collections::BTreeMap,
    num::NonZeroU16,
    sync::atomic::{AtomicUsize, Ordering},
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
    resolver: FleetNamedService,
    last: Option<FleetServiceInstances>,
}

impl FleetServiceWatch {
    pub async fn refresh(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<FleetServiceInstances>, Error> {
        let next = self.resolver.snapshot(timeout).await?;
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

/// One authorized named dependency. Clones share the assignment budget
/// and candidate cursor. No gossip traffic is required for resolution.
#[derive(Clone)]
pub struct FleetNamedService {
    catalog: FleetCatalog,
    name: FleetServiceName,
    tls: FleetServiceCredentials,
    cursor: Arc<AtomicUsize>,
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
            catalog: catalog.owned_client(catalog.service_domain()),
            name,
            tls,
            cursor: Arc::new(AtomicUsize::new(0)),
            readers: Default::default(),
            slots: Arc::new(Semaphore::new(usize::from(max_dials.get()))),
        }
    }

    pub fn watch(&self) -> FleetServiceWatch {
        FleetServiceWatch {
            resolver: self.clone(),
            last: None,
        }
    }

    async fn snapshot(&self, timeout: Duration) -> Result<FleetServiceInstances, Error> {
        if timeout < Duration::from_millis(1) || timeout > LIMIT {
            return Err(Error::Invalid);
        }
        let domain = self.catalog.service_domain();
        let reader = self.catalog.owned_client(domain.clone());
        let (revision, instances) = domain
            .run(reader.service_candidates(self.name.digest, timeout))
            .await
            .map_err(|_| Error::Authority(FleetCatalogError::Closed))??;
        Ok(FleetServiceInstances {
            revision,
            instances,
        })
    }

    /// Try up to eight distinct candidates within the original deadline.
    /// Only a missing or explicitly unready target permits another attempt.
    pub async fn connect(&self, timeout: Duration) -> Result<FleetServiceConnection, Error> {
        if timeout < Duration::from_millis(1) || timeout > LIMIT {
            return Err(Error::Invalid);
        }
        let _permit = self.slots.try_acquire().map_err(|_| Error::Overloaded)?;
        let domain = self.catalog.service_domain();
        domain
            .run(async {
                let end = asyncrt::mono_ms().saturating_add(timeout.as_millis() as u64);
                asyncrt::timeout_at(end, async {
                    let view = self.snapshot(timeout).await?;
                    let count = view.instances.len();
                    if count == 0 {
                        return Err(Error::NotFound);
                    }
                    let first = self.cursor.fetch_add(1, Ordering::Relaxed) % count;
                    for (&id, &boot) in view.instances.iter().cycle().skip(first).take(count.min(8))
                    {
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
                            if readers.len() >= 1024 {
                                readers
                                    .retain(|(id, boot), _| view.instances.get(id) == Some(boot));
                            }
                            readers.entry((id, boot)).or_default().clone()
                        });
                        match resolver
                            .connect_boot(Duration::from_millis(remaining), Some(boot))
                            .await
                        {
                            Err(Error::NotFound | Error::NotReady) => continue,
                            result => return result,
                        }
                    }
                    Err(Error::NotReady)
                })
                .await
                .map_err(|_| Error::Deadline)?
            })
            .await
            .map_err(|_| Error::Authority(FleetCatalogError::Closed))?
    }
}
