// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A single managed boot can serve a fixed, provisioner-approved set of
//! typed instances. The catalog grants the whole set. Each readiness record
//! is independent and can only restrict an authenticated boot.
use super::*;
use crate::raft::{discovery::FleetServiceBoot, fleet_catalog::FleetServiceEndpoint};
use anyhow::{ensure, Context};
use parking_lot::RwLock;
use rand::RngCore;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    sync::Mutex,
};

type Digest32 = [u8; 32];

const MAX: usize = 64;
const READY: u8 = 1;

/// Exact, order-independent service membership granted to a managed boot.
/// Supply the digest to the reservation and the manifest to its consumers.
#[derive(Clone)]
pub struct ServiceManifest {
    namespace: String,
    entries: BTreeMap<String, Digest32>,
}

impl ServiceManifest {
    pub fn new(namespace: impl Into<String>) -> Self {
        Self {
            namespace: namespace.into(),
            entries: BTreeMap::new(),
        }
    }

    pub fn instance<T: ServiceApi>(mut self, label: &str, id: &str) -> anyhow::Result<Self> {
        ensure!(
            (1..=64).contains(&id.len())
                && id
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-')),
            "invalid instance ID"
        );
        let name = Service::<T>::name(&self.namespace, label)?.capability_digest();
        ensure!(
            self.entries.len() < MAX && self.entries.insert(id.to_owned(), name).is_none(),
            "duplicate or excessive service instance"
        );
        Ok(self)
    }

    pub fn capability_digest(&self) -> Digest32 {
        let mut hash = Sha256::new().chain_update(b"cellule-service-manifest-1");
        for (id, name) in &self.entries {
            hash.update([id.len() as u8]);
            hash.update(id.as_bytes());
            hash.update(name);
        }
        hash.finalize().into()
    }

    pub(super) fn selection<T: ServiceApi>(
        &self,
        catalog: &FleetCatalog,
        namespace: &str,
        label: &str,
    ) -> anyhow::Result<Selection> {
        let name = Service::<T>::name(namespace, label)?.capability_digest();
        let ids: Vec<_> = self
            .entries
            .iter()
            .filter(|(_, item)| **item == name)
            .map(|(id, _)| id.clone())
            .collect();
        ensure!(
            !ids.is_empty(),
            "dependency is absent from the managed service manifest"
        );
        Ok(Selection {
            ids: ids.into(),
            cursor: Default::default(),
            catalog: catalog.owned_client(catalog.service_domain()),
        })
    }
}

/// Typed routers sharing one journal, boot, heartbeat, TLS listener and
/// Foca participant. A caller still selects a single service contract.
pub struct ServiceGroup {
    pub(super) labels: BTreeMap<String, String>,
    pub(super) manifest: ServiceManifest,
    handlers: BTreeMap<String, Dispatch>,
}

impl ServiceGroup {
    pub fn new(namespace: impl Into<String>) -> Self {
        Self {
            labels: Default::default(),
            manifest: ServiceManifest::new(namespace),
            handlers: BTreeMap::new(),
        }
    }

    pub fn instance<T: ServiceApi>(
        mut self,
        label: &str,
        id: &str,
        router: ServiceRouter<T>,
    ) -> anyhow::Result<Self> {
        self.manifest = self.manifest.instance::<T>(label, id)?;
        self.handlers.insert(id.to_owned(), router.dispatch()?);
        self.labels.insert(id.to_owned(), label.to_owned());
        Ok(self)
    }

    pub fn manifest(&self) -> &ServiceManifest {
        &self.manifest
    }

    #[cfg(not(cellule_internal_tests))]
    pub(super) fn routes(
        self,
        namespace: &str,
    ) -> anyhow::Result<BTreeMap<String, (Digest32, Dispatch)>> {
        ensure!(
            !self.handlers.is_empty() && self.manifest.namespace == namespace,
            "empty group or wrong namespace"
        );
        self.handlers
            .into_iter()
            .map(|(id, handler)| {
                let target = *self
                    .manifest
                    .entries
                    .get(&id)
                    .context("missing instance grant")?;
                Ok((id, (target, handler)))
            })
            .collect()
    }

    pub(super) fn install(
        self,
        catalog: &FleetCatalog,
        namespace: &str,
        capacity: NonZeroU16,
    ) -> anyhow::Result<Arc<Installed>> {
        ensure!(
            !self.handlers.is_empty() && self.manifest.namespace == namespace,
            "empty group or wrong namespace"
        );
        let instances = self
            .handlers
            .into_iter()
            .map(|(id, dispatch)| {
                (
                    id,
                    Instance {
                        dispatch,
                        slots: Semaphore::new(usize::from(capacity.get())),
                        active: Default::default(),
                        turn: Mutex::new(true),
                    },
                )
            })
            .collect();
        Ok(Arc::new(Installed {
            catalog: catalog.owned_client(catalog.service_domain()),
            instances,
            capacity: capacity.get(),
            digest: self.manifest.capability_digest(),
        }))
    }
}

struct Instance {
    dispatch: Dispatch,
    slots: Semaphore,
    active: RwLock<Option<([u8; 32], FleetServiceEndpoint)>>,
    // The desired state survives automatic boot replacement.
    turn: Mutex<bool>,
}

pub(super) struct Installed {
    catalog: FleetCatalog,
    instances: BTreeMap<String, Instance>,
    capacity: u16,
    digest: Digest32,
}

impl Installed {
    pub(super) fn published(&self, id: &str, boot: &FleetServiceBoot) -> bool {
        self.instances.get(id).is_some_and(|member| {
            member.active.read().as_ref().is_some_and(|(_, endpoint)| {
                endpoint.boot == boot.boot && endpoint.process == boot.process
            })
        })
    }

    pub(super) async fn publish(&self, endpoint: FleetServiceEndpoint) -> anyhow::Result<()> {
        ensure!(
            endpoint.capability_digest == self.digest,
            "wrong service manifest"
        );
        for (id, member) in &self.instances {
            let desired = member.turn.lock().await;
            self.commit(member, id, &endpoint, *desired).await?;
        }
        Ok(())
    }

    pub(super) async fn ready(
        &self,
        boot: FleetServiceBoot,
        id: &str,
        ready: bool,
    ) -> anyhow::Result<()> {
        let member = self.instances.get(id).context("unknown service instance")?;
        self.catalog
            .service_domain()
            .run(async {
                asyncrt::timeout(Duration::from_secs(60), async {
                    let mut desired = member.turn.lock().await;
                    let endpoint = self
                        .catalog
                        .resolve_service(boot.node, DEFAULT_TIMEOUT)
                        .await?
                        .context("withdrawn service")?;
                    ensure!(
                        endpoint.boot == boot.boot
                            && endpoint.process == boot.process
                            && endpoint.capability_digest == self.digest,
                        "stale service boot"
                    );
                    *desired = ready;
                    self.commit(member, id, &endpoint, ready).await?;
                    if !ready {
                        let _drain = member.slots.acquire_many(u32::from(self.capacity)).await?;
                    }
                    Ok::<_, anyhow::Error>(())
                })
                .await?
            })
            .await?
    }

    async fn commit(
        &self,
        member: &Instance,
        id: &str,
        endpoint: &FleetServiceEndpoint,
        ready: bool,
    ) -> anyhow::Result<()> {
        *member.active.write() = None;
        let mut record = [0; 32];
        record[..16].copy_from_slice(&endpoint.boot.bytes());
        if ready {
            asyncrt::rng("managed-service-instance").fill_bytes(&mut record[16..]);
        }
        self.catalog.publish_instance(endpoint, id, record).await?;
        if ready {
            *member.active.write() = Some((record, endpoint.clone()));
        }
        Ok(())
    }

    pub(super) fn dispatch(self: &Arc<Self>) -> Dispatch {
        let group = self.clone();
        Arc::new(move |mut stream, dependencies, admission| {
            let group = group.clone();
            Box::pin(async move {
                let len = usize::from(stream.read_u8().await?);
                ensure!((1..=64).contains(&len), "invalid service instance");
                let mut id = [0; 64];
                stream.read_exact(&mut id[..len]).await?;
                let id = std::str::from_utf8(&id[..len])?;
                let member = group
                    .instances
                    .get(id)
                    .context("unknown service instance")?;
                let mut record = [0; 32];
                stream.read_exact(&mut record).await?;
                let _permit = member.slots.try_acquire()?;
                let active = || {
                    member
                        .active
                        .read()
                        .as_ref()
                        .filter(|(nonce, _)| *nonce == record)
                        .map(|(_, endpoint)| endpoint.clone())
                        .context("inactive service instance")
                };
                let endpoint = active()?;
                stream.write_u8(READY).await?;
                stream.flush().await?;
                let confirm = async {
                    admission.await?;
                    ensure!(
                        group.catalog.instance_record(&endpoint, id).await? == Some(record),
                        "superseded service instance"
                    );
                    let status = group
                        .catalog
                        .service_status(endpoint.node, DEFAULT_TIMEOUT)
                        .await?
                        .context("withdrawn service boot")?;
                    ensure!(
                        status.endpoint.boot == endpoint.boot
                            && status.endpoint.process == endpoint.process
                            && status.live_deadline().is_some(),
                        "expired service boot"
                    );
                    active()?;
                    Ok(())
                };
                (member.dispatch)(stream, dependencies, Box::pin(confirm)).await
            })
        })
    }
}

#[derive(Clone)]
pub(super) struct Selection {
    catalog: FleetCatalog,
    ids: Arc<[String]>,
    cursor: Arc<AtomicUsize>,
}

impl Selection {
    pub(super) async fn connect(
        &self,
        resolver: &FleetNamedService,
        observer: Option<&FleetServiceBoot>,
        timeout: Duration,
    ) -> Result<FleetServiceConnection, FleetServiceDialError> {
        use FleetServiceDialError as Error;
        self.catalog
            .service_domain()
            .run(async {
                asyncrt::timeout(timeout, async {
                    let start = self.cursor.fetch_add(1, Ordering::Relaxed);
                    let mut tried = Vec::new();
                    for _ in 0..8 {
                        let mut connection =
                            Box::pin(resolver.connect_observed(timeout, observer, &tried)).await?;
                        tried.push((connection.endpoint.node, connection.endpoint.boot));
                        for offset in 0..self.ids.len() {
                            let id = &self.ids[start.wrapping_add(offset) % self.ids.len()];
                            let Some(record) = self
                                .catalog
                                .instance_record(&connection.endpoint, id)
                                .await?
                            else {
                                continue;
                            };
                            let stream = &mut connection.stream;
                            stream.write_u8(id.len() as u8).await?;
                            stream.write_all(id.as_bytes()).await?;
                            stream.write_all(&record).await?;
                            stream.flush().await?;
                            if stream.read_u8().await? != READY {
                                return Err(Error::NotReady);
                            }
                            let status = self
                                .catalog
                                .service_status(connection.endpoint.node, timeout)
                                .await?
                                .ok_or(Error::Superseded)?;
                            if status.endpoint.boot != connection.endpoint.boot
                                || status.endpoint.process != connection.endpoint.process
                                || status.live_deadline().is_none()
                            {
                                return Err(Error::Superseded);
                            }
                            return Ok(connection);
                        }
                    }
                    Err(Error::NotReady)
                })
                .await
                .map_err(|_| Error::Deadline)?
            })
            .await
            .map_err(|_| Error::Unauthorized)?
    }
}

impl Selection {
    pub(super) async fn snapshot(
        &self,
        boots: crate::sdk::FleetServiceInstances,
        timeout: Duration,
    ) -> Result<ServiceInstanceSnapshot, FleetServiceDialError> {
        use FleetServiceDialError as Error;
        if boots.instances.len().saturating_mul(self.ids.len()) > 1024 {
            return Err(Error::Authority(
                crate::raft::fleet_catalog::FleetCatalogError::Limit,
            ));
        }
        let mut snapshot = ServiceInstanceSnapshot::new();
        for (node, boot) in boots.instances {
            let current = self
                .catalog
                .service_status(node, timeout)
                .await?
                .ok_or(Error::Superseded)?;
            if current.endpoint.boot != boot {
                return Err(Error::Superseded);
            }
            if current.live_deadline().is_none() {
                continue;
            }
            for id in self.ids.iter() {
                if let Some(record) = self.catalog.instance_record(&current.endpoint, id).await? {
                    snapshot.insert(
                        (hex::encode(node.bytes()), id.clone()),
                        Sha256::digest(record).into(),
                    );
                }
            }
            if current.live_deadline().is_none() {
                return Err(Error::Expired);
            }
        }
        Ok(snapshot)
    }
}
