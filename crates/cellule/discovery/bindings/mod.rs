// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Ordinary Fleet service bindings. The host grants each direction separately.
//! A directory row is only a candidate. The channel proves both processes.
mod authority;
mod body;
mod group;
mod host;
mod wire;
use crate::application::rpc::discovery as rpc;

use crate::{
    actor::AppHandle,
    asyncrt,
    bucket::Bucket,
    ownership_store,
    raft::discovery::{FleetServiceCredentials, FleetServiceName, ServiceIngress},
};
use anyhow::{ensure, Context, Result};
pub(crate) use authority::WatchCache;
use authority::{Endpoint, Process, Row};
pub(crate) use host::Host;
use parking_lot::RwLock;
use std::{
    collections::{BTreeMap, BTreeSet},
    net::SocketAddr,
    num::NonZeroU16,
    sync::{
        atomic::{AtomicBool, AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};
use tokio::sync::Semaphore;
pub use wire::FleetBindingError;

type Pin = [u8; 32];

const ALPN: &[u8] = b"cellule-fleet-worker-1";
pub(crate) const MAX_BODY: usize = 1024 * 1024;
pub(crate) const LIMIT: Duration = Duration::from_secs(5);
const CONCURRENCY: usize = 32;
pub(crate) const PREFIX: &str = "fleet://";

/// Explicit Worker binding destination. The contract digest must identify
/// the compatible application interface agreed by the caller and provider.
#[derive(Clone, Debug)]
pub struct FleetServiceTarget(String);

impl FleetServiceTarget {
    pub fn new(namespace: &str, service: &str, contract: [u8; 32]) -> Result<Self> {
        let name = FleetServiceName::new(namespace, service, NonZeroU16::MIN, contract)?;
        Ok(Self(format!(
            "{PREFIX}{namespace}/{service}/{}",
            hex::encode(name.capability_digest())
        )))
    }

    /// Add the returned declaration to the caller's deployment services.
    pub fn binding(&self, name: impl Into<String>) -> (String, String, Option<String>) {
        (name.into(), self.0.clone(), None)
    }
}

enum Handler {
    Worker(String),
    Protobuf(rpc::Dispatch),
}

struct Export {
    target: FleetServiceTarget,
    handler: Handler,
    callers: WorkloadPeers,
}

/// Host-only grants for one deployment generation. A single application TLS
/// listener serves all exported instances independently of the Foca listener.
pub struct FleetServiceBindings {
    routing: super::routing::ServiceRouting,
    pub(crate) routers: BTreeMap<String, super::routing::Router>,
    split_depth: usize,
    credentials: FleetServiceCredentials,
    listener: Option<(SocketAddr, String)>,
    pub(crate) advertise: Option<std::net::IpAddr>,
    pub(crate) limit: usize,
    pub(crate) drain: Duration,
    pub(crate) policy: Option<WorkloadPolicy>,
    pub(crate) disabled: BTreeSet<String>,
    imports: BTreeMap<String, WorkloadPeers>,
    exports: BTreeMap<String, Export>,
    rpc: BTreeMap<String, (String, Pin)>,
}

/// Platform policy for a single RPC direction. Pin individual leaves or
/// authorize a workload name under a dedicated application CA.
#[derive(Clone)]
pub struct WorkloadPeers(PeerPolicy);

#[derive(Clone)]
enum PeerPolicy {
    Pins(BTreeSet<Pin>),
    Name(String),
}

impl WorkloadPeers {
    /// Match a DNS identity on the authenticated leaf. Use a dedicated
    /// issuer that restricts SANs to that workload and forbids wildcard grants.
    pub fn named(name: impl Into<String>) -> Result<Self> {
        let name = name.into();
        ensure!(
            matches!(
                rustls::pki_types::ServerName::try_from(name.as_str())?,
                rustls::pki_types::ServerName::DnsName(_)
            ),
            "workload requires a DNS identity"
        );
        Ok(Self(PeerPolicy::Name(name)))
    }

    pub fn pinned(values: impl IntoIterator<Item = Pin>) -> Result<Self> {
        let mut pins = BTreeSet::new();
        for (index, pin) in values.into_iter().enumerate() {
            ensure!(index < 256, "excessive service certificate grants");
            pins.insert(pin);
        }
        ensure!(
            !pins.is_empty() && !pins.contains(&[0; 32]),
            "invalid service certificate grants"
        );
        Ok(Self(PeerPolicy::Pins(pins)))
    }

    fn candidate(&self, end: &Endpoint) -> bool {
        match &self.0 {
            PeerPolicy::Pins(pins) => pins.contains(&end.leaf),
            // The TLS connector subsequently verifies this name and the
            // pinned row fingerprint on the same channel as the process proof.
            PeerPolicy::Name(name) => name == &end.name,
        }
    }

    fn verify_caller(&self, session: &rustls::CommonState, leaf: Pin) -> Result<()> {
        match &self.0 {
            PeerPolicy::Pins(pins) => ensure!(pins.contains(&leaf), "ungranted caller leaf"),
            PeerPolicy::Name(name) => {
                let leaf = session
                    .peer_certificates()
                    .and_then(|chain| chain.first())
                    .context("missing caller identity")?;
                let cert = rustls::server::ParsedCertificate::try_from(leaf)?;
                rustls::client::verify_server_name(
                    &cert,
                    &rustls::pki_types::ServerName::try_from(name.as_str())?,
                )?;
            }
        }
        Ok(())
    }
}

impl FleetServiceBindings {
    /// Apply a separate routing budget to each imported service.
    pub fn routing(mut self, policy: super::routing::ServiceRouting) -> Self {
        self.routing = policy;
        self
    }

    pub fn new(credentials: FleetServiceCredentials) -> Self {
        Self {
            credentials,
            routing: Default::default(),
            routers: Default::default(),
            split_depth: authority::MAX_DEPTH,
            listener: None,
            advertise: None,
            limit: CONCURRENCY,
            drain: LIMIT,
            policy: None,
            disabled: Default::default(),
            imports: BTreeMap::new(),
            exports: BTreeMap::new(),
            rpc: BTreeMap::new(),
        }
    }

    #[cfg(not(cellule_internal_tests))]
    pub(crate) async fn preflight(&self) -> Result<()> {
        let (_, name) = self
            .listener
            .as_ref()
            .context("missing workload listener")?;
        let (client, server) = self.credentials.worker_tls(ALPN);
        wire::preflight(&client, &server, name, self.credentials.fingerprint()).await
    }

    /// Bound publication growth per root. Zero refuses splits, while still
    /// following existing branches. Each additional level doubles capacity.
    pub fn split_depth(mut self, maximum: usize) -> Result<Self> {
        ensure!(maximum <= authority::MAX_DEPTH, "invalid Fleet split depth");
        self.split_depth = maximum;
        Ok(self)
    }

    /// Bind a reachable address. Port zero selects an ephemeral port.
    pub fn listen(mut self, address: SocketAddr, server_name: impl Into<String>) -> Result<Self> {
        let name = server_name.into();
        ensure!(
            (self.advertise.is_some() || !address.ip().is_unspecified())
                && !address.ip().is_multicast()
                && name.len() <= 253,
            "invalid Fleet service address"
        );
        rustls::pki_types::ServerName::try_from(name.as_str())?;
        self.listener = Some((address, name));
        Ok(self)
    }

    /// Permit a declared target only on the listed provider TLS leaves.
    pub fn import(
        mut self,
        target: &FleetServiceTarget,
        providers: impl IntoIterator<Item = Pin>,
    ) -> Result<Self> {
        ensure!(
            self.imports.len() < 256
                && self
                    .imports
                    .insert(target.0.clone(), WorkloadPeers::pinned(providers)?)
                    .is_none(),
            "duplicate or excessive Fleet import"
        );
        Ok(self)
    }

    /// Expose a local Worker's default entrypoint to the listed caller TLS
    /// leaves. Instance IDs are unique on this participant.
    pub fn export(
        self,
        target: &FleetServiceTarget,
        instance: &str,
        script: &str,
        callers: impl IntoIterator<Item = Pin>,
    ) -> Result<Self> {
        self.add(
            target.clone(),
            instance,
            Handler::Worker(script.into()),
            WorkloadPeers::pinned(callers)?,
        )
    }

    /// Grant one generated client to the host and its generated handlers.
    pub fn import_rpc<T: rpc::ServiceApi>(
        mut self,
        namespace: &str,
        label: &str,
        providers: impl IntoIterator<Item = Pin>,
    ) -> Result<Self> {
        let key = rpc_target::<T>(namespace, label)?;
        ensure!(
            self.rpc
                .insert(
                    label.to_owned(),
                    (key.0.clone(), rpc::capability::<T>(&*T::contract()?))
                )
                .is_none(),
            "duplicate RPC dependency"
        );
        self.import(&key, providers)
    }

    /// Publish a generated Protobuf handler on the same application listener.
    pub fn export_rpc<T: rpc::ServiceApi>(
        self,
        namespace: &str,
        label: &str,
        instance: &str,
        router: rpc::ServiceRouter<T>,
        callers: impl IntoIterator<Item = Pin>,
    ) -> Result<Self> {
        self.add(
            rpc_target::<T>(namespace, label)?,
            instance,
            Handler::Protobuf(router.dispatch()?),
            WorkloadPeers::pinned(callers)?,
        )
    }

    #[cfg(not(cellule_internal_tests))]
    pub(crate) fn provide(
        self,
        id: &str,
        digest: Pin,
        dispatch: rpc::Dispatch,
        callers: &WorkloadPeers,
    ) -> Result<Self> {
        self.add(
            FleetServiceTarget(format!("protobuf/{}", hex::encode(digest))),
            id,
            Handler::Protobuf(dispatch),
            callers.clone(),
        )
    }

    #[cfg(not(cellule_internal_tests))]
    pub(crate) fn require(
        mut self,
        label: &str,
        digest: Pin,
        capability: Pin,
        providers: &WorkloadPeers,
    ) -> Result<Self> {
        let target = FleetServiceTarget(format!("protobuf/{}", hex::encode(digest)));
        self.rpc
            .insert(label.to_owned(), (target.0.clone(), capability));
        ensure!(
            self.imports.len() < 256 && self.imports.insert(target.0, providers.clone()).is_none(),
            "duplicate or excessive workload import"
        );
        Ok(self)
    }

    fn add(
        mut self,
        target: FleetServiceTarget,
        instance: &str,
        handler: Handler,
        callers: WorkloadPeers,
    ) -> Result<Self> {
        ensure!(
            (1..=64).contains(&instance.len())
                && instance
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')),
            "invalid Fleet service instance"
        );
        let export = Export {
            target,
            handler,
            callers,
        };
        ensure!(
            self.exports.len() < 64 && self.exports.insert(instance.into(), export).is_none(),
            "duplicate or excessive Fleet export"
        );
        Ok(self)
    }
}

fn rpc_target<T: rpc::ServiceApi>(namespace: &str, label: &str) -> Result<FleetServiceTarget> {
    let name = rpc::Service::<T>::name(namespace, label)?;
    Ok(FleetServiceTarget(format!(
        "protobuf/{}",
        hex::encode(name.capability_digest())
    )))
}

struct Instance {
    export: Export,
    endpoint: Endpoint,
    published: RwLock<Option<Row>>,
    active: AtomicBool,
    slots: Semaphore,
}

struct Import {
    selection: authority::Selection,
    router: super::routing::Router,
    scope: Pin,
    providers: WorkloadPeers,
    calls: Arc<Semaphore>,
    turn: AtomicUsize,
    empty_roots: AtomicUsize,
    offsets: [AtomicUsize; authority::SHARDS],
}

pub(crate) struct WorkloadPolicy {
    pub(crate) ready: tokio::sync::watch::Receiver<bool>,
    pub(crate) expires_ms: u64,
    pub(crate) deadline_ms: u64,
}

/// The owning host retains credentials. A generation holds only a weak reference.
pub(crate) struct Directory {
    verification: wire::Verification,
    split_depth: usize,
    generation: u64,
    limit: usize,
    drain: Duration,
    policy: Option<WorkloadPolicy>,
    bucket: Bucket,
    local: Process,
    client: Arc<rustls::ClientConfig>,
    server: Arc<rustls::ServerConfig>,
    imports: BTreeMap<String, Import>,
    instances: BTreeMap<String, Instance>,
    calls: Arc<Semaphore>,
    closed: AtomicBool,
}

impl Directory {
    pub(crate) fn published(&self, id: &str) -> bool {
        !self.closed.load(Ordering::Acquire)
            && self
                .instances
                .get(id)
                .is_some_and(|i| i.active.load(Ordering::Acquire))
    }

    pub(crate) fn router(&self, target: &str) -> Option<&super::routing::Router> {
        self.imports.get(target).map(|import| &import.router)
    }

    fn check(&self) -> Result<()> {
        ensure!(
            !self.closed.load(Ordering::Acquire),
            "Fleet service generation retired"
        );
        if let Some(policy) = &self.policy {
            ensure!(
                ownership_store::now_ms() < policy.expires_ms
                    && asyncrt::mono_ms() < policy.deadline_ms,
                "workload grant expired"
            );
        }
        self.local.live()
    }
}
