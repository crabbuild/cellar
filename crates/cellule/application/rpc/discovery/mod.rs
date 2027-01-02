// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Service-only RPC. A service assignment never creates a cell invocation,
//! a storage role, or a command receipt.
mod group;
mod host;
pub use group::{ServiceGroup, ServiceManifest};
mod transport;
mod watch;
pub use watch::{ServiceInstanceChanges, ServiceInstanceSnapshot, ServiceInstanceWatch};

use super::{Code, Contract, Failure, HandlerFuture, MessageGraph};
use crate::{
    asyncrt,
    raft::{
        discovery::{
            CallerCredentials, FleetNamedService, FleetServiceConnection,
            FleetServiceCredentialSource, FleetServiceCredentials, FleetServiceDialError,
            FleetServiceName, FleetServiceWatch,
        },
        fleet_catalog::FleetCatalog,
    },
};
pub use host::{Cellule, CelluleBuilder, Fleet};
#[cfg(not(cellule_internal_tests))]
pub use host::{WorkloadGrant, WorkloadIdentity};
use prost::Message;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, marker::PhantomData, num::NonZeroU16, sync::Arc, time::Duration};
use tokio::sync::Semaphore;

const PROTOCOL: NonZeroU16 = NonZeroU16::MIN;
const DEFAULT_TIMEOUT: Duration = Duration::from_secs(3);

/// Implemented by generated Protobuf service clients. The fully qualified
/// service and descriptor are both part of the discovery capability.
pub trait ServiceApi: Sized + Send + Sync + 'static {
    const NAME: &'static str;

    fn contract() -> Result<Arc<Contract>, Failure>;

    fn bind(service: Service<Self>) -> Self;
}

#[derive(Clone)]
struct Dependency {
    resolver: Route,
    capability: [u8; 32],
    domain: asyncrt::DomainToken,
    calls: Arc<Semaphore>,
}

impl Dependency {
    fn router(&self) -> Option<crate::discovery::routing::Router> {
        match &self.resolver {
            Route::Catalog(service, _) => Some(service.router.clone()),
            Route::Lease(host, target) => host.upgrade()?.router(target).cloned(),
        }
    }
}

#[derive(Clone)]
enum Route {
    Catalog(FleetNamedService, Option<group::Selection>),
    Lease(LeaseRoute, String),
}

#[derive(Clone, Default)]
struct LeaseRoute(Arc<parking_lot::RwLock<std::sync::Weak<crate::discovery::bindings::Directory>>>);

impl LeaseRoute {
    fn upgrade(&self) -> Option<Arc<crate::discovery::bindings::Directory>> {
        self.0.read().upgrade()
    }
}

/// Scoped dependencies with shared dial, request and selection budgets.
/// The application never receives the catalog or the issuer credentials.
#[derive(Clone)]
pub struct ServiceDirectory {
    dependencies: BTreeMap<String, Dependency>,
    owner: tokio::sync::watch::Receiver<Option<crate::raft::discovery::FleetServiceBoot>>,
}

impl ServiceDirectory {
    pub(crate) fn leased(
        owner: tokio::sync::watch::Receiver<Option<crate::raft::discovery::FleetServiceBoot>>,
        directory: &Arc<crate::discovery::bindings::Directory>,
        routes: BTreeMap<String, (String, [u8; 32])>,
        limit: usize,
    ) -> anyhow::Result<Self> {
        let domain = asyncrt::services()
            .domain_token()
            .ok_or_else(|| anyhow::anyhow!("missing service domain"))?;
        let dependencies = routes
            .into_iter()
            .map(|(label, (target, capability))| {
                (
                    label,
                    Dependency {
                        resolver: Route::Lease(
                            LeaseRoute(Arc::new(parking_lot::RwLock::new(Arc::downgrade(
                                directory,
                            )))),
                            target,
                        ),
                        capability,
                        domain: domain.clone(),
                        calls: Arc::new(Semaphore::new(limit)),
                    },
                )
            })
            .collect();
        Ok(Self {
            dependencies,
            owner,
        })
    }

    fn declare<T: ServiceApi>(
        &mut self,
        catalog: &FleetCatalog,
        namespace: &str,
        label: &str,
        credentials: CallerCredentials,
        limit: NonZeroU16,
    ) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.dependencies.len() < 256 && !self.dependencies.contains_key(label),
            "duplicate dependency or dependency limit exceeded"
        );
        let contract = T::contract()?;
        let identity = Service::<T>::identity(namespace, label, &contract)?;
        self.dependencies.insert(
            label.into(),
            Dependency {
                resolver: Route::Catalog(
                    FleetNamedService::from_caller(catalog, identity, credentials, limit)?,
                    None,
                ),
                capability: capability::<T>(&contract),
                domain: catalog.service_domain(),
                calls: Arc::new(Semaphore::new(usize::from(limit.get()))),
            },
        );
        Ok(())
    }

    /// Select a declared dependency. Connections always re-resolve live boots.
    pub fn service<T: ServiceApi>(&self, label: &str) -> Result<Service<T>, Failure> {
        if self.owner.has_changed().is_err() {
            return Err(Failure::refused(Code::ContextExpired));
        }
        let dependency = self
            .dependencies
            .get(label)
            .ok_or_else(|| Failure::refused(Code::Unavailable))?;
        let contract = T::contract()?;
        if capability::<T>(&contract) != dependency.capability {
            return Err(Failure::refused(Code::ContractMismatch));
        }
        Ok(Service {
            dependency: dependency.clone(),
            contract,
            owner: self.owner.clone(),
            marker: PhantomData,
        })
    }
}

pub(crate) fn capability<T: ServiceApi>(contract: &Contract) -> [u8; 32] {
    Sha256::new()
        .chain_update(b"cellule/service-rpc/1\0")
        .chain_update(contract.digest().as_bytes())
        .chain_update(T::NAME.as_bytes())
        .finalize()
        .into()
}

/// A dependency on an eligible service instance. Clones and generated clients
/// share their limits. Each call opens one verified application assignment.
pub struct Service<T> {
    dependency: Dependency,
    owner: tokio::sync::watch::Receiver<Option<crate::raft::discovery::FleetServiceBoot>>,
    contract: Arc<Contract>,
    marker: PhantomData<fn() -> T>,
}

impl<T> Clone for Service<T> {
    fn clone(&self) -> Self {
        Self {
            dependency: self.dependency.clone(),
            contract: self.contract.clone(),
            owner: self.owner.clone(),
            marker: PhantomData,
        }
    }
}

impl<T: ServiceApi> Service<T> {
    /// The provisioner pins this name's capability digest in the reservation.
    pub fn name(namespace: &str, label: &str) -> Result<FleetServiceName, Failure> {
        let contract = T::contract()?;
        Self::identity(namespace, label, &contract)
    }

    fn identity(
        namespace: &str,
        label: &str,
        contract: &Contract,
    ) -> Result<FleetServiceName, Failure> {
        if !contract.methods().any(|m| belongs::<T>(&m.name)) {
            return Err(Failure::refused(Code::ContractMismatch));
        }
        FleetServiceName::new(namespace, label, PROTOCOL, capability::<T>(contract))
            .map_err(|_| Failure::refused(Code::InvalidArgument))
    }

    /// Watch managed participant boots. Use ServiceDirectory::watch_instances
    /// for individual readiness publications, including leased services.
    pub fn watch(&self) -> FleetServiceWatch {
        let Route::Catalog(resolver, _) = &self.dependency.resolver else {
            return FleetServiceWatch::unsupported();
        };
        let mut watch = resolver.watch();
        watch.owner = Some(self.owner.clone());
        watch
    }

    /// A single verified managed connection before sending application data.
    /// Lease-backed generated calls use the ordinary Fleet transport directly.
    pub async fn connect(
        &self,
        timeout: Duration,
    ) -> Result<FleetServiceConnection, FleetServiceDialError> {
        let live = || {
            self.owner
                .has_changed()
                .map_err(|_| FleetServiceDialError::Unauthorized)
        };
        live()?;
        let boot = self.owner.borrow().clone();
        let Route::Catalog(resolver, selection) = &self.dependency.resolver else {
            return Err(FleetServiceDialError::IncompatibleProtocol);
        };
        // Keep the two authority state machines out of the generated
        // caller's frame, including the nested execution-domain scopes.
        let connection = if let Some(selection) = selection {
            Box::pin(selection.connect(resolver, boot.as_ref(), timeout)).await?
        } else {
            Box::pin(resolver.connect_observed(timeout, boot.as_ref(), &[])).await?
        };
        live()?;
        Ok(connection)
    }

    /// One unary Protobuf call. No automatic replay after a request could
    /// have reached the service. Use application request IDs for mutations.
    pub fn call<I, O>(&self, method: &str, input: I, timeout: Duration) -> HandlerFuture<O>
    where
        I: Message + MessageGraph,
        O: Message + Default + 'static,
    {
        transport::call(self.clone(), method, input, timeout)
    }
}

fn belongs<T: ServiceApi>(method: &str) -> bool {
    method
        .split_once('/')
        .is_some_and(|(service, _)| service == T::NAME)
}

/// Authentication evidence for one service handler. Authorize the operation
/// against the calling certificate and your business policy before effects.
#[derive(Clone)]
pub struct ServiceCaller {
    /// SHA-256 of the authenticated caller leaf, derived from this TLS session.
    pub certificate: [u8; 32],
    dependencies: Arc<ServiceDirectory>,
}

impl ServiceCaller {
    pub fn service<T: ServiceApi>(&self, name: &str) -> Result<T, Failure> {
        self.dependencies.service(name).map(T::bind)
    }
}

type Handler = Arc<dyn Fn(ServiceCaller, Vec<u8>) -> HandlerFuture<Vec<u8>> + Send + Sync>;

/// Typed service handlers. Only methods from this exact Protobuf service
/// may be registered, even if the descriptor contains several services.
pub struct ServiceRouter<T> {
    contract: Arc<Contract>,
    methods: BTreeMap<String, Handler>,
    marker: PhantomData<fn() -> T>,
}

impl<T: ServiceApi> ServiceRouter<T> {
    pub fn new() -> Result<Self, Failure> {
        Ok(Self {
            contract: T::contract()?,
            methods: BTreeMap::new(),
            marker: PhantomData,
        })
    }

    /// Register one unary operation. Generated registrations supply the
    /// Protobuf types and exact method name.
    pub fn method<I, O, F, Fut>(mut self, name: &str, handler: F) -> Result<Self, Failure>
    where
        I: Message + Default + 'static,
        O: Message + MessageGraph,
        F: Fn(ServiceCaller, I) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Result<O, Failure>> + Send + 'static,
    {
        if !belongs::<T>(name)
            || self.contract.method(name).is_none()
            || self.methods.contains_key(name)
        {
            return Err(Failure::refused(Code::InvalidArgument));
        }
        let limits = self.contract.limits();
        let handler = Arc::new(handler);
        self.methods.insert(
            name.to_owned(),
            Arc::new(move |caller, bytes| {
                let handler = handler.clone();
                Box::pin(async move {
                    let input = I::decode(bytes.as_slice())
                        .map_err(|_| Failure::new(Code::InvalidArgument))?;
                    let output = handler(caller, input).await?;
                    super::encode_message(output, limits)
                        .map_err(|_| Failure::new(Code::InvalidResponse))
                })
            }),
        );
        Ok(self)
    }
}

pub(crate) type Socket = tokio_rustls::server::TlsStream<tokio::net::TcpStream>;
pub(crate) type Admission<'a> = futures_util::future::BoxFuture<'a, anyhow::Result<()>>;
pub(crate) type Dispatch = Arc<
    dyn for<'a> Fn(Socket, Arc<ServiceDirectory>, Admission<'a>) -> Admission<'a> + Send + Sync,
>;

impl<T: ServiceApi> ServiceRouter<T> {
    pub(crate) fn dispatch(self) -> anyhow::Result<Dispatch> {
        anyhow::ensure!(
            !self.methods.is_empty()
                && self
                    .contract
                    .methods()
                    .filter(|m| belongs::<T>(&m.name))
                    .all(|m| self.methods.contains_key(&m.name)),
            "incomplete service method registration"
        );
        let router = Arc::new(self);
        Ok(Arc::new(move |stream, dependencies, admission| {
            let router = router.clone();
            Box::pin(async move { router.serve(stream, dependencies, admission).await })
        }))
    }
}
