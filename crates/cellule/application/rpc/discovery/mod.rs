// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Service-only RPC. A service assignment never creates a cell invocation,
//! a storage role, or a command receipt.
mod host;
mod transport;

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
    resolver: FleetNamedService,
    capability: [u8; 32],
    domain: asyncrt::DomainToken,
    calls: Arc<Semaphore>,
}

/// Scoped dependencies with shared dial, request and selection budgets.
/// The application never receives the catalog or the issuer credentials.
#[derive(Clone)]
pub struct ServiceDirectory {
    dependencies: BTreeMap<String, Dependency>,
    owner: tokio::sync::watch::Receiver<Option<crate::raft::discovery::FleetServiceBoot>>,
}

impl ServiceDirectory {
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
                resolver: FleetNamedService::from_caller(catalog, identity, credentials, limit)?,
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

fn capability<T: ServiceApi>(contract: &Contract) -> [u8; 32] {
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

    pub fn watch(&self) -> FleetServiceWatch {
        let mut watch = self.dependency.resolver.watch();
        watch.owner = Some(self.owner.clone());
        watch
    }

    /// A single verified connection, before sending any application data.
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
        let connection = self
            .dependency
            .resolver
            .connect_observed(timeout, boot.as_ref())
            .await?;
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
