// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Host-owned enrollment. The deployment supplies a durable grant, journals,
//! concrete gossip address and issuer. Service code cannot mint a grant.
use super::*;
use crate::discovery::routing::{Router, ServiceRouting};
use crate::raft::{
    discovery::{
        FleetServiceApplication, FleetServiceBoot, FleetServiceEnrollment, FleetServiceIssue,
        FleetServiceMaterial, RaftFocaOptions,
    },
    fleet_catalog::FleetServiceAvailability,
};
use anyhow::{ensure, Context, Result};
use futures_util::future::BoxFuture;
use std::{
    future::Future,
    net::{IpAddr, SocketAddr},
    path::PathBuf,
};
use tokio::{net::TcpListener, sync::watch};

#[cfg(not(cellule_internal_tests))]
mod workload;
#[cfg(not(cellule_internal_tests))]
pub use workload::{WorkloadGrant, WorkloadIdentity};

type Credentials = (RaftFocaOptions, FleetServiceCredentials);
type Issuer = Arc<
    dyn Fn(FleetServiceIssue, SocketAddr) -> BoxFuture<'static, Result<Credentials>> + Send + Sync,
>;
type Declare =
    Box<dyn FnOnce(&mut ServiceDirectory, &FleetCatalog, &str, NonZeroU16) -> Result<()> + Send>;

/// Platform configuration for a managed service enrollment or a workload
/// on an ordinary Fleet node. Discovery grants never confer ownership.
pub struct Fleet {
    source: Source,
    client: Option<FleetServiceCredentials>,
}

enum Source {
    Catalog(Box<Managed>),
    #[cfg(not(cellule_internal_tests))]
    Workload(Box<workload::Platform>),
}

struct Managed {
    catalog: FleetCatalog,
    enrollment: FleetServiceEnrollment,
    directory: PathBuf,
    gossip: SocketAddr,
    issue: Issuer,
}

impl Fleet {
    /// Keep the same absolute journal directory across restarts. Each call
    /// to the issuer requires fresh discovery and application leaves for the
    /// enrolled name. Its address argument is the already bound gossip socket.
    pub fn new<F, Fut>(
        catalog: &FleetCatalog,
        enrollment: FleetServiceEnrollment,
        directory: PathBuf,
        gossip: SocketAddr,
        issuer: F,
    ) -> Result<Self>
    where
        F: Fn(FleetServiceIssue, SocketAddr) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(RaftFocaOptions, FleetServiceCredentials)>> + Send + 'static,
    {
        ensure!(
            directory.is_absolute(),
            "service journal path must be absolute"
        );
        ensure!(
            enrollment.spec.storage_instance.is_none(),
            "storage registration cannot serve as a discovery grant"
        );
        Ok(Self {
            client: None,
            source: Source::Catalog(Box::new(Managed {
                catalog: catalog.owned_client(catalog.service_domain()),
                enrollment,
                directory,
                gossip,
                issue: Arc::new(move |claim, addr| Box::pin(issuer(claim, addr))),
            })),
        })
    }

    /// Provide a shared application identity for catalog dependencies declared
    /// with requires. Ordinary Fleet issuers grant these on each renewal.
    pub fn with_client_credentials(mut self, credentials: FleetServiceCredentials) -> Result<Self> {
        ensure!(
            matches!(self.source, Source::Catalog(_)),
            "workload credentials come from the issuer"
        );
        self.client = Some(credentials);
        Ok(self)
    }
}

struct Required {
    name: FleetServiceName,
    capability: [u8; 32],
}

type Requirement = fn(&str, &str) -> Result<Required>;

/// Declarative configuration for one service and its authorized dependencies.
pub struct CelluleBuilder {
    labels: BTreeMap<String, String>,
    routing: ServiceRouting,
    fleet: Fleet,
    ingress: Option<Arc<dyn crate::raft::discovery::ServiceIngress>>,
    namespace: String,
    service: String,
    bind: Option<SocketAddr>,
    advertise: Option<IpAddr>,
    dependencies: Vec<Declare>,
    required: Vec<(String, Requirement)>,
    concurrency: NonZeroU16,
    drain: Duration,
}

/// An embedded service. Stop with [Self::shutdown] before closing its
/// execution domain. Dropping the handle signals stop without a receipt.
pub struct Cellule {
    namespace: String,
    labels: BTreeMap<String, String>,
    lease: Option<LeaseRoute>,
    group: Option<Arc<group::Installed>>,
    directory: Arc<ServiceDirectory>,
    ready: watch::Sender<bool>,
    stop: watch::Sender<bool>,
    owner: asyncrt::TaskHandle<Result<()>>,
    #[cfg(not(cellule_internal_tests))]
    control: Option<workload::Control>,
}

impl Cellule {
    pub(crate) fn observation(&self) -> crate::fleet::management::ServiceObservation {
        use crate::fleet::management::{ServiceInstance, ServiceObservation};
        let boot = self.boot();
        let fresh = boot.as_ref().is_some_and(|boot| {
            boot.page(None, 1)
                .ok()
                .flatten()
                .is_some_and(|page| page.fresh)
        });
        let lease = self.lease.as_ref().and_then(LeaseRoute::upgrade);
        let accepting = *self.ready.borrow() && !self.stop.is_closed();
        let instances = self
            .labels
            .iter()
            .map(|(id, label)| {
                let published = if self.lease.is_some() {
                    lease.as_ref().is_some_and(|host| host.published(id))
                } else {
                    fresh
                        && boot.as_ref().is_some_and(|boot| {
                            self.group
                                .as_ref()
                                .is_none_or(|group| group.published(id, boot))
                        })
                };
                ServiceInstance {
                    service: label.clone(),
                    ready: accepting && published,
                }
            })
            .collect();
        let dependencies = self
            .directory
            .dependencies
            .iter()
            .map(|(label, dep)| (label.clone(), dep.router().map(|router| router.counts())))
            .collect();
        ServiceObservation {
            namespace: self.namespace.clone(),
            managed: self.lease.is_none(),
            instances,
            dependencies,
        }
    }

    pub fn builder(fleet: Fleet) -> CelluleBuilder {
        CelluleBuilder {
            labels: Default::default(),
            routing: Default::default(),
            fleet,
            ingress: None,
            namespace: String::new(),
            service: String::new(),
            bind: None,
            advertise: None,
            dependencies: Vec::new(),
            required: Vec::new(),
            concurrency: NonZeroU16::new(32).expect("positive service limit"),
            drain: Duration::from_secs(5),
        }
    }

    pub fn discovery(&self) -> &ServiceDirectory {
        &self.directory
    }

    pub fn service<T: ServiceApi>(&self, label: &str) -> Result<T, Failure> {
        self.directory.service(label).map(T::bind)
    }

    /// Diagnostic handle for the currently published boot. Publication
    /// alone never proves readiness or authorizes a call.
    pub fn boot(&self) -> Option<FleetServiceBoot> {
        self.directory.owner.borrow().clone()
    }

    /// Stop or resume accepting new assignments. Existing work may finish.
    pub fn set_ready(&self, ready: bool) -> Result<()> {
        self.ready
            .send(ready)
            .map_err(|_| anyhow::anyhow!("service is closed"))
    }

    /// Change a single instance publication and drain its admitted handlers
    /// when disabling it. Peer discovery and sibling readiness are unaffected.
    pub async fn set_instance_ready(&self, id: &str, ready: bool) -> Result<()> {
        #[cfg(not(cellule_internal_tests))]
        if let Some(control) = &self.control {
            return control.set(id, ready).await;
        }
        let group = self
            .group
            .as_ref()
            .context("service has no instance group")?;
        group
            .ready(self.boot().context("service boot unavailable")?, id, ready)
            .await
    }

    /// Wait for an unexpected listener exit without consuming the join result.
    pub async fn closed(&self) {
        self.stop.closed().await;
    }

    /// Refuse new work, drain admitted calls, withdraw the exact registration
    /// and join the listener. Propagate any withdrawal or drain failure.
    pub async fn shutdown(self) -> Result<()> {
        self.ready.send_replace(false);
        self.stop.send_replace(true);
        self.owner.await?
    }
}

impl CelluleBuilder {
    /// Apply the same policy with independent state for each dependency.
    pub fn routing(mut self, policy: ServiceRouting) -> Self {
        self.routing = policy;
        self
    }

    pub fn namespace(mut self, label: impl Into<String>) -> Self {
        self.namespace = label.into();
        self
    }

    pub fn service(mut self, label: impl Into<String>) -> Self {
        self.service = label.into();
        self
    }

    /// Bind an application socket. Port zero selects a free port for each boot.
    pub fn listen(mut self, bind: SocketAddr) -> Self {
        self.bind = Some(bind);
        self
    }

    /// A wildcard bind requires a concrete IP of the same address family.
    pub fn advertise(mut self, address: IpAddr) -> Self {
        self.advertise = Some(address);
        self
    }

    /// Set inbound assignment capacity and the per-dependency call limit.
    pub fn concurrency(mut self, maximum: NonZeroU16) -> Self {
        self.concurrency = maximum;
        self
    }

    pub fn drain_timeout(mut self, timeout: Duration) -> Self {
        self.drain = timeout;
        self
    }

    /// Declare a generated dependency by name. Platform policy supplies
    /// credentials, independently of the durability of the local cells.
    pub fn requires<T: ServiceApi>(mut self, label: impl Into<String>) -> Self {
        self.required.push((label.into(), |namespace, label| {
            Ok(Required {
                name: Service::<T>::name(namespace, label)?,
                capability: capability::<T>(&*T::contract()?),
            })
        }));
        self
    }

    fn requirements(&self) -> Result<BTreeMap<String, Required>> {
        let mut result = BTreeMap::new();
        for (label, resolve) in &self.required {
            ensure!(
                result.len() < 256
                    && result
                        .insert(label.clone(), resolve(&self.namespace, label)?)
                        .is_none(),
                "duplicate or excessive dependency"
            );
        }
        Ok(result)
    }

    /// Declare an outbound capability. All requests for this dependency share
    /// the same dial budget and candidate cursor, including calls from handlers.
    pub fn dependency<T: ServiceApi>(
        self,
        name: impl Into<String>,
        credentials: FleetServiceCredentials,
    ) -> Self {
        self.declare::<T>(name, CallerCredentials::fixed(credentials))
    }

    /// Subscribe this dependency to live platform-issued caller credentials.
    /// All clones see rotation. The issuer must retain the source through drain.
    pub fn rotating_dependency<T: ServiceApi>(
        self,
        name: impl Into<String>,
        source: &FleetServiceCredentialSource,
    ) -> Self {
        self.declare::<T>(name, CallerCredentials::subscribe(source))
    }

    fn declare<T: ServiceApi>(
        mut self,
        name: impl Into<String>,
        credentials: CallerCredentials,
    ) -> Self {
        let name = name.into();
        self.dependencies
            .push(Box::new(move |directory, catalog, namespace, maximum| {
                directory.declare::<T>(catalog, namespace, &name, credentials, maximum)
            }));
        self
    }

    /// Declare a dependency served by a provisioned managed instance group.
    pub fn group_dependency<T: ServiceApi>(
        mut self,
        name: impl Into<String>,
        credentials: FleetServiceCredentials,
        manifest: ServiceManifest,
    ) -> Self {
        let name = name.into();
        self.dependencies
            .push(Box::new(move |directory, catalog, namespace, limit| {
                let selection = manifest.selection::<T>(catalog, namespace, &name)?;
                directory.declare::<T>(
                    catalog,
                    namespace,
                    &name,
                    CallerCredentials::fixed(credentials.clone()),
                    limit,
                )?;
                let dependency = directory
                    .dependencies
                    .get_mut(&name)
                    .context("missing group dependency")?;
                dependency.resolver = Route::Catalog(
                    FleetNamedService::new(
                        catalog,
                        FleetServiceName::group(manifest.capability_digest()),
                        credentials,
                        limit,
                    ),
                    Some(selection),
                );
                Ok(())
            }));
        self
    }

    /// Enroll all declared instances under one authorized discovery boot.
    pub async fn start_group(mut self, mut services: ServiceGroup) -> Result<Cellule> {
        self.labels = std::mem::take(&mut services.labels);
        let digest = services.manifest().capability_digest();
        let catalog = match &self.fleet.source {
            Source::Catalog(managed) => &managed.catalog,
            #[cfg(not(cellule_internal_tests))]
            Source::Workload(_) => {
                let routes = services.routes(&self.namespace)?;
                return Box::pin(workload::start(self, digest, routes)).await;
            }
        };
        let group = services.install(catalog, &self.namespace, self.concurrency)?;
        Box::pin(self.start_routes(digest, group.dispatch(), Some(group))).await
    }

    /// Attach to an already ready embedded node. New assignments enter its
    /// public drain gate. The handler still needs the normal ownership and
    /// durability checks for each cell operation. Closing the node retires
    /// this listener. Await service shutdown to confirm withdrawal.
    #[cfg(not(cellule_internal_tests))]
    pub async fn start_on<T: ServiceApi>(
        mut self,
        node: &crate::daemon::Node,
        router: ServiceRouter<T>,
    ) -> Result<Cellule> {
        ensure!(node.is_ready().await?, "service node is not ready");
        self.ingress = Some(node.service_ingress());
        self.start(router).await
    }

    /// Start the platform-selected enrollment and wait for publication.
    /// The ordinary Fleet instance ID is "default".
    pub async fn start<T: ServiceApi>(mut self, router: ServiceRouter<T>) -> Result<Cellule> {
        let name = Service::<T>::identity(&self.namespace, &self.service, &router.contract)?;
        self.labels
            .insert("default".to_owned(), self.service.clone());
        let digest = name.capability_digest();
        let router = router.dispatch()?;
        #[cfg(not(cellule_internal_tests))]
        if matches!(self.fleet.source, Source::Workload(_)) {
            let routes = BTreeMap::from([("default".to_owned(), (digest, router))]);
            return Box::pin(workload::start(self, digest, routes)).await;
        }
        Box::pin(self.start_routes(digest, router, None)).await
    }

    async fn start_routes(
        self,
        digest: [u8; 32],
        router: Dispatch,
        group: Option<Arc<group::Installed>>,
    ) -> Result<Cellule> {
        let required = self.requirements()?;
        let Managed {
            catalog,
            enrollment,
            directory,
            gossip,
            issue,
        } = match self.fleet.source {
            Source::Catalog(value) => *value,
            #[cfg(not(cellule_internal_tests))]
            Source::Workload(_) => anyhow::bail!("expected managed service"),
        };
        ensure!(
            digest == enrollment.spec.capability_digest,
            "service declaration does not match reservation"
        );
        let bind = self.bind.context("missing application listener")?;
        let ip = self.advertise.unwrap_or(bind.ip());
        ensure!(
            !ip.is_unspecified()
                && !ip.is_multicast()
                && ip.is_ipv4() == bind.is_ipv4()
                && (bind.ip().is_unspecified() || ip == bind.ip()),
            "invalid service advertisement"
        );
        let drain = self.drain;
        ensure!(
            (Duration::from_millis(1)..=Duration::from_secs(60)).contains(&drain),
            "invalid drain timeout"
        );
        let limit = self.concurrency;
        let (report, owner) = watch::channel(None);
        let mut dependencies = ServiceDirectory {
            dependencies: BTreeMap::new(),
            owner,
        };
        for (label, required) in required {
            let credentials = self
                .fleet
                .client
                .clone()
                .context("missing platform client identity")?;
            dependencies.dependencies.insert(
                label,
                Dependency {
                    resolver: Route::Catalog(
                        FleetNamedService::new(&catalog, required.name, credentials, limit),
                        None,
                    ),
                    domain: catalog.service_domain(),
                    capability: required.capability,
                    calls: Arc::new(Semaphore::new(usize::from(limit.get()))),
                },
            );
        }
        for declare in self.dependencies {
            declare(&mut dependencies, &catalog, &self.namespace, limit)?;
        }
        for dependency in dependencies.dependencies.values_mut() {
            if let Route::Catalog(service, _) = &mut dependency.resolver {
                service.router = Router::new(&self.routing);
            }
        }
        let dependencies = Arc::new(dependencies);
        let handlers = dependencies.clone();
        let installation = group.clone();
        let (ready, readiness) = watch::channel(false);
        let (stop, stopped) = watch::channel(false);
        let domain = catalog.service_domain();
        let publisher = catalog.clone();
        let ingress = self.ingress;
        let owner = domain.spawn_detached("embedded-service", async move {
            Box::pin(enrollment.run_supervised(
                &publisher,
                directory,
                move |identity| {
                    let installation = installation.clone();
                    let router = router.clone();
                    let handlers = handlers.clone();
                    let readiness = readiness.clone();
                    let ingress = ingress.clone();
                    let issue = issue.clone();
                    async move {
                        let socket = TcpListener::bind(gossip).await?;
                        let local = socket.local_addr()?;
                        let (discovery, tls) = issue(identity, local).await?;
                        let endpoint = TcpListener::bind(bind).await?;
                        let address = SocketAddr::new(ip, endpoint.local_addr()?.port());
                        let application = FleetServiceApplication::new(
                            endpoint,
                            tls,
                            PROTOCOL,
                            readiness,
                            limit,
                            drain,
                            move |stream| {
                                let router = router.clone();
                                let handlers = handlers.clone();
                                async move {
                                    match asyncrt::timeout(
                                        Duration::from_secs(60),
                                        router(stream, handlers, Box::pin(async { Ok(()) })),
                                    )
                                    .await
                                    {
                                        Ok(Ok(())) => (),
                                        Ok(Err(_)) => {
                                            tracing::debug!(event = "service_rpc_failed")
                                        }
                                        Err(_) => tracing::warn!(event = "service_rpc_timeout"),
                                    }
                                }
                            },
                        )?
                        .advertise_ip(ip)?
                        .with_ingress(ingress)
                        .with_shared_reads();
                        let application = if let Some(group) = installation {
                            application.with_install(Box::new(move |endpoint| {
                                Box::pin(async move { group.publish(endpoint).await })
                            }))
                        } else {
                            application
                        };
                        Ok(FleetServiceMaterial {
                            socket,
                            discovery,
                            address,
                            application: Some(application),
                        })
                    }
                },
                watch::channel(None).1,
                report,
                stopped,
            ))
            .await
        })?;
        let app = Cellule {
            namespace: self.namespace,
            labels: self.labels,
            lease: None,
            #[cfg(not(cellule_internal_tests))]
            control: None,
            group,
            directory: dependencies,
            ready,
            stop,
            owner,
        };
        let result = domain
            .run(async {
                asyncrt::timeout(Duration::from_secs(60), app.wait_ready(&catalog))
                    .await
                    .map_err(|_| anyhow::anyhow!("service startup timeout"))?
            })
            .await
            .map_err(anyhow::Error::from)
            .and_then(|result| result);
        if let Err(error) = result {
            app.shutdown().await.context("service enrollment failed")?;
            return Err(error);
        }
        Ok(app)
    }
}

impl Cellule {
    async fn wait_ready(&self, catalog: &FleetCatalog) -> Result<()> {
        loop {
            ensure!(
                !self.stop.is_closed(),
                "service owner stopped during startup"
            );
            if let Some(boot) = self.boot() {
                if boot.page(None, 1)?.is_some_and(|page| page.fresh) {
                    let live = catalog
                        .service_status(boot.node, DEFAULT_TIMEOUT)
                        .await?
                        .context("service disappeared during startup")?;
                    ensure!(
                        live.endpoint.boot == boot.boot
                            && live.endpoint.process == boot.process
                            && matches!(live.availability, FleetServiceAvailability::Live { .. }),
                        "service boot lost authority during startup"
                    );
                    ensure!(
                        boot.page(None, 1)?.is_some_and(|page| page.fresh),
                        "service trust expired during startup"
                    );
                    return self.set_ready(true);
                }
            }
            asyncrt::sleep(Duration::from_millis(20)).await;
        }
    }
}
