// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Host-owned enrollment. The deployment supplies a durable grant, journals,
//! concrete gossip address and issuer. Service code cannot mint a grant.
use super::*;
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

type Credentials = (RaftFocaOptions, FleetServiceCredentials);
type Issuer = Arc<
    dyn Fn(FleetServiceIssue, SocketAddr) -> BoxFuture<'static, Result<Credentials>> + Send + Sync,
>;
type Declare =
    Box<dyn FnOnce(&mut ServiceDirectory, &FleetCatalog, &str, NonZeroU16) -> Result<()> + Send>;

/// The platform's service-only grant for one process. The catalog selects
/// the fleet and partitions independently of the application's storage role.
pub struct Fleet {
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
            catalog: catalog.owned_client(catalog.service_domain()),
            enrollment,
            directory,
            gossip,
            issue: Arc::new(move |claim, addr| Box::pin(issuer(claim, addr))),
        })
    }
}

/// Declarative configuration for one service and its authorized dependencies.
pub struct CelluleBuilder {
    fleet: Fleet,
    ingress: Option<Arc<dyn crate::raft::discovery::ServiceIngress>>,
    namespace: String,
    service: String,
    bind: Option<SocketAddr>,
    advertise: Option<IpAddr>,
    dependencies: Vec<Declare>,
    concurrency: NonZeroU16,
    drain: Duration,
}

/// An embedded service. Stop with [Self::shutdown] before closing its
/// execution domain. Dropping the handle signals stop without a receipt.
pub struct Cellule {
    directory: Arc<ServiceDirectory>,
    ready: watch::Sender<bool>,
    stop: watch::Sender<bool>,
    owner: asyncrt::TaskHandle<Result<()>>,
}

impl Cellule {
    pub fn builder(fleet: Fleet) -> CelluleBuilder {
        CelluleBuilder {
            fleet,
            ingress: None,
            namespace: String::new(),
            service: String::new(),
            bind: None,
            advertise: None,
            dependencies: Vec::new(),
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

    /// Start the journaled enrollment and embedded Foca listener. Wait for
    /// exact-boot availability and fresh trust before enabling application work.
    pub async fn start<T: ServiceApi>(self, router: ServiceRouter<T>) -> Result<Cellule> {
        let Fleet {
            catalog,
            enrollment,
            directory,
            gossip,
            issue,
        } = self.fleet;
        let name = Service::<T>::identity(&self.namespace, &self.service, &router.contract)?;
        ensure!(
            name.capability_digest() == enrollment.spec.capability_digest,
            "service declaration does not match reservation"
        );
        ensure!(
            !router.methods.is_empty()
                && router
                    .contract
                    .methods()
                    .filter(|m| belongs::<T>(&m.name))
                    .all(|m| router.methods.contains_key(&m.name)),
            "incomplete service method registration"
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
        for declare in self.dependencies {
            declare(&mut dependencies, &catalog, &self.namespace, limit)?;
        }
        let dependencies = Arc::new(dependencies);
        let handlers = dependencies.clone();
        let router = Arc::new(router);
        let (ready, readiness) = watch::channel(false);
        let (stop, stopped) = watch::channel(false);
        let domain = catalog.service_domain();
        let publisher = catalog.clone();
        let ingress = self.ingress;
        let owner = domain.spawn_detached("embedded-service", async move {
            enrollment
                .run_supervised(
                    &publisher,
                    directory,
                    move |identity| {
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
                                            router.serve(stream, handlers),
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
                )
                .await
        })?;
        let app = Cellule {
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
