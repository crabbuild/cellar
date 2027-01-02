// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The platform authenticates the process and grants exactly the requested
//! workload. A grant cannot change the owning node, contract or dependencies.
use super::*;
use crate::{
    discovery::bindings::{FleetServiceBindings, WorkloadPeers, WorkloadPolicy},
    sdk::{ExecutionDomain, FleetLeaseDiscovery, Node, NodeOutcome, ShutdownMode},
};
use std::collections::BTreeSet;
use tokio::sync::{mpsc, oneshot};

type Pin = [u8; 32];
type Routes = BTreeMap<String, (Pin, Dispatch)>;
type Issue =
    Arc<dyn Fn(WorkloadIdentity) -> BoxFuture<'static, Result<WorkloadGrant>> + Send + Sync>;

/// A request to the trusted workload issuer. Match the lease generation
/// and deployment identity against independent platform policy before issuing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkloadIdentity {
    pub node: String,
    pub lease_generation: String,
    pub namespace: String,
    pub service: String,
    /// The named capability, or the complete group manifest digest.
    pub capability: Pin,
    pub dependencies: BTreeMap<String, Pin>,
}

/// Short-lived, platform-issued mTLS material for one exact workload.
/// The issuer controls both directions. Never accept a workload's own
/// assertions as evidence of its privileges.
pub struct WorkloadGrant {
    identity: WorkloadIdentity,
    credentials: FleetServiceCredentials,
    name: String,
    expires_ms: u64,
    callers: WorkloadPeers,
    providers: BTreeMap<String, WorkloadPeers>,
    gossip: Option<Arc<FleetLeaseDiscovery>>,
}

impl WorkloadGrant {
    /// Expiry is absolute Unix time in milliseconds. Set it no later than
    /// the leaf expiry. Issue fresh leaves with overlapping peer grants.
    pub fn new(
        identity: WorkloadIdentity,
        credentials: FleetServiceCredentials,
        server_name: impl Into<String>,
        expires_ms: u64,
        callers: WorkloadPeers,
    ) -> Self {
        Self {
            identity,
            credentials,
            name: server_name.into(),
            expires_ms,
            callers,
            providers: BTreeMap::new(),
            gossip: None,
        }
    }

    pub fn providers(mut self, label: impl Into<String>, pins: WorkloadPeers) -> Result<Self> {
        let label = label.into();
        ensure!(
            self.identity.dependencies.contains_key(&label)
                && self.providers.insert(label, pins).is_none(),
            "unexpected or duplicate workload grant"
        );
        Ok(self)
    }

    /// Supply a node-owned Foca listener for this generation. Omitting it
    /// uses targeted lease reads only.
    pub fn discovery(mut self, options: Arc<FleetLeaseDiscovery>) -> Self {
        self.gossip = Some(options);
        self
    }
}

pub(super) struct Platform {
    domain: asyncrt::DomainToken,
    node: Box<Node>,
    issue: Issue,
}

impl Fleet {
    /// Transfer an ordinary Fleet node to the application supervisor. Its
    /// existing durability policy and lease remain authoritative. The outer
    /// execution domain must outlive the application and its shutdown.
    pub fn workload<F, Fut>(domain: &ExecutionDomain, node: Node, issue: F) -> Result<Self>
    where
        F: Fn(WorkloadIdentity) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<WorkloadGrant>> + Send + 'static,
    {
        let domain = domain
            .services()
            .domain_token()
            .context("missing workload supervisor domain")?;
        Ok(Self {
            client: None,
            source: Source::Workload(Box::new(Platform {
                domain,
                node: Box::new(node),
                issue: Arc::new(move |identity| Box::pin(issue(identity))),
            })),
        })
    }
}

struct Readiness {
    id: String,
    ready: bool,
    reply: oneshot::Sender<Result<()>>,
}

pub(super) struct Control(mpsc::Sender<Readiness>);

impl Control {
    pub(super) async fn set(&self, id: &str, ready: bool) -> Result<()> {
        let (reply, done) = oneshot::channel();
        self.0
            .try_send(Readiness {
                id: id.to_owned(),
                ready,
                reply,
            })
            .map_err(|_| anyhow::anyhow!("workload control unavailable"))?;
        done.await?
    }
}

struct Supervisor {
    routing: ServiceRouting,
    routers: BTreeMap<String, Router>,
    platform: Platform,
    identity: WorkloadIdentity,
    required: BTreeMap<String, Required>,
    routes: Routes,
    route: LeaseRoute,
    bind: SocketAddr,
    ip: IpAddr,
    drain: Duration,
    limit: usize,
    readiness: watch::Receiver<bool>,
    disabled: BTreeSet<String>,
    listener: Option<watch::Sender<bool>>,
    last_pin: Option<Pin>,
    expires: u64,
    deadline: u64,
}

impl Supervisor {
    async fn enroll(&mut self) -> Result<Duration> {
        let grant = asyncrt::timeout(
            Duration::from_secs(5),
            (self.platform.issue)(self.identity.clone()),
        )
        .await??;
        ensure!(
            grant.identity == self.identity,
            "issuer returned another workload's grant"
        );
        let pin = grant.credentials.fingerprint();
        ensure!(
            self.last_pin != Some(pin),
            "issuer reused the current workload leaf"
        );
        let node = &mut self.platform.node;
        let now = crate::ownership_store::now_ms();
        let ttl = grant.expires_ms.saturating_sub(now);
        ensure!(
            (1000..=86_400_000).contains(&ttl),
            "invalid workload grant lifetime"
        );
        let token = node
            .services()
            .domain_token()
            .context("workload domain closed")?;
        let deadline = asyncrt::mono_ms().saturating_add(ttl);
        let mut config = FleetServiceBindings::new(grant.credentials).routing(self.routing.clone());
        config.routers.clone_from(&self.routers);
        config.advertise = Some(self.ip);
        config.drain = self.drain;
        config.limit = self.limit;
        config.disabled = self.disabled.clone();
        config.policy = Some(WorkloadPolicy {
            ready: self.readiness.clone(),
            expires_ms: grant.expires_ms,
            deadline_ms: token.mono_ms()?.saturating_add(ttl),
        });
        config = config.listen(self.bind, grant.name)?;
        for (id, (digest, handler)) in &self.routes {
            config = config.provide(id, *digest, handler.clone(), &grant.callers)?;
        }
        for (label, required) in &self.required {
            let pins = grant
                .providers
                .get(label)
                .context("missing workload provider grant")?;
            config = config.require(
                label,
                required.name.capability_digest(),
                required.capability,
                pins,
            )?;
        }
        ensure!(node.is_ready().await?, "workload node unavailable");
        // Reject invalid issuer material before retiring a working listener.
        config.preflight().await?;
        node.set_lease_discovery(grant.gossip).await?;
        Box::pin(node.set_fleet_services(Some(config))).await?;
        ensure!(
            deadline > asyncrt::mono_ms() && grant.expires_ms > crate::ownership_store::now_ms(),
            "workload expired during publication"
        );
        let host = node.service_host()?;
        self.listener = Some(host.stop.clone());
        *self.route.0.write() = Arc::downgrade(&host.directory);
        self.last_pin = Some(pin);
        self.expires = grant.expires_ms;
        self.deadline = deadline;
        use rand::RngCore;
        let jitter = u64::from(asyncrt::rng("workload-renew").next_u32()) % (ttl / 12);
        let renew = deadline.saturating_sub(ttl / 3 + jitter);
        Ok(Duration::from_millis(
            renew.saturating_sub(asyncrt::mono_ms()).max(50),
        ))
    }

    async fn supervise(
        &mut self,
        mut delay: Duration,
        mut stop: watch::Receiver<bool>,
        mut commands: mpsc::Receiver<Readiness>,
    ) -> Result<()> {
        let mut retry = 100u64;
        loop {
            if *stop.borrow() || stop.has_changed().is_err() {
                return Ok(());
            }
            let listener = self.listener.take();
            let timer = asyncrt::sleep(delay);
            tokio::pin!(timer);
            loop {
                asyncrt::select! {
                    _=stop.changed()=>return Ok(()),
                    _=&mut timer=>{
                        self.listener=listener.clone();
                        break
                    },
                    _=async {
                        if let Some(sender)=&listener {sender.closed().await}
                        else {std::future::pending::<()>().await}
                    }=>break,
                    outcome=self.platform.node.finished()=>anyhow::bail!("workload node stopped: {:?}",outcome?),
                    command=commands.recv()=>{
                        let Some(command)=command else{return Ok(())};
                        let result=Box::pin(self.platform.node.set_service_ready(&command.id,command.ready)).await;
                        if result.is_ok(){
                            if command.ready{self.disabled.remove(&command.id);}else{self.disabled.insert(command.id);}
                        }
                        let _=command.reply.send(result);
                    }
                }
            }
            match Box::pin(self.enroll()).await {
                Ok(next) => {
                    delay = next;
                    retry = 100;
                }
                Err(_) => {
                    tracing::warn!(event = "workload_renewal_failed");
                    if self.deadline <= asyncrt::mono_ms()
                        || self.expires <= crate::ownership_store::now_ms()
                    {
                        *self.route.0.write() = Default::default();
                        self.listener = None;
                        // A failed withdrawal keeps the exact nonce on the
                        // node. The next attempt must retry it before binding.
                        if Box::pin(self.platform.node.set_fleet_services(None))
                            .await
                            .is_err()
                        {
                            tracing::warn!(event = "workload_withdrawal_unconfirmed");
                        }
                        if self.platform.node.set_lease_discovery(None).await.is_err() {
                            tracing::warn!(event = "workload_discovery_retirement_failed");
                        }
                    }
                    use rand::RngCore;
                    let jitter = u64::from(asyncrt::rng("workload-retry").next_u32()) % retry;
                    delay = Duration::from_millis(retry + jitter);
                    retry = (retry * 2).min(2500);
                }
            }
        }
    }

    async fn stop(self) -> Result<()> {
        *self.route.0.write() = Default::default();
        let outcome = Box::pin(self.platform.node.shutdown(ShutdownMode::Handoff)).await?;
        ensure!(
            matches!(outcome,NodeOutcome::Stopped(ref report) if report.ingress_drained && !report.deadline_elapsed && !report.drain_timed_out),
            "workload shutdown did not drain"
        );
        Ok(())
    }
}

pub(super) async fn start(
    builder: CelluleBuilder,
    capability: Pin,
    routes: Routes,
) -> Result<Cellule> {
    ensure!(
        builder.ingress.is_none() && builder.dependencies.is_empty(),
        "a workload owns its node and requires issuer-granted dependencies"
    );
    let required = builder.requirements()?;
    let Source::Workload(platform) = builder.fleet.source else {
        anyhow::bail!("missing workload platform")
    };
    let bind = builder.bind.context("missing workload listener")?;
    let ip = builder.advertise.unwrap_or(bind.ip());
    ensure!(
        !ip.is_unspecified()
            && !ip.is_multicast()
            && ip.is_ipv4() == bind.is_ipv4()
            && (bind.ip().is_unspecified() || ip == bind.ip()),
        "invalid workload advertisement"
    );
    ensure!(
        (Duration::from_millis(1)..=Duration::from_secs(60)).contains(&builder.drain),
        "invalid workload drain timeout"
    );
    let info = platform.node.info();
    let identity = WorkloadIdentity {
        node: info.node.clone(),
        lease_generation: info.lease_generation.clone(),
        namespace: builder.namespace.clone(),
        service: builder.service,
        capability,
        dependencies: required
            .iter()
            .map(|(label, r)| (label.clone(), r.name.capability_digest()))
            .collect(),
    };
    let domain = platform.domain.clone();
    let token = platform
        .node
        .services()
        .domain_token()
        .context("closed node")?;
    let limit = usize::from(builder.concurrency.get());
    let route = LeaseRoute::default();
    let (lifetime, owner) = watch::channel(None);
    let mut routers = BTreeMap::new();
    let dependencies = required
        .iter()
        .map(|(label, r)| {
            let target = format!("protobuf/{}", hex::encode(r.name.capability_digest()));
            routers.insert(target.clone(), Router::new(&builder.routing));
            (
                label.clone(),
                Dependency {
                    resolver: Route::Lease(route.clone(), target),
                    capability: r.capability,
                    domain: token.clone(),
                    calls: Arc::new(Semaphore::new(limit)),
                },
            )
        })
        .collect();
    let directory = Arc::new(ServiceDirectory {
        owner,
        dependencies,
    });
    let (ready, readiness) = watch::channel(true);
    let (stop, stopped) = watch::channel(false);
    let (control, commands) = mpsc::channel(32);
    let mut supervisor = Box::new(Supervisor {
        routing: builder.routing.clone(),
        routers,
        platform: *platform,
        identity,
        required,
        routes,
        route: route.clone(),
        bind,
        ip,
        drain: builder.drain,
        limit,
        readiness,
        disabled: Default::default(),
        listener: None,
        last_pin: None,
        expires: 0,
        deadline: 0,
    });
    let delay = match domain.run(Box::pin(supervisor.enroll())).await? {
        Ok(delay) => delay,
        Err(error) => {
            Box::pin(supervisor.stop())
                .await
                .context("failed to retire rejected workload")?;
            return Err(error);
        }
    };
    let owner = domain.spawn_detached("workload-enrollment", async move {
        let result = Box::pin(supervisor.supervise(delay, stopped, commands)).await;
        drop(lifetime);
        let stopped = Box::pin(supervisor.stop()).await;
        result.and(stopped)
    })?;
    Ok(Cellule {
        namespace: builder.namespace,
        labels: builder.labels,
        lease: Some(route),
        directory,
        group: None,
        ready,
        stop,
        owner,
        control: Some(Control(control)),
    })
}
