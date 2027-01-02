// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A generation owns one application listener. Instance admission stops
//! locally before conditional withdrawal, even when storage is unavailable.
use super::*;
use futures_util::{stream::FuturesUnordered, StreamExt};
use tokio::{net::TcpListener, sync::watch};

pub(crate) struct Host {
    pub(crate) directory: Arc<Directory>,
    pub(crate) services: Arc<rpc::ServiceDirectory>,
    _lifetime: watch::Sender<Option<crate::raft::discovery::FleetServiceBoot>>,
    pub(crate) stop: watch::Sender<bool>,
    task: Option<asyncrt::TaskHandle<Result<()>>>,
}

impl Host {
    pub(crate) async fn start(
        bucket: Bucket,
        app: AppHandle,
        config: FleetServiceBindings,
        pending: &mut Option<Self>,
    ) -> Result<()> {
        let generation = app
            .runtime
            .as_ref()
            .context("Fleet service runtime absent")?
            .generation();
        ensure!(
            generation.id() != 0 && app.ready(),
            "Fleet service node unavailable"
        );
        while ownership_store::live_lease().is_none() {
            ensure!(app.ready(), "Fleet service node unavailable");
            asyncrt::sleep(Duration::from_millis(25)).await;
        }
        let local = Process::for_node(&app)?;
        local.verify(&bucket).await?;
        let scope = |target: &str| {
            app.peer_auth.raft_tag(
                ALPN,
                &[
                    bucket.name.as_bytes(),
                    bucket.prefix.as_bytes(),
                    target.as_bytes(),
                ],
            )
        };
        let mut imports = BTreeMap::new();
        use rand::RngCore;
        let mut rng = asyncrt::rng("fleet-service-selection");
        let outbound = if config.policy.is_some() {
            config.limit
        } else {
            CONCURRENCY / 2
        };
        for (target, providers) in config.imports {
            ensure!(
                generation.fleet_targets.contains(&target)
                    || config.rpc.values().any(|(key, _)| key == &target),
                "undeclared Fleet service import"
            );
            imports.insert(
                target.clone(),
                Import {
                    selection: Default::default(),
                    router: config
                        .routers
                        .get(&target)
                        .cloned()
                        .unwrap_or_else(|| crate::discovery::routing::Router::new(&config.routing)),
                    scope: scope(&target),
                    providers,
                    calls: Arc::new(Semaphore::new(outbound)),
                    turn: AtomicUsize::new(rng.next_u32() as usize),
                    empty_roots: AtomicUsize::new(0),
                    offsets: std::array::from_fn(|_| AtomicUsize::new(rng.next_u32() as usize)),
                },
            );
        }
        let (client, server) = config.credentials.worker_tls(ALPN);
        let mut instances = BTreeMap::new();
        let mut socket = None;
        if !config.exports.is_empty() {
            let (bind, name) = config.listener.context("missing Fleet service listener")?;
            let listener = TcpListener::bind(bind).await?;
            let mut address = listener.local_addr()?;
            if let Some(ip) = config.advertise {
                address.set_ip(ip);
            }
            let leaf = config.credentials.fingerprint();
            wire::preflight(&client, &server, &name, leaf).await?;
            for (instance, export) in config.exports {
                if let Handler::Worker(script) = &export.handler {
                    ensure!(
                        generation.service(script).is_some() && !script.starts_with(PREFIX),
                        "Fleet service requires a local Worker"
                    );
                }
                let endpoint = Endpoint {
                    scope: scope(&export.target.0),
                    instance: instance.clone(),
                    process: local.clone(),
                    deployment: generation.id(),
                    address,
                    name: name.clone(),
                    leaf,
                    expires_ms: config.policy.as_ref().map(|p| p.expires_ms),
                };
                instances.insert(
                    instance,
                    Instance {
                        export,
                        endpoint,
                        published: Default::default(),
                        active: AtomicBool::new(false),
                        slots: Semaphore::new(config.limit),
                    },
                );
            }
            socket = Some(listener);
        }
        ensure!(
            !instances.is_empty() || !imports.is_empty(),
            "empty Fleet service configuration"
        );
        let directory = Arc::new(Directory {
            verification: Default::default(),
            split_depth: config.split_depth,
            limit: config.limit,
            drain: config.drain,
            policy: config.policy,
            generation: generation.id(),
            bucket,
            local,
            client,
            server,
            imports,
            instances,
            calls: Arc::new(Semaphore::new(config.limit)),
            closed: AtomicBool::new(false),
        });
        let (stop, stopped) = watch::channel(false);
        let (lifetime, owner) = watch::channel(None);
        let services = Arc::new(rpc::ServiceDirectory::leased(
            owner, &directory, config.rpc, outbound,
        )?);
        // Keep the nonces on the node even if publication or cleanup is
        // cancelled. Only a fully started host becomes available to callers.
        let host = pending.insert(Host {
            services: services.clone(),
            _lifetime: lifetime,
            directory: directory.clone(),
            stop,
            task: None,
        });
        for id in directory.instances.keys() {
            if config.disabled.contains(id) {
                continue;
            }
            host.ready(id, true).await?;
        }
        if let Some(listener) = socket {
            let owner = directory.clone();
            host.task = Some(asyncrt::try_spawn(async move {
                let result = owner.serve(listener, app, services, stopped).await;
                owner.closed.store(true, Ordering::Release);
                result
            })?);
        }
        *generation.fleet_services.write() = Arc::downgrade(&directory);
        Ok(())
    }

    async fn withdraw_publication(&self, instance: &Instance) -> Result<()> {
        let prior = instance.published.read().clone();
        if let Some(row) = prior {
            self.directory.change(&row, false).await?;
            instance.published.write().take();
        }
        Ok(())
    }

    pub(crate) async fn ready(&self, id: &str, ready: bool) -> Result<()> {
        let instance = self
            .directory
            .instances
            .get(id)
            .context("unknown Fleet service instance")?;
        if ready {
            self.directory.check()?;
            if instance.active.load(Ordering::Acquire) {
                return Ok(());
            }
            // A cancelled enable or failed withdrawal can leave a live row
            // behind. Retire that exact nonce before allocating another.
            self.withdraw_publication(instance).await?;
            let row = instance.endpoint.issue()?;
            // Record the nonce before CAS. Cancellation or a lost response
            // must leave enough information for a subsequent withdrawal.
            *instance.published.write() = Some(row.clone());
            self.directory.change(&row, true).await?;
            row.confirm(&self.directory.bucket).await?;
            self.directory.check()?;
            instance.active.store(true, Ordering::Release);
        } else {
            instance.active.store(false, Ordering::Release);
            self.withdraw_publication(instance).await?;
            // A drained instance has no admitted calls left when this returns.
            let _drain = instance
                .slots
                .acquire_many(self.directory.limit as u32)
                .await?;
        }
        Ok(())
    }

    async fn withdraw(&self) -> Result<()> {
        let mut result = Ok(());
        for id in self.directory.instances.keys() {
            if let Err(error) = self.ready(id, false).await {
                result = Err(error.context("Fleet service withdrawal unconfirmed"));
            }
        }
        result
    }

    pub(crate) async fn stop(&mut self) -> Result<()> {
        self.directory.closed.store(true, Ordering::Release);
        self.stop.send_replace(true);
        let joined = if let Some(task) = &mut self.task {
            let result = task.await;
            self.task = None;
            result
                .map_err(anyhow::Error::from)
                .and_then(|result| result)
        } else {
            Ok(())
        };
        let withdrawn = asyncrt::timeout(Duration::from_secs(10), self.withdraw()).await?;
        joined.and(withdrawn)
    }
}

impl Drop for Host {
    fn drop(&mut self) {
        self.directory.closed.store(true, Ordering::Release);
        self.stop.send_replace(true);
    }
}

impl Directory {
    async fn serve(
        &self,
        listener: TcpListener,
        app: AppHandle,
        services: Arc<rpc::ServiceDirectory>,
        mut stop: watch::Receiver<bool>,
    ) -> Result<()> {
        let mut calls = FuturesUnordered::new();
        loop {
            if *stop.borrow() {
                break;
            }
            asyncrt::select! {
                _=stop.changed()=>break,
                socket=listener.accept(), if calls.len()<self.limit*2=>{
                    let (socket,_)=socket?;
                    calls.push(asyncrt::timeout(Duration::from_secs(60),self.accept(&app,services.clone(),socket)));
                },
                Some(_)=calls.next(), if !calls.is_empty()=>{},
            }
        }
        asyncrt::timeout(self.drain, async { while calls.next().await.is_some() {} })
            .await
            .context("Fleet service drain timed out")?;
        Ok(())
    }
}
