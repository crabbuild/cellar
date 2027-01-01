// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Two independently opened reader families. Changes happen between windows
//! on the same clients. Count foreground storage attempts per scheduled call.
use super::*;
use cellule::sdk::{FleetNamedService, FleetServiceResolver};

const CALLS: usize = 12;

struct Reader {
    app: Cellule,
    exact: FleetServiceResolver,
    named: FleetNamedService,
    typed: InventoryService,
    id: u8,
}

impl Reader {
    async fn start(f: &Fixture, hosts: &Platform, id: u8) -> Result<Self> {
        let catalog = Fixture::catalog(&f.domain, f.bucket.clone())?;
        let name = Service::<InventoryService>::name("commerce", "inventory")?;
        let app = Box::pin(
            hosts
                .builder_at(&catalog, id, "orders")
                .await?
                .dependency::<InventoryService>("inventory", hosts.caller.clone())
                .start(InventoryRegistration::service(hosts.handler("orders"))?),
        )
        .await?;
        let typed = app.service::<InventoryService>("inventory")?;
        let exact = FleetServiceResolver::new(
            &catalog,
            NodeId::new([2; 16])?,
            NonZeroU16::MIN,
            name.capability_digest(),
            hosts.caller.clone(),
            NonZeroU16::MIN,
        )?
        .with_shared_reads();
        let named = FleetNamedService::new(&catalog, name, hosts.caller.clone(), NonZeroU16::MIN);
        Ok(Self {
            app,
            exact,
            named,
            typed,
            id,
        })
    }

    async fn sample(&self, path: Path, request: &str) -> Result<u8> {
        let node = match path {
            Path::Exact => Box::pin(self.exact.connect(TIMEOUT)).await?.endpoint.node,
            Path::Named => Box::pin(self.named.connect(TIMEOUT)).await?.endpoint.node,
            Path::Generated => {
                let reply = self
                    .typed
                    .reserve_with_timeout(order(request), TIMEOUT)
                    .await?;
                ensure!(reply.request_id == request);
                return Ok(reply.instance.parse()?);
            }
        };
        let id = node.bytes()[0];
        ensure!(node.bytes() == [id; 16]);
        Ok(id)
    }

    async fn window(&self, providers: usize, mode: RaftDiscoveryMode, path: Path) -> Result<()> {
        let mut counts = [0usize; 4];
        let mut paired = 0;
        let mut attempts = 0;
        let mut durations = Vec::with_capacity(CALLS);
        for i in 0..CALLS {
            let request = format!("{}-{providers}-{mode:?}-{path:?}-{i}", self.id);
            let start = asyncrt::mono_ms();
            let (reply, reads) = fault::count_reads(self.sample(path, &request)).await;
            durations.push(asyncrt::mono_ms().saturating_sub(start));
            let instance = reply?;
            ensure!(instance >= 2 && usize::from(instance - 2) < providers);
            counts[usize::from(instance - 2)] += 1;
            let pins = reads.get(&Fixture::key("pin")).copied().unwrap_or(0);
            ensure!(reads.get(&Fixture::key("head")) == Some(&pins));
            // All calls need independent resolve and confirm. Only the first
            // two choices at a roster boundary may also rebuild the page.
            if i >= 2 || matches!(path, Path::Exact) {
                ensure!(
                    pins == 2,
                    "{request}: expected two verification cuts, saw {pins}"
                );
            } else {
                ensure!((2..=4).contains(&pins));
            }
            paired += pins;
            attempts += reads.values().sum::<usize>();
        }
        if matches!(path, Path::Exact) {
            ensure!(counts == [CALLS, 0, 0, 0]);
        } else {
            ensure!(counts[..providers].iter().all(|n| *n == CALLS / providers));
        }
        ensure!(counts.iter().sum::<usize>() == CALLS);
        durations.sort_unstable();
        eprintln!("verified_service_window reader={} mode={mode:?} path={path:?} providers={providers} scheduled={CALLS} completed={} distribution={counts:?} foreground_reads={attempts} pin_head_pairs={paired} max_ms={}",
            self.id,durations.len(),durations[CALLS-1]);
        Ok(())
    }
}

#[derive(Debug, Clone, Copy)]
enum Path {
    Exact,
    Named,
    Generated,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn independent_readers_verify_named_rpc_through_scale_and_fallback() -> Result<()> {
    Box::pin(run(Fixture::new().await?)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit owned RustFS endpoint, bucket and isolated prefix"]
async fn rustfs_independent_readers_verify_named_rpc_through_scale_and_fallback() -> Result<()> {
    let store = fault::Store::around(rustfs::outage_store("named-reader-cost", false)?);
    Box::pin(run(Fixture::with_store(store).await?)).await
}

async fn run(f: Fixture) -> Result<()> {
    let hosts = Platform::new()?;
    let first = Box::pin(Reader::start(&f, &hosts, 1)).await?;
    let second = Box::pin(Reader::start(&f, &hosts, 6)).await?;
    let mut services: Vec<Cellule> = Vec::new();
    let mut handlers = Vec::new();
    let mut scheduled = 0;
    for providers in [1usize, 4, 3] {
        while services.len() > providers {
            services.pop().unwrap().shutdown().await?;
        }
        while services.len() < providers {
            let id = services.len();
            let handler = hosts.handler(["2", "3", "4", "5"][id]);
            services.push(
                Box::pin(
                    hosts
                        .builder(&f, 2 + id as u8, "inventory")
                        .await?
                        .start(InventoryRegistration::service(handler.clone())?),
                )
                .await?,
            );
            handlers.push(handler);
        }
        for mode in [RaftDiscoveryMode::Active, RaftDiscoveryMode::TargetedOnly] {
            for app in services.iter().chain([&first.app, &second.app]) {
                app.boot().unwrap().set_discovery_mode(mode).await?;
            }
            for path in [Path::Exact, Path::Named, Path::Generated] {
                let (a, b) = f
                    .domain
                    .run(async {
                        // Keep both reader drivers off the test thread's poll
                        // frame, including the per-call object-store counters.
                        tokio::join!(
                            Box::pin(first.window(providers, mode, path)),
                            Box::pin(second.window(providers, mode, path))
                        )
                    })
                    .await?;
                a?;
                b?;
            }
            scheduled += 2 * CALLS;
            let executed: usize = handlers
                .iter()
                .map(|h| h.calls.load(Ordering::Acquire))
                .sum();
            ensure!(executed == scheduled);
        }
    }
    first.app.shutdown().await?;
    second.app.shutdown().await?;
    for service in services {
        service.shutdown().await?;
    }
    ensure!(f.catalog.read(TIMEOUT).await?.discovery_service_count() == 0);
    f.close().await;
    Ok(())
}
