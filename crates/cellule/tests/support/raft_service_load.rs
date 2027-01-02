// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Single-caller loopback control. Count verified assignments separately
//! from completed generated requests, including every scheduled failure.
use super::*;
use cellule::sdk::FleetServiceResolver;

const CALLS: usize = 120;

struct Instance {
    node: Cellule,
    handler: Arc<Inventory>,
    exact: FleetServiceResolver,
}

impl Instance {
    async fn start(f: &Fixture, hosts: &Platform, id: u8, name: &'static str) -> Result<Self> {
        let handler = hosts.handler(name);
        let exact = FleetServiceResolver::new(
            &f.catalog,
            NodeId::new([id; 16])?,
            NonZeroU16::MIN,
            Service::<InventoryService>::name("commerce", "inventory")?.capability_digest(),
            hosts.caller.clone(),
            NonZeroU16::MIN,
        )?
        .with_shared_reads();
        let node = Box::pin(
            hosts
                .builder(f, id, "inventory")
                .await?
                .start(InventoryRegistration::service(handler.clone())?),
        )
        .await?;
        Ok(Self {
            node,
            handler,
            exact,
        })
    }

    fn calls(&self) -> usize {
        self.handler.calls.load(Ordering::SeqCst)
    }
}

#[derive(Clone, Copy, Debug)]
enum Path {
    ExactConnect,
    NamedConnect,
    NamedRpc,
}

fn reads(f: &Fixture) -> (u64, u64) {
    let t = f.catalog.object_traffic();
    [t.authority, t.individual, t.batches]
        .into_iter()
        .fold((0, 0), |(ops, bytes), row| {
            (ops + row.gets + row.heads, bytes + row.read_bytes)
        })
}

async fn measure(
    f: &Fixture,
    orders: &Cellule,
    instances: &[Instance],
    mode: RaftDiscoveryMode,
    path: Path,
) -> Result<()> {
    let service = orders
        .discovery()
        .service::<InventoryService>("inventory")?;
    let inventory = orders.service::<InventoryService>("inventory")?;
    let boots: Vec<_> = instances.iter().map(|i| i.node.boot().unwrap()).collect();
    let expected = boots
        .iter()
        .map(|b| (b.node, b.boot))
        .collect::<BTreeMap<_, _>>();
    ensure!(service.watch().refresh(TIMEOUT).await?.unwrap().instances == expected);
    let baseline: Vec<_> = instances.iter().map(Instance::calls).collect();
    let mut hits = vec![0; instances.len()];
    let mut latency = Vec::with_capacity(CALLS);
    let mut first_error = None;
    let before = reads(f);
    let start = asyncrt::mono_us();
    for n in 0..CALLS {
        let at = asyncrt::mono_us();
        let result = async {
            let index = n % instances.len();
            let target = match path {
                Path::NamedRpc => {
                    let id = format!("{mode:?}-{}-{n}", instances.len());
                    let response = inventory.reserve(order(&id)).await?;
                    ensure!(response.request_id == id);
                    instances
                        .iter()
                        .position(|i| i.handler.name == response.instance)
                }
                Path::ExactConnect | Path::NamedConnect => {
                    let conn = if matches!(path, Path::ExactConnect) {
                        instances[index].exact.connect(TIMEOUT).await?
                    } else {
                        service.connect(TIMEOUT).await?
                    };
                    let ep = conn.endpoint;
                    let actual = boots.iter().position(|b| {
                        ep.node == b.node && ep.boot == b.boot && ep.process == b.process
                    });
                    ensure!(!matches!(path, Path::ExactConnect) || actual == Some(index));
                    actual
                }
            };
            target.ok_or_else(|| anyhow::anyhow!("unexpected instance"))
        }
        .await;
        match result {
            Ok(i) => {
                hits[i] += 1;
                latency.push(asyncrt::mono_us() - at);
            }
            Err(error) => {
                first_error.get_or_insert(error);
            }
        }
    }
    let elapsed = asyncrt::mono_us() - start;
    let after = reads(f);
    latency.sort_unstable();
    let percentile = |p: usize| {
        latency
            .get((latency.len() * p).div_ceil(100).saturating_sub(1))
            .copied()
    };
    eprintln!(
        "named discovery {}",
        serde_json::json!({
            "mode": mode,
            "path": format!("{path:?}"),
            "providers": instances.len(),
            "callers": 1,
            "shared_reads": true,
            "scheduled": CALLS,
            "verified": latency.len(),
            "failed": CALLS - latency.len(),
            "hits": hits,
            "elapsed_us": elapsed,
            "p50_us": percentile(50),
            "p95_us": percentile(95),
            "p99_us": percentile(99),
            "get_head": after.0 - before.0,
            "read_bytes": after.1 - before.1,
        })
    );
    if let Some(error) = first_error {
        return Err(error);
    }
    for (i, instance) in instances.iter().enumerate() {
        ensure!(
            hits[i] == CALLS / instances.len(),
            "uneven assignments {hits:?}"
        );
        let dispatches = if matches!(path, Path::NamedRpc) {
            hits[i]
        } else {
            0
        };
        ensure!(instance.calls() == baseline[i] + dispatches);
    }
    Ok(())
}

async fn compare(f: &Fixture, orders: &Cellule, instances: &[Instance]) -> Result<()> {
    for mode in [RaftDiscoveryMode::Active, RaftDiscoveryMode::TargetedOnly] {
        for node in std::iter::once(orders).chain(instances.iter().map(|i| &i.node)) {
            node.boot().unwrap().set_discovery_mode(mode).await?;
        }
        for path in [Path::ExactConnect, Path::NamedConnect, Path::NamedRpc] {
            f.domain
                .run(measure(f, orders, instances, mode, path))
                .await??;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "live loopback RPC measurement"]
async fn named_rpc_across_scale_out_and_withdrawal() -> Result<()> {
    let f = Fixture::new().await?;
    let hosts = Platform::new()?;
    let orders = Box::pin(hosts.caller(&f)).await?;
    let mut instances = Vec::new();
    let trial = async {
        for (id, name) in [(2, "one"), (3, "two"), (4, "three"), (5, "four")] {
            instances.push(Box::pin(Instance::start(&f, &hosts, id, name)).await?);
            if instances.len() == 1 {
                compare(&f, &orders, &instances).await?;
            }
        }
        compare(&f, &orders, &instances).await?;
        instances.remove(0).node.shutdown().await?;
        compare(&f, &orders, &instances).await
    }
    .await;
    let mut cleanup = orders.shutdown().await;
    for instance in instances {
        cleanup = cleanup.and(instance.node.shutdown().await);
    }
    f.close().await;
    trial.and(cleanup)
}
