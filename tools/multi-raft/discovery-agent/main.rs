// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One disposable ordinary Fleet participant per process. Commands arrive
//! only over the controller's inherited stdin. All sockets bind loopback.
mod identity;
mod store;

#[allow(dead_code)]
#[path = "../../../crates/cellule/tests/support/html.rs"]
mod fixture;
#[allow(dead_code)]
#[path = "../../rpc/fixtures/discovery-generated/rust/commerce.v1.rs"]
mod generated;
#[allow(dead_code, clippy::disallowed_methods)]
#[path = "../../../crates/cellule/tests/support/node_fixture.rs"]
mod node_fixture;

use anyhow::{ensure, Context as _, Result};
use cellule::{asyncrt, bucket::Bucket, sdk::*};
use generated::{
    InventoryRegistration, InventoryService, InventoryServiceHandler, ReserveRequest,
    ReserveResponse,
};
use serde::Deserialize;
use serde_json::{json, Value};
use std::{
    io::{self, Write},
    path::Path,
    sync::Arc,
    time::Duration,
};
use tokio::io::{AsyncBufReadExt, BufReader};

struct Inventory {
    generation: String,
    requests: parking_lot::Mutex<Vec<String>>,
}

impl InventoryServiceHandler for Inventory {
    fn reserve(
        self: Arc<Self>,
        _: ServiceCaller,
        request: ReserveRequest,
    ) -> rpc::HandlerFuture<ReserveResponse> {
        Box::pin(async move {
            self.requests.lock().push(request.request_id.clone());
            // The controller observes entry, then kills this process before
            // the reply. The caller must surface an unknown outcome.
            if request.request_id == "interrupt-after-entry" {
                return std::future::pending().await;
            }
            Ok(ReserveResponse {
                request_id: request.request_id,
                instance: self.generation.clone(),
            })
        })
    }
}

#[derive(Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
enum Command {
    Status,
    Gossip { enabled: bool },
    Ready { enabled: bool },
    Outage { enabled: bool },
    Call { id: String },
    Burst { ids: Vec<String> },
    Receipts,
    Stop,
}

fn emit(value: Value) -> Result<()> {
    let mut out = io::stdout().lock();
    serde_json::to_writer(&mut out, &value)?;
    writeln!(out)?;
    out.flush()?;
    Ok(())
}

struct Agent {
    node: Node,
    inventory: Arc<Inventory>,
    client: Option<InventoryService>,
    meter: Arc<store::Meter>,
    gossip: Arc<FleetLeaseDiscovery>,
}

impl Agent {
    async fn call(&self, id: String) -> Result<Value> {
        let client = self.client.as_ref().context("provider cannot call")?;
        let start = asyncrt::mono_us();
        let response = client
            .reserve(ReserveRequest {
                request_id: id,
                product_id: "local".into(),
                quantity: 1,
            })
            .await;
        let elapsed = asyncrt::mono_us().saturating_sub(start);
        Ok(match response {
            Ok(value) => {
                json!({"id":value.request_id, "generation":value.instance, "us":elapsed})
            }
            Err(error) => {
                json!({"error":error.code(), "outcome":error.outcome(), "us":elapsed})
            }
        })
    }

    async fn command(&mut self, cmd: Command) -> Result<Value> {
        match cmd {
            Command::Status => {
                return Ok(json!({
                    "status": format!("{:?}", self.node.lease_discovery_status()),
                    "session": self.gossip.published_session().map(hex::encode),
                    "peers": self.gossip.observed_peers(),
                    "inbound": self.gossip.last_inbound_session().map(|(name, nonce)| (name, hex::encode(nonce))),
                    "attempts": self.meter.snapshot(),
                }))
            }
            Command::Gossip { enabled } => {
                self.node
                    .set_lease_discovery(enabled.then(|| self.gossip.clone()))
                    .await?;
            }
            Command::Ready { enabled } => self.node.set_service_ready("inventory", enabled).await?,
            Command::Outage { enabled } => self.meter.outage(enabled),
            Command::Call { id } => return self.call(id).await,
            Command::Burst { ids } => {
                ensure!((2..=32).contains(&ids.len()), "invalid burst width");
                let results =
                    futures_util::future::try_join_all(ids.into_iter().map(|id| self.call(id)))
                        .await?;
                return Ok(Value::Array(results));
            }
            Command::Receipts => {
                return Ok(json!({"requests":std::mem::take(&mut *self.inventory.requests.lock())}))
            }
            Command::Stop => anyhow::bail!("stop must join the node"),
        }
        Ok(json!({"ok":true}))
    }

    async fn serve(&mut self) -> Result<()> {
        emit(
            json!({"node": self.node.info().node, "generation":self.inventory.generation, "pid":asyncrt::process_tag()}),
        )?;
        let mut input = BufReader::new(tokio::io::stdin()).lines();
        while let Some(line) = input.next_line().await? {
            let cmd = serde_json::from_str(&line)?;
            if matches!(cmd, Command::Stop) {
                return Ok(());
            }
            emit(self.command(cmd).await?)?;
        }
        anyhow::bail!("controller disconnected")
    }
}

async fn run(
    root: &Path,
    count: usize,
    callers: usize,
    slot: usize,
    active: bool,
    identity: identity::Identity,
    mut bucket: Bucket,
) -> Result<()> {
    let core = node_fixture::Executor::new("discovery-agent")?;
    let meter = store::Meter::install(&mut bucket);
    let name = format!("node-{}", if slot == count { callers } else { slot });
    let (mut config, mut services) = node_fixture::inputs(
        &name,
        &root.join(format!("data-{slot}")),
        &core,
        Some(bucket),
        0,
    )
    .await?;
    config.actor.lease_ttl_ms = 3000;
    config.startup.recovery_retry_backoff = Duration::from_secs(3);
    config.maintenance.fleet_sample_period = Duration::from_millis(250);
    services
        .fleet
        .as_mut()
        .context("missing Fleet")?
        .replication
        .flush_interval = Duration::from_millis(300);
    let apps = CompiledApplications::default().register("embedded-node", "test", || {
        Ok(Arc::new(Registry::new(|_, _| {
            Box::pin(async { Ok(Output::Done) })
        })))
    })?;
    let mut node = Box::pin(Node::start(
        config,
        services,
        fixture::graph("embedded-node", "", vec![]),
        apps,
    ))
    .await?;
    node_fixture::ready(&node).await?;
    if active {
        node.set_lease_discovery(Some(identity.gossip.clone()))
            .await?;
    }
    let inventory = Arc::new(Inventory {
        generation: node.info().lease_generation.clone(),
        requests: Default::default(),
    });
    let config = FleetServiceBindings::new(identity.service);
    let grants = if slot < callers {
        config.import_rpc::<InventoryService>("commerce", "inventory", identity.peers)?
    } else {
        config
            .listen("127.0.0.1:0".parse()?, "localhost")?
            .export_rpc(
                "commerce",
                "inventory",
                "inventory",
                InventoryRegistration::service(inventory.clone())?,
                identity.peers,
            )?
    };
    Box::pin(node.set_fleet_services(Some(grants))).await?;
    let client = (slot < callers)
        .then(|| node.fleet_service::<InventoryService>("inventory"))
        .transpose()?;
    let mut agent = Agent {
        node,
        inventory,
        client,
        meter,
        gossip: identity.gossip,
    };
    let result = Box::pin(agent.serve()).await;
    let outcome = Box::pin(agent.node.shutdown(ShutdownMode::Handoff)).await?;
    let NodeOutcome::Stopped(report) = outcome else {
        anyhow::bail!("node did not stop gracefully");
    };
    result?;
    emit(json!({
        "stopped": report.ingress_drained && report.application_work_drained
            && report.cells_drained && report.pending_application_events == 0
            && report.pending_dispatches == 0 && !report.deadline_elapsed && !report.drain_timed_out,
        "log_quiesced": report.log_quiesced,
        "durability_closed": report.local_durability_closed,
    }))
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    // Reserve stdout for the controller protocol, including during startup.
    tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_max_level(tracing::Level::WARN)
        .init();
    let args: Vec<_> = std::env::args().collect();
    ensure!(
        args.len() >= 4,
        "expected action, private directory, participant count"
    );
    let root = Path::new(&args[2]);
    let count = args[3].parse()?;
    ensure!((3..=32).contains(&count), "invalid local participant count");
    if args[1] == "provision" {
        return identity::provision(root, count);
    }
    ensure!(
        args.len() == 6 && matches!(args[1].as_str(), "active" | "targeted"),
        "expected mode, private directory, count, callers, slot"
    );
    let callers = args[4].parse()?;
    let slot = args[5].parse()?;
    ensure!(
        (1..count - 1).contains(&callers) && slot <= count,
        "invalid inventory"
    );
    let identity = identity::load(root, count, callers, slot)?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(Box::pin(run(
            root,
            count,
            callers,
            slot,
            args[1] == "active",
            identity,
            store::open(root)?,
        )))
        .await;
    domain.shutdown().await;
    result?
}
