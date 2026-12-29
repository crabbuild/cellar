// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
#[path = "cell_queue_contract.rs"]
mod contract;

enum Recovery {
    #[cfg(test)]
    Live,
    #[cfg(test)]
    Preserve,
    RustFs,
}

impl Recovery {
    fn restart(&self) -> bool {
        match self {
            #[cfg(test)]
            Self::Live => false,
            #[cfg(test)]
            Self::Preserve => true,
            Self::RustFs => true,
        }
    }
}

fn qualification_bucket() -> Result<Bucket> {
    let endpoint: std::net::SocketAddr = std::env::var("CELLULE_QUEUE_RUSTFS")?.parse()?;
    let bucket = std::env::var("CELLULE_QUEUE_BUCKET")?;
    ensure!(
        endpoint.ip().is_loopback() && bucket.starts_with("primitive-"),
        "private loopback fixture required"
    );
    Bucket::open(
        &bucket,
        Some(&format!("http://{endpoint}")),
        "us-east-1",
        Some(cellule::bucket::StaticCredentials {
            access_key_id: std::env::var("CELLULE_QUEUE_ACCESS")?,
            secret_access_key: std::env::var("CELLULE_QUEUE_SECRET")?,
            session_token: None,
        }),
        Some("cell-queue-qualification"),
    )
}

async fn lease_expiry(bucket: &Bucket, node: &Node) -> Result<u64> {
    let info = node.info();
    let (bytes, _) = bucket
        .get(&format!("nodes/{}.json", info.node))
        .await?
        .context("missing node lease")?;
    let record: serde_json::Value = serde_json::from_slice(&bytes)?;
    ensure!(
        record["generation"].as_str() == Some(info.lease_generation.as_str()),
        "lease generation changed for {}",
        info.node
    );
    record["expires_ms"].as_u64().context("node lease expiry")
}

// A fast redelivery can finish before a single renewal. Cross the stored
// authority boundary without sending a request to the application.
async fn verify_renewal(bucket: &Bucket, node: &Node) -> Result<()> {
    let initial = lease_expiry(bucket, node).await?;
    let remaining = initial.saturating_sub(cellule::ownership_store::now_ms());
    ensure!(
        remaining > 0,
        "expired initial lease for {}",
        node.info().node
    );
    // Tokio sleeps use monotonic time. Cross the stored wall-clock
    // boundary before reading the successor lease. The outer recovery
    // deadline bounds this wait even across a backward clock step.
    let mut delay = remaining;
    while delay != 0 {
        tokio::time::sleep(Duration::from_millis(delay)).await;
        delay = initial.saturating_sub(cellule::ownership_store::now_ms());
    }
    let renewed = lease_expiry(bucket, node).await?;
    let now = cellule::ownership_store::now_ms();
    ensure!(
        now >= initial && renewed > now,
        "no live renewal for {} across expiry {initial} at {now}, observed {renewed}",
        node.info().node
    );
    ensure!(
        node.is_ready().await?,
        "node {} not ready after renewal",
        node.info().node
    );
    Ok(())
}

async fn preserve(node: Node) -> Result<()> {
    let name = node.info().node.clone();
    let outcome = node.shutdown(ShutdownMode::Preserve).await?;
    let NodeOutcome::Stopped(report) = outcome else {
        anyhow::bail!("{name} failed to stop: {outcome:?}");
    };
    ensure!(
        report.clean_reload_prepared && report.local_durability_closed && report.cells_drained,
        "{name} did not preserve its state: {report:?}"
    );
    Ok(())
}

#[cfg(test)]
async fn exercise(fleet: bool, recovery: Recovery) -> Result<()> {
    let attempts = run(fleet, recovery, None).await?;
    ensure!(attempts == [1, 2, 3, 1], "queue deliveries {attempts:?}");
    Ok(())
}

async fn run(
    fleet: bool,
    recovery: Recovery,
    guest: Option<Arc<dyn Application>>,
) -> Result<Vec<u32>> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain
        .run(async {
            let root = tempfile::tempdir()?;
            let bucket = match recovery {
                Recovery::RustFs => qualification_bucket()?,
                #[cfg(test)]
                Recovery::Live | Recovery::Preserve => {
                    Bucket::open_dev(&root.path().join("queue.sqlite"))?
                }
            };
            let core = Executor::new("cell-queue-core")?;
            let observed = Arc::new(contract::Observed::default());
            let remote = matches!(recovery, Recovery::RustFs);
            let start_node = |name: &'static str| {
                let observed = observed.clone();
                let guest = guest.clone();
                let bucket = bucket.clone();
                let dir = root.path().join(name);
                let core = &core;
                async move {
                    let (mut config, mut services) =
                        inputs(name, &dir, core, Some(bucket), 0).await?;
                    if remote {
                        use_remote_store_lease(&mut config);
                        // The local fixture refreshes the shared capacity object every 50 ms.
                        // Use the embedded host's sampling cadence for the remote store.
                        config.maintenance.fleet_sample_period =
                            NodeMaintenancePolicy::default().fleet_sample_period;
                    }
                    let config_fleet = services.fleet.as_mut().context("missing fleet")?;
                    config_fleet.fleet_durability = fleet;
                    if fleet {
                        config_fleet.replication.flush_interval = Duration::from_millis(300);
                    }
                    let app = CompiledApplications::default().register(
                        "embedded-node",
                        "test",
                        move || {
                            let app = if let Some(handler) = guest.clone() {
                                let registry = Registry::new(move |context, invocation| {
                                    handler.clone().invoke(context, invocation)
                                });
                                contract::register(registry, false, observed.clone())?
                            } else {
                                contract::application(false, observed.clone())?
                            };
                            Ok(Arc::new(app))
                        },
                    )?;
                    Node::start(config, services, graph(), app).await
                }
            };
            let mut owner = Some(start_node("queue-owner").await?);
            let mut peer = None;
            let mut result = async {
                if fleet {
                    peer = Some(start_node("queue-peer").await?);
                }
                let node = owner.as_ref().context("initial owner")?;
                ready(node).await?;
                let client = client()?;
                if let Some(peer) = &peer {
                    ready(peer).await?;
                    tokio::time::timeout(Duration::from_secs(12), async {
                        loop {
                            let (bytes, _) = bucket
                                .get("nodes/queue-owner.json")
                                .await?
                                .context("owner record")?;
                            let record: serde_json::Value = serde_json::from_slice(&bytes)?;
                            if record["log"]["state"] == "open"
                                && record["log"]["ensemble"]
                                    .as_array()
                                    .is_some_and(|v| !v.is_empty())
                            {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(50)).await;
                        }
                        // Node health and an open log do not imply that the
                        // Account runtime has opened its replicated database.
                        // Keep the cold probe inside the same readiness budget.
                        if remote {
                            loop {
                                let reply =
                                    call(&client, node, reqwest::Method::GET, "/ready").await?;
                                if reply == "true" {
                                    break;
                                }
                                ensure!(reply == "false", "invalid queue readiness response");
                                tokio::time::sleep(Duration::from_millis(100)).await;
                            }
                        }
                        Ok::<_, anyhow::Error>(())
                    })
                    .await
                    .context("waiting for the Fleet witness and queue owner")??;
                }
                ensure!(call(&client, node, reqwest::Method::POST, "/start").await? == "true");
                tokio::time::timeout(Duration::from_secs(12), observed.claimed.notified())
                    .await
                    .context("first queue claim")?;
                if recovery.restart() {
                    preserve(owner.take().context("queue owner")?).await?;
                    ensure!(!observed.has_retried(), "retry preceded owner restart");
                    owner = Some(start_node("queue-owner").await?);
                    ready(owner.as_ref().context("replacement owner")?).await?;
                }
                // No business request may drive recovery.
                let current = owner.as_ref().context("current owner")?;
                tokio::time::timeout(Duration::from_secs(18), async {
                    if remote {
                        if let Some(peer) = &peer {
                            tokio::try_join!(
                                verify_renewal(&bucket, current),
                                verify_renewal(&bucket, peer)
                            )?;
                        } else {
                            verify_renewal(&bucket, current).await?;
                        }
                    }
                    observed.done.notified().await;
                    Ok::<_, anyhow::Error>(())
                })
                .await
                .context("queue redelivery and lease renewal")??;
                ensure!(call(&client, current, reqwest::Method::GET, "/read").await? == "true");
                if fleet {
                    let (bytes, _) = bucket
                        .get("nodes/queue-owner.json")
                        .await?
                        .context("owner record")?;
                    let record: serde_json::Value = serde_json::from_slice(&bytes)?;
                    ensure!(
                        record["log"]["may_have_fleet_acks"] == true,
                        "fleet acknowledgements were never activated"
                    );
                }
                let attempts = observed.attempts.lock().unwrap().clone();
                Ok::<_, anyhow::Error>(attempts)
            }
            .await;
            // Join both nodes even when one has already fenced or failed.
            for node in [owner, peer].into_iter().flatten() {
                let closed = preserve(node).await;
                result = result.and_then(|attempts| closed.map(|()| attempts));
            }
            result
        })
        .await;
    domain.shutdown().await;
    result?
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cell_queue_fleet() -> Result<()> {
    exercise(true, Recovery::Live).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cell_queue_bucket() -> Result<()> {
    exercise(false, Recovery::Live).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cell_queue_fleet_recovers_unsettled_claim() -> Result<()> {
    exercise(true, Recovery::Preserve).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cell_queue_bucket_recovers_unsettled_claim() -> Result<()> {
    exercise(false, Recovery::Preserve).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the disposable loopback store in tools/multi-raft/cell_queue_rustfs.py"]
async fn cell_queue_fleet_rustfs() -> Result<()> {
    exercise(true, Recovery::RustFs).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the disposable loopback store in tools/multi-raft/cell_queue_rustfs.py"]
async fn cell_queue_bucket_rustfs() -> Result<()> {
    exercise(false, Recovery::RustFs).await
}

// The Docker slot is one native test process with a private store. Both
// embedded nodes of a Fleet deployment share its measured CPU/memory limit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a primitive runner Docker slot and private loopback RustFS"]
async fn ordinary_deployment() -> Result<()> {
    deployment(None).await
}

pub(super) async fn deployment(guest: Option<(&str, Arc<dyn Application>)>) -> Result<()> {
    let backend = std::env::var("CELLULE_QUEUE_BACKEND")?;
    ensure!(matches!(backend.as_str(), "bucket" | "fleet"));
    let directory = Path::new("/data");
    let input = directory.join("request");
    tokio::time::timeout(Duration::from_secs(90), async {
        while !input.try_exists()? {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await??;
    let request = tokio::fs::read_to_string(input).await?;
    ensure!(request.len() == 32 && request.bytes().all(|b| b.is_ascii_hexdigit()));
    let registry = contract::application(false, Arc::default())?;
    ensure!(registry.cell_queue_policy("Account", "jobs").is_some());
    contract::application(true, Arc::default())?;
    let adapter = guest.as_ref().map(|(name, _)| *name);
    let attempts = run(
        backend == "fleet",
        Recovery::RustFs,
        guest.map(|(_, app)| app),
    )
    .await?;
    let response = serde_json::json!({
        "request":request, "bucket":std::env::var("CELLULE_QUEUE_BUCKET")?,
        "backend":backend, "attempts":attempts, "adapter":adapter,
    });
    tokio::fs::write(directory.join("pending"), serde_json::to_vec(&response)?).await?;
    tokio::fs::rename(directory.join("pending"), directory.join("response")).await?;
    Ok(())
}
