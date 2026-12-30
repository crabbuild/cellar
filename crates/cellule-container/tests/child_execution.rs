// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Authenticated child routing and exact Engine deletion through a running host.
#![allow(clippy::disallowed_methods)]
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{containers::*, *};
use cellule_container::{ChildExecutor, Native};
use serde_json::{json, Value};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

#[path = "../../cellule-javascript/tests/support/native.rs"]
mod native;
#[path = "support/native_engine.rs"]
mod peer;
#[path = "../../cellule/tests/support/store_outage.rs"]
mod store_outage;

struct App {
    executor: Arc<ChildExecutor>,
    factories: Arc<AtomicUsize>,
}

struct Root;

impl Application for App {
    fn sandbox_executor(&self, class: &str) -> Option<Arc<dyn SandboxExecutor>> {
        (class == "Sandbox").then(|| self.executor.clone() as Arc<dyn SandboxExecutor>)
    }

    fn supports_cell(&self, class: &str) -> bool {
        class == "Parent"
    }

    fn create_cell(&self, _: Context, identity: &CellIdentity) -> Result<Arc<dyn Cell>> {
        if identity.class == "Sandbox" {
            self.factories.fetch_add(1, Ordering::SeqCst);
            anyhow::bail!("sandbox must not enter application factory");
        }
        Ok(Arc::new(Root))
    }

    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            Ok(Output::Http(
                context
                    .namespace("PARENTS")?
                    .get_by_name("alice")
                    .fetch(&context, request)
                    .await?,
            ))
        })
    }
}

impl Cell for Root {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                anyhow::bail!("cleanup must not call the application alarm");
            };
            let catalog = SandboxCatalog::open(&context)?;
            let path = request.url.rsplit('/').next().unwrap();
            let value = match path {
                "managed" => {
                    let mut parts = request.url.rsplit('/');
                    let action = parts.nth(1).unwrap();
                    let name = parts.next().unwrap();
                    let child = if action == "open" || action == "try-open" {
                        let result = catalog
                            .start_child(&context, name, "SANDBOXES", json!({"options":{}}))
                            .await;
                        if action == "try-open"
                            && result.as_ref().is_err_and(|e| {
                                e.downcast_ref::<SandboxFailure>()
                                    .is_some_and(|e| e.kind == SandboxFailureKind::Capacity)
                            })
                        {
                            return Ok(Output::Http(
                                http::Response::from_json(&false)?.into_http(&context)?,
                            ));
                        }
                        result?
                    } else {
                        catalog.get(&context, name)?.unwrap()
                    };
                    if action == "retire" {
                        ensure!(
                            catalog.destroy_child(&context, &child).await?.state
                                == SandboxAllocationState::Deleted
                        );
                        json!(true)
                    } else {
                        let mut input =
                            json!({"execution_id":"step", "manifest_digest":"a".repeat(64)});
                        let op = match action {
                            "open" | "try-open" => "container.capabilities".to_string(),
                            "submit" | "try-submit" | "conflict" => {
                                let command = if action == "try-submit" {
                                    "submit"
                                } else {
                                    action
                                };
                                input["cmd"] = json!(["echo", command]);
                                "container.execution.submit".into()
                            }
                            "foreign" => {
                                input["manifest_digest"] = json!("b".repeat(64));
                                "container.execution.cancel".into()
                            }
                            "read" | "skip" => {
                                input["cursor"] = json!(u64::from(action == "skip"));
                                "container.execution.read".into()
                            }
                            "ack" | "bad-ack" => {
                                input["sequence"] = json!(1);
                                input["chunk_digest"] = json!("7e6b710b765404cccbad9eedcff7615fc37b269d6db12cd81a58be541d93083c");
                                input["commit_digest"] = json!(if action == "ack" {
                                    "c".repeat(64)
                                } else {
                                    "bad".into()
                                });
                                "container.execution.ack".into()
                            }
                            _ => format!("container.execution.{action}"),
                        };
                        if matches!(action, "open" | "try-open") {
                            input = json!({});
                        }
                        let result = catalog.execute_child(&context, &child, &op, input).await;
                        if action == "try-submit"
                            && result.as_ref().is_err_and(|e| {
                                e.downcast_ref::<SandboxFailure>()
                                    .is_some_and(|e| e.kind == SandboxFailureKind::Capacity)
                            })
                        {
                            json!("capacity")
                        } else if matches!(action, "conflict" | "skip" | "bad-ack" | "foreign") {
                            ensure!(result
                                .unwrap_err()
                                .downcast_ref::<SandboxFailure>()
                                .is_some_and(|e| e.kind == SandboxFailureKind::Refused));
                            json!(true)
                        } else {
                            result?
                        }
                    }
                }
                "start" | "duplicate" => {
                    let first = catalog
                        .start_child(&context, "build", "SANDBOXES", json!({"options":{}}))
                        .await?;
                    let second = catalog
                        .start_child(&context, "preview", "SANDBOXES", json!({"options":{}}))
                        .await?;
                    ensure!(first.execution_scope != second.execution_scope);
                    let capabilities = catalog
                        .execute_child(&context, &first, "container.capabilities", json!({}))
                        .await?;
                    ensure!(
                        capabilities["max_body_bytes"] == 65536
                            && capabilities["max_resources"] == 0
                    );
                    ensure!(!capabilities["operations"]
                        .as_array()
                        .unwrap()
                        .contains(&json!("container.execution.submit")));
                    ensure!(catalog.execute_child(&context, &first, "container.execution.submit",
                        json!({"execution_id":"step","manifest_digest":"a".repeat(64),"cmd":["true"]})).await.is_err());
                    ensure!(catalog
                        .execute_child(
                            &context,
                            &first,
                            "container.exec",
                            json!({"options":{"cmd":["sh"]}})
                        )
                        .await
                        .is_err());
                    let output = catalog
                        .execute_child(
                            &context,
                            &first,
                            "container.exec_output",
                            json!({"options":{"cmd":["echo","ok"]},"max_bytes":1024}),
                        )
                        .await?;
                    ensure!(output["exit_code"] == 7);
                    json!(true)
                }
                "uncertain" => {
                    let error = catalog
                        .start_child(&context, "uncertain", "SANDBOXES", json!({"options":{}}))
                        .await
                        .unwrap_err();
                    ensure!(
                        error
                            .downcast_ref::<SandboxFailure>()
                            .is_some_and(|error| error.kind == SandboxFailureKind::Unknown),
                        "uncertain create: {error:#}"
                    );
                    json!(true)
                }
                "delete-unproven" => {
                    let first = catalog.get(&context, "build")?.unwrap();
                    ensure!(catalog.destroy_child(&context, &first).await.is_err());
                    ensure!(
                        catalog.get(&context, "build")?.unwrap().state
                            == SandboxAllocationState::Deleting
                    );
                    json!(true)
                }
                "inspect-refused" => {
                    let reserved = catalog.get(&context, "third")?.unwrap();
                    catalog.inspect_child(&context, &reserved).await?
                }
                "capacity" => {
                    let error = catalog
                        .start_child(&context, "third", "SANDBOXES", json!({"options":{}}))
                        .await
                        .unwrap_err();
                    ensure!(
                        error
                            .downcast_ref::<SandboxFailure>()
                            .is_some_and(|error| error.kind == SandboxFailureKind::Capacity),
                        "capacity reply: {error:#}"
                    );
                    json!(true)
                }
                "replace" => {
                    let first = catalog.get(&context, "build")?.unwrap();
                    catalog.destroy_child(&context, &first).await?;
                    catalog
                        .start_child(&context, "third", "SANDBOXES", json!({"options":{}}))
                        .await?;
                    ensure!(catalog
                        .execute_child(&context, &first, "container.running", json!({}))
                        .await
                        .is_err());
                    json!(true)
                }
                "unauthorized" => {
                    let child = catalog.get(&context, "preview")?.unwrap();
                    let target = context
                        .namespace("SANDBOXES")?
                        .get_by_name(&child.execution_name);
                    ensure!(target.fetch(&context, request).await.is_err());
                    json!(true)
                }
                "retire" => {
                    catalog.begin_retirement(&context).await?;
                    json!(true)
                }
                "status" => serde_json::to_value(catalog.parent(&context)?)?,
                "allocations" => {
                    serde_json::to_value(catalog.list(&context, None, 256)?.allocations)?
                }
                "erase" => {
                    let parent = catalog.parent(&context)?.unwrap();
                    catalog.request_erasure(&context).await?;
                    // Cleanup is runnable now. The intent's requesting event
                    // must still finish its proven reply before cleanup closes
                    // business admission. Keep the original handler budget.
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    context.storage()?.get_json("erasure_reply_probe")?;
                    json!(parent.scope)
                }
                "retired" => {
                    ensure!(catalog
                        .parent(&context)?
                        .is_some_and(|parent| parent.state == SandboxParentState::Deleted));
                    ensure!(catalog
                        .list(&context, None, 256)?
                        .allocations
                        .iter()
                        .all(|allocation| allocation.state == SandboxAllocationState::Deleted));
                    ensure!(catalog
                        .start_child(&context, "build", "SANDBOXES", json!({"options":{}}))
                        .await
                        .is_err());
                    json!(true)
                }
                _ => anyhow::bail!("unknown child test route"),
            };
            Ok(Output::Http(
                http::Response::from_json(&value)?.into_http(&context)?,
            ))
        })
    }
}

async fn request(client: &reqwest::Client, address: &str, path: &str) -> Result<Value> {
    let response = client.get(format!("{address}/{path}")).send().await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status.is_success(), "{path}: {status} {body}");
    Ok(serde_json::from_str(&body)?)
}

#[test]
fn authenticated_children_enforce_capacity_and_retire_without_application_callbacks() -> Result<()>
{
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let directory = tempfile::tempdir()?;
        let peer = peer::Peer::start().await?;
        let factories = Arc::new(AtomicUsize::new(0));
        let app = Arc::new(App {
            executor: Arc::new(ChildExecutor::new(Arc::new(Native), "c".repeat(64))?),
            factories: factories.clone(),
        });
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()?;
        for recovered in [false, true] {
            let (node, address) = native::start_with_configuration(
                directory.path(),
                app.clone(),
                vec!["Parent".into(), "Sandbox".into()],
                vec![
                    ("PARENTS".into(), "Parent".into()),
                    ("SANDBOXES".into(), "Sandbox".into()),
                ],
                |config, services, graph| {
                    peer.configure(config, services, graph);
                    config.actor.core.operation_deadline_ms = Some(15_000);
                    graph.primary.containers[0].class_name = "Sandbox".into();
                    services.containers.as_mut().unwrap().capacity = Some(
                        cellule::container::CapacityLimits::new(2, 16 * 1024 * 1024 * 1024)
                            .unwrap(),
                    );
                },
            )
            .await?;
            let result = async {
                if !recovered {
                    for path in ["start", "duplicate", "capacity", "unauthorized"] {
                        ensure!(request(&client, &address, path).await? == true);
                    }
                    peer.engine.defer_remove.store(true, Ordering::SeqCst);
                    ensure!(request(&client, &address, "delete-unproven").await? == true);
                    ensure!(
                        !peer.engine.containers.lock().unwrap().is_empty(),
                        "fixture failed to retain unproven deletion"
                    );
                    peer.engine.defer_remove.store(false, Ordering::SeqCst);
                    ensure!(request(&client, &address, "replace").await? == true);
                    ensure!(
                        peer.engine.app_creates() == 3,
                        "duplicate or refused create reached Engine"
                    );
                    request(&client, &address, "retire").await?;
                    tokio::time::timeout(Duration::from_secs(45), async {
                        loop {
                            if request(&client, &address, "status").await?["state"] == "deleted" {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                        Ok::<_, anyhow::Error>(())
                    })
                    .await??;
                    ensure!(
                        peer.engine.containers.lock().unwrap().is_empty(),
                        "retirement left physical Engine containers"
                    );
                }
                ensure!(request(&client, &address, "retired").await? == true);
                ensure!(factories.load(Ordering::SeqCst) == 0);
                Ok::<_, anyhow::Error>(())
            }
            .await;
            let shutdown = node.shutdown(ShutdownMode::Preserve).await?;
            ensure!(matches!(shutdown, NodeOutcome::Stopped(report)
                if report.cells_drained
                    && report.application_work_drained
                    && !report.drain_timed_out));
            result?;
        }
        peer.stop().await?;
        Ok(())
    })
}

#[test]
fn uncertain_create_is_not_replayed_and_parent_cleanup_survives_restart() -> Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let directory = tempfile::tempdir()?;
        let peer = peer::Peer::start().await?;
        let app = Arc::new(App {
            executor: Arc::new(ChildExecutor::new(Arc::new(Native), "c".repeat(64))?),
            factories: Arc::new(AtomicUsize::new(0)),
        });
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()?;
        for recovered in [false, true] {
            let (node, address) = native::start_with_configuration(
                directory.path(),
                app.clone(),
                vec!["Parent".into(), "Sandbox".into()],
                vec![
                    ("PARENTS".into(), "Parent".into()),
                    ("SANDBOXES".into(), "Sandbox".into()),
                ],
                |config, services, graph| {
                    peer.configure(config, services, graph);
                    config.actor.core.operation_deadline_ms = Some(15_000);
                },
            )
            .await?;
            let result = async {
                if !recovered {
                    peer.engine.lose_next_create.store(true, Ordering::SeqCst);
                    ensure!(request(&client, &address, "uncertain").await? == true);
                    ensure!(request(&client, &address, "uncertain").await? == true);
                    ensure!(
                        peer.engine.app_creates() == 1,
                        "unknown create was replayed"
                    );
                    peer.engine.refuse_remove.store(true, Ordering::SeqCst);
                    request(&client, &address, "retire").await?;
                    tokio::time::sleep(Duration::from_millis(250)).await;
                } else {
                    tokio::time::timeout(Duration::from_secs(45), async {
                        loop {
                            if request(&client, &address, "status").await?["state"] == "deleted" {
                                break;
                            }
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                        Ok::<_, anyhow::Error>(())
                    })
                    .await??;
                    ensure!(peer.engine.containers.lock().unwrap().is_empty());
                    ensure!(request(&client, &address, "retired").await? == true);
                    ensure!(peer.engine.app_creates() == 1);
                }
                Ok::<_, anyhow::Error>(())
            }
            .await;
            // Host shutdown can complete physical cleanup; the parent must
            // still recover its unacknowledged durable obligation next run.
            peer.engine.refuse_remove.store(false, Ordering::SeqCst);
            let shutdown = node.shutdown(ShutdownMode::Preserve).await?;
            ensure!(matches!(shutdown, NodeOutcome::Stopped(report)
                if report.cells_drained
                    && report.application_work_drained
                    && !report.drain_timed_out));
            result?;
        }
        peer.stop().await?;
        Ok(())
    })
}

#[test]
fn named_children_spill_to_a_peer_with_container_capacity_and_cleanup_when_full() -> Result<()> {
    exercise_placement(Placement::Spill)
}

#[test]
fn engine_less_ingress_waits_for_a_fenced_runner_before_cleanup() -> Result<()> {
    exercise_placement(Placement::Restart)
}

#[test]
fn engine_less_ingress_retires_fenced_children_on_a_different_runner() -> Result<()> {
    exercise_placement(Placement::Replace)
}

async fn wait_for_execution(client: &reqwest::Client, address: &str, name: &str) -> Result<()> {
    let route = format!("{name}/observe/managed");
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let status = request(client, address, &route).await?;
            if status["state"] == "terminated" {
                ensure!(status["exit_code"] == 7 && status["position"] == 1);
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await?
}

enum Placement {
    Spill,
    Restart,
    Replace,
}

fn exercise_placement(placement: Placement) -> Result<()> {
    const SAMPLE_MS: u64 = 50;
    let replace = matches!(placement, Placement::Replace);
    let separate_ingress = !matches!(placement, Placement::Spill);
    let core = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let directory = tempfile::tempdir()?;
        let bucket = cellule::bucket::Bucket::open_dev(&directory.path().join("fleet.sqlite"))?;
        let left_peer = peer::Peer::start().await?;
        let right_peer = peer::Peer::start().await?;
        let app = Arc::new(App {
            executor: Arc::new(if replace {
                ChildExecutor::native_with_executions("d".repeat(64))?
            } else {
                ChildExecutor::new(Arc::new(Native), "c".repeat(64))?
            }),
            factories: Arc::new(AtomicUsize::new(0)),
        });
        let start = async |name: &str, engine: &peer::Peer, bucket: &cellule::bucket::Bucket| {
            native::start_named(
                &directory.path().join(name),
                app.clone(),
                name,
                |config, services, graph| {
                    if name == "controller" {
                        // Bind the same class without a local container spec.
                        config.runtime.handler_budget = Duration::from_secs(10);
                    } else {
                        engine.configure(config, services, graph);
                        services.containers.as_mut().unwrap().capacity = Some(
                            cellule::container::CapacityLimits::new(
                                if separate_ingress { 2 } else { 1 },
                                16 * 1024 * 1024 * 1024,
                            )
                            .unwrap(),
                        );
                    }
                    config.actor.lease_ttl_ms = 5000;
                    config.startup.recovery_retry_backoff = Duration::from_secs(5);
                    config.actor.core.operation_deadline_ms = Some(15_000);
                    config.maintenance.fleet_sample_period = Duration::from_millis(SAMPLE_MS);
                    config.maintenance.wake_period = Duration::from_millis(100);
                    config.startup.bootstrap_timeout = Duration::from_secs(20);
                    services.core_executor = core.handle().clone();
                    services.fleet = Some(NodeFleet {
                        replica_storage: ReplicaStorage::new(
                            bucket.store.clone(),
                            ReplicaStorageOptions {
                                prefix: bucket.prefix.clone(),
                                ..Default::default()
                            },
                        )
                        .unwrap(),
                        lease_bucket: bucket.clone(),
                        bucket: bucket.clone(),
                        replication: ReplicationOptions {
                            flush_interval: Duration::ZERO,
                            compaction: None,
                            ..Default::default()
                        },
                        log_transport: Arc::new(SignedPeerTransport::from_clients(
                            services.peer_http.clone(),
                            services.peer_http.clone(),
                            services.peer_auth.clone(),
                        )),
                        log: LogOptions {
                            record_publish_timeout: Duration::from_secs(3),
                            ..Default::default()
                        },
                        fleet_durability: true,
                    });
                    graph.primary.options.do_classes = vec!["Parent".into(), "Sandbox".into()];
                    graph.primary.options.bindings = vec![
                        ("PARENTS".into(), "Parent".into()),
                        ("SANDBOXES".into(), "Sandbox".into()),
                    ];
                },
            )
            .await
        };
        let mut nodes = Vec::new();
        let (isolated, fault) = store_outage::Outage::wrap(&bucket)?;
        if separate_ingress {
            nodes.push(start("controller", &left_peer, &bucket).await?);
            nodes.push(start("runner", &right_peer, &isolated).await?);
        } else {
            nodes.push(start("child-left", &left_peer, &bucket).await?);
            nodes.push(start("child-right", &right_peer, &bucket).await?);
        }
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()?;
        let address = &nodes[0].1.clone();
        let ownership = cellule::ownership_store::BucketOwnership::new(
            bucket.clone(),
            bucket.clone(),
            "observer".into(),
            String::new(),
        );
        let observer = ExecutionDomain::new(tokio::runtime::Handle::current());
        let wait_slots = async |available: u64| -> Result<()> {
            tokio::time::timeout(Duration::from_secs(15), async {
                loop {
                    let (now, peers) = observer
                        .run(async {
                            let mut peers = ownership.read_capacity_peers().await?;
                            // A joining peer's lease can advertise space before the
                            // placement sample includes it. The reverse happens when
                            // the last slot fills. Observe both without claiming a
                            // refresh or retrying a start after submission.
                            let published = ownership.published_capacity_sample().await?;
                            peers.retain(|peer| {
                                published
                                    .as_ref()
                                    .is_some_and(|(_, view)| view.contains(peer))
                            });
                            Ok::<_, anyhow::Error>((cellule::ownership_store::now_ms(), peers))
                        })
                        .await??;
                    let advertised = peers
                        .iter()
                        .filter(|peer| {
                            peer.expires_ms > now
                                && peer.sampled_ms != 0
                                && !peer.draining
                                && !peer.pressured
                                && peer
                                    .native_container_slots
                                    .as_ref()
                                    .and_then(|classes| classes.get("Sandbox"))
                                    == Some(&available)
                        })
                        .count();
                    if advertised == if separate_ingress { 1 } else { 2 } {
                        return Ok(());
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .with_context(|| format!("waiting for published Sandbox capacity of {available}"))?
        };
        let result = async {
            wait_slots(if separate_ingress { 2 } else { 1 }).await?;
            let managed =
                async |path: &str| request(&client, address, &format!("{path}/managed")).await;
            let open = async |route: &str| -> Result<()> {
                if replace {
                    managed("build/open").await?;
                    managed("preview/open").await?;
                } else {
                    ensure!(request(&client, address, route).await? == true);
                }
                Ok(())
            };
            open("start").await?;
            // This fleet flushes immediately without compaction. A fresh
            // child publishes its creation intent and then its ready result.
            let allocations = request(&client, address, "allocations").await?;
            let children = allocations.as_array().unwrap();
            ensure!(children.len() == 2);
            for child in children {
                let scope = child["execution_scope"].as_str().unwrap();
                let prefix = format!("cells/{scope}/ltx/");
                let files = observer.run(bucket.list(&prefix)).await??;
                let checkpoints = files
                    .iter()
                    .filter(|file| file.location.as_ref().ends_with(".ltx"))
                    .count();
                let bytes: u64 = files.iter().map(|file| file.size).sum();
                eprintln!("child startup: {checkpoints} checkpoints, {bytes} bytes");
                ensure!(
                    checkpoints == 2,
                    "unexpected child startup checkpoints: {checkpoints}"
                );
            }
            let creates = || {
                (
                    left_peer.engine.app_creates(),
                    right_peer.engine.app_creates(),
                )
            };
            let expected = if separate_ingress { (0, 2) } else { (1, 1) };
            ensure!(creates() == expected, "unexpected native placement");
            open("duplicate").await?;
            ensure!(request(&client, address, "capacity").await? == true);
            ensure!(request(&client, address, "unauthorized").await? == true);
            if separate_ingress {
                // A stale creation sample can still be marked refused. Prove
                // that the fleet advertises zero slots before testing whether
                // inspection can reach a full runner with no prior child owner.
                wait_slots(0).await?;
                let observed = request(&client, address, "inspect-refused").await?;
                ensure!(observed["state"] == "unstarted");
                ensure!(observed["provider"]["state"] == "stopped");
                ensure!(creates() == expected);
                // Keep the Engine stream open across the storage partition.
                // Dropping the sender also releases the fixture on failure.
                let (gate, waiting) = tokio::sync::watch::channel(false);
                let submit = "preview/submit";
                let running = if replace {
                    *right_peer.engine.exec_gate.lock().unwrap() = Some(waiting);
                    let status = managed(submit).await?;
                    ensure!(status["state"] == "running" && !status["target"].is_null());
                    let execs = right_peer.engine.execs.lock().unwrap();
                    ensure!(
                        execs.len() == 1
                            && execs.values().all(|ended| !ended.load(Ordering::SeqCst)),
                        "expected one live exec before partition"
                    );
                    Some(status["target"].clone())
                } else {
                    None
                };
                let (runner, _) = nodes.pop().unwrap();
                fault.isolate();
                let fenced = tokio::time::timeout(
                    Duration::from_secs(20),
                    runner.run_until(std::future::pending()),
                )
                .await??;
                ensure!(matches!(
                    fenced,
                    NodeOutcome::Fenced {
                        reason: FenceReason::NodeLeaseExpired,
                        ..
                    }
                ));
                ensure!(fault.is_isolated() && fault.refused() > 0);
                // An API-only survivor cannot prove retirement. It must
                // retain the original identity until an eligible peer joins.
                ensure!(request(&client, address, "delete-unproven").await? == true);
                let allocations = request(&client, address, "allocations").await?;
                let build = allocations
                    .as_array()
                    .unwrap()
                    .iter()
                    .find(|child| child["name"] == "build")
                    .unwrap();
                let scope = build["execution_scope"].as_str().unwrap();
                let owner = observer.run(ownership.read_owner(scope)).await;
                ensure!(
                    owner??.is_some_and(|record| record.node.as_deref() == Some("runner")),
                    "the controller claimed the child without an Engine"
                );
                if let Some(original) = running {
                    // A new Engine cannot prove the old workload stopped.
                    // Observe the fenced host directly before allowing takeover.
                    ensure!(
                        right_peer.engine.containers.lock().unwrap().is_empty(),
                        "fenced runner retained a container"
                    );
                    gate.send_replace(true);
                    right_peer.engine.join_processes().await?;
                    nodes.push(start("replacement", &left_peer, &bucket).await?);
                    wait_slots(2).await?;
                    // Losing the local output spool makes the outcome unknown.
                    // Even the original submit must only return the saved target.
                    for route in ["preview/observe", submit] {
                        let status = managed(route).await?;
                        ensure!(
                            status["state"] == "unknown"
                                && status["target"] == original
                                && status["exit_code"].is_null(),
                            "lost execution was replaced or reported a result"
                        );
                    }
                    let preview = children
                        .iter()
                        .find(|child| child["name"] == "preview")
                        .unwrap();
                    let scope = preview["execution_scope"].as_str().unwrap();
                    let owner = observer.run(ownership.read_owner(scope)).await??;
                    ensure!(
                        owner.is_some_and(|record| record.node.as_deref() == Some("replacement")),
                        "the new runner did not recover the original preview"
                    );
                    ensure!(right_peer.engine.execs.lock().unwrap().len() == 1);
                    ensure!(
                        left_peer.engine.execs.lock().unwrap().is_empty(),
                        "the replacement runner replayed a command"
                    );
                    ensure!(creates() == expected, "recovery replayed a create");
                    // The third child never reached an Engine. Only that
                    // proven refusal can now use the replacement capacity.
                    managed("third/open").await?;
                    managed("third/submit").await?;
                    wait_for_execution(&client, address, "third").await?;
                } else {
                    nodes.push(start("runner", &right_peer, &bucket).await?);
                }
            }
            request(&client, address, "retire").await?;
            tokio::time::timeout(Duration::from_secs(45), async {
                loop {
                    if request(&client, address, "status").await?["state"] == "deleted" {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(100)).await;
                }
                Ok::<_, anyhow::Error>(())
            })
            .await
            .context("waiting for fleet sandbox parent retirement")??;
            if replace {
                ensure!(
                    creates() == (1, 2) && left_peer.engine.execs.lock().unwrap().len() == 1,
                    "expected exactly one fresh sandbox and command after replacement"
                );
            } else {
                ensure!(creates() == expected, "recovery replayed a create");
            }
            ensure!(left_peer.engine.containers.lock().unwrap().is_empty());
            ensure!(right_peer.engine.containers.lock().unwrap().is_empty());
            let children = request(&client, address, "allocations").await?;
            for child in children.as_array().unwrap() {
                let scope = child["execution_scope"].as_str().unwrap();
                wait_erased(&nodes[0].0, scope)
                    .await
                    .with_context(|| format!("waiting for child erasure of {scope}"))?;
                let prefix = format!("cells/{scope}/");
                let observer = ExecutionDomain::new(tokio::runtime::Handle::current());
                let keys = observer.run(bucket.list(&prefix)).await;
                observer.shutdown().await;
                let keys = keys??;
                ensure!(
                    keys.iter()
                        .all(|key| key.location.as_ref() == format!("{prefix}own.json")),
                    "child replica objects remained: {keys:?}"
                );
            }
            ensure!(app.factories.load(Ordering::SeqCst) == 0);
            Ok::<_, anyhow::Error>(())
        }
        .await;
        observer.shutdown().await;
        // Drain all peers even on failure. A shutdown failure must not hide
        // the placement or cleanup error that preceded it.
        let mut failures = Vec::new();
        for (node, address) in nodes {
            let shutdown = node.shutdown(ShutdownMode::Preserve).await;
            if !matches!(&shutdown, Ok(NodeOutcome::Stopped(report))
                if report.cells_drained
                    && report.application_work_drained
                    && !report.drain_timed_out)
            {
                failures.push(format!("{address}: {shutdown:?}"));
            }
        }
        left_peer.stop().await?;
        right_peer.stop().await?;
        ensure!(
            failures.is_empty(),
            "fleet result {result:#?}, shutdown failures {failures:?}"
        );
        result
    })
}

#[test]
fn sandbox_sqlite_erasure_is_terminal_across_restart() -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let directory = tempfile::tempdir()?;
            let peer = peer::Peer::start().await?;
            let app = Arc::new(App {
                executor: Arc::new(ChildExecutor::new(Arc::new(Native), "c".repeat(64))?),
                factories: Arc::new(AtomicUsize::new(0)),
            });
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(20))
                .build()?;
            let mut erased_parent = None;
            for restarted in [false, true] {
                let (node, address) = native::start_with_configuration(
                    directory.path(),
                    app.clone(),
                    vec!["Parent".into(), "Sandbox".into()],
                    vec![
                        ("PARENTS".into(), "Parent".into()),
                        ("SANDBOXES".into(), "Sandbox".into()),
                    ],
                    |config, services, graph| peer.configure(config, services, graph),
                )
                .await?;
                let result = async {
                    if !restarted {
                        request(&client, &address, "start").await?;
                        ensure!(
                            !client
                                .get(format!("{address}/erase"))
                                .send()
                                .await?
                                .status()
                                .is_success(),
                            "live parent erasure was accepted"
                        );
                        let children = request(&client, &address, "allocations").await?;
                        request(&client, &address, "retire").await?;
                        tokio::time::timeout(Duration::from_secs(45), async {
                            loop {
                                if request(&client, &address, "status").await?["state"] == "deleted"
                                {
                                    break;
                                }
                                tokio::time::sleep(Duration::from_millis(100)).await;
                            }
                            Ok::<_, anyhow::Error>(())
                        })
                        .await??;
                        for child in children.as_array().unwrap() {
                            let scope = child["execution_scope"].as_str().unwrap();
                            wait_erased(&node, scope).await?;
                            ensure!(
                                !directory.path().join(scope).exists(),
                                "child SQLite directory remained"
                            );
                        }
                        let scope = request(&client, &address, "erase")
                            .await?
                            .as_str()
                            .unwrap()
                            .to_owned();
                        wait_erased(&node, &scope).await?;
                        ensure!(
                            !directory.path().join(&scope).exists(),
                            "parent SQLite directory remained"
                        );
                        erased_parent = Some(scope);
                    }
                    ensure!(
                        !client
                            .get(format!("{address}/status"))
                            .send()
                            .await?
                            .status()
                            .is_success(),
                        "erased parent was reopened"
                    );
                    ensure!(
                        node.sandbox_erasure_status(erased_parent.as_ref().unwrap())
                            .await?
                            == Some("erased")
                    );
                    Ok::<_, anyhow::Error>(())
                }
                .await;
                let _ = node.shutdown(ShutdownMode::Preserve).await?;
                result?;
            }
            peer.stop().await
        })
}

async fn wait_erased(node: &Node, scope: &str) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            if node.sandbox_erasure_status(scope).await? == Some("erased") {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await?
}

#[test]
fn removed_deployment_retires_children_without_guest_callbacks() -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .with_test_writer()
        .try_init();
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(async {
            let directory = tempfile::tempdir()?;
            let peer = peer::Peer::start().await?;
            let app = Arc::new(App {
                executor: Arc::new(ChildExecutor::new(Arc::new(Native), "c".repeat(64))?),
                factories: Arc::new(AtomicUsize::new(0)),
            });
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(20))
                .build()?;
            let (node, address) = native::start_with_configuration(
                directory.path(),
                app.clone(),
                vec!["Parent".into(), "Sandbox".into()],
                vec![
                    ("PARENTS".into(), "Parent".into()),
                    ("SANDBOXES".into(), "Sandbox".into()),
                ],
                |config, services, graph| peer.configure(config, services, graph),
            )
            .await?;
            request(&client, &address, "start").await?;
            let children = request(&client, &address, "allocations").await?;
            let _ = node.shutdown(ShutdownMode::Preserve).await?;
            let (node, _) = native::start_with_configuration(
                directory.path(),
                app,
                Vec::new(),
                Vec::new(),
                |config, services, graph| {
                    peer.configure(config, services, graph);
                    graph.primary.containers.clear();
                },
            )
            .await?;
            let result = async {
                // Only the persisted discovery alarm drives this removed parent.
                for child in children.as_array().unwrap() {
                    let scope = child["execution_scope"].as_str().unwrap();
                    wait_erased(&node, scope).await?;
                    ensure!(!directory.path().join(scope).exists());
                }
                ensure!(peer.engine.app_creates() == 2, "cleanup replayed creation");
                ensure!(peer.engine.containers.lock().unwrap().is_empty());
                Ok::<_, anyhow::Error>(())
            }
            .await;
            let _ = node.shutdown(ShutdownMode::Preserve).await?;
            peer.stop().await?;
            result
        })
}

#[tokio::test(flavor = "multi_thread")]
async fn managed_child_keeps_one_process_across_calls_and_never_replays_after_loss() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let peer = peer::Peer::start().await?;
    let app = Arc::new(App {
        executor: Arc::new(ChildExecutor::native_with_executions("d".repeat(64))?),
        factories: Arc::new(AtomicUsize::new(0)),
    });
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(20))
        .build()?;
    for recovered in [false, true] {
        let (node, address) = native::start_with_configuration(
            directory.path(),
            app.clone(),
            vec!["Parent".into(), "Sandbox".into()],
            vec![
                ("PARENTS".into(), "Parent".into()),
                ("SANDBOXES".into(), "Sandbox".into()),
            ],
            |config, services, graph| peer.configure(config, services, graph),
        )
        .await?;
        let result = async {
            let call =
                async |path: &str| request(&client, &address, &format!("{path}/managed")).await;
            if !recovered {
                let (gate, waiting) = tokio::sync::watch::channel(false);
                *peer.engine.exec_gate.lock().unwrap() = Some(waiting);
                for name in ["run", "lost", "cancel", "late"] {
                    let caps = call(&format!("{name}/open")).await?;
                    ensure!(caps["operations"]
                        .as_array()
                        .unwrap()
                        .contains(&json!("container.execution.submit")));
                }
                ensure!(call("run/observe").await?["state"] == "unknown");
                let first = call("run/submit").await?;
                ensure!(first["state"] == "running");
                ensure!(call("run/submit").await?["target"] == first["target"]);
                call("run/conflict").await?;
                call("run/foreign").await?;
                call("run/skip").await?;
                let frame = tokio::time::timeout(Duration::from_secs(5), async {
                    loop {
                        let page = call("run/read").await?;
                        if !page.is_null() {
                            return Ok::<_, anyhow::Error>(page);
                        }
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await??;
                ensure!(
                    frame["channel"] == "stderr"
                        && frame["data"] == "c3RkZXJy"
                        && frame["sequence"] == 1
                );
                call("run/bad-ack").await?;
                ensure!(call("run/read").await? == frame);
                ensure!(call("run/ack").await? == call("run/ack").await?);
                call("lost/submit").await?;
                call("late/cancel").await?;
                ensure!(call("late/submit").await?["cancel_requested"] == true);
                call("cancel/submit").await?;
                let cancel = call("cancel/cancel").await?;
                ensure!(cancel["cancel_requested"] == true && cancel["exit_code"].is_null());
                ensure!(peer
                    .engine
                    .calls
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(_, path, _)| path.ends_with("/kill?signal=9")));
                gate.send_replace(true);
                for name in ["run", "lost"] {
                    wait_for_execution(&client, &address, name).await?;
                }
            } else {
                let completed = call("run/submit").await?;
                ensure!(
                    completed["state"] == "terminated"
                        && completed["exit_code"] == 7
                        && completed["cursor"] == 1
                );
                ensure!(call("run/ack").await?["sequence"] == 1);
                ensure!(call("lost/submit").await?["state"] == "unknown");
                ensure!(call("late/submit").await?["cancel_requested"] == true);
                for name in ["run", "lost", "cancel", "late"] {
                    call(&format!("{name}/retire")).await?;
                }
            }
            ensure!(peer.engine.execs.lock().unwrap().len() == 3);
            Ok::<_, anyhow::Error>(())
        }
        .await;
        let _ = node.shutdown(ShutdownMode::Preserve).await?;
        result?;
    }
    peer.stop().await
}

#[tokio::test(flavor = "multi_thread")]
async fn exited_child_with_unread_output_blocks_new_exec_until_retirement() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let peer = peer::Peer::start().await?;
    let app = Arc::new(App {
        executor: Arc::new(ChildExecutor::native_with_executions("d".repeat(64))?),
        factories: Arc::new(AtomicUsize::new(0)),
    });
    let (node, address) = native::start_with_configuration(
        directory.path(),
        app,
        vec!["Parent".into(), "Sandbox".into()],
        vec![
            ("PARENTS".into(), "Parent".into()),
            ("SANDBOXES".into(), "Sandbox".into()),
        ],
        |config, services, graph| {
            peer.configure(config, services, graph);
            graph.primary.containers[0].instance_type = Some("compute-2".into());
            services.containers.as_mut().unwrap().capacity =
                Some(cellule::container::CapacityLimits::new(1, 4 << 30).unwrap());
        },
    )
    .await?;
    let client = reqwest::Client::new();
    let result = async {
        let call = async |path: &str| request(&client, &address, &format!("{path}/managed")).await;
        call("old/open").await?;
        let first = call("old/submit").await?;
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let view = call("old/observe").await?;
                if view["state"] == "terminated" {
                    ensure!(view["position"] == 1 && view["cursor"] == 0);
                    break Ok::<_, anyhow::Error>(());
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await??;
        // Only the container exits. The child still owns its unread ciphertext.
        {
            let containers = peer.engine.containers.lock().unwrap();
            let (_, exit) = containers
                .iter()
                .find(|(name, _)| peer.engine.resource_id(name) == first["target"]["container_id"])
                .unwrap();
            exit.send_replace(Some(0));
        }
        tokio::time::timeout(Duration::from_secs(5), async {
            while call("next/try-open").await? == false {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        ensure!(call("next/try-submit").await? == "capacity");
        ensure!(call("next/observe").await?["revision"] == 0);
        ensure!(peer.engine.execs.lock().unwrap().len() == 1);
        ensure!(call("old/submit").await?["target"] == first["target"]);
        ensure!(call("old/read").await?["sequence"] == 1);
        call("old/retire").await?;
        let next = call("next/submit").await?;
        ensure!(next["target"]["exec_id"].is_string() && next["target"] != first["target"]);
        ensure!(peer.engine.execs.lock().unwrap().len() == 2);
        call("next/retire").await?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let stopped = node.shutdown(ShutdownMode::Preserve).await;
    peer.stop().await?;
    stopped?;
    result
}
