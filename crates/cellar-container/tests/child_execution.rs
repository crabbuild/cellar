// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Authenticated child routing and exact Engine deletion through a running host.
#![allow(clippy::disallowed_methods)]
use anyhow::{ensure, Result};
use cellar::sdk::{containers::*, *};
use cellar_container::{ChildExecutor, Native};
use serde_json::{json, Value};
use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

#[path = "../../cellar-javascript/tests/support/native.rs"]
mod native;
#[path = "support/native_engine.rs"]
mod peer;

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
                        cellar::container::CapacityLimits::new(2, 16 * 1024 * 1024 * 1024).unwrap(),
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
        let bucket = cellar::bucket::Bucket::open_dev(&directory.path().join("fleet.sqlite"))?;
        let left_peer = peer::Peer::start().await?;
        let right_peer = peer::Peer::start().await?;
        let app = Arc::new(App {
            executor: Arc::new(ChildExecutor::new(Arc::new(Native), "c".repeat(64))?),
            factories: Arc::new(AtomicUsize::new(0)),
        });
        let mut nodes = Vec::new();
        for (name, engine) in [("child-left", &left_peer), ("child-right", &right_peer)] {
            nodes.push(
                native::start_named(
                    &directory.path().join(name),
                    app.clone(),
                    name,
                    |config, services, graph| {
                        engine.configure(config, services, graph);
                        config.actor.lease_ttl_ms = 5000;
                        config.startup.recovery_retry_backoff = Duration::from_secs(5);
                        config.actor.core.operation_deadline_ms = Some(15_000);
                        config.maintenance.fleet_sample_period = Duration::from_millis(50);
                        config.maintenance.wake_period = Duration::from_millis(100);
                        config.startup.bootstrap_timeout = Duration::from_secs(20);
                        services.core_executor = core.handle().clone();
                        services.containers.as_mut().unwrap().capacity = Some(
                            cellar::container::CapacityLimits::new(1, 16 * 1024 * 1024 * 1024)
                                .unwrap(),
                        );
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
                .await?,
            );
        }
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()?;
        let address = &nodes[0].1;
        let result = async {
            // Wait for peer membership/capacity publication, not a guessed node
            // choice. The test below still requires one real create per Engine.
            tokio::time::sleep(Duration::from_millis(250)).await;
            ensure!(request(&client, address, "start").await? == true);
            ensure!(
                left_peer.engine.app_creates() == 1 && right_peer.engine.app_creates() == 1,
                "container capacity did not place across both hosts"
            );
            ensure!(request(&client, address, "duplicate").await? == true);
            ensure!(request(&client, address, "capacity").await? == true);
            ensure!(request(&client, address, "unauthorized").await? == true);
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
            .await??;
            ensure!(left_peer.engine.containers.lock().unwrap().is_empty());
            ensure!(right_peer.engine.containers.lock().unwrap().is_empty());
            let children = request(&client, address, "allocations").await?;
            for child in children.as_array().unwrap() {
                let scope = child["execution_scope"].as_str().unwrap();
                wait_erased(&nodes[0].0, scope).await?;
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
        for (node, _) in nodes {
            let shutdown = node.shutdown(ShutdownMode::Preserve).await?;
            ensure!(matches!(shutdown, NodeOutcome::Stopped(report)
                if report.cells_drained
                    && report.application_work_drained
                    && !report.drain_timed_out));
        }
        left_peer.stop().await?;
        right_peer.stop().await?;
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
                    tokio::time::timeout(Duration::from_secs(5), async {
                        loop {
                            let status = call(&format!("{name}/observe")).await?;
                            if status["state"] == "terminated" {
                                ensure!(status["exit_code"] == 7 && status["position"] == 1);
                                break Ok::<_, anyhow::Error>(());
                            }
                            tokio::time::sleep(Duration::from_millis(20)).await;
                        }
                    })
                    .await??;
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
                Some(cellar::container::CapacityLimits::new(1, 4 << 30).unwrap());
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
