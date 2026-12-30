// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use anyhow::Context as _;
use cellule::bucket::Bucket;
use cellule_container::unkernel::{Image, Workspace, WorkspaceFenced};
use std::{path::Path, sync::Mutex};

#[path = "managed.rs"]
mod managed;

#[path = "incremental.rs"]
mod incremental;

#[path = "scale.rs"]
mod scale;

#[path = "sandbox.rs"]
mod sandbox;

#[path = "shared_files.rs"]
mod shared_files;

#[path = "fork_transfer.rs"]
mod fork_transfer;

#[path = "workspace_transfer.rs"]
mod transfer;

#[derive(Clone)]
struct Fixture {
    provider: Unkernel,
    held: Arc<Mutex<Option<Workspace>>>,
}

impl Application for Fixture {
    fn supports_cell(&self, class: &str) -> bool {
        class == "Counter"
    }

    fn create_cell(&self, _: Context, _: &CellIdentity) -> Result<Arc<dyn Cell>> {
        Ok(Arc::new(self.clone()))
    }

    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let name = if request.url.ends_with("/other") {
                "bob"
            } else {
                "alice"
            };
            let target = context.namespace("COUNTERS")?.get_by_name(name);
            Ok(Output::Http(target.fetch(&context, request).await?))
        })
    }
}

fn shell(script: &str) -> Job {
    Job::new(["sh", "-ec", script])
}

async fn command(workspace: &mut Workspace, context: &Context, script: &str) -> Result<Vec<u8>> {
    let result = workspace.run(context, shell(script)).await?;
    ensure!(result.exit_code == 0, "{result:?}");
    Ok(result.stdout)
}

impl Cell for Fixture {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let provider = &self.provider;
            let db = context.storage()?;
            let take = || {
                self.held
                    .lock()
                    .unwrap()
                    .take()
                    .context("missing retained workspace")
            };
            let keep = |ws| *self.held.lock().unwrap() = Some(ws);
            match request.url.rsplit('/').next().unwrap() {
                phase if phase.starts_with("scale-") => {
                    Box::pin(scale::invoke(&context, provider, phase)).await?;
                }
                phase if phase.starts_with("inc-") => {
                    Box::pin(incremental::invoke(&context, provider, phase)).await?;
                }
                phase if phase.starts_with("sdk-") => {
                    Box::pin(sandbox::invoke(provider, &context, phase)).await?;
                }
                phase if phase.starts_with("shm-") => {
                    Box::pin(shared_files::invoke(provider, &context, phase)).await?;
                }
                step if step.starts_with("handoff-") => {
                    transfer::invoke(&context, self.as_ref(), step).await?;
                }
                phase if phase.starts_with("smp-") => {
                    let (action, count) = phase.rsplit_once('-').context("missing SMP profile")?;
                    let step = action.strip_suffix("-compact").unwrap_or(action);
                    let count = count.parse::<u32>()?;
                    ensure!(matches!(step, "smp-start" | "smp-recover"));
                    ensure!(matches!(count, 2 | 4 | 8 | 16));
                    let mut ws = if step == "smp-start" {
                        provider.create_workspace(&context, "parallel").await?
                    } else {
                        take()?
                    };
                    let prefix = if step == "smp-start" {
                        "echo parent >/tmp/owner"
                    } else {
                        "test \"$(cat /tmp/owner)\" = parent"
                    };
                    // Every fresh SMP boot should use the same RCU setting.
                    // A guest override must survive the first checkpoint.
                    let restored_rcu = r#"test "$(cat /sys/module/rcutree/parameters/jiffies_till_first_fqs)" = 1"#;
                    let rcu = if step == "smp-start" {
                        r#"f=/sys/module/rcutree/parameters/jiffies_till_first_fqs
                               test "$(cat "$f")" = 0
                               echo 1 > "$f""#
                    } else {
                        restored_rcu
                    };
                    let script = format!(
                        "{prefix}\n{rcu}\ncat /sys/devices/system/cpu/online; grep -c ^processor /proc/cpuinfo"
                    );
                    let output = command(&mut ws, &context, &script).await?;
                    ensure!(
                        output == format!("0-{}\n{count}\n", count - 1).as_bytes(),
                        "online: {:?}",
                        String::from_utf8_lossy(&output)
                    );
                    if step == "smp-start" {
                        db.put_json("smp_online", &json!(output))?;
                        ws.hibernate(&context).await?;
                        let mut child = ws.fork(&context, "smp-child").await?;
                        ensure!(
                            command(
                                &mut child,
                                &context,
                                "cat /tmp/owner; echo child > /tmp/owner"
                            )
                            .await?
                                == b"parent\n"
                        );
                        child.hibernate(&context).await?;
                        ensure!(
                            command(&mut child, &context, "cat /tmp/owner").await? == b"child\n"
                        );
                        // Also restore from storage after dropping the handle.
                        // The paired workload commits again on this path.
                        let generation = child.generation();
                        child.hibernate(&context).await?;
                        drop(child);
                        ensure!(provider.active_guests() == 0);
                        let mut child = provider.workspace(&context, "smp-child").await?;
                        ensure!(child.generation() == generation);
                        let check = format!(
                            "{restored_rcu}\ncat /tmp/owner; cat /sys/devices/system/cpu/online"
                        );
                        let reopened = command(&mut child, &context, &check).await?;
                        ensure!(reopened == format!("child\n0-{}\n", count - 1).as_bytes());
                        ensure!(child.generation() == generation + 1);
                        child.delete(&context).await?;
                        keep(ws);
                    } else {
                        ensure!(db.get_json("smp_online")? == Some(json!(output)));
                        if cfg!(any(target_os = "linux", target_os = "macos")) {
                            let stats = ws.last_checkpoint().context("missing SMP capture")?;
                            ensure!(
                                stats.reused_bytes > 0,
                                "no clean SMP pages reused: {stats:?}"
                            );
                        }
                        ws.delete(&context).await?;
                    }
                }
                "create" => {
                    ensure!(provider.workspace(&context, "agent").await.is_err());
                    let mut ws = provider.create_workspace(&context, "agent").await?;
                    ensure!(ws.generation() == 0 && ws.fork(&context, "empty").await.is_err());
                    ensure!(provider.create_workspace(&context, "agent").await.is_err());
                    ensure!(ws
                        .run(&context, shell("true").network("shared"))
                        .await
                        .is_err());
                    ensure!(ws.run(&context, shell("true").gateway()).await.is_err());
                    let output = ws
                        .run(
                            &context,
                            shell("cat /tmp/state; hostname").file("/tmp/state", b"base".to_vec()),
                        )
                        .await?;
                    ensure!(
                        output.exit_code == 0 && output.stdout.starts_with(b"basecellule-"),
                        "{output:?}"
                    );
                    db.put_json("owner", &json!(context.identity().unwrap().epoch))?;
                    db.put_json("original", &json!(output.stdout))?;
                    ensure!(ws.generation() == 1 && ws.resident());
                    keep(ws);
                }
                "other" => {
                    let mut ws = take()?;
                    let error = ws.run(&context, shell("true")).await.unwrap_err();
                    ensure!(error.is::<WorkspaceFenced>());
                    ensure!(provider.workspace(&context, "agent").await.is_err());
                    keep(ws);
                }
                "warm" => {
                    let mut ws = take()?;
                    ensure!(ws.resident());
                    let output = command(&mut ws, &context, "cat /tmp/state; hostname").await?;
                    ensure!(db.get_json("original")? == Some(json!(output)));
                    ensure!(ws.generation() == 2);
                    ws.save_template(&context, "base").await?;
                    ensure!(ws.save_template(&context, "base").await.is_err());
                    let child = ws.fork(&context, "child").await?;
                    ensure!(!child.resident() && ws.fork(&context, "child").await.is_err());
                    let (_, rows, _) = db.sql(
                        "SELECT COUNT(DISTINCT artifact) FROM unkernel_workspace_parts",
                        &[],
                    )?;
                    ensure!(rows[0][0] == 1);
                    keep(ws);
                }
                "idle" => {
                    let mut ws = take()?;
                    ensure!(!ws.resident() && provider.active_guests() == 0);
                    let result = ws
                        .run(&context, shell("echo discarded > /tmp/state; exit 7"))
                        .await?;
                    ensure!(result.exit_code == 7 && ws.generation() == 2 && !ws.resident());
                    keep(ws);
                }
                "parent" => {
                    let mut ws = take()?;
                    ensure!(
                        command(
                            &mut ws,
                            &context,
                            "cat /tmp/state; printf parent > /tmp/state"
                        )
                        .await?
                            == b"base"
                    );
                    keep(ws);
                }
                "pressure" => {
                    let ws = take()?;
                    ensure!(ws.resident());
                    let mut child = provider.workspace(&context, "child").await?;
                    let output = command(
                        &mut child,
                        &context,
                        "cat /tmp/state; hostname; printf child > /tmp/state",
                    )
                    .await?;
                    ensure!(
                        output.starts_with(b"basecellule-")
                            && db.get_json("original")? != Some(json!(output))
                    );
                    ensure!(!ws.resident() && child.resident());
                    let abort = web::AbortController::new();
                    let pending = child.run(
                        &context,
                        shell("printf partial > /tmp/state; sleep 60").cancel_on(abort.signal()),
                    );
                    let cancel = async {
                        cellule::asyncrt::sleep(Duration::from_millis(500)).await;
                        abort.abort(None).unwrap();
                    };
                    let (result, ()) = futures_util::join!(pending, cancel);
                    ensure!(result.unwrap_err().is::<cellule_container::Cancelled>());
                    ensure!(child.generation() == 2 && !child.resident());
                    child.hibernate(&context).await?;
                    ensure!(provider.active_guests() == 0);
                    keep(ws);
                }
                "fence" => {
                    let mut old = take()?;
                    let mut current = provider.workspace(&context, "agent").await?;
                    ensure!(old
                        .run(&context, shell("touch /tmp/stale"))
                        .await
                        .unwrap_err()
                        .is::<WorkspaceFenced>());
                    ensure!(old.delete(&context).await.is_err());
                    ensure!(
                        command(
                            &mut current,
                            &context,
                            "test ! -e /tmp/stale; cat /tmp/state"
                        )
                        .await?
                            == b"parent"
                    );
                    let next = provider.workspace(&context, "agent").await?;
                    ensure!(
                        !current.resident() && current.fork(&context, "invalid").await.is_err()
                    );
                    ensure!(next.generation() == 4);
                    keep(next);
                }
                "recover" => {
                    let mut old = take()?;
                    ensure!(old
                        .run(&context, shell("true"))
                        .await
                        .unwrap_err()
                        .is::<WorkspaceFenced>());
                    let mut ws = provider.workspace(&context, "agent").await?;
                    ensure!(ws.generation() == 4);
                    ensure!(command(&mut ws, &context, "cat /tmp/state").await? == b"parent");
                    ws.delete(&context).await?;
                }
                "recover-child" => {
                    let mut child = provider.workspace(&context, "child").await?;
                    ensure!(command(&mut child, &context, "cat /tmp/state").await? == b"child");
                    child.delete(&context).await?;
                }
                "recover-template" => {
                    let template = provider.load_template(&context, "base").await?;
                    let retained = template.retained_bytes();
                    ensure!(retained > 0 && provider.retained_template_bytes() == retained);
                    let another = provider.load_template(&context, "base").await?;
                    ensure!(provider.retained_template_bytes() == 2 * retained);
                    drop(another);
                    ensure!(provider.retained_template_bytes() == retained);
                    for _ in 0..2 {
                        let output = provider
                            .run_prepared(
                                &context,
                                &template,
                                shell("cat /tmp/state; rm /tmp/state"),
                            )
                            .await?;
                        ensure!(output.exit_code == 0 && output.stdout == b"base");
                    }
                    ensure!(provider
                        .sandbox_from_template(&context, "derived", "missing")
                        .await
                        .is_err());
                    ensure!(provider.workspace(&context, "derived").await.is_err());
                    let mut derived = provider
                        .sandbox_from_template(&context, "derived", "base")
                        .await?;
                    ensure!(derived.generation() == 1 && provider.active_guests() == 0);
                    ensure!(provider
                        .sandbox_from_template(&context, "derived", "base")
                        .await
                        .is_err());
                    let (_, objects, _) = db.sql(
                        "SELECT COUNT(DISTINCT artifact) FROM unkernel_workspace_parts",
                        &[],
                    )?;
                    ensure!(objects[0][0] == 1);
                    provider.delete_template(&context, "base").await?;
                    ensure!(provider.retained_template_bytes() == retained);
                    drop(template);
                    ensure!(provider.retained_template_bytes() == 0);
                    ensure!(provider.load_template(&context, "base").await.is_err());
                    ensure!(derived.read_file("/tmp/state", 4).await? == b"base");
                    derived.delete().await?;
                    let (_, rows, _) =
                        db.sql("SELECT COUNT(*) FROM unkernel_workspace_parts", &[])?;
                    ensure!(rows[0][0] == 0);
                }
                "recover-owner" => {
                    let mut stale = take()?;
                    let old = db.get_json("owner")?.context("missing old epoch")?;
                    ensure!(context.identity().unwrap().epoch > old.as_u64().unwrap());
                    ensure!(stale
                        .run(&context, shell("touch /tmp/stale"))
                        .await
                        .unwrap_err()
                        .is::<WorkspaceFenced>());
                    let mut current = provider.workspace(&context, "agent").await?;
                    ensure!(current.generation() == 1);
                    ensure!(
                        command(
                            &mut current,
                            &context,
                            "test ! -e /tmp/stale; cat /tmp/state"
                        )
                        .await?
                            == b"base"
                    );
                    ensure!(current.generation() == 2);
                    current.delete(&context).await?;
                }
                "corrupt" => {
                    let mut ws = provider.create_workspace(&context, "damage").await?;
                    command(&mut ws, &context, "echo only > /tmp/state").await?;
                    ws.hibernate(&context).await?;
                    db.sql("DELETE FROM unkernel_workspace_parts WHERE part=0", &[])?;
                    ensure!(ws.run(&context, shell("true")).await.is_err());
                    ensure!(ws.generation() == 1 && provider.active_guests() == 0);
                    ws.delete(&context).await?;
                }
                _ => anyhow::bail!("unknown workspace step"),
            }
            Ok(Output::Http(
                http::Response::from_json(&json!(true))?.into_http(&context)?,
            ))
        })
    }
}

fn image() -> Result<Arc<Image>> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tools/qualification/unkernel/unkernel.wasm");
    Ok(Arc::new(Image::compile(&std::fs::read(path)?)?))
}

fn provider(image: Arc<Image>, idle: Duration) -> Result<Unkernel> {
    Ok(Unkernel::new(provider_config(image, idle)?))
}

fn provider_config(image: Arc<Image>, idle: Duration) -> Result<Config> {
    Config::wasmtime("Counter", image, Ownership::LocalChecksAndExpiry)?
        .checkpoint_key([42; 32])
        .limits(1, 96, Duration::from_secs(120))?
        .workspace_idle_timeout(idle)
}

async fn step(address: &str, path: &str) -> Result<()> {
    step_with_timeout(address, path, Duration::from_secs(80)).await
}

async fn step_with_timeout(address: &str, path: &str, timeout: Duration) -> Result<()> {
    let client = reqwest::Client::builder().timeout(timeout).build()?;
    let response = client.get(format!("{address}/{path}")).send().await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(
        status.is_success() && body == "true",
        "{path} {status}: {body}"
    );
    Ok(())
}

async fn close(node: Node) -> Result<()> {
    let outcome = node.shutdown(ShutdownMode::Preserve).await?;
    ensure!(
        matches!(outcome,NodeOutcome::Stopped(ref report) if report.cells_drained && report.application_work_drained && !report.drain_timed_out),
        "{outcome:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn workspace_restart_forks_idle_pressure_fencing_and_templates() -> Result<()> {
    let image = image()?;
    let directory = tempfile::tempdir()?;
    let held = Arc::new(Mutex::new(None));
    for restart in [false, true] {
        let provider = provider(image.clone(), Duration::from_secs(2))?;
        let fixture = Fixture {
            provider: provider.clone(),
            held: held.clone(),
        };
        let (node, address) =
            native::start_configured(directory.path(), Arc::new(fixture), |config, _, _| {
                config.runtime.handler_budget = Duration::from_secs(60);
                config.actor.core.operation_deadline_ms = Some(70_000);
            })
            .await?;
        let result = async {
            if restart {
                for phase in ["recover", "recover-child", "recover-template", "corrupt"] {
                    step(&address, phase).await?;
                }
            } else {
                for phase in ["create", "other", "warm"] {
                    step(&address, phase).await?;
                }
                tokio::time::timeout(Duration::from_secs(10), async {
                    while provider.active_guests() != 0 {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await?;
                for phase in ["idle", "parent", "pressure", "fence"] {
                    step(&address, phase).await?;
                }
            }
            Ok::<_, anyhow::Error>(())
        }
        .await;
        let shutdown = close(node).await;
        result?;
        shutdown?;
        ensure!(provider.active_guests() == 0);
    }
    Ok(())
}

async fn start_fleet(
    path: &Path,
    name: &str,
    app: Arc<dyn Application>,
    bucket: cellule::bucket::Bucket,
    core: tokio::runtime::Handle,
) -> Result<(Node, String)> {
    start_weighted(path, name, app, bucket, core, None).await
}

async fn start_weighted(
    path: &Path,
    name: &str,
    app: Arc<dyn Application>,
    bucket: cellule::bucket::Bucket,
    core: tokio::runtime::Handle,
    placement: Option<(&Unkernel, usize)>,
) -> Result<(Node, String)> {
    native::start_named(path, app, name, |config, services, _| {
        config.actor.core.max_resident = 64;
        if let Some((provider, expected)) = placement {
            let mut constrained = config.actor.clone();
            constrained.core.max_resident = 1;
            assert_eq!(
                provider
                    .configure_sandbox_placement(&mut constrained, 256)
                    .unwrap(),
                1
            );
            assert!(provider
                .configure_sandbox_placement(&mut constrained, usize::MAX)
                .is_err());
            assert_eq!(
                provider
                    .configure_sandbox_placement(&mut config.actor, 256)
                    .unwrap(),
                expected
            );
            assert_eq!(config.actor.placement_weight, expected as u64);
            assert_eq!(config.actor.core.max_resident, expected);
        }
        config.actor.lease_ttl_ms = 5000;
        config.actor.core.max_cached_routes = 2048;
        config.actor.core.max_activations = 16;
        config.actor.core.max_evictions = 16;
        config.actor.core.operation_deadline_ms = Some(70_000);
        config.startup.recovery_retry_backoff = Duration::from_secs(5);
        config.startup.bootstrap_timeout = Duration::from_secs(45);
        config.maintenance.fleet_sample_period = Duration::from_millis(100);
        config.maintenance.wake_period = Duration::from_millis(100);
        config.runtime.handler_budget = Duration::from_secs(60);
        services.core_executor = core;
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
            bucket,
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
    })
    .await
}

#[test]
#[ignore = "requires the pinned unkernel kernel and a real fleet ownership transfer"]
fn workspace_fleet_recovers_after_lease_loss() -> Result<()> {
    let core = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let host = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    let image = image()?;
    host.block_on(async {
        let directory = tempfile::tempdir()?;
        let bucket = Bucket::open_dev(&directory.path().join("fleet.sqlite"))?;
        let (isolated, fault) = store_outage::Outage::wrap(&bucket)?;
        let held = Arc::new(Mutex::new(None));
        let app = |provider| {
            Arc::new(Fixture {
                provider,
                held: held.clone(),
            })
        };
        let first = provider(image.clone(), Duration::from_secs(90))?;
        let (node, address) = start_fleet(
            &directory.path().join("first"),
            "workspace-first",
            app(first.clone()),
            isolated,
            core.handle().clone(),
        )
        .await?;
        if let Err(error) = step(&address, "create").await {
            close(node).await?;
            return Err(error);
        }
        ensure!(first.active_guests() == 1);
        fault.isolate();
        let outcome = tokio::time::timeout(
            Duration::from_secs(30),
            node.run_until(std::future::pending()),
        )
        .await??;
        ensure!(
            matches!(
                outcome,
                NodeOutcome::Fenced {
                    reason: FenceReason::NodeLeaseExpired,
                    ..
                }
            ),
            "{outcome:?}"
        );
        ensure!(fault.refused() > 0 && first.active_guests() == 0);
        let next = provider(image, Duration::ZERO)?;
        let (node, address) = start_fleet(
            &directory.path().join("second"),
            "workspace-second",
            app(next.clone()),
            bucket,
            core.handle().clone(),
        )
        .await?;
        let recovered = step(&address, "recover-owner").await;
        let shutdown = close(node).await;
        recovered?;
        shutdown?;
        ensure!(fault.is_isolated() && next.active_guests() == 0);
        Ok(())
    })
}

// Check the actual cached code, after instrumentation and dispatch rewriting.
// Counting raw bytes would also count immediates and custom sections.
fn check_smp_fences(cache: &std::path::Path) -> Result<()> {
    let mut modules = 0;
    for entry in std::fs::read_dir(cache)? {
        let path = entry?.path();
        if path.extension().is_none_or(|ext| ext != "wasm") {
            continue;
        }
        let data = std::fs::read(path)?;
        let code = data.get(32..).context("missing rewrite checksum")?;
        let mut fences = 0;
        for part in wasmparser::Parser::new(0).parse_all(code) {
            if let wasmparser::Payload::CodeSectionEntry(body) = part? {
                for op in body.get_operators_reader()? {
                    if matches!(op?, wasmparser::Operator::AtomicFence { .. }) {
                        fences += 1;
                    }
                }
            }
        }
        ensure!(fences == 6530, "SMP rewrite contains {fences} fences");
        modules += 1;
    }
    ensure!(modules == 1);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel SMP bundle"]
async fn workspace_smp() -> Result<()> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tools/qualification/unkernel/smp.wasm");
    let data = std::fs::read(path)?;
    ensure!(
        Image::compile_with_cpus(&data, 0).is_err() && Image::compile_with_cpus(&data, 17).is_err()
    );
    let single = std::fs::read(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/qualification/unkernel/unkernel.wasm"),
    )?;
    ensure!(Image::compile_with_cpus(&single, 2).is_err());
    ensure!(Image::compile_with_cpus(&data, 1).is_err());
    run_smp(&data, 2).await?;
    if std::env::var_os("CELLULE_UNKERNEL_SMP_MATRIX").is_some() {
        for count in [4, 8, 16] {
            run_smp(&data, count).await?;
        }
    }
    Ok(())
}

async fn run_smp(data: &[u8], count: u32) -> Result<()> {
    let image = if count == 2 {
        let cache = tempfile::tempdir()?;
        let cold = Image::compile_cached_with_cpus(data, cache.path(), count)?;
        ensure!(!cold.rewrite_cache_hit() && !cold.cache_hit());
        drop(cold);
        check_smp_fences(cache.path())?;
        // Boot, fork and recover from the cache without rewriting the SMP
        // kernel a second time. Device assets still use the pinned input.
        let warm = Image::compile_cached_with_cpus(data, cache.path(), count)?;
        ensure!(warm.rewrite_cache_hit() && warm.cache_hit());
        warm
    } else {
        Image::compile_with_cpus(data, count)?
    };
    exercise_smp(image, count, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel SMP bundle"]
async fn workspace_compact_smp() -> Result<()> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tools/qualification/unkernel/smp.wasm");
    let data = std::fs::read(path)?;
    let cache = tempfile::tempdir()?;
    let cold = Image::compile_cached_compact(&data, cache.path(), 2)?;
    ensure!(!cold.rewrite_cache_hit() && !cold.cache_hit());
    check_smp_fences(cache.path())?;
    exercise_smp(cold, 2, true).await?;
    // Compiler parallelism must not change the compiled kernel identity or
    // guest topology. Restore both ways across the same private cache.
    let parallel = Image::compile_cached_parallel(&data, cache.path(), 2, 3)?;
    ensure!(parallel.rewrite_cache_hit() && parallel.cache_hit());
    exercise_smp(parallel, 2, true).await?;
    let parallel_cache = tempfile::tempdir()?;
    let cold = Image::compile_cached_parallel(&data, parallel_cache.path(), 2, 3)?;
    ensure!(!cold.rewrite_cache_hit() && !cold.cache_hit());
    exercise_smp(cold, 2, true).await?;
    let matrix = std::env::var_os("CELLULE_UNKERNEL_SMP_MATRIX").is_some();
    for count in [2, 4, 8, 16] {
        if count > 2 && !matrix {
            break;
        }
        let warm = Image::compile_cached_compact(&data, parallel_cache.path(), count)?;
        ensure!(warm.rewrite_cache_hit() && warm.cache_hit());
        exercise_smp(warm, count, true).await?;
    }
    Ok(())
}

async fn exercise_smp(image: Image, count: u32, compact: bool) -> Result<()> {
    ensure!(image.virtual_cpus() == count);
    let image = Arc::new(image);
    let limits = cellule_container::unkernel::RuntimeLimits::default()
        .max_vcpus(count as usize)
        .total_memory_mib(512);
    let provider = Unkernel::new(
        Config::wasmtime("Counter", image, Ownership::LocalChecksAndExpiry)?
            .checkpoint_key([42; 32])
            .resource_limits(limits)?
            .workspace_idle_timeout(Duration::from_secs(60))?,
    );
    let fixture = Fixture {
        provider: provider.clone(),
        held: Arc::default(),
    };
    let directory = tempfile::tempdir()?;
    let (node, address) =
        native::start_configured(directory.path(), Arc::new(fixture), |config, _, _| {
            config.runtime.handler_budget = Duration::from_secs(60);
            config.actor.core.operation_deadline_ms = Some(70_000);
        })
        .await?;
    let result = async {
        let profile = if compact { "-compact" } else { "" };
        step(&address, &format!("smp-start{profile}-{count}")).await?;
        step(&address, &format!("smp-recover{profile}-{count}")).await
    }
    .await;
    let shutdown = close(node).await;
    result?;
    shutdown?;
    ensure!(provider.active_guests() == 0);
    let usage = provider.resource_usage().unwrap();
    ensure!(usage.peak_vcpus == count as usize && usage.peak_checkpoint_bytes > 0);
    ensure!(usage.vcpus == 0 && usage.memory_bytes == 0);
    ensure!(usage.guests == 0 && usage.checkpoint_bytes == 0 && usage.refusals == 0);
    Ok(())
}
