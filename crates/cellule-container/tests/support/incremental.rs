// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use cellule_container::unkernel::{ResourceLimit, RuntimeLimits};

const COMPUTE_CHECKPOINT_MIB: usize = 36;

fn stored_bytes(db: &Storage) -> Result<u64> {
    let (_, rows, _) = db.sql(
        "SELECT (SELECT COALESCE(SUM(length(data)),0) FROM unkernel_workspace_parts)
             + (SELECT COALESCE(SUM(length(data)),0) FROM unkernel_workspace_deltas)",
        &[],
    )?;
    rows[0][0].as_u64().context("checkpoint bytes")
}

pub(super) async fn invoke(context: &Context, provider: &Unkernel, stage: &str) -> Result<()> {
    let db = context.storage()?;
    let now = cellule::asyncrt::instant;
    match stage {
        "inc-limit" => {
            let mut ws = provider.create_workspace(context, "tiny").await?;
            let refused = ws
                .run(context, shell("echo data >/tmp/state"))
                .await
                .unwrap_err();
            ensure!(
                refused.downcast_ref::<ResourceLimit>() == Some(&ResourceLimit::WorkspaceRetention),
                "{refused:#}"
            );
            ensure!(
                ws.generation() == 0 && stored_bytes(&db)? == 0 && provider.active_guests() == 0
            );
            ws.delete(context).await?;
        }
        "inc-create" => {
            let mut ws = provider.create_workspace(context, "source").await?;
            let hash = command(&mut ws, context, "dd if=/dev/urandom of=/tmp/data bs=65536 count=32 2>/dev/null; sha256sum /tmp/data").await?;
            db.put_json("hash", &json!(hash))?;
            let initial = ws.last_checkpoint().context("missing initial capture")?;
            ensure!(initial.read_bytes > 0 && initial.reused_bytes == 0);
            let original = stored_bytes(&db)?;
            ensure!(original > 2_000_000);
            let full = ws
                .last_publication()
                .context("missing initial publication")?;
            ensure!(!full.incremental && full.sealed_bytes as u64 == original);
            ensure!(ws.fork_many(context, &[]).await.is_err());
            ensure!(ws.fork_many(context, &["one", "one"]).await.is_err());
            ensure!(ws.fork_many(context, &["one", "source"]).await.is_err());
            ws.save_template(context, "pin").await?;
            let refused = ws
                .fork_many(context, &["one", "two", "three"])
                .await
                .err()
                .context("retention exceeded")?;
            ensure!(
                refused.downcast_ref::<ResourceLimit>() == Some(&ResourceLimit::WorkspaceRetention)
            );
            provider.delete_template(context, "pin").await?;
            let t = now();
            let forks = ws.fork_many(context, &["one", "two", "three"]).await?;
            let fork_ms = t.elapsed().as_secs_f64() * 1000.;
            ensure!(stored_bytes(&db)? == original);
            let t = now();
            let mut samples = Vec::new();
            let mut sealed = 0;
            for (id, mut child) in forks.into_iter().enumerate() {
                ensure!(child.last_checkpoint().is_none());
                ensure!(child.last_publication().is_none());
                let script = format!("sha256sum /tmp/data; echo {id} >/tmp/child");
                ensure!(command(&mut child, context, &script).await? == hash);
                ensure!(child.generation() == 2);
                let sample = child.last_checkpoint().context("missing fork capture")?;
                let published = child
                    .last_publication()
                    .context("missing fork publication")?;
                ensure!(published.incremental && published.pages.capture == sample.capture);
                sealed += published.sealed_bytes as u64;
                if cfg!(any(target_os = "linux", target_os = "macos")) {
                    ensure!(
                        sample.reused_bytes >= 2 * 1024 * 1024
                            && sample.read_bytes < initial.read_bytes,
                        "expected dirty tracking: {sample:?} vs {initial:?}"
                    );
                }
                samples.push(sample);
                child.hibernate(context).await?;
            }
            let run_ms = t.elapsed().as_secs_f64() * 1000.;
            let growth = stored_bytes(&db)? - original;
            ensure!(growth == sealed, "mismatched stored delta bytes");
            eprintln!("workspace captures initial={initial:?} children={samples:?}");
            eprintln!("workspace load fork_ms={fork_ms:.3} run_ms={run_ms:.3} original={original} added={growth}");
            ensure!(growth < original, "expected bounded checkpoint deltas");
            let (_, rows, _) = db.sql(
                "SELECT COUNT(*), COUNT(DISTINCT base) FROM unkernel_workspace_deltas",
                &[],
            )?;
            ensure!(rows[0] == [json!(3), json!(1)]);
            ws.delete(context).await?;
        }
        "inc-restore" => {
            for (id, name) in ["one", "two", "three"].into_iter().enumerate() {
                let mut child = provider.workspace(context, name).await?;
                let script = format!("test $(cat /tmp/child) = {id}; sha256sum /tmp/data");
                let hash = command(&mut child, context, &script).await?;
                ensure!(db.get_json("hash")? == Some(json!(hash)));
                child.delete(context).await?;
            }
            ensure!(stored_bytes(&db)? == 0);
        }
        "inc-resident" | "inc-compute" => {
            let mut source = provider.create_workspace(context, "resident").await?;
            let compute = stage == "inc-compute";
            let size = if compute {
                // Keep the in-guest data nonzero and compressible. A second
                // copy of this base must exceed the checkpoint governor.
                command(&mut source, context, r"echo source >/tmp/name; dd if=/dev/zero bs=65536 count=256 2>/dev/null | tr '\000' x >/tmp/blob").await?;
                let bytes = provider
                    .resource_usage()
                    .context("missing governor")?
                    .checkpoint_bytes;
                ensure!(
                    bytes > COMPUTE_CHECKPOINT_MIB * 1024 * 1024 / 2,
                    "base only charged {bytes}"
                );
                eprintln!("compute workspace base_bytes={bytes} checkpoint_limit_mib={COMPUTE_CHECKPOINT_MIB}");
                16 << 20
            } else {
                command(&mut source,context,"echo source >/tmp/name; dd if=/dev/urandom of=/tmp/blob bs=65536 count=32 2>/dev/null").await?;
                2 << 20
            };
            let before = cellule::sdk::memory::resident_bytes();
            let mut siblings = source.fork_many(context, &["red", "green", "blue"]).await?;
            for (id, child) in siblings.iter_mut().enumerate() {
                let script = format!("cat /tmp/name; echo {id} >/tmp/name; echo {id} >>/tmp/blob");
                ensure!(command(child, context, &script).await? == b"source\n");
                if compute {
                    let report = child
                        .last_publication()
                        .context("missing fork publication")?;
                    ensure!(
                        report.incremental
                            && report.pages.read_bytes >= size
                            && report.pages.reused_bytes == 0
                    );
                }
            }
            ensure!(
                provider.active_guests() == 4
                    && source.resident()
                    && siblings.iter().all(Workspace::resident)
            );
            let live = cellule::sdk::memory::resident_bytes();
            eprintln!(
                "workspace resident guests=4 process_rss_before={before} process_rss_live={live}"
            );
            ensure!(
                command(&mut source, context, "cat /tmp/name; wc -c </tmp/blob").await?
                    == format!("source\n{size}\n").as_bytes()
            );
            for (id, mut child) in siblings.into_iter().enumerate() {
                // A second warm capture must still include earlier writes.
                let script = format!("test $(cat /tmp/name) = {id}; echo warm >/tmp/second");
                command(&mut child, context, &script).await?;
                child.hibernate(context).await?;
                let script=format!("test $(cat /tmp/name) = {id}; test $(tail -c 2 /tmp/blob) = {id}; cat /tmp/second");
                ensure!(command(&mut child, context, &script).await? == b"warm\n");
                // A fresh claim has no inherited Weak pointer. Even the
                // first read must fit beside the resident parent's base.
                let generation = child.generation();
                child.hibernate(context).await?;
                let mut reopened = provider
                    .workspace(context, ["red", "green", "blue"][id])
                    .await?;
                ensure!(reopened.generation() == generation && !reopened.resident());
                ensure!(command(&mut reopened, context, &script).await? == b"warm\n");
                ensure!(reopened.generation() == generation + 1);
                ensure!(child.run(context, shell("true")).await.is_err());
                reopened.delete(context).await?;
            }
            if compute {
                // A resident base may accelerate a restore, but corrupting
                // the authenticated bytes in SQLite must still prevent boot.
                drop(source.fork(context, "damaged").await?);
                let mut child = provider.workspace(context, "damaged").await?;
                let mut delta = source.fork(context, "damaged-delta").await?;
                command(&mut delta, context, "echo overlay >/tmp/name").await?;
                ensure!(delta.last_publication().is_some_and(|p| p.incremental));
                delta.hibernate(context).await?;
                drop(delta);
                let mut delta = provider.workspace(context, "damaged-delta").await?;
                let (_, _, changed) = db.sql(
                    "UPDATE unkernel_workspace_parts SET data=zeroblob(length(data)) WHERE part=0",
                    &[],
                )?;
                ensure!(changed == 1 && source.resident());
                let before = child.generation();
                let err = child.run(context, shell("true")).await.unwrap_err();
                ensure!(
                    err.to_string().contains("workspace base changed"),
                    "{err:#}"
                );
                ensure!(child.generation() == before && !child.resident());
                let before = delta.generation();
                let err = delta.run(context, shell("true")).await.unwrap_err();
                ensure!(
                    err.to_string().contains("workspace base changed"),
                    "{err:#}"
                );
                ensure!(delta.generation() == before && !delta.resident());
                delta.delete(context).await?;
                child.delete(context).await?;
            }
            source.delete(context).await?;
            ensure!(stored_bytes(&db)? == 0);
        }
        "inc-replace" => {
            let mut ws = provider.create_workspace(context, "replace").await?;
            command(&mut ws, context, "echo base >/tmp/data").await?;
            command(&mut ws, context, "echo old >/tmp/data").await?;
            ensure!(ws.last_publication().is_some_and(|p| p.incremental));
            let before = stored_bytes(&db)?;
            // Fail precisely between reclamation and replacement. The next
            // cold open must see the old head, delta and its only base.
            db.sql(
                "CREATE TRIGGER reject_delta BEFORE INSERT ON unkernel_workspace_deltas
                 WHEN NOT EXISTS (SELECT 1 FROM unkernel_workspace_deltas)
                 BEGIN SELECT RAISE(ABORT,'replacement refused'); END",
                &[],
            )?;
            let error = ws
                .run(context, shell("echo lost >/tmp/data"))
                .await
                .unwrap_err();
            ensure!(
                format!("{error:#}").contains("replacement refused"),
                "{error:#}"
            );
            ensure!(ws.generation() == 2 && !ws.resident() && stored_bytes(&db)? == before);
            db.sql("DROP TRIGGER reject_delta", &[])?;
            drop(ws);
            let mut ws = provider.workspace(context, "replace").await?;
            ensure!(ws.generation() == 2);
            ensure!(
                command(&mut ws, context, "cat /tmp/data; echo pinned >/tmp/data").await?
                    == b"old\n"
            );
            ensure!(ws.last_publication().is_some_and(|p| p.incremental));
            ws.save_template(context, "pin").await?;
            command(&mut ws, context, "echo new >/tmp/data").await?;
            ws.delete(context).await?;
            let pin = provider.load_template(context, "pin").await?;
            let result = provider
                .run_prepared(context, &pin, shell("cat /tmp/data"))
                .await?;
            ensure!(result.exit_code == 0 && result.stdout == b"pinned\n");
            pin.invalidate();
            provider.delete_template(context, "pin").await?;
            ensure!(stored_bytes(&db)? == 0);
        }
        "inc-validate" => {
            let mut ws = provider.create_workspace(context, "check").await?;
            command(&mut ws, context, "echo first >/tmp/data").await?;
            command(&mut ws, context, "echo second >/tmp/data").await?;
            // Exercise both cache and cold recovery. Substituting a different
            // valid delta for this head must fail authentication.
            let mut sibling = ws.fork(context, "sibling").await?;
            ensure!(
                command(
                    &mut sibling,
                    context,
                    "cat /tmp/data; echo third >/tmp/data"
                )
                .await?
                    == b"second\n"
            );
            sibling.hibernate(context).await?;
            let (_, _, changed) = db.sql(
                "UPDATE unkernel_workspace_deltas SET data=(
                  SELECT data FROM unkernel_workspace_deltas d JOIN unkernel_workspaces w
                    ON w.artifact=d.artifact WHERE w.name='check')
                 WHERE artifact=(SELECT artifact FROM unkernel_workspaces WHERE name='sibling')",
                &[],
            )?;
            ensure!(changed == 1);
            ensure!(sibling.run(context, shell("true")).await.is_err());
            ensure!(sibling.generation() == 2);
            sibling.delete(context).await?;
            // Force a new full object and check that the superseded delta
            // and its otherwise unreachable base have both been collected.
            command(
                &mut ws,
                context,
                "dd if=/dev/urandom of=/tmp/data bs=65536 count=32 2>/dev/null",
            )
            .await?;
            let (_, rows, _) = db.sql("SELECT COUNT(DISTINCT artifact), (SELECT COUNT(*) FROM unkernel_workspace_deltas) FROM unkernel_workspace_parts", &[])?;
            ensure!(rows[0] == [json!(1), json!(0)]);
            let full = ws.last_publication().context("missing replacement base")?;
            ensure!(!full.incremental && full.sealed_bytes as u64 == stored_bytes(&db)?);
            let mut child = ws.fork(context, "uncached").await?;
            db.sql("DELETE FROM unkernel_workspace_parts WHERE part=0", &[])?;
            ensure!(child.run(context, shell("true")).await.is_err());
            ensure!(ws.run(context, shell("true")).await.is_err());
            ensure!(ws.generation() == 3);
            ws.hibernate(context).await?;
            child.delete(context).await?;
            ws.delete(context).await?;
            ensure!(stored_bytes(&db)? == 0);
        }
        _ => anyhow::bail!("unexpected checkpoint step"),
    }
    Ok(())
}

async fn stages(image: Arc<Image>, names: &[&str]) -> Result<()> {
    let directory = tempfile::tempdir()?;
    for &stage in names {
        let config = Config::wasmtime("Counter", image.clone(), Ownership::LocalChecksAndExpiry)?
            .checkpoint_key([42; 32])
            .limits(
                if matches!(stage, "inc-resident" | "inc-compute") {
                    4
                } else {
                    2
                },
                96,
                Duration::from_secs(120),
            )?;
        let config = match stage {
            "inc-limit" => config.workspace_retention(1, 1)?,
            "inc-create" => config.workspace_retention(4, 64 << 20)?,
            "inc-compute" => config.resource_limits(
                RuntimeLimits::default().checkpoint_memory_mib(COMPUTE_CHECKPOINT_MIB),
            )?,
            _ => config,
        };
        let provider = Unkernel::new(config);
        let fixture = Fixture {
            provider: provider.clone(),
            held: Arc::default(),
        };
        let (node, address) =
            native::start_configured(directory.path(), Arc::new(fixture), |config, _, _| {
                config.runtime.handler_budget = Duration::from_secs(60);
                config.actor.core.operation_deadline_ms = Some(70_000);
            })
            .await?;
        let result = step(&address, stage).await;
        close(node).await?;
        result?;
        ensure!(provider.active_guests() == 0);
        if let Some(usage) = provider.resource_usage() {
            ensure!(usage.memory_bytes == 0 && usage.checkpoint_bytes == 0 && usage.refusals == 0);
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn workspace_forks_under_load() -> Result<()> {
    let kernel = image()?;
    let names = [
        "inc-limit",
        "inc-create",
        "inc-restore",
        "inc-replace",
        "inc-validate",
        "inc-resident",
    ];
    let (a, b) = tokio::join!(stages(kernel.clone(), &names), stages(kernel, &names));
    a?;
    b
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn compute_forks_with_one_checkpoint_budget() -> Result<()> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tools/qualification/unkernel/unkernel.wasm");
    let cache = tempfile::tempdir()?;
    let kernel = Image::compile_cached_compute(&std::fs::read(path)?, cache.path())?;
    stages(Arc::new(kernel), &["inc-compute"]).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn compact_compute_forks_with_one_checkpoint_budget() -> Result<()> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tools/qualification/unkernel/unkernel.wasm");
    let bytes = std::fs::read(path)?;
    let cache = tempfile::tempdir()?;
    let cold = Image::compile_cached_compact_compute(&bytes, cache.path())?;
    ensure!(!cold.cache_hit() && !cold.rewrite_cache_hit());
    ensure!(cold.virtual_cpus() == 1 && cold.guest_jit_stats().is_none());
    drop(cold);
    let parallel = Image::compile_cached_parallel_compact_compute(&bytes, cache.path(), 3)?;
    ensure!(parallel.cache_hit() && parallel.rewrite_cache_hit());
    ensure!(parallel.virtual_cpus() == 1 && parallel.guest_jit_stats().is_none());
    drop(parallel);
    let second = tempfile::tempdir()?;
    let fresh = Image::compile_cached_parallel_compact_compute(&bytes, second.path(), 3)?;
    ensure!(!fresh.cache_hit() && !fresh.rewrite_cache_hit());
    drop(fresh);
    let warm = Image::compile_cached_compact_compute(&bytes, second.path())?;
    ensure!(warm.cache_hit() && warm.rewrite_cache_hit());
    stages(Arc::new(warm), &["inc-compute"]).await
}
