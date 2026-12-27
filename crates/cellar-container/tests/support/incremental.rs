// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::*;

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
    let now = cellar::asyncrt::instant;
    match stage {
        "inc-create" => {
            let mut ws = provider.create_workspace(context, "source").await?;
            let hash = command(&mut ws, context, "dd if=/dev/urandom of=/tmp/data bs=65536 count=32 2>/dev/null; sha256sum /tmp/data").await?;
            db.put_json("hash", &json!(hash))?;
            let original = stored_bytes(&db)?;
            ensure!(original > 2_000_000);
            ensure!(ws.fork_many(context, &[]).await.is_err());
            ensure!(ws.fork_many(context, &["one", "one"]).await.is_err());
            ensure!(ws.fork_many(context, &["one", "source"]).await.is_err());
            let t = now();
            let forks = ws.fork_many(context, &["one", "two", "three"]).await?;
            let fork_ms = t.elapsed().as_secs_f64() * 1000.;
            ensure!(stored_bytes(&db)? == original);
            let t = now();
            for (id, mut child) in forks.into_iter().enumerate() {
                let script = format!("sha256sum /tmp/data; echo {id} >/tmp/child");
                ensure!(command(&mut child, context, &script).await? == hash);
                ensure!(child.generation() == 2);
                child.hibernate(context).await?;
            }
            let run_ms = t.elapsed().as_secs_f64() * 1000.;
            let growth = stored_bytes(&db)? - original;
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

async fn lifecycle(image: Arc<Image>) -> Result<()> {
    let directory = tempfile::tempdir()?;
    for stage in ["inc-create", "inc-restore", "inc-validate"] {
        let config = Config::wasmtime("Counter", image.clone(), Ownership::LocalChecksAndExpiry)?
            .checkpoint_key([42; 32])
            .limits(2, 96, Duration::from_secs(120))?;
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
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn workspace_forks_under_load() -> Result<()> {
    let kernel = image()?;
    let (a, b) = tokio::join!(lifecycle(kernel.clone()), lifecycle(kernel));
    a?;
    b
}
