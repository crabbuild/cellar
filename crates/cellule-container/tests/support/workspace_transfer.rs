// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Each phase boots from the replicated fleet store with an empty node root.
//! The default test runs all phases locally. CI runs one phase per machine.
use super::*;
use cellule::sdk::linux_sandbox::{Command, Outcome, Request as Action};
use cellule_container::unkernel::{RuntimeLimits, SandboxManager};
use std::env::consts::ARCH;

// A second sandbox in the same cell crosses every transfer via the public
// manager. The same SQLite replica also contains the lower-level SMP guest.
async fn managed(ctx: &Context, provider: &Unkernel, prior: Option<(u64, i64)>) -> Result<()> {
    let epoch = ctx.identity().context("missing cell")?.epoch;
    let manager = SandboxManager::new(provider.clone());
    let request = |expected_epoch, command| Action {
        name: "managed".into(),
        expected_epoch: Some(expected_epoch),
        command,
    };
    let generation = if let Some((old, generation)) = prior {
        let stale = manager
            .execute(ctx, request(old, Command::Destroy))
            .await
            .unwrap_err();
        ensure!(stale.is::<WorkspaceFenced>());
        let found = manager
            .execute(ctx, request(epoch, Command::Inspect))
            .await?;
        ensure!(found.generation == generation && found.epoch == epoch && !found.resident);
        generation
    } else {
        ensure!(
            manager
                .execute(ctx, request(epoch, Command::Create))
                .await?
                .generation
                == 0
        );
        0
    };
    let script = if let Some((old, _)) = prior {
        format!("test \"$(cat /tmp/epoch)\" = {old}; echo {epoch} >/tmp/epoch")
    } else {
        format!("echo {epoch} >/tmp/epoch")
    };
    let run = Command::Exec {
        argv: vec!["sh".into(), "-ec".into(), script],
    };
    let result = manager.execute(ctx, request(epoch, run)).await?;
    ensure!(
        matches!(result.result, Outcome::Executed { exit_code: 0, .. })
            && result.generation == generation + 1
    );
    let saved = manager
        .execute(ctx, request(epoch, Command::Hibernate))
        .await?;
    ensure!(!saved.resident && saved.generation == result.generation);
    Ok(())
}

pub(super) async fn invoke(context: &Context, app: &Fixture, step: &str) -> Result<()> {
    let db = context.storage()?;
    let epoch = context.identity().context("missing cell")?.epoch;
    let provider = &app.provider;
    let (phase, from) = step
        .strip_prefix("handoff-")
        .unwrap()
        .split_once('-')
        .context("missing host")?;
    let (mut ws, generation, expected) = if phase == "export" {
        ensure!(from == ARCH && db.get_json("handoff")?.is_none());
        managed(context, provider, None).await?;
        let mut source = provider.create_workspace(context, "agent").await?;
        command(&mut source, context, "echo seed >/tmp/base").await?;
        source.hibernate(context).await?;
        (source, 1, String::new())
    } else {
        let previous = db.get_json("handoff")?.context("missing replica receipt")?;
        let generation = match phase {
            "promote" => 2,
            "verify" => 3,
            _ => anyhow::bail!("unexpected handoff"),
        };
        ensure!(previous["arch"] == from && previous["generation"] == generation);
        let old = previous["epoch"].as_u64().context("missing epoch")?;
        ensure!(epoch > old, "ownership epoch did not advance");
        managed(context, provider, Some((old, generation - 1))).await?;
        let mut stale = provider.workspace(context, "agent").await?;
        let current = provider.workspace(context, "agent").await?;
        ensure!(stale
            .run(context, shell("touch /tmp/stale"))
            .await
            .unwrap_err()
            .is::<WorkspaceFenced>());
        ensure!(stale
            .delete(context)
            .await
            .unwrap_err()
            .is::<WorkspaceFenced>());
        (current, generation, format!("{from}/{old}/{generation}"))
    };
    ensure!(ws.generation() == generation && !ws.resident());
    // After booting on a new owner, abandon a changed machine before
    // publication. A subsequent recovery must see the same committed image.
    let abandoned = ws
        .run(
            context,
            shell("echo abandoned >/tmp/base; touch /tmp/stale; exit 23"),
        )
        .await?;
    ensure!(abandoned.exit_code == 23 && ws.generation() == generation && !ws.resident());
    let next = generation + 1;
    let script = format!(
        "test ! -e /tmp/stale; test $(cat /tmp/base) = seed; cat /sys/devices/system/cpu/online; \
         if test -f /tmp/owner; then cat /tmp/owner; fi; \
         printf '%s' '{ARCH}/{epoch}/{next}' > /tmp/owner"
    );
    let actual = command(&mut ws, context, &script).await?;
    ensure!(
        actual == format!("0-1\n{expected}").as_bytes(),
        "restored wrong VM state"
    );
    ensure!(ws.generation() == next && ws.resident());
    let (_, rows, _) = db.sql(
        "SELECT COUNT(*) FROM unkernel_workspaces w
         JOIN unkernel_workspace_deltas d ON w.artifact=d.artifact WHERE w.name='agent'",
        &[],
    )?;
    ensure!(
        rows[0][0] == 1,
        "handoff must exercise incremental recovery"
    );
    db.put_json(
        "handoff",
        &json!({"arch": ARCH, "epoch": epoch, "generation": next}),
    )?;
    db.sync().await?;
    *app.held.lock().unwrap() = Some(ws);
    Ok(())
}

async fn owner(bucket: &Bucket, name: &str) -> Result<(String, bytes::Bytes, String, u64)> {
    let owners: Vec<_> = bucket
        .list("cells/")
        .await?
        .into_iter()
        .filter(|item| item.location.as_ref().ends_with("/own.json"))
        .collect();
    ensure!(owners.len() == 1, "expected one replicated cell");
    let key = owners[0].location.to_string();
    let (bytes, token) = bucket.get(&key).await?.context("missing owner")?;
    let record: Value = serde_json::from_slice(&bytes)?;
    ensure!(record["node"] == name, "unexpected fleet owner: {record}");
    let epoch = record["epoch"].as_u64().context("missing epoch")?;
    Ok((key, bytes, token, epoch))
}

async fn phase(
    path: &Path,
    stage: &str,
    from: &str,
    image: Arc<Image>,
    core: tokio::runtime::Handle,
) -> Result<()> {
    let (name, prior) = match stage {
        "export" => ("workspace-source", None),
        "promote" => ("workspace-successor", Some("workspace-source")),
        "verify" => ("workspace-witness", Some("workspace-successor")),
        _ => anyhow::bail!("unsupported workspace phase"),
    };
    ensure!(matches!(from, "aarch64" | "x86_64"));
    ensure!(path.is_file() == prior.is_some(), "unexpected input store");
    let directory = tempfile::tempdir()?;
    let bucket = Bucket::open_dev(path)?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    // Independent store handles model delayed conditional writes by clients
    // that were disconnected from the authority during takeover.
    let stale_clients = if prior.is_some() {
        (0..4)
            .map(|_| Bucket::open_dev(path))
            .collect::<Result<Vec<_>>>()?
    } else {
        Vec::new()
    };
    let previous = match prior {
        Some(node) => Some(domain.run(owner(&bucket, node)).await??),
        None => None,
    };
    let (isolated, fault) = store_outage::Outage::wrap(&bucket)?;
    let slots = if stage == "promote" { 2 } else { 1 };
    let cpus = image.virtual_cpus() as usize;
    let provider = Unkernel::new(
        Config::wasmtime("Counter", image, Ownership::LocalChecksAndExpiry)?
            .limits(4, 96, Duration::from_secs(120))?
            .checkpoint_key([42; 32])
            .workspace_idle_timeout(Duration::from_secs(90))?
            .resource_limits(
                RuntimeLimits::default()
                    .max_vcpus(cpus * slots)
                    .total_memory_mib(256 + 96 * slots),
            )?,
    );
    let app = Arc::new(Fixture {
        provider: provider.clone(),
        held: Arc::default(),
    });
    let (node, address) = start_weighted(
        directory.path(),
        name,
        app.clone(),
        isolated,
        core,
        Some((&provider, slots)),
    )
    .await?;
    let result = async {
        step(&address, &format!("handoff-{stage}-{from}")).await?;
        ensure!(provider.active_guests() == 1);
        let current = owner(&bucket, name).await?;
        if let Some((key, bytes, token, epoch)) = previous {
            ensure!(current.0 == key && current.2 != token && current.3 > epoch);
            // Replay the former owner's exact conditional write against the
            // successor's store. A transport error is not proof of fencing.
            ensure!(bucket
                .put_cas(&key, bytes.clone(), Some(&token))
                .await?
                .is_none());
            let late = futures_util::future::join_all(
                stale_clients
                    .iter()
                    .map(|client| client.put_cas(&key, bytes.clone(), Some(&token))),
            )
            .await;
            ensure!(late.len() == 4);
            for attempt in late {
                ensure!(attempt?.is_none(), "accepted a late owner");
            }
            ensure!(owner(&bucket, name).await? == current);
        }
        Ok::<_, anyhow::Error>(current.3)
    };
    let result = domain.run(result).await?;
    domain.shutdown().await;
    let epoch = match result {
        Ok(epoch) => epoch,
        Err(error) => {
            close(node).await?;
            return Err(error);
        }
    };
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
    ensure!(fault.refused() > 0 && provider.active_guests() == 0);
    let usage = provider.resource_usage().context("governor")?;
    ensure!(
        usage.peak_vcpus == cpus
            && usage.guests == 0
            && usage.vcpus == 0
            && usage.memory_bytes == 0,
        "{usage:?}"
    );
    let retained = app
        .held
        .lock()
        .unwrap()
        .take()
        .context("missing workspace")?;
    ensure!(!retained.resident());
    eprintln!("workspace {stage} {from} -> {ARCH} epoch={epoch} generation={} stale_cas_rejected={} lease_expired=true active_guests=0", retained.generation(), prior.is_some());
    Ok(())
}

#[test]
#[ignore = "requires pinned unkernel and the native fleet"]
fn workspace_handoff() -> Result<()> {
    let runtime = |threads| {
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(threads)
            .enable_all()
            .build()
    };
    let core = runtime(2)?;
    let host = runtime(4)?;
    let kernel = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tools/qualification/unkernel/unkernel.wasm");
    let image = Arc::new(Image::compile_with_cpus(&std::fs::read(kernel)?, 2)?);
    let run = |path: &Path, stage: &str, from: &str| {
        host.block_on(phase(
            path,
            stage,
            from,
            image.clone(),
            core.handle().clone(),
        ))?;
        host.block_on(fork_transfer::phase(
            &path.with_extension("fork"),
            stage,
            image.clone(),
        ))
    };
    if let Some(path) = std::env::var_os("CELLULE_WORKSPACE_FIXTURE") {
        return run(
            Path::new(&path),
            &std::env::var("CELLULE_WORKSPACE_PHASE")?,
            &std::env::var("CELLULE_WORKSPACE_FROM")?,
        );
    }
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("fleet.sqlite");
    for stage in ["export", "promote", "verify"] {
        run(&path, stage, ARCH)?;
    }
    Ok(())
}
