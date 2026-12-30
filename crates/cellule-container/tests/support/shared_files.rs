// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use cellule_container::unkernel::RuntimeLimits;

const NAME: &str = "binary";
const SIZE: usize = (1 << 20) + 4097;
const TIMEOUT: Duration = Duration::from_secs(20);

pub(super) async fn invoke(provider: &Unkernel, ctx: &Context, phase: &str) -> Result<()> {
    let payload: Vec<u8> = (0..1 << 20).map(|i| (i ^ (i >> 12)) as u8).collect();
    let parent = provider.sandbox(ctx, "shared").await?;
    if phase == "shm-create" {
        let mut live = parent.session(TIMEOUT).await?;
        for invalid in ["", ".", "..", "a/b", "x\0y", &"z".repeat(256)] {
            ensure!(live.create_shared_file(ctx, invalid, 1).await.is_err());
        }
        ensure!(live
            .create_shared_file(ctx, NAME, (16 << 20) + 1)
            .await
            .is_err());
        ensure!(live
            .read_shared_file_at(ctx, NAME, usize::MAX, 2)
            .await
            .is_err());
        ensure!(live
            .read_shared_file_at(ctx, NAME, 0, payload.len() + 1)
            .await
            .is_err());
        live.create_shared_file(ctx, NAME, SIZE)
            .await
            .context("create kwshm file")?;
        ensure!(live.read_shared_file_at(ctx, NAME, SIZE - 15, 15).await? == [0; 15]);
        live.write_shared_file_at(ctx, NAME, 4095, &payload).await?;
        ensure!(
            live.read_shared_file_at(ctx, NAME, 4095, payload.len())
                .await?
                == payload
        );
        // Cross the ABI boundary in each direction. An ordinary guest
        // process reads the host's bytes and creates a separate shmem file.
        let (first, last) = futures_util::join!(
            live.write_shared_file_at(ctx, NAME, 0, b"host"),
            live.write_shared_file_at(ctx, NAME, SIZE - 2, b"ok")
        );
        first?;
        last?;
        ensure!(live.read_shared_file_at(ctx, NAME, SIZE - 2, 2).await? == b"ok");
        let command = r#"test "$(stat -c %a /dev/shm/binary)" = 600
            test "$(head -c 4 /dev/shm/binary)" = host
            printf 'guest' > /dev/shm/reply"#;
        let task = live.spawn(ctx, ["sh", "-ec", command]).await?;
        ensure!(task.wait(ctx).await? == 0);
        ensure!(live.read_shared_file_at(ctx, "reply", 0, 5).await? == b"guest");
        ensure!(live.quiescent());
        live.fork_live(ctx, "shared-child").await?;
        live.write_shared_file_at(ctx, NAME, 0, b"edit").await?;
        ensure!(live.commit(ctx).await?.generation() == 1);
        return Ok(());
    }
    ensure!(parent.generation() == 1);
    if phase == "shm-mismatch" {
        let error = parent
            .session(TIMEOUT)
            .await
            .err()
            .context("accepted wrong device profile")?;
        ensure!(
            error
                .chain()
                .any(|e| e.to_string() == "checkpoint authentication failed"),
            "{error:#}"
        );
        ensure!(provider.active_guests() == 0);
        return Ok(());
    }
    ensure!(phase == "shm-recover");
    let live = parent.session(TIMEOUT).await?;
    ensure!(live.read_shared_file_at(ctx, NAME, 0, 4).await? == b"edit");
    ensure!(
        live.read_shared_file_at(ctx, NAME, 4095, payload.len())
            .await?
            == payload
    );
    live.write_shared_file_at(ctx, NAME, 0, b"lost").await?;
    ensure!(live
        .write_shared_file_at(ctx, NAME, SIZE - 1, b"xx")
        .await
        .is_err());
    ensure!(live.commit(ctx).await.is_err());
    let live = provider
        .sandbox(ctx, "shared-child")
        .await?
        .session(TIMEOUT)
        .await?;
    ensure!(live.read_shared_file_at(ctx, NAME, 0, 4).await? == b"host");
    ensure!(live.read_shared_file_at(ctx, "reply", 0, 5).await? == b"guest");
    ensure!(live.create_shared_file(ctx, NAME, 1).await.is_err());
    ensure!(live.commit(ctx).await.is_err());
    let stale = provider
        .sandbox(ctx, "shared")
        .await?
        .session(TIMEOUT)
        .await?;
    let mut owner = provider.sandbox(ctx, "shared").await?;
    ensure!(stale
        .write_shared_file_at(ctx, NAME, 0, b"late")
        .await
        .is_err());
    ensure!(owner.generation() == 1 && owner.read_file("/dev/shm/reply", 5).await? == b"guest");
    let live = owner.session(TIMEOUT).await?;
    ensure!(live.read_shared_file_at(ctx, NAME, 0, 4).await? == b"edit");
    live.abort().await?;
    provider.sandbox(ctx, "shared").await?.delete().await?;
    provider.sandbox(ctx, "shared-child").await?.delete().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn shared_files_survive_fork_and_restart() -> Result<()> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tools/qualification/unkernel");
    for (cpus, file) in [(1, "unkernel.wasm"), (2, "smp.wasm")] {
        let kernel = std::fs::read(root.join(file))?;
        let directory = tempfile::tempdir()?;
        let cache = tempfile::tempdir()?;
        for phase in ["shm-create", "shm-mismatch", "shm-recover"] {
            let image = Image::compile_cached_with_cpus(&kernel, cache.path(), cpus)?;
            let image = Arc::new(if phase == "shm-mismatch" {
                image
            } else {
                image.with_shared_files()?
            });
            let config = || provider_config(image.clone(), Duration::from_secs(15));
            if phase == "shm-create" {
                ensure!(config()?.kwsnap1("scope", None).is_err());
                ensure!(config()?.trusted_template_exchange("scope").is_err());
            }
            let limits = RuntimeLimits::default()
                .max_vcpus(cpus as usize)
                .total_memory_mib(512);
            let provider = Unkernel::new(config()?.resource_limits(limits)?);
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
            let result = step(&address, phase).await;
            let shutdown = close(node).await;
            result.with_context(|| format!("{cpus} vCPUs, {phase}"))?;
            shutdown?;
            let usage = provider
                .resource_usage()
                .context("missing shared file usage")?;
            if phase == "shm-mismatch" {
                ensure!(usage.peak_vcpus == 0);
            } else {
                ensure!(usage.peak_vcpus == cpus as usize && usage.peak_checkpoint_bytes > 0);
            }
            ensure!(provider.active_guests() == 0 && usage.vcpus == 0 && usage.memory_bytes == 0);
        }
    }
    Ok(())
}
