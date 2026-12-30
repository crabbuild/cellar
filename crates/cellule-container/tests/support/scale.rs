// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Release-scale tests use the normal cell, SQLite and guest paths. A second
//! node lifetime reopens only committed state from the first.
use super::*;
use cellule_container::unkernel::RuntimeLimits;
use tokio::sync::mpsc;

#[path = "volume_pressure.rs"]
mod pressure;

const MIB: usize = 1 << 20;
const FILE: usize = 256 * MIB;
const TIMEOUT: Duration = Duration::from_secs(600);

async fn restart_pair(image: Arc<Image>, mib: u32, phase: &str) -> Result<()> {
    let directory = tempfile::tempdir()?;
    let cores = image.virtual_cpus() as usize;
    let timeout = match phase {
        "gib" | "endurance" => Duration::from_secs(1800),
        _ => TIMEOUT,
    };
    let large = matches!(phase, "extended" | "gib");
    for action in ["write", "recover"] {
        let provider = Unkernel::new(
            Config::wasmtime("Counter", image.clone(), Ownership::LocalChecksAndExpiry)?
                .limits(1, mib, timeout)?
                .checkpoint_key([91; 32])
                .volume_limit_mib(if large { 32768 } else { 512 })?
                .volume_retention_mib(match phase {
                    "gib" => 1536,
                    "extended" => 1024,
                    _ => 384,
                })?
                .resource_limits(
                    RuntimeLimits::default()
                        .max_vcpus(cores)
                        .total_memory_mib(3072),
                )?,
        );
        let fixture = Fixture {
            provider: provider.clone(),
            held: Arc::default(),
        };
        let (node, address) =
            native::start_configured(directory.path(), Arc::new(fixture), |config, _, _| {
                config.runtime.handler_budget = timeout;
                config.actor.core.operation_deadline_ms = Some(timeout.as_millis() as u64 + 10_000);
            })
            .await?;
        let path = format!("scale-{phase}-{action}");
        let start = std::time::Instant::now();
        let result = step_with_timeout(&address, &path, timeout).await;
        let shutdown = close(node).await;
        result?;
        shutdown?;
        let usage = provider.resource_usage().context("no accounting")?;
        eprintln!("{path} elapsed={:?} {usage:?}", start.elapsed());
        ensure!(usage.peak_vcpus == cores && usage.guests == 0 && usage.vcpus == 0);
        ensure!(usage.memory_bytes == 0 && usage.checkpoint_bytes == 0);
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release scale, pinned SMP bundle"]
async fn parallel_guests() -> Result<()> {
    let kernel = std::fs::read(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/qualification/unkernel/unkernel.wasm"),
    )?;
    let cache = tempfile::tempdir()?;
    for count in [4, 8, 16] {
        let image = Image::compile_cached_with_cpus(&kernel, cache.path(), count)?;
        restart_pair(Arc::new(image), 256, &count.to_string()).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release scale, 256 MiB stream and 4 GiB logical disk"]
async fn large_io() -> Result<()> {
    let image = image()?;
    restart_pair(image.clone(), 256, "disk").await?;
    restart_pair(image, 1024, "stream").await
}

pub(super) async fn invoke(ctx: &Context, provider: &Unkernel, phase: &str) -> Result<()> {
    let (kind, action) = phase
        .strip_prefix("scale-")
        .and_then(|s| s.split_once('-'))
        .context("scale phase")?;
    ensure!(matches!(action, "write" | "recover"));
    let write = action == "write";
    match kind {
        "stream" => transfer_file(ctx, provider, write).await,
        "disk" => disk(ctx, provider, write).await,
        "extended" => extended(ctx, provider, write).await,
        "pressure" => pressure::exercise(ctx, provider, write).await,
        "rotation" => pressure::rotation(ctx, provider, write, Duration::from_secs(60)).await,
        "endurance" => pressure::rotation(ctx, provider, write, Duration::from_secs(900)).await,
        "gib" => pressure::large_dataset(ctx, provider, write).await,
        _ => parallel(ctx, provider, kind.parse()?, write).await,
    }
}

async fn parallel(ctx: &Context, provider: &Unkernel, count: u32, write: bool) -> Result<()> {
    let script = format!(
        r#"test "$(cat /sys/devices/system/cpu/online)" = "0-{}"
test "$(grep -c ^processor /proc/cpuinfo)" = {count}
i=0
while [ "$i" -lt {count} ]; do
  (printf "%s" "$i" > "/tmp/job-$i") &
  i=$((i+1))
done
wait
i=0
while [ "$i" -lt {count} ]; do
  test "$(cat "/tmp/job-$i")" = "$i"
  i=$((i+1))
done"#,
        count - 1
    );
    if write {
        let mut parent = provider.create_workspace(ctx, "parallel").await?;
        command(&mut parent, ctx, &script).await?;
        parent.hibernate(ctx).await?;
        let mut child = parent.fork(ctx, "sibling").await?;
        command(
            &mut child,
            ctx,
            "test \"$(cat /tmp/job-0)\" = 0; printf child >/tmp/job-0",
        )
        .await?;
        let stats = child.last_checkpoint().context("no child checkpoint")?;
        if cfg!(any(target_os = "linux", target_os = "macos")) {
            ensure!(stats.reused_bytes > 0, "{stats:?}");
        }
        child.hibernate(ctx).await?;
        for round in 0..3 {
            let mark = format!("test ! -e /tmp/local; echo {round} > /tmp/wave");
            command(&mut parent, ctx, &mark).await?;
            parent.hibernate(ctx).await?;
            let names: Vec<_> = (0..4).map(|i| format!("fork-{round}-{i}")).collect();
            let refs: Vec<_> = names.iter().map(String::as_str).collect();
            let children = parent.fork_many(ctx, &refs).await?;
            ensure!(children.len() == 4);
            for (id, mut fork) in children.into_iter().enumerate() {
                let write = format!(
                    r#"{script}
test "$(cat /tmp/wave)" = {round}
test ! -e /tmp/local
echo {id} >/tmp/local"#
                );
                command(&mut fork, ctx, &write).await?;
                let stats = fork.last_checkpoint().context("missing fork checkpoint")?;
                ensure!(stats.read_bytes > 0 && stats.read_bytes + stats.reused_bytes <= 256 * MIB);
                if cfg!(any(target_os = "linux", target_os = "macos")) {
                    ensure!(stats.reused_bytes > 0, "{stats:?}");
                }
                let rejected = fork
                    .run(ctx, shell("echo discarded > /tmp/local; exit 17"))
                    .await?;
                ensure!(rejected.exit_code == 17 && fork.generation() == 2);
                fork.hibernate(ctx).await?;
            }
        }
        ensure!(parent.generation() == 4);
        let metrics = provider.runtime_load().context("no fork metrics")?;
        ensure!(metrics.forks == 13 && metrics.commits == 17, "{metrics:?}");
    } else {
        for round in 0..3 {
            for id in 0..4 {
                let mut fork = provider
                    .workspace(ctx, &format!("fork-{round}-{id}"))
                    .await?;
                ensure!(fork.generation() == 2);
                let verify = format!("{}\ncat /tmp/wave /tmp/local", script);
                ensure!(
                    command(&mut fork, ctx, &verify).await?
                        == format!("{round}\n{id}\n").as_bytes()
                );
                fork.delete(ctx).await?;
            }
        }
        for (name, expected) in [("parallel", "0"), ("sibling", "child")] {
            let mut ws = provider.workspace(ctx, name).await?;
            ensure!(command(&mut ws, ctx, "cat /tmp/job-0").await? == expected.as_bytes());
            command(&mut ws, ctx, &script).await?;
            ensure!(
                command(
                    &mut ws,
                    ctx,
                    "test ! -e /tmp/local; if test -e /tmp/wave; then cat /tmp/wave; fi"
                )
                .await?
                    == if name == "parallel" {
                        b"2\n".as_slice()
                    } else {
                        b"".as_slice()
                    }
            );
            ws.delete(ctx).await?;
        }
    }
    Ok(())
}

async fn disk(ctx: &Context, provider: &Unkernel, write: bool) -> Result<()> {
    let run = |script: &str| provider.run(ctx, shell(script).volume("data"));
    if write {
        let output = run(r#"cd /data
dd if=/dev/zero bs=65536 count=1024 2>/dev/null | tr '\000' x >payload
test "$(stat -c %s payload)" = 67108864
printf edge | dd of=hole bs=4096 seek=786432 2>/dev/null
test "$(stat -c %s hole)" = 3221225476
sha256sum payload >saved.sha256"#)
        .await?;
        ensure!(output.exit_code == 0, "{output:?}");
        Unkernel::snapshot_volume(ctx, "data", "before").await?;
        let out = run(
            "cd /data; printf y | dd of=payload bs=1 seek=8192 conv=notrunc 2>/dev/null; rm hole",
        )
        .await?;
        ensure!(out.exit_code == 0, "{out:?}");
    } else {
        let out = run("cd /data; test ! -e hole; ! sha256sum -c saved.sha256").await?;
        ensure!(out.exit_code == 0, "{out:?}");
        Unkernel::restore_volume(ctx, "data", "before").await?;
        let out = run(r#"cd /data
sha256sum -c saved.sha256
test "$(dd if=hole bs=4096 skip=786432 count=1 2>/dev/null)" = edge"#)
        .await?;
        ensure!(out.exit_code == 0, "{out:?}");
        Unkernel::delete_snapshot(ctx, "data", "before").await?;
    }
    Ok(())
}

async fn transfer_file(ctx: &Context, provider: &Unkernel, write: bool) -> Result<()> {
    let mut sandbox = provider.sandbox(ctx, "stream").await?;
    let path = "/tmp/large payload";
    if write {
        let (tx, rx) = mpsc::channel(1);
        let sender = async move {
            for tag in 0..=u8::MAX {
                tx.send(vec![tag; MIB]).await?;
            }
            Ok::<_, anyhow::Error>(())
        };
        futures_util::future::try_join(sandbox.write_file_stream(path, FILE, rx), sender).await?;
        sandbox.hibernate().await?;
    } else {
        let (_, rx) = mpsc::channel(1);
        ensure!(sandbox.write_file_stream(path, FILE + 1, rx).await.is_err());
        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(1);
        let sink = async move {
            let mut offset = 0;
            while let Some(chunk) = rx.recv().await {
                ensure!(!chunk.is_empty() && chunk.len() <= MIB && offset + chunk.len() <= FILE);
                let mut bytes = chunk.as_slice();
                while !bytes.is_empty() {
                    let n = bytes.len().min(MIB - offset % MIB);
                    ensure!(
                        bytes[..n].iter().all(|&v| usize::from(v) == offset / MIB),
                        "corrupt at {offset}"
                    );
                    offset += n;
                    bytes = &bytes[n..];
                }
            }
            ensure!(offset == FILE);
            Ok::<_, anyhow::Error>(())
        };
        futures_util::future::try_join(sandbox.read_file_stream(path, FILE, tx), sink).await?;
    }
    ensure!(sandbox.generation() == 1);
    if !write {
        sandbox.delete().await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release scale, writes beyond 512 MiB and reopens after restart"]
async fn extended_volume() -> Result<()> {
    // Hash the full 576 MiB payload twice on recovery using the production
    // speed profile. Keep large_io on the default compilation profile.
    let cache = tempfile::tempdir()?;
    let kernel = std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/qualification/unkernel/unkernel.wasm"),
    )?;
    let image = Image::compile_cached_serial(&kernel, cache.path(), 1)?;
    restart_pair(Arc::new(image), 256, "extended").await
}

async fn extended(ctx: &Context, provider: &Unkernel, write: bool) -> Result<()> {
    let run = |cmd: &str| provider.run(ctx, shell(cmd).volume("extended"));
    if write {
        let out = run(r#"cd /data
dd if=/dev/zero bs=65536 count=9216 2>/dev/null | tr '\000' x >payload
test "$(wc -c <payload)" -eq 603979776
sha256sum payload >original"#)
        .await?;
        ensure!(out.exit_code == 0, "{out:?}");
        let usage = Unkernel::volume_usage(ctx, "extended")?.context("missing volume")?;
        ensure!(usage.retained_bytes > 512 << 20);
        Unkernel::snapshot_volume(ctx, "extended", "saved").await?;
    } else {
        let out = run("cd /data; sha256sum -c original; echo changed >>payload").await?;
        ensure!(out.exit_code == 0, "{out:?}");
        let usage = Unkernel::volume_usage(ctx, "extended")?.context("missing volume")?;
        ensure!(usage.retained_bytes < 640 << 20 && usage.snapshots == 1);
        Unkernel::restore_volume(ctx, "extended", "saved").await?;
        ensure!(run("cd /data; sha256sum -c original").await?.exit_code == 0);
    }
    Ok(())
}
