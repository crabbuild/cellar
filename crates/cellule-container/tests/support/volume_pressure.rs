// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Real ext4 I/O and SQLite reclamation on a pinned 32 GiB sparse template.
use super::*;
use cellule_container::unkernel::ResourceLimit;
use sha2::{Digest, Sha256};

const NAME: &str = "pressure";
const OVERWRITE: &str = r#"cd /data
dd if=/dev/zero bs=65536 count=1536 2>/dev/null | tr '\000' y |
    dd of=payload bs=65536 conv=notrunc 2>/dev/null
test "$(stat -c %s payload)" = 335544320"#;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the 32 GiB data disk and pinned kernel"]
async fn retained_regions_under_pressure() -> Result<()> {
    let path = std::env::var_os("CELLULE_UNKERNEL_TEST_DISK").context("missing data disk")?;
    let template = std::fs::read(path)?;
    let hash = format!("{:x}", Sha256::digest(&template));
    let kernel = std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/qualification/unkernel/unkernel.wasm"),
    )?;
    let image = Image::compile(&kernel)?.with_data_disk(&template, &hash)?;
    ensure!(image.data_disk_bytes() == 32u64 << 30);
    let image = Arc::new(image);
    restart_pair(image.clone(), 256, "pressure").await?;
    restart_pair(image, 256, "rotation").await
}

pub(super) async fn exercise(ctx: &Context, provider: &Unkernel, write: bool) -> Result<()> {
    let run = |cmd: &str| provider.run(ctx, shell(cmd).volume(NAME));
    let usage = || Unkernel::volume_usage(ctx, NAME)?.context("missing pressure volume");
    if write {
        ensure!(Unkernel::volume_usage(ctx, NAME)?.is_none());
        let out = run(r#"cd /data
dd if=/dev/zero bs=65536 count=5120 2>/dev/null | tr '\000' x >payload
test "$(stat -c %s payload)" = 335544320
printf edge | dd of=high bs=65536 seek=458752 2>/dev/null
test "$(stat -c %s high)" = 30064771076
sha256sum payload >original"#)
        .await?;
        ensure!(out.exit_code == 0, "{out:?}");
        let initial = usage()?;
        ensure!(
            initial.generation == 1 && initial.retained_bytes >= 320 << 20,
            "{initial:?}"
        );
        // Rotate a full set several times. Every reference must share the
        // same payload, even at the snapshot limit.
        for round in 0..4 {
            for i in 0..64 {
                let key = format!("slot-{i}");
                if round > 0 {
                    Unkernel::delete_snapshot(ctx, NAME, &key).await?;
                }
                Unkernel::snapshot_volume(ctx, NAME, &key).await?;
            }
            let full = usage()?;
            ensure!(full.snapshots == 64 && full.retained_bytes == initial.retained_bytes);
            let err = Unkernel::snapshot_volume(ctx, NAME, "overflow")
                .await
                .unwrap_err();
            ensure!(err.to_string().contains("snapshot limit"), "{err:#}");
            ensure!(usage()? == full);
        }
        // 96 MiB replaced within a 320 MiB working set fits the writable
        // quota but retaining the old copy exceeds 384 MiB.
        let before = usage()?;
        let err = run(OVERWRITE).await.unwrap_err();
        ensure!(
            err.downcast_ref() == Some(&ResourceLimit::VolumeRetention),
            "{err:#}"
        );
        ensure!(usage()? == before);
    } else {
        let original = usage()?;
        ensure!(original.generation == 1 && original.snapshots == 64);
        let verify = r#"cd /data
sha256sum -c original
test "$(dd if=high bs=65536 skip=458752 count=1 2>/dev/null)" = edge"#;
        let out = run(verify).await?;
        ensure!(out.exit_code == 0, "{out:?}");
        // Change disjoint 4 MiB stripes, then release every pin except
        // the last. Verify real allocation before and after reclamation.
        for index in 0..4 {
            let script = format!(
                r"cd /data
dd if=/dev/zero bs=65536 count=64 2>/dev/null | tr '\000' z |
    dd of=payload bs=65536 seek={} conv=notrunc 2>/dev/null",
                index * 512
            );
            let out = run(&script).await?;
            ensure!(out.exit_code == 0, "{out:?}");
        }
        let changed = usage()?;
        ensure!(
            changed.retained_bytes >= original.retained_bytes + (16 << 20),
            "{changed:?}"
        );
        for index in 0..63 {
            Unkernel::delete_snapshot(ctx, NAME, &format!("slot-{index}")).await?;
        }
        ensure!(usage()?.retained_bytes == changed.retained_bytes);
        Unkernel::restore_volume(ctx, NAME, "slot-63").await?;
        ensure!(usage()?.retained_bytes == original.retained_bytes);
        Unkernel::delete_snapshot(ctx, NAME, "slot-63").await?;
        ensure!(usage()?.snapshots == 0);
        let out = run(verify).await?;
        ensure!(out.exit_code == 0, "{out:?}");
        let out = run(OVERWRITE).await?;
        ensure!(out.exit_code == 0, "{out:?}");
        let mut expected = Sha256::new();
        let mut block = vec![b'y'; MIB];
        for i in 0..320 {
            if i == 96 {
                block.fill(b'x');
            }
            expected.update(&block);
        }
        let out = run("cd /data; sha256sum payload").await?;
        ensure!(
            out.exit_code == 0
                && out.stdout == format!("{:x}  payload\n", expected.finalize()).as_bytes(),
            "{out:?}"
        );
        let (_, rows, _) = ctx.storage()?.sql(
            "SELECT count(*) FROM unkernel_volume_chunks c WHERE NOT EXISTS
            (SELECT 1 FROM unkernel_volumes v WHERE v.image=c.digest)",
            &[],
        )?;
        ensure!(rows[0][0] == 0, "orphaned regions");
        cellule::note!(
            "volume initial={original:?} pinned={changed:?} final={:?}",
            usage()?
        );
    }
    Ok(())
}

// Rotate snapshots of distinct generations for at least a minute. The oldest
// pin changes each round. A restore after restart has to select exactly that
// generation even after its original name has been reused.
pub(super) async fn rotation(
    ctx: &Context,
    provider: &Unkernel,
    write: bool,
    duration: Duration,
) -> Result<()> {
    const DISK: &str = "rotation";
    const SLOTS: i64 = 8;
    let usage = || Unkernel::volume_usage(ctx, DISK)?.context("missing rotation disk");
    let slot = |version: i64| format!("slot-{}", version % SLOTS);
    if write {
        let start = std::time::Instant::now();
        let mut version = 0;
        while version < SLOTS * 2 || start.elapsed() < duration {
            version += 1;
            let cmd = format!(
                r#"cd /data
if test -f generation; then test "$(cat generation)" = {}; else test {version} = 1; fi
echo {version} >generation
echo {version} | dd of=data bs=4096 seek=256 conv=notrunc 2>/dev/null"#,
                version - 1
            );
            let out = provider.run(ctx, shell(&cmd).volume(DISK)).await?;
            ensure!(out.exit_code == 0, "{out:?}");
            let key = slot(version);
            if version > SLOTS {
                Unkernel::delete_snapshot(ctx, DISK, &key).await?;
            }
            Unkernel::snapshot_volume(ctx, DISK, &key).await?;
            let state = usage()?;
            ensure!(
                state.generation == version && state.snapshots == version.min(SLOTS) as u64,
                "{state:?}"
            );
        }
        cellule::note!(
            "volume_rotation {}",
            json!({"seconds":start.elapsed().as_secs_f64(),"writes":version,"bytes":usage()?.retained_bytes})
        );
    } else {
        let saved = usage()?;
        ensure!(saved.snapshots == SLOTS as u64 && saved.generation >= 2 * SLOTS);
        let oldest = saved.generation - SLOTS + 1;
        Unkernel::restore_volume(ctx, DISK, &slot(oldest)).await?;
        for index in 0..SLOTS {
            Unkernel::delete_snapshot(ctx, DISK, &slot(index)).await?;
        }
        let freed = usage()?;
        ensure!(
            freed.snapshots == 0
                && freed.generation == saved.generation + 1
                && freed.retained_bytes < saved.retained_bytes
        );
        let verify =
            shell("cd /data; cat generation; dd if=data bs=4096 skip=256 2>/dev/null").volume(DISK);
        let output = provider.run(ctx, verify).await?;
        ensure!(
            output.exit_code == 0 && output.stdout == format!("{oldest}\n{oldest}\n").as_bytes(),
            "{output:?}"
        );
        let (_, rows, _) = ctx
            .storage()?
            .sql("SELECT sum(length(data)) FROM unkernel_volume_chunks", &[])?;
        ensure!(
            rows[0][0].as_u64() == Some(usage()?.retained_bytes),
            "unreferenced region after rotation"
        );
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a pinned 32 GiB template, large writable data and extended reclamation"]
async fn persistent_io_endurance() -> Result<()> {
    let disk = std::fs::read(
        std::env::var_os("CELLULE_UNKERNEL_TEST_DISK").context("missing data disk")?,
    )?;
    let hash = format!("{:x}", Sha256::digest(&disk));
    let kernel = std::fs::read(
        Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/qualification/unkernel/unkernel.wasm"),
    )?;
    let cache = tempfile::tempdir()?;
    let image =
        Image::compile_cached_serial(&kernel, cache.path(), 1)?.with_data_disk(&disk, &hash)?;
    ensure!(image.data_disk_bytes() == 32u64 << 30);
    let image = Arc::new(image);
    restart_pair(image.clone(), 256, "gib").await?;
    restart_pair(image, 256, "endurance").await
}

pub(super) async fn large_dataset(ctx: &Context, provider: &Unkernel, write: bool) -> Result<()> {
    const DISK: &str = "gib";
    let run = |cmd: &str| provider.run(ctx, shell(cmd).volume(DISK));
    let usage = || Unkernel::volume_usage(ctx, DISK)?.context("missing large volume");
    if write {
        // Commit in pieces. Force recovery to read through earlier regions.
        for marker in ['a', 'b', 'c', 'd'] {
            let cmd = format!(
                r"cd /data
dd if=/dev/zero bs=65536 count=4096 2>/dev/null | tr '\000' {marker} >{marker}
test $(wc -c <{marker}) = 268435456
sha256sum {marker} >>checksums"
            );
            let result = run(&cmd).await?;
            ensure!(result.exit_code == 0, "{result:?}");
        }
        let initial = usage()?;
        ensure!(
            initial.generation == 4 && initial.retained_bytes >= 1 << 30,
            "{initial:?}"
        );
        Unkernel::snapshot_volume(ctx, DISK, "initial").await?;
        ensure!(usage()?.retained_bytes == initial.retained_bytes);
    } else {
        let before = usage()?;
        ensure!(before.snapshots == 1 && before.generation == 4);
        let out = run(r"cd /data
sha256sum -c checksums
dd if=/dev/zero bs=65536 count=1024 2>/dev/null | tr '\000' z |
    dd of=c bs=65536 seek=1024 conv=notrunc 2>/dev/null
test $(wc -c <c) = 268435456")
        .await?;
        ensure!(out.exit_code == 0, "{out:?}");
        let changed = usage()?;
        ensure!(changed.retained_bytes >= before.retained_bytes + (64 << 20));
        Unkernel::restore_volume(ctx, DISK, "initial").await?;
        Unkernel::delete_snapshot(ctx, DISK, "initial").await?;
        let restored = usage()?;
        ensure!(restored.retained_bytes == before.retained_bytes && restored.snapshots == 0);
        let result = run("cd /data; sha256sum -c checksums").await?;
        ensure!(result.exit_code == 0, "{result:?}");
        cellule::note!(
            "large_volume {}",
            json!({"initial":before.retained_bytes,
            "changed":changed.retained_bytes,"restored":restored.retained_bytes})
        );
    }
    Ok(())
}
