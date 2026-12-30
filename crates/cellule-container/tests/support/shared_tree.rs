// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exercise private 9P publication across cell restarts with real Linux jobs.
use anyhow::{ensure, Result};
use cellule::sdk::Context;
use cellule_container::{
    unkernel::{Config, Image, Job, ShareLimits, Unkernel},
    Ownership,
};
use std::{path::PathBuf, sync::Arc};

pub(super) async fn step(runtime: &Unkernel, ctx: &Context, phase: &str) -> Result<()> {
    let limits = ShareLimits::new(512, 12)?;
    let db = ctx.storage()?;
    let script = match phase {
        "share-create" => {
            r#"cd /mnt/input
            mkdir -p src/config
            i=0
            while [ "$i" -lt 192 ]; do echo "$i" > "src/f$i"; i=$((i + 1)); done
            head -c 4718592 /dev/zero > cache-a
            head -c 4718592 /dev/zero > cache-b
            ln src/f1 src/config/link
            ln -s src/config/link current"#
        }
        "share-small" => {
            for limit in [ShareLimits::new(128, 12)?, ShareLimits::new(512, 8)?] {
                let job = Job::new(["sh", "-ec", "echo unexpected >/mnt/input/refused"]);
                ensure!(runtime
                    .run_shared_with_limits(ctx, "build", job, limit)
                    .await
                    .is_err());
            }
            return Ok(());
        }
        "share-update" => {
            // An unconditional delete/reinsert or an UPDATE of an identical
            // large blob would abort this commit.
            for (name, op) in [
                ("keep_cache_delete", "DELETE"),
                ("keep_cache_update", "UPDATE"),
            ] {
                db.sql(
                    &format!(
                        "CREATE TRIGGER {name} BEFORE {op} ON unkernel_share_files
                    WHEN OLD.share='build' AND instr(OLD.name,'cache-')>0
                    BEGIN SELECT RAISE(ABORT,'rewrote clean file'); END"
                    ),
                    &[],
                )?;
            }
            r#"cd /mnt/input
                test ! -e refused
                test "$(cat current)" = 1
                test "$(ls src | wc -l)" = 193
                echo kept > current
                mv src/config settings
                rm src/f1 current
                chmod 640 settings/link
                test "$(cat settings/link)" = kept"#
        }
        "share-fail" => {
            db.sql(
                "CREATE TRIGGER inject_share_failure BEFORE INSERT ON unkernel_share_files
                    WHEN NEW.share='build' AND (NEW.name='new' OR NEW.name GLOB '///???/new')
                    BEGIN SELECT RAISE(ABORT,'forced share failure'); END",
                &[],
            )?;
            let job = Job::new([
                "sh",
                "-ec",
                "cd /mnt/input; rm src/f9; echo lost >settings/link; echo lost >new",
            ]);
            let error = runtime
                .run_shared_with_limits(ctx, "build", job, limits)
                .await
                .expect_err("the injected failure must abort the share transaction");
            ensure!(
                format!("{error:#}").contains("forced share failure"),
                "{error:#}"
            );
            return Ok(());
        }
        "share-reopen" => {
            let (_, rows, _) = db.sql(
                "SELECT generation FROM unkernel_shares WHERE name='build'",
                &[],
            )?;
            ensure!(rows.len() == 1 && rows[0][0] == 2, "{rows:?}");
            r#"cd /mnt/input
                test "$(cat settings/link)" = kept
                test "$(stat -c %a settings/link)" = 640
                test "$(cat src/f9)" = 9
                test ! -e new
                test ! -e src/f1
                test "$(wc -c <cache-a)" = 4718592
                cmp cache-a cache-b"#
        }
        _ => anyhow::bail!("unknown share step"),
    };
    let result = runtime
        .run_shared_with_limits(ctx, "build", Job::new(["sh", "-ec", script]), limits)
        .await?;
    ensure!(result.exit_code == 0, "{phase}: {result:?}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn expanded_tree_preserves_unchanged_files_and_rolls_back_after_restart() -> Result<()> {
    let kernel = std::fs::read(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/qualification/unkernel/unkernel.wasm"),
    )?;
    let image = Arc::new(Image::compile(&kernel)?);
    let directory = tempfile::tempdir()?;
    for phase in [
        "share-create",
        "share-small",
        "share-update",
        "share-fail",
        "share-reopen",
    ] {
        let config = Config::wasmtime("Counter", image.clone(), Ownership::LocalChecksAndExpiry)?;
        super::exercise(&directory, config, 1, 120, &[(phase, 0)]).await?;
    }
    Ok(())
}
