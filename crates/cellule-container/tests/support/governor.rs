// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use cellule_container::unkernel::{Image, ResourceLimit, RuntimeLimits};

pub(super) async fn invoke(provider: &Unkernel, context: &Context, phase: &str) -> Result<()> {
    let usage = || provider.resource_usage().unwrap();
    let run = |job| provider.run(context, job);
    match phase {
        "governor-cell" => {
            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            let stop = web::AbortController::new();
            let job = Job::new(["sh", "-ec", "echo ready; sleep 60"])
                .stream_to(tx)
                .cancel_on(stop.signal());
            let check = async {
                ensure!(rx.recv().await.is_some());
                let denied = run(Job::new(["true"])).await;
                stop.abort(None).unwrap();
                ensure!(denied.unwrap_err().downcast_ref() == Some(&ResourceLimit::CellGuests));
                Ok::<_, anyhow::Error>(())
            };
            let (cancelled, checked) = futures_util::join!(run(job), check);
            checked?;
            ensure!(cancelled.unwrap_err().is::<cellule_container::Cancelled>());
            ensure!(usage().peak_guests == 1 && usage().refusals == 1);
        }
        "governor-sleep" => {
            ensure!(run(Job::new(["sleep", "3"])).await?.exit_code == 0);
            ensure!(usage().cpu_interruptions == 0);
        }
        "governor-busy" => {
            let (tx, mut rx) = tokio::sync::mpsc::channel(4);
            let job = Job::new(["sh", "-ec", "echo ready; while :; do :; done"]).stream_to(tx);
            let error = run(job).await.unwrap_err();
            ensure!(rx.try_recv().is_ok(), "guest did not reach the busy loop");
            ensure!(
                error.downcast_ref() == Some(&ResourceLimit::CpuTime),
                "{error:#}"
            );
            ensure!(usage().cpu_interruptions == 1);
        }
        "governor-sparse" => {
            let failed = provider.prepare(context, Job::new(["true"])).await;
            ensure!(
                matches!(failed,Err(e) if e.downcast_ref()==Some(&ResourceLimit::CheckpointMemory))
            );
            ensure!(usage().refusals == 1 && usage().peak_checkpoint_bytes <= 1 << 20);
        }
        "governor-template" => {
            let template = provider.prepare(context, Job::new(["true"])).await?;
            let bytes = template.retained_bytes();
            ensure!(
                bytes > 0 && usage().checkpoint_bytes == bytes && usage().memory_bytes == bytes
            );
            // The first capture needs a 64 KiB window, a guest free map
            // and flags. A second heap copy of the image exceeds this.
            #[cfg(any(target_os = "linux", target_os = "macos"))]
            ensure!(
                usage().peak_checkpoint_bytes <= bytes + (128 << 10),
                "template capture retained a duplicate: {:?}",
                usage()
            );
            let result = provider
                .run_prepared(context, &template, Job::new(["uname", "-s"]))
                .await?;
            ensure!(result.stdout == b"Linux\n" && usage().peak_memory_bytes >= (96 << 20) + bytes);
            template.invalidate();
        }
        "governor-retry" => ensure!(run(Job::new(["uname", "-s"])).await?.stdout == b"Linux\n"),
        _ => anyhow::bail!("unknown phase"),
    }
    let u = usage();
    ensure!(
        u.guests == 0 && u.vcpus == 0 && u.memory_bytes == 0 && u.checkpoint_bytes == 0,
        "{u:?}"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the pinned unkernel kernel"]
async fn governor_pressure_cpu_and_recovery() -> Result<()> {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../tools/qualification/unkernel/unkernel.wasm");
    let image = Arc::new(Image::compile(&std::fs::read(path)?)?);
    let limits = RuntimeLimits::default()
        .total_memory_mib(200)
        .max_guests_per_cell(1);
    let cases: &[(RuntimeLimits, &[&str])] = &[
        (limits, &["governor-cell", "governor-template"]),
        (limits.checkpoint_memory_mib(1), &["governor-sparse"]),
        #[cfg(unix)]
        (
            limits.cpu_time_per_guest(Duration::from_secs(2)),
            &["governor-sleep", "governor-busy"],
        ),
    ];
    for &(limits, phases) in cases {
        let config = Config::wasmtime("Counter", image.clone(), Ownership::LocalChecksAndExpiry)?
            .resource_limits(limits)?;
        let mut steps: Vec<_> = phases.iter().map(|&phase| (phase, 0)).collect();
        steps.push(("governor-retry", 0));
        exercise(&tempfile::tempdir()?, config, 3, 120, &steps).await?;
    }
    Ok(())
}
