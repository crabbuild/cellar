// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Check cancellation, hardware syscall exits, accounting and guest retirement.
// The combined cancellation and host futures hold a fleet context.
#![recursion_limit = "256"]

mod host;
#[cfg(unix)]
mod ninep;
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{http::Response, Cell, Context, HandlerFuture, Invocation, Output};
use cellule_container::{
    unkernel::{CommandTimeout, Config, Image, Job, RuntimeLimits, Unkernel},
    Ownership,
};
use host::{Host, CLASS};
use serde_json::json;
use std::{sync::Arc, time::Duration};

const RAM_MIB: usize = 256;
const LIVE_MIB: usize = RAM_MIB + 32; // HVF shadow page tables
const CHECKPOINT_MIB: usize = 128;

struct Probe(Arc<Unkernel>, Arc<Image>, usize);

impl Cell for Probe {
    fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            if !matches!(event, Invocation::Fetch(_)) {
                return Ok(Output::Done);
            }
            let mut exits = Vec::new();
            let mut elapsed = Vec::new();
            let busy =
                Job::new(["sh", "-ec", "while :; do :; done"]).timeout(Duration::from_secs(2));
            let error = self.0.run(&ctx, busy).await.unwrap_err();
            ensure!(
                error.is::<CommandTimeout>() && self.0.active_guests() == 0,
                "failed to retire timed-out native guest: {error:#}"
            );
            for _ in 0..self.2 {
                let before = cellule::asyncrt::instant();
                let start = self.1.native_syscalls();
                let script = "test ! -e /tmp/prior; echo x >/tmp/prior; uname -s; \
                              i=0; while [ $i -lt 1000 ]; do i=$((i+1)); done; echo $i";
                let output = self.0.run(&ctx, Job::new(["sh", "-ec", script])).await?;
                elapsed.push(before.elapsed().as_micros());
                ensure!(
                    output.exit_code == 0
                        && output.stdout == b"Linux\n1000\n"
                        && output.stderr.is_empty(),
                    "unexpected response {output:?}"
                );
                let n = self.1.native_syscalls() - start;
                ensure!(
                    n > 0 && self.0.active_guests() == 0,
                    "guest did not run and retire on hardware"
                );
                exits.push(n);
            }
            // Run storage workloads outside the peer lifecycle timer. A
            // native exit is required for every guest, including writeback.
            #[cfg(unix)]
            let ninep = {
                let mut results = Vec::new();
                for case in ninep::CASES {
                    let before = self.1.native_syscalls();
                    let elapsed = ninep::measure(&self.0, &ctx, &format!("{case}-16")).await?;
                    let exits = self.1.native_syscalls() - before;
                    ensure!(exits > 0, "9P workload did not execute on hardware");
                    results
                        .push(json!({"case": case, "elapsed_us": elapsed, "syscall_exits": exits}));
                }
                results
            };
            #[cfg(not(unix))]
            let ninep: Vec<serde_json::Value> = Vec::new();
            let live = self.0.resource_usage().context("missing governor")?;
            ensure!(live.peak_memory_bytes == LIVE_MIB << 20 && live.memory_bytes == 0);
            // The only copy of this data is in guest tmpfs. Retire the
            // VM before every restore so warm reuse cannot satisfy the test.
            let before = self.1.native_syscalls();
            let mut original = self.0.create_workspace(&ctx, "hardware-parent").await?;
            let save = Job::new([
                "sh",
                "-ec",
                "head -c 65536 /dev/zero >/tmp/state; printf parent >>/tmp/state",
            ]);
            ensure!(original.run(&ctx, save).await?.exit_code == 0);
            original.hibernate(&ctx).await?;
            let mut fork = original.fork(&ctx, "hardware-child").await?;
            let update=Job::new(["sh","-ec","test $(wc -c </tmp/state) -eq 65542; test $(tail -c 6 /tmp/state) = parent; echo child >/tmp/state"]);
            ensure!(fork.run(&ctx, update).await?.exit_code == 0);
            fork.hibernate(&ctx).await?;
            drop(fork);
            let mut fork = self.0.workspace(&ctx, "hardware-child").await?;
            let read = fork.run(&ctx, Job::new(["cat", "/tmp/state"])).await?;
            ensure!(read.exit_code == 0 && read.stdout == b"child\n");
            fork.delete(&ctx).await?;
            let read = original
                .run(&ctx, Job::new(["tail", "-c", "6", "/tmp/state"]))
                .await?;
            ensure!(read.exit_code == 0 && read.stdout == b"parent");
            original.delete(&ctx).await?;
            let durable_exits = self.1.native_syscalls() - before;
            ensure!(durable_exits > 0 && self.0.active_guests() == 0);
            let usage = self.0.resource_usage().context("missing governor")?;
            ensure!(usage.peak_memory_bytes > live.peak_memory_bytes);
            ensure!(usage.peak_memory_bytes <= (LIVE_MIB + CHECKPOINT_MIB) << 20);
            ensure!(
                usage.peak_checkpoint_bytes > 0
                    && usage.peak_checkpoint_bytes <= CHECKPOINT_MIB << 20
            );
            ensure!(usage.memory_bytes == 0 && usage.checkpoint_bytes == 0);
            ensure!(usage.guests == 0 && usage.vcpus == 0);
            Ok(Output::Http(
                Response::from_json(
                    &json!({"engine":"hvf","ninep":ninep,"syscall_exits":exits,"durable_syscall_exits":durable_exits,"boot_run_retire_us":elapsed,
                        "cache_hit": self.1.cache_hit(), "live_reserved_bytes": live.peak_memory_bytes,
                        "peak_checkpoint_bytes": usage.peak_checkpoint_bytes, "peak_reserved_bytes": usage.peak_memory_bytes}),
                )?
                .into_http(&ctx)?,
            ))
        })
    }
}

#[allow(clippy::disallowed_methods)] // CLI setup
fn main() -> Result<()> {
    let kernel = std::fs::read(
        std::env::args_os()
            .nth(1)
            .context("supply set R smp.wasm")?,
    )?;
    let rounds = std::env::args()
        .nth(2)
        .unwrap_or_else(|| "2".into())
        .parse::<usize>()?;
    ensure!((2..=50).contains(&rounds), "expected 2 to 50 guests");
    let image = Arc::new(
        match std::env::args_os().nth(3) {
            Some(dir) => Image::compile_hvf_cached(&kernel, std::path::Path::new(&dir))?,
            None => Image::compile_hvf(&kernel)?,
        }
        .with_hvf_checkpoints()?,
    );
    drop(kernel);
    ensure!(!image.rewrite_cache_hit());
    let cfg = Config::wasmtime(CLASS, image.clone(), Ownership::LocalChecksAndExpiry)?
        .checkpoint_key([37; 32])
        .workspace_idle_timeout(Duration::ZERO)?
        .limits(1, RAM_MIB as u32, Duration::from_secs(90))?
        .resource_limits(
            RuntimeLimits::default()
                .total_memory_mib(LIVE_MIB + CHECKPOINT_MIB)
                .checkpoint_memory_mib(CHECKPOINT_MIB)
                .max_vcpus(1),
        )?;
    let runtime = Arc::new(Unkernel::new(cfg));
    let directory = tempfile::tempdir()?;
    let result = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async {
            let host = Host::start(directory.path().into(), 1, 200, move || {
                Arc::new(Probe(runtime.clone(), image.clone(), rounds))
            })
            .await?;
            let out = host.call("hardware", "POST", Default::default()).await;
            host.shutdown().await?;
            out
        })?;
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text)
        .line(format_args!("{result}"))?;
    Ok(())
}
