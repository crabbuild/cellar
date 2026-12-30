// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Require a real KVM reduction over multiple hardware slices.
//!
//! The experimental Linux ARM64 probe uses
//! `Image::compile_kvm_loops_cached` with the pinned set R kernel. It offloads
//! specific three-instruction integer loops in bounded chunks. Other user
//! instructions single-step in the kernel and can run substantially slower.
//! Use only for qualification. Disposable guests require access to `/dev/kvm`.
//!
//! ```sh
//! gcc -static -nostdlib -o sum tools/qualification/unkernel/sum.S
//! cargo run --locked -p cellule-container --features unkernel-kvm --example unkernel-kvm -- smp.wasm sum
//! ```
//!
//! A cold compile primes the cache. After a cache hit, cancel a running
//! hardware workload and require full reservation release before checking
//! a fresh guest's answer and iteration count. Checkpoints and multiple
//! vCPUs are unavailable in this profile.
// The combined cancellation and host futures hold a fleet context.
#![recursion_limit = "256"]

mod host;
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{
    http::Response, web::AbortController, Cell, Context, HandlerFuture, Invocation, Output,
};
use cellule_container::{
    unkernel::{Config, Image, Job, RuntimeLimits, Unkernel},
    Ownership,
};
use host::{Host, CLASS};
use serde_json::json;
use std::{sync::Arc, time::Duration};

struct Probe(Arc<Unkernel>, Arc<Image>, Vec<u8>);

impl Probe {
    fn check_retirement(&self) -> Result<()> {
        ensure!(self.0.active_guests() == 0, "KVM guest still running");
        let usage = self.0.resource_usage().context("missing governor")?;
        ensure!(
            usage.peak_memory_bytes == 257 << 20
                && usage.memory_bytes == 0
                && usage.guests == 0
                && usage.vcpus == 0
        );
        Ok(())
    }

    async fn cancel_after_offload(&self, ctx: &Context) -> Result<u64> {
        let cancel = AbortController::new();
        let start = self.1.kvm_iterations();
        let job = Job::new([
            "sh",
            "-ec",
            "chmod 700 /tmp/loop; while :; do /tmp/loop >/dev/null; done",
        ])
        .file("/tmp/loop", self.2.clone())
        .timeout(Duration::from_secs(120))
        .cancel_on(cancel.signal());
        let mut running = std::pin::pin!(self.0.run(ctx, job));
        let progress = async {
            while self.1.kvm_iterations().saturating_sub(start) < 65536 {
                cellule::asyncrt::sleep(Duration::from_millis(5)).await;
            }
        };
        cellule::asyncrt::select_biased! {
            "an early exit must fail the probe even if the final slice reached its target";
            result = &mut running => anyhow::bail!("KVM guest exited before cancellation {result:?}"),
            _ = progress => {},
        }
        cancel.abort(None)?;
        let result = running.await;
        ensure!(
            matches!(&result, Err(error) if error.is::<cellule_container::Cancelled>()),
            "expected cancellation after KVM progress, got {result:?}"
        );
        self.check_retirement()?;
        Ok(self.1.kvm_iterations() - start)
    }
}

impl Cell for Probe {
    fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            if !matches!(event, Invocation::Fetch(_)) {
                return Ok(Output::Done);
            }
            let cancelled_iterations = self.cancel_after_offload(&ctx).await?;
            let before = self.1.kvm_iterations();
            let job = Job::new([
                "sh",
                "-ec",
                "test ! -e /tmp/loop && chmod 700 /tmp/sum && exec /tmp/sum",
            ])
            .file("/tmp/sum", self.2.clone())
            .timeout(Duration::from_secs(120));
            let out = self.0.run(&ctx, job).await?;
            let iterations = self.1.kvm_iterations() - before;
            ensure!(
                out.exit_code == 0
                    && out.stderr.is_empty()
                    && out.stdout == 2147516416u64.to_le_bytes(),
                "bad guest result {out:?}"
            );
            ensure!(iterations >= 65536, "missing KVM offload");
            self.check_retirement()?;
            Ok(Output::Http(
                Response::from_json(&json!({
                    "engine": "kvm-loops",
                    "iterations": iterations,
                    "sum": 2147516416u64,
                    "cancelled_iterations": cancelled_iterations,
                    "cache_hit": self.1.cache_hit(),
                }))?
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
    let binary = std::fs::read(std::env::args_os().nth(2).context("supply sum ELF")?)?;
    let cache = tempfile::tempdir()?;
    let cold = Image::compile_kvm_loops_cached(&kernel, cache.path())?;
    ensure!(
        !cold.cache_hit() && !cold.rewrite_cache_hit(),
        "unexpected KVM cache reuse"
    );
    drop(cold);
    let image = Arc::new(Image::compile_kvm_loops_cached(&kernel, cache.path())?);
    drop(kernel);
    ensure!(
        image.cache_hit() && !image.rewrite_cache_hit() && image.kvm_iterations() == 0,
        "expected a native module hit with fresh KVM state"
    );
    let cfg = Config::wasmtime(CLASS, image.clone(), Ownership::LocalChecksAndExpiry)?
        .limits(1, 256, Duration::from_secs(240))?
        .resource_limits(RuntimeLimits::default().total_memory_mib(257).max_vcpus(1))?;
    let runtime = Arc::new(Unkernel::new(cfg));
    let directory = tempfile::tempdir()?;
    let result = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?
        .block_on(async {
            let host = Host::start(directory.path().into(), 1, 300, move || {
                Arc::new(Probe(runtime.clone(), image.clone(), binary.clone()))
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
