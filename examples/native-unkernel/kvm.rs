// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Require a real KVM reduction over multiple hardware slices.
//!
//! The experimental Linux ARM64 probe uses
//! `Image::compile_kvm_loops` with the pinned set R kernel. It offloads
//! specific three-instruction integer loops in bounded chunks. Other user
//! instructions single-step in the kernel and can run substantially slower.
//! Use only for qualification. Disposable guests require access to `/dev/kvm`.
//!
//! ```sh
//! gcc -static -nostdlib -o sum tools/qualification/unkernel/sum.S
//! cargo run --locked -p cellar-container --features unkernel-kvm --example unkernel-kvm -- smp.wasm sum
//! ```
//!
//! The probe checks a Linux process's answer, a minimum of 65,536 hardware
//! iterations and release of guest reservations. Checkpoints and multiple
//! vCPUs are unavailable in this profile.
mod host;
use anyhow::{ensure, Context as _, Result};
use cellar::sdk::{http::Response, Cell, Context, HandlerFuture, Invocation, Output};
use cellar_container::{
    unkernel::{Config, Image, Job, RuntimeLimits, Unkernel},
    Ownership,
};
use host::{Host, CLASS};
use serde_json::json;
use std::{sync::Arc, time::Duration};

struct Probe(Arc<Unkernel>, Arc<Image>, Vec<u8>);

impl Cell for Probe {
    fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            if !matches!(event, Invocation::Fetch(_)) {
                return Ok(Output::Done);
            }
            let before = self.1.kvm_iterations();
            let job = Job::new(["sh", "-ec", "chmod 700 /tmp/sum && exec /tmp/sum"])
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
            ensure!(self.0.active_guests() == 0, "KVM guest still running");
            let usage = self.0.resource_usage().context("missing governor")?;
            ensure!(
                usage.peak_memory_bytes == 257 << 20
                    && usage.memory_bytes == 0
                    && usage.guests == 0
                    && usage.vcpus == 0
            );
            Ok(Output::Http(
                Response::from_json(
                    &json!({"engine":"kvm-loops","iterations":iterations,"sum":2147516416u64}),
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
    let binary = std::fs::read(std::env::args_os().nth(2).context("supply sum ELF")?)?;
    let image = Arc::new(Image::compile_kvm_loops(&kernel)?);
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
    cellar::cli_output::Output::new(cellar::cli_output::Format::Text)
        .line(format_args!("{result}"))?;
    Ok(())
}
