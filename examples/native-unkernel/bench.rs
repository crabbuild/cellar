// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Measure fresh Linux boots, warm commands and disposable restores through actual root cells.
#![recursion_limit = "256"]

mod host;

use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{
    http::Response, memory::resident_bytes, Cell, Context, HandlerFuture, Invocation, Output,
};
use cellule_container::{
    unkernel::{Config, Image, Job, RuntimeLimits, Template, Unkernel},
    Adapter, Limits, Operation, Ownership,
};
use futures_util::future::join_all;
use host::{Host, CLASS};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const MEMORY_MIB: u32 = 96;

// Cross the 64 KiB boundary with non-text input and a partial final frame.
const CHECK_BYTES: usize = 65536 + 17;

struct Probe {
    adapter: Adapter,
    compute: Arc<Unkernel>,
    template: Mutex<Option<Template>>,
}

#[derive(Serialize, Deserialize)]
struct Timing {
    boot_us: Option<u64>,
    ready_us: u64,
    retained_bytes: Option<usize>,
}

fn micros(duration: Duration) -> u64 {
    duration.as_micros() as u64
}

impl Cell for Probe {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            if request.method == "OPTIONS" {
                let template = self
                    .template
                    .lock()
                    .unwrap()
                    .clone()
                    .context("template unavailable")?;
                let data: Vec<u8> = (0..CHECK_BYTES).map(|n| (n ^ (n >> 8)) as u8).collect();
                let job = Job::new(["sh", "-ec", "test ! -e /tmp/prior; touch /tmp/prior; gzip -c /tmp/check >/tmp/out.gz; gzip -dc /tmp/out.gz"])
                    .file("/tmp/check", data.clone())
                    .max_output_bytes(CHECK_BYTES + 1024);
                let result = self.compute.run_prepared(&context, &template, job).await?;
                ensure!(
                    result.exit_code == 0 && result.stdout == data && result.stderr.is_empty(),
                    "prepared gzip round trip or sibling isolation failed"
                );
                return Ok(Output::Http(
                    Response::from_json(&CHECK_BYTES)?.into_http(&context)?,
                ));
            }
            if matches!(request.method.as_str(), "PUT" | "PATCH") {
                let start = cellule::asyncrt::instant();
                let (retained_bytes, boot_us) = if request.method == "PUT" {
                    let template = self.compute.prepare(&context, Job::new(["true"])).await?;
                    let size = template.retained_bytes();
                    ensure!(
                        self.template.lock().unwrap().replace(template).is_none(),
                        "duplicate prepare"
                    );
                    (Some(size), None)
                } else {
                    let template = self
                        .template
                        .lock()
                        .unwrap()
                        .clone()
                        .context("template unavailable")?;
                    let (result, startup) = self
                        .compute
                        .run_prepared_timed(&context, &template, Job::new(["uname", "-s"]))
                        .await?;
                    ensure!(
                        result.exit_code == 0
                            && result.stdout == b"Linux\n"
                            && result.stderr.is_empty(),
                        "prepared uname failed"
                    );
                    (None, Some(micros(startup)))
                };
                let timing = Timing {
                    boot_us,
                    ready_us: micros(start.elapsed()),
                    retained_bytes,
                };
                return Ok(Output::Http(
                    Response::from_json(&timing)?.into_http(&context)?,
                ));
            }
            let session = self.adapter.session();
            let limits = Limits {
                max_body_bytes: 4096,
            };
            let call = async |op, input| session.execute(&context, op, input, &limits).await;
            if request.method == "DELETE" {
                let prepared = self.template.lock().unwrap().take();
                if let Some(template) = prepared {
                    template.invalidate();
                    ensure!(template.retained_bytes() == 0);
                } else {
                    call(Operation::Destroy, json!({})).await?;
                }
                return Ok(Output::Http(
                    Response::from_json(&Value::Null)?.into_http(&context)?,
                ));
            }

            let cold = request.method == "POST";
            ensure!(
                session.running_snapshot(&context)? != cold,
                "unexpected guest state"
            );
            let command = json!({"options": {"cmd": ["uname", "-s"]}, "max_bytes": 64});
            let start = cellule::asyncrt::instant();
            let boot_us = if cold {
                call(Operation::Start, json!({"options": {}})).await?;
                Some(micros(start.elapsed()))
            } else {
                None
            };
            let result = call(Operation::ExecOutput, command).await?;
            let ready_us = micros(start.elapsed());
            // Base64 for "Linux\n". A socket handshake alone is not a successful boot.
            ensure!(
                result == json!({"stdout": "TGludXgK", "stderr": "", "exit_code": 0}),
                "uname failed: {result}"
            );
            let timing = Timing {
                boot_us,
                ready_us,
                retained_bytes: None,
            };
            Ok(Output::Http(
                Response::from_json(&timing)?.into_http(&context)?,
            ))
        })
    }
}

#[derive(Default)]
struct Samples(Vec<u64>);

impl Samples {
    fn summary(mut self) -> Result<Value> {
        self.0.sort_unstable();
        let n = self.0.len();
        ensure!(n > 0, "no samples");
        let percentile = |p: usize| self.0[(n * p).div_ceil(100) - 1];
        Ok(json!({"n":n, "p50":percentile(50), "p95":percentile(95), "max":self.0[n-1]}))
    }
}

#[derive(Default)]
struct Phase {
    inside: Samples,
    request: Samples,
    batch: Samples,
    total: Duration,
    retained_bytes: Vec<usize>,
}

impl Phase {
    fn summary(self) -> Result<Value> {
        let rate = self.request.0.len() as f64 / self.total.as_secs_f64();
        Ok(json!({
            "provider_us": self.inside.summary()?,
            "request_us": self.request.summary()?,
            "batch_us": self.batch.summary()?,
            "commands_per_sec": rate,
        }))
    }
}

#[allow(clippy::disallowed_methods)] // Caller-side wall time includes ingress and cell admission.
async fn wave(
    host: &Host,
    names: &[String],
    method: &str,
    phase: &mut Phase,
    boot: &mut Samples,
) -> Result<()> {
    let start = Instant::now();
    let results = join_all(names.iter().map(|name| async {
        let called = Instant::now();
        let result = host.call(name, method, Default::default()).await;
        (called.elapsed(), result)
    }))
    .await;
    let elapsed = start.elapsed();
    phase.batch.0.push(micros(elapsed));
    phase.total += elapsed;
    for (duration, value) in results {
        let timing: Timing = serde_json::from_value(value?)?;
        ensure!(timing.boot_us.is_some() == matches!(method, "POST" | "PATCH"));
        if let Some(us) = timing.boot_us {
            ensure!(us <= timing.ready_us, "startup exceeded provider call");
            boot.0.push(us);
        }
        if let Some(bytes) = timing.retained_bytes {
            phase.retained_bytes.push(bytes);
        }
        phase.inside.0.push(timing.ready_us);
        phase.request.0.push(micros(duration));
    }
    Ok(())
}

fn rss() -> Result<u64> {
    let bytes = resident_bytes();
    ensure!(bytes > 0, "RSS measurement needs Linux or macOS");
    Ok(bytes)
}

#[derive(Serialize)]
struct Settled {
    cycle: u64,
    elapsed_us: u64,
    rss_bytes: u64,
    libc: Option<cellule::memory::LibcMallocStats>,
}

// Run once after the last timed cycle, while the same host is still live.
fn rss_after_trim() -> Result<Option<u64>> {
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        // SAFETY: glibc synchronizes its arenas and accepts any padding size.
        // A zero return means nothing was released, which is also a valid sample.
        unsafe { libc::malloc_trim(0) };
        rss().map(Some)
    }
    #[cfg(not(all(target_os = "linux", target_env = "gnu")))]
    {
        Ok(None)
    }
}

// All cycles share the original process entry and first completed batch.
struct Campaign {
    verify_io: bool,
    entry: Instant,
    first_batch_us: Option<u64>,
}

async fn measure(
    host: &Host,
    provider: &Unkernel,
    names: &[String],
    rounds: usize,
    repeats: usize,
    campaign: &mut Campaign,
    templates: bool,
) -> Result<Value> {
    let mut boot = Samples::default();
    let mut cold = Phase::default();
    let mut warm = Phase::default();
    let mut resident = Vec::new();
    for _ in 0..rounds {
        ensure!(provider.active_guests() == 0);
        let before = rss()?;
        wave(host, names, "POST", &mut cold, &mut boot).await?;
        if campaign.first_batch_us.is_none() {
            campaign.first_batch_us = Some(micros(campaign.entry.elapsed()));
        }
        ensure!(provider.active_guests() == names.len());
        let ready = rss()?;
        for _ in 0..repeats {
            wave(host, names, "GET", &mut warm, &mut boot).await?;
        }
        ensure!(provider.active_guests() == names.len());
        let warmed = rss()?;
        for result in join_all(
            names
                .iter()
                .map(|name| host.call(name, "DELETE", Default::default())),
        )
        .await
        {
            result?;
        }
        ensure!(provider.active_guests() == 0);
        resident.push(json!({"before":before, "ready":ready, "warm":warmed, "destroyed":rss()?}));
    }
    let prepared = if templates {
        let before = rss()?;
        let mut setup = Phase::default();
        wave(host, names, "PUT", &mut setup, &mut boot).await?;
        ensure!(provider.active_guests() == 0 && setup.retained_bytes.len() == names.len());
        let retained = provider.retained_template_bytes();
        ensure!(retained == setup.retained_bytes.iter().sum::<usize>());
        let saved = rss()?;
        let mut restored = Phase::default();
        let mut startup = Samples::default();
        for _ in 0..rounds {
            wave(host, names, "PATCH", &mut restored, &mut startup).await?;
            ensure!(provider.retained_template_bytes() == retained);
            ensure!(provider.active_guests() == 0);
        }
        // Keep compatibility work out of the timed uname samples. Two
        // restores must each see a pristine filesystem from the same parent.
        let mut verified = 0usize;
        if campaign.verify_io {
            for _ in 0..2 {
                for result in join_all(
                    names
                        .iter()
                        .map(|name| host.call(name, "OPTIONS", Default::default())),
                )
                .await
                {
                    ensure!(result? == json!(CHECK_BYTES), "missing compatibility check");
                    verified += 1;
                }
                ensure!(provider.retained_template_bytes() == retained);
                ensure!(provider.active_guests() == 0);
            }
        }
        let retired = rss()?;
        for name in names {
            host.call(name, "DELETE", Default::default()).await?;
        }
        let invalidated = provider.retained_template_bytes();
        ensure!(invalidated == 0, "template bytes still retained");
        ensure!(startup.0.len() == names.len() * rounds);
        json!({
            "startup_us":startup.summary()?,
            "verified_roundtrips":verified,
            "retained_bytes":setup.retained_bytes,
            "provider_bytes":{"saved":retained,"invalidated":invalidated},
            "setup":setup.summary()?,
            "disposable":restored.summary()?,
            "rss_bytes":{"before":before,"saved":saved,"retired":retired,"invalidated":rss()?},
        })
    } else {
        Value::Null
    };
    let under = cold.request.0.iter().filter(|&&us| us < 1_000_000).count();
    Ok(json!({
        "first_batch_from_main_us":campaign.first_batch_us,
        "boot_us":boot.summary()?,
        "cold_request_under_1s":under,
        "cold": cold.summary()?,
        "warm": warm.summary()?,
        "prepared": prepared,
        "rss_bytes":resident,
    }))
}

#[allow(clippy::disallowed_methods)] // Measure process startup and load CLI input before starting Cellule.
fn main() -> Result<()> {
    let entry = Instant::now();
    let baseline = rss()?;
    let mut args = std::env::args().skip(1);
    let cells: usize = args.next().as_deref().unwrap_or("1").parse()?;
    let rounds: usize = args.next().as_deref().unwrap_or("10").parse()?;
    let repeats: usize = args.next().as_deref().unwrap_or("10").parse()?;
    let kernel = args
        .next()
        .unwrap_or_else(|| "tools/qualification/unkernel/unkernel.wasm".into());
    ensure!(
        args.next().is_none()
            && (1..=8).contains(&cells)
            && (1..=100).contains(&rounds)
            && (1..=100).contains(&repeats),
        "usage: unkernel-bench [CELLS=1..8] [ROUNDS=1..100] [WARM=1..100] [KERNEL]"
    );
    let bytes = std::fs::read(&kernel).with_context(|| format!("read {kernel}"))?;
    let load_us = micros(entry.elapsed());
    let start = Instant::now();
    let mut image = match std::env::var_os("CELLULE_UNKERNEL_CACHE") {
        Some(path) => Image::compile_cached(&bytes, std::path::Path::new(&path))?,
        None => Image::compile(&bytes)?,
    };
    let cache_hit = image.cache_hit();
    let rewrite_hit = image.rewrite_cache_hit();
    let compile_us = micros(start.elapsed());
    drop(bytes);
    let compiled = rss()?;
    let root = if let Some(bundle) = std::env::var_os("CELLULE_UNKERNEL_IMAGE") {
        let start = Instant::now();
        let (disk, digest) =
            cellule::native_deploy::read_unkernel_root(std::path::Path::new(&bundle))?;
        let size = disk.len();
        image = image.with_rootfs(disk, &digest)?;
        let load_us = micros(start.elapsed());
        Some(json!({"sha256":digest, "bytes":size, "load_us":load_us, "rss_bytes":rss()?}))
    } else {
        None
    };
    let per_cell = (MEMORY_MIB as usize) << 20;
    let config = Config::wasmtime(CLASS, Arc::new(image), Ownership::LocalChecksAndExpiry)?
        .limits(cells, MEMORY_MIB, Duration::from_secs(300))?
        .template_memory_limits(cells * per_cell, per_cell)?;
    let config = if std::env::var_os("CELLULE_UNKERNEL_GOVERNOR").is_some() {
        let mib = MEMORY_MIB as usize;
        config.resource_limits(
            RuntimeLimits::default()
                .total_memory_mib(4 * mib * cells)
                .checkpoint_memory_mib(3 * mib * cells)
                .cell_memory_mib(4 * mib)
                .max_guests_per_cell(1)
                .max_vcpus(cells)
                .max_vcpus_per_cell(1)
                .cpu_time_per_second(Duration::from_secs(cells as u64))
                .cpu_time_per_guest(Duration::from_secs(30)),
        )?
    } else {
        config
    };
    let provider = Arc::new(Unkernel::new(config));
    let adapter = Adapter::new(provider.clone());
    let directory = tempfile::tempdir()?;
    let names: Vec<_> = (0..cells).map(|i| format!("probe-{i}")).collect();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    let templates = std::env::var_os("CELLULE_UNKERNEL_TEMPLATES").is_some();
    let seconds = std::env::var("CELLULE_UNKERNEL_SOAK_SECONDS")
        .ok()
        .map(|s| s.parse::<u64>())
        .transpose()?
        .unwrap_or(0);
    ensure!(seconds <= 7 * 86400, "soak duration exceeds one week");
    ensure!(
        seconds == 0 || (templates && provider.resource_usage().is_some()),
        "soak requires templates and resource limits"
    );
    let compute = provider.clone();
    let host_start = Instant::now();
    let (host_us, results, soak) = runtime.block_on(async {
        let host = Host::start(directory.path().into(), cells, 20, move || {
            Arc::new(Probe {
                adapter: adapter.clone(),
                compute: compute.clone(),
                template: Mutex::default(),
            })
        })
        .await?;
        let host_us = micros(host_start.elapsed());
        let result = async {
            let start = Instant::now();
            let mut campaign = Campaign {
                verify_io: seconds != 0,
                entry,
                first_batch_us: None,
            };
            let mut cycles = 0u64;
            let mut first_rss = 0;
            let mut high_water = 0;
            let mut samples = Vec::new();
            let mut next_minute = 0;
            let mut verified = 0u64;
            loop {
                let report = measure(
                    &host,
                    &provider,
                    &names,
                    rounds,
                    repeats,
                    &mut campaign,
                    templates,
                )
                .await?;
                if seconds != 0 {
                    let count = report["prepared"]["verified_roundtrips"]
                        .as_u64()
                        .context("missing round trips")?;
                    ensure!(count == 2 * names.len() as u64);
                    verified += count;
                }
                cycles += 1;
                let settled = rss()?;
                if cycles == 1 {
                    first_rss = settled;
                }
                high_water = high_water.max(settled);
                if let Some(u) = provider.resource_usage() {
                    ensure!(
                        u.guests == 0
                            && u.memory_bytes == 0
                            && u.vcpus == 0
                            && u.checkpoint_bytes == 0
                            && u.cpu_interruptions == 0
                            && u.refusals == 0,
                        "unreleased capacity after cycle {cycles}: {u:?}"
                    );
                }
                ensure!(
                    provider.active_guests() == 0 && provider.retained_template_bytes() == 0,
                    "Linux resources remain after cycle {cycles}"
                );
                if seconds == 0 {
                    break Ok::<_, anyhow::Error>((host_us, report, None));
                }
                let elapsed = start.elapsed();
                let done = cycles >= 2 && elapsed.as_secs() >= seconds;
                let minute = elapsed.as_secs() / 60;
                if minute >= next_minute || done {
                    let sample = Settled {
                        cycle: cycles,
                        elapsed_us: micros(elapsed),
                        rss_bytes: settled,
                        libc: cellule::memory::libc_malloc_stats(),
                    };
                    cellule::note!("unkernel soak {}", serde_json::to_string(&sample)?);
                    samples.push(sample);
                    next_minute = minute + 1;
                }
                if done {
                    let trimmed = rss_after_trim()?;
                    let soak = json!({
                        "cycles":cycles,"elapsed_us":micros(elapsed),
                        "verified_roundtrips":verified,"payload_bytes":CHECK_BYTES,
                        "first_settled_rss":first_rss,"last_settled_rss":settled,
                        "max_settled_rss":high_water,
                        "samples":samples,"rss_after_trim":trimmed,
                    });
                    break Ok((host_us, report, Some(soak)));
                }
            }
        }
        .await;
        host.shutdown().await?;
        result
    })?;
    let usage = provider.resource_usage();
    if let Some(u) = usage {
        ensure!(
            u.guests == 0 && u.memory_bytes == 0 && u.vcpus == 0 && u.checkpoint_bytes == 0,
            "{u:?}"
        );
        ensure!(
            u.cpu_interruptions == 0 && u.refusals == 0 && u.sampled_cpu_ns > 0,
            "{u:?}"
        );
        ensure!(!templates || u.peak_checkpoint_bytes > 0);
    }
    let report = json!({
        "governor":usage, "soak":soak,
        "cells":cells, "rounds":rounds, "warm_per_round":repeats,
        "host_start_us":host_us, "root":root,
        "rewrite_hit":rewrite_hit, "cache_hit":cache_hit, "guest_mib":MEMORY_MIB, "load_us":load_us, "compile_us": compile_us,
        "baseline_rss_bytes":baseline, "compiled_rss_bytes":compiled, "results":results,
    });
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text)
        .line(format_args!("{}", serde_json::to_string_pretty(&report)?))?;
    Ok(())
}
