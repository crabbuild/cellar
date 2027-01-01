// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Paired offline workloads. See tools/qualification/unkernel/compare.py.
// Match the host while proving Send and Sync for the comparison cell.
#![recursion_limit = "256"]

mod host;

use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::sdk::{http::Response, Cell, Context, HandlerFuture, Invocation, Output};
use cellule_container::{
    unkernel::{CheckpointPublication, Config, Image, Job, OutputChunk, Unkernel},
    Adapter, Limits, Operation, Ownership,
};
use host::{Host, CLASS};
use serde_json::json;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

const WORKLOADS: [&str; 3] = ["head -c 65536 /dev/zero >/tmp/bench && [ \"$(wc -c </tmp/bench)\" -eq 65536 ] && echo ok", "sha256sum /tmp/bench | grep -q ^de2f256064a0af797747c2b97505dc0b9f3df0de4f489eac731c23ae9ca9cc31 && echo ok", "gzip -c /tmp/bench >/tmp/bench.gz && gzip -dc /tmp/bench.gz >/tmp/unpacked && cmp /tmp/bench /tmp/unpacked && echo ok"];

// Record cumulative high-water marks outside the measured operations.
// wait4 in the parent still supplies the final whole-process peak.
#[cfg(target_os = "linux")]
fn peak_rss_bytes() -> Result<u64> {
    let mut usage = std::mem::MaybeUninit::uninit();
    // SAFETY: getrusage fills the supplied structure on success.
    if unsafe { libc::getrusage(libc::RUSAGE_SELF, usage.as_mut_ptr()) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    // SAFETY: getrusage succeeded. Linux reports ru_maxrss in KiB.
    Ok(u64::try_from(unsafe { usage.assume_init() }.ru_maxrss)? * 1024)
}

struct Comparison {
    image: Arc<Image>,
    runtime: Arc<Unkernel>,
    adapter: Adapter,
    rounds: usize,
    mode: TransferMode,
    matched: bool,
    restore_only: bool,
    transfer_bytes: usize,
    progress: Arc<Mutex<Progress>>,
}

// Every round shares one handler deadline. Record the latest transition
// outside the sampled operations, without capturing any command or payload.
#[derive(Clone, Copy)]
struct Progress {
    round: usize,
    phase: &'static str,
    since: Instant,
}

impl Progress {
    fn enter(&mut self, round: usize, phase: &'static str) {
        *self = Self {
            round,
            phase,
            since: cellule::asyncrt::instant(),
        };
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TransferMode {
    Adapter,
    Native,
    Shared,
    Pipe,
}

impl Comparison {
    // Measure from a fresh prepared guest to first output and through
    // teardown. Verify a different binary payload every round, including
    // one untimed warmup. Keep this separate from filesystem operations.
    async fn pipes(&self, ctx: &Context, mut report: serde_json::Value) -> Result<Output> {
        self.progress.lock().unwrap().enter(0, "prepare pipe guest");
        let template = self.runtime.prepare(ctx, Job::new(["true"])).await?;
        let mut samples = Vec::new();
        for round in 0..=self.rounds {
            self.progress.lock().unwrap().enter(round, "echo and close");
            let expected = payload(self.transfer_bytes, round);
            let (tx, mut rx) = tokio::sync::mpsc::channel(1);
            let job = Job::new(["/bin/sh", "-c", "exec cat"])
                .stdin(expected.clone())
                .max_output_bytes(expected.len())
                .stream_to(tx);
            let mut received = Vec::with_capacity(expected.len());
            let start = cellule::asyncrt::instant();
            let drain = async {
                let mut first = None;
                let mut last = None;
                while let Some(chunk) = rx.recv().await {
                    let OutputChunk::Stdout(bytes) = chunk else {
                        anyhow::bail!("unexpected stderr from cat");
                    };
                    ensure!(!bytes.is_empty() && bytes.len() <= expected.len() - received.len());
                    if received.is_empty() || bytes.len() == expected.len() - received.len() {
                        let elapsed = start.elapsed().as_micros();
                        first.get_or_insert(elapsed);
                        if bytes.len() == expected.len() - received.len() {
                            last = Some(elapsed);
                        }
                    }
                    received.extend_from_slice(&bytes);
                }
                Ok::<_, anyhow::Error>((
                    first.context("missing pipe output")?,
                    last.context("incomplete pipe output")?,
                ))
            };
            let (exit, (first, last)) = futures_util::future::try_join(
                self.runtime.run_prepared(ctx, &template, job),
                drain,
            )
            .await?;
            let total = start.elapsed().as_micros();
            ensure!(exit.exit_code == 0 && exit.stdout.is_empty() && exit.stderr.is_empty());
            ensure!(received == expected, "pipe content mismatch");
            ensure!(
                self.runtime.active_guests() == 0,
                "pipe guest still running"
            );
            if round != 0 {
                samples.push([first, last, total]);
            }
        }
        report["samples"] = json!(samples);
        Ok(Output::Http(Response::from_json(&report)?.into_http(ctx)?))
    }

    // Dedicated device measurement. Each call includes opening the name,
    // checking the mapping and releasing the kernel's export. Neither
    // creating the file nor the first verified round contributes samples.
    async fn shared_files(&self, ctx: &Context) -> Result<Output> {
        self.progress.lock().unwrap().enter(0, "create shared file");
        let live = self
            .runtime
            .sandbox(ctx, "transfer")
            .await?
            .session(Duration::from_secs(10))
            .await?;
        live.create_shared_file(ctx, "transfer", self.transfer_bytes)
            .await?;
        let mut samples = Vec::new();
        for round in 0..=self.rounds {
            let bytes = payload(self.transfer_bytes, round);
            self.progress.lock().unwrap().enter(round, "shared write");
            let start = cellule::asyncrt::instant();
            live.write_shared_file_at(ctx, "transfer", 0, &bytes)
                .await?;
            let upload = start.elapsed().as_micros();
            self.progress.lock().unwrap().enter(round, "shared read");
            let start = cellule::asyncrt::instant();
            let copy = live
                .read_shared_file_at(ctx, "transfer", 0, bytes.len())
                .await?;
            let download = start.elapsed().as_micros();
            ensure!(copy == bytes, "shared file content mismatch");
            if round > 0 {
                samples.push([upload, download]);
            }
        }
        self.progress
            .lock()
            .unwrap()
            .enter(0, "close shared session");
        live.abort().await?;
        ensure!(
            self.runtime.active_guests() == 0,
            "shared guest still running"
        );
        Ok(Output::Http(
            Response::from_json(&json!({"samples":samples}))?.into_http(ctx)?,
        ))
    }
}

fn payload(size: usize, round: usize) -> Vec<u8> {
    // Preserve the established comparison input. For larger transfers
    // distinguish 4 KiB pages as well as successive rounds.
    (0..size)
        .map(|i| {
            let page = if size > 65553 { i >> 12 } else { 0 };
            (i ^ page ^ round) as u8
        })
        .collect()
}

fn publication(p: CheckpointPublication) -> serde_json::Value {
    json!({
        "incremental": p.incremental,
        "sealed_bytes": p.sealed_bytes,
        "read_bytes": p.pages.read_bytes,
        "reused_bytes": p.pages.reused_bytes,
        "capture_us": p.pages.capture.as_micros(),
        "seal_us": p.seal.as_micros(),
        "publish_us": p.publish.as_micros(),
        "sync_us": p.sync.as_micros(),
    })
}

fn check(out: cellule::sdk::containers::ExecOutput, expected: &[u8]) -> Result<()> {
    ensure!(
        out.exit_code == 0 && out.stdout == expected && out.stderr.is_empty(),
        "unexpected guest response {out:?}"
    );
    Ok(())
}

impl Comparison {
    // Run the same CPU workload after each restore. Unlike a warm loop, no
    // invocation can inherit RAM writes, task bindings or a prior VM budget.
    async fn restored_shells(&self, ctx: &Context) -> Result<Output> {
        let template = self.runtime.prepare(ctx, Job::new(["true"])).await?;
        let mut rows = Vec::with_capacity(self.rounds);
        let stats = || self.image.guest_jit_stats().context("expected a JIT image");
        let mut previous = stats()?;
        for round in 1..=self.rounds {
            self.progress
                .lock()
                .unwrap()
                .enter(round, "restore and translate");
            let script = "test ! -e /tmp/iteration; touch /tmp/iteration; i=0; while [ $i -lt 4096 ]; do i=$((i+1)); done; echo $i";
            let job = Job::new(["sh", "-ec", script]);
            let start = cellule::asyncrt::instant();
            let (output, ready) = self.runtime.run_prepared_timed(ctx, &template, job).await?;
            let elapsed = start.elapsed();
            check(output, b"4096\n")?;
            ensure!(ready <= elapsed && self.runtime.active_guests() == 0);
            let current = stats()?;
            rows.push(json!({
                "startup_us": ready.as_micros(), "elapsed_us": elapsed.as_micros(),
                "installed": current.installed - previous.installed,
                "reused": current.reused - previous.reused,
                "cache_hits": current.cache_hits - previous.cache_hits,
                "compile_ns": current.compile_ns - previous.compile_ns,
            }));
            previous = current;
        }
        template.invalidate();
        ensure!(self.runtime.retained_template_bytes() == 0);
        Ok(Output::Http(
            Response::from_json(&json!({"restores": rows}))?.into_http(ctx)?,
        ))
    }
}

impl Cell for Comparison {
    fn invoke(self: Arc<Self>, ctx: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            if !matches!(event, Invocation::Fetch(_)) {
                return Ok(Output::Done);
            }
            if self.restore_only {
                return self.restored_shells(&ctx).await;
            }
            if self.mode == TransferMode::Shared {
                return self.shared_files(&ctx).await;
            }
            // The host may cancel this future at the handler deadline.
            // Record only static labels, outside each timed operation.
            let progress = |round, operation: &'static str| {
                self.progress.lock().unwrap().enter(round, operation);
            };
            progress(0, "start");
            let session = self.adapter.session();
            let limits = Limits {
                max_body_bytes: 128 << 10,
            };
            let call = async |op, input| session.execute(&ctx, op, input, &limits).await;
            call(Operation::Start, json!({"options":{}})).await?;
            let mut report = json!({});
            if self.matched {
                progress(0, "verify Alpine guest");
                let probe =
                    "uname -r && cat /etc/alpine-release && id -u && sha256sum /bin/busybox";
                let result = call(
                    Operation::ExecOutput,
                    json!({
                        "options":{"cmd":["sh","-ec",probe]}, "max_bytes":512
                    }),
                )
                .await?;
                ensure!(
                    result["exit_code"] == 0 && result["stderr"] == "",
                    "Alpine probe failed: {result}"
                );
                report["guest"] = json!(String::from_utf8(
                    STANDARD.decode(result["stdout"].as_str().context("missing Alpine probe")?)?
                )?);
            }
            if self.mode == TransferMode::Pipe {
                call(Operation::Destroy, json!({})).await?;
                return Box::pin(self.pipes(&ctx, report)).await;
            }
            let command = json!({"options":{"cmd":["uname","-s"]},"max_bytes":64});
            let arithmetic = json!({
                "options":{"cmd":["sh","-ec","i=0; while [ $i -lt 1000 ]; do i=$((i+1)); done; echo $i"]},
                "max_bytes":64
            });
            let mut warm = Vec::new();
            let mut transfers = Vec::new();
            // The warm guest runs one operation at a time. Read cumulative
            // counters between commands, outside their timers. Startup and
            // later workspace boots contribute only to the process totals.
            let mut activity = BTreeMap::<&'static str, Vec<[u64; 3]>>::new();
            let mut previous = self.image.guest_jit_stats();
            let mut record = |name: Option<&'static str>| {
                let current = self.image.guest_jit_stats();
                if let (Some(name), Some(before), Some(after)) = (name, previous, current) {
                    activity.entry(name).or_default().push([
                        after.installed - before.installed,
                        after.rebound - before.rebound,
                        after.compile_ns - before.compile_ns,
                    ]);
                }
                previous = current;
            };
            for round in 1..=self.rounds {
                progress(round, "warm uname");
                let start = cellule::asyncrt::instant();
                let result = call(Operation::ExecOutput, command.clone()).await?;
                let uname = start.elapsed().as_micros();
                record(Some("uname"));
                ensure!(result == json!({"stdout":"TGludXgK","stderr":"","exit_code":0}));
                progress(round, "shell loop");
                let start = cellule::asyncrt::instant();
                let result = call(Operation::ExecOutput, arithmetic.clone()).await?;
                let shell = start.elapsed().as_micros();
                record(Some("shell"));
                ensure!(result == json!({"stdout":"MTAwMAo=","stderr":"","exit_code":0}));
                let mut times = [0; 3];
                for ((time, script), name) in times
                    .iter_mut()
                    .zip(WORKLOADS)
                    .zip(["file", "sha256", "gzip"])
                {
                    progress(round, name);
                    let command = json!({"options":{"cmd":["sh","-ec",script]},"max_bytes":64});
                    let start = cellule::asyncrt::instant();
                    let out = call(Operation::ExecOutput, command).await?;
                    *time = start.elapsed().as_micros();
                    record(Some(name));
                    ensure!(
                        out == json!({"stdout":"b2sK","stderr":"","exit_code":0}),
                        "failed {script}: {out}"
                    );
                }
                warm.push((uname, shell, times));
                if self.mode == TransferMode::Native {
                    continue;
                }
                // One byte pattern per round catches stale files, truncation
                // and text conversion. Include the public adapter's codec.
                let payload = payload(self.transfer_bytes, round);
                progress(round, "upload");
                let start = cellule::asyncrt::instant();
                let input =
                    json!({"path":"/tmp/transfer","mode":384,"data":STANDARD.encode(&payload)});
                let result = call(Operation::WriteFile, input).await?;
                let upload = start.elapsed().as_micros();
                record(Some("upload"));
                ensure!(result.is_null(), "unexpected upload response");
                progress(round, "download");
                let start = cellule::asyncrt::instant();
                let input = json!({"path":"/tmp/transfer","max_bytes":payload.len()});
                let result = call(Operation::ReadFile, input).await?;
                let data = STANDARD.decode(result.as_str().context("missing downloaded file")?)?;
                let download = start.elapsed().as_micros();
                record(Some("download"));
                ensure!(data == payload, "binary transfer mismatch");
                transfers.push((upload, download));
            }
            #[cfg(target_os = "linux")]
            {
                report["peak_after_commands_bytes"] = json!(peak_rss_bytes()?);
            }
            progress(0, "destroy warm guest");
            call(Operation::Destroy, json!({})).await?;
            if self.mode == TransferMode::Native {
                // Use a private session only for the byte API. Keep one VM
                // resident at a time. The extra boot counts in process totals.
                progress(0, "start native transfer session");
                let live = self
                    .runtime
                    .sandbox(&ctx, "transfer")
                    .await?
                    .session(Duration::from_secs(10))
                    .await?;
                // Exclude the second boot from the first upload's counters.
                record(None);
                for round in 1..=self.rounds {
                    let payload = payload(self.transfer_bytes, round);
                    progress(round, "native upload");
                    let start = cellule::asyncrt::instant();
                    live.write_file(&ctx, "/tmp/transfer", &payload).await?;
                    let upload = start.elapsed().as_micros();
                    record(Some("upload"));
                    progress(round, "native download");
                    let start = cellule::asyncrt::instant();
                    let data = live.read_file(&ctx, "/tmp/transfer", payload.len()).await?;
                    let download = start.elapsed().as_micros();
                    record(Some("download"));
                    ensure!(data == payload, "native transfer mismatch");
                    transfers.push((upload, download));
                }
                progress(0, "close native transfer session");
                live.abort().await?;
            }
            ensure!(transfers.len() == warm.len());
            progress(0, "prepare template");
            let template = self.runtime.prepare(&ctx, Job::new(["true"])).await?;
            let shell = |script| Job::new(["sh", "-ec", script]);
            progress(0, "create parent");
            let mut parent = self.runtime.create_workspace(&ctx, "parent").await?;
            progress(0, "initialize parent");
            check(parent.run(&ctx, shell("echo parent >/tmp/id")).await?, b"")?;
            let mut samples = Vec::new();
            #[cfg(target_os = "linux")]
            {
                report["peak_after_parent_bytes"] = json!(peak_rss_bytes()?);
            }
            let mut publications = Vec::new();
            let mut startup = Vec::with_capacity(self.rounds);
            for ((warm_us, shell_us, [file, hash, compression]), (upload, download)) in
                warm.into_iter().zip(transfers)
            {
                let round = samples.len() + 1;
                progress(round, "restore prepared guest");
                let start = cellule::asyncrt::instant();
                let (output, ready) = self
                    .runtime
                    .run_prepared_timed(&ctx, &template, Job::new(["uname", "-s"]))
                    .await?;
                check(output, b"Linux\n")?;
                let prepared = start.elapsed().as_micros();
                ensure!(
                    ready.as_micros() <= prepared,
                    "startup exceeded prepared call"
                );
                startup.push(ready.as_micros());
                progress(round, "fork child and commit");
                let start = cellule::asyncrt::instant();
                let mut child = parent.fork(&ctx, "child").await?;
                let handle = start.elapsed().as_micros();
                check(
                    child
                        .run(&ctx, shell("cat /tmp/id && echo child >/tmp/id"))
                        .await?,
                    b"parent\n",
                )?;
                let fork_commit = start.elapsed().as_micros();
                let fork = child
                    .last_publication()
                    .context("missing fork publication")?;
                progress(round, "hibernate child");
                child.hibernate(&ctx).await?;
                drop(child);
                progress(round, "reopen child and commit");
                let start = cellule::asyncrt::instant();
                let mut saved = self.runtime.workspace(&ctx, "child").await?;
                check(saved.run(&ctx, shell("cat /tmp/id")).await?, b"child\n")?;
                let restore_commit = start.elapsed().as_micros();
                let reopen = saved
                    .last_publication()
                    .context("missing reopen publication")?;
                publications.push(json!({"fork":publication(fork), "reopen":publication(reopen)}));
                progress(round, "delete child");
                saved.delete(&ctx).await?;
                progress(round, "check parent");
                check(parent.run(&ctx, shell("cat /tmp/id")).await?, b"parent\n")?;
                samples.push([
                    warm_us,
                    prepared,
                    handle,
                    fork_commit,
                    restore_commit,
                    shell_us,
                    file,
                    hash,
                    compression,
                    upload,
                    download,
                ]);
            }
            progress(0, "delete parent");
            parent.delete(&ctx).await?;
            template.invalidate();
            ensure!(
                self.runtime.active_guests() == 0 && self.runtime.retained_template_bytes() == 0
            );
            progress(0, "serialize results");
            report["samples"] = json!(samples);
            report["publications"] = json!(publications);
            report["prepared_startup_us"] = json!(startup);
            if !activity.is_empty() {
                report["jit_activity"] = json!(activity);
            }
            Ok(Output::Http(Response::from_json(&report)?.into_http(&ctx)?))
        })
    }
}

#[allow(clippy::disallowed_methods)] // CLI setup before starting the host.
fn main() -> Result<()> {
    let mut args = std::env::args().skip(1);
    let input = PathBuf::from(args.next().context("kernel")?);
    let directory = PathBuf::from(args.next().context("scratch")?);
    let rounds: usize = args.next().context("rounds")?.parse()?;
    let cpus = args.next().context("cpus")?.parse()?;
    ensure!((1..=100).contains(&rounds));
    let profile = args.next();
    let restore_only = matches!(
        profile.as_deref(),
        Some("restore-jit" | "restore-jit-cache")
    );
    let matched = matches!(profile.as_deref(), Some("matched" | "matched-jit" | "pipe"));
    let kernel = std::fs::read(if matched {
        input.join("smp.wasm")
    } else {
        input.clone()
    })?;
    let cache = match &profile {
        None => directory.join("cache"),
        Some(_) => PathBuf::from(args.next().context("private compiler cache")?),
    };
    let transfer_bytes = match args.next() {
        Some(value) => {
            ensure!(
                matches!(profile.as_deref(), Some("native" | "kwshm" | "pipe")),
                "native, shared or pipe transfers only"
            );
            value.parse::<usize>()?
        }
        None => 65553,
    };
    ensure!(
        (1..=1 << 20).contains(&transfer_bytes),
        "invalid transfer size"
    );
    ensure!(args.next().is_none(), "unexpected arguments");

    const COMPILER_THREADS: usize = 4;
    let start = std::time::Instant::now();
    let image = match profile.as_deref() {
        Some("kwshm") if cpus == 1 => {
            Image::compile_cached(&kernel, &cache)?.with_shared_files()?
        }
        Some("compute" | "native" | "matched" | "pipe") if cpus == 1 => {
            Image::compile_cached_compute(&kernel, &cache)?
        }
        Some("jit") if cpus == 1 => Image::compile_jit(&kernel, 256)?,
        Some("jit-fast") if cpus == 1 => {
            Image::compile_jit(&kernel, 256)?.with_fast_jit_compilation()?
        }
        Some("jit-chained") if cpus == 1 => {
            Image::compile_jit(&kernel, 256)?.with_jit_chaining()?
        }
        Some("cached-jit") if cpus == 1 => Image::compile_cached_jit(&kernel, &cache, 256)?,
        Some("cached-jit-fast") if cpus == 1 => {
            Image::compile_cached_jit(&kernel, &cache, 256)?.with_fast_jit_compilation()?
        }
        Some("cached-jit-chained") if cpus == 1 => {
            Image::compile_cached_jit(&kernel, &cache, 256)?.with_jit_chaining()?
        }
        Some("serial") => Image::compile_cached_serial(&kernel, &cache, cpus)?,
        Some("parallel-compact-compute") if cpus == 1 => {
            Image::compile_cached_parallel_compact_compute(&kernel, &cache, COMPILER_THREADS)?
        }
        Some("restore-jit-cache") if cpus == 1 => {
            Image::compile_cached_parallel_jit(&kernel, &cache, 256, COMPILER_THREADS)?
                .with_jit_translation_cache(8 << 20)?
        }
        Some("parallel-cached-jit" | "matched-jit" | "restore-jit") if cpus == 1 => {
            Image::compile_cached_parallel_jit(&kernel, &cache, 256, COMPILER_THREADS)?
        }
        Some("parallel") => {
            Image::compile_cached_parallel(&kernel, &cache, cpus, COMPILER_THREADS)?
        }
        Some("compact") => Image::compile_cached_compact(&kernel, &cache, cpus)?,
        Some("compact-compute") if cpus == 1 => {
            Image::compile_cached_compact_compute(&kernel, &cache)?
        }
        None | Some("portable") => Image::compile_cached_with_cpus(&kernel, &cache, cpus)?,
        _ => anyhow::bail!("unknown compiler profile"),
    };
    let compile_us = start.elapsed().as_micros();
    #[cfg(target_os = "linux")]
    let compile_peak = peak_rss_bytes()?;
    drop(kernel);
    let image = if matched {
        // Use set R's Alpine image with the pinned upstream kernel. Keep
        // the ordinary runtime's distro and kernel checks unchanged.
        image.with_rootfs(
            std::fs::read(input.join("alpine.erofs"))?,
            "ec3c3a141b4b0be202b526b9217a7bc2c9cedce99a7ee0764b6913629375ab3c",
        )?
    } else {
        image
    };
    let cache_hit = image.cache_hit();
    let rewrite_hit = image.rewrite_cache_hit();
    let image = Arc::new(image);
    let mode = match profile.as_deref() {
        Some("native" | "matched" | "matched-jit") => TransferMode::Native,
        Some("pipe") => TransferMode::Pipe,
        Some("kwshm") => TransferMode::Shared,
        _ => TransferMode::Adapter,
    };
    let config = Config::wasmtime(CLASS, image.clone(), Ownership::LocalChecksAndExpiry)?
        .limits(2, 256, Duration::from_secs(300))?
        .checkpoint_key([42; 32]);
    let runtime = Arc::new(Unkernel::new(config));
    let progress = Arc::new(Mutex::new(Progress {
        round: 0,
        phase: "start handler",
        since: Instant::now(),
    }));
    let result = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?
        .block_on(async {
            let current = progress.clone();
            let current_image = image.clone();
            let host = Host::start(directory.join("cell"), 1, 300, move || {
                Arc::new(Comparison {
                    image: current_image.clone(),
                    runtime: runtime.clone(),
                    adapter: Adapter::new(runtime.clone()),
                    rounds,
                    mode,
                    matched,
                    restore_only,
                    transfer_bytes,
                    progress: current.clone(),
                })
            })
            .await?;
            let started = Instant::now();
            progress.lock().unwrap().since = started;
            let result = host.call("compare", "POST", Default::default()).await;
            let finished = Instant::now();
            let result = result.with_context(|| {
                let Progress { round, phase, since } = *progress.lock().unwrap();
                let phase_ms = finished.saturating_duration_since(since).as_millis();
                let call_ms = finished.duration_since(started).as_millis();
                format!("comparison failed at {phase} (round {round}/{rounds}, {cpus} vCPUs, {phase_ms} ms in phase, {call_ms} ms in call)")
            });
            host.shutdown().await?;
            result
        })?;
    let result = if let Some(profile) = profile {
        let mut report = result;
        report["profile"] = json!(profile);
        report["transfer_bytes"] = json!(transfer_bytes);
        report["compile_us"] = json!(compile_us);
        if matches!(
            profile.as_str(),
            "parallel"
                | "parallel-compact-compute"
                | "parallel-cached-jit"
                | "matched-jit"
                | "restore-jit"
                | "restore-jit-cache"
        ) {
            report["compiler_threads"] = json!(COMPILER_THREADS);
        }
        #[cfg(target_os = "linux")]
        {
            report["peak_after_compile_bytes"] = json!(compile_peak);
        }
        report["cache_hit"] = json!(cache_hit);
        report["rewrite_hit"] = json!(rewrite_hit);
        if let Some(stats) = image.guest_jit_stats() {
            ensure!(
                stats.installed > 0 && stats.rejected == 0,
                "guest JIT: {stats:?}"
            );
            report["jit"] = json!({"installed":stats.installed, "exhausted":stats.exhausted,"evicted":stats.evicted,
                "cache_hits":stats.cache_hits,"cache_bytes":stats.cache_bytes,
                "reused":stats.reused,"rebound":stats.rebound,"binding_limit":stats.binding_limit,
                "chained":stats.chained, "dispatch_tables":stats.dispatch_tables,
                "rejected":stats.rejected, "source_bytes":stats.source_bytes,
                "native_bytes":stats.native_bytes, "peak_vm_bytes":stats.peak_vm_bytes,
                "compile_ns":stats.compile_ns, "backoffs":stats.backoffs});
        }
        report
    } else {
        result["samples"].clone()
    };
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text)
        .line(format_args!("{result}"))?;
    Ok(())
}
