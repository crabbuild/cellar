// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Run a Linux job in a disposable guest and keep its output in a Cellule cell.

#![recursion_limit = "256"]

mod checkpoint;
mod host;
#[cfg(unix)]
mod ninep;
mod prepare;
mod stage;
mod workspace;

use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{http::Response, Cell, Context, HandlerFuture, Invocation, Output};
use cellule_container::{
    unkernel::{Config, Distro, Image, Job, JobState, Template, Unkernel},
    Ownership,
};
use futures_util::StreamExt;
use host::{Host, CLASS};
use serde_json::{json, Value};
use std::{io::Read, path::PathBuf, sync::Arc, time::Duration};

// Only this program supplies shell source. The guest file must be fresh on every run.
const SCRIPT: &str = r#"test ! -e /tmp/scores
printf '12\n18\n25\n' > /tmp/scores
uname -s
total=0
while read -r score; do total=$((total + score)); done < /tmp/scores
printf 'total=%d\n' "$total"
printf 'processed %s scores\n' "$(wc -l < /tmp/scores)" >&2"#;

// Only fixed scripts reach the shell. The input file contains data, never source.
const LOGS: &str = r#"errors=0
warnings=0
while IFS= read -r line; do
    case "$line" in
        "ERROR "*) errors=$((errors + 1)) ;;
        "WARN "*) warnings=$((warnings + 1)) ;;
    esac
done < /tmp/input
printf 'errors=%d warnings=%d\n' "$errors" "$warnings"
"#;

// Each line is a canonical unsigned whole number of cents, up to 999999.
const ORDERS: &str = r#"total=0
orders=0
while IFS= read -r cents; do
    orders=$((orders + 1))
    case "$cents" in
        ''|*[!0-9]*|0?*|???????*)
            printf 'invalid cents on line %d\n' "$orders" >&2
            exit 2 ;;
    esac
    total=$((total + cents))
done < /tmp/input
printf 'orders=%d total_cents=%d\n' "$orders" "$total"
"#;

struct JobLog {
    compute: Option<Unkernel>,
    receipt: Option<String>,
    oci_args: Vec<String>,
    timed: bool,
    output_limit: usize,
    pdf_template: Option<std::sync::OnceLock<Template>>,
}

fn limit(name: &str) -> usize {
    if name == "pdf" {
        1024 * 1024
    } else {
        4096
    }
}

fn job(name: &str, mut input: Vec<u8>) -> Result<Job> {
    let script = match name {
        "pdf" => {
            ensure!(input.starts_with(b"%PDF-"), "expected a PDF on stdin");
            return Ok(Job::oci(["/tmp/document.pdf", "-"]).file("/tmp/document.pdf", input));
        }
        "demo" => return Ok(Job::new(["sh", "-ec", SCRIPT])),
        "alpine" | "debian" => {
            return Ok(Job::new([
                "sh",
                "-ec",
                r#". /etc/os-release; printf '%s\n' "$PRETTY_NAME""#,
            ]))
        }
        "volume" => {
            return Ok(
                Job::new(["sh", "-ec", r#"echo run >> /data/runs; wc -l < /data/runs"#])
                    .volume("workspace"),
            )
        }
        "orders" => ORDERS,
        "logs" => LOGS,
        _ => anyhow::bail!("unknown job"),
    };
    ensure!(
        !input.is_empty() && !input.contains(&0),
        "expected nonempty text without NUL"
    );
    std::str::from_utf8(&input)?;
    if !input.ends_with(b"\n") {
        input.push(b'\n');
    }
    Ok(Job::new(["sh", "-ec", script]).file("/tmp/input", input))
}

impl Cell for JobLog {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let began = self.timed.then(cellule::asyncrt::instant);
            let prepared = if request.method == "POST" {
                let name = request.url.rsplit('/').next().context("missing job")?;
                let mut body = context.take_body(request.body)?;
                let mut input = Vec::new();
                while let Some(chunk) = body.next().await {
                    let chunk = chunk.map_err(anyhow::Error::msg)?;
                    ensure!(
                        chunk.len() <= limit(name) - input.len(),
                        "input exceeds {} bytes",
                        limit(name)
                    );
                    input.extend(chunk);
                }
                let compute = self.compute.as_ref().context("compute disabled")?;
                let command = if name == "oci" {
                    Job::oci(self.oci_args.clone())
                } else {
                    job(name, input)?
                };
                Some((compute, command.max_output_bytes(self.output_limit)))
            } else {
                ensure!(request.method == "GET", "unsupported request");
                None
            };
            if let Some(key) = &self.receipt {
                let state = match prepared {
                    Some((provider, cmd)) => Some(provider.run_once(&context, key, cmd).await?),
                    None => Unkernel::job_state(&context, key)?,
                };
                let response = match state {
                    Some(JobState::Completed(output)) => json!({"state":"completed",
                        "exit_code":output.exit_code,"stdout":String::from_utf8(output.stdout)?,
                        "stderr":String::from_utf8(output.stderr)?}),
                    Some(JobState::Cancelled) => json!({"state":"cancelled"}),
                    Some(JobState::Unresolved) => json!({"state":"unresolved"}),
                    None => json!({"state":"missing"}),
                };
                return Ok(Output::Http(
                    Response::from_json(&response)?.into_http(&context)?,
                ));
            }
            // This SQLite database belongs to the named cell, outside guest RAM.
            let storage = context.storage()?;
            storage.sql(
                "CREATE TABLE IF NOT EXISTS runs (
                    id INTEGER PRIMARY KEY, stdout TEXT NOT NULL,
                    stderr TEXT NOT NULL, exit_code INTEGER NOT NULL
                )",
                &[],
            )?;
            let (columns, rows, _) = match prepared {
                Some((provider, cmd)) => {
                    let output = if let Some(slot) = &self.pdf_template {
                        // Only the CLI sends these requests, one document at a time.
                        // Warm Poppler without putting a document in the snapshot.
                        if slot.get().is_none() {
                            let ready = provider.prepare(&context, Job::oci(["-v"])).await?;
                            ensure!(slot.set(ready).is_ok(), "duplicate PDF setup");
                        }
                        let template = slot.get().context("missing PDF template")?;
                        provider.run_prepared(&context, template, cmd).await?
                    } else {
                        provider.run(&context, cmd).await?
                    };
                    storage.sql(
                        "INSERT INTO runs (stdout, stderr, exit_code) VALUES (?, ?, ?)
                         RETURNING id, stdout, stderr, exit_code",
                        &[
                            String::from_utf8(output.stdout)?.into(),
                            String::from_utf8(output.stderr)?.into(),
                            output.exit_code.into(),
                        ],
                    )?
                }
                None => storage.sql(
                    "SELECT id, stdout, stderr, exit_code FROM runs ORDER BY id DESC LIMIT 10",
                    &[],
                )?,
            };
            let records: Vec<Value> = rows
                .into_iter()
                .map(|row| Value::Object(columns.iter().cloned().zip(row).collect()))
                .collect();
            let response = match began {
                Some(start) => {
                    json!({"records": records, "invocation_us": start.elapsed().as_micros()})
                }
                None => Value::Array(records),
            };
            Ok(Output::Http(
                Response::from_json(&response)?.into_http(&context)?,
            ))
        })
    }
}

#[allow(clippy::disallowed_methods)] // Host-only startup configuration.
fn load_image(bytes: &[u8], cpus: u32, compute: bool) -> Result<Image> {
    match std::env::var_os("CELLULE_UNKERNEL_CACHE") {
        // Disposable compute jobs never save guest memory. Skip dirty-store
        // instrumentation without changing the portable checkpoint profile.
        Some(path) if compute => Image::compile_cached_compute(bytes, std::path::Path::new(&path)),
        Some(path) => Image::compile_cached_with_cpus(bytes, std::path::Path::new(&path), cpus),
        None => Image::compile_with_cpus(bytes, cpus),
    }
}

// Use the same profile for real file jobs and the cold staging probe.
// Require an explicit cache for compute so a missing setting cannot silently
// benchmark the portable kernel under a different name.
#[allow(clippy::disallowed_methods)] // Offline CLI configuration.
fn file_image(bytes: &[u8]) -> Result<(Image, &'static str)> {
    match std::env::var_os("CELLULE_UNKERNEL_FILE_PROFILE").as_deref() {
        None => {}
        Some(profile) if profile == "portable" => {}
        Some(profile) if profile == "compute" => {
            let path = std::env::var_os("CELLULE_UNKERNEL_CACHE")
                .context("compute file jobs require CELLULE_UNKERNEL_CACHE")?;
            let image = Image::compile_cached_compute(bytes, std::path::Path::new(&path))?;
            return Ok((image, "compute"));
        }
        _ => anyhow::bail!("expected CELLULE_UNKERNEL_FILE_PROFILE to be portable or compute"),
    }
    Ok((load_image(bytes, 1, false)?, "portable"))
}

#[allow(clippy::disallowed_methods)] // Offline cache preparation, before any node starts.
fn prepare(kernel: PathBuf) -> Result<()> {
    let directory = PathBuf::from(
        std::env::var_os("CELLULE_UNKERNEL_CACHE")
            .context("set CELLULE_UNKERNEL_CACHE to a private absolute directory")?,
    );
    prepare::kernel(&kernel, &directory, 1)
}

#[allow(clippy::disallowed_methods)] // Read the OCI budget only at the CLI boundary.
fn guest_seconds(name: &str) -> Result<u64> {
    if name == "oci" {
        if let Some(value) = std::env::var_os("CELLULE_UNKERNEL_OCI_SECONDS") {
            return value
                .to_str()
                .and_then(|s| s.parse().ok())
                .filter(|n| (1..=120).contains(n))
                .context("expected CELLULE_UNKERNEL_OCI_SECONDS in 1..=120");
        }
    }
    Ok(60)
}

fn main() -> Result<()> {
    const USAGE: &str = "usage: native-unkernel [logs|orders|alpine|debian|volume|oci|pdf] (run | once KEY | status KEY | history) [DATA_DIR] [KERNEL] [IMAGE_DIR | ROOTFS SHA256 [ARG ...]]\n       native-unkernel oci (timed | build | workspace-build) DATA_DIR KERNEL ROOTFS SHA256 [ARG ...]\n       native-unkernel stage KERNEL ROUNDS [--ninep]\n       native-unkernel pdf batch DATA_DIR KERNEL IMAGE_DIR PDF...\n       native-unkernel checkpoint (save|resume) DATA_DIR FILE KEY_FILE [KERNEL]\n       native-unkernel prepare [KERNEL]\n       native-unkernel workspace (init|verify) DATA_DIR KEY_FILE [CPUS]\n       native-unkernel workspace cycle DATA_DIR KEY_FILE CPUS START COUNT";
    let mut args = std::env::args_os().skip(1);
    let first = args.next().context(USAGE)?;
    let (name, action) = match first.to_str() {
        Some("stage") => return stage::run(args),
        Some("workspace") => return workspace::run(args),
        Some("prepare") => {
            let path = args
                .next()
                .unwrap_or_else(|| "tools/qualification/unkernel/unkernel.wasm".into());
            ensure!(args.next().is_none(), USAGE);
            return prepare(path.into());
        }
        Some("checkpoint") => return checkpoint::run(args),
        Some("pdf") => ("pdf", args.next().context(USAGE)?),
        Some("oci") => ("oci", args.next().context(USAGE)?),
        Some("volume") => ("volume", args.next().context(USAGE)?),
        Some("logs") => ("logs", args.next().context(USAGE)?),
        Some("orders") => ("orders", args.next().context(USAGE)?),
        Some("alpine") => ("alpine", args.next().context(USAGE)?),
        Some("debian") => ("debian", args.next().context(USAGE)?),
        _ => ("demo", first),
    };
    // A trusted compiler and linker need a larger disposable guest. Keep the
    // ordinary OCI budget and checkpoint profile unchanged for other callers.
    let workspace_build = action == "workspace-build";
    let build = action == "build" || workspace_build;
    let timed = build || action == "timed";
    ensure!(!timed || name == "oci", USAGE);
    let (ram, lifetime) = if workspace_build {
        (2048, 3500)
    } else if build {
        (1024, 1800)
    } else {
        (96, guest_seconds(name)?)
    };
    let receipt = if matches!(action.to_str(), Some("once" | "status")) {
        Some(
            args.next()
                .and_then(|arg| arg.into_string().ok())
                .context(USAGE)?,
        )
    } else {
        None
    };
    let batch = action == "batch";
    ensure!(!batch || name == "pdf", USAGE);
    let mut documents = Vec::new();
    let mut oci_args = Vec::new();
    let mut body = Vec::new();
    let directory = args
        .next()
        .map(PathBuf::from)
        .unwrap_or_else(|| "examples/.cellule/native-unkernel".into());
    let compute =
        match action.to_str() {
            Some("run" | "once" | "batch" | "timed" | "build" | "workspace-build") => {
                let kernel = args
                    .next()
                    .map(PathBuf::from)
                    .unwrap_or_else(|| "tools/qualification/unkernel/unkernel.wasm".into());
                let bundle = if name == "pdf" {
                    Some(
                        args.next()
                            .map(PathBuf::from)
                            .unwrap_or_else(|| ".cellule/images/pdf-worker".into()),
                    )
                } else {
                    None
                };
                if batch {
                    for path in args.by_ref() {
                        ensure!(documents.len() < 10, "at most ten documents per batch");
                        let mut pdf = Vec::new();
                        let max = limit(name);
                        #[expect(
                            clippy::disallowed_methods,
                            reason = "bounded CLI input before starting the node"
                        )]
                        std::fs::File::open(&path)?
                            .take(max as u64 + 1)
                            .read_to_end(&mut pdf)?;
                        ensure!(pdf.len() <= max, "input exceeds {max} bytes");
                        ensure!(pdf.starts_with(b"%PDF-"), "expected a PDF file");
                        documents.push(pdf);
                    }
                    ensure!(!documents.is_empty(), USAGE);
                }
                ensure!(name == "oci" || args.next().is_none(), USAGE);
                if !batch && matches!(name, "logs" | "orders" | "pdf") {
                    let max = limit(name);
                    std::io::stdin()
                        .lock()
                        .take(max as u64 + 1)
                        .read_to_end(&mut body)?;
                    ensure!(body.len() <= max, "input exceeds {max} bytes");
                    if name == "pdf" {
                        ensure!(body.starts_with(b"%PDF-"), "expected a PDF on stdin");
                    }
                }
                #[expect(
                    clippy::disallowed_methods,
                    reason = "The CLI loads the operator's kernel before the Cellule node starts"
                )]
                let bytes = std::fs::read(&kernel).with_context(|| {
                    format!(
                        "read {} (run python3 tools/qualification/unkernel/fetch.py first)",
                        kernel.display()
                    )
                })?;
                let mut image = match name {
                    "logs" | "orders" => file_image(&bytes)?.0,
                    "oci" if build => {
                        #[allow(clippy::disallowed_methods)] // CLI-only, private kernel cache.
                        let path = std::env::var_os("CELLULE_UNKERNEL_CACHE")
                            .context("OCI builds require CELLULE_UNKERNEL_CACHE")?;
                        Image::compile_cached_jit(&bytes, std::path::Path::new(&path), 512)?
                    }
                    _ => load_image(&bytes, 1, name == "oci")?,
                };
                if let Some(bundle) = bundle {
                    let (root, digest) = cellule::native_deploy::read_unkernel_root(&bundle)?;
                    image = image.with_rootfs(root, &digest)?;
                }
                if matches!(name, "alpine" | "debian") {
                    let distro = if name == "alpine" {
                        Distro::Alpine
                    } else {
                        Distro::Debian
                    };
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "CLI loads the operator's distro before starting the node"
                    )]
                    let disk = std::fs::read(kernel.with_file_name(format!("{name}.erofs")))
                        .context("run python3 tools/qualification/unkernel/fetch.py --distros")?;
                    image = image.with_distro(distro, disk)?;
                }
                if name == "oci" {
                    let root = args.next().context(USAGE)?;
                    let digest = args
                        .next()
                        .and_then(|v| v.into_string().ok())
                        .context(USAGE)?;
                    #[expect(
                        clippy::disallowed_methods,
                        reason = "CLI reads the packaged root before starting the node"
                    )]
                    let disk = std::fs::read(root)?;
                    image = image.with_rootfs(disk, &digest)?;
                    for arg in args {
                        oci_args.push(
                            arg.into_string()
                                .map_err(|_| anyhow::anyhow!("expected UTF-8 OCI arguments"))?,
                        );
                    }
                }
                let image = Arc::new(image);
                let config = Config::wasmtime(CLASS, image, Ownership::LocalChecksAndExpiry)?
                    .limits(1, ram, Duration::from_secs(lifetime))?;
                Some(Unkernel::new(config))
            }
            Some("history" | "status") if args.next().is_none() => None,
            _ => anyhow::bail!(USAGE),
        };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    let records = runtime.block_on(async {
        let method = if compute.is_some() { "POST" } else { "GET" };
        // Let the OCI guest lifetime expire first, with a bounded interval
        // for teardown and persisting its result before ingress expires.
        let budget = if name == "oci" { lifetime + 10 } else { 20 };
        let host = Host::start(directory, 1, budget, move || {
            Arc::new(JobLog {
                compute: compute.clone(),
                receipt: receipt.clone(),
                oci_args: oci_args.clone(),
                timed,
                // Retain each nextest result, with a bounded log per build.
                output_limit: if build { 64 * 1024 } else { limit(name) },
                pdf_template: batch.then(Default::default),
            })
        })
        .await?;
        let result = async {
            if !batch {
                return host.call(name, method, body.into()).await;
            }
            let mut records = Vec::new();
            for pdf in documents {
                let response = host.call(name, method, pdf.into()).await?;
                let rows = response.as_array().context("expected PDF results")?;
                ensure!(rows.len() == 1, "expected one result per document");
                records.push(rows[0].clone());
            }
            Ok(Value::Array(records))
        }
        .await;
        host.shutdown().await?;
        result
    })?;
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text)
        .line(format_args!("{}", serde_json::to_string_pretty(&records)?))?;
    Ok(())
}
