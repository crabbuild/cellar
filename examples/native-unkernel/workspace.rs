// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Two process launches share only a Cellule directory and a checkpoint key.
use super::{host::CLASS, Host};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{
    containers::ExecOutput, http::Response, Cell, Context, HandlerFuture, Invocation, Output,
};
use cellule_container::{
    unkernel::{Config, Image, Job, Unkernel},
    Ownership,
};
use serde_json::json;
use std::{ffi::OsString, io::Read, path::PathBuf, sync::Arc, time::Duration};

struct Project {
    compute: Unkernel,
    cpus: u32,
}

fn text(out: ExecOutput) -> Result<String> {
    ensure!(
        out.exit_code == 0,
        "guest failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(String::from_utf8(out.stdout)?)
}

// Each call reopens a hibernated workspace. Compare the prior file contents
// with the caller's sequence, independently of the stored generation number.
impl Project {
    async fn advance(&self, context: &Context, start: u32) -> Result<serde_json::Value> {
        let began = cellule::asyncrt::instant();
        let mut workspace = if start == 0 {
            self.compute.create_workspace(context, "cycles").await?
        } else {
            self.compute.workspace(context, "cycles").await?
        };
        ensure!(
            workspace.generation() == i64::from(start),
            "stale workspace"
        );
        let next = start.checked_add(1).context("generation overflow")?;
        let command = if start == 0 {
            "test ! -e /tmp/current && cat /sys/devices/system/cpu/online && mv /tmp/next /tmp/current"
        } else {
            "cat /sys/devices/system/cpu/online /tmp/current && mv /tmp/next /tmp/current"
        };
        let job =
            Job::new(["sh", "-ec", command]).file("/tmp/next", format!("{next}\n").into_bytes());
        let result = workspace.run(context, job).await?;
        let expected = if start == 0 {
            String::new()
        } else {
            format!("{start}\n")
        };
        ensure!(
            result.exit_code == 0
                && result.stderr.is_empty()
                && result.stdout == format!("0-{}\n{expected}", self.cpus - 1).as_bytes(),
            "unexpected CPU topology or previous checkpoint contents"
        );
        ensure!(workspace.generation() == i64::from(next) && !workspace.resident());
        let publication = workspace
            .last_publication()
            .context("missing checkpoint publication")?;
        ensure!(publication.sealed_bytes > 0);
        Ok(json!({
            "generation": next,
            "elapsed_us": began.elapsed().as_micros(),
            "sealed_bytes": publication.sealed_bytes,
            "capture_us": publication.pages.capture.as_micros(),
            "publish_us": publication.publish.as_micros(),
        }))
    }

    async fn rollback(&self, context: &Context, generation: u32) -> Result<serde_json::Value> {
        let mut workspace = self.compute.workspace(context, "cycles").await?;
        ensure!(workspace.generation() == i64::from(generation));
        let fail = Job::new(["sh", "-ec", "echo discarded >/tmp/current; exit 23"]);
        let result = workspace.run(context, fail).await?;
        ensure!(result.exit_code == 23 && result.stderr.is_empty() && result.stdout.is_empty());
        ensure!(workspace.last_publication().is_none() && !workspace.resident());
        drop(workspace);
        let mut reopened = self.compute.sandbox(context, "cycles").await?;
        let marker = reopened.read_file("/tmp/current", 64).await?;
        ensure!(
            reopened.generation() == i64::from(generation)
                && marker == format!("{generation}\n").as_bytes(),
            "failed command changed the committed checkpoint"
        );
        Ok(json!(generation))
    }
}

impl Cell for Project {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let compute = &self.compute;
            let read = Job::new(["cat", "/tmp/report"]);
            let report = match request.url.rsplit('/').nth(1) {
                Some(path) if path.starts_with("advance-") => {
                    self.advance(&context, path["advance-".len()..].parse()?)
                        .await?
                }
                Some(path) if path.starts_with("rollback-") => {
                    self.rollback(&context, path["rollback-".len()..].parse()?)
                        .await?
                }
                Some("init") => {
                    let mut project = compute.create_workspace(&context, "project").await?;
                    let setup = Job::new(["cat", "/sys/devices/system/cpu/online"])
                        .file("/tmp/report", b"draft".to_vec());
                    let online = text(project.run(&context, setup).await?)?;
                    project.save_template(&context, "draft").await?;
                    project.fork(&context, "trial").await?;
                    json!({"online":online.trim(),"project_generation":project.generation()})
                }
                Some("edit") => {
                    let mut trial = compute.workspace(&context, "trial").await?;
                    let edit = Job::new(["sh", "-ec", "printf revised > /tmp/report"]);
                    text(trial.run(&context, edit).await?)?;
                    json!(trial.generation())
                }
                Some(name @ ("project" | "trial")) => {
                    let mut sandbox = compute.sandbox(&context, name).await?;
                    ensure!(sandbox.generation() > 0, "missing saved project");
                    let data = sandbox.read_file("/tmp/report", 4096).await?;
                    json!(String::from_utf8(data)?)
                }
                Some("template") => {
                    let template = compute.load_template(&context, "draft").await?;
                    json!(text(
                        compute.run_prepared(&context, &template, read).await?
                    )?)
                }
                _ => anyhow::bail!("unknown workspace operation"),
            };
            ensure!(compute.active_guests() == 0, "workspace did not hibernate");
            ensure!(
                compute.retained_template_bytes() == 0,
                "template still held"
            );
            Ok(Output::Http(
                Response::from_json(&report)?.into_http(&context)?,
            ))
        })
    }
}

#[allow(clippy::disallowed_methods)] // Read application settings and files before starting Cellule.
pub fn run(mut args: impl Iterator<Item = OsString>) -> Result<()> {
    const USAGE: &str = "usage: native-unkernel workspace (init|verify) DATA_DIR KEY_FILE [CPUS]\n       native-unkernel workspace cycle DATA_DIR KEY_FILE CPUS START COUNT";
    let action = match args.next().as_deref().and_then(|v| v.to_str()) {
        Some("init") => "init",
        Some("verify") => "verify",
        Some("cycle") => "cycle",
        _ => anyhow::bail!(USAGE),
    };
    let directory = PathBuf::from(args.next().context(USAGE)?);
    let mut bytes = Vec::new();
    std::fs::File::open(args.next().context(USAGE)?)?
        .take(33)
        .read_to_end(&mut bytes)?;
    let key = bytes
        .try_into()
        .ok()
        .context("expected a 32-byte checkpoint key")?;
    let cpus = args
        .next()
        .map(|n| {
            n.to_str()
                .context(USAGE)?
                .parse::<u32>()
                .map_err(anyhow::Error::from)
        })
        .transpose()?
        .unwrap_or(1);
    let cycles = if action == "cycle" {
        let mut number = || -> Result<u32> {
            Ok(args
                .next()
                .context(USAGE)?
                .to_str()
                .context(USAGE)?
                .parse()?)
        };
        let start = number()?;
        let count = number()?;
        ensure!(
            (2..=16).contains(&cpus) && (1..=10000).contains(&count),
            USAGE
        );
        Some(start..start.checked_add(count).context(USAGE)?)
    } else {
        None
    };
    ensure!(args.next().is_none(), USAGE);
    let kernel = std::fs::read(if cpus > 1 {
        "tools/qualification/unkernel/smp.wasm"
    } else {
        "tools/qualification/unkernel/unkernel.wasm"
    })?;
    let image = Arc::new(match std::env::var_os("CELLULE_UNKERNEL_CACHE") {
        Some(path) => Image::compile_cached_with_cpus(&kernel, &PathBuf::from(path), cpus)?,
        None => Image::compile_with_cpus(&kernel, cpus)?,
    });
    drop(kernel);
    let config = Config::wasmtime(CLASS, image, Ownership::LocalChecksAndExpiry)?
        .checkpoint_key(key)
        .template_memory_limits(128 << 20, 64 << 20)?
        .workspace_idle_timeout(Duration::ZERO)?;
    let compute = Unkernel::new(config);
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    let result = runtime.block_on(async {
        let host = Host::start(directory, 1, 20, move || {
            Arc::new(Project {
                compute: compute.clone(),
                cpus,
            })
        })
        .await?;
        // Host routes the final path segment to the cell. Each operation
        // gets a separate invocation with its own handler deadline.
        let outcome = async {
            if let Some(range) = cycles {
                let start = range.start;
                let end = range.end;
                let mut samples = Vec::new();
                for previous in range {
                    let sample = host
                        .call(&format!("advance-{previous}/project"), "POST", Default::default())
                        .await
                        .with_context(|| format!("advancing generation {previous} on {cpus} vCPUs"))?;
                    samples.push(sample);
                }
                let retained = host
                    .call(&format!("rollback-{end}/project"), "POST", Default::default())
                    .await?;
                Ok(json!({"cpus":cpus, "start":start, "samples":samples, "after_rollback":retained}))
            } else if action == "init" {
                let mut setup = host
                    .call("init/project", "POST", Default::default())
                    .await?;
                setup["trial_generation"] = host
                    .call("edit/project", "POST", Default::default())
                    .await?;
                Ok::<_, anyhow::Error>(setup)
            } else {
                let mut report = json!({});
                for name in ["project", "trial", "template"] {
                    report[name] = host
                        .call(&format!("{name}/project"), "POST", Default::default())
                        .await?;
                }
                ensure!(
                    report == json!({"project":"draft","trial":"revised","template":"draft"}),
                    "workspace isolation failed"
                );
                Ok(report)
            }
        }
        .await;
        host.shutdown().await?;
        outcome
    })?;
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text)
        .line(format_args!("{result}"))
}
