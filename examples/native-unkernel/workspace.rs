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
}

fn text(out: ExecOutput) -> Result<String> {
    ensure!(
        out.exit_code == 0,
        "guest failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    Ok(String::from_utf8(out.stdout)?)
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
    const USAGE: &str = "usage: native-unkernel workspace (init|verify) DATA_DIR KEY_FILE [CPUS]";
    let init = match args.next().as_deref().and_then(|v| v.to_str()) {
        Some("init") => true,
        Some("verify") => false,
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
            })
        })
        .await?;
        // Host routes the final path segment to the cell. Each operation
        // gets a separate invocation with its own handler deadline.
        let outcome = async {
            if init {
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
