// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Move a live Linux process across two separate embedded hosts.
use super::{
    Cell, Config, Context, HandlerFuture, Host, Invocation, Job, Output, Ownership, Response,
    Unkernel, CLASS,
};
use anyhow::{ensure, Context as _, Result};
use serde_json::json;
use std::{
    ffi::OsString,
    io::{Read, Write},
    path::PathBuf,
    sync::{Arc, Mutex},
};

struct Worker {
    compute: Unkernel,
    save: bool,
    raw: bool,
    // Host handoff for a single request. Never hold the lock across an await.
    artifact: Arc<Mutex<Option<Vec<u8>>>>,
}

impl Cell for Worker {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(_) = event else {
                return Ok(Output::Done);
            };
            let output = if self.save {
                // Only the running process retains this random marker in the guest.
                let setup = r#"marker=$(cat /proc/sys/kernel/random/uuid)
                    VM_MARKER="$marker" sleep 3600 </dev/null >/dev/null 2>&1 &
                    echo $! > /tmp/pid
                    cat /tmp/pid
                    echo "$marker""#;
                let job = Job::new(["sh", "-ec", setup]);
                let (out, bytes) = if self.raw {
                    self.compute.checkpoint_kwsnap1(&context, job).await?
                } else {
                    self.compute.checkpoint_portable(&context, job).await?
                };
                *self.artifact.lock().unwrap() = Some(bytes);
                out
            } else {
                let bytes = self
                    .artifact
                    .lock()
                    .unwrap()
                    .take()
                    .context("missing checkpoint")?;
                let verify = r#"pid=$(cat /tmp/pid)
                    kill -0 "$pid"
                    test "$(cat /proc/$pid/comm)" = sleep
                    echo "$pid"
                    tr '\000' '\n' < "/proc/$pid/environ" | sed -n 's/^VM_MARKER=//p'"#;
                let job = Job::new(["sh", "-ec", verify]);
                if self.raw {
                    self.compute.resume_kwsnap1(&context, bytes, job).await?
                } else {
                    self.compute.resume_portable(&context, bytes, job).await?
                }
            };
            ensure!(
                output.exit_code == 0,
                "checkpoint job failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
            let (pid, marker) = std::str::from_utf8(&output.stdout)?
                .trim()
                .split_once('\n')
                .context("guest process marker missing")?;
            let pid: u32 = pid.parse()?;
            ensure!(marker.len() == 36, "invalid guest process marker");
            Ok(Output::Http(
                Response::from_json(&json!({"pid":pid,"marker":marker}))?.into_http(&context)?,
            ))
        })
    }
}

#[allow(clippy::disallowed_methods)] // CLI file IO occurs outside the running node.
pub fn run(mut args: impl Iterator<Item = OsString>) -> Result<()> {
    const USAGE: &str =
        "usage: native-unkernel checkpoint (save|resume) DATA_DIR FILE KEY_FILE [KERNEL] or checkpoint (kwsnap-save|kwsnap-resume) DATA_DIR FILE [TRUSTED_DIGEST_FILE_FOR_RESUME] [KERNEL [CPUS]]";
    let (save, raw) = match args.next().as_deref().and_then(|s| s.to_str()) {
        Some("save") => (true, false),
        Some("resume") => (false, false),
        Some("kwsnap-save") => (true, true),
        Some("kwsnap-resume") => (false, true),
        _ => anyhow::bail!(USAGE),
    };
    let directory = PathBuf::from(args.next().context(USAGE)?);
    let path = PathBuf::from(args.next().context(USAGE)?);
    let material = if raw && save {
        None
    } else {
        let mut key = Vec::new();
        std::fs::File::open(args.next().context(USAGE)?)?
            .take(33)
            .read_to_end(&mut key)?;
        Some(
            <[u8; 32]>::try_from(key)
                .ok()
                .context("expected a 32-byte key or digest")?,
        )
    };
    let kernel = args
        .next()
        .unwrap_or_else(|| "tools/qualification/unkernel/unkernel.wasm".into());
    let cpus = match args.next() {
        Some(value) if raw => value.to_str().context(USAGE)?.parse::<u32>()?,
        Some(_) => anyhow::bail!(USAGE),
        None => 1,
    };
    ensure!((1..=16).contains(&cpus) && args.next().is_none(), USAGE);
    let limit = if raw && cpus > 8 {
        258 << 20
    } else {
        110 << 20
    };
    let bytes = if save {
        ensure!(!path.try_exists()?, "checkpoint already exists");
        None
    } else {
        let mut bytes = Vec::new();
        std::fs::File::open(&path)?
            .take(limit + 1)
            .read_to_end(&mut bytes)?;
        ensure!(bytes.len() as u64 <= limit, "checkpoint too large");
        Some(bytes)
    };
    let image = Arc::new(super::load_image(&std::fs::read(kernel)?, cpus, false)?);
    let config = Config::wasmtime(CLASS, image, Ownership::LocalChecksAndExpiry)?;
    let compute = Unkernel::new(if raw {
        let name = super::host::NAME;
        let scope = cellule::native::cell_id::Namespace::new(
            CLASS,
            format!("cells:v1:{}:{name}:{CLASS}", name.len()),
        )
        .id_from_name("portable")
        .scope();
        config.kwsnap1(scope, material)?
    } else {
        config.checkpoint_key(material.context(USAGE)?)
    });
    let artifact = Arc::new(Mutex::new(bytes));
    let handoff = artifact.clone();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    let result = runtime.block_on(async {
        let host = Host::start(directory, 1, 20, move || {
            Arc::new(Worker {
                compute: compute.clone(),
                save,
                raw,
                artifact: handoff.clone(),
            })
        })
        .await?;
        let response = host.call("portable", "POST", Default::default()).await;
        host.shutdown().await?;
        response
    })?;
    if save {
        let data = artifact
            .lock()
            .unwrap()
            .take()
            .context("missing checkpoint")?;
        let mut options = std::fs::OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.mode(0o600);
        }
        let mut file = options.open(path)?;
        file.write_all(&data)?;
        file.sync_all()?;
    }
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text)
        .line(format_args!("{result}"))
}
