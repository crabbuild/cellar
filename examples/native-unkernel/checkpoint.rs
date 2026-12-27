// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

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
                let (out, bytes) = self
                    .compute
                    .checkpoint_portable(&context, Job::new(["sh", "-ec", setup]))
                    .await?;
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
                self.compute
                    .resume_portable(&context, bytes, Job::new(["sh", "-ec", verify]))
                    .await?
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
        "usage: native-unkernel checkpoint (save|resume) DATA_DIR FILE KEY_FILE [KERNEL]";
    let save = match args.next().as_deref().and_then(|s| s.to_str()) {
        Some("save") => true,
        Some("resume") => false,
        _ => anyhow::bail!(USAGE),
    };
    let directory = PathBuf::from(args.next().context(USAGE)?);
    let path = PathBuf::from(args.next().context(USAGE)?);
    let mut key = Vec::new();
    std::fs::File::open(args.next().context(USAGE)?)?
        .take(33)
        .read_to_end(&mut key)?;
    let key: [u8; 32] = key
        .try_into()
        .ok()
        .context("expected a 32-byte checkpoint key")?;
    let kernel = args
        .next()
        .unwrap_or_else(|| "tools/qualification/unkernel/unkernel.wasm".into());
    ensure!(args.next().is_none(), USAGE);
    let bytes = if save {
        ensure!(!path.try_exists()?, "checkpoint already exists");
        None
    } else {
        let mut bytes = Vec::new();
        std::fs::File::open(&path)?
            .take((110 << 20) + 1)
            .read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= 110 << 20, "checkpoint too large");
        Some(bytes)
    };
    let image = Arc::new(super::load_image(&std::fs::read(kernel)?)?);
    let compute = Unkernel::new(
        Config::wasmtime(CLASS, image, Ownership::LocalChecksAndExpiry)?.checkpoint_key(key),
    );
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
        let mut file = std::fs::File::create_new(path)?;
        file.write_all(&data)?;
        file.sync_all()?;
    }
    cellar::cli_output::Output::new(cellar::cli_output::Format::Text).line(format_args!("{result}"))
}
