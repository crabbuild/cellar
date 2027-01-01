// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Hold the compiled kernel fixed. Each observation boots a fresh guest,
//! stages exactly 64 KiB, reads every byte back, then retires the guest.

use super::{
    Cell, Config, Context, HandlerFuture, Host, Invocation, Job, Output, Ownership, Response,
    Unkernel, CLASS,
};
use anyhow::{ensure, Context as _, Result};
use serde_json::json;
use std::{ffi::OsString, sync::Arc};

const FILES: [usize; 5] = [1, 3, 4, 16, 32];
const BYTES: usize = 65536;

struct Stage(Unkernel);

impl Cell for Stage {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            #[cfg(unix)]
            if let Some(case) = request
                .url
                .rsplit('/')
                .next()
                .and_then(|v| v.strip_prefix("ninep-"))
            {
                let elapsed = super::ninep::measure(&self.0, &context, case).await?;
                return Ok(Output::Http(
                    Response::from_json(&elapsed)?.into_http(&context)?,
                ));
            }
            let count: usize = request
                .url
                .rsplit('/')
                .next()
                .context("missing count")?
                .parse()?;
            ensure!(FILES.contains(&count));
            let paths: Vec<_> = (0..count).map(|i| format!("/tmp/file-{i}")).collect();
            let mut job = Job::new(std::iter::once("cat").chain(paths.iter().map(String::as_str)))
                .max_output_bytes(BYTES + 1);
            let mut data = Vec::with_capacity(BYTES);
            for (i, path) in paths.into_iter().enumerate() {
                let start = data.len();
                data.extend((start..(i + 1) * BYTES / count).map(|j| (i * 23 + j) as u8));
                job = job.file(path, data[start..].to_vec());
            }
            let began = cellule::asyncrt::instant();
            let result = self.0.run(&context, job).await?;
            let elapsed = began.elapsed().as_micros();
            ensure!(
                result.exit_code == 0 && result.stderr.is_empty() && result.stdout == data,
                "staging mismatch for {count} files"
            );
            ensure!(self.0.active_guests() == 0, "guest still active");
            Ok(Output::Http(
                Response::from_json(&elapsed)?.into_http(&context)?,
            ))
        })
    }
}

#[allow(clippy::disallowed_methods)] // Offline configuration and disposable CLI state.
pub fn run(mut args: impl Iterator<Item = OsString>) -> Result<()> {
    const USAGE: &str = "usage: native-unkernel stage KERNEL ROUNDS [--ninep]";
    let kernel = args.next().context(USAGE)?;
    let rounds: usize = args
        .next()
        .context(USAGE)?
        .to_str()
        .context(USAGE)?
        .parse()?;
    #[cfg(unix)]
    let ninep = match args.next() {
        None => false,
        Some(arg) if arg == "--ninep" => true,
        _ => anyhow::bail!(USAGE),
    };
    ensure!((1..=100).contains(&rounds) && args.next().is_none(), USAGE);
    let bytes = std::fs::read(kernel)?;
    let started = std::time::Instant::now();
    let (image, profile) = super::file_image(&bytes)?;
    let load_us = started.elapsed().as_micros();
    let cache_hit = image.cache_hit();
    let compute = Unkernel::new(Config::wasmtime(
        CLASS,
        Arc::new(image),
        Ownership::LocalChecksAndExpiry,
    )?);
    let directory = tempfile::tempdir()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    let report = runtime.block_on(async {
        let host = Host::start(directory.path().into(), 1, 20, move || {
            Arc::new(Stage(compute.clone()))
        })
        .await?;
        let result = async {
            let mut samples = Vec::new();
            for round in 0..rounds {
                #[cfg(unix)]
                if ninep {
                    let mut order = super::ninep::COUNTS;
                    for reverse in [false, true] {
                        for count in order {
                            for case in super::ninep::CASES {
                                let us = host.call(&format!("ninep-{case}-{count}"), "POST", Default::default()).await?;
                                samples.push(json!({"round":round,"reverse":reverse,"files":count,"case":case,"elapsed_us":us}));
                            }
                        }
                        order.reverse();
                    }
                    continue;
                }
                let mut order = FILES;
                for reverse in [false, true] {
                    for count in order {
                        let us = host
                            .call(&count.to_string(), "POST", Default::default())
                            .await?;
                        samples.push(
                            json!({"round":round,"reverse":reverse,"files":count,"elapsed_us":us}),
                        );
                    }
                    order.reverse();
                }
            }
            Ok::<_, anyhow::Error>(json!({
                "profile": profile, "load_us": load_us, "cache_hit": cache_hit,
                "bytes": BYTES, "samples": samples
            }))
        }
        .await;
        host.shutdown().await?;
        result
    })?;
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text)
        .line(format_args!("{report}"))
}
