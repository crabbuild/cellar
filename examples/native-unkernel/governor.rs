// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Hold each admitted Linux guest until its entire wave has attempted boot.
//! This makes the number of refusals independent of request scheduling.
#![recursion_limit = "256"]

mod host;

use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{
    http::Response, memory::resident_bytes, Cell, Context, HandlerFuture, Invocation, Output,
};
use cellule_container::{
    unkernel::{Config, Image, Job, ResourceLimit, RuntimeLimits, Unkernel},
    Adapter, Limits, Operation, Ownership,
};
use futures_util::future::join_all;
use host::{Host, CLASS};
use serde_json::{json, Value};
use std::{
    sync::Arc,
    time::{Duration, Instant},
};

const RAM: usize = 96;

struct Probe {
    provider: Arc<Unkernel>,
    expected: Option<ResourceLimit>,
}

impl Cell for Probe {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(req) = event else {
                return Ok(Output::Done);
            };
            let session = Adapter::new(self.provider.clone()).session();
            let limits = Limits {
                max_body_bytes: 4096,
            };
            let call = async |op, input| session.execute(&context, op, input, &limits).await;
            let admitted = if self.expected == Some(ResourceLimit::CpuTime) {
                let job = Job::new(["sh", "-ec", "while :; do :; done"]);
                let error = self.provider.run(&context, job).await.unwrap_err();
                ensure!(error.downcast_ref() == self.expected.as_ref(), "{error:#}");
                false
            } else if req.method == "DELETE" {
                call(Operation::Destroy, json!({})).await?;
                false
            } else {
                ensure!(!session.running_snapshot(&context)?);
                match call(Operation::Start, json!({"options":{}})).await {
                    Ok(_) => {
                        let options = json!({"options":{"cmd":["uname","-s"]},"max_bytes":64});
                        let result = call(Operation::ExecOutput, options).await?;
                        ensure!(
                            result == json!({"stdout":"TGludXgK","stderr":"","exit_code":0}),
                            "uname failed: {result}"
                        );
                        true
                    }
                    Err(e)
                        if self
                            .expected
                            .is_some_and(|expected| e.downcast_ref() == Some(&expected)) =>
                    {
                        false
                    }
                    Err(e) => return Err(e),
                }
            };
            Ok(Output::Http(
                Response::from_json(&json!(admitted))?.into_http(&context)?,
            ))
        })
    }
}

fn summary(mut values: Vec<u128>) -> Value {
    if values.is_empty() {
        return Value::Null;
    }
    values.sort_unstable();
    let p = |n: usize| values[(values.len() * n).div_ceil(100) - 1];
    json!({"count":values.len(),"p50_us":p(50),"p95_us":p(95)})
}

#[allow(clippy::disallowed_methods)] // Caller wall time includes ingress and activation.
async fn measure(
    host: &Host,
    provider: &Unkernel,
    cells: usize,
    slots: usize,
    rounds: usize,
) -> Result<Value> {
    let rate = slots == 0;
    let names: Vec<_> = (0..cells).map(|i| format!("governor-{i}")).collect();
    let mut accepted = Vec::new();
    let mut refused = Vec::new();
    let mut batches = Vec::new();
    let mut rss = 0;
    for round in 0..rounds {
        let start = Instant::now();
        let results = join_all((0..cells).map(|i| {
            let name = &names[(i + round * slots) % cells];
            async move {
                let start = Instant::now();
                let value = host.call(name, "POST", Default::default()).await?;
                Ok::<_, anyhow::Error>((
                    name,
                    value.as_bool().context("missing admission")?,
                    start.elapsed().as_micros(),
                ))
            }
        }))
        .await;
        batches.push(start.elapsed().as_micros());
        let mut active = Vec::new();
        for result in results {
            let (name, admitted, elapsed) = result?;
            if admitted {
                accepted.push(elapsed);
                active.push(name);
            } else {
                refused.push(elapsed);
            }
        }
        ensure!(
            active.len() == slots && provider.active_guests() == slots,
            "unexpected admitted count"
        );
        rss = rss.max(resident_bytes());
        if let Some(u) = provider.resource_usage() {
            ensure!(
                u.guests == slots && u.vcpus == slots && u.memory_bytes == slots * RAM * (1 << 20)
            );
        }
        for result in join_all(
            active
                .into_iter()
                .map(|name| host.call(name, "DELETE", Default::default())),
        )
        .await
        {
            result?;
        }
        ensure!(provider.active_guests() == 0);
        if let Some(u) = provider.resource_usage() {
            ensure!(
                u.guests == 0 && u.vcpus == 0 && u.memory_bytes == 0 && u.checkpoint_bytes == 0
            );
            if rate {
                ensure!(
                    u.refusals == 0
                        && u.cpu_interruptions == refused.len() as u64
                        && u.sampled_cpu_ns > 0
                );
            } else {
                ensure!(u.refusals == refused.len() as u64 && u.cpu_interruptions == 0);
            }
        }
    }
    if rate {
        return Ok(
            json!({"interrupted":summary(refused), "batch":summary(batches), "usage":provider.resource_usage()}),
        );
    }
    Ok(
        json!({"boot_and_uname":summary(accepted),"refused":summary(refused),
              "batch":summary(batches),"max_live_rss_bytes":rss,"usage":provider.resource_usage()}),
    )
}

#[allow(clippy::disallowed_methods)] // CLI arguments and local image loading.
fn main() -> Result<()> {
    const USAGE: &str =
        "usage: unkernel-governor [cells 1..64] [slots 1..8] [rounds 1..100] [memory|vcpu|rate|control]";
    let mut args = std::env::args().skip(1);
    let cells: usize = args.next().unwrap_or_else(|| "8".into()).parse()?;
    let slots: usize = args
        .next()
        .unwrap_or_else(|| cells.min(4).to_string())
        .parse()?;
    let rounds: usize = args.next().unwrap_or_else(|| "3".into()).parse()?;
    let mode = args.next().unwrap_or_else(|| "memory".into());
    ensure!(
        args.next().is_none()
            && (1..=64).contains(&cells)
            && (1..=cells.min(8)).contains(&slots)
            && (1..=100).contains(&rounds),
        USAGE
    );
    let limits = RuntimeLimits::default()
        .max_guests_per_cell(1)
        .cpu_time_per_guest(Duration::from_secs(5));
    let (limits, expected) = match mode.as_str() {
        "memory" => (
            limits.total_memory_mib(RAM * slots),
            Some(ResourceLimit::Memory),
        ),
        "vcpu" => (limits.max_vcpus(slots), Some(ResourceLimit::VirtualCpus)),
        "rate" if slots == cells => (
            RuntimeLimits::default().cpu_time_per_second(Duration::from_millis(250)),
            Some(ResourceLimit::CpuTime),
        ),
        "control" if slots == cells => (limits, None),
        _ => anyhow::bail!(USAGE),
    };
    let bytes = std::fs::read("tools/qualification/unkernel/unkernel.wasm")?;
    let image = match std::env::var_os("CELLULE_UNKERNEL_CACHE") {
        Some(path) => Image::compile_cached(&bytes, std::path::Path::new(&path))?,
        None => Image::compile(&bytes)?,
    };
    drop(bytes);
    let mut config = Config::wasmtime(CLASS, Arc::new(image), Ownership::LocalChecksAndExpiry)?
        .limits(cells, RAM as u32, Duration::from_secs(120))?;
    if expected.is_some() {
        config = config.resource_limits(limits)?;
    }
    let provider = Arc::new(Unkernel::new(config));
    let shared = provider.clone();
    let directory = tempfile::tempdir()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    let results = runtime.block_on(async {
        let host = Host::start(directory.path().to_owned(), cells, 20, move || {
            Arc::new(Probe {
                provider: shared.clone(),
                expected,
            })
        })
        .await?;
        let live = if expected == Some(ResourceLimit::CpuTime) {
            0
        } else {
            slots
        };
        let measured = measure(&host, &provider, cells, live, rounds).await;
        host.shutdown().await?;
        measured
    })?;
    let report = json!({"cells":cells,"slots":slots,"mode":mode,"rounds":rounds,"results":results});
    cellule::cli_output::Output::new(cellule::cli_output::Format::Text)
        .line(format_args!("{report}"))?;
    Ok(())
}
