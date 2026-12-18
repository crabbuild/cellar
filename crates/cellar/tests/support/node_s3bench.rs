// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Disposable one-node fleet driven by tools/perf/s3bench.mjs.
use super::{call, client, graph, inputs, ready, stopped, Account, Executor};
use anyhow::{ensure, Result};
use cellar::bucket::{Bucket, StaticCredentials};
use cellar::sdk::*;
use std::{
    env,
    sync::Arc,
    time::{Duration, Instant},
};

fn workload() -> Result<CompiledApplications> {
    CompiledApplications::default().register("embedded-node", "test", || {
        Ok(Arc::new(
            Registry::new(|context, event| {
                Box::pin(async move {
                    let Invocation::Fetch(request) = event else {
                        return Ok(Output::Done);
                    };
                    let name = request.url.rsplit('/').next().unwrap_or_default();
                    let cell = context.namespace("ACCOUNTS")?.get_by_name(name);
                    Ok(Output::Http(cell.fetch(&context, request).await?))
                })
            })
            .cell("Account", |_, _| {
                Ok(Arc::new(Account {
                    label: "bench",
                    signals: None,
                }))
            })?,
        ))
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the disposable RustFS proxy in tools/perf/s3bench.mjs"]
async fn measure_phase() -> Result<()> {
    let phase = env::var("S3BENCH_PHASE")?;
    let writes = env::var("S3BENCH_WRITES")?.parse::<usize>()?;
    let endpoint = env::var("S3_ENDPOINT")?;
    let output = env::var("S3BENCH_RESULT")?;
    ensure!(endpoint
        .strip_prefix("http://127.0.0.1:")
        .is_some_and(|p| p.parse::<u16>().is_ok()));
    let credentials = StaticCredentials {
        access_key_id: env::var("AWS_ACCESS_KEY_ID")?,
        secret_access_key: env::var("AWS_SECRET_ACCESS_KEY")?,
        session_token: None,
    };
    let recovery = phase == "recovery";
    let prefix = match phase.as_str() {
        "recovery" | "hot-cell" => "hot-cell",
        "idle-return" | "many-cell" => &phase,
        _ => anyhow::bail!("unknown benchmark phase"),
    };
    let bucket = Bucket::open(
        &format!("s3://cellar-qualification/{prefix}/"),
        Some(&endpoint),
        "us-east-1",
        Some(credentials),
        None,
    )?;
    let directory = tempfile::tempdir()?;
    let core = Executor::new("s3bench-core")?;
    let (mut config, services) = inputs(&phase, directory.path(), &core, Some(bucket), 0).await?;
    // Use the fleet default for a remote store. The native fixture otherwise
    // uses a one-second lease to accelerate its local expiry tests.
    config.actor.lease_ttl_ms = 10_000;
    config.startup.recovery_retry_backoff = Duration::from_millis(config.actor.lease_ttl_ms);
    if phase == "idle-return" {
        config.actor.core.idle_evict_ms = Some(100);
    }
    let node = Node::start(config, services, graph(), workload()?).await?;
    let run: Result<_> = async {
        ready(&node).await?;
        let client = client()?;
        let mut latencies = Vec::new();
        if recovery {
            let started = Instant::now();
            let value = call(&client, &node, reqwest::Method::GET, "/0").await?;
            ensure!(
                value == format!("bench:{writes}"),
                "handoff lost acknowledged writes"
            );
            return Ok(serde_json::json!({
                "writes_ms": [],
                "recovery_read_ms": started.elapsed().as_secs_f64() * 1000.0
            }));
        }
        for i in 0..writes {
            if phase == "idle-return" && i > 0 {
                tokio::time::sleep(Duration::from_millis(350)).await;
            }
            let many = phase == "many-cell";
            let path = format!("/{}", if many { i } else { 0 });
            let started = Instant::now();
            let value = call(&client, &node, reqwest::Method::POST, &path).await?;
            let elapsed = started.elapsed();
            ensure!(
                value == format!("bench:{}", if many { 1 } else { i + 1 }),
                "unexpected counter"
            );
            latencies.push(elapsed.as_secs_f64() * 1000.0);
        }
        Ok(serde_json::json!({"writes_ms": latencies}))
    }
    .await;
    let shutdown = stopped(node).await;
    let samples = run?;
    shutdown?;
    std::fs::write(output, serde_json::to_vec(&samples)?)?;
    Ok(())
}
