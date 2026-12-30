// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! End-to-end, public HTTP traffic against one leased SQL database per run.
//! Start a new owner with an empty node directory to check the archive.
#![allow(clippy::disallowed_methods)]
use anyhow::{ensure, Context as _, Result};
use cellar::sdk::sql::postgres::Value as Pg;
use cellar::{
    bucket::Bucket,
    engine_api::{HttpResponse, RuntimeFetch},
    sdk::*,
};
use futures_util::{stream, StreamExt};
use serde_json::{json, Value};
use std::{
    path::Path,
    sync::Arc,
    time::{Duration, Instant},
};
#[allow(dead_code)]
#[path = "../tests/support/html.rs"]
mod fixture;
#[allow(dead_code)]
#[path = "../tests/support/node_fixture.rs"]
mod node_fixture;
use node_fixture::*;

const ID: &str = "qualification/writes";
const PAGES: usize = 1_310_720;
const LOAD: usize = 1024;

fn statement(op: &str, pg: bool) -> Result<(String, Option<i32>, bool)> {
    let sql = if op == "init" {
        let options = if pg {
            " WITH (fillfactor=60,toast_tuple_target=4000)"
        } else {
            ""
        };
        format!("CREATE TABLE items(id INTEGER PRIMARY KEY,tick INTEGER NOT NULL,payload TEXT NOT NULL){options}")
    } else if let Some(start) = op.strip_prefix("load-") {
        let start = start.parse::<usize>()?;
        let end = start + LOAD - 1;
        if pg {
            format!("INSERT INTO items SELECT i,0,repeat('0',3008) FROM generate_series({start},{end}) i")
        } else {
            format!("WITH RECURSIVE seq(i) AS (SELECT {start} UNION ALL SELECT i+1 FROM seq WHERE i<{end}) INSERT INTO items SELECT i,0,printf('%03008d',0) FROM seq")
        }
    } else if op == "size" {
        let sql = if pg {
            "SELECT (pg_relation_size('items')/8192)::integer AS id"
        } else {
            "SELECT max(id)+1 AS id FROM items"
        };
        return Ok((sql.into(), None, true));
    } else if let Some(data) = op.strip_prefix("check-") {
        let (expected, ids) = data.split_once('-').context("missing expected value")?;
        let tick = expected.parse::<u32>()?;
        let len = if tick == 0 { 3008 } else { 256 };
        let ids = ids
            .split(',')
            .map(str::parse::<u32>)
            .collect::<Result<Vec<_>, _>>()?;
        let keys = ids.iter().map(u32::to_string).collect::<Vec<_>>().join(",");
        return Ok((format!("SELECT CAST(count(*) AS INTEGER) AS id FROM items WHERE id IN ({keys}) AND tick={tick} AND length(payload)={len}"),None,true));
    } else {
        let (kind, key) = op.split_once('-').context("missing key")?;
        let key = key.parse::<i32>()?;
        let param = if pg { "$1" } else { "?" };
        let read = kind == "read";
        let sql = if read {
            format!("SELECT id FROM items WHERE id={param}")
        } else {
            ensure!(kind == "write");
            format!("UPDATE items SET tick=tick+1,payload=substr(payload,1,256) WHERE id={param} RETURNING id")
        };
        return Ok((sql, Some(key), read));
    };
    Ok((sql, None, false))
}

fn app(pg: bool) -> Result<CompiledApplications> {
    CompiledApplications::default().register("write-test", "test", move || {
        Ok(Arc::new(Registry::new(move |ctx, event| {
            Box::pin(async move {
                let Invocation::Fetch(request) = event else {
                    return Ok(Output::Done);
                };
                let op = request
                    .url
                    .rsplit('/')
                    .next()
                    .context("missing operation")?;
                let db = ctx.sql("DB")?;
                let (query, key, read) = statement(op, pg)?;
                let id = if pg {
                    let pg = db.postgres()?;
                    let stmt = if read {
                        pg.prepare_read_only(query)
                    } else {
                        pg.prepare(query)
                    };
                    let stmt = stmt.bind(key.map(Pg::Int32));
                    if read || key.is_some() {
                        let row = stmt.first(&ctx).await?.context("missing row")?;
                        let [Pg::Int32(n)] = row.as_slice() else {
                            anyhow::bail!("unexpected row {row:?}")
                        };
                        Some(*n)
                    } else {
                        // Only prefill may wait out a typed pre-execution
                        // refusal. Never retry an ambiguous mutation, and
                        // never retry any timed HTTP operation.
                        let started = Instant::now();
                        let result = loop {
                            match stmt.all(&ctx).await.map_err(anyhow::Error::new) {
                                Err(error)
                                    if op.starts_with("load-")
                                        && error.chain().any(|cause| {
                                            cause.is::<cellar::engine_api::CellOverloaded>()
                                        })
                                        && started.elapsed() < Duration::from_secs(600) =>
                                {
                                    tokio::time::sleep(Duration::from_millis(10)).await;
                                }
                                result => break result?,
                            }
                        };
                        if op.starts_with("load-") {
                            ensure!(result.affected == LOAD as u64);
                        }
                        None
                    }
                } else {
                    let value = if read {
                        db.prepare_read_only(query)
                            .bind_json(key.map(|i| json!(i)))?
                            .first(&ctx, Some("id"))
                            .await?
                    } else if let Some(id) = key {
                        db.prepare(query)
                            .bind_json([json!(id)])?
                            .first(&ctx, Some("id"))
                            .await?
                    } else {
                        db.prepare(query).run(&ctx).await?;
                        None
                    };
                    value
                        .map(|v| {
                            v.as_i64()
                                .context("expected integer")
                                .and_then(|n| Ok(i32::try_from(n)?))
                        })
                        .transpose()?
                };
                if let Some(key) = key {
                    ensure!(id == Some(key), "wrong row {id:?}");
                }
                let body = id.map_or_else(|| "ok".into(), |n| n.to_string());
                Ok(Output::Http(HttpResponse {
                    status: 200,
                    body: body.into_bytes(),
                    headers: vec![],
                    stream: None,
                    websocket: None,
                    write_position: None,
                    observed_position: None,
                }))
            })
        })))
    })
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    SqliteLtx,
    Postgres,
    PostgresStandby,
}

async fn boot(
    root: &Path,
    core: &Executor,
    bucket: &Bucket,
    name: &str,
    mode: Mode,
    pages: usize,
) -> Result<Node> {
    let pg = mode != Mode::SqliteLtx;
    let mut g = fixture::graph("write-test", "", vec![cellar::deploy::SQL_CLASS.into()]);
    g.primary.options.sql_bindings = vec![("DB".into(), ID.into())];
    g.primary.native = Some(cellar::protocol::NativeDeployment {
        host_protocol: 1,
        application_version: "test".into(),
        artifacts: vec![cellar::native_deploy::executable_identity(
            &std::env::current_exe()?,
            cellar::native_deploy::current_target(),
        )?],
        python: vec![],
        node: vec![],
        pglite_databases: if pg { vec![ID.into()] } else { vec![] },
    });
    let mut apps = app(pg)?;
    if pg {
        let options = if mode == Mode::PostgresStandby {
            let tools =
                std::env::var_os("CELLAR_TEST_PG17_TOOLS").context("expected PG17 tools")?;
            let standby = root.join("s");
            std::fs::create_dir_all(&standby)?;
            let options = cellar_pglite::standby::StandbyOptions {
                directory: standby,
                tools: tools.into(),
            };
            options.check_tools()?;
            Some(options)
        } else {
            None
        };
        apps.qualification = Some((
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/debug/cellar-pglite"),
            options,
            // The standby parent must cover the entire loaded heap.
            // Keep prefill WAL until the explicit backup, then recover
            // from the verified snapshot plus the small post-cut tail.
            cellar_pglite::limits::StorageLimits {
                database_bytes: (pages as u64 * 8192) + (256 << 20),
                wal_bytes: 64 << 20,
                recovery_wal_bytes: if pages < PAGES {
                    512 << 20
                } else if name == "writer" {
                    5 << 30
                } else {
                    1 << 30
                },
                ..Default::default()
            },
        ));
    }
    let (mut config, services) =
        inputs(name, &root.join(name), core, Some(bucket.clone()), 0).await?;
    use_remote_store_lease(&mut config);
    config.shutdown.total_ms = 180000;
    config.shutdown.no_progress_ms = 120000;
    config.actor.core.operation_deadline_ms = Some(3600000);
    config.runtime.handler_budget = Duration::from_secs(3600);
    config.startup.recovery_attempt_timeout = Duration::from_secs(3600);
    config.startup.bootstrap_timeout = Duration::from_secs(4000);
    let node = Node::start(config, services, g, apps).await?;
    ready(&node).await?;
    Ok(node)
}

async fn control(node: &Node, action: &str) -> Result<Value> {
    node.domain
        .run(async {
            let body = serde_json::to_vec(&json!({"engine":"pglite","maintenance":action}))?;
            let owner = node.app.runtime.as_ref().context("missing runtime")?;
            let reply = owner
                .fetch_cell(
                    cellar::engine_api::sql_cell_scope(ID),
                    Some(ID.into()),
                    RuntimeFetch {
                        url: "http://cell/".into(),
                        method: "POST".into(),
                        body: body.into(),
                        headers: Vec::new(),
                        request_id: Some(cellar::engine_api::next_request_id()),
                        order: None,
                        parent: None,
                    },
                    None,
                )
                .await?;
            let value: Value = serde_json::from_slice(&reply.body)?;
            ensure!(reply.status == 200, "failed {action}: {value}");
            Ok(value["result"].clone())
        })
        .await?
}

async fn request(client: &reqwest::Client, node: &Node, op: &str) -> Result<String> {
    call(client, node, reqwest::Method::POST, &format!("/{op}")).await
}

/// Only an explicit, pre-execution cell admission refusal is a missed
/// request. An ambiguous write or transport error invalidates the trial.
async fn attempt(client: &reqwest::Client, node: &Node, op: &str) -> Result<Option<String>> {
    let url = format!("http://{}/{op}", node.info().public_address);
    let response = client.post(url).send().await?;
    let status = response.status();
    let refused = status == reqwest::StatusCode::SERVICE_UNAVAILABLE
        && response
            .headers()
            .get("x-cellar-overload")
            .is_some_and(|v| v == "cell");
    let body = response.text().await?;
    if refused && serde_json::from_str::<Value>(&body)? == json!({"error":"cell admission refused"})
    {
        return Ok(None);
    }
    ensure!(
        status == 200,
        "unexpected HTTP response for {op}: {status} {body}"
    );
    Ok(Some(body))
}

async fn close(node: Node) -> Result<u64> {
    // With no other live node a handoff has no possible adopter. Seal
    // the log, join the owner, and respect its lease before takeover.
    let result = node.shutdown(ShutdownMode::Preserve).await?;
    let NodeOutcome::Stopped(r) = result else {
        anyhow::bail!("unexpected shutdown {result:?}")
    };
    ensure!(
        r.ingress_drained
            && r.application_work_drained
            && r.pending_application_events == 0
            && r.cells_drained
            && r.log_quiesced
            && r.local_durability_closed
            && r.pending_dispatches == 0
            && !r.drain_timed_out
            && !r.deadline_elapsed,
        "incomplete drain {r:?}"
    );
    r.node_lease_expires_ms.context("missing lease expiry")
}

#[derive(Default)]
struct Witness {
    applied: Vec<usize>,
    refused: Vec<usize>,
}

impl Witness {
    async fn verify(&self, client: &reqwest::Client, node: &Node) -> Result<()> {
        for (tick, keys) in [(0, &self.refused), (1, &self.applied)] {
            for chunk in keys.chunks(100) {
                let keys = chunk
                    .iter()
                    .map(usize::to_string)
                    .collect::<Vec<_>>()
                    .join(",");
                // The first read can activate a cold owner. Measure the
                // verification retry budget from the first refusal, separately
                // from activation. Timed traffic never enters this loop.
                let op = format!("check-{tick}-{keys}");
                let mut first_refusal = None;
                let result = loop {
                    if let Some(body) = attempt(client, node, &op).await? {
                        break body;
                    }
                    let since = first_refusal.get_or_insert_with(Instant::now);
                    ensure!(
                        since.elapsed() < Duration::from_secs(30),
                        "verification read refused for 30 seconds"
                    );
                    tokio::time::sleep(Duration::from_millis(50)).await;
                };
                ensure!(
                    result.parse::<usize>()? == chunk.len(),
                    "expected tick={tick} for {} rows, found {result}",
                    chunk.len()
                );
            }
        }
        Ok(())
    }
}

fn summary(times: &mut [u64]) -> Value {
    if times.is_empty() {
        return Value::Null;
    }
    times.sort_unstable();
    let p = |q: usize| times[(times.len() * q).div_ceil(1000) - 1];
    json!({"n":times.len(),"p50_us":p(500),"p95_us":p(950),"p99_us":p(990),"p999_us":p(999),"max_us":p(1000),"at_least_100_ms":times.iter().filter(|&&us|us>=100_000).count()})
}

struct Trial {
    pages: usize,
    pg: bool,
    slots: usize,
    offset: usize,
    mixed: bool,
}

impl Trial {
    async fn run(&self, client: &reqwest::Client, node: &Node) -> Result<Witness> {
        let Self {
            slots,
            pg,
            offset,
            mixed,
            pages,
        } = *self;
        let writes = pages / 100;
        let ratio = if mixed { 5 } else { 1 };
        let mut changed = Vec::new();
        let mut read = Vec::new();
        let mut errors = Vec::new();
        let mut attempts = Vec::new();
        let mut witness = Witness::default();
        let mut checkpoints = Vec::new();
        let start = Instant::now();
        for pass in 0..4 {
            let begin = (pass * writes / 4) * ratio;
            let end = ((pass + 1) * writes / 4) * ratio;
            let tasks = stream::iter(begin..end)
                .map(|i| async move {
                    let write = i % ratio == 0;
                    let page = if write {
                        99 - offset + 100 * ((i / ratio * 7919) % writes)
                    } else {
                        (i * 104729) % pages
                    };
                    let key = if pg { page } else { 2 * page + 1 };
                    let op = if write { "write" } else { "read" };
                    let before = Instant::now();
                    let response = attempt(client, node, &format!("{op}-{key}")).await;
                    (write, key, before.elapsed().as_micros() as u64, response)
                })
                .buffer_unordered(slots)
                .collect::<Vec<_>>();
            let checkpoint = async {
                if pg && mixed {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    let before = Instant::now();
                    control(node, "checkpoint").await?;
                    checkpoints.push(before.elapsed().as_micros() as u64);
                }
                anyhow::Ok(())
            };
            let (samples, checked) = futures_util::future::join(tasks, checkpoint).await;
            checked?;
            for (write, key, us, result) in samples {
                attempts.push(us);
                match result? {
                    Some(result) => {
                        ensure!(result == key.to_string(), "wrong key returned");
                        if write {
                            changed.push(us);
                            witness.applied.push(key);
                        } else {
                            read.push(us);
                        }
                    }
                    None => {
                        errors.push(us);
                        if write {
                            witness.refused.push(key);
                        }
                    }
                }
            }
        }
        let seconds = start.elapsed().as_secs_f64();
        let status = if pg {
            control(node, "status").await?
        } else {
            Value::Null
        };
        eprintln!(
            "MEASURE {}",
            json!({
                "engine":if pg {"pglite"}else{"sqlite-ltx"},"pages":pages,
                "slots":slots,"mixed":mixed,"attempted_writes":writes,"attempted_reads":writes*(ratio-1),
                "seconds":seconds,"ack_writes_s":changed.len() as f64/seconds,"ack_requests_s":(changed.len()+read.len()) as f64/seconds,
                "write_errors":witness.refused.len(),"errors":errors.len(),"writes":summary(&mut changed),"reads":summary(&mut read),
                "attempts":summary(&mut attempts),"failed_requests":summary(&mut errors),"checkpoints_us":checkpoints,"status":status
            })
        );
        ensure!(!changed.is_empty(), "no acknowledged writes");
        Ok(witness)
    }
}

fn sqlite_size(dir: &Path) -> Result<u64> {
    let mut size = 0;
    for f in std::fs::read_dir(dir)? {
        let f = f?;
        if f.file_type()?.is_dir() {
            size = size.max(sqlite_size(&f.path())?);
        } else if f.file_type()?.is_file() && f.file_name() == "db.sqlite" {
            // Include committed pages that are still in the SQLite WAL.
            let db = rusqlite::Connection::open_with_flags(
                f.path(),
                rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
            )?;
            let pages: u64 = db.pragma_query_value(None, "page_count", |row| row.get(0))?;
            let bytes: u64 = db.pragma_query_value(None, "page_size", |row| row.get(0))?;
            size = size.max(pages * bytes);
        }
    }
    Ok(size)
}

async fn compare(mode: Mode, pages: usize) -> Result<()> {
    let pg = mode != Mode::SqliteLtx;
    let standby = mode == Mode::PostgresStandby;
    eprintln!("RUN {mode:?} pages={pages}");
    let _ = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_env_filter("warn,cellar::postgres::supervision=debug")
        .with_test_writer()
        .try_init();
    let scratch = std::env::var_os("CELLAR_TEST_PG17_SCRATCH").context("missing scratch")?;
    let root = tempfile::Builder::new().prefix("w").tempdir_in(&scratch)?;
    let core = Executor::new("write-comparison")?;
    let bucket = Bucket::open_dev(&root.path().join("bucket.sqlite"))?;
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(3650))
        .build()?;
    let node = boot(root.path(), &core, &bucket, "writer", mode, pages).await?;
    ensure!(request(&client, &node, "init").await? == "ok");
    let rows = if pg { pages } else { pages * 2 };
    let started = Instant::now();
    for i in (0..rows).step_by(LOAD) {
        ensure!(
            request(&client, &node, &format!("load-{i}"))
                .await
                .with_context(|| format!("loading rows from {i}"))?
                == "ok"
        );
        if (i + LOAD) % (64 * LOAD) == 0 {
            eprintln!("LOADED {} of {rows} in {:?}", i + LOAD, started.elapsed());
        }
    }
    let size = request(&client, &node, "size").await?.parse::<usize>()?;
    ensure!(
        size == rows,
        "unexpected size or row count {size} vs {rows}"
    );
    let mut baseline_ticket = 0;
    if pg {
        eprintln!("SOURCE pg_heap_bytes={}", size * 8192);
        let status = control(&node, "snapshot").await?;
        ensure!(
            status["snapshots"] == 1
                && status["incremental_snapshots"] == 0
                && status["restarts"] == 0,
            "expected one full backup of the loaded database {status}"
        );
        baseline_ticket = status["archive_ticket"]
            .as_u64()
            .context("missing initial ticket")?;
        eprintln!("BASELINE {status}");
    } else {
        let bytes = sqlite_size(&node.info().data_dir)?;
        eprintln!("SOURCE sqlite_page_bytes={bytes}");
        ensure!(
            bytes >= pages as u64 * 8192,
            "SQLite did not reach requested size"
        );
    }
    let mut expected = Witness::default();
    for i in 0..64 {
        let key = if pg { i } else { i * 2 + 1 };
        ensure!(request(&client, &node, &format!("write-{key}")).await? == key.to_string());
        expected.applied.push(key);
    }
    for (offset, (slots, mixed)) in [
        (4, false),
        (4, true),
        (1, false),
        (8, false),
        (16, false),
        (32, false),
    ]
    .into_iter()
    .enumerate()
    {
        let trial = Trial {
            pages,
            pg,
            slots,
            offset,
            mixed,
        };
        let mut witness = trial.run(&client, &node).await?;
        witness.verify(&client, &node).await?;
        expected.applied.append(&mut witness.applied);
        expected.refused.append(&mut witness.refused);
        if standby && mixed {
            let status = control(&node, "snapshot").await?;
            ensure!(
                status["incremental_snapshots"] == 1 && status["restarts"] == 0,
                "missing incremental or restarted: {status}"
            );
            eprintln!("DELTA {status}");
        }
    }
    // One ticket per successful update, including warmup. A lost reply
    // cannot be hidden by counting an unverified mutation as a refusal.
    let confirmed = baseline_ticket + expected.applied.len() as u64;
    if pg {
        let status = control(&node, "status").await?;
        ensure!(
            status["archive_ticket"] == confirmed && status["restarts"] == 0,
            "live owner ticket mismatch or restart: {status}"
        );
    }
    let expires = close(node).await?;
    // Discard both local copies inside our temporary directory. A new
    // owner must reconstruct every observed write from the bucket alone.
    std::fs::remove_dir_all(root.path().join("writer"))?;
    if standby {
        std::fs::remove_dir_all(root.path().join("s"))?;
    }
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)?
        .as_millis() as u64;
    tokio::time::sleep(Duration::from_millis(expires.saturating_sub(now) + 50)).await;
    let start = Instant::now();
    let next = boot(root.path(), &core, &bucket, "recovered", mode, pages).await?;
    expected.verify(&client, &next).await?;
    if pg {
        let status = control(&next, "status").await?;
        ensure!(
            status["archive_ticket"] == confirmed && status["restarts"] == 0,
            "restored owner ticket mismatch or restart: {status}"
        );
        eprintln!("VERIFIED archive_ticket={confirmed} baseline_ticket={baseline_ticket}");
    }
    close(next).await?;
    eprintln!(
        "RECOVERED pg={pg} acknowledged={} unsuccessful={} verification_s={}",
        expected.applied.len(),
        expected.refused.len(),
        start.elapsed().as_secs_f64()
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires native helper and matching PG17 tools"]
async fn compare_smoke() -> Result<()> {
    compare(Mode::PostgresStandby, 4096).await?;
    compare(Mode::Postgres, 4096).await?;
    compare(Mode::SqliteLtx, 4096).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires native helper, matching PG17 tools and 120 GiB free scratch"]
async fn pglite_ten_gib_http() -> Result<()> {
    compare(Mode::PostgresStandby, PAGES).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires native helper and 50 GiB free scratch"]
async fn pglite_archive_ten_gib_http() -> Result<()> {
    compare(Mode::Postgres, PAGES).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires 40 GiB free scratch"]
async fn sqlite_ten_gib_http() -> Result<()> {
    compare(Mode::SqliteLtx, PAGES).await
}
