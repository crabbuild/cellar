// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Run with the native helper and pinned PostgreSQL tools. Use a disk-backed
//! conditional bucket so test memory does not grow with the database.

use super::*;
use cellar::asyncrt::{mono_us, sleep};
use cellar_pglite::{standby::StandbyOptions, Query, ResultSet, Statement};
use futures_util::{stream, StreamExt, TryStreamExt};

const PAGES: usize = 1_310_720;
const CHUNK: usize = 16_384;

// Bound the initial load separately from the read-back window. A 1,024-row
// insert normally produces one WAL object, even on the disk-backed store.
const LOAD_PAGES: usize = 1_024;

#[derive(Default)]
struct Samples {
    reads: Vec<u64>,
    writes: Vec<u64>,
    retries: u64,
}

impl Samples {
    fn summarize(times: &mut [u64]) -> Value {
        times.sort_unstable();
        let percentile = |q: usize| times[(q * times.len()).div_ceil(1000) - 1];
        json!({
            "requests":times.len(), "p50_us":percentile(500),
            "p99_us":percentile(990), "p999_us":percentile(999),
            "max_us":percentile(1000), "at_least_100_ms":times.iter().filter(|&&v|v>=100_000).count(),
        })
    }
}

struct Database<'a> {
    owner: &'a RuntimeManager,
    cell: &'a str,
    epoch: u64,
}

impl Database<'_> {
    async fn query(&self, sql: String, read_only: bool) -> Result<(ResultSet, u64)> {
        let body = serde_json::to_string(&[serde_json::to_string(&Query {
            read_only,
            statements: vec![Statement::new(sql)],
        })?])?;
        let mut retries = 0;
        let started = mono_us();
        let outcome = loop {
            let answer = self
                .owner
                .rpc(
                    self.cell.to_owned(),
                    Some(IDENTITY.into()),
                    "__sqlPostgres".into(),
                    RpcData::Json(body.clone()),
                    None,
                )
                .await;
            match answer {
                Err(error)
                    if error.is::<cellar::engine_api::CellOverloaded>()
                        && mono_us().saturating_sub(started) < 600_000_000 =>
                {
                    retries += 1;
                    sleep(Duration::from_millis(5)).await;
                }
                answer => break answer?,
            }
        };
        let value = decode_rpc_result(&outcome.data)?.to_json()?;
        let mut rows: Vec<ResultSet> = serde_json::from_str(
            value
                .as_str()
                .ok_or_else(|| anyhow!("missing query result"))?,
        )?;
        assert_eq!(rows.len(), 1);
        let ticket = outcome
            .write_position
            .or(outcome.observed_position)
            .ok_or_else(|| anyhow!("query lacks durability dependency"))?;
        assert_eq!(outcome.write_position.is_none(), read_only);
        assert!(
            self.owner
                .await_durable(self.cell, self.epoch, ticket)
                .await?
                .0
                >= ticket
        );
        Ok((rows.remove(0), retries))
    }

    async fn load(&self, pages: usize) -> Result<()> {
        self.query("CREATE TABLE items (id int, tick int, payload text) WITH (fillfactor=60, toast_tuple_target=4000)".into(),false).await?;
        for start in (0..pages).step_by(LOAD_PAGES) {
            let last = start + LOAD_PAGES - 1;
            let sql = format!(
                "INSERT INTO items SELECT i,0,repeat(md5(i::text),94) FROM generate_series({start},{last}) i"
            );
            let (result, _) = self.query(sql, false).await.map_err(|error| {
                error.context(format!("loading heap pages {start} through {last}"))
            })?;
            assert_eq!(result.affected, LOAD_PAGES as u64);
            if (last + 1).is_multiple_of(8 * CHUNK) {
                eprintln!("loaded {} heap pages", last + 1);
            }
        }
        let (size, _) = self
            .query("SELECT pg_relation_size('items')".into(), true)
            .await?;
        assert_eq!(size.rows, vec![vec![Pg::Int64((pages * 8192) as i64)]]);
        Ok(())
    }

    async fn point(&self, pages: usize, i: usize) -> Result<(bool, u64, u64)> {
        let write = i.is_multiple_of(5);
        let block = if write {
            99 + 100 * ((i / 5 * 7919) % (pages / 100))
        } else {
            let offset = (i * 104729) % pages;
            if offset % 100 == 99 {
                offset - 1
            } else {
                offset
            }
        };
        let sql = if write {
            format!("UPDATE items SET tick=tick+1,payload=left(payload,256) WHERE ctid='({block},1)' RETURNING id")
        } else {
            format!("SELECT id FROM items WHERE ctid='({block},1)'")
        };
        let start = mono_us();
        let (result, retries) = self.query(sql, !write).await?;
        let elapsed = mono_us() - start;
        assert_eq!(result.rows, vec![vec![Pg::Int32(block as i32)]]);
        Ok((write, elapsed, retries))
    }

    async fn exercise(&self, pages: usize) -> Result<()> {
        let changed = pages / 100;
        let mut samples = Samples::default();
        let metrics = maintenance(self.owner, "snapshot").await?;
        let snapshots = metrics["snapshots"].as_u64().unwrap();
        let deltas = metrics["incremental_snapshots"].as_u64().unwrap();
        assert_eq!(
            (snapshots, deltas),
            (1, 0),
            "expected a full parent at final heap size"
        );
        let started = mono_us();
        for pass in 0..4 {
            let first = pass * changed / 4;
            let end = (pass + 1) * changed / 4;
            let mut requests = stream::iter(first * 5..end * 5)
                .map(|i| self.point(pages, i))
                .buffer_unordered(4);
            let execute = async {
                while let Some((write, elapsed, retries)) = requests.try_next().await? {
                    if write {
                        samples.writes.push(elapsed);
                    } else {
                        samples.reads.push(elapsed);
                    }
                    samples.retries += retries;
                }
                anyhow::Ok(())
            };
            let checkpoint = async {
                // Keep all four client slots live across the maintenance
                // request. Timings include any pre-admission retries.
                sleep(Duration::from_millis(5)).await;
                let before = mono_us();
                let status = maintenance(self.owner, "checkpoint").await?;
                eprintln!("checkpoint_us={} status={status}", mono_us() - before);
                anyhow::Ok(())
            };
            futures_util::try_join!(execute, checkpoint)?;
        }
        let elapsed = mono_us() - started;
        let before = mono_us();
        // Submit a write while staging the replacement and another
        // after publication. Recovery must include both exactly once.
        let overlap = async {
            sleep(Duration::from_millis(5)).await;
            let write_started = mono_us();
            let (row, _) = self
                .query(
                    "UPDATE items SET tick=66 WHERE ctid='(1,1)' RETURNING id".into(),
                    false,
                )
                .await?;
            assert_eq!(row.rows, vec![vec![Pg::Int32(1)]]);
            anyhow::Ok(mono_us() - write_started)
        };
        let snapshot = async {
            let status = maintenance(self.owner, "snapshot").await?;
            anyhow::Ok((status, mono_us() - before))
        };
        let ((status, incremental_us), overlap_write_us) =
            futures_util::try_join!(snapshot, overlap)?;
        eprintln!(
            "{}",
            json!({
                "pages":pages,"changed":changed,"elapsed_us":elapsed,
                "queries_per_second":(changed*5) as f64 * 1e6/elapsed as f64,
                "reads":Samples::summarize(&mut samples.reads),
                "writes":Samples::summarize(&mut samples.writes),
                "admission_retries":samples.retries,"incremental_us":incremental_us,
                "overlap_write_us":overlap_write_us,"status":status,
            })
        );
        assert_eq!(status["snapshots"], snapshots + 1);
        assert_eq!(status["incremental_snapshots"], deltas + 1);
        let deadline = mono_us() + 30_000_000;
        loop {
            let progress = maintenance(self.owner, "status").await?;
            if progress["standby_lag_bytes"] == 0 {
                break;
            }
            anyhow::ensure!(
                mono_us() < deadline,
                "standby lagged after snapshot: {progress}"
            );
            sleep(Duration::from_millis(100)).await;
        }
        assert_eq!(status["restarts"], 0);
        // Keep one additional committed group beyond the incremental.
        let (tail, _) = self
            .query(
                "UPDATE items SET tick=77 WHERE ctid='(0,1)' RETURNING id".into(),
                false,
            )
            .await?;
        assert_eq!(tail.rows, vec![vec![Pg::Int32(0)]]);
        Ok(())
    }

    async fn verify(&self, pages: usize) -> Result<()> {
        for start in (0..pages).step_by(CHUNK) {
            let end = start + CHUNK;
            let (row,_) = self.query(format!("SELECT count(*), count(*) FILTER (WHERE
                tick <> CASE WHEN id=0 THEN 77 WHEN id=1 THEN 66 ELSE (id%100=99)::int END
                OR id <> (ctid::text::point)[0]::int
                OR payload <> left(repeat(md5(id::text),94),CASE WHEN id%100=99 THEN 256 ELSE 3008 END))
                FROM items WHERE ctid >= '({start},0)' AND ctid < '({end},0)'"),true).await?;
            assert_eq!(
                row.rows,
                vec![vec![Pg::Int64(CHUNK as i64), Pg::Int64(0)]],
                "first block {start}"
            );
        }
        Ok(())
    }
}

// A torn streaming message can cause the receiver to disconnect and
// retry successfully. Checking only the final SQL rows would miss that.
async fn check_receiver(root: &Path) -> Result<()> {
    let root = root.to_owned();
    let fs = cellar::asyncrt::fs();
    cellar::asyncrt::blocking(move || {
        let entries = fs.read_dir(&root)?;
        let [worker] = entries.as_slice() else {
            anyhow::bail!("expected one live standby in the private test directory");
        };
        let log = fs.read(&worker.path.join("standby.log"))?;
        let log = String::from_utf8_lossy(&log);
        anyhow::ensure!(
            log.contains("started streaming WAL")
                && !log.contains("incorrect resource manager data checksum")
                && !log.contains("invalid magic number"),
            "standby did not receive a clean physical WAL stream"
        );
        anyhow::Ok(())
    })
    .await?
}

async fn qualify(pages: usize) -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("cellar::postgres=info")
        .with_test_writer()
        .try_init();
    let scratch =
        std::env::var_os("CELLAR_TEST_PG17_SCRATCH").ok_or_else(|| anyhow!("missing scratch"))?;
    let standby = tempfile::Builder::new().prefix("q").tempdir_in(&scratch)?;
    let options = StandbyOptions {
        directory: standby.path().to_owned(),
        tools: std::env::var_os("CELLAR_TEST_PG17_TOOLS")
            .ok_or_else(|| anyhow!("missing tools"))?
            .into(),
    };
    options.check_tools()?;
    let database_bytes = if pages == CHUNK {
        SMALL_STANDBY_DATABASE_BYTES
    } else {
        cellar_pglite::limits::StorageLimits::default().database_bytes
    };
    let archive = tempfile::tempdir_in(&scratch)?;
    let cell = cellar::engine_api::sql_cell_scope(IDENTITY);
    for epoch in 1..=2 {
        let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let run = domain
            .run(async {
                let disk = tempfile::tempdir_in(&scratch)?;
                let bucket =
                    cellar::bucket::Bucket::open_dev(&archive.path().join("objects.sqlite"))?;
                let owner = configured_runtime(
                    disk.path(),
                    bucket.raft_store(),
                    deployment(),
                    epoch,
                    Some((options.clone(), database_bytes)),
                    false,
                )?;
                let started = mono_us();
                let restored = owner
                    .restore_cell(
                        &cell,
                        &cellar_logic::RestoreSpec {
                            epoch,
                            fresh: epoch == 1,
                            took_over: epoch == 2,
                            resume_local: false,
                            prior: None,
                        },
                    )
                    .await?;
                assert_eq!(restored.restored, epoch == 2);
                owner
                    .start_cell(cell.clone(), epoch, !restored.restored)
                    .await?;
                owner.publish_cell(&cell, epoch)?;
                let db = Database {
                    owner: &owner,
                    cell: &cell,
                    epoch,
                };
                if epoch == 1 {
                    db.load(pages).await?;
                    db.exercise(pages).await?;
                } else {
                    eprintln!("cold_activation_us={}", mono_us() - started);
                    db.verify(pages).await?;
                }
                check_receiver(standby.path()).await?;
                owner
                    .prepare_clean_reload(&[cellar_logic::PresenceCell {
                        id: cell.clone(),
                        epoch,
                    }])
                    .await?;
                drop(owner);
                disk.close()?;
                anyhow::Ok(())
            })
            .await;
        domain.shutdown().await;
        run??;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires CELLAR_TEST_PG17_TOOLS and CELLAR_TEST_PG17_SCRATCH"]
async fn postgres_disk_qualification_smoke() -> Result<()> {
    qualify(CHUNK).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires PostgreSQL 17.5 tools and a dedicated large scratch volume"]
async fn postgres_ten_gib_one_percent() -> Result<()> {
    qualify(PAGES).await
}

/// Preserve one execution domain so the two cold read-only activations
/// share the bounded, tenant-scoped cache but no open relation descriptors.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_lazy_faults_then_materializes_before_writing() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let run = domain.run(async {
        let dir = tempfile::tempdir()?;
        let cell = cellar::engine_api::sql_cell_scope(IDENTITY);
        let owner = configured_runtime(dir.path(),Arc::new(InMemory::new()),deployment(),1,None,true)?;
        for epoch in 1..=4 {
            let restored = owner.restore_cell(&cell,&cellar_logic::RestoreSpec{
                epoch,fresh:epoch==1,took_over:epoch>1,resume_local:false,prior:None
            }).await?;
            owner.start_cell(cell.clone(),epoch,!restored.restored).await?;
            owner.publish_cell(&cell,epoch)?;
            let db=Database{owner:&owner,cell:&cell,epoch};
            if epoch==1 {
                db.query("CREATE TABLE cold (id int PRIMARY KEY, payload text)".into(),false).await?;
                db.query("INSERT INTO cold SELECT i,repeat('x',1000) FROM generate_series(1,24000) i".into(),false).await?;
                maintenance(&owner,"snapshot").await?;
            } else {
                let before = maintenance(&owner,"status").await?;
                assert!(before["deferred_at_open"].as_u64().unwrap()>=4);
                let (row,_) = db.query("SELECT id,length(payload) FROM cold WHERE id=12000".into(),true).await?;
                assert_eq!(row.rows,vec![vec![Pg::Int32(12000),Pg::Int32(if epoch==4 {2}else{1000})]]);
                let after=maintenance(&owner,"status").await?;
                if epoch==2 {
                    assert!(after["fetched_chunks"].as_u64().unwrap()>0);
                    assert!(after["fetched_chunks"].as_u64().unwrap()<before["deferred_at_open"].as_u64().unwrap());
                }
                if epoch==3 {
                    assert!(after["cache_hits"].as_u64().unwrap()>0);
                    db.query("UPDATE cold SET payload='ok' WHERE id=12000".into(),false).await?;
                    let status=maintenance(&owner,"status").await?;
                    assert_eq!(status["archive_ticket"],3);
                    assert_eq!(status["restarts"],0);
                }
            }
            owner.prepare_clean_reload(&[cellar_logic::PresenceCell{id:cell.clone(),epoch}]).await?;
        }
        anyhow::Ok(())
    }).await;
    domain.shutdown().await;
    run??;
    Ok(())
}
