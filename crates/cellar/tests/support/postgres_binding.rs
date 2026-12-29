// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Exercise the real native helper and Cellar storage adapter with no
//! persistent local files shared by the two runtimes.

use super::*;
use cellar::{
    ltx_replication::Replication,
    sdk::{
        sql::{postgres::Value as Pg, Engine},
        ExecutionDomain, ReplicaStorage,
    },
};
use object_store::{memory::InMemory, ObjectStore};
use std::path::Path;

const REQUESTS: u64 = 500;

fn deployment() -> DeploymentGraph {
    let mut graph = graph();
    graph.primary.native = Some(cellar::protocol::NativeDeployment {
        host_protocol: 1,
        application_version: "test".into(),
        artifacts: vec![],
        python: vec![],
        node: vec![],
        pglite_databases: vec![IDENTITY.into()],
    });
    graph
        .primary
        .options
        .sql_bindings
        .push(("LEGACY".into(), "other".into()));
    graph
}

fn runtime(
    directory: &Path,
    store: Arc<dyn ObjectStore>,
    graph: DeploymentGraph,
    epoch: u64,
) -> Result<RuntimeManager> {
    configured_runtime(directory, store, graph, epoch, None, false)
}

fn configured_runtime(
    directory: &Path,
    store: Arc<dyn ObjectStore>,
    graph: DeploymentGraph,
    epoch: u64,
    standby: Option<cellar_pglite::standby::StandbyOptions>,
    lazy: bool,
) -> Result<RuntimeManager> {
    let app =
        Registry::new(move |ctx, _| Box::pin(binding(ctx, epoch))).cell("Caller", |_, _| {
            Err(anyhow!(
                "PostgreSQL binding must go directly to the SQL owner"
            ))
        })?;
    let helper = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/debug/cellar-pglite");
    let generation = Generation::build_native(
        epoch,
        graph,
        GenerationOptions {
            node: "test".into(),
            region: "test".into(),
        },
        std::collections::HashMap::from([(
            "native-sql".into(),
            Arc::new(app) as Arc<dyn cellar::application::Application>,
        )]),
    )?
    .with_pglite_helper(helper)?
    .with_pglite_lazy_restore(lazy);
    use cellar_pglite::limits::StorageLimits;
    let generation = match standby {
        // Load the entire heap before taking the benchmark parent. A
        // mid-load base would measure an incremental against a smaller DB.
        Some(options) => generation
            .with_pglite_standby(options)?
            .with_pglite_limits(StorageLimits {
                recovery_wal_bytes: 6 << 30,
                ..StorageLimits::default()
            })?,
        // Small hosts should not reserve space for the large qualification.
        None => generation.with_pglite_limits(StorageLimits {
            database_bytes: 128 << 20,
            wal_bytes: 64 << 20,
            recovery_wal_bytes: 256 << 20,
            ..StorageLimits::default()
        })?,
    };
    let storage = ReplicaStorage::new(store, Default::default())?;
    let replication = Replication::start(directory, storage, Default::default())?;
    RuntimeManager::start(
        generation,
        RuntimeOptions {
            data_dir: directory.to_owned(),
            replication: Some(replication),
            wake: None,
            alarm_observer: Arc::new(|_, _| {}),
            node: "test".into(),
            region: "test".into(),
            bucket: None,
        },
    )
}

async fn binding(ctx: Context, epoch: u64) -> Result<Output> {
    let legacy = ctx.sql("LEGACY")?;
    assert_eq!(legacy.engine(), Engine::Sqlite);
    assert!(legacy.postgres().is_err());
    let db = ctx.sql("DB")?;
    assert_eq!(db.engine(), Engine::Pglite);
    assert!(db.exec(&ctx, "SELECT 1").await.is_err());
    let pg = db.postgres()?;
    if epoch == 1 {
        let result = pg
            .prepare("INSERT INTO things VALUES ($1,$2) RETURNING id")
            .bind([Pg::Int64(i64::MAX), Pg::Bytes(vec![0, 128, 255])])
            .all(&ctx)
            .await?;
        assert_eq!(result.affected, 1);
        assert_eq!(result.rows, vec![vec![Pg::Int64(i64::MAX)]]);
        let insert = pg.prepare("INSERT INTO things VALUES(1,NULL)");
        assert!(pg.batch(&ctx, &[insert.clone(), insert]).await.is_err());
    }
    let rows = pg
        .prepare_read_only("SELECT id,data FROM things")
        .all(&ctx)
        .await?;
    assert_eq!(
        rows.rows,
        vec![vec![Pg::Int64(i64::MAX), Pg::Bytes(vec![0, 128, 255])]]
    );
    let count = pg
        .prepare_read_only("SELECT n FROM counter")
        .first(&ctx)
        .await?;
    assert_eq!(count, Some(vec![Pg::Int64((REQUESTS / 5) as i64)]));
    Ok(response("verified"))
}

/// Check proof coverage for concurrent reads and writes. Retry only
/// definitive pre-execution rejections.
async fn exercise_owner(owner: &RuntimeManager, cell: &str) -> Result<()> {
    use cellar_pglite::{Query, Statement};
    use futures_util::{stream, StreamExt, TryStreamExt};

    stream::iter(0..REQUESTS)
        .map(|i| async move {
            let read_only = i % 5 != 0;
            let sql = if read_only {
                "SELECT n FROM counter"
            } else {
                "UPDATE counter SET n=n+1 RETURNING n"
            };
            let query = Query {
                statements: vec![Statement::new(sql)],
                read_only,
            };
            let body = serde_json::to_string(&[serde_json::to_string(&query)?])?;
            let start = cellar::asyncrt::mono_us();
            let outcome = loop {
                let reply = owner
                    .rpc(
                        cell.into(),
                        Some(IDENTITY.into()),
                        "__sqlPostgres".into(),
                        RpcData::Json(body.clone()),
                        None,
                    )
                    .await;
                match reply {
                    Err(e)
                        if e.is::<cellar::engine_api::CellOverloaded>()
                            && cellar::asyncrt::mono_us().saturating_sub(start) < 2_000_000 =>
                    {
                        cellar::asyncrt::sleep(Duration::from_millis(2)).await;
                    }
                    result => break result?,
                }
            };
            decode_rpc_result(&outcome.data)?;
            assert_eq!(outcome.write_position.is_none(), read_only);
            let ticket = outcome
                .write_position
                .or(outcome.observed_position)
                .ok_or_else(|| anyhow!("missing dependency on the migration"))?;
            let (covered, proof) = owner.await_durable(cell, 1, ticket).await?;
            assert!(covered >= ticket);
            assert_eq!(proof, cellar_logic::ProofSource::Bucket);
            anyhow::Ok(())
        })
        .buffer_unordered(4)
        .try_collect::<()>()
        .await
}

async fn maintenance(owner: &RuntimeManager, action: &str) -> Result<Value> {
    let reply = operator(
        owner,
        serde_json::to_vec(&json!({
            "engine":"pglite", "maintenance":action
        }))?,
    )
    .await?;
    let body: Value = serde_json::from_slice(&reply.body)?;
    anyhow::ensure!(reply.status == 200, "failed {action}: {body}");
    Ok(body["result"].clone())
}

async fn recover_idle_owner(owner: &RuntimeManager, cell: &str) -> Result<()> {
    let checkpoint = maintenance(owner, "checkpoint").await?;
    assert_eq!(checkpoint["checkpoints"], 1);
    let status = maintenance(owner, "snapshot").await?;
    assert_eq!(status["snapshots"], 1);
    assert_eq!(status["archive_ticket"], 1 + REQUESTS / 5);
    // This query itself is a final archived transaction after the base.
    // The replacement must recover both, without an ownership change.
    let response = operator(
        owner,
        serde_json::to_vec(&json!({
            "engine":"pglite","exec":{"sql":"SELECT pg_backend_pid()"}
        }))?,
    )
    .await?;
    let body: Value = serde_json::from_slice(&response.body)?;
    let pid = body["result"]["results"][0]["rows"][0][0]
        .as_u64()
        .ok_or_else(|| anyhow!("no helper PID in {body}"))?;
    let ticket = response
        .write_position
        .ok_or_else(|| anyhow!("missing ticket"))?;
    owner.await_durable(cell, 1, ticket).await?;
    cellar::asyncrt::blocking(move || -> Result<()> {
        use std::process::Command;
        let pid = pid.to_string();
        let parent = Command::new("ps")
            .args(["-o", "ppid=", "-p", &pid])
            .output()?;
        let actual = std::str::from_utf8(&parent.stdout)?.trim().parse::<u32>()?;
        // This test targets a real operating-system child only.
        #[allow(clippy::disallowed_methods)]
        let expected = std::process::id();
        anyhow::ensure!(actual == expected, "helper is not a child of this test");
        anyhow::ensure!(Command::new("kill")
            .args(["-KILL", &pid])
            .status()?
            .success());
        Ok(())
    })
    .await??;
    let deadline = cellar::asyncrt::mono_ms() + 60_000;
    loop {
        let current = maintenance(owner, "status").await?;
        if current["restarts"] == 1 && current["fenced"] == false {
            assert_eq!(current["archive_ticket"], ticket);
            break;
        }
        anyhow::ensure!(
            cellar::asyncrt::mono_ms() < deadline,
            "helper did not recover: {current}"
        );
        cellar::asyncrt::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(owner.await_durable(cell, 1, ticket).await?.0, ticket);
    Ok(())
}

async fn run_owner(store: Arc<dyn ObjectStore>, epoch: u64) -> Result<()> {
    let disk = tempfile::tempdir()?;
    let owner = runtime(disk.path(), store, deployment(), epoch)?;
    let cell = cellar::engine_api::sql_cell_scope(IDENTITY);
    let restore = owner
        .restore_cell(
            &cell,
            &cellar_logic::RestoreSpec {
                epoch,
                fresh: epoch == 1,
                took_over: epoch != 1,
                resume_local: false,
                prior: None,
            },
        )
        .await?;
    assert_eq!(restore.restored, epoch != 1);
    owner
        .start_cell(cell.clone(), epoch, !restore.restored)
        .await?;
    owner.publish_cell(&cell, epoch)?;
    let legacy = disk.path().join(&cell).join("ltx");
    let fs = cellar::asyncrt::fs();
    let metadata = cellar::asyncrt::blocking(move || fs.metadata(&legacy)).await?;
    assert!(metadata.is_err_and(|error| error.kind() == std::io::ErrorKind::NotFound));
    let old = operator(
        &owner,
        serde_json::to_vec(&json!({"exec":{"sql":"select 1"}}))?,
    )
    .await?;
    assert_eq!(old.status, 400);
    if epoch == 1 {
        let migrate=operator(&owner,serde_json::to_vec(&json!({"engine":"pglite","migrate":{
            "name":"first.sql","sql":"CREATE TABLE things(id bigint PRIMARY KEY,data bytea); CREATE INDEX data_idx ON things(data); CREATE TABLE counter(n bigint); INSERT INTO counter VALUES (0);"
        }}))?).await?;
        assert_eq!(
            migrate.status,
            200,
            "{}",
            String::from_utf8_lossy(&migrate.body)
        );
        assert_eq!(migrate.write_position, Some(1));
        assert_eq!(
            owner.await_durable(&cell, epoch, 1).await?,
            (1, cellar_logic::ProofSource::Bucket)
        );
        assert!(owner.await_durable(&cell, epoch, 2).await.is_err());
        exercise_owner(&owner, &cell).await?;
        recover_idle_owner(&owner, &cell).await?;
    }
    let history = operator(
        &owner,
        serde_json::to_vec(&json!({"engine":"pglite","migrations":{}}))?,
    )
    .await?;
    assert_eq!(
        serde_json::from_slice::<Value>(&history.body)?["result"]["names"],
        json!(["first.sql"])
    );
    let (tx, mut calls) = tokio::sync::mpsc::unbounded_channel();
    cellar::host_channels::set_rpc_call_tx(tx);
    let host = owner.clone();
    let (stop, mut stopped) = tokio::sync::oneshot::channel();
    let router = cellar::asyncrt::spawn(async move {
        while let Some(call) = cellar::asyncrt::select_biased! {
            "shut down the owner route before receiving a new call";
            _=&mut stopped=>None,
            next=calls.recv()=>next,
        } {
            assert_eq!(call.method, "__sqlPostgres");
            let result = host
                .rpc(call.scope.clone(), call.name, call.method, call.args, None)
                .await;
            if let Ok(outcome) = &result {
                if let Some(pos) = outcome.write_position.or(outcome.observed_position) {
                    let (covered, proof) = host.await_durable(&call.scope, epoch, pos).await?;
                    assert!(covered >= pos);
                    assert_eq!(proof, cellar_logic::ProofSource::Bucket);
                }
            }
            let _ = call.reply.send(result.map(|out| out.data));
        }
        anyhow::Ok(())
    });
    let reply = owner
        .fetch_worker("http://worker/".into(), "GET".into(), vec![], vec![])
        .await?;
    assert_eq!(reply.body, b"verified");
    let _ = stop.send(());
    router.await??;
    assert!(owner.await_durable(&cell, epoch + 1, 1).await.is_err());
    owner
        .prepare_clean_reload(&[cellar_logic::PresenceCell {
            id: cell.clone(),
            epoch,
        }])
        .await?;
    assert!(owner.await_durable(&cell, epoch, 1).await.is_err());
    drop(owner);
    disk.close()?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn postgres_survives_cold_takeover_and_refuses_engine_rollback() -> Result<()> {
    let store = Arc::new(InMemory::new());
    for epoch in 1..=2 {
        let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let run = domain.run(run_owner(store.clone(), epoch)).await;
        domain.shutdown().await;
        run??;
    }
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let run = domain
        .run(async {
            let dir = tempfile::tempdir()?;
            let owner = runtime(dir.path(), store, graph(), 3)?;
            let cell = cellar::engine_api::sql_cell_scope(IDENTITY);
            let result = owner
                .restore_cell(
                    &cell,
                    &cellar_logic::RestoreSpec {
                        epoch: 3,
                        fresh: false,
                        took_over: true,
                        resume_local: false,
                        prior: None,
                    },
                )
                .await;
            assert!(result.is_err_and(|e| e.to_string().contains("SQL database engine")));
            anyhow::Ok(())
        })
        .await;
    domain.shutdown().await;
    run??;
    Ok(())
}

/// Run separately with the matching PostgreSQL 17.5 tools installed.
/// Both data roots must be on the qualification volume.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires CELLAR_TEST_PG17_TOOLS and CELLAR_TEST_PG17_SCRATCH"]
async fn postgres_standby_delta_restore_and_subsequent_wal() -> Result<()> {
    let tools =
        std::env::var_os("CELLAR_TEST_PG17_TOOLS").ok_or_else(|| anyhow!("missing tools"))?;
    let directory =
        std::env::var_os("CELLAR_TEST_PG17_SCRATCH").ok_or_else(|| anyhow!("missing scratch"))?;
    let options = cellar_pglite::standby::StandbyOptions {
        tools: tools.into(),
        directory: directory.into(),
    };
    options.check_tools()?;
    let store = Arc::new(InMemory::new());
    let cell = cellar::engine_api::sql_cell_scope(IDENTITY);
    for epoch in 1..=2 {
        let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
        let run = domain.run(async {
            let disk = tempfile::tempdir_in(&options.directory)?;
            let owner = configured_runtime(disk.path(),store.clone(),deployment(),epoch,Some(options.clone()),false)?;
            let recovered = owner.restore_cell(&cell,&cellar_logic::RestoreSpec {
                epoch, fresh:epoch==1, took_over:epoch==2, resume_local:false, prior:None
            }).await?;
            assert_eq!(recovered.restored,epoch==2);
            owner.start_cell(cell.clone(),epoch,!recovered.restored).await?;
            owner.publish_cell(&cell,epoch)?;
            let exec = |sql:&str| {
                let body = serde_json::to_vec(&json!({"engine":"pglite","exec":{"sql":sql}}));
                let owner = &owner;
                async move {
                    let response = operator(owner,body?).await?;
                    let value: Value = serde_json::from_slice(&response.body)?;
                    anyhow::ensure!(response.status==200,"unexpected standby fixture result {value}");
                    anyhow::Ok(value["result"].clone())
                }
            };
            if epoch == 1 {
                exec("CREATE TABLE s (id int PRIMARY KEY, v int, payload text); INSERT INTO s SELECT i,0,repeat('d',1000) FROM generate_series(1,10000) i").await?;
                let full = maintenance(&owner,"snapshot").await?;
                assert_eq!(full["snapshots"],1);
                for round in 1..=2 {
                    exec("UPDATE s SET v=v+1 WHERE id%100=0").await?;
                    let metrics = maintenance(&owner,"snapshot").await?;
                    assert_eq!(metrics["snapshots"],round+1);
                    assert_eq!(metrics["incremental_snapshots"],round);
                    assert_eq!(metrics["restarts"],0);
                    assert_eq!(metrics["standby_lag_bytes"],0);
                }
                exec("INSERT INTO s VALUES (10001,7,'tail')").await?;
            } else {
                let result = exec("SELECT count(*),sum(v),count(*) FILTER(WHERE payload='tail') FROM s").await?;
                assert_eq!(result["results"][0]["rows"],json!([["10001","207","1"]]));
            }
            owner.prepare_clean_reload(&[cellar_logic::PresenceCell {id:cell.clone(),epoch}]).await?;
            drop(owner);
            disk.close()?;
            anyhow::Ok(())
        }).await;
        domain.shutdown().await;
        run??;
    }
    Ok(())
}

#[path = "postgres_qualification.rs"]
mod qualification;
