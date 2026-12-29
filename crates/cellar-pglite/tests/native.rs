// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
#![cfg(feature = "native")]

use anyhow::{bail, ensure, Result};
use cellar_pglite::{process::Session, Command, DataType, Outcome, Query, Statement, Value};
use std::path::Path;

fn binary() -> &'static Path {
    Path::new(env!("CARGO_BIN_EXE_cellar-pglite"))
}

fn query(statements: &[&str], read_only: bool) -> Command {
    Command::Query(Query {
        statements: statements.iter().map(|s| Statement::new(*s)).collect(),
        read_only,
    })
}

#[test]
fn roles_typed_parameters_and_atomic_rollback() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut db = Session::init(binary(), root.path())?;
    let params = vec![
        Value::Int64(i64::MAX),
        Value::Int64(i64::MIN),
        Value::Null(DataType::Bytes),
        Value::Text("a' \u{2603} $2".into()),
        Value::Bytes(vec![1, 0, 255]),
        Value::Float32(-0.125),
        Value::Float64(f64::MAX),
        Value::Int16(-42),
        Value::Int32(50),
        Value::Boolean(true),
    ];
    let statement = Statement {
        sql: "SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10 FROM generate_series(1,4)".into(),
        params: params.clone(),
        first: true,
    };
    let out = db.call(Command::Query(Query {
        statements: vec![statement],
        read_only: true,
    }))?;
    let Outcome::Applied { results, .. } = out else {
        bail!("unexpected response {out:?}")
    };
    assert_eq!(results[0].rows, vec![params]);
    let migration = || Command::Script {
        migration: Some("init".into()),
        sql: "CREATE TABLE t(id bigint PRIMARY KEY); SELECT '☃;'; -- ;".into(),
    };
    let out = db.call(migration())?;
    ensure!(
        matches!(out, Outcome::Applied { .. }),
        "migration failed {out:?}"
    );
    assert!(matches!(db.call(migration())?, Outcome::Refused { .. }));
    for sql in [
        "SET ROLE postgres",
        "COMMIT",
        "COPY t FROM STDIN",
        "SELECT 1; SELECT 2",
        "SELECT set_config('search_path','public',false)",
        "SELECT * FROM cellar_private.boundary",
        "CREATE UNLOGGED TABLE forbidden(n int)",
        "CREATE TEMP TABLE scratch(n int)",
        "INSERT INTO t VALUES(1) RETURNING point(1,2)",
    ] {
        let out = db.call(query(&[sql], false))?;
        ensure!(
            matches!(out, Outcome::Refused { .. }),
            "unexpected success {sql} {out:?}"
        );
    }
    assert!(matches!(
        db.call(query(
            &["WITH a AS (INSERT INTO t VALUES(2) RETURNING id) SELECT * FROM a"],
            true
        ))?,
        Outcome::Refused { .. }
    ));
    assert!(
        matches!(db.call(query(&["INSERT INTO t VALUES(3)","INSERT INTO t VALUES(3)"],false))?,Outcome::Refused{code,..} if code=="23505")
    );
    let Outcome::Applied { results, .. } = db.call(query(&["SELECT count(*) FROM t"], true))?
    else {
        bail!("read failed")
    };
    assert_eq!(results[0].rows, vec![vec![Value::Int64(0)]]);
    assert_eq!(db.position().ticket, 1);
    assert!(matches!(db.call(Command::Migrations)?,Outcome::History(names) if names==["init"]));
    db.call(Command::Shutdown)?;
    Ok(())
}

use cellar_pglite::{
    archive::{self, Base, Inventory, Piece, Redo, Wal},
    wal::Lsn,
    Position,
};
use std::collections::HashMap;

#[derive(Default)]
struct Blobs(HashMap<String, Vec<u8>>);

impl Blobs {
    fn store(&mut self, bytes: Vec<u8>) -> Result<Piece> {
        let p = Piece::of(&bytes)?;
        self.0.insert(p.sha256.clone(), bytes);
        Ok(p)
    }

    fn capture(&mut self, data: &Path, timeline: u32, start: Lsn, end: Position) -> Result<Wal> {
        let mut at = start;
        let mut pieces = Vec::new();
        while at < end.flushed {
            let bytes = archive::read_wal(data, timeline, at, end.flushed)?;
            at.0 += bytes.len() as u64;
            pieces.push(self.store(bytes)?);
        }
        Ok(Wal { start, end, pieces })
    }

    fn backup(&mut self, db: &mut Session, data: &Path) -> Result<Base> {
        let Outcome::BackupStarted { start } = db.call(Command::StartBackup)? else {
            bail!("backup start failed")
        };
        let files = Inventory::scan(data)?;
        let mut reader = files.reader(data)?;
        let mut pieces = Vec::new();
        loop {
            let bytes = reader.read()?;
            if bytes.is_empty() {
                break;
            }
            pieces.push(self.store(bytes)?);
        }
        let Outcome::BackupFinished {
            label,
            stop,
            position,
        } = db.call(Command::FinishBackup)?
        else {
            bail!("backup stop failed")
        };
        let cluster = db.cluster().clone();
        let wal = self.capture(data, cluster.timeline, start.segment_start(), position)?;
        let base = Base {
            cluster,
            files,
            pieces,
            label,
            start,
            stop,
            wal,
        };
        base.validate()?;
        Ok(base)
    }

    fn recover(&self, root: &Path, base: &Base, groups: &[Wal]) -> Result<Session> {
        base.validate()?;
        let data = root.join("data");
        let mut files = base.files.restore(&data)?;
        for p in &base.pieces {
            files.write(p, &self.0[&p.sha256])?;
        }
        files.finish(&data, &base.label)?;
        let mut redo = Redo::new(&data, base)?;
        let mut cut = base.wal.end;
        for p in &base.wal.pieces {
            redo.write(p, &self.0[&p.sha256])?;
        }
        for g in groups {
            g.validate(cut)?;
            for p in &g.pieces {
                redo.write(p, &self.0[&p.sha256])?;
            }
            cut = g.end;
        }
        redo.finish(cut.flushed)?;
        Session::recover(binary(), root, &base.cluster, cut)
    }
}

#[test]
fn physical_recovery_restores_only_the_proven_prefix() -> Result<()> {
    let root = tempfile::tempdir()?;
    let data = root.path().join("data");
    let mut db = Session::init(binary(), root.path())?;
    let mut blobs = Blobs::default();
    let result = db.call(query(
        &[
            "CREATE TABLE t(id bigint PRIMARY KEY)",
            "INSERT INTO t VALUES (1)",
        ],
        false,
    ))?;
    ensure!(
        matches!(result, Outcome::Applied { .. }),
        "create failed {result:?}"
    );
    let base = blobs.backup(&mut db, &data)?;
    let mut cut = base.wal.end;
    let mut groups = Vec::new();
    for id in 2..=4 {
        let insert = format!("INSERT INTO t VALUES ({id})");
        // Cross a real 16 MiB segment boundary in one transaction, with
        // source checkpoints and slot advances on both sides.
        let mut statements = vec![insert.as_str()];
        if id == 3 {
            statements.extend([
                "CREATE TABLE wide(payload text)",
                "INSERT INTO wide SELECT repeat('x',1024) FROM generate_series(1,18000)",
            ]);
        }
        let out = db.call(query(&statements, false))?;
        ensure!(
            matches!(out, Outcome::Applied { .. }),
            "insert failed {out:?}"
        );
        let next = db.position();
        let wal = blobs.capture(&data, base.cluster.timeline, cut.flushed, next)?;
        wal.validate(cut)?;
        if id == 3 {
            assert_ne!(cut.flushed.segment_start(), next.flushed.segment_start());
        }
        groups.push(wal);
        db.call(Command::Advance {
            through: next.flushed,
        })?;
        db.call(Command::Checkpoint)?;
        cut = next;
    }
    let result = db.call(query(&["INSERT INTO t VALUES(5)"], false))?;
    assert!(matches!(result, Outcome::Applied { .. }));
    drop(db); // SIGKILL, without a shutdown checkpoint.
    root.close()?;
    assert!(groups[1].validate(base.wal.end).is_err());
    assert!(groups[0].validate(groups[0].end).is_err());
    let mut damaged = groups[0].clone();
    damaged.pieces.pop();
    assert!(damaged.validate(base.wal.end).is_err());
    let restored = tempfile::tempdir()?;
    let mut db = blobs.recover(restored.path(), &base, &groups)?;
    assert_eq!(db.position().ticket, 4);
    let Outcome::Applied { results, .. } = db.call(query(
        &["SELECT id FROM t ORDER BY id", "SELECT count(*) FROM wide"],
        true,
    ))?
    else {
        bail!("restored query failed")
    };
    assert_eq!(
        results[0].rows,
        (1..=4).map(|n| vec![Value::Int64(n)]).collect::<Vec<_>>()
    );
    assert_eq!(results[1].rows, vec![vec![Value::Int64(18000)]]);
    db.call(Command::Shutdown)?;
    let bad = tempfile::tempdir()?;
    blobs.0.get_mut(&groups[1].pieces[0].sha256).unwrap()[0] ^= 1;
    assert!(blobs.recover(bad.path(), &base, &groups).is_err());
    Ok(())
}

#[test]
fn storage_limits_refuse_writes_before_commit_and_fence_excess_wal() -> Result<()> {
    use cellar_pglite::{limits::StorageLimits, wal::SEGMENT_SIZE};
    for (limits, cause) in [
        (
            StorageLimits {
                database_bytes: 16 * 1024 * 1024,
                ..StorageLimits::default()
            },
            "database quota",
        ),
        (
            StorageLimits {
                wal_bytes: SEGMENT_SIZE,
                ..StorageLimits::default()
            },
            "WAL limit",
        ),
    ] {
        let root = tempfile::tempdir()?;
        let mut db = Session::init_with_limits(binary(), root.path(), limits)?;
        let out = db.call(query(&["CREATE TABLE wide(payload text)"], false))?;
        ensure!(
            matches!(out, Outcome::Applied { .. }),
            "create failed {out:?}"
        );
        let before = db.position();
        let out = db.call(query(
            &["INSERT INTO wide SELECT repeat('x',1024) FROM generate_series(1,20000)"],
            false,
        ))?;
        let Outcome::Refused {
            code,
            message,
            rebuild,
        } = out
        else {
            bail!("expected quota refusal, received {out:?}");
        };
        assert_eq!(code, "53100");
        assert!(message.contains(cause), "{message}");
        assert_eq!(db.position(), before);
        if cause == "WAL limit" {
            assert!(rebuild);
        }
        if rebuild {
            assert!(db.check_alive().is_err());
            assert!(db.call(query(&["SELECT 1"], true)).is_err());
        } else {
            let Outcome::Applied { results, .. } =
                db.call(query(&["SELECT count(*) FROM wide"], true))?
            else {
                bail!("read failed after rollback")
            };
            assert_eq!(results[0].rows, vec![vec![Value::Int64(0)]]);
            db.call(Command::Shutdown)?;
        }
    }
    Ok(())
}

#[test]
fn bounded_buffer_maintenance_keeps_the_commit_boundary() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut db = Session::init(binary(), root.path())?;
    let reply = db.call(query(
        &[
            "CREATE TABLE dirty (n integer, contents text)",
            "INSERT INTO dirty SELECT n, repeat('x',1000) FROM generate_series(1,5000) n",
        ],
        false,
    ))?;
    ensure!(
        matches!(reply, Outcome::Applied { .. }),
        "setup failed {reply:?}"
    );
    let position = db.position();
    let mut total = 0;
    for _ in 0..128 {
        let Outcome::Flushed { pages, remaining } = db.call(Command::FlushBuffers {
            pages: 16,
            budget_us: 1500,
        })?
        else {
            bail!("missing maintenance response")
        };
        ensure!(pages <= 16 && remaining <= 2048);
        total += u32::from(pages);
        if remaining == 0 || pages == 0 {
            break;
        }
    }
    ensure!(total > 0, "no buffers flushed");
    assert_eq!(db.position(), position);
    db.call(Command::Checkpoint)?;
    let Outcome::Applied { results, .. } = db.call(query(&["SELECT count(*) FROM dirty"], true))?
    else {
        bail!("read after checkpoint failed")
    };
    assert_eq!(results[0].rows, vec![vec![Value::Int64(5000)]]);
    db.call(Command::Shutdown)?;
    Ok(())
}

#[test]
fn mixed_postgres_codecs_preserve_scale_nulls_and_binary_values() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut db = Session::init(binary(), root.path())?;
    let params = vec![
        Value::Numeric("-12345678901234567890123.04000".into()),
        Value::Uuid("0dc49806-8106-4a03-838f-a7a84633d227".into()),
        Value::Json(r#"{"a":0.100,"b":[true]}"#.into()),
        Value::Jsonb(r#"{"a": 1}"#.into()),
        Value::Date("2024-02-29".into()),
        Value::Time("01:02:03.456".into()),
        Value::TimeTz("05:06:07+02".into()),
        Value::Timestamp("2025-01-02 03:04:05.000001".into()),
        Value::TimestampTz("2025-01-02 03:04:05+00".into()),
        Value::Interval("1 mon 2 days 01:02:03".into()),
        Value::Inet("2001:db8::1".into()),
        Value::Cidr("192.0.2.0/24".into()),
        Value::Null(DataType::Jsonb),
        Value::Bytes(vec![0, 1, 0, 255]),
        Value::Int64(i64::MIN),
    ];
    let mut statement = Statement::new("SELECT $1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15");
    statement.params = params.clone();
    let result = db.call(Command::Query(Query {
        statements: vec![statement],
        read_only: true,
    }))?;
    let Outcome::Applied { results, .. } = result else {
        bail!("unexpected response {result:?}")
    };
    assert_eq!(results[0].rows, vec![params]);
    let mut invalid = Statement::new("SELECT $1");
    invalid.params = vec![Value::Uuid("invalid".into())];
    let result = db.call(Command::Query(Query {
        statements: vec![invalid],
        read_only: true,
    }))?;
    assert!(matches!(result, Outcome::Refused { code, .. } if code == "22P02"));
    let result = db.call(query(&[
        "CREATE TABLE tally (id integer PRIMARY KEY, total numeric)",
        "MERGE INTO tally t USING (VALUES (1,12.30)) AS v(id,total) ON v.id=t.id WHEN NOT MATCHED THEN INSERT VALUES (v.id,v.total)",
        "CREATE VIEW totals AS SELECT total FROM tally",
        "SELECT total FROM totals",
        "TRUNCATE TABLE tally",
        "DROP VIEW totals",
    ], false))?;
    let Outcome::Applied { results, .. } = result else {
        bail!("unexpected SQL response {result:?}")
    };
    assert_eq!(results[1].affected, 1);
    assert_eq!(results[3].rows, vec![vec![Value::Numeric("12.30".into())]]);
    db.call(Command::Shutdown)?;
    Ok(())
}

#[test]
fn sparse_restore_fetches_verified_chunks_and_fences_a_bad_fault() -> Result<()> {
    use cellar_pglite::paging;
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    let source = tempfile::tempdir()?;
    let mut db = Session::init(binary(), source.path())?;
    let mut blobs = Blobs::default();
    let out = db.call(query(
        &[
            "CREATE TABLE cold (id integer PRIMARY KEY, payload text)",
            "INSERT INTO cold SELECT i, repeat('z',1000) FROM generate_series(1,24000) i",
        ],
        false,
    ))?;
    ensure!(
        matches!(out, Outcome::Applied { .. }),
        "setup failed {out:?}"
    );
    let base = blobs.backup(&mut db, &source.path().join("data"))?;
    db.call(Command::Shutdown)?;
    let plan = paging::plan(&base.files, &base.pieces)?;
    assert!(plan.len() >= 4);
    let blobs = Arc::new(blobs);
    for corrupt in [false, true] {
        let root = tempfile::tempdir()?;
        let data = root.path().join("data");
        let mut files = base.files.restore(&data)?;
        for (i, piece) in base.pieces.iter().enumerate() {
            if let Some(range) = plan.get(&(i as u32)) {
                files.defer(range)?;
            } else {
                files.write(piece, &blobs.0[&piece.sha256])?;
            }
        }
        files.finish(&data, &base.label)?;
        let mut redo = Redo::new(&data, &base)?;
        for piece in &base.wal.pieces {
            redo.write(piece, &blobs.0[&piece.sha256])?;
        }
        redo.finish(base.wal.end.flushed)?;
        #[allow(clippy::disallowed_methods)]
        std::fs::write(root.path().join("lazy.json"), serde_json::to_vec(&plan)?)?;
        let count = Arc::new(AtomicUsize::new(0));
        let requests = count.clone();
        let archive = blobs.clone();
        let allowed = plan.clone();
        let loader = Box::new(move |index| {
            let range = allowed
                .get(&index)
                .ok_or_else(|| anyhow::anyhow!("unlisted fault"))?;
            let mut bytes = archive.0[&range.piece.sha256].clone();
            if corrupt {
                bytes[0] ^= 1;
            }
            requests.fetch_add(1, Ordering::Relaxed);
            Ok(Arc::<[u8]>::from(bytes))
        });
        let opened = Session::recover_paged(
            binary(),
            root.path(),
            &base.cluster,
            base.wal.end,
            Default::default(),
            loader,
        );
        let mut recovered = match opened {
            Err(_) if corrupt && count.load(Ordering::Relaxed) > 0 => continue,
            other => other?,
        };
        assert!(recovered.is_paged());
        assert!(count.load(Ordering::Relaxed) < plan.len());
        let scan = || {
            query(
                &["SELECT count(*), sum(id) FROM cold WHERE length(payload)=1000"],
                true,
            )
        };
        let answer = recovered.call(scan());
        if corrupt {
            assert!(answer.is_err(), "bad chunk entered PostgreSQL: {answer:?}");
            assert!(recovered.check_alive().is_err());
            continue;
        }
        let Outcome::Applied { results, .. } = answer? else {
            bail!("failed cold scan")
        };
        assert_eq!(
            results[0].rows,
            vec![vec![Value::Int64(24000), Value::Int64(288012000)]]
        );
        assert_eq!(count.load(Ordering::Relaxed), plan.len());
        recovered.call(scan())?;
        assert_eq!(count.load(Ordering::Relaxed), plan.len());
        recovered.call(Command::Materialize)?;
        assert!(!recovered.is_paged());
        let out = recovered.call(query(
            &["UPDATE cold SET payload='ok' WHERE id=12500"],
            false,
        ))?;
        assert!(matches!(out, Outcome::Applied { .. }));
        recovered.call(Command::Shutdown)?;
    }
    Ok(())
}

#[test]
fn grouped_queries_have_independent_tickets_refusals_and_limits() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut db = Session::init(binary(), root.path())?;
    assert!(db.call_group(vec![]).is_err());
    assert!(db
        .call_group(vec![Command::Checkpoint, query(&["SELECT 1"], true)])
        .is_err());
    let result = db.call_group(vec![
        query(&["CREATE TABLE ledger(k integer primary key)"], false),
        query(&["INSERT INTO ledger VALUES (1)"], false),
        query(&["INSERT INTO ledger VALUES (1)"], false),
        query(&["SELECT k FROM ledger"], true),
        query(&["INSERT INTO ledger VALUES (2)"], false),
    ])?;
    assert_eq!(result.len(), 5);
    assert!(result[0].timing.full_scan);
    assert!(!result[1].timing.full_scan);
    assert!(result[2].timing.full_scan);
    assert!(matches!(&result[2].result,Outcome::Refused{code,rebuild:false,..} if code=="23505"));
    for (i, expected) in [(0, 1), (1, 2), (3, 2), (4, 3)] {
        let Outcome::Applied { position, results } = &result[i].result else {
            bail!("grouped command failed: {:?}", result[i])
        };
        assert_eq!(position.ticket, expected);
        if i == 3 {
            assert_eq!(results[0].rows, vec![vec![Value::Int32(1)]]);
        }
    }
    assert_eq!(db.position().ticket, 3);
    assert!(matches!(db.call(Command::Shutdown)?, Outcome::Closed));
    Ok(())
}

#[test]
fn incremental_accounting_catches_growth_across_small_writes() -> Result<()> {
    let root = tempfile::tempdir()?;
    let limits = cellar_pglite::limits::StorageLimits {
        database_bytes: 16 << 20,
        ..Default::default()
    };
    let mut db = Session::init_with_limits(binary(), root.path(), limits)?;
    let mut inserted = 0;
    assert!(matches!(
        db.call(query(&["CREATE TABLE bulk(payload text)"], false))?,
        Outcome::Applied { .. }
    ));
    for _ in 0..128 {
        let reply = db.call_group(vec![query(
            &["INSERT INTO bulk SELECT repeat('x',1024) FROM generate_series(1,128)"],
            false,
        )])?;
        match &reply[0].result {
            Outcome::Applied { .. } => {
                inserted += 128;
            }
            Outcome::Refused { code, message, .. } => {
                assert_eq!(code, "53100");
                assert!(message.contains("database quota"));
                assert!(inserted > 0 && inserted * 1024 < limits.database_bytes);
                assert!(reply[0].timing.full_scan);
                return Ok(());
            }
            out => bail!("unexpected result {out:?}"),
        }
    }
    bail!("small inserts crossed database quota")
}
