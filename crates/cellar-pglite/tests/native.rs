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
        "INSERT INTO t VALUES(1) RETURNING 1::numeric",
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
