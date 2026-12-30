// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The ordinary framing test uses a fixed payload. With the helper
//! installed, exercise the same lane with a real physical commit.

use super::*;
use crate::postgres::{physical, Working};
use cellar_pglite::{Command, Outcome, Query, Statement, Value};
use std::path::Path;

async fn backend(helper: &Path, journal: &mut Journal) -> Result<(tempfile::TempDir, Working)> {
    let dir = tempfile::tempdir()?;
    let db = Working::open(
        helper.to_owned(),
        dir.path().to_owned(),
        journal,
        Default::default(),
        None,
        None,
    )
    .await?;
    Ok((dir, db))
}

pub(crate) async fn unarchived_transaction(
    ltx: &crate::ltx_repl::LtxRepl,
    cell: &str,
    epoch: u64,
    helper: Option<&Path>,
) -> Result<crate::ltx_repl::ShipEntry> {
    use cellar_pglite::{archive::Wal, wal::Lsn};
    let (store, prefix) = ltx.retirement_storage();
    let mut journal = Journal::claim(store, &prefix, cell, epoch, true).await?;
    if let Some(helper) = helper {
        let (dir, db) = backend(helper, &mut journal).await?;
        let (db, created) = db
            .command(Command::Script {
                migration: None,
                sql: "CREATE TABLE witness (v int)".into(),
            })
            .await?;
        assert!(matches!(created, Outcome::Applied { .. }), "{created:?}");
        // Archive the schema before the small peer-only transaction.
        let ddl = physical::capture_group(&journal, &db).await?;
        journal.append(ddl).await?;
        let (db, inserted) = db
            .command(Command::Query(Query {
                statements: vec![Statement::new("INSERT INTO witness VALUES (41)")],
                read_only: false,
            }))
            .await?;
        assert!(matches!(inserted, Outcome::Applied { .. }), "{inserted:?}");
        let group = physical::capture_group(&journal, &db).await?;
        assert!(!group.inline.is_empty());
        let entry = journal.record(&group)?.entry()?;
        assert_eq!(entry.txid, 2);
        // Leave no local redo and never publish this commit from the source.
        asyncrt::blocking(move || {
            drop(db);
            dir.close()
        })
        .await??;
        assert_eq!(journal.end().unwrap().ticket, 1);
        return Ok(entry);
    }
    journal.begin_snapshot()?;
    let base = journal.put(vec![1]).await?;
    let start = Lsn(8192);
    journal
        .replace(
            base,
            Position {
                flushed: start,
                ticket: 0,
            },
        )
        .await?;
    let inline = vec![42; 16384];
    journal
        .record(&Group {
            wal: Wal {
                start,
                end: Position {
                    flushed: Lsn(start.0 + inline.len() as u64),
                    ticket: 1,
                },
                pieces: vec![Piece::of(&inline)?],
            },
            inline,
        })?
        .entry()
}

pub(crate) async fn verify_takeover(
    ltx: &crate::ltx_repl::LtxRepl,
    cell: &str,
    epoch: u64,
    helper: Option<&Path>,
) -> Result<()> {
    let (store, prefix) = ltx.retirement_storage();
    let mut journal = Journal::claim(store, &prefix, cell, epoch, false).await?;
    if let Some(helper) = helper {
        assert_eq!(journal.end().unwrap().ticket, 2);
        let (dir, db) = backend(helper, &mut journal).await?;
        let (db, answer) = db
            .command(Command::Query(Query {
                statements: vec![Statement::new("SELECT v FROM witness")],
                read_only: true,
            }))
            .await?;
        let Outcome::Applied { results, position } = answer else {
            anyhow::bail!("failed to read recovered witness: {answer:?}");
        };
        assert_eq!(position.ticket, 2);
        assert_eq!(results[0].rows, vec![vec![Value::Int32(41)]]);
        asyncrt::blocking(move || {
            drop(db);
            dir.close()
        })
        .await??;
        return Ok(());
    }
    let group = journal
        .tail()
        .last()
        .context("missing recovered PostgreSQL transaction")?;
    assert_eq!(group.wal.end.ticket, 1);
    assert_eq!(journal.get(&group.wal.pieces[0]).await?, vec![42; 16384]);
    Ok(())
}
