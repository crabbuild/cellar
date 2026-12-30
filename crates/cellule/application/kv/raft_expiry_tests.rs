// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::application::consensus::native_work;
use crate::storage::{CommandDatabase, CommandInputs, CommandTransaction};

const AT: u64 = 1_000;

fn inputs() -> CommandInputs {
    CommandInputs {
        now_unix_millis: AT,
        random: [91; 32],
    }
}

fn cell(tx: &CommandTransaction<'_>) -> Result<Arc<NamespaceCell>> {
    let storage = tx.storage()?;
    storage
        .resources()
        .durable_callbacks
        .store(true, Ordering::Release);
    let cell = namespace_cell(storage);
    cell.open()?;
    Ok(cell)
}

fn seed(database: &mut CommandDatabase, expired: usize, future: bool) -> Result<native_work::Work> {
    database.transaction(inputs(), |tx| {
        let cell = cell(tx)?;
        for key in 0..expired {
            cell.exec(
                "INSERT INTO __sys_kv(name,value,size,tag,expires_at) VALUES(?,x'01',1,'bytes',?)",
                &[format!("expired-{key}").into(), (AT as i64).into()],
            )?;
        }
        if future {
            cell.exec(
                "INSERT INTO __sys_kv(name,value,size,tag,expires_at) VALUES('future',x'02',1,'bytes',2000)",
                &[],
            )?;
        }
        cell.storage.set_alarm(AT as i64)
    })?;
    native_work::due(database.framework(), AT)?.ok_or_else(|| anyhow!("missing seeded work"))
}

fn run(tx: &CommandTransaction<'_>, work: &native_work::Work, at_ms: u64) -> Result<bool> {
    assert!(native_work::claim(&*tx.framework()?, work, at_ms)?);
    tx.begin_native_alarm(work.generation)?;
    let performed = cell(tx)?.try_expire(i64::try_from(at_ms)?)?;
    if performed {
        native_work::complete(&*tx.framework()?, work, at_ms + work.lease_ms)?;
    }
    Ok(performed)
}

#[test]
fn expiry_and_work_completion_rollback_together() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut database = CommandDatabase::open(&root.path().join("kv.sqlite"), None, 16 << 20)?;
    let work = seed(&mut database, 1, false)?;
    let failed: Result<()> = database.transaction(inputs(), |tx| {
        assert!(run(tx, &work, AT)?);
        anyhow::bail!("final expiry transaction failed")
    });
    assert!(failed.is_err());
    assert_eq!(
        database
            .framework()
            .query_row("SELECT count(*) FROM __sys_kv", [], |r| r.get::<_, u64>(0))?,
        1
    );
    assert_eq!(
        database.framework().query_row(
            "SELECT count(*) FROM __sys_kv_meta WHERE name='expiry-cutoff'",
            [],
            |row| row.get::<_, u64>(0),
        )?,
        0
    );
    assert_eq!(
        serde_json::to_value(native_work::due(database.framework(), AT)?)?,
        serde_json::to_value(Some(&work))?
    );
    database.transaction(inputs(), |tx| {
        assert!(run(tx, &work, AT)?);
        Ok(())
    })?;
    assert_eq!(
        database
            .framework()
            .query_row("SELECT count(*) FROM __sys_kv", [], |r| r.get::<_, u64>(0))?,
        0
    );
    assert_eq!(native_work::get(database.framework(), "alarm")?, None);
    Ok(())
}

#[test]
fn failed_sql_expiry_rolls_back_its_unproven_claim() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut database = CommandDatabase::open(&root.path().join("kv.sqlite"), None, 16 << 20)?;
    let work = seed(&mut database, 1, false)?;
    database.framework().execute_batch(
        "CREATE TRIGGER reject_expiry BEFORE DELETE ON __sys_kv BEGIN SELECT RAISE(ABORT,'expiry refusal'); END;",
    )?;
    let failed = database.transaction(inputs(), |tx| run(tx, &work, AT));
    assert!(format!("{:#}", failed.unwrap_err()).contains("expiry refusal"));
    assert_eq!(
        serde_json::to_value(native_work::due(database.framework(), AT)?)?,
        serde_json::to_value(Some(&work))?
    );
    assert_eq!(
        database
            .framework()
            .query_row("SELECT count(*) FROM __sys_kv", [], |r| r.get::<_, u64>(0))?,
        1
    );
    database
        .framework()
        .execute_batch("DROP TRIGGER reject_expiry")?;
    database.transaction(inputs(), |tx| {
        assert!(run(tx, &work, AT)?);
        Ok(())
    })?;
    assert!(native_work::due(database.framework(), AT)?.is_none());
    Ok(())
}

#[test]
fn expiry_uses_captured_time_and_preserves_the_next_generation() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut database = CommandDatabase::open(&root.path().join("kv.sqlite"), None, 16 << 20)?;
    let work = seed(&mut database, 1, true)?;
    database.transaction(inputs(), |tx| {
        assert!(run(tx, &work, AT)?);
        native_work::complete(&*tx.framework()?, &work, AT + work.lease_ms)?;
        Ok(())
    })?;
    assert_eq!(
        native_work::get(database.framework(), "alarm")?,
        Some(2_000)
    );
    assert!(native_work::due(database.framework(), AT)?.is_none());
    let next = native_work::due(database.framework(), 2_000)?.unwrap();
    assert_ne!(next.generation, work.generation);
    assert_eq!(next.attempts, 0);
    assert_eq!(
        database
            .framework()
            .query_row("SELECT name FROM __sys_kv", [], |r| r.get::<_, String>(0))?,
        "future"
    );
    Ok(())
}

#[test]
fn expiry_is_bounded_and_old_completion_cannot_erase_its_continuation() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut database = CommandDatabase::open(&root.path().join("kv.sqlite"), None, 16 << 20)?;
    let work = seed(&mut database, cellule_logic::sweep::BATCH_ROWS + 1, false)?;
    database.transaction(inputs(), |tx| {
        assert!(run(tx, &work, AT)?);
        Ok(())
    })?;
    assert_eq!(
        database
            .framework()
            .query_row("SELECT count(*) FROM __sys_kv", [], |r| r.get::<_, u64>(0))?,
        1
    );
    assert_eq!(
        native_work::get(database.framework(), "alarm")?,
        Some(1_001)
    );
    database.transaction(inputs(), |tx| {
        native_work::complete(&*tx.framework()?, &work, AT + work.lease_ms)
    })?;
    assert_eq!(
        native_work::get(database.framework(), "alarm")?,
        Some(1_001)
    );
    Ok(())
}

#[test]
#[allow(clippy::disallowed_methods)]
fn bounded_expiry_cutoff_hides_unswept_rows_after_reopen_and_rewind() -> Result<()> {
    let root = tempfile::tempdir()?;
    let path = root.path().join("kv.sqlite");
    let mut database = CommandDatabase::open(&path, None, 16 << 20)?;
    let work = seed(&mut database, cellule_logic::sweep::BATCH_ROWS + 1, true)?;
    database.transaction(inputs(), |tx| {
        assert!(run(tx, &work, AT)?);
        Ok(())
    })?;
    drop(database);
    let mut database = CommandDatabase::open(&path, None, 16 << 20)?;
    assert_eq!(
        database.framework().query_row(
            "SELECT count(*) FROM __sys_kv WHERE expires_at=1000",
            [],
            |row| row.get::<_, u64>(0),
        )?,
        1,
        "bounded sweep must leave one expired row on disk"
    );
    let rewind = AT as i64 - 1;
    database.transaction(inputs(), |tx| {
        let cell = cell(tx)?;
        assert_eq!(cell.expiration_base(rewind)?, AT as i64);
        assert_eq!(cell.metrics(rewind)?, json!({"count":1,"bytes":1}));
        let keys = cell.list(String::new(), 100, String::new(), rewind)?;
        assert_eq!(
            keys["keys"],
            json!([{"name":"future","metadata":null,"expiration":2000}])
        );
        let leftover = cell.exec("SELECT name FROM __sys_kv WHERE expires_at=1000", &[])?;
        let name = text(&leftover[0], "name")?;
        let at = observe(&cell.storage, rewind)?;
        assert_eq!(cell.observed_revision(&name, at)?, (None, None));
        assert_eq!(cell.sweep(rewind, 1)?, 1);
        assert_eq!(observe(&cell.storage, rewind)?, AT as i64);
        Ok(())
    })
}

#[test]
fn busy_namespace_and_provider_sweep_require_the_ordinary_proven_path() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut database = CommandDatabase::open(&root.path().join("kv.sqlite"), None, 16 << 20)?;
    seed(&mut database, 1, false)?;
    database.transaction(inputs(), |tx| {
        let cell = cell(tx)?;
        let _protocol = cell.protocol.try_lock().unwrap();
        assert!(!cell.try_expire(AT as i64)?);
        Ok(())
    })?;
    database.transaction(inputs(), |tx| {
        let cell = cell(tx)?;
        cell.exec(
            "INSERT INTO __sys_kv_meta(name,value) VALUES('blob-sweep-due',1)",
            &[],
        )?;
        assert!(!cell.try_expire(AT as i64)?);
        Ok(())
    })?;
    assert_eq!(
        database
            .framework()
            .query_row("SELECT count(*) FROM __sys_kv", [], |r| r.get::<_, u64>(0))?,
        1
    );
    assert!(native_work::due(database.framework(), AT)?.is_some());
    Ok(())
}

#[test]
fn inline_reads_hide_unswept_rows_behind_a_cutoff_ahead_of_the_member_clock() -> Result<()> {
    use super::super::read::{self, InlineQuery};
    use super::super::{inspection, wire};
    use crate::application::consensus::{
        native_rpc, CellHistory, CellId, ClusterId, IncarnationId, NamespaceId,
    };

    let root = tempfile::tempdir()?;
    let mut database = CommandDatabase::open(&root.path().join("kv.sqlite"), None, 16 << 20)?;
    let history = CellHistory {
        cluster: ClusterId::new([1; 16])?,
        namespace: NamespaceId::new([2; 16])?,
        cell: CellId::new("kv:inline-cutoff")?,
        incarnation: IncarnationId::new([3; 16])?,
    };
    // Another voter committed this cutoff; this member's clock still lags it.
    let cutoff = now() + 600_000;
    database.transaction(inputs(), |tx| {
        let cell = cell(tx)?;
        for key in 0..=cellule_logic::sweep::BATCH_ROWS {
            cell.exec(
                "INSERT INTO __sys_kv(name,value,size,tag,expires_at) VALUES(?,x'01',1,'bytes',?)",
                &[format!("expired-{key:03}").into(), cutoff.into()],
            )?;
        }
        cell.exec(
            "INSERT INTO __sys_kv(name,value,size,tag,metadata,expires_at,revision) VALUES('later',x'02',1,'bytes','{\"m\":1}',?,7)",
            &[(cutoff + 600_000).into()],
        )?;
        assert_eq!(
            cell.sweep(cutoff, cellule_logic::sweep::BATCH_ROWS as i64)?,
            cellule_logic::sweep::BATCH_ROWS
        );
        let leftover = cell.exec("SELECT name FROM __sys_kv WHERE expires_at=?", &[cutoff.into()])?;
        let leftover = text(&leftover[0], "name")?;
        let at = now();
        assert!(at < cutoff && observe(&cell.storage, at)? == cutoff);
        let query = |args: Value, operation| -> Result<StructuredValue> {
            let args = encode_rpc(&StructuredValue::from_json(args)?)?;
            let reply = read::query(&cell.storage, &history, args, 1 << 20, operation)?;
            decode_rpc_result(&native_rpc::decode_response(&reply)?)
        };

        let graph = query(
            json!([{"keys":[leftover.as_str(), "later"], "withMetadata":true, "withExpiration":true}]),
            InlineQuery::Get,
        )?;
        let rows = wire::array(&graph, &graph.root)?;
        let found =
            |row: &CloneValue| matches!(wire::field(&graph, row, "found"), CloneValue::Boolean(true));
        assert_eq!(wire::string(wire::field(&graph, &rows[0], "key"))?, leftover);
        assert!(!found(&rows[0]), "an unswept row behind the cutoff was returned");
        assert!(found(&rows[1]));
        let field = |name: &str| wire::field(&graph, &rows[1], name);
        assert_eq!(
            wire::string(field("revision"))?,
            inspection::raft_revision(&history, 7)
        );
        assert_eq!(wire::optional_string(field("metadata"))?.as_deref(), Some("{\"m\":1}"));
        assert_eq!(wire::optional_number(field("expiration"))?, Some(cutoff + 600_000));
        assert_eq!(wire::bytes(&graph, field("value"))?, vec![2]);

        let page = query(
            json!([{"prefix":"", "limit":100, "after":""}]),
            InlineQuery::List,
        )?
        .to_json()?;
        assert_eq!(
            page,
            json!({"keys":[{"name":"later","metadata":"{\"m\":1}","expiration":cutoff + 600_000}],"complete":true})
        );
        assert_eq!(page, cell.list(String::new(), 100, String::new(), now())?);
        Ok(())
    })
}
