// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::storage::{CommandDatabase, CommandInputs};

const INPUTS: CommandInputs = CommandInputs {
    now_unix_millis: 1000,
    random: [22; 32],
};

#[test]
#[allow(clippy::disallowed_methods)]
fn selected_restart_preserves_exact_steps_without_decoding_retired_events() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut database = CommandDatabase::open(&root.path().join("restart.sqlite"), None, 16 << 20)?;
    let stream_id = "00000000-0000-0000-0000-000000000001";
    let carried = data(json!({
        "kind":"do","status":"retrying","ordinal":1,"pendingStream":stream_id
    }))?;
    database.transaction(INPUTS, |tx| {
        let storage = tx.storage()?;
        storage.put_clone("__wf.old.step.1.same", &carried)?;
        storage.put_json(
            "__wf.old.step.2.same",
            &json!({"kind":"event","status":"completed","ordinal":2,"value":"event"}),
        )?;
        // Lexicographic keys put occurrence ten before two and three.
        storage.put_json(
            "__wf.old.step.10.same",
            &json!({"kind":"do","status":"completed","ordinal":10}),
        )?;
        storage.put_json(
            "__wf.old.step.3.same",
            &json!({"kind":"do","status":"completed","ordinal":3}),
        )?;
        storage.put_json("__wf.old.event.000000001", &json!({"payload":"discard"}))?;
        storage.put_json("__wf.older.step.1.same", &json!("different generation"))?;
        storage.put_json("__wf.history.1", &json!("retained history"))?;
        Ok(())
    })?;
    database.framework().execute(
        "UPDATE __sys_cell_kv SET v=x'ff' WHERE k='__wf.old.event.000000001'",
        [],
    )?;

    database.transaction(INPUTS, |tx| {
        let storage = tx.storage()?;
        assert!(list(&storage, "__wf.old.").is_err());
        let first = data(json!({"name":"same","count":1,"type":"waitForEvent"}))?;
        assert_eq!(target(&storage, "old", &first)?, 2.0);
        let second = data(json!({"name":"same","count":2,"type":"do"}))?;
        let ordinal = target(&storage, "old", &second)?;
        assert_eq!(ordinal, 3.0);
        retire(&storage, "old", "new", Some(ordinal))?;
        assert!(list(&storage, "__wf.old.")?.is_empty());
        assert_eq!(
            cellule_native::clone::encode(&read(&storage, "__wf.new.step.1.same")?.unwrap())?,
            cellule_native::clone::encode(&carried)?
        );
        assert!(read(&storage, "__wf.new.step.2.same")?.is_some());
        assert!(read(&storage, "__wf.new.step.3.same")?.is_none());
        assert!(read(&storage, "__wf.new.step.10.same")?.is_none());
        assert_eq!(
            storage.get_json(&format!("__wf.new.stream_keep.{stream_id}"))?,
            Some(json!(true))
        );
        assert!(read(&storage, "__wf.older.step.1.same")?.is_some());
        assert!(read(&storage, "__wf.history.1")?.is_some());
        Ok(())
    })
}

#[test]
#[allow(clippy::disallowed_methods)]
fn full_restart_discards_old_step_and_event_payloads() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut database = CommandDatabase::open(&root.path().join("restart.sqlite"), None, 16 << 20)?;
    database.transaction(INPUTS, |tx| {
        let storage = tx.storage()?;
        for key in ["__wf.old.step.1.first", "__wf.old.event.000000001"] {
            storage.put_json(key, &json!("discarded"))?;
        }
        Ok(())
    })?;
    database.framework().execute(
        "UPDATE __sys_cell_kv SET v=x'ff' WHERE k>='__wf.old.' AND k<'__wf.old/'",
        [],
    )?;
    database.transaction(INPUTS, |tx| {
        let storage = tx.storage()?;
        assert!(list(&storage, "__wf.old.step.").is_err());
        retire(&storage, "old", "new", None)?;
        assert!(list(&storage, "__wf.old.")?.is_empty());
        assert!(list(&storage, "__wf.new.")?.is_empty());
        Ok(())
    })
}
