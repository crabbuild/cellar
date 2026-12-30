// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::storage::{CommandDatabase, CommandInputs};

#[test]
#[allow(clippy::disallowed_methods)]
fn event_wait_selects_the_first_eligible_event_without_decoding_the_tail() -> Result<()> {
    const INPUTS: CommandInputs = CommandInputs {
        now_unix_millis: 200,
        random: [22; 32],
    };
    let root = tempfile::tempdir()?;
    let mut database = CommandDatabase::open(&root.path().join("inbox.sqlite"), None, 16 << 20)?;
    database.transaction(INPUTS, |tx| {
        let storage = tx.storage()?;
        for (generation, sequence, kind, timestamp, payload) in [
            ("old", 0, "approve", 80, "different generation"),
            ("current", 1, "deny", 82, "different event type"),
            ("current", 2, "approve", 100, "at the wait deadline"),
            (
                "current",
                3,
                "approve",
                99,
                "eligible despite delayed replay",
            ),
            ("current", 4, "approve", 95, "arrived later in the journal"),
            ("current", 5, "approve", 92, "unread suffix"),
        ] {
            storage.put_clone(
                &format!("__wf.{generation}.event.{sequence:09}"),
                &data(json!({"type":kind,"timestampMs":timestamp,"payload":payload}))?,
            )?;
        }
        Ok(())
    })?;
    database.framework().execute(
        "UPDATE __sys_cell_kv SET v=x'ff' WHERE k='__wf.current.event.000000005'",
        [],
    )?;

    database.transaction(INPUTS, |tx| {
        let storage = tx.storage()?;
        let (key, event, timestamp) = find_queued_event(&storage, "current", "approve", 100.0)?
            .expect("an eligible queued event");
        assert_eq!(key, "__wf.current.event.000000003");
        assert_eq!(timestamp, 99.0);
        assert_eq!(text(&event, "payload")?, "eligible despite delayed replay");
        storage.delete(&key)?;
        let (key, _, timestamp) = find_queued_event(&storage, "current", "approve", 100.0)?
            .expect("the next eligible queued event");
        assert_eq!(key, "__wf.current.event.000000004");
        assert_eq!(timestamp, 95.0);
        storage.delete(&key)?;
        assert!(find_queued_event(&storage, "current", "approve", 100.0).is_err());
        assert!(read(&storage, "__wf.current.event.000000002")?.is_some());
        assert!(read(&storage, "__wf.old.event.000000000")?.is_some());
        Ok(())
    })
}
