// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
use super::*;

// Framework schema creation belongs to the current private image transaction.
fn database() -> Result<Connection> {
    let db = Connection::open_in_memory()?;
    db.execute_batch("BEGIN IMMEDIATE")?;
    Ok(db)
}

fn row(id: u64, owner: u8, tags: &[&str]) -> SessionRow {
    SessionRow {
        id,
        owner: [owner; 48],
        token: [id as u8; 32],
        protocol: "chat".into(),
        tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
        attachment: None,
        opened_ms: 7,
        lost: false,
    }
}

fn ids(rows: &[SessionRow]) -> Vec<u64> {
    rows.iter().map(|row| row.id).collect()
}

#[test]
fn sessions_of_every_owner_are_listed_by_tag() -> Result<()> {
    let db = database()?;
    assert!(load_in(&db, 1)?.is_none());
    assert!(list_in(&db, None)?.is_empty());
    open_in(&db, &row(5, 1, &["room", "a"]))?;
    open_in(&db, &row(3, 1, &["room"]))?;
    open_in(&db, &row(9, 2, &["room"]))?;
    assert!(open_in(&db, &row(5, 1, &[])).is_err(), "duplicate id");
    assert_eq!(
        ids(&list_in(&db, None)?),
        [3, 5, 9],
        "a leader lists sessions of every owner in id order"
    );
    assert_eq!(ids(&list_in(&db, Some("a"))?), [5]);
    let loaded = load_in(&db, 9)?.unwrap();
    assert_eq!((loaded.owner, loaded.token), ([2; 48], [9; 32]));
    assert_eq!(
        owners_in(&db)?,
        [([1; 48], vec![3, 5]), ([2; 48], vec![9])],
        "lease probes group live ids by owner"
    );
    check_schema(&db)?;
    Ok(())
}

#[test]
fn operator_pages_cover_every_session_without_tokens_or_attachments() -> Result<()> {
    let db = database()?;
    let empty = operator_page(&db, None, 2)?;
    assert_eq!(empty["sessions"], serde_json::json!([]));
    assert_eq!(empty["next"], serde_json::Value::Null);
    for (id, owner) in [(9, 2), (3, 1), (5, 1)] {
        open_in(&db, &row(id, owner, &["room"]))?;
    }
    set_attachment_in(&db, 5, Some(b"state"))?;
    mark_lost_in(&db, &[9])?;
    let first = operator_page(&db, None, 2)?;
    assert_eq!(
        (first["live"].as_u64(), first["lost"].as_u64()),
        (Some(2), Some(1))
    );
    let sessions = first["sessions"].as_array().unwrap();
    assert_eq!(
        sessions
            .iter()
            .map(|s| s["id"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["3", "5"]
    );
    assert_eq!(sessions[1]["attachment_bytes"], 5);
    assert_eq!(sessions[0]["owner_node"], hex::encode([1u8; 16]));
    assert!(sessions
        .iter()
        .all(|s| s.get("token").is_none() && s.get("attachment").is_none()));
    assert_eq!(first["next"], "5");
    let second = operator_page(&db, Some(5), 2)?;
    assert_eq!(second["sessions"][0]["id"], "9");
    assert_eq!(second["sessions"][0]["lost"], true);
    assert_eq!(second["next"], serde_json::Value::Null);
    assert!(operator_page(&db, None, 0).is_err());
    assert!(operator_page(&db, None, MAX_OPERATOR_PAGE + 1).is_err());
    Ok(())
}

#[test]
fn lost_sessions_leave_listings_and_refuse_updates() -> Result<()> {
    let db = database()?;
    open_in(&db, &row(5, 1, &[]))?;
    open_in(&db, &row(6, 2, &[]))?;
    open_in(&db, &row(7, 2, &[]))?;
    set_attachment_in(&db, 5, Some(b"state"))?;
    assert_eq!(
        load_in(&db, 5)?.unwrap().attachment.as_deref(),
        Some(&b"state"[..])
    );
    let oversized = vec![0; MAX_ATTACHMENT_BYTES + 1];
    assert!(set_attachment_in(&db, 5, Some(&oversized)).is_err());
    assert_eq!(mark_lost_in(&db, &[6, 6, 99])?, 1, "each live row once");
    assert!(load_in(&db, 6)?.unwrap().lost);
    assert!(
        set_attachment_in(&db, 6, Some(b"x")).is_err(),
        "a lost session cannot be updated"
    );
    assert!(set_protocol_in(&db, 6, "chat").is_err());
    assert_eq!(ids(&list_in(&db, None)?), [5, 7]);
    assert_eq!(mark_owner_lost_in(&db, &[2; 48])?, 1);
    assert_eq!(owners_in(&db)?, [([1; 48], vec![5])]);
    assert_eq!(next_lost_in(&db)?, Some(6));
    assert!(remove_in(&db, 6)?);
    assert_eq!(next_lost_in(&db)?, Some(7));
    assert!(remove_in(&db, 7)?);
    assert_eq!(next_lost_in(&db)?, None);
    assert!(any_in(&db)?);
    assert!(remove_in(&db, 5)?);
    assert!(!remove_in(&db, 5)?);
    assert!(!any_in(&db)?);
    Ok(())
}

#[test]
fn probe_failures_count_until_a_success_or_the_last_session() -> Result<()> {
    let db = database()?;
    open_in(&db, &row(1, 1, &[]))?;
    assert!(!failing_in(&db, &[1; 48])?);
    assert!(!any_failing_in(&db)?);
    assert_eq!(record_probe_in(&db, &[1; 48], false)?, 1);
    assert_eq!(record_probe_in(&db, &[1; 48], false)?, 2);
    assert!(failing_in(&db, &[1; 48])?);
    assert!(any_failing_in(&db)?);
    assert_eq!(record_probe_in(&db, &[1; 48], true)?, 0);
    assert!(!failing_in(&db, &[1; 48])?);
    assert!(!any_failing_in(&db)?);
    assert_eq!(record_probe_in(&db, &[1; 48], false)?, 1);
    assert!(remove_in(&db, 1)?);
    assert!(
        !failing_in(&db, &[1; 48])?,
        "an owner without sessions keeps no probe history"
    );
    assert!(!any_failing_in(&db)?, "nor does the cell");
    Ok(())
}

#[test]
fn bounds_refuse_before_any_write() -> Result<()> {
    let db = database()?;
    let too_many: Vec<String> = (0..=MAX_TAGS).map(|n| format!("t{n}")).collect();
    let mut bad = row(1, 1, &[]);
    bad.tags = too_many;
    assert!(open_in(&db, &bad).is_err());
    let mut long = row(1, 1, &[]);
    long.tags = vec!["x".repeat(MAX_TAG_BYTES + 1)];
    assert!(open_in(&db, &long).is_err());
    let mut empty_tag = row(1, 1, &[]);
    empty_tag.tags = vec![String::new()];
    assert!(open_in(&db, &empty_tag).is_err());
    let mut lost = row(1, 1, &[]);
    lost.lost = true;
    assert!(open_in(&db, &lost).is_err(), "a new session is live");
    assert!(
        open_in(&db, &row(0, 1, &[])).is_err(),
        "zero is not a session id"
    );
    assert!(load_in(&db, 1)?.is_none(), "refusals write nothing");
    for id in 1..=MAX_SESSIONS as u64 {
        open_in(&db, &row(id, 1, &[]))?;
    }
    let full = open_in(&db, &row(MAX_SESSIONS as u64 + 1, 1, &[]));
    assert!(
        matches!(
            full.unwrap_err()
                .downcast_ref::<crate::application::consensus::CommandFailure>(),
            Some(crate::application::consensus::CommandFailure::Overloaded)
        ),
        "a full inventory is a typed capacity refusal"
    );
    check_schema(&db)?;
    Ok(())
}

#[test]
fn auto_response_pairs_are_replicated_and_bounded() -> Result<()> {
    let db = database()?;
    assert!(auto_response_in(&db)?.is_none());
    set_auto_response_in(&db, None)?;
    set_auto_response_in(&db, Some(("ping", "pong")))?;
    set_auto_response_in(&db, Some(("hello", "world")))?;
    assert_eq!(
        auto_response_in(&db)?,
        Some(("hello".into(), "world".into()))
    );
    let oversized = "x".repeat(MAX_AUTO_RESPONSE_BYTES + 1);
    assert!(set_auto_response_in(&db, Some((&oversized, "pong"))).is_err());
    set_auto_response_in(&db, None)?;
    assert!(auto_response_in(&db)?.is_none());
    Ok(())
}

#[test]
fn incomplete_or_corrupt_inventories_refuse_activation() -> Result<()> {
    let db = database()?;
    open_in(&db, &row(5, 1, &[]))?;
    db.execute_batch("DROP TABLE __sys_raft_ws_owners")?;
    assert!(check_schema(&db).is_err(), "a partial schema refuses");
    let db = database()?;
    open_in(&db, &row(5, 1, &[]))?;
    let corrupt = db.execute(
        "UPDATE __sys_raft_ws_sessions SET owner=x'00' WHERE id=5",
        [],
    );
    assert!(corrupt.is_err(), "column checks reject a short owner");
    let corrupt = db.execute("UPDATE __sys_raft_ws_sessions SET lost=2 WHERE id=5", []);
    assert!(
        corrupt.is_err(),
        "column checks reject an invalid lost flag"
    );
    Ok(())
}
