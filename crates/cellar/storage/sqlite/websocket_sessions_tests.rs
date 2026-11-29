// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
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
        owner: [owner; 32],
        protocol: "chat".into(),
        tags: tags.iter().map(|tag| (*tag).to_owned()).collect(),
        attachment: None,
        opened_ms: 7,
    }
}

#[test]
fn sessions_are_owned_by_their_leader_term_and_listed_by_tag() -> Result<()> {
    let db = database()?;
    assert!(load_in(&db, 1)?.is_none());
    assert!(list_in(&db, &[1; 32], None)?.is_empty());
    open_in(&db, &row(5, 1, &["room", "a"]))?;
    open_in(&db, &row(3, 1, &["room"]))?;
    open_in(&db, &row(9, 2, &["room"]))?;
    assert!(open_in(&db, &row(5, 1, &[])).is_err(), "duplicate id");
    let live: Vec<u64> = list_in(&db, &[1; 32], None)?.iter().map(|r| r.id).collect();
    assert_eq!(live, [3, 5], "other terms are skipped and ids are ordered");
    let tagged: Vec<u64> = list_in(&db, &[1; 32], Some("a"))?
        .iter()
        .map(|r| r.id)
        .collect();
    assert_eq!(tagged, [5]);
    assert_eq!(load_in(&db, 9)?.unwrap().owner, [2; 32]);
    check_schema(&db)?;
    Ok(())
}

#[test]
fn attachments_require_the_current_owner_and_stale_rows_purge() -> Result<()> {
    let db = database()?;
    open_in(&db, &row(5, 1, &[]))?;
    open_in(&db, &row(6, 2, &[]))?;
    set_attachment_in(&db, 5, &[1; 32], Some(b"state"))?;
    assert_eq!(
        load_in(&db, 5)?.unwrap().attachment.as_deref(),
        Some(&b"state"[..])
    );
    assert!(
        set_attachment_in(&db, 6, &[1; 32], Some(b"x")).is_err(),
        "a newer term cannot adopt a stale session"
    );
    let oversized = vec![0; MAX_ATTACHMENT_BYTES + 1];
    assert!(set_attachment_in(&db, 5, &[1; 32], Some(&oversized)).is_err());
    assert!(stale_in(&db, &[1; 32])?);
    assert_eq!(purge_stale_in(&db, &[1; 32])?, 1);
    assert!(!stale_in(&db, &[1; 32])?);
    assert!(load_in(&db, 6)?.is_none());
    assert!(remove_in(&db, 5)?);
    assert!(!remove_in(&db, 5)?);
    Ok(())
}

#[test]
fn rows_without_a_live_transport_are_purged() -> Result<()> {
    let db = database()?;
    for id in [1, 2, 3] {
        open_in(&db, &row(id, 1, &[]))?;
    }
    open_in(&db, &row(4, 2, &[]))?;
    let live: std::collections::HashSet<u64> = [2].into();
    assert!(lost_in(&db, &[1; 32], &live)?);
    assert_eq!(purge_lost_in(&db, &[1; 32], &live)?, 2);
    assert!(!lost_in(&db, &[1; 32], &live)?);
    let remaining: Vec<u64> = list_in(&db, &[1; 32], None)?.iter().map(|r| r.id).collect();
    assert_eq!(remaining, [2]);
    assert!(
        load_in(&db, 4)?.is_some(),
        "another owner's rows are not this purge's"
    );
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
    db.execute_batch("DROP TABLE __sys_raft_ws_auto_response")?;
    assert!(check_schema(&db).is_err(), "a partial schema refuses");
    let db = database()?;
    open_in(&db, &row(5, 1, &[]))?;
    let corrupt = db.execute(
        "UPDATE __sys_raft_ws_sessions SET owner=x'00' WHERE id=5",
        [],
    );
    assert!(corrupt.is_err(), "column checks reject a short owner");
    Ok(())
}
