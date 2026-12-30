// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn effects_are_bounded_and_inbox_receipts_do_not_schedule_work() {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    assert_eq!(read(&db, 2).unwrap(), EffectSummary::default());
    db.execute_batch("CREATE TABLE __sys_raft_inbox(sequence); INSERT INTO __sys_raft_inbox VALUES(1); CREATE TABLE __sys_raft_alarms(due); INSERT INTO __sys_raft_alarms VALUES(20),(0); CREATE TABLE __sys_raft_outbox(lane,sequence,next_at); INSERT INTO __sys_raft_outbox VALUES('A',x'0000000000000001',30),('B',x'0000000000000001',10);").unwrap();
    assert_eq!(
        read(&db, 2).unwrap(),
        EffectSummary {
            next_alarm_unix_millis: Some(0),
            next_outbox_unix_millis: Some(10),
            pending_outbox: 2,
            pending_inbox: 0,
            pending_calls: 0,
            next_call_unix_millis: None,
        }
    );
    assert!(read(&db, 1).is_err());
}

#[test]
fn blocked_later_delivery_does_not_wake_a_sleeping_lane() {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE __sys_raft_outbox(lane,sequence,next_at);
        INSERT INTO __sys_raft_outbox VALUES
        ('Events',x'0000000000000002',0),
        ('Events',x'0000000000000001',10000),
        ('Alerts',x'0000000000000001',300);",
    )
    .unwrap();
    let summary = read(&db, 3).unwrap();
    assert_eq!(summary.pending_outbox, 3);
    assert_eq!(summary.next_outbox_unix_millis, Some(300));
    db.execute("DELETE FROM __sys_raft_outbox WHERE lane='Alerts'", [])
        .unwrap();
    assert_eq!(read(&db, 3).unwrap().next_outbox_unix_millis, Some(10000));
    db.execute(
        "DELETE FROM __sys_raft_outbox WHERE sequence=x'0000000000000001'",
        [],
    )
    .unwrap();
    assert_eq!(read(&db, 3).unwrap().next_outbox_unix_millis, Some(0));
}

#[test]
fn malformed_effect_state_refuses_instead_of_reporting_idle() {
    for ddl in [
        "CREATE VIEW __sys_raft_alarms AS SELECT 10 AS due",
        "CREATE TABLE __sys_raft_alarms(other)",
        "CREATE TABLE __sys_raft_alarms(due); INSERT INTO __sys_raft_alarms VALUES(-1)",
        "CREATE TABLE __sys_raft_outbox(next_at); INSERT INTO __sys_raft_outbox VALUES(NULL)",
        "CREATE TABLE __sys_raft_outbox(next_at); INSERT INTO __sys_raft_outbox VALUES('10')",
        "CREATE TABLE __sys_raft_outbox(next_at); INSERT INTO __sys_raft_outbox VALUES(1.5)",
    ] {
        let db = rusqlite::Connection::open_in_memory().unwrap();
        db.execute_batch(ddl).unwrap();
        assert!(read(&db, 100).is_err(), "{ddl}");
    }
}

#[test]
fn call_obligations_schedule_recovery_and_unresolved_calls_prevent_idle() {
    use rusqlite::types::Value;

    let db = rusqlite::Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE __sys_raft_binding_intents(format,phase,next_at); INSERT INTO __sys_raft_binding_intents VALUES(1,0,20),(1,1,30),(1,2,40),(1,3,50);").unwrap();
    let summary = read(&db, 4).unwrap();
    assert_eq!(summary.pending_calls, 3);
    assert_eq!(summary.next_due_unix_millis(), Some(20));
    assert!(read(&db, 3).is_err());
    db.execute("UPDATE __sys_raft_binding_intents SET phase=3", [])
        .unwrap();
    assert_eq!(read(&db, 4).unwrap().pending_calls, 0);
    db.execute("UPDATE __sys_raft_binding_intents SET phase=5", [])
        .unwrap();
    assert_eq!(
        read(&db, 4).unwrap().pending_calls,
        4,
        "confirmation-only work must prevent idle retirement"
    );
    assert_eq!(read(&db, 4).unwrap().next_due_unix_millis(), Some(20));
    for phase in [6, 7, 8] {
        db.execute("UPDATE __sys_raft_binding_intents SET phase=?1", [phase])
            .unwrap();
        let summary = read(&db, 4).unwrap();
        assert_eq!(summary.pending_calls, 4, "unresolved phase {phase}");
        assert_eq!(summary.next_due_unix_millis(), Some(20));
    }
    for phase in [
        Value::Integer(9),
        Value::Real(6.5),
        Value::Text("6".into()),
        Value::Null,
    ] {
        db.execute("UPDATE __sys_raft_binding_intents SET phase=?1", [phase])
            .unwrap();
        assert!(matches!(
            read(&db, 4),
            Err(ExecutionError::Invalid("binding intent summary state"))
        ));
    }
}

#[test]
fn unfinished_parent_contributes_a_wake_deadline_without_a_pending_child() -> anyhow::Result<()> {
    let db = rusqlite::Connection::open_in_memory()?;
    crate::raft::receipts::install(&db)?;
    db.execute_batch(
        "INSERT INTO __sys_raft_receipts(
            client_id,sequence,operation,contract_digest,request_digest,result,minimum_durability,
            retry_until,rpc_step,rpc_owner,rpc_due,binding_reservation
         ) VALUES
        (zeroblob(16),x'0000000000000001','call',zeroblob(32),zeroblob(32),x'',0,
         x'0000000000001000',x'0000000000000001',1,x'0000000000000FA0',NULL);
        CREATE TABLE __sys_raft_binding_intents(format,phase,next_at);
        INSERT INTO __sys_raft_binding_intents VALUES(1,3,2000);",
    )?;
    let summary = read(&db, 2)?;
    assert_eq!(summary.pending_calls, 0);
    assert_eq!(summary.next_due_unix_millis(), Some(4000));
    db.execute("UPDATE __sys_raft_binding_intents SET phase=2", [])?;
    let summary = read(&db, 2)?;
    assert_eq!(summary.pending_calls, 1);
    assert_eq!(summary.next_due_unix_millis(), Some(2000));
    Ok(())
}

#[test]
fn native_callbacks_project_independent_deadlines_and_refuse_invalid_rows() {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    db.execute_batch("CREATE TABLE __sys_raft_native_work(due); INSERT INTO __sys_raft_native_work VALUES(5),(10);").unwrap();
    assert_eq!(read(&db, 2).unwrap().next_due_unix_millis(), Some(5));
    assert!(read(&db, 1).is_err());
    db.execute("DELETE FROM __sys_raft_native_work WHERE due=5", [])
        .unwrap();
    assert_eq!(read(&db, 2).unwrap().next_due_unix_millis(), Some(10));
    db.execute("UPDATE __sys_raft_native_work SET due=-1", [])
        .unwrap();
    assert!(read(&db, 2).is_err());
}

#[test]
fn warm_effect_scans_compile_nothing() {
    let db = rusqlite::Connection::open_in_memory().unwrap();
    db.execute_batch(
        "CREATE TABLE __sys_raft_alarms(due); INSERT INTO __sys_raft_alarms VALUES(20)",
    )
    .unwrap();
    let compiled = crate::storage::watch_compilations(&db);
    let first = read(&db, 2).unwrap();
    let warm = compiled.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(read(&db, 2).unwrap(), first);
    assert_eq!(compiled.load(std::sync::atomic::Ordering::Relaxed), warm);
}
