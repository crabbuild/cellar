// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

#[test]
fn callback_claims_recover_without_consuming_other_generations() -> Result<()> {
    let db = Connection::open_in_memory()?;
    arm(&db, "alarm", 10)?;
    arm(&db, "queue", 20)?;
    let alarm = due(&db, 10)?.unwrap();
    assert!(claim(&db, &alarm, 10)?);
    assert!(!claim(&db, &alarm, 10)?);
    assert!(due(&db, 19)?.is_none());
    let queue = due(&db, 20)?.unwrap();
    assert_eq!(queue.reason, "queue");
    assert!(claim(&db, &queue, 20)?);
    arm(&db, "queue", 30)?;
    complete(&db, &queue, 20 + queue.lease_ms)?;
    assert_eq!(get(&db, "queue")?, Some(30));
    cancel(&db, "queue")?;
    let retry = due(&db, 10 + LEASE_MS)?.unwrap();
    assert_eq!(retry.generation, alarm.generation);
    assert_eq!(retry.attempts, 1);
    assert!(claim(&db, &retry, 10 + LEASE_MS)?);
    complete(&db, &alarm, 10 + alarm.lease_ms)?;
    assert!(get(&db, "alarm")?.is_some());
    complete(&db, &retry, 10 + LEASE_MS + retry.lease_ms)?;
    assert!(due(&db, u32::MAX.into())?.is_none());
    Ok(())
}

#[test]
fn retained_alarm_distinguishes_its_occurrence_backoff_and_lease() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("alarm.sqlite");
    let occurrence = 60_000;
    let db = Connection::open(&path)?;
    arm(&db, "alarm", occurrence as i64)?;
    let original = due(&db, occurrence)?.unwrap();
    assert!(claim(&db, &original, occurrence)?);
    drop(db);

    let db = Connection::open(&path)?;
    let expired_lease = occurrence + original.lease_ms;
    let mut resumed = due(&db, expired_lease)?.unwrap();
    assert_eq!(resumed.generation, original.generation);
    assert_eq!(resumed.due, expired_lease);
    assert_eq!(resumed.scheduled_ms, occurrence);
    assert_eq!(resumed.installed_ms, occurrence);
    resumed.installed_ms = expired_lease;
    assert!(!claim(&db, &resumed, expired_lease)?);
    resumed.installed_ms = occurrence;
    resumed.scheduled_ms = expired_lease;
    assert!(!claim(&db, &resumed, expired_lease)?);
    resumed.scheduled_ms = occurrence;
    assert!(claim(&db, &resumed, expired_lease)?);

    let current_lease = expired_lease + resumed.lease_ms;
    let rewound = expired_lease as i64 - 4_000;
    assert!(retry_failed(&db, &resumed, current_lease, rewound, true)?);
    let backoff = expired_lease + 2_000;
    assert!(due(&db, backoff - 1)?.is_none());
    let retry = due(&db, backoff)?.unwrap();
    assert_eq!(retry.generation, original.generation);
    assert_eq!(retry.due, backoff);
    assert_eq!(retry.scheduled_ms, backoff);
    assert_eq!(retry.installed_ms, occurrence);
    complete(&db, &resumed, current_lease)?;
    assert!(claim(&db, &retry, backoff)?);
    Ok(())
}

#[test]
fn callback_installation_and_claim_follow_transaction_rollback() -> Result<()> {
    let db = Connection::open_in_memory()?;
    arm(&db, "alarm", 10)?;
    let original = due(&db, 10)?.unwrap();
    db.execute_batch("BEGIN")?;
    assert!(claim(&db, &original, 10)?);
    arm(&db, "alarm", 50)?;
    db.execute_batch("ROLLBACK")?;
    assert_eq!(due(&db, 10)?.unwrap().generation, original.generation);
    assert!(claim(&db, &original, 10)?);
    assert!(arm(&db, "unknown", 10).is_err());
    assert!(arm(&db, "queue", -1).is_err());
    Ok(())
}

#[test]
fn callback_claim_uses_its_bounded_execution_lease() -> Result<()> {
    let db = Connection::open_in_memory()?;
    arm(&db, "queue", 10)?;
    let mut work = due(&db, 10)?.unwrap();
    for invalid in [0, 1000, 301_001, u64::MAX] {
        work.lease_ms = invalid;
        assert!(claim(&db, &work, 10).is_err());
        assert_eq!(get(&db, "queue")?, Some(10));
    }
    work.lease_ms = 91_000;
    assert!(claim(&db, &work, 10)?);
    assert!(due(&db, 91_009)?.is_none());
    let retry = due(&db, 91_010)?.unwrap();
    assert_eq!(retry.generation, work.generation);
    assert_eq!(retry.attempts, 1);
    complete(&db, &work, 10 + work.lease_ms)?;
    assert_eq!(get(&db, "queue")?, None);
    Ok(())
}

#[test]
fn queue_wakes_coalesce_only_before_claim_and_preserve_new_obligations() -> Result<()> {
    for reason in ["queue", "cell-queue", "filesystem"] {
        let db = Connection::open_in_memory()?;
        arm_maintenance(&db, reason, 10)?;
        let original = due(&db, 10)?.unwrap();
        arm_maintenance(&db, reason, 20)?;
        assert_eq!(due(&db, 10)?.unwrap().generation, original.generation);
        assert!(claim(&db, &original, 10)?);
        let leased_until = 10 + original.lease_ms;
        complete(&db, &original, leased_until + 1)?;
        assert_eq!(get(&db, reason)?, Some(i64::try_from(leased_until)?));
        let later = 10 + LEASE_MS as i64 + 100;
        arm_maintenance(&db, reason, later)?;
        complete(&db, &original, 10 + original.lease_ms)?;
        let replacement = due(&db, later as u64)?.unwrap();
        assert_ne!(replacement.generation, original.generation);
        assert_eq!(replacement.attempts, 0);
        assert_eq!(replacement.due, later as u64);
    }
    Ok(())
}

#[test]
fn queue_wakes_keep_earlier_installs_and_transaction_rollback() -> Result<()> {
    let db = Connection::open_in_memory()?;
    arm_queue(&db, 20)?;
    let original = due(&db, 20)?.unwrap();
    db.execute_batch("BEGIN")?;
    arm_queue(&db, 10)?;
    assert_ne!(due(&db, 10)?.unwrap().generation, original.generation);
    db.execute_batch("ROLLBACK")?;
    assert_eq!(due(&db, 20)?.unwrap().generation, original.generation);
    assert!(arm_queue(&db, -1).is_err());
    arm(&db, "alarm", 30)?;
    let alarm = db.query_row(
        "SELECT generation FROM __sys_raft_native_work WHERE reason='alarm'",
        [],
        |row| row.get::<_, Vec<u8>>(0),
    )?;
    arm(&db, "alarm", 30)?;
    assert_ne!(
        db.query_row(
            "SELECT generation FROM __sys_raft_native_work WHERE reason='alarm'",
            [],
            |row| row.get::<_, Vec<u8>>(0)
        )?,
        alarm
    );
    Ok(())
}

#[test]
fn alarm_failures_commit_backoff_and_exhaust_only_counted_failures() -> Result<()> {
    let db = Connection::open_in_memory()?;
    arm(&db, "alarm", 10)?;
    let mut now = 10;
    for (retry, delay) in [2_000, 4_000, 8_000, 16_000, 32_000, 64_000]
        .into_iter()
        .enumerate()
    {
        let work = due(&db, now)?.unwrap();
        assert!(claim(&db, &work, now)?);
        let leased_until = now + work.lease_ms;
        assert!(retry_failed(&db, &work, leased_until, now as i64, true)?);
        assert!(!retry_failed(&db, &work, leased_until, now as i64, true)?);
        complete(&db, &work, leased_until)?;
        now += delay;
        assert_eq!(get(&db, "alarm")?, Some(now as i64));
        assert_eq!(
            db.query_row(
                "SELECT retry,counted_retry FROM __sys_raft_native_work",
                [],
                |row| Ok((row.get::<_, usize>(0)?, row.get::<_, usize>(1)?))
            )?,
            (retry + 1, retry + 1)
        );
        assert!(due(&db, now - 1)?.is_none());
    }
    let work = due(&db, now)?.unwrap();
    assert!(claim(&db, &work, now)?);
    assert!(retry_failed(
        &db,
        &work,
        now + work.lease_ms,
        now as i64,
        true
    )?);
    assert!(get(&db, "alarm")?.is_none());
    Ok(())
}

#[test]
fn alarm_counters_report_claims_failures_and_held_leases() -> Result<()> {
    let db = Connection::open_in_memory()?;
    let counters = |due_ms, attempts, retry, counted_retry, claimed| {
        Some(crate::application::storage::AlarmDiagnostics {
            due_ms,
            attempts: Some(attempts),
            retry,
            counted_retry,
            claimed: Some(claimed),
        })
    };
    assert_eq!(alarm_counters(&db)?, None);
    // Other callback reasons never appear as the alarm's counters.
    arm(&db, "queue", 50_000)?;
    assert_eq!(alarm_counters(&db)?, None);
    assert_eq!(cron_alarm_time(&db)?, None);
    arm(&db, "alarm", 10)?;
    assert_eq!(alarm_counters(&db)?, counters(10, 0, 0, 0, false));
    let first = due(&db, 10)?.unwrap();
    assert_eq!(first.reason, "alarm");
    assert!(claim(&db, &first, 10)?);
    // A held claim stays visible, unlike `visible_alarm` for its own handler.
    let leased_until = 10 + first.lease_ms;
    assert_eq!(
        alarm_counters(&db)?,
        counters(i64::try_from(leased_until)?, 1, 0, 0, true)
    );
    assert_eq!(cron_alarm_time(&db)?, Some(10));
    assert_eq!(visible_alarm(&db, Some(first.generation))?, None);
    assert!(retry_failed(&db, &first, leased_until, 10, true)?);
    assert_eq!(alarm_counters(&db)?, counters(2_010, 1, 1, 1, false));
    assert_eq!(cron_alarm_time(&db)?, Some(2_010));
    let second = due(&db, 2_010)?.unwrap();
    assert!(claim(&db, &second, 2_010)?);
    complete(&db, &second, 2_010 + second.lease_ms)?;
    assert_eq!(alarm_counters(&db)?, None);
    assert_eq!(cron_alarm_time(&db)?, None);
    Ok(())
}

#[test]
fn alarm_failure_phase_survives_equal_lease_and_backoff_deadlines() -> Result<()> {
    let db = Connection::open_in_memory()?;
    arm(&db, "alarm", 10)?;
    let work = due(&db, 10)?.unwrap();
    assert!(claim(&db, &work, 10)?);
    let leased_until = 10 + work.lease_ms;
    let failed_at = i64::try_from(leased_until)? - 2_000;
    assert!(retry_failed(&db, &work, leased_until, failed_at, true)?);
    assert_eq!(get(&db, "alarm")?, Some(leased_until as i64));
    assert!(!retry_failed(&db, &work, leased_until, failed_at, true)?);
    complete(&db, &work, leased_until)?;
    assert!(get(&db, "alarm")?.is_some());
    let next = due(&db, leased_until)?.unwrap();
    assert!(claim(&db, &next, leased_until)?);
    complete(&db, &work, leased_until)?;
    assert!(!retry_failed(&db, &work, leased_until, failed_at, true)?);
    assert!(get(&db, "alarm")?.is_some());
    Ok(())
}

#[test]
fn alarm_failures_rollback_and_cannot_edit_replacements() -> Result<()> {
    let db = Connection::open_in_memory()?;
    arm(&db, "alarm", 10)?;
    let work = due(&db, 10)?.unwrap();
    assert!(claim(&db, &work, 10)?);
    let leased_until = 10 + work.lease_ms;
    db.execute_batch("BEGIN")?;
    assert!(retry_failed(&db, &work, leased_until, 11, true)?);
    db.execute_batch("ROLLBACK")?;
    assert_eq!(get(&db, "alarm")?, Some(leased_until as i64));
    assert_eq!(
        db.query_row(
            "SELECT counted_retry FROM __sys_raft_native_work",
            [],
            |row| row.get::<_, u32>(0)
        )?,
        0
    );
    arm(&db, "alarm", 10)?;
    assert!(!retry_failed(&db, &work, leased_until, 11, true)?);
    complete(&db, &work, leased_until)?;
    assert_eq!(get(&db, "alarm")?, Some(10));
    Ok(())
}

#[test]
fn alarm_lease_recovery_does_not_count_as_application_failure() -> Result<()> {
    let db = Connection::open_in_memory()?;
    arm(&db, "alarm", 10)?;
    let first = due(&db, 10)?.unwrap();
    assert!(claim(&db, &first, 10)?);
    let now = 10 + first.lease_ms;
    let recovered = due(&db, now)?.unwrap();
    assert!(claim(&db, &recovered, now)?);
    assert!(!retry_failed(&db, &first, now, now as i64, true)?);
    assert_eq!(
        db.query_row(
            "SELECT retry,counted_retry FROM __sys_raft_native_work",
            [],
            |row| Ok((row.get::<_, u32>(0)?, row.get::<_, u32>(1)?))
        )?,
        (0, 0)
    );
    assert!(retry_failed(
        &db,
        &recovered,
        now + recovered.lease_ms,
        now as i64,
        true
    )?);
    assert_eq!(get(&db, "alarm")?, Some(now as i64 + 2_000));
    Ok(())
}

#[test]
fn excused_alarm_failures_do_not_exhaust_counted_retries() -> Result<()> {
    let db = Connection::open_in_memory()?;
    arm(&db, "alarm", 10)?;
    let mut now = 10;
    for delay in [
        2_000, 4_000, 8_000, 16_000, 32_000, 64_000, 128_000, 128_000,
    ] {
        let work = due(&db, now)?.unwrap();
        assert!(claim(&db, &work, now)?);
        assert!(retry_failed(
            &db,
            &work,
            now + work.lease_ms,
            now as i64,
            false
        )?);
        now += delay;
        assert_eq!(get(&db, "alarm")?, Some(now as i64));
        assert_eq!(
            db.query_row(
                "SELECT counted_retry FROM __sys_raft_native_work",
                [],
                |row| row.get::<_, u32>(0)
            )?,
            0
        );
    }
    for counted in 0..6 {
        let work = due(&db, now)?.unwrap();
        assert!(claim(&db, &work, now)?);
        assert!(retry_failed(
            &db,
            &work,
            now + work.lease_ms,
            now as i64,
            true
        )?);
        now += 128_000;
        assert_eq!(get(&db, "alarm")?, Some(now as i64));
        assert_eq!(
            db.query_row(
                "SELECT counted_retry FROM __sys_raft_native_work",
                [],
                |row| row.get::<_, u32>(0)
            )?,
            counted + 1
        );
    }
    let work = due(&db, now)?.unwrap();
    assert!(claim(&db, &work, now)?);
    assert!(retry_failed(
        &db,
        &work,
        now + work.lease_ms,
        now as i64,
        true
    )?);
    assert!(get(&db, "alarm")?.is_none());
    Ok(())
}

#[test]
fn resource_cleanup_admission_requires_framework_provenance_and_exact_work() -> Result<()> {
    use super::super::CommandAdmission;
    let mut work = Work {
        reason: "resource-reconciliation".into(),
        generation: [1; 16],
        due: 0,
        scheduled_ms: 0,
        installed_ms: 0,
        attempts: 0,
        lease_ms: LEASE_MS,
        facet_s3: false,
    };
    let input = serde_json::to_vec(&work)?;
    assert!(is_provider_reconciliation(
        CommandAdmission::System,
        "Counter",
        OPERATION,
        &input
    ));
    for admission in [CommandAdmission::Public, CommandAdmission::Event] {
        assert!(!is_provider_reconciliation(
            admission, "Counter", OPERATION, &input
        ));
    }
    assert!(!is_provider_reconciliation(
        CommandAdmission::System,
        "Counter",
        "Run",
        &input
    ));
    assert!(!is_provider_reconciliation(
        CommandAdmission::System,
        "Counter",
        OPERATION,
        b"{}"
    ));
    for reason in [
        "alarm",
        "queue",
        "filesystem",
        "outbox",
        "stream-maintenance",
    ] {
        work.reason = reason.into();
        assert!(!is_provider_reconciliation(
            CommandAdmission::System,
            "Counter",
            OPERATION,
            &serde_json::to_vec(&work)?
        ));
    }
    Ok(())
}

#[test]
fn event_catalog_cleanup_keeps_dependency_progress_admission() -> Result<()> {
    let input = serde_json::to_vec(&Work {
        reason: "resource-reconciliation".into(),
        generation: [1; 16],
        due: 0,
        scheduled_ms: 0,
        installed_ms: 0,
        attempts: 0,
        lease_ms: LEASE_MS,
        facet_s3: false,
    })?;
    assert!(!is_provider_reconciliation(
        super::super::CommandAdmission::System,
        crate::deploy::EVENT_CATALOG_CLASS,
        OPERATION,
        &input,
    ));
    Ok(())
}
