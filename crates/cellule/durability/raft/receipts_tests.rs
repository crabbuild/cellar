// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Private receipt storage contracts exercised with real SQLite rows.
#![allow(clippy::disallowed_methods)]
use super::*;
use cellule_logic::consensus::CommandId;

fn request(sequence: u64, retry_until_ms: u64) -> CommandRequest {
    CommandRequest {
        id: CommandId::new(ClientId::new([1; 16]).unwrap(), sequence).unwrap(),
        operation: "Increment".into(),
        contract_digest: [2; 32],
        request_digest: [3; 32],
        durability: Durability::Quorum,
        retry_until_ms,
    }
}

fn stateless(sequence: u64, retry_until_ms: u64) -> CommandRequest {
    CommandRequest {
        id: CommandId::new(
            crate::application::consensus::sql_ingress_identity::client(),
            sequence,
        )
        .unwrap(),
        request_digest: [sequence as u8; 32],
        ..request(1, retry_until_ms)
    }
}

#[test]
fn stateless_sequences_need_no_order_and_share_one_client() -> anyhow::Result<()> {
    use crate::application::consensus::sql_ingress_identity::{self as ingress, Observation};
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    let limits = ExecutionLimits {
        max_client_identities: 1,
        ..Default::default()
    };
    for sequence in [900, 7, 70_000, 901] {
        let command = stateless(sequence, 1000);
        assert!(preflight(&connection, &command, &limits)?.is_none());
        record(&connection, &command, vec![7])?;
        assert_eq!(
            preflight(&connection, &command, &limits)?.unwrap().result(),
            &[7],
            "an exact retry finds its own receipt"
        );
        let other = CommandRequest {
            request_digest: [99; 32],
            ..command.clone()
        };
        assert!(matches!(
            preflight(&connection, &other, &limits),
            Err(ExecutionError::Refused(CommandFailure::CommandConflict))
        ));
        let witness =
            Observation::decode(&ingress::observe(&connection, 2, &sequence.to_be_bytes())?)?;
        assert!(witness.consumed_other(sequence, [99; 32]));
        assert!(!witness.consumed_other(sequence, command.request_digest));
    }
    // The next unused sequence follows the highest one, not the latest commit.
    let next = |connection: &Connection| -> anyhow::Result<u64> {
        Ok(Observation::decode(&ingress::observe(connection, 2, &[0; 8])?)?.next)
    };
    assert_eq!(next(&connection)?, 70_001);
    // A gap between retained receipts is an ordinary unused sequence.
    assert!(preflight(&connection, &stateless(500, 1000), &limits)?.is_none());
    assert_eq!(client_count(&connection)?, 1);

    // The floor refuses a late duplicate of a pruned call, and only that.
    prune(&connection, ingress::client(), 900, 1001)?;
    assert_eq!(client(&connection, ingress::client())?, Some((900, 900)));
    for sequence in [7, 500, 900] {
        assert!(matches!(
            preflight(&connection, &stateless(sequence, 1000), &limits),
            Err(ExecutionError::Refused(CommandFailure::CommandExpired))
        ));
        let pruned =
            Observation::decode(&ingress::observe(&connection, 2, &sequence.to_be_bytes())?)?;
        assert!(!pruned.consumed_other(sequence, [99; 32]));
    }
    assert_eq!(next(&connection)?, 70_001);
    assert!(preflight(&connection, &stateless(901, 1000), &limits)?.is_some());
    assert!(preflight(&connection, &stateless(902, 1000), &limits)?.is_none());

    // A partial committed receipt still fixes its immutable request identity.
    let parked = stateless(950, 1000);
    record_rpc_step(&connection, &parked, &limits, 1, 900)?;
    let witness = Observation::decode(&ingress::observe(&connection, 2, &950u64.to_be_bytes())?)?;
    assert!(witness.consumed_other(950, [99; 32]));
    let settlement = InvocationSettlement {
        client: ingress::client().bytes(),
        sequence: 950,
        step: 1,
        due: 900,
    };
    assert!(stage_invocation_expiry(&connection, settlement, Durability::Quorum, 901)?.is_some());
    let unknown = InvocationSettlement {
        sequence: 951,
        ..settlement
    };
    assert!(stage_invocation_expiry(&connection, unknown, Durability::Quorum, 901)?.is_none());
    Ok(())
}

#[test]
fn stateless_missing_schema_is_only_valid_before_the_first_mutation() -> anyhow::Result<()> {
    use crate::application::consensus::sql_ingress_identity::{self as ingress, Observation};
    let connection = Connection::open_in_memory()?;
    let limits = ExecutionLimits::default();
    let sequence = 900u64.to_be_bytes();
    let unused = Observation::decode(&ingress::observe(&connection, 1, &sequence)?)?;
    assert!(unused.next == 1 && !unused.consumed_other(900, [99; 32]));
    assert!(lookup_cell_identity(&connection, &stateless(900, 1000), &limits, 1)?.is_none());
    assert!(matches!(
        lookup_cell_identity(&connection, &request(2, 1000), &limits, 1),
        Err(ExecutionError::Refused(CommandFailure::SequenceGap {
            next: 1
        }))
    ));
    assert!(ingress::observe(&connection, 2, &sequence).is_err());
    assert!(lookup_cell_identity(&connection, &stateless(900, 1000), &limits, 2).is_err());
    connection.execute_batch("CREATE TABLE __sys_raft_clients(client_id BLOB)")?;
    assert!(ingress::observe(&connection, 1, &sequence).is_err());
    Ok(())
}

#[test]
fn retry_deadline_is_inclusive() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    let command = request(1, 1000);
    record(&connection, &command, vec![7])?;
    assert_eq!(client(&connection, command.id.client)?, Some((1, 0)));
    assert_eq!(
        preflight(&connection, &command, &ExecutionLimits::default())?
            .expect("new receipt exists")
            .retry_until_ms(),
        1000
    );
    // New command admission accepts retry_until == now. Maintenance must not
    // invalidate the promised retry at that same instant.
    assert!(matches!(
        prune(&connection, command.id.client, 1, 1000),
        Err(ExecutionError::RetentionNotExpired)
    ));
    assert_eq!(
        preflight(&connection, &command, &ExecutionLimits::default())?
            .expect("receipt retained through its deadline")
            .result(),
        &[7]
    );
    prune(&connection, command.id.client, 1, 1001)?;
    assert!(matches!(
        preflight(&connection, &command, &ExecutionLimits::default()),
        Err(ExecutionError::Refused(CommandFailure::CommandExpired))
    ));
    Ok(())
}

#[test]
fn maximum_retry_deadline_is_never_expired() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    let command = request(1, u64::MAX);
    record(&connection, &command, vec![9])?;
    assert!(matches!(
        prune(&connection, command.id.client, 1, u64::MAX),
        Err(ExecutionError::RetentionNotExpired)
    ));
    assert_eq!(client(&connection, command.id.client)?, Some((1, 0)));
    Ok(())
}

#[test]
fn committed_lookup_does_not_admit_new_client_at_capacity() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    let limits = ExecutionLimits {
        max_client_identities: 1,
        max_retained_receipts: 1,
        ..Default::default()
    };
    let retained = request(1, 1000);
    record(&connection, &retained, vec![7])?;
    let mut absent = request(1, 1000);
    absent.id = CommandId::new(ClientId::new([9; 16])?, 1)?;
    assert!(lookup_identity(&connection, &absent, &limits)?.is_none());
    assert!(matches!(
        preflight_identity(&connection, &absent, &limits, None),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    assert_eq!(
        lookup_identity(&connection, &retained, &limits)?
            .unwrap()
            .result(),
        &[7]
    );
    // Existing client admission remains independent from the new-client bound;
    // the separate retained-receipt ceiling still refuses a new command.
    assert!(preflight_identity(&connection, &request(2, 1000), &limits, None)?.is_none());
    assert!(matches!(
        preflight(&connection, &request(2, 1000), &limits),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    assert_eq!(retained_count(&connection)?, 1);
    assert!(client(&connection, absent.id.client)?.is_none());
    Ok(())
}

#[test]
fn committed_lookup_preserves_identity_floor_and_allocation_checks() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    let limits = ExecutionLimits::default();
    let original = request(1, 1000);
    record(&connection, &original, vec![7, 8])?;
    let mut conflict = request(1, 1000);
    conflict.request_digest = [99; 32];
    assert!(matches!(
        lookup_identity(&connection, &conflict, &limits),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert!(matches!(
        lookup_identity(&connection, &request(3, 1000), &limits),
        Err(ExecutionError::Refused(CommandFailure::SequenceGap {
            next: 2
        }))
    ));
    let bounded = ExecutionLimits {
        max_result_bytes: 1,
        ..limits
    };
    assert!(matches!(
        lookup_identity(&connection, &original, &bounded),
        Err(ExecutionError::Refused(CommandFailure::CorruptState))
    ));
    prune(&connection, original.id.client, 1, 1001)?;
    assert!(matches!(
        lookup_identity(&connection, &original, &limits),
        Err(ExecutionError::Refused(CommandFailure::CommandExpired))
    ));
    assert!(lookup_identity(&connection, &request(2, 2000), &limits)?.is_none());
    assert_eq!(client(&connection, original.id.client)?, Some((1, 1)));
    Ok(())
}

#[test]
fn cell_lookup_distinguishes_initial_absence_from_lost_schema() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    let command = request(1, 1000);
    let limits = ExecutionLimits::default();
    assert!(lookup_cell_identity(&connection, &command, &limits, 1)?.is_none());
    assert!(matches!(
        lookup_cell_identity(&connection, &request(2, 1000), &limits, 1),
        Err(ExecutionError::Refused(CommandFailure::SequenceGap {
            next: 1
        }))
    ));
    for sequence in [0, 2] {
        assert!(matches!(
            lookup_cell_identity(&connection, &command, &limits, sequence),
            Err(ExecutionError::Refused(CommandFailure::CorruptState))
        ));
    }
    install(&connection)?;
    // Inspection does not consume write capacity or invoke receipt maintenance.
    let saturated = ExecutionLimits {
        max_retained_receipts: 1,
        max_client_identities: 1,
        ..limits
    };
    record(&connection, &command, vec![7])?;
    assert_eq!(
        lookup_cell_identity(&connection, &command, &saturated, 2)?
            .unwrap()
            .result(),
        &[7]
    );
    let mut other = command.clone();
    other.id = CommandId::new(ClientId::new([9; 16])?, 1)?;
    assert!(lookup_cell_identity(&connection, &other, &saturated, 2)?.is_none());
    prune(&connection, command.id.client, 1, 1001)?;
    assert!(matches!(
        lookup_cell_identity(&connection, &command, &limits, 3),
        Err(ExecutionError::Refused(CommandFailure::CommandExpired))
    ));
    connection.execute_batch("DROP TABLE __sys_raft_receipts")?;
    for sequence in [1, 3] {
        assert!(matches!(
            lookup_cell_identity(&connection, &command, &limits, sequence),
            Err(ExecutionError::Refused(CommandFailure::CorruptState))
        ));
    }
    connection.execute_batch("DROP TABLE __sys_raft_clients")?;
    assert!(matches!(
        lookup_cell_identity(&connection, &command, &limits, 3),
        Err(ExecutionError::Refused(CommandFailure::CorruptState))
    ));
    Ok(())
}

#[test]
fn rpc_checkpoints_never_become_completed_or_absent_receipts() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    let request = request(1, 1000);
    let limits = ExecutionLimits::default();
    connection.execute_batch("BEGIN")?;
    record_rpc_step(&connection, &request, &limits, 1, 900)?;
    connection.execute_batch("COMMIT")?;
    assert_eq!(retained_count(&connection)?, 1);
    assert_eq!(client(&connection, request.id.client)?, Some((1, 0)));
    assert!(matches!(
        preflight(&connection, &request, &limits),
        Err(ExecutionError::Uncertain)
    ));
    assert!(matches!(
        lookup_cell_identity(&connection, &request, &limits, 2),
        Err(ExecutionError::Uncertain)
    ));
    assert_eq!(
        rpc_receipt(&connection, &request, &limits, 1)?.unfinished_step(),
        Some(1)
    );
    let mut conflict = request.clone();
    conflict.request_digest[0] ^= 1;
    assert!(matches!(
        lookup_identity(&connection, &conflict, &limits),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert!(record_rpc_step(&connection, &request, &limits, 3, 900).is_err());
    assert!(complete_rpc(&connection, &request, &limits, 2, vec![4]).is_err());
    assert_eq!(
        rpc_receipt(&connection, &request, &limits, 1)?.unfinished_step(),
        Some(1)
    );
    record_rpc_step(&connection, &request, &limits, 2, 900)?;
    assert!(rpc_receipt(&connection, &request, &limits, 1).is_err());
    complete_rpc(&connection, &request, &limits, 2, vec![4])?;
    let complete = lookup_identity(&connection, &request, &limits)?.unwrap();
    assert_eq!(complete.result(), &[4]);
    assert_eq!(complete.unfinished_step(), None);
    assert_eq!(retained_count(&connection)?, 1);
    Ok(())
}

#[test]
fn interrupted_rpc_retains_the_original_expiry_floor() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    let command = request(1, 1000);
    record_rpc_step(&connection, &command, &ExecutionLimits::default(), 1, 900)?;
    assert!(matches!(
        prune(&connection, command.id.client, 1, 1000),
        Err(ExecutionError::RetentionNotExpired)
    ));
    let (selection, minimum) = due_invocation(&connection, 900)?.unwrap();
    connection.execute_batch("BEGIN")?;
    assert!(settle_invocation(&connection, selection, minimum, 900)?);
    connection.execute_batch("COMMIT")?;
    prune(&connection, command.id.client, 1, 1001)?;
    assert!(matches!(
        lookup_identity(&connection, &command, &ExecutionLimits::default()),
        Err(ExecutionError::Refused(CommandFailure::CommandExpired))
    ));
    assert_eq!(client(&connection, command.id.client)?, Some((1, 1)));
    assert_eq!(retained_count(&connection)?, 0);
    Ok(())
}

#[test]
fn staged_invocation_expires_in_place_at_the_page_cap() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    connection.pragma_update(None, "page_size", 4096)?;
    install(&connection)?;
    let mut invocation = request(1, 60_000);
    invocation.operation = "Add".into();
    invocation.retry_until_ms = 60_000;
    let limits = ExecutionLimits::default();
    record_rpc_step(&connection, &invocation, &limits, 1, 1000)?;
    let owner = ClientId::new([255; 16])?;
    for sequence in 1..=31 {
        let mut retained = request(sequence, 60_000);
        retained.id = CommandId::new(owner, sequence)?;
        retained.operation = "__sys_existing".into();
        record(&connection, &retained, Vec::new())?;
    }
    let pages: u64 = connection.query_row("PRAGMA page_count", [], |row| row.get(0))?;
    connection.pragma_update(None, "max_page_count", pages)?;
    let (selection, minimum) = due_invocation(&connection, 1000)?.unwrap();
    let staged = stage_invocation_expiry(&connection, selection, minimum, 1000)?.unwrap();
    assert_eq!(staged.original.request_digest, invocation.request_digest);
    assert_eq!(staged.original.retry_until_ms, invocation.retry_until_ms);
    assert_eq!(staged.original.id, invocation.id);
    assert_eq!(staged.observe(&connection)?, None);

    connection.execute_batch("BEGIN")?;
    connection.execute(
        "UPDATE __sys_raft_receipts SET request_digest=?3 WHERE client_id=?1 AND sequence=?2",
        params![
            invocation.id.client.bytes().as_slice(),
            1_u64.to_be_bytes().as_slice(),
            [99_u8; 32].as_slice()
        ],
    )?;
    assert!(!staged.apply(&connection, 1000)?);
    assert!(matches!(
        staged.observe(&connection),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert!(lookup_rpc_identity(&connection, &invocation, &limits).is_err());
    connection.execute_batch("ROLLBACK")?;

    let staged = stage_invocation_expiry(&connection, selection, minimum, 1000)?.unwrap();
    connection.execute_batch("BEGIN")?;
    assert!(!staged.apply(&connection, 999)?);
    let staged = stage_invocation_expiry(&connection, selection, minimum, 1000)?.unwrap();
    assert!(staged.apply(&connection, 1000)?);
    connection.execute_batch("COMMIT")?;
    assert_eq!(
        staged.observe(&connection)?,
        Some(BindingSettlementOutcome::Interrupted)
    );
    let receipt = lookup_identity(&connection, &invocation, &limits)?.unwrap();
    assert_eq!(receipt.rpc, RpcReceiptState::Interrupted { step: 1 });
    assert_eq!(retained_count(&connection)?, 32);
    assert_eq!(client_count(&connection)?, 2);
    assert_eq!(client(&connection, owner)?, Some((31, 0)));
    assert_eq!(
        connection.query_row("PRAGMA page_count", [], |row| row.get::<_, u64>(0))?,
        pages
    );
    assert!(stage_invocation_expiry(&connection, selection, minimum, 1000)?.is_none());

    prune(&connection, invocation.id.client, 1, 60_001)?;
    assert_eq!(
        staged.observe(&connection)?,
        Some(BindingSettlementOutcome::Expired)
    );
    assert!(matches!(
        observe_invocation(&connection, invocation.id)?,
        InvocationObservation::Expired
    ));
    let untouched = CommandId::new(invocation.id.client, 2)?;
    assert!(matches!(
        observe_invocation(&connection, untouched)?,
        InvocationObservation::Absent
    ));
    Ok(())
}

#[test]
fn expired_invocation_prunes_completed_children_and_preserves_pending_work() -> anyhow::Result<()> {
    let mut connection = Connection::open_in_memory()?;
    install(&connection)?;
    crate::storage::raft_bindings::install(&connection)?;
    let command = request(1, 1000);
    let limits = ExecutionLimits::default();
    record_rpc_step(&connection, &command, &limits, 1, 900)?;
    let (selection, minimum) = due_invocation(&connection, 900)?.unwrap();
    connection.execute(
        "INSERT INTO __sys_raft_binding_intents
         (parent_client,parent_sequence,ordinal,format,fingerprint,body,phase,next_at)
         VALUES(?1,?2,?2,1,zeroblob(32),x'',3,900),
               (?1,?2,?3,1,zeroblob(32),x'',1,900)",
        params![
            command.id.client.bytes().as_slice(),
            1_u64.to_be_bytes().as_slice(),
            2_u64.to_be_bytes().as_slice()
        ],
    )?;

    let transaction = connection.transaction()?;
    prune(&transaction, command.id.client, 1, 1001)?;
    assert!(!settle_invocation(&transaction, selection, minimum, 1001)?);
    assert!(matches!(
        lookup_rpc_identity(&transaction, &command, &limits),
        Err(ExecutionError::Refused(CommandFailure::CommandExpired))
    ));
    assert!(record_rpc_step(&transaction, &command, &limits, 2, 900).is_err());
    let children: (u64, u8) = transaction.query_row(
        "SELECT count(*),min(phase) FROM __sys_raft_binding_intents",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    assert_eq!(children, (1, 1));
    transaction.commit()?;
    assert_eq!(client(&connection, command.id.client)?, Some((1, 1)));
    Ok(())
}

#[test]
fn settlement_observes_deadline_step_child_phase_and_original_minimum() -> anyhow::Result<()> {
    let db = Connection::open_in_memory()?;
    install(&db)?;
    db.execute_batch(
        "CREATE TABLE __sys_raft_binding_intents(parent_client,parent_sequence,format,phase);",
    )?;
    let mut invocation = request(1, 1000);
    invocation.durability = Durability::S3;
    let limits = ExecutionLimits::default();
    record_rpc_step(&db, &invocation, &limits, 1, 900)?;
    assert_eq!(invocation_summary(&db, 1)?, (1, Some(900)));
    assert!(invocation_summary(&db, 0).is_err());
    assert!(due_invocation(&db, 899)?.is_none());
    let (stale, minimum) = due_invocation(&db, 900)?.unwrap();
    assert_eq!(minimum, Durability::S3);
    assert!(record_rpc_step(&db, &invocation, &limits, 2, 901).is_err());
    record_rpc_step(&db, &invocation, &limits, 2, 900)?;
    let (current, _) = due_invocation(&db, 950)?.unwrap();
    assert!(settle_invocation(&db, current, minimum, 950).is_err());
    db.execute(
        "INSERT INTO __sys_raft_binding_intents VALUES(?1,?2,1,5)",
        params![
            invocation.id.client.bytes().as_slice(),
            1_u64.to_be_bytes().as_slice()
        ],
    )?;
    assert!(due_invocation(&db, 950)?.is_none());
    db.execute_batch("BEGIN")?;
    assert!(!settle_invocation(&db, stale, minimum, 950)?);
    assert!(!settle_invocation(&db, current, minimum, 899)?);
    assert!(!settle_invocation(&db, current, minimum, 950)?);
    assert!(settle_invocation(&db, current, Durability::Quorum, 950).is_err());
    db.execute("UPDATE __sys_raft_binding_intents SET phase=3", [])?;
    assert_eq!(due_invocation(&db, 950)?, Some((current, minimum)));
    assert!(settle_invocation(&db, current, minimum, 950)?);
    assert!(!settle_invocation(&db, current, minimum, 950)?);
    assert!(rpc_receipt(&db, &invocation, &limits, 2).is_err());
    assert!(record_rpc_step(&db, &invocation, &limits, 3, 900).is_err());
    assert!(complete_rpc(&db, &invocation, &limits, 2, vec![8]).is_err());
    let interrupted = preflight(&db, &invocation, &limits)?.unwrap();
    assert_eq!(
        interrupted.interruption(),
        Some(CommandFailure::Interrupted {
            command: invocation.id,
            checkpoints: 2
        })
    );
    assert_eq!(invocation_summary(&db, 1)?, (0, None));
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM __sys_raft_binding_intents",
            [],
            |row| row.get::<_, u64>(0)
        )?,
        0
    );
    db.execute_batch("COMMIT")?;
    Ok(())
}

const SOURCE_CLAIM: [u8; 32] = [32; 32];
const RESERVATION_DUE: u64 = 900;

fn binding(sequence: u64) -> CommandRequest {
    let mut request = request(sequence, 1000);
    let mut client = [9; 16];
    client[..4].copy_from_slice(b"RCB1");
    request.id = CommandId::new(ClientId::new(client).unwrap(), sequence).unwrap();
    request
}

#[test]
fn reserved_checkpoint_reuses_the_due_index_key_at_the_page_limit() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    connection.pragma_update(None, "page_size", 4096)?;
    install(&connection)?;
    let limits = ExecutionLimits::default();
    let first_due = 1_800_000_000_000;
    let reserved_due = first_due + 1_000_000;
    let retry_until = reserved_due + 100;
    let mut target = binding(1);
    target.retry_until_ms = retry_until;
    let maintenance = request(1, retry_until);

    connection.execute_batch("BEGIN")?;
    assert!(reserve_binding_sequence(
        &connection,
        &target,
        SOURCE_CLAIM,
        reserved_due,
        maintenance.id.client,
        &limits,
    )?);
    record(&connection, &maintenance, vec![1])?;
    assert_eq!(invocation_summary(&connection, 120)?, (0, None));
    assert!(due_invocation(&connection, reserved_due)?.is_none());
    assert!(matches!(
        reserve_binding_sequence(
            &connection,
            &target,
            SOURCE_CLAIM,
            reserved_due + 1,
            maintenance.id.client,
            &limits,
        ),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    // A full leaf of six-byte deadlines would split when adding a new key.
    let other_owners = 110;
    for offset in 0..other_owners {
        let mut other = request(1, retry_until);
        let client = ClientId::new(u128::from(offset + 1).to_be_bytes())?;
        other.id = CommandId::new(client, 1)?;
        record_rpc_step(&connection, &other, &limits, 1, first_due + offset)?;
    }
    connection.execute_batch("COMMIT")?;
    let page_count = || connection.query_row("PRAGMA page_count", [], |row| row.get::<_, u64>(0));
    assert_eq!(
        connection.query_row("PRAGMA freelist_count", [], |row| row.get::<_, u64>(0))?,
        0
    );
    let pages = page_count()?;
    connection.pragma_update(None, "max_page_count", pages)?;
    assert_eq!(
        invocation_summary(&connection, 120)?,
        (other_owners, Some(first_due))
    );

    connection.execute_batch("BEGIN")?;
    assert!(matches!(
        record_reserved_rpc_step(
            &connection,
            &target,
            SOURCE_CLAIM,
            &limits,
            reserved_due + 1
        ),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    record_reserved_rpc_step(&connection, &target, SOURCE_CLAIM, &limits, reserved_due)?;
    connection.execute_batch("COMMIT")?;
    assert_eq!(page_count()?, pages);
    assert_eq!(client(&connection, target.id.client)?, Some((1, 0)));
    assert_eq!(
        invocation_summary(&connection, 120)?,
        (other_owners + 1, Some(first_due))
    );
    assert_eq!(
        rpc_receipt(&connection, &target, &limits, 1)?.rpc,
        RpcReceiptState::Unfinished {
            step: 1,
            due: reserved_due
        }
    );
    Ok(())
}

#[test]
fn reserved_rpc_reuses_a_full_receipt_bank_and_rolls_back_with_business_sql() -> anyhow::Result<()>
{
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    connection.execute_batch("CREATE TABLE business(value); BEGIN")?;
    let target = binding(1);
    let maintenance = request(1, 2000);
    let limits = ExecutionLimits {
        max_retained_receipts: 3,
        max_client_identities: 2,
        ..Default::default()
    };
    assert!(matches!(
        preflight_binding_rpc(&connection, &target, SOURCE_CLAIM, &limits),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert!(reserve_binding_sequence(
        &connection,
        &target,
        SOURCE_CLAIM,
        RESERVATION_DUE,
        maintenance.id.client,
        &limits
    )?);
    record(&connection, &maintenance, vec![1])?;
    connection.execute_batch("COMMIT")?;
    let pages: u64 = connection.query_row("PRAGMA page_count", [], |row| row.get(0))?;
    connection.pragma_update(None, "max_page_count", pages)?;
    assert_eq!(client_count(&connection)?, limits.max_client_identities);
    assert_eq!(occupied_slots(&connection)?, limits.max_retained_receipts);
    assert!(matches!(
        preflight_identity(&connection, &target, &limits, None),
        Err(ExecutionError::Uncertain)
    ));
    assert!(matches!(
        preflight_binding_rpc(&connection, &target, [33; 32], &limits),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    let mut changed = target.clone();
    changed.retry_until_ms += 1;
    assert!(matches!(
        preflight_binding_rpc(&connection, &changed, SOURCE_CLAIM, &limits),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert!(!preflight_binding_rpc(
        &connection,
        &target,
        SOURCE_CLAIM,
        &limits
    )?);
    assert!(complete_reserved_rpc(&connection, &target, SOURCE_CLAIM, &limits, vec![7]).is_err());

    connection.execute_batch("BEGIN; INSERT INTO business VALUES(7)")?;
    complete_reserved_rpc(&connection, &target, SOURCE_CLAIM, &limits, vec![7])?;
    assert_eq!(client(&connection, target.id.client)?, Some((1, 0)));
    connection.execute_batch("ROLLBACK")?;
    assert_eq!(client(&connection, target.id.client)?, Some((0, 0)));
    assert!(lookup_identity(&connection, &target, &limits)?.is_none());
    assert!(observe_binding_reservation(
        &connection,
        &target,
        SOURCE_CLAIM,
        &limits,
        2
    )?);

    connection.execute_batch("BEGIN; INSERT INTO business VALUES(8)")?;
    complete_reserved_rpc(&connection, &target, SOURCE_CLAIM, &limits, vec![8])?;
    connection.execute_batch("COMMIT")?;
    assert!(preflight_binding_rpc(
        &connection,
        &target,
        SOURCE_CLAIM,
        &limits
    )?);
    let receipt = preflight(&connection, &target, &limits)?.unwrap();
    assert_eq!(receipt.result, vec![8]);
    assert_eq!(receipt.rpc, RpcReceiptState::Completed);
    assert_eq!(client_count(&connection)?, limits.max_client_identities);
    assert_eq!(
        occupied_slots(&connection)?,
        limits.max_retained_receipts - 1
    );
    assert_eq!(
        connection.query_row("PRAGMA page_count", [], |row| row.get::<_, u64>(0))?,
        pages
    );
    assert_eq!(
        connection.query_row("SELECT count(*) FROM business", [], |row| row
            .get::<_, usize>(0))?,
        1
    );
    Ok(())
}

#[test]
fn reserved_rpc_checkpoint_can_only_reuse_its_slot_once() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    let target = binding(1);
    let maintenance = request(1, 2000);
    let limits = ExecutionLimits {
        max_retained_receipts: 3,
        max_client_identities: 2,
        ..Default::default()
    };
    connection.execute_batch("BEGIN")?;
    assert!(reserve_binding_sequence(
        &connection,
        &target,
        SOURCE_CLAIM,
        RESERVATION_DUE,
        maintenance.id.client,
        &limits
    )?);
    record(&connection, &maintenance, vec![1])?;
    connection.execute_batch("COMMIT; BEGIN")?;
    assert_eq!(occupied_slots(&connection)?, limits.max_retained_receipts);
    assert!(matches!(
        record_reserved_rpc_step(&connection, &target, [33; 32], &limits, 900),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    record_reserved_rpc_step(&connection, &target, SOURCE_CLAIM, &limits, 900)?;
    let absent_owner = ClientId::new([42; 16])?;
    assert!(matches!(
        reserve_owner_identity(&connection, absent_owner, limits.max_client_identities),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    connection.execute_batch("ROLLBACK; BEGIN")?;
    assert!(observe_binding_reservation(
        &connection,
        &target,
        SOURCE_CLAIM,
        &limits,
        2
    )?);
    assert_eq!(client(&connection, target.id.client)?, Some((0, 0)));
    record_reserved_rpc_step(&connection, &target, SOURCE_CLAIM, &limits, 900)?;
    assert_eq!(client(&connection, target.id.client)?, Some((1, 0)));
    assert_eq!(retained_count(&connection)?, 2);
    assert_eq!(occupied_slots(&connection)?, limits.max_retained_receipts);
    reserve_owner_identity(
        &connection,
        maintenance.id.client,
        limits.max_client_identities,
    )?;
    assert!(matches!(
        preflight_binding_rpc(&connection, &target, SOURCE_CLAIM, &limits),
        Err(ExecutionError::Uncertain)
    ));
    assert!(record_reserved_rpc_step(&connection, &target, SOURCE_CLAIM, &limits, 901).is_err());
    assert_eq!(
        rpc_receipt(&connection, &target, &limits, 1)?.rpc,
        RpcReceiptState::Unfinished { step: 1, due: 900 }
    );
    connection.execute_batch("COMMIT; BEGIN")?;
    record_rpc_step(&connection, &target, &limits, 2, 900)?;
    complete_rpc(&connection, &target, &limits, 2, vec![9])?;
    connection.execute_batch("COMMIT")?;
    assert!(preflight_binding_rpc(
        &connection,
        &target,
        SOURCE_CLAIM,
        &limits
    )?);
    assert_eq!(occupied_slots(&connection)?, 2);
    assert_eq!(
        lookup_identity(&connection, &target, &limits)?
            .unwrap()
            .result,
        vec![9]
    );
    Ok(())
}

#[test]
fn armed_recovery_interrupts_the_original_child_at_the_page_ceiling() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    connection.execute_batch("PRAGMA page_size=4096")?;
    install(&connection)?;
    let child = CommandRequest {
        operation: "Add".into(),
        contract_digest: [0; 32],
        request_digest: [0; 32],
        retry_until_ms: 60_000,
        ..binding(1)
    };
    let owner = ClientId::new([255; 16])?;
    let limits = ExecutionLimits {
        max_retained_receipts: 33,
        max_client_identities: 2,
        ..Default::default()
    };
    connection.execute_batch("BEGIN")?;
    record_rpc_step(&connection, &child, &limits, 1, 1000)?;
    for sequence in 1..=31 {
        let existing = CommandRequest {
            id: CommandId::new(owner, sequence)?,
            operation: "__sys_existing".into(),
            ..child.clone()
        };
        record(&connection, &existing, Vec::new())?;
    }
    connection.execute_batch("COMMIT")?;
    assert_eq!(occupied_slots(&connection)?, limits.max_retained_receipts);
    assert_eq!(client_count(&connection)?, limits.max_client_identities);
    let pages = |db: &Connection| db.query_row("PRAGMA page_count", [], |row| row.get::<_, u64>(0));
    let page_limit = pages(&connection)?;
    connection.pragma_update(None, "max_page_count", page_limit)?;

    connection.execute_batch("BEGIN")?;
    assert!(matches!(
        settle_binding_reservation(
            &connection,
            &child,
            SOURCE_CLAIM,
            BindingReservationDecision::Armed,
            &limits,
            999,
        ),
        Err(ExecutionError::Busy)
    ));
    let (selection, minimum) = due_invocation(&connection, 1000)?.unwrap();
    assert!(settle_invocation(&connection, selection, minimum, 1000)?);
    let outer = CommandRequest {
        id: CommandId::new(owner, 32)?,
        operation: SETTLE_INVOCATION.into(),
        ..child.clone()
    };
    let error = record(&connection, &outer, vec![1]).unwrap_err();
    assert_eq!(
        error
            .downcast_ref::<rusqlite::Error>()
            .and_then(rusqlite::Error::sqlite_error_code),
        Some(rusqlite::ErrorCode::DiskFull)
    );
    if !connection.is_autocommit() {
        connection.execute_batch("ROLLBACK")?;
    }
    assert_eq!(client(&connection, owner)?, Some((31, 0)));
    assert_eq!(
        rpc_receipt(&connection, &child, &limits, 1)?.rpc,
        RpcReceiptState::Unfinished { step: 1, due: 1000 }
    );

    // Exact retirement uses the original row and the existing writer grant.
    connection.execute_batch("BEGIN")?;
    assert!(settle_binding_reservation(
        &connection,
        &child,
        SOURCE_CLAIM,
        BindingReservationDecision::Armed,
        &limits,
        1000,
    )?);
    connection.execute_batch("COMMIT")?;
    assert_eq!(
        observe_binding_settlement(
            &connection,
            &child,
            SOURCE_CLAIM,
            BindingReservationDecision::Armed,
            &limits,
            2
        )?,
        Some(BindingSettlementOutcome::Interrupted)
    );
    assert_eq!(
        lookup_rpc_identity(&connection, &child, &limits)?
            .unwrap()
            .rpc,
        RpcReceiptState::Interrupted { step: 1 }
    );
    assert_eq!(pages(&connection)?, page_limit);
    assert_eq!(client(&connection, owner)?, Some((31, 0)));
    assert_eq!(
        occupied_slots(&connection)?,
        limits.max_retained_receipts - 1
    );
    Ok(())
}

#[test]
fn binding_seal_consumes_sequence_without_success_or_business_execution() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    connection
        .execute_batch("CREATE TABLE business(value); INSERT INTO business VALUES(0); BEGIN")?;
    let original = binding(1);
    let limits = ExecutionLimits::default();
    assert!(reserve_binding_sequence(
        &connection,
        &original,
        SOURCE_CLAIM,
        RESERVATION_DUE,
        request(1, 2000).id.client,
        &limits,
    )?);
    assert!(settle_binding_reservation(
        &connection,
        &original,
        SOURCE_CLAIM,
        BindingReservationDecision::Armed,
        &limits,
        1000,
    )?);
    assert_eq!(client(&connection, original.id.client)?, Some((1, 0)));
    assert_eq!(
        observe_binding_retirement(&connection, &original, SOURCE_CLAIM, &limits, 2, false)?,
        Some(BindingSequenceState::Retained)
    );
    let wrong_claim = [31; 32];
    assert!(matches!(
        observe_binding_retirement(&connection, &original, wrong_claim, &limits, 2, true),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert!(matches!(
        seal_binding_sequence(
            &connection,
            &original,
            wrong_claim,
            request(1, 2000).id.client,
            &limits,
        ),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert_eq!(retained_count(&connection)?, 1);
    assert_eq!(
        connection
            .execute(
                "UPDATE __sys_raft_receipts SET binding_reservation=NULL",
                []
            )
            .unwrap_err()
            .sqlite_error_code(),
        Some(rusqlite::ErrorCode::ConstraintViolation)
    );
    assert!(matches!(
        lookup_identity(&connection, &original, &limits),
        Err(ExecutionError::Uncertain)
    ));
    assert_eq!(
        seal_binding_sequence(
            &connection,
            &original,
            SOURCE_CLAIM,
            request(1, 2000).id.client,
            &limits
        )?,
        BindingSequenceState::Retained
    );
    assert!(preflight(&connection, &binding(2), &limits)?.is_none());
    let mut conflicting = original.clone();
    conflicting.request_digest[0] ^= 1;
    assert!(matches!(
        seal_binding_sequence(
            &connection,
            &conflicting,
            SOURCE_CLAIM,
            request(1, 2000).id.client,
            &limits
        ),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert!(matches!(
        seal_binding_sequence(
            &connection,
            &binding(3),
            SOURCE_CLAIM,
            request(1, 2000).id.client,
            &limits
        ),
        Err(ExecutionError::Refused(CommandFailure::SequenceGap {
            next: 2
        }))
    ));
    assert_eq!(
        connection.query_row("SELECT value FROM business", [], |row| row.get::<_, u64>(0))?,
        0
    );
    connection.execute_batch("COMMIT")?;
    Ok(())
}

#[test]
fn binding_seal_preserves_complete_partial_and_expired_outcomes() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    connection.execute_batch("BEGIN")?;
    let limits = ExecutionLimits::default();
    let original = binding(1);
    record(&connection, &original, vec![7, 8])?;
    assert_eq!(
        seal_binding_sequence(
            &connection,
            &original,
            SOURCE_CLAIM,
            request(1, 2000).id.client,
            &limits
        )?,
        BindingSequenceState::Retained
    );
    assert_eq!(
        lookup_identity(&connection, &original, &limits)?
            .unwrap()
            .result(),
        &[7, 8]
    );
    let partial = binding(2);
    record_rpc_step(&connection, &partial, &limits, 1, 900)?;
    assert_eq!(
        observe_binding_retirement(&connection, &partial, SOURCE_CLAIM, &limits, 2, false)?,
        None
    );
    assert_eq!(
        observe_binding_retirement(&connection, &partial, SOURCE_CLAIM, &limits, 2, true)?,
        Some(BindingSequenceState::Retained)
    );
    assert_eq!(
        seal_binding_sequence(
            &connection,
            &partial,
            SOURCE_CLAIM,
            request(1, 2000).id.client,
            &limits
        )?,
        BindingSequenceState::Retained
    );
    assert_eq!(
        lookup_rpc_identity(&connection, &partial, &limits)?
            .unwrap()
            .unfinished_step(),
        Some(1)
    );
    assert!(matches!(
        lookup_identity(&connection, &partial, &limits),
        Err(ExecutionError::Uncertain)
    ));
    for mutated in [
        CommandRequest {
            durability: Durability::S3,
            ..original.clone()
        },
        CommandRequest {
            retry_until_ms: 1001,
            ..original.clone()
        },
    ] {
        assert!(matches!(
            seal_binding_sequence(
                &connection,
                &mutated,
                SOURCE_CLAIM,
                request(1, 2000).id.client,
                &limits
            ),
            Err(ExecutionError::Refused(CommandFailure::CommandConflict))
        ));
    }
    prune(&connection, original.id.client, 1, 1001)?;
    assert_eq!(
        observe_binding_retirement(&connection, &original, SOURCE_CLAIM, &limits, 2, false)?,
        None
    );
    assert_eq!(
        observe_binding_retirement(&connection, &original, SOURCE_CLAIM, &limits, 2, true)?,
        Some(BindingSequenceState::Expired)
    );
    assert_eq!(
        seal_binding_sequence(
            &connection,
            &original,
            SOURCE_CLAIM,
            request(1, 2000).id.client,
            &limits
        )?,
        BindingSequenceState::Expired
    );
    assert!(matches!(
        lookup_identity(&connection, &original, &limits),
        Err(ExecutionError::Refused(CommandFailure::CommandExpired))
    ));
    connection.execute_batch("COMMIT")?;
    Ok(())
}

#[test]
fn binding_reservation_accounts_for_both_receipts_owner_slot_and_clients_before_writing(
) -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    connection.execute_batch("BEGIN")?;
    let target = binding(1);
    let maintenance = request(1, 2000).id.client;
    for (max_retained_receipts, max_client_identities) in [(2, 2), (3, 1)] {
        let limits = ExecutionLimits {
            max_retained_receipts,
            max_client_identities,
            ..Default::default()
        };
        assert!(matches!(
            reserve_binding_sequence(
                &connection,
                &target,
                [71; 32],
                RESERVATION_DUE,
                maintenance,
                &limits
            ),
            Err(ExecutionError::Refused(CommandFailure::Overloaded))
        ));
        assert_eq!(client_count(&connection)?, 0);
        assert_eq!(occupied_slots(&connection)?, 0);
    }
    let mut unrelated = request(1, 2000);
    unrelated.id = CommandId::new(ClientId::new([12; 16])?, 1)?;
    record(&connection, &target, vec![1])?;
    record(&connection, &unrelated, vec![2])?;
    let limits = ExecutionLimits {
        max_retained_receipts: 5,
        max_client_identities: 2,
        ..Default::default()
    };
    assert!(matches!(
        reserve_binding_sequence(
            &connection,
            &binding(2),
            [71; 32],
            RESERVATION_DUE,
            maintenance,
            &limits
        ),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    assert_eq!(client(&connection, target.id.client)?, Some((1, 0)));
    assert_eq!(occupied_slots(&connection)?, 2);
    connection.execute_batch("ROLLBACK")?;
    Ok(())
}

#[test]
fn armed_binding_seals_resident_rows_at_full_client_receipt_and_page_capacity() -> anyhow::Result<()>
{
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    connection.execute_batch("CREATE TABLE pressure(payload BLOB)")?;
    let limits = ExecutionLimits {
        max_retained_receipts: 3,
        max_client_identities: 2,
        ..Default::default()
    };
    let target = binding(1);
    let claim = [71; 32];
    let maintenance = request(1, 2000).id.client;
    connection.execute_batch("BEGIN")?;
    assert!(reserve_binding_sequence(
        &connection,
        &target,
        claim,
        RESERVATION_DUE,
        maintenance,
        &limits
    )?);
    assert!(!reserve_binding_sequence(
        &connection,
        &target,
        claim,
        RESERVATION_DUE,
        maintenance,
        &limits
    )?);
    assert_eq!(client(&connection, target.id.client)?, Some((0, 0)));
    assert_eq!(retained_count(&connection)?, 1);
    assert!(lookup_identity(&connection, &target, &limits)?.is_none());
    assert!(lookup_rpc_identity(&connection, &target, &limits)?.is_none());
    assert!(observe_binding_retirement(&connection, &target, claim, &limits, 2, true)?.is_none());
    assert!(matches!(
        preflight_identity(&connection, &target, &limits, Some(maintenance)),
        Err(ExecutionError::Uncertain)
    ));
    let outer = request(1, 2000);
    assert!(preflight(&connection, &outer, &limits)?.is_none());
    record(&connection, &outer, vec![7])?;
    let changed_claim = [72; 32];
    assert!(matches!(
        reserve_binding_sequence(
            &connection,
            &target,
            changed_claim,
            RESERVATION_DUE,
            maintenance,
            &limits
        ),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert_eq!(occupied_slots(&connection)?, limits.max_retained_receipts);
    assert_eq!(client_count(&connection)?, limits.max_client_identities);
    let plan = crate::raft::receipt_maintenance::plan(
        &connection,
        3000,
        crate::raft::receipt_maintenance::ReceiptMaintenanceLimits::default(),
        None,
    )?;
    assert_eq!(plan.reclaimed_slots(), 0);
    connection.execute_batch("COMMIT")?;

    let pages: u64 = connection.query_row("PRAGMA page_count", [], |row| row.get(0))?;
    connection.pragma_update(None, "max_page_count", pages)?;
    let pressure = connection
        .execute("INSERT INTO pressure VALUES(zeroblob(1 << 20))", [])
        .unwrap_err();
    assert_eq!(
        pressure.sqlite_error_code(),
        Some(rusqlite::ErrorCode::DiskFull)
    );
    assert!(observe_binding_reservation(
        &connection,
        &target,
        claim,
        &limits,
        2
    )?);
    assert!(matches!(
        observe_binding_reservation(&connection, &target, changed_claim, &limits, 2),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    let receipt_pages = |db: &Connection| {
        db.query_row(
            "SELECT sum(pgsize) FROM dbstat
             WHERE name IN ('__sys_raft_receipts','__sys_raft_clients','__sys_raft_receipts_due')",
            [],
            |row| row.get::<_, u64>(0),
        )
    };
    let before = receipt_pages(&connection)?;
    connection.execute_batch("BEGIN")?;
    assert_eq!(
        observe_binding_settlement(
            &connection,
            &target,
            claim,
            BindingReservationDecision::Armed,
            &limits,
            2
        )?,
        None
    );
    assert!(matches!(
        seal_binding_sequence(&connection, &target, claim, maintenance, &limits),
        Err(ExecutionError::Refused(
            CommandFailure::UnsupportedCapability
        ))
    ));
    assert!(matches!(
        settle_binding_reservation(
            &connection,
            &target,
            changed_claim,
            BindingReservationDecision::Armed,
            &limits,
            1000,
        ),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert!(settle_binding_reservation(
        &connection,
        &target,
        claim,
        BindingReservationDecision::Armed,
        &limits,
        1000,
    )?);
    assert!(!settle_binding_reservation(
        &connection,
        &target,
        claim,
        BindingReservationDecision::Armed,
        &limits,
        1000,
    )?);
    assert_eq!(client(&connection, target.id.client)?, Some((1, 0)));
    assert_eq!(
        observe_binding_settlement(
            &connection,
            &target,
            claim,
            BindingReservationDecision::Armed,
            &limits,
            2
        )?,
        Some(BindingSettlementOutcome::Sealed)
    );
    assert!(observe_binding_settlement(
        &connection,
        &target,
        changed_claim,
        BindingReservationDecision::Armed,
        &limits,
        2
    )
    .is_err());
    assert!(observe_binding_settlement(
        &connection,
        &target,
        claim,
        BindingReservationDecision::AbortedBeforeArm,
        &limits,
        2
    )
    .is_err());
    assert_eq!(
        observe_binding_retirement(&connection, &target, claim, &limits, 2, true)?,
        Some(BindingSequenceState::Retained)
    );
    assert!(matches!(
        lookup_identity(&connection, &target, &limits),
        Err(ExecutionError::Uncertain)
    ));
    assert_eq!(
        occupied_slots(&connection)?,
        limits.max_retained_receipts - 1
    );
    assert_eq!(client_count(&connection)?, limits.max_client_identities);
    connection.execute_batch("COMMIT")?;
    assert_eq!(receipt_pages(&connection)?, before);
    assert_eq!(
        connection.query_row("PRAGMA page_count", [], |row| row.get::<_, u64>(0))?,
        pages
    );
    connection.execute_batch("BEGIN")?;
    prune(&connection, target.id.client, 1, target.retry_until_ms + 1)?;
    assert_eq!(
        observe_binding_settlement(
            &connection,
            &target,
            claim,
            BindingReservationDecision::Armed,
            &limits,
            2,
        )?,
        Some(BindingSettlementOutcome::Expired)
    );
    assert!(observe_binding_settlement(
        &connection,
        &target,
        claim,
        BindingReservationDecision::AbortedBeforeArm,
        &limits,
        2,
    )
    .is_err());
    connection.execute_batch("COMMIT")?;
    Ok(())
}

#[test]
fn prearm_abort_recovers_a_client_slot_and_preserves_an_existing_floor() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    connection.pragma_update(None, "page_size", 512)?;
    install(&connection)?;
    connection.execute_batch("CREATE TABLE pressure(payload BLOB)")?;
    connection.execute_batch("BEGIN")?;
    let full_limits = ExecutionLimits {
        max_retained_receipts: 3,
        max_client_identities: 2,
        ..Default::default()
    };
    let target = binding(1);
    let claim = [81; 32];
    let replacement = [82; 32];
    let original_receipt = request(1, 2000);
    let maintenance = original_receipt.id.client;
    assert!(reserve_binding_sequence(
        &connection,
        &target,
        claim,
        RESERVATION_DUE,
        maintenance,
        &full_limits,
    )?);
    record(&connection, &original_receipt, vec![1])?;
    connection.execute_batch("COMMIT")?;
    assert_eq!(
        occupied_slots(&connection)?,
        full_limits.max_retained_receipts
    );
    assert_eq!(
        client_count(&connection)?,
        full_limits.max_client_identities
    );
    let pages: u32 = connection.pragma_query_value(None, "page_count", |row| row.get(0))?;
    let previous_cap: u32 =
        connection.pragma_query_value(None, "max_page_count", |row| row.get(0))?;
    connection.pragma_update(None, "max_page_count", pages)?;
    assert_eq!(
        connection
            .execute("INSERT INTO pressure VALUES(zeroblob(1 << 20))", [])
            .unwrap_err()
            .sqlite_error_code(),
        Some(rusqlite::ErrorCode::DiskFull)
    );
    assert!(observe_binding_reservation(
        &connection,
        &target,
        claim,
        &full_limits,
        2
    )?);
    let mut conflicting = target.clone();
    conflicting.request_digest = [99; 32];
    assert!(matches!(
        observe_binding_reservation(&connection, &conflicting, claim, &full_limits, 2),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));

    connection.execute_batch("BEGIN")?;
    assert!(settle_binding_reservation(
        &connection,
        &target,
        claim,
        BindingReservationDecision::AbortedBeforeArm,
        &full_limits,
        1000,
    )?);
    assert!(!settle_binding_reservation(
        &connection,
        &target,
        claim,
        BindingReservationDecision::AbortedBeforeArm,
        &full_limits,
        1000,
    )?);
    assert_eq!(client(&connection, target.id.client)?, None);
    assert_eq!(
        observe_binding_settlement(
            &connection,
            &target,
            claim,
            BindingReservationDecision::AbortedBeforeArm,
            &full_limits,
            2
        )?,
        Some(BindingSettlementOutcome::AbortedBeforeArm)
    );
    assert!(observe_binding_settlement(
        &connection,
        &target,
        claim,
        BindingReservationDecision::Armed,
        &full_limits,
        2
    )
    .is_err());
    assert_eq!(occupied_slots(&connection)?, 1);
    assert_eq!(client_count(&connection)?, 1);
    assert!(lookup_identity(&connection, &target, &full_limits)?.is_none());
    assert_eq!(
        lookup_identity(&connection, &original_receipt, &full_limits)?
            .unwrap()
            .result,
        vec![1]
    );
    connection.execute_batch("COMMIT")?;
    assert_eq!(
        connection.pragma_query_value(None, "page_count", |row| row.get::<_, u32>(0))?,
        pages
    );

    connection.pragma_update(None, "max_page_count", previous_cap)?;
    connection.execute_batch("BEGIN")?;
    let limits = ExecutionLimits::default();
    assert!(reserve_binding_sequence(
        &connection,
        &target,
        replacement,
        RESERVATION_DUE,
        maintenance,
        &limits
    )?);
    record(&connection, &request(2, 2000), vec![1])?;
    assert!(matches!(
        settle_binding_reservation(
            &connection,
            &target,
            claim,
            BindingReservationDecision::AbortedBeforeArm,
            &limits,
            1000,
        ),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert!(settle_binding_reservation(
        &connection,
        &target,
        replacement,
        BindingReservationDecision::Armed,
        &limits,
        1000,
    )?);
    let second = binding(2);
    assert!(reserve_binding_sequence(
        &connection,
        &second,
        claim,
        RESERVATION_DUE,
        maintenance,
        &limits
    )?);
    record(&connection, &request(3, 2000), vec![1])?;
    assert!(settle_binding_reservation(
        &connection,
        &second,
        claim,
        BindingReservationDecision::AbortedBeforeArm,
        &limits,
        1000,
    )?);
    assert_eq!(client(&connection, target.id.client)?, Some((1, 0)));
    assert_eq!(occupied_slots(&connection)?, 4);
    assert!(preflight_identity(&connection, &second, &limits, Some(maintenance))?.is_none());
    connection.execute_batch("COMMIT")?;
    Ok(())
}

#[test]
fn binding_observation_proves_terminal_identity_at_full_capacity() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    let limits = ExecutionLimits {
        max_retained_receipts: 1,
        max_client_identities: 1,
        ..Default::default()
    };
    let original = binding(1);
    assert!(matches!(
        observe_binding_retirement(&connection, &original, SOURCE_CLAIM, &limits, 1, true),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert!(
        observe_binding_retirement(&connection, &original, SOURCE_CLAIM, &limits, 2, true).is_err()
    );
    install(&connection)?;
    record(&connection, &original, vec![3])?;
    assert!(matches!(
        preflight(&connection, &request(1, 2000), &limits),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    assert_eq!(
        observe_binding_retirement(&connection, &original, SOURCE_CLAIM, &limits, 2, false)?,
        Some(BindingSequenceState::Retained)
    );
    assert_eq!(
        observe_binding_settlement(
            &connection,
            &original,
            SOURCE_CLAIM,
            BindingReservationDecision::Armed,
            &limits,
            2
        )?,
        Some(BindingSettlementOutcome::OriginalReceipt)
    );
    connection.execute_batch("BEGIN")?;
    assert!(!settle_binding_reservation(
        &connection,
        &original,
        SOURCE_CLAIM,
        BindingReservationDecision::Armed,
        &limits,
        1000,
    )?);
    assert_eq!(
        lookup_identity(&connection, &original, &limits)?
            .unwrap()
            .result,
        vec![3]
    );
    connection.execute_batch("COMMIT")?;
    assert!(matches!(
        observe_binding_retirement(&connection, &binding(2), SOURCE_CLAIM, &limits, 2, true),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    for conflicting in [
        CommandRequest {
            request_digest: [99; 32],
            ..original.clone()
        },
        CommandRequest {
            retry_until_ms: original.retry_until_ms + 1,
            ..original.clone()
        },
        CommandRequest {
            durability: Durability::S3,
            ..original.clone()
        },
    ] {
        assert!(matches!(
            observe_binding_retirement(&connection, &conflicting, SOURCE_CLAIM, &limits, 2, true),
            Err(ExecutionError::Refused(CommandFailure::CommandConflict))
        ));
    }
    assert_eq!(client_count(&connection)?, 1);
    assert_eq!(retained_count(&connection)?, 1);
    Ok(())
}

#[test]
fn binding_observation_checks_idle_writer_for_expired_and_unfinished_at_full_capacity(
) -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    let limits = ExecutionLimits {
        max_retained_receipts: 2,
        max_client_identities: 1,
        ..Default::default()
    };
    install(&connection)?;
    let expired = binding(1);
    let unfinished = binding(2);
    record(&connection, &expired, vec![3])?;
    record_rpc_step(&connection, &unfinished, &limits, 1, 900)?;
    prune(&connection, expired.id.client, 1, 1001)?;
    assert_eq!(occupied_slots(&connection)?, limits.max_retained_receipts);
    assert_eq!(client_count(&connection)?, limits.max_client_identities);

    for (original, state) in [
        (&expired, BindingSequenceState::Expired),
        (&unfinished, BindingSequenceState::Retained),
    ] {
        assert_eq!(
            observe_binding_retirement(&connection, original, SOURCE_CLAIM, &limits, 3, false)?,
            None
        );
        assert_eq!(
            observe_binding_retirement(&connection, original, SOURCE_CLAIM, &limits, 3, true)?,
            Some(state)
        );
    }
    let mut wrong = unfinished.clone();
    wrong.request_digest = [41; 32];
    assert!(matches!(
        observe_binding_retirement(&connection, &wrong, SOURCE_CLAIM, &limits, 3, true),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert!(matches!(
        observe_binding_retirement(&connection, &binding(3), SOURCE_CLAIM, &limits, 3, true),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert_eq!(client(&connection, expired.id.client)?, Some((2, 1)));
    assert_eq!(retained_count(&connection)?, 1);
    Ok(())
}

#[test]
fn vacant_binding_abort_proves_no_entry_and_retirement_refuses_at_full_capacity(
) -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    connection.pragma_update(None, "page_size", 512)?;
    install(&connection)?;
    let maintenance = request(1, 2000);
    record(&connection, &maintenance, vec![1])?;
    let retained = binding(1);
    record(&connection, &retained, vec![13, 0, 255])?;
    let resident_next = binding(2);
    let mut virgin = binding(1);
    let mut virgin_client = virgin.id.client.bytes();
    virgin_client[15] ^= 1;
    virgin.id = CommandId::new(ClientId::new(virgin_client)?, 1)?;
    let limits = ExecutionLimits {
        max_retained_receipts: 2,
        max_client_identities: 2,
        ..Default::default()
    };
    assert_eq!(occupied_slots(&connection)?, limits.max_retained_receipts);
    assert_eq!(client_count(&connection)?, limits.max_client_identities);
    let free: u32 = connection.pragma_query_value(None, "freelist_count", |row| row.get(0))?;
    for page in 0..free {
        connection.execute_batch(&format!("CREATE TABLE vacancy_pressure_{page}(v)"))?;
    }
    assert_eq!(
        connection.pragma_query_value(None, "freelist_count", |row| row.get::<_, u32>(0))?,
        0
    );
    let pages: u32 = connection.pragma_query_value(None, "page_count", |row| row.get(0))?;
    connection.pragma_update(None, "max_page_count", pages)?;
    let before = connection.total_changes();
    connection.execute_batch("BEGIN")?;
    for original in [&virgin, &resident_next] {
        assert_eq!(
            observe_binding_settlement(
                &connection,
                original,
                SOURCE_CLAIM,
                BindingReservationDecision::AbortedBeforeArm,
                &limits,
                2,
            )?,
            Some(BindingSettlementOutcome::AbortedBeforeArm)
        );
        assert!(!settle_binding_reservation(
            &connection,
            original,
            SOURCE_CLAIM,
            BindingReservationDecision::AbortedBeforeArm,
            &limits,
            1000,
        )?);
        for refusal in [
            observe_binding_settlement(
                &connection,
                original,
                SOURCE_CLAIM,
                BindingReservationDecision::Armed,
                &limits,
                2,
            )
            .unwrap_err(),
            settle_binding_reservation(
                &connection,
                original,
                SOURCE_CLAIM,
                BindingReservationDecision::Armed,
                &limits,
                1000,
            )
            .unwrap_err(),
            observe_binding_retirement(&connection, original, SOURCE_CLAIM, &limits, 2, true)
                .unwrap_err(),
            seal_binding_sequence(
                &connection,
                original,
                SOURCE_CLAIM,
                maintenance.id.client,
                &limits,
            )
            .unwrap_err(),
        ] {
            assert!(matches!(
                refusal,
                ExecutionError::Refused(CommandFailure::CommandConflict)
            ));
        }
        assert!(lookup_identity(&connection, original, &limits)?.is_none());
    }
    connection.execute_batch("COMMIT")?;
    assert_eq!(connection.total_changes(), before);
    assert_eq!(client(&connection, virgin.id.client)?, None);
    assert_eq!(client(&connection, resident_next.id.client)?, Some((1, 0)));
    assert_eq!(
        lookup_identity(&connection, &retained, &limits)?
            .unwrap()
            .result,
        vec![13, 0, 255]
    );
    assert_eq!(occupied_slots(&connection)?, limits.max_retained_receipts);
    assert_eq!(client_count(&connection)?, limits.max_client_identities);
    assert_eq!(
        connection.pragma_query_value(None, "page_count", |row| row.get::<_, u32>(0))?,
        pages
    );
    Ok(())
}

#[test]
fn binding_confirmation_pins_expired_receipts_until_proven_cleanup() -> anyhow::Result<()> {
    let db = Connection::open_in_memory()?;
    install(&db)?;
    use crate::storage::raft_binding_recovery::{ClaimOutcome, ReceiptReference, SETTLE};
    let mut original = request(1, 1000);
    original.operation = SETTLE.into();
    db.execute_batch("BEGIN")?;
    record_pinned_binding_recovery(&db, &original, vec![1])?;
    db.execute_batch("COMMIT")?;
    assert!(matches!(
        prune(&db, original.id.client, 1, 1001),
        Err(ExecutionError::RetentionNotExpired)
    ));
    assert_eq!(client(&db, original.id.client)?, Some((1, 0)));
    assert_eq!(
        lookup_identity(&db, &original, &ExecutionLimits::default())?
            .unwrap()
            .result(),
        [1]
    );
    db.execute_batch("BEGIN")?;
    release_binding_recovery_pin(
        &db,
        &ReceiptReference {
            client: original.id.client.bytes(),
            sequence: original.id.sequence(),
            retry_until_ms: original.retry_until_ms,
            durability: 1,
            candidate_lost: false,
            outcome: ClaimOutcome::BeforeDispatch,
        },
        SETTLE,
        original.request_digest,
        1,
    )?;
    db.execute_batch("COMMIT")?;
    prune(&db, original.id.client, 1, 1001)?;
    assert_eq!(client(&db, original.id.client)?, Some((1, 1)));
    Ok(())
}

#[test]
fn unused_private_floor_releases_at_the_page_cap() -> anyhow::Result<()> {
    use anyhow::Context;

    let connection = Connection::open_in_memory()?;
    connection.execute_batch("PRAGMA page_size=4096;")?;
    install(&connection)?;
    let owner = ClientId::new([9; 16])?;
    let first = request(1, 2000);
    let mut second = request(1, 2000);
    second.id = CommandId::new(ClientId::new([7; 16])?, 1)?;
    let mut outsider = request(1, 2000);
    outsider.id = CommandId::new(ClientId::new([10; 16])?, 1)?;
    let limits = ExecutionLimits {
        max_client_identities: 3,
        max_retained_receipts: 4,
        ..Default::default()
    };

    connection.execute_batch("BEGIN")?;
    record_rpc_step(&connection, &first, &limits, 1, 900)?;
    reserve_owner_identity(&connection, owner, limits.max_client_identities)?;
    assert_eq!(client(&connection, owner)?, Some((0, 0)));
    assert_eq!(retained_count(&connection)?, 1);
    connection.execute_batch("ROLLBACK; BEGIN")?;
    assert_eq!(client(&connection, owner)?, None);
    assert_eq!(retained_count(&connection)?, 0);

    record_rpc_step(&connection, &first, &limits, 1, 900)?;
    reserve_owner_identity(&connection, owner, limits.max_client_identities)?;
    record_rpc_step(&connection, &second, &limits, 1, 950)?;
    reserve_owner_identity(&connection, owner, limits.max_client_identities)?;
    connection.execute_batch("COMMIT")?;
    assert_eq!(retained_count(&connection)?, 2);
    assert_eq!(occupied_slots(&connection)?, limits.max_retained_receipts);
    assert_eq!(client_count(&connection)?, limits.max_client_identities);
    assert!(matches!(
        preflight_identity(&connection, &outsider, &limits, Some(owner)),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));

    let pages: u32 = connection.query_row("PRAGMA page_count", [], |row| row.get(0))?;
    connection.pragma_update(None, "max_page_count", pages)?;
    assert_eq!(
        connection.query_row("PRAGMA freelist_count", [], |row| row.get::<_, u32>(0))?,
        0
    );
    connection.execute_batch("BEGIN")?;
    complete_rpc(&connection, &first, &limits, 1, vec![1])
        .context("complete first RPC at the cap")?;
    release_unused_owner_identity(&connection, owner)
        .context("release private floor at the cap")?;
    assert_eq!(client(&connection, owner)?, Some((0, 0)));
    connection.execute_batch("COMMIT")?;

    let (selection, minimum) = due_invocation(&connection, 950)?.unwrap();
    let settle = || -> anyhow::Result<()> {
        assert!(settle_invocation(&connection, selection, minimum, 950)
            .context("settle final RPC at the cap")?);
        release_unused_owner_identity(&connection, owner)
            .context("release private floor at the cap")?;
        assert_eq!(client(&connection, owner)?, None);
        assert_eq!(retained_count(&connection)?, 2);
        assert!(preflight_identity(&connection, &outsider, &limits, Some(owner))?.is_none());
        assert_eq!(
            connection.query_row("PRAGMA page_count", [], |row| row.get::<_, u32>(0))?,
            pages
        );
        Ok(())
    };
    connection.execute_batch("BEGIN")?;
    settle()?;
    connection.execute_batch("ROLLBACK")?;
    assert_eq!(client(&connection, owner)?, Some((0, 0)));
    assert_eq!(
        rpc_receipt(&connection, &second, &limits, 1)?.unfinished_step(),
        Some(1)
    );
    connection.execute_batch("BEGIN")?;
    settle()?;
    connection.execute_batch("COMMIT")?;
    assert_eq!(client_count(&connection)?, 2);
    assert_eq!(
        lookup_rpc_identity(&connection, &second, &limits)?
            .unwrap()
            .rpc,
        RpcReceiptState::Interrupted { step: 1 }
    );
    Ok(())
}

#[test]
fn private_floor_cannot_enter_binding_and_keeps_its_first_consumed_sequence() -> anyhow::Result<()>
{
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    let invocation = request(1, 2000);
    // Even a private client whose hash begins with RCB1 must retain its role.
    let mut maintenance = binding(1);
    let owner = maintenance.id.client;
    let limits = ExecutionLimits::default();
    connection.execute_batch("BEGIN")?;
    record_rpc_step(&connection, &invocation, &limits, 1, 900)?;
    reserve_owner_identity(&connection, owner, limits.max_client_identities)?;
    assert!(matches!(
        preflight_binding_rpc(&connection, &maintenance, SOURCE_CLAIM, &limits),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    let plan = super::super::receipt_maintenance::plan(
        &connection,
        950,
        crate::raft::receipt_maintenance::ReceiptMaintenanceLimits::default(),
        None,
    )?;
    assert_eq!(plan.clients_scanned, 2);
    assert_eq!(plan.rows_removed, 0);
    maintenance.operation = "PrivateMaintenance".into();
    assert!(preflight_identity(&connection, &maintenance, &limits, Some(owner))?.is_none());
    record(&connection, &maintenance, vec![7])?;
    complete_rpc(&connection, &invocation, &limits, 1, vec![8])?;
    release_unused_owner_identity(&connection, owner)?;
    assert_eq!(client(&connection, owner)?, Some((1, 0)));
    assert_eq!(
        lookup_identity(&connection, &maintenance, &limits)?
            .unwrap()
            .result,
        vec![7]
    );
    connection.execute_batch("COMMIT")?;

    connection.execute_batch("PRAGMA ignore_check_constraints=ON; BEGIN")?;
    connection.execute(
        "UPDATE __sys_raft_clients SET last_sequence=X'0000000000000000',owner_reserved=1
         WHERE client_id=?1",
        [owner.bytes().as_slice()],
    )?;
    assert!(matches!(
        client(&connection, owner),
        Err(ExecutionError::Refused(CommandFailure::CorruptState))
    ));
    connection.execute_batch("ROLLBACK")?;
    assert_eq!(client(&connection, owner)?, Some((1, 0)));
    Ok(())
}

#[test]
fn invocation_expiry_reuses_overflow_pages_and_preserves_exact_checkpoint() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    connection.pragma_update(None, "page_size", 512)?;
    install(&connection)?;
    let mut invocation = request(1, 1000);
    invocation.operation = "A".repeat(128);
    invocation.durability = Durability::S3;
    let mut earlier = request(1, 1000);
    earlier.id = CommandId::new(ClientId::new([7; 16])?, 1)?;
    let limits = ExecutionLimits::default();
    record_rpc_step(&connection, &invocation, &limits, 1, 256)?;
    record_rpc_step(&connection, &earlier, &limits, 1, 255)?;
    assert_eq!(invocation_summary(&connection, 2)?, (2, Some(255)));
    assert!(due_invocation(&connection, 254)?.is_none());
    let (earlier_selection, earlier_minimum) = due_invocation(&connection, 256)?.unwrap();
    assert_eq!(earlier_selection.command()?, earlier.id);
    connection.execute_batch("BEGIN")?;
    assert!(settle_invocation(
        &connection,
        earlier_selection,
        earlier_minimum,
        256
    )?);
    connection.execute_batch("COMMIT")?;
    assert_eq!(invocation_summary(&connection, 2)?, (1, Some(256)));

    // Receipt and index creation can leave reusable pages. Give them to the
    // application before setting the physical ceiling.
    let free: u32 = connection.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
    for page in 0..free {
        connection.execute_batch(&format!("CREATE TABLE filler_{page}(v)"))?;
    }
    assert_eq!(
        connection.query_row("PRAGMA freelist_count", [], |row| row.get::<_, u32>(0))?,
        0
    );
    let pages: u32 = connection.query_row("PRAGMA page_count", [], |row| row.get(0))?;
    connection.pragma_update(None, "max_page_count", pages)?;
    let (selection, minimum) = due_invocation(&connection, 256)?.unwrap();
    let staged = stage_invocation_expiry(&connection, selection, minimum, 256)?.unwrap();
    assert_eq!(staged.original().id, invocation.id);
    connection.execute_batch("BEGIN")?;
    assert!(staged.apply(&connection, 256)?);
    assert_eq!(
        staged.observe(&connection)?,
        Some(BindingSettlementOutcome::Interrupted)
    );
    assert_eq!(invocation_summary(&connection, 2)?, (0, None));
    assert_eq!(
        connection.query_row("PRAGMA page_count", [], |row| row.get::<_, u32>(0))?,
        pages
    );
    connection.execute_batch("ROLLBACK; BEGIN")?;
    assert_eq!(invocation_summary(&connection, 2)?, (1, Some(256)));
    assert_eq!(staged.observe(&connection)?, None);
    assert!(staged.apply(&connection, 256)?);
    connection.execute_batch("COMMIT")?;

    let receipt = lookup_identity(&connection, &invocation, &limits)?.unwrap();
    assert!(receipt.result.is_empty());
    assert_eq!(receipt.minimum_durability, Durability::S3);
    assert_eq!(
        receipt.interruption(),
        Some(CommandFailure::Interrupted {
            command: invocation.id,
            checkpoints: 1,
        })
    );
    let different_deadline = InvocationSettlement {
        due: 257,
        ..selection
    };
    let stale = StagedInvocationExpiry {
        selection: different_deadline,
        original: invocation.clone(),
    };
    assert_eq!(stale.observe(&connection)?, None);
    assert!(connection
        .execute(
            "UPDATE __sys_raft_receipts SET binding_recovery_pin=1 WHERE client_id=?1",
            [invocation.id.client.bytes().as_slice()],
        )
        .is_err());
    connection.execute_batch("PRAGMA ignore_check_constraints=ON; BEGIN")?;
    connection.execute(
        "UPDATE __sys_raft_receipts SET rpc_step=zeroblob(16) WHERE client_id=?1",
        [invocation.id.client.bytes().as_slice()],
    )?;
    assert!(matches!(
        lookup_identity(&connection, &invocation, &limits),
        Err(ExecutionError::Refused(CommandFailure::CorruptState))
    ));
    connection.execute_batch("ROLLBACK")?;
    Ok(())
}

#[test]
fn admitted_binding_enters_and_seals_in_place_at_the_page_ceiling() -> anyhow::Result<()> {
    for page_size in [512, 1024] {
        let connection = Connection::open_in_memory()?;
        connection.pragma_update(None, "page_size", page_size)?;
        install(&connection)?;
        let mut target = binding(1);
        target.operation = "A".repeat(128);
        target.durability = Durability::S3;
        let maintenance = request(1, 2000);
        let limits = ExecutionLimits {
            max_client_identities: 2,
            max_retained_receipts: 3,
            ..Default::default()
        };
        connection.execute_batch("BEGIN")?;
        assert!(reserve_binding_sequence(
            &connection,
            &target,
            SOURCE_CLAIM,
            RESERVATION_DUE,
            maintenance.id.client,
            &limits
        )?);
        record(&connection, &maintenance, vec![1])?;
        connection.execute_batch("COMMIT")?;

        let free: u32 = connection.query_row("PRAGMA freelist_count", [], |row| row.get(0))?;
        for page in 0..free {
            connection.execute_batch(&format!("CREATE TABLE filler_{page}(v)"))?;
        }
        let pages: u32 = connection.query_row("PRAGMA page_count", [], |row| row.get(0))?;
        connection.pragma_update(None, "max_page_count", pages)?;
        assert_eq!(
            connection.query_row("PRAGMA freelist_count", [], |row| row.get::<_, u32>(0))?,
            0
        );
        assert_eq!(client_count(&connection)?, limits.max_client_identities);
        assert_eq!(occupied_slots(&connection)?, limits.max_retained_receipts);
        assert!(lookup_identity(&connection, &target, &limits)?.is_none());

        let reservation = || -> anyhow::Result<Option<Vec<u8>>> {
            Ok(connection.query_row(
                "SELECT binding_reservation FROM __sys_raft_receipts WHERE client_id=?1",
                [target.id.client.bytes().as_slice()],
                |row| row.get(0),
            )?)
        };
        connection.execute_batch("BEGIN")?;
        assert!(matches!(
            record_reserved_rpc_step(&connection, &target, [33; 32], &limits, RESERVATION_DUE),
            Err(ExecutionError::Refused(CommandFailure::CommandConflict))
        ));
        record_reserved_rpc_step(&connection, &target, SOURCE_CLAIM, &limits, RESERVATION_DUE)?;
        assert_eq!(
            reservation()?.as_deref(),
            Some(ENTERED_BINDING_RESERVATION.as_slice())
        );
        assert_eq!(client(&connection, target.id.client)?, Some((1, 0)));
        assert!(matches!(
            lookup_identity(&connection, &target, &limits),
            Err(ExecutionError::Uncertain)
        ));
        record_rpc_step(&connection, &target, &limits, 2, RESERVATION_DUE)?;
        assert_eq!(
            invocation_summary(&connection, 1)?,
            (1, Some(RESERVATION_DUE))
        );
        assert!(settle_binding_reservation(
            &connection,
            &target,
            SOURCE_CLAIM,
            BindingReservationDecision::Armed,
            &limits,
            RESERVATION_DUE,
        )?);
        let interrupted = lookup_identity(&connection, &target, &limits)?.unwrap();
        assert_eq!(interrupted.minimum_durability, Durability::S3);
        assert_eq!(interrupted.rpc, RpcReceiptState::Interrupted { step: 2 });
        assert!(interrupted.result.is_empty());
        assert_eq!(
            reservation()?.as_deref(),
            Some(ENTERED_BINDING_RESERVATION.as_slice())
        );
        assert_eq!(
            connection.query_row("PRAGMA page_count", [], |row| row.get::<_, u32>(0))?,
            pages
        );

        connection.execute_batch("ROLLBACK; BEGIN")?;
        assert_eq!(reservation()?.as_deref(), Some(SOURCE_CLAIM.as_slice()));
        assert_eq!(client(&connection, target.id.client)?, Some((0, 0)));
        assert!(lookup_identity(&connection, &target, &limits)?.is_none());
        assert!(settle_binding_reservation(
            &connection,
            &target,
            SOURCE_CLAIM,
            BindingReservationDecision::Armed,
            &limits,
            RESERVATION_DUE,
        )?);
        assert_eq!(
            reservation()?.as_deref(),
            Some(sealed_binding_reservation(&SOURCE_CLAIM, RESERVATION_DUE).as_slice())
        );
        assert!(matches!(
            binding_identity(&connection, &target, SOURCE_CLAIM, &limits)?,
            BindingIdentity::Sealed
        ));
        assert!(matches!(
            binding_identity(&connection, &target, [33; 32], &limits),
            Err(ExecutionError::Refused(CommandFailure::CommandConflict))
        ));
        assert!(matches!(
            lookup_identity(&connection, &target, &limits),
            Err(ExecutionError::Uncertain)
        ));
        assert_eq!(client(&connection, target.id.client)?, Some((1, 0)));
        assert_eq!(invocation_summary(&connection, 1)?, (0, None));
        assert_eq!(
            connection.query_row("PRAGMA page_count", [], |row| row.get::<_, u32>(0))?,
            pages
        );
        connection.execute_batch("COMMIT")?;
    }
    Ok(())
}

#[test]
fn full_image_result_rolls_back_before_exact_binding_retirement() -> anyhow::Result<()> {
    for step in [0, 1] {
        let mut connection = Connection::open_in_memory()?;
        connection.pragma_update(None, "page_size", 512)?;
        install(&connection)?;
        connection.execute_batch(
            "CREATE TABLE business(value INTEGER NOT NULL); INSERT INTO business VALUES(10);",
        )?;
        let mut target = binding(1);
        target.durability = Durability::S3;
        let maintenance = request(1, 2000);
        let limits = ExecutionLimits {
            max_client_identities: 2,
            max_retained_receipts: 3,
            ..Default::default()
        };
        let tx = connection.transaction()?;
        assert!(reserve_binding_sequence(
            &tx,
            &target,
            SOURCE_CLAIM,
            RESERVATION_DUE,
            maintenance.id.client,
            &limits,
        )?);
        record(&tx, &maintenance, vec![1])?;
        if step == 1 {
            tx.execute("UPDATE business SET value=11", [])?;
            record_reserved_rpc_step(&tx, &target, SOURCE_CLAIM, &limits, RESERVATION_DUE)?;
        }
        tx.commit()?;
        assert_eq!(client_count(&connection)?, limits.max_client_identities);
        assert_eq!(occupied_slots(&connection)?, limits.max_retained_receipts);
        assert_eq!(
            connection.query_row("PRAGMA freelist_count", [], |row| row.get::<_, u64>(0))?,
            0
        );
        let pages: u64 = connection.query_row("PRAGMA page_count", [], |row| row.get(0))?;
        connection.pragma_update(None, "max_page_count", pages)?;

        let tx = connection.transaction()?;
        tx.execute("UPDATE business SET value=12", [])?;
        let result = vec![7; limits.max_result_bytes];
        if step == 0 {
            let error =
                complete_reserved_rpc(&tx, &target, SOURCE_CLAIM, &limits, result).unwrap_err();
            assert!(matches!(
                error.downcast_ref::<ExecutionError>(),
                Some(ExecutionError::Refused(CommandFailure::StorageFull))
            ));
        } else {
            let error = complete_rpc(&tx, &target, &limits, step, result).unwrap_err();
            assert_eq!(
                error
                    .downcast_ref::<rusqlite::Error>()
                    .and_then(rusqlite::Error::sqlite_error_code),
                Some(rusqlite::ErrorCode::DiskFull)
            );
        }
        drop(tx);
        assert!(connection.is_autocommit());
        assert_eq!(client(&connection, target.id.client)?, Some((step, 0)));

        let tx = connection.transaction()?;
        assert!(settle_binding_reservation(
            &tx,
            &target,
            SOURCE_CLAIM,
            BindingReservationDecision::Armed,
            &limits,
            RESERVATION_DUE,
        )?);
        tx.commit()?;
        let expected = if step == 0 {
            assert!(matches!(
                lookup_identity(&connection, &target, &limits),
                Err(ExecutionError::Uncertain)
            ));
            BindingSettlementOutcome::Sealed
        } else {
            let receipt = lookup_identity(&connection, &target, &limits)?.unwrap();
            assert!(receipt.result.is_empty());
            assert_eq!(
                receipt.interruption(),
                Some(CommandFailure::Interrupted {
                    command: target.id,
                    checkpoints: step
                })
            );
            BindingSettlementOutcome::Interrupted
        };
        assert_eq!(
            observe_binding_settlement(
                &connection,
                &target,
                SOURCE_CLAIM,
                BindingReservationDecision::Armed,
                &limits,
                1,
            )?,
            Some(expected)
        );
        assert_eq!(client(&connection, target.id.client)?, Some((1, 0)));
        assert_eq!(
            connection.query_row("SELECT value FROM business", [], |row| row.get::<_, u64>(0))?,
            10 + step
        );
        assert_eq!(
            connection.query_row("PRAGMA page_count", [], |row| row.get::<_, u64>(0))?,
            pages
        );
    }
    Ok(())
}

#[test]
fn source_recovery_receipts_preserve_normal_lookup_and_prune_across_both_trees(
) -> anyhow::Result<()> {
    use crate::storage::raft_binding_recovery::{ClaimOutcome, ReceiptReference, CLAIM, CONFIRM};

    let connection = Connection::open_in_memory()?;
    connection.pragma_update(None, "page_size", 512)?;
    install(&connection)?;
    let mut claim = request(1, 1000);
    claim.operation = CLAIM.into();
    let owner = claim.id.client;
    let mut parent = request(1, 1000);
    parent.id = CommandId::new(ClientId::new([7; 16])?, 1)?;
    let limits = ExecutionLimits::default();

    connection.execute_batch("BEGIN")?;
    record_rpc_step(&connection, &parent, &limits, 1, 900)?;
    reserve_owner_identity(&connection, owner, limits.max_client_identities)?;
    source_receipt_bank::reconcile(&connection, owner, 3)?;
    assert_eq!(retained_count(&connection)?, 1);
    assert!(lookup_identity(&connection, &claim, &limits)?.is_none());
    connection.execute_batch("COMMIT")?;
    let configured: u32 =
        connection.pragma_query_value(None, "max_page_count", |row| row.get(0))?;
    let free: u32 = connection.pragma_query_value(None, "freelist_count", |row| row.get(0))?;
    for page in 0..free {
        connection.execute_batch(&format!("CREATE TABLE recovery_pressure_{page}(v)"))?;
    }
    assert_eq!(
        connection.pragma_query_value(None, "freelist_count", |row| row.get::<_, u32>(0))?,
        0
    );
    let pages: u32 = connection.pragma_query_value(None, "page_count", |row| row.get(0))?;
    connection.pragma_update(None, "max_page_count", pages)?;
    connection.execute_batch("BEGIN")?;
    record_pinned_binding_recovery(&connection, &claim, vec![2])?;
    assert_eq!(
        connection.pragma_query_value(None, "page_count", |row| row.get::<_, u32>(0))?,
        pages
    );
    let observed = lookup_identity(&connection, &claim, &limits)?.unwrap();
    assert_eq!(observed.result, vec![2]);
    assert_eq!(observed.operation, claim.operation);
    assert_eq!(observed.minimum_durability, claim.durability);
    assert_eq!(observed.retry_until_ms, claim.retry_until_ms);
    connection.execute_batch("ROLLBACK")?;
    connection.pragma_update(None, "max_page_count", configured)?;
    connection.execute_batch("BEGIN")?;
    assert!(lookup_identity(&connection, &claim, &limits)?.is_none());
    assert_eq!(client(&connection, owner)?, Some((0, 0)));
    record_pinned_binding_recovery(&connection, &claim, vec![2])?;
    let normal = request(2, 1000);
    record(&connection, &normal, vec![42, 37])?;
    source_receipt_bank::reconcile(&connection, owner, 1)?;
    let mut confirmation = request(3, 1000);
    confirmation.operation = CONFIRM.into();
    record(&connection, &confirmation, vec![1])?;
    source_receipt_bank::reconcile(&connection, owner, 0)?;
    assert!(matches!(
        prune(&connection, owner, 2, 1001),
        Err(ExecutionError::RetentionNotExpired)
    ));
    let reference = ReceiptReference {
        client: owner.bytes(),
        sequence: 1,
        retry_until_ms: claim.retry_until_ms,
        durability: 1,
        candidate_lost: false,
        outcome: ClaimOutcome::BeforeDispatch,
    };
    release_binding_recovery_pin(&connection, &reference, CLAIM, claim.request_digest, 2)?;
    assert_eq!(
        lookup_identity(&connection, &claim, &limits)?
            .unwrap()
            .result,
        vec![2]
    );
    assert_eq!(
        lookup_identity(&connection, &normal, &limits)?
            .unwrap()
            .result,
        vec![42, 37]
    );
    let plan = crate::raft::receipt_maintenance::plan(
        &connection,
        1001,
        crate::raft::receipt_maintenance::ReceiptMaintenanceLimits::default(),
        None,
    )?;
    assert_eq!(plan.rows_removed, 2);
    plan.apply(&connection, 1001)?;
    assert!(matches!(
        lookup_identity(&connection, &claim, &limits),
        Err(ExecutionError::Refused(CommandFailure::CommandExpired))
    ));
    assert!(matches!(
        lookup_identity(&connection, &normal, &limits),
        Err(ExecutionError::Refused(CommandFailure::CommandExpired))
    ));
    assert_eq!(
        lookup_identity(&connection, &confirmation, &limits)?
            .unwrap()
            .result,
        vec![1]
    );
    assert_eq!(client(&connection, owner)?, Some((3, 2)));
    connection.execute_batch("COMMIT")?;
    Ok(())
}

#[test]
fn recovery_credit_rejects_collision_with_ordinary_receipt() -> anyhow::Result<()> {
    use crate::storage::raft_binding_recovery::CLAIM;

    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    let mut claim = request(2, 1000);
    claim.operation = CLAIM.into();
    let owner = claim.id.client;
    connection.execute_batch("BEGIN")?;
    record(&connection, &request(1, 1000), vec![3])?;
    source_receipt_bank::reconcile(&connection, owner, 1)?;
    insert_receipt(&connection, &claim, vec![1], None, false)?;
    assert!(matches!(
        source_receipt_bank::record(&connection, &claim, &[2], true),
        Err(ExecutionError::Refused(CommandFailure::CorruptState))
    ));
    connection.execute(
        "DELETE FROM __sys_raft_receipts WHERE client_id=?1 AND sequence=?2",
        params![owner.bytes().as_slice(), 2_u64.to_be_bytes().as_slice()],
    )?;
    record_pinned_binding_recovery(&connection, &claim, vec![2])?;
    insert_receipt(&connection, &claim, vec![1], None, false)?;
    assert!(matches!(
        lookup_identity(&connection, &claim, &ExecutionLimits::default()),
        Err(ExecutionError::Refused(CommandFailure::CorruptState))
    ));
    connection.execute_batch("ROLLBACK")?;
    assert_eq!(retained_count(&connection)?, 0);
    Ok(())
}

#[test]
fn warm_invocation_summary_compiles_nothing() -> anyhow::Result<()> {
    let db = rusqlite::Connection::open_in_memory()?;
    db.execute_batch("CREATE TABLE __sys_raft_receipts(rpc_due BLOB, rpc_owner INTEGER)")?;
    let compiled = crate::storage::watch_compilations(&db);
    assert_eq!(invocation_summary(&db, 4)?, (0, None));
    let warm = compiled.load(std::sync::atomic::Ordering::Relaxed);
    assert_eq!(invocation_summary(&db, 4)?, (0, None));
    assert_eq!(compiled.load(std::sync::atomic::Ordering::Relaxed), warm);
    Ok(())
}

#[test]
fn slot_count_finds_owned_receipts_in_the_due_index() -> anyhow::Result<()> {
    let db = Connection::open_in_memory()?;
    install(&db)?;
    let plan: String = db.query_row(
        "EXPLAIN QUERY PLAN SELECT count(*) FROM __sys_raft_receipts WHERE rpc_due IS NOT NULL",
        [],
        |row| row.get(3),
    )?;
    assert!(plan.contains("__sys_raft_receipts_due"), "{plan}");
    // Every other form of a row is a constraint error, whatever it holds.
    for owner in 0_u8..=4 {
        for due in [None, Some(5_u64.to_be_bytes())] {
            let inserted = db.execute(
                "INSERT INTO __sys_raft_receipts
                     (client_id,sequence,operation,contract_digest,request_digest,result,
                      minimum_durability,retry_until,rpc_step,rpc_owner,rpc_due)
                 VALUES(zeroblob(16),?1,'Call',zeroblob(32),zeroblob(32),X'',0,zeroblob(8),
                     CASE ?2 WHEN 0 THEN NULL ELSE X'0000000000000001' END,?2,?3)",
                params![[owner; 8].as_slice(), owner, due],
            );
            let owned = matches!(owner, 1 | 4);
            assert!(inserted.is_err() || owned == due.is_some());
            let (all, owners): (usize, usize) = db.query_row(
                "SELECT count(*),coalesce(sum(rpc_owner IN (1,4)),0) FROM __sys_raft_receipts",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            assert_eq!(occupied_with_bindings(&db, 0)?, all + owners);
        }
    }
    assert_eq!(occupied_with_bindings(&db, 7)?, 10);
    Ok(())
}

#[test]
fn warm_command_bookkeeping_compiles_nothing() -> anyhow::Result<()> {
    use crate::storage::raft_bindings;

    let db = Connection::open_in_memory()?;
    install(&db)?;
    raft_bindings::install(&db)?;
    raft_bindings::cell_name(&db, Some("cell"))?;
    db.execute_batch("BEGIN")?;
    let request = request(1, 1000);
    record(&db, &request, vec![1])?;
    let compiled = crate::storage::watch_compilations(&db);
    let pass = || -> anyhow::Result<usize> {
        let before = compiled.load(std::sync::atomic::Ordering::Relaxed);
        assert_eq!(occupied_slots(&db)?, 1);
        assert!(!stateless_expired(&db, 1)?);
        assert!(!source_receipt_bank::funded(&db, request.id)?);
        source_receipt_bank::reconcile(&db, request.id.client, 0)?;
        raft_bindings::clear_resolved(&db, request.id)?;
        assert_eq!(
            raft_bindings::cell_name(&db, None)?.as_deref(),
            Some("cell")
        );
        Ok(compiled.load(std::sync::atomic::Ordering::Relaxed) - before)
    };
    assert_ne!(pass()?, 0);
    assert_eq!(pass()?, 0);
    Ok(())
}
