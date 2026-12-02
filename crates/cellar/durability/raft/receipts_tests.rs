// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Private receipt storage contracts exercised with real SQLite rows.
#![allow(clippy::disallowed_methods)]
use super::*;
use cellar_logic::consensus::CommandId;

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

#[test]
fn sql_ingress_reuses_one_floor_and_proves_only_other_consumed_requests() -> anyhow::Result<()> {
    use crate::application::consensus::sql_ingress_identity::{self as ingress, Observation};
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    let limits = ExecutionLimits {
        max_client_identities: 1,
        ..Default::default()
    };
    for sequence in 1..=32 {
        let next = Observation::decode(&ingress::observe(
            &connection,
            sequence,
            &0u64.to_be_bytes(),
        )?)?;
        assert_eq!(next.next, sequence);
        let mut command = request(sequence, 1000);
        command.id = CommandId::new(ingress::client(), sequence)?;
        let wire = crate::application::consensus::native_rpc::encode_ingress_request(
            Some("db"),
            &crate::engine_api::RpcData::Json("[\"INSERT INTO data VALUES(1)\"]".into()),
            [sequence as u8; 16],
            1024,
        )?;
        command.request_digest = crate::application::consensus::command_request_digest(&wire);
        assert!(preflight(&connection, &command, &limits)?.is_none());
        record(&connection, &command, vec![7])?;
        let witness = Observation::decode(&ingress::observe(
            &connection,
            sequence + 1,
            &sequence.to_be_bytes(),
        )?)?;
        assert!(witness.consumed_other(sequence, [99; 32]));
        assert!(!witness.consumed_other(sequence, command.request_digest));
    }
    assert_eq!(
        connection.query_row("SELECT count(*) FROM __sys_raft_clients", [], |r| r
            .get::<_, u64>(0))?,
        1
    );
    prune(&connection, ingress::client(), 31, 1001)?;
    let pruned = Observation::decode(&ingress::observe(&connection, 33, &1u64.to_be_bytes())?)?;
    assert!(!pruned.consumed_other(1, [99; 32]));
    // A partial committed receipt still fixes its immutable request identity.
    let mut parked = request(33, 1000);
    parked.id = CommandId::new(ingress::client(), 33)?;
    record_rpc_step(&connection, &parked, &limits, 1, 500)?;
    let parked = Observation::decode(&ingress::observe(&connection, 34, &33u64.to_be_bytes())?)?;
    assert!(parked.consumed_other(33, [99; 32]));
    Ok(())
}

#[test]
fn sql_ingress_missing_schema_is_only_valid_before_the_first_mutation() -> anyhow::Result<()> {
    use crate::application::consensus::sql_ingress_identity::{self as ingress, Observation};
    let connection = Connection::open_in_memory()?;
    assert_eq!(
        Observation::decode(&ingress::observe(&connection, 1, &0u64.to_be_bytes())?)?.next,
        1
    );
    assert!(ingress::observe(&connection, 2, &0u64.to_be_bytes()).is_err());
    connection.execute_batch("CREATE TABLE __sys_raft_clients(client_id BLOB)")?;
    assert!(ingress::observe(&connection, 1, &0u64.to_be_bytes()).is_err());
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
        preflight_identity(&connection, &absent, &limits),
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
    assert!(preflight_identity(&connection, &request(2, 1000), &limits)?.is_none());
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
    record_rpc_step(&connection, &request, &limits, 1, 500)?;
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
        rpc_receipt(&connection, &request, &limits, 1)?.rpc_step,
        Some(1)
    );
    let mut conflict = request.clone();
    conflict.request_digest[0] ^= 1;
    assert!(matches!(
        lookup_identity(&connection, &conflict, &limits),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert!(record_rpc_step(&connection, &request, &limits, 3, 500).is_err());
    assert!(record_rpc_step(&connection, &request, &limits, 2, 600).is_err());
    assert!(complete_rpc(&connection, &request, &limits, 2, vec![4]).is_err());
    assert_eq!(
        rpc_receipt(&connection, &request, &limits, 1)?.rpc_step,
        Some(1)
    );
    record_rpc_step(&connection, &request, &limits, 2, 500)?;
    assert!(rpc_receipt(&connection, &request, &limits, 1).is_err());
    assert_eq!(
        rpc_receipt(&connection, &request, &limits, 2)?.rpc_due_at,
        Some(500)
    );
    complete_rpc(&connection, &request, &limits, 2, vec![4])?;
    let complete = lookup_identity(&connection, &request, &limits)?.unwrap();
    assert_eq!(complete.result(), &[4]);
    assert_eq!(complete.rpc_step, None);
    assert_eq!(complete.rpc_due_at, None);
    assert_eq!(retained_count(&connection)?, 1);
    Ok(())
}

#[test]
fn interrupted_rpc_retains_the_original_expiry_floor() -> anyhow::Result<()> {
    use crate::raft::invocation_settlement as owner;
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    let mut command = request(1, 1000);
    command.durability = Durability::S3;
    let limits = ExecutionLimits::default();
    record_rpc_step(&connection, &command, &limits, 1, 500)?;
    assert!(owner::due(&connection, 499)?.is_none());
    let (key, durability) = owner::due(&connection, 500)?.unwrap();
    assert_eq!(durability, Durability::S3);
    assert!(owner::settle(&connection, &key, 500, durability).is_err());
    connection.execute_batch("BEGIN")?;
    assert!(!owner::settle(&connection, &key, 499, durability)?);
    assert!(owner::settle(&connection, &key, 500, Durability::Quorum).is_err());
    record_rpc_step(&connection, &command, &limits, 2, 500)?;
    assert!(!owner::settle(&connection, &key, 500, durability)?);
    let (latest, durability) = owner::due(&connection, 500)?.unwrap();
    assert!(matches!(
        prune(&connection, command.id.client, 1, 1000),
        Err(ExecutionError::RetentionNotExpired)
    ));
    assert!(matches!(
        prune(&connection, command.id.client, 1, 1001),
        Err(ExecutionError::RetentionNotExpired)
    ));
    assert!(owner::settle(&connection, &latest, 501, durability)?);
    assert!(!owner::settle(&connection, &latest, 501, durability)?);
    assert!(owner::due(&connection, u64::MAX)?.is_none());
    assert!(
        lookup_rpc_identity(&connection, &command, &limits)?
            .unwrap()
            .rpc_interrupted
    );
    let interrupted = preflight(&connection, &command, &limits)?.unwrap();
    assert_eq!(
        interrupted.interruption(),
        Some(CommandFailure::Interrupted {
            command: command.id,
            checkpoints: 2,
        })
    );
    assert_eq!(
        lookup_cell_identity(&connection, &command, &limits, 2)?,
        Some(interrupted),
    );
    assert!(rpc_receipt(&connection, &command, &limits, 2).is_err());
    assert!(complete_rpc(&connection, &command, &limits, 2, vec![4]).is_err());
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
fn due_invocations_wait_for_their_own_child_confirmation() -> anyhow::Result<()> {
    use crate::raft::invocation_settlement as owner;
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    crate::storage::raft_bindings::install(&connection)?;
    let first = request(1, 1000);
    let second = request(2, 1000);
    let limits = ExecutionLimits::default();
    record_rpc_step(&connection, &first, &limits, 1, 500)?;
    let (first_key, durability) = owner::due(&connection, 500)?.unwrap();
    record_rpc_step(&connection, &second, &limits, 1, 501)?;
    connection.execute("INSERT INTO __sys_raft_binding_intents(parent_client,parent_sequence,ordinal,format,fingerprint,body,args,phase,selected,result_digest,next_at,settlement,settlement_client,settlement_sequence) VALUES(?1,?2,?2,1,?3,?4,X'',5,NULL,NULL,0,?4,?1,?2)",
        params![first.id.client.bytes().as_slice(),1_u64.to_be_bytes().as_slice(),[9_u8;32].as_slice(),b"{}".as_slice()])?;
    assert_eq!(owner::summarize(&connection, 2)?, Some(500));
    assert!(owner::summarize(&connection, 1).is_err());
    assert!(owner::due(&connection, 500)?.is_none());
    connection.execute_batch("BEGIN")?;
    assert!(!owner::settle(&connection, &first_key, 500, durability)?);
    let (second_key, durability) = owner::due(&connection, 501)?.unwrap();
    assert!(owner::settle(&connection, &second_key, 501, durability)?);
    assert!(
        lookup_rpc_identity(&connection, &second, &limits)?
            .unwrap()
            .rpc_interrupted
    );
    connection.execute_batch("DELETE FROM __sys_raft_binding_intents; COMMIT")?;
    assert!(owner::due(&connection, 501)?.is_some());
    Ok(())
}

fn binding(sequence: u64) -> CommandRequest {
    let mut request = request(sequence, 1000);
    let mut client = [9; 16];
    client[..4].copy_from_slice(b"RCB1");
    request.id = CommandId::new(ClientId::new(client).unwrap(), sequence).unwrap();
    request
}

#[test]
fn binding_seal_consumes_sequence_without_success_or_business_execution() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    connection
        .execute_batch("CREATE TABLE business(value); INSERT INTO business VALUES(0); BEGIN")?;
    let original = binding(1);
    let limits = ExecutionLimits::default();
    assert_eq!(
        seal_binding_sequence(&connection, &original, request(1, 2000).id.client, &limits)?,
        BindingSequenceState::SealedUnused
    );
    let sealed = lookup_rpc_identity(&connection, &original, &limits)?.unwrap();
    assert_eq!(sealed.rpc_step, Some(1));
    assert_eq!(sealed.rpc_due_at, None);
    assert!(rpc_receipt(&connection, &original, &limits, 1).is_err());
    assert!(record_rpc_step(&connection, &original, &limits, 2, 500).is_err());
    assert_eq!(client(&connection, original.id.client)?, Some((1, 0)));
    assert!(matches!(
        lookup_identity(&connection, &original, &limits),
        Err(ExecutionError::Uncertain)
    ));
    assert_eq!(
        seal_binding_sequence(&connection, &original, request(1, 2000).id.client, &limits)?,
        BindingSequenceState::Retained
    );
    assert!(preflight(&connection, &binding(2), &limits)?.is_none());
    let mut conflicting = original.clone();
    conflicting.request_digest[0] ^= 1;
    assert!(matches!(
        seal_binding_sequence(
            &connection,
            &conflicting,
            request(1, 2000).id.client,
            &limits
        ),
        Err(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert!(matches!(
        seal_binding_sequence(
            &connection,
            &binding(3),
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
        seal_binding_sequence(&connection, &original, request(1, 2000).id.client, &limits)?,
        BindingSequenceState::Retained
    );
    assert_eq!(
        lookup_identity(&connection, &original, &limits)?
            .unwrap()
            .result(),
        &[7, 8]
    );
    let partial = binding(2);
    record_rpc_step(&connection, &partial, &limits, 1, 500)?;
    let maintenance = request(1, 2000).id.client;
    assert!(matches!(
        seal_binding_sequence(&connection, &partial, maintenance, &limits),
        Err(ExecutionError::Uncertain)
    ));
    assert_eq!(
        lookup_rpc_identity(&connection, &partial, &limits)?
            .unwrap()
            .rpc_step,
        Some(1)
    );
    assert!(matches!(
        lookup_identity(&connection, &partial, &limits),
        Err(ExecutionError::Uncertain)
    ));
    let (key, minimum) = crate::raft::invocation_settlement::due(&connection, 500)?.unwrap();
    assert!(crate::raft::invocation_settlement::settle(
        &connection,
        &key,
        500,
        minimum
    )?);
    assert_eq!(
        seal_binding_sequence(&connection, &partial, maintenance, &limits)?,
        BindingSequenceState::Retained
    );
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
            seal_binding_sequence(&connection, &mutated, request(1, 2000).id.client, &limits),
            Err(ExecutionError::Refused(CommandFailure::CommandConflict))
        ));
    }
    prune(&connection, original.id.client, 1, 1001)?;
    assert_eq!(
        seal_binding_sequence(&connection, &original, request(1, 2000).id.client, &limits)?,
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
fn binding_seal_reserves_both_receipts_and_rolls_back_with_maintenance() -> anyhow::Result<()> {
    let connection = Connection::open_in_memory()?;
    install(&connection)?;
    let original = binding(1);
    assert!(seal_binding_sequence(
        &connection,
        &original,
        request(1, 2000).id.client,
        &ExecutionLimits::default()
    )
    .is_err());
    connection.execute_batch("BEGIN")?;
    let mut limits = ExecutionLimits {
        max_retained_receipts: 1,
        ..Default::default()
    };
    assert!(matches!(
        seal_binding_sequence(&connection, &original, request(1, 2000).id.client, &limits),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    assert!(client(&connection, original.id.client)?.is_none());
    limits.max_retained_receipts = 2;
    limits.max_client_identities = 1;
    assert!(matches!(
        seal_binding_sequence(&connection, &original, request(1, 2000).id.client, &limits),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    assert!(client(&connection, original.id.client)?.is_none());
    limits.max_client_identities = 2;
    assert_eq!(
        seal_binding_sequence(&connection, &original, request(1, 2000).id.client, &limits)?,
        BindingSequenceState::SealedUnused
    );
    record(&connection, &request(1, 2000), vec![0])?;
    assert_eq!(retained_count(&connection)?, 2);
    connection.execute_batch("ROLLBACK; BEGIN")?;
    assert!(client(&connection, original.id.client)?.is_none());
    assert_eq!(retained_count(&connection)?, 0);
    let public = request(1, 1000);
    assert!(
        seal_binding_sequence(&connection, &public, request(1, 2000).id.client, &limits).is_err()
    );
    limits.max_client_identities = 1;
    record(&connection, &public, vec![1])?;
    limits.max_retained_receipts = 3;
    assert!(matches!(
        seal_binding_sequence(&connection, &original, request(1, 2000).id.client, &limits),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    assert!(client(&connection, original.id.client)?.is_none());
    connection.execute_batch("ROLLBACK")?;
    Ok(())
}

#[test]
fn binding_confirmation_pins_expired_receipts_until_proven_cleanup() -> anyhow::Result<()> {
    let db = Connection::open_in_memory()?;
    install(&db)?;
    crate::storage::raft_bindings::install(&db)?;
    let original = request(1, 1000);
    record(&db, &original, vec![1])?;
    db.execute("INSERT INTO __sys_raft_binding_intents(parent_client,parent_sequence,ordinal,format,fingerprint,body,args,phase,selected,result_digest,next_at,settlement,settlement_client,settlement_sequence) VALUES(?1,?2,?2,1,?3,?4,X'',5,NULL,NULL,0,?4,?1,?2)",
        params![original.id.client.bytes().as_slice(),1_u64.to_be_bytes().as_slice(),[9_u8;32].as_slice(),b"{}".as_slice()])?;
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
    // The private, proof-gated confirmation owner is the only production
    // remover; exercise the pruning boundary independently of that owner.
    db.execute("DELETE FROM __sys_raft_binding_intents", [])?;
    prune(&db, original.id.client, 1, 1001)?;
    assert_eq!(client(&db, original.id.client)?, Some((1, 1)));
    Ok(())
}
