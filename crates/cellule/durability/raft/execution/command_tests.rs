// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::storage::CommandDatabase;

fn attempt(client: u8, sequence: u64, operation: &str) -> anyhow::Result<CommandAttempt> {
    Ok(CommandAttempt {
        request: CommandRequest {
            id: CommandId::new(ClientId::new([client; 16])?, sequence)?,
            operation: operation.into(),
            contract_digest: [3; 32],
            request_digest: [4; 32],
            durability: Durability::S3,
            retry_until_ms: 2000,
        },
        proposal: ProposalId::new([5; 16])?,
        preview: ImageId::new([6; 16])?,
        inputs: CommandInputs {
            now_unix_millis: 1100,
            random: [7; 32],
        },
    })
}

#[test]
fn invocation_owner_can_settle_at_capacity() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let limits = ExecutionLimits {
        max_retained_receipts: 3,
        max_client_identities: 2,
        receipt_maintenance: None,
        ..ExecutionLimits::default()
    };
    let mut database = CommandDatabase::open(
        &temp.path().join("cell.sqlite"),
        None,
        limits.max_image_bytes,
    )?;
    receipts::install(database.framework())?;
    let mut parent = attempt(1, 1, "Call")?;
    parent.inputs.now_unix_millis = 900;
    let fill = attempt(1, 2, "Fill")?;
    let outsider = attempt(2, 1, "Other")?;
    let settlement = attempt(9, 1, receipts::SETTLE_INVOCATION)?;
    let owner = settlement.request.id.client;
    database.transaction(parent.inputs, |tx| {
        let connection = tx.framework()?;
        receipts::record_rpc_step(&connection, &parent.request, &limits, 1, 1000)?;
        receipts::reserve_owner_identity(&connection, owner, limits.max_client_identities)?;
        finish(limits, &connection, Some(owner))
    })?;
    assert_eq!(receipts::occupied_slots(database.framework())?, 2);
    assert!(matches!(
        prepare(
            database.framework(),
            limits,
            &mut None,
            &outsider,
            true,
            Some(owner)
        ),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    assert!(matches!(
        prepare(
            database.framework(),
            limits,
            &mut None,
            &fill,
            true,
            Some(owner)
        )?,
        Admission::New(None)
    ));
    apply(&mut database, limits, &fill, None, Some(owner), |_| {
        Ok(vec![6])
    })?;
    assert_eq!(receipts::occupied_slots(database.framework())?, 3);
    assert!(matches!(
        prepare(
            database.framework(),
            limits,
            &mut None,
            &fill,
            true,
            Some(owner)
        )?,
        Admission::Duplicate
    ));
    for operation in ["Fill", receipts::SETTLE_INVOCATION] {
        let next = attempt(1, 3, operation)?;
        assert!(matches!(
            prepare(
                database.framework(),
                limits,
                &mut None,
                &next,
                true,
                Some(owner)
            ),
            Err(ExecutionError::Refused(CommandFailure::Overloaded))
        ));
    }

    // Stale selection must leave the reserved slot and owner sequence intact.
    assert!(matches!(
        prepare(
            database.framework(),
            limits,
            &mut None,
            &settlement,
            true,
            Some(owner)
        )?,
        Admission::New(None)
    ));
    assert!(matches!(
        apply(
            &mut database,
            limits,
            &settlement,
            None,
            Some(owner),
            |_| Ok(vec![0])
        ),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    assert_eq!(receipts::client(database.framework(), owner)?, Some((0, 0)));
    assert_eq!(receipts::occupied_slots(database.framework())?, 3);

    let (selected, minimum) = receipts::due_invocation(database.framework(), 1100)?.unwrap();
    apply(
        &mut database,
        limits,
        &settlement,
        None,
        Some(owner),
        |tx| {
            let connection = tx.framework()?;
            let changed = receipts::settle_invocation(
                &connection,
                selected,
                minimum,
                tx.inputs().now_unix_millis,
            )?;
            assert!(changed);
            Ok(vec![1])
        },
    )?;
    let original =
        receipts::lookup_rpc_identity(database.framework(), &parent.request, &limits)?.unwrap();
    assert_eq!(original.rpc, RpcReceiptState::Interrupted { step: 1 });
    assert_eq!(original.minimum_durability, Durability::S3);
    assert_eq!(receipts::client(database.framework(), owner)?, Some((1, 0)));
    assert_eq!(receipts::occupied_slots(database.framework())?, 3);
    Ok(())
}

#[test]
fn checkpoint_rolls_back_when_the_owner_identity_cannot_fit() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let limits = ExecutionLimits {
        max_client_identities: 1,
        ..ExecutionLimits::default()
    };
    let mut database = CommandDatabase::open(
        &temp.path().join("cell.sqlite"),
        None,
        limits.max_image_bytes,
    )?;
    receipts::install(database.framework())?;
    let parent = attempt(1, 1, "Call")?;
    let owner = ClientId::new([9; 16])?;
    let result = database.transaction(parent.inputs, |tx| {
        let connection = tx.framework()?;
        receipts::record_rpc_step(&connection, &parent.request, &limits, 1, 1500)?;
        receipts::reserve_owner_identity(&connection, owner, limits.max_client_identities)?;
        finish(limits, &connection, Some(owner))
    });
    assert!(matches!(
        private_failure(result.unwrap_err()),
        ExecutionError::Refused(CommandFailure::Overloaded)
    ));
    assert_eq!(
        receipts::client(database.framework(), parent.request.id.client)?,
        None
    );
    assert_eq!(receipts::occupied_slots(database.framework())?, 0);
    Ok(())
}

#[test]
fn funded_source_recovery_exchanges_its_existing_slot_without_pruning() -> anyhow::Result<()> {
    use crate::storage::raft_binding_recovery::CLAIM;

    let temp = tempfile::tempdir()?;
    let limits = ExecutionLimits {
        max_client_identities: 2,
        max_retained_receipts: 5,
        ..Default::default()
    };
    let mut database = CommandDatabase::open(
        &temp.path().join("funded.sqlite"),
        None,
        limits.max_image_bytes,
    )?;
    receipts::install(database.framework())?;
    let parent = attempt(1, 1, "Call")?;
    let recovery = attempt(9, 1, CLAIM)?;
    let owner = recovery.request.id.client;
    database.transaction(parent.inputs, |tx| {
        let connection = tx.framework()?;
        connection.execute_batch(
            "CREATE TABLE __sys_raft_binding_intents(phase);
             INSERT INTO __sys_raft_binding_intents VALUES(0);",
        )?;
        receipts::record_rpc_step(&connection, &parent.request, &limits, 1, 1500)?;
        receipts::reserve_owner_identity(&connection, owner, limits.max_client_identities)?;
        finish(limits, &connection, Some(owner))
    })?;
    assert_eq!(receipts::client(database.framework(), owner)?, Some((0, 0)));
    assert_eq!(receipts::retained_count(database.framework())?, 1);
    assert_eq!(receipts::occupied_slots(database.framework())?, 5);

    let legacy = attempt(1, 2, "Unscoped")?;
    assert!(matches!(
        apply(&mut database, limits, &legacy, None, None, |_| Ok(vec![9])),
        Err(ExecutionError::Refused(
            CommandFailure::UnsupportedCapability
        ))
    ));
    assert_eq!(receipts::retained_count(database.framework())?, 1);
    assert_eq!(receipts::occupied_slots(database.framework())?, 5);

    assert!(matches!(
        prepare(
            database.framework(),
            limits,
            &mut None,
            &recovery,
            true,
            Some(owner)
        )?,
        Admission::New(None)
    ));
    apply(&mut database, limits, &recovery, None, Some(owner), |tx| {
        let connection = tx.framework()?;
        connection.execute("UPDATE __sys_raft_binding_intents SET phase=4", [])?;
        tx.pin_binding_receipt(recovery.request.id)?;
        Ok(vec![2])
    })?;
    assert_eq!(receipts::client(database.framework(), owner)?, Some((1, 0)));
    assert_eq!(receipts::retained_count(database.framework())?, 2);
    assert_eq!(receipts::occupied_slots(database.framework())?, 5);
    assert!(matches!(
        prepare(
            database.framework(),
            limits,
            &mut None,
            &recovery,
            true,
            Some(owner)
        )?,
        Admission::Duplicate
    ));
    Ok(())
}

#[test]
fn expired_receipts_reclaim_bytes_before_the_slot_watermark() -> anyhow::Result<()> {
    let temp = tempfile::tempdir()?;
    let limits = ExecutionLimits {
        max_image_bytes: 4 << 20,
        receipt_reserve_bytes: 256 << 10,
        ..Default::default()
    };
    let mut db = CommandDatabase::open(
        &temp.path().join("cell.sqlite"),
        None,
        limits.max_image_bytes,
    )?;
    receipts::install(db.framework())?;
    let counter = |sequence| -> anyhow::Result<CommandAttempt> {
        let mut command = attempt(1, sequence, "Increment")?;
        command.request.durability = Durability::Quorum;
        Ok(command)
    };
    // Match the counter's eight-byte results. Stop at the first refused
    // transaction so the retained set is exactly at its live byte bound.
    let mut next = 1;
    loop {
        let command = counter(next)?;
        let result = db.transaction(command.inputs, |tx| {
            record(limits, &command, next.to_be_bytes().to_vec(), tx, None)
        });
        if let Err(error) = result {
            assert_eq!(
                error.downcast_ref::<CommandFailure>(),
                Some(&CommandFailure::Overloaded)
            );
            break;
        }
        next += 1;
        assert!(next < 3072);
    }
    let before = db.frozen_capacity(limits.max_image_bytes)?.receipt_bytes;
    assert!(before >= limits.receipt_reserve_bytes * 3 / 4);
    let mut command = counter(next)?;
    command.request.retry_until_ms = 4000;
    let mut cursor = None;
    command.inputs.now_unix_millis = 2000;
    let Admission::New(live) = prepare(db.framework(), limits, &mut cursor, &command, true, None)?
    else {
        anyhow::bail!("new request treated as duplicate")
    };
    assert_eq!(live.map_or(0, |p| p.rows_removed), 0);
    command.inputs.now_unix_millis += 1;
    let disabled = ExecutionLimits {
        receipt_maintenance: None,
        ..limits
    };
    assert!(matches!(
        prepare(db.framework(), disabled, &mut cursor, &command, true, None)?,
        Admission::New(None)
    ));
    assert!(matches!(
        prepare(
            db.framework(),
            limits,
            &mut cursor,
            &counter(1)?,
            true,
            None
        )?,
        Admission::Duplicate
    ));
    // The old slot-only trigger would take this path even after expiry.
    assert!(matches!(
        apply(&mut db, disabled, &command, None, None, |_| {
            Ok(next.to_be_bytes().to_vec())
        }),
        Err(ExecutionError::Refused(CommandFailure::Overloaded))
    ));
    let Admission::New(expired) =
        prepare(db.framework(), limits, &mut cursor, &command, true, None)?
    else {
        anyhow::bail!("new request treated as duplicate")
    };
    let plan = expired.expect("byte pressure must trigger maintenance");
    assert!(plan.rows_removed > 0 && plan.rows_removed <= 128);
    apply(&mut db, limits, &command, Some(plan), None, |_| {
        Ok(next.to_be_bytes().to_vec())
    })?;
    assert!(db.frozen_capacity(limits.max_image_bytes)?.receipt_bytes < before);
    assert!(matches!(
        prepare(
            db.framework(),
            limits,
            &mut cursor,
            &counter(1)?,
            true,
            None
        ),
        Err(ExecutionError::Refused(CommandFailure::CommandExpired))
    ));
    assert!(matches!(
        prepare(db.framework(), limits, &mut cursor, &command, true, None)?,
        Admission::Duplicate
    ));
    Ok(())
}
