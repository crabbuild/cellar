// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use crate::storage::CommandDatabase;
use cellule_logic::{
    cell_group::CellId,
    consensus::{ClusterId, IncarnationId, NamespaceId},
};

#[test]
#[allow(clippy::disallowed_methods)]
fn binding_seal_checks_policy_and_rolls_back_with_outer_transaction() -> anyhow::Result<()> {
    let class = RaftClass::new("Counter", 1, [21; 32])?.json_cell_rpc("Add", [22; 32])?;
    let target = class.contract("Add").unwrap();
    let history = CellHistory {
        cluster: ClusterId::new([24; 16])?,
        namespace: NamespaceId::new([25; 16])?,
        cell: CellId::new("Counter:target")?,
        incarnation: IncarnationId::new([26; 16])?,
    };
    let maintenance = CommandId::new(ClientId::new([23; 16])?, 1)?;
    let mut client = [26; 16];
    client[..4].copy_from_slice(b"RCB1");
    let original = CommandRequest {
        id: CommandId::new(ClientId::new(client)?, 1)?,
        operation: target.operation.clone(),
        contract_digest: target.digest,
        request_digest: [27; 32],
        durability: Durability::S3,
        retry_until_ms: 10,
    };
    let target_request = Request {
        format: 1,
        target_history: cell_image_history_digest(&history),
        source_claim: [29; 32],
        client,
        sequence: 1,
        operation: target.operation,
        contract: target.digest,
        request_digest: original.request_digest,
        durability: 2,
        retry_until_ms: 10,
    };
    let input = serde_json::to_vec(&target_request)?;
    let reservation_input = serde_json::to_vec(&ReservationRequest {
        target: target_request,
        deadline_unix_ms: 8,
    })?;
    let root = tempfile::tempdir()?;
    let limits = ExecutionLimits::default();
    let mut database = CommandDatabase::open(
        &root.path().join("target.sqlite"),
        None,
        limits.max_image_bytes,
    )?;
    receipts::install(database.framework())?;
    // The original business expiry is in the past. Sealing cannot dispatch it;
    // maintenance has its own admission clock and must preserve its S3 minimum.
    let inputs = CommandInputs {
        now_unix_millis: 1000,
        random: [28; 32],
    };
    assert!(class.validate_operation(&reservation_contract()).is_err());
    let expired_reservation = database
        .transaction(
            CommandInputs {
                now_unix_millis: 8,
                ..inputs
            },
            |tx| {
                reserve(
                    &class,
                    &history,
                    maintenance,
                    Durability::S3,
                    tx,
                    &reservation_input,
                    limits,
                )
            },
        )
        .unwrap_err();
    assert_eq!(
        expired_reservation.downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::CommandExpired)
    );
    let before_expiry = CommandInputs {
        now_unix_millis: 5,
        ..inputs
    };
    let reservation: anyhow::Result<()> = database.transaction(before_expiry, |tx| {
        assert_eq!(
            reserve(
                &class,
                &history,
                maintenance,
                Durability::S3,
                tx,
                &reservation_input,
                limits
            )?,
            [1]
        );
        assert_eq!(
            reserve(
                &class,
                &history,
                maintenance,
                Durability::S3,
                tx,
                &reservation_input,
                limits
            )?,
            [0]
        );
        let premature = execute(
            &class,
            &history,
            maintenance,
            Durability::S3,
            tx,
            &input,
            limits,
        )
        .unwrap_err();
        assert!(matches!(
            premature.downcast_ref::<ExecutionError>(),
            Some(ExecutionError::Refused(
                CommandFailure::UnsupportedCapability
            ))
        ));
        anyhow::bail!("outer reservation proof failed")
    });
    assert!(reservation.is_err());
    assert!(receipts::client(database.framework(), original.id.client)?.is_none());
    assert!(database
        .transaction(inputs, |tx| execute(
            &class,
            &history,
            maintenance,
            Durability::Quorum,
            tx,
            &input,
            limits
        ))
        .is_err());
    let mut different = history.clone();
    different.incarnation = IncarnationId::new([30; 16])?;
    let wrong_history = database
        .transaction(inputs, |tx| {
            execute(
                &class,
                &different,
                maintenance,
                Durability::S3,
                tx,
                &input,
                limits,
            )
        })
        .unwrap_err();
    assert_eq!(
        wrong_history.downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::WrongIncarnation)
    );
    assert!(receipts::client(database.framework(), original.id.client)?.is_none());
    let vacant = database
        .transaction(inputs, |tx| {
            execute(
                &class,
                &history,
                maintenance,
                Durability::S3,
                tx,
                &input,
                limits,
            )
        })
        .unwrap_err();
    assert!(matches!(
        vacant.downcast_ref::<ExecutionError>(),
        Some(ExecutionError::Refused(CommandFailure::CommandConflict))
    ));
    assert!(receipts::client(database.framework(), original.id.client)?.is_none());

    database.transaction(before_expiry, |tx| {
        assert_eq!(
            reserve(
                &class,
                &history,
                maintenance,
                Durability::S3,
                tx,
                &reservation_input,
                limits,
            )?,
            [1]
        );
        Ok(())
    })?;
    let seal_reserved = |tx: &CommandTransaction<'_>| -> anyhow::Result<()> {
        let connection = tx.framework()?;
        assert!(receipts::settle_binding_reservation(
            &connection,
            &original,
            [29; 32],
            receipts::BindingReservationDecision::Armed,
            &limits,
            inputs.now_unix_millis,
        )?);
        Ok(())
    };
    let rolled_back: anyhow::Result<()> = database.transaction(inputs, |tx| {
        seal_reserved(tx)?;
        anyhow::bail!("outer settlement failed")
    });
    assert!(rolled_back.is_err());
    assert_eq!(
        receipts::client(database.framework(), original.id.client)?,
        Some((0, 0))
    );
    database.transaction(inputs, seal_reserved)?;
    assert!(matches!(
        receipts::lookup_identity(database.framework(), &original, &limits),
        Err(ExecutionError::Uncertain)
    ));
    let result = database.transaction(inputs, |tx| {
        execute(
            &class,
            &history,
            maintenance,
            Durability::S3,
            tx,
            &input,
            limits,
        )
    })?;
    assert_eq!(result, [1]);
    for invalid in [vec![b' '; MAX_INPUT + 1], b"{}".to_vec()] {
        assert!(database
            .transaction(inputs, |tx| execute(
                &class,
                &history,
                maintenance,
                Durability::S3,
                tx,
                &invalid,
                limits
            ))
            .is_err());
    }
    Ok(())
}
