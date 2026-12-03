// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]

use super::*;
use cellar_logic::{
    cell_group::CellId,
    consensus::{ClusterId, IncarnationId, NamespaceId},
};

fn history() -> Result<CellHistory> {
    Ok(CellHistory {
        cluster: ClusterId::new([1; 16])?,
        namespace: NamespaceId::new([2; 16])?,
        cell: CellId::new("Counter:target")?,
        incarnation: IncarnationId::new([3; 16])?,
    })
}

#[test]
fn stale_tentative_destination_never_republishes_or_regresses_sequence() -> Result<()> {
    let mut db = Connection::open_in_memory()?;
    install(&db)?;
    let target = history()?;
    let epoch = [4; 16];
    let first = DestinationSequence::tentative(&db, epoch, 0, &target)?;
    let competing_first = DestinationSequence::tentative(&db, epoch, 0, &target)?;
    assert_eq!(first.next, 1);
    assert_eq!(competing_first.next, 1);
    assert_eq!(
        db.query_row(
            "SELECT count(*) FROM __sys_raft_binding_sequences",
            [],
            |r| r.get::<_, u64>(0)
        )?,
        0
    );

    let tx = db.transaction()?;
    first.advance(&tx)?;
    let competing = competing_first.advance(&tx).unwrap_err();
    assert_eq!(
        competing.downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::CommandConflict)
    );
    let second = DestinationSequence::tentative(&tx, epoch, 0, &target)?;
    let stale_second = DestinationSequence::tentative(&tx, epoch, 0, &target)?;
    assert_eq!(second.next, 2);
    second.advance(&tx)?;
    DestinationSequence::tentative(&tx, epoch, 0, &target)?.advance(&tx)?;
    let stale = stale_second.advance(&tx).unwrap_err();
    assert_eq!(
        stale.downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::CommandConflict)
    );
    tx.commit()?;
    assert_eq!(
        DestinationSequence::tentative(&db, epoch, 0, &target)?.next,
        4
    );
    assert_eq!(
        DestinationSequence::tentative(&db, epoch, 1, &target)?.next,
        1
    );
    Ok(())
}

#[test]
fn destination_advance_rolls_back_with_its_source_savepoint() -> Result<()> {
    let db = Connection::open_in_memory()?;
    install(&db)?;
    let target = history()?;
    let epoch = [4; 16];
    let first = DestinationSequence::tentative(&db, epoch, 0, &target)?;
    assert_eq!(
        first
            .advance(&db)
            .unwrap_err()
            .downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::CorruptState)
    );

    db.execute_batch("BEGIN; SAVEPOINT prepare_intent")?;
    DestinationSequence::tentative(&db, epoch, 0, &target)?.advance(&db)?;
    db.execute_batch("ROLLBACK TO prepare_intent; RELEASE prepare_intent")?;
    let first = DestinationSequence::tentative(&db, epoch, 0, &target)?;
    assert_eq!(first.next, 1);
    first.advance(&db)?;

    db.execute_batch("SAVEPOINT select_intent")?;
    DestinationSequence::tentative(&db, epoch, 0, &target)?.advance(&db)?;
    db.execute_batch("ROLLBACK TO select_intent; RELEASE select_intent; COMMIT")?;
    assert_eq!(
        DestinationSequence::tentative(&db, epoch, 0, &target)?.next,
        2
    );
    Ok(())
}

#[test]
fn source_dispatch_and_expired_claim_choose_one_outcome() -> Result<()> {
    use super::super::raft_binding_recovery::{self as recovery, ClaimOutcome, Origin};
    use crate::application::consensus::{
        CommandAdmission, Durability, OperationContract, OperationKind,
    };
    use crate::raft::execution::CommandRequest;
    use cellar_logic::consensus::{GroupId, ProposalId};

    let db = Connection::open_in_memory()?;
    install(&db)?;
    let target = history()?;
    let mut source = target.clone();
    source.cell = CellId::new("Counter:source")?;
    source.incarnation = IncarnationId::new([4; 16])?;
    let origin = Origin {
        group: cellar_logic::cell_group::GroupHistory {
            cluster: source.cluster,
            namespace: source.namespace,
            group: GroupId::new([5; 16])?,
            incarnation: IncarnationId::new([6; 16])?,
        },
        term: 1,
    };
    let mut client = [7; 16];
    client[..4].copy_from_slice(b"RCB1");
    let intent = Intent {
        parent: CommandId::new(ClientId::new([8; 16])?, 1)?,
        ordinal: 1,
        epoch: source.incarnation.bytes(),
        lane: 0,
        serial: 1,
        source_group: origin.group,
        source_term: origin.term,
        source_durability: Durability::Quorum,
        deadline_unix_ms: 1000,
        fingerprint: [9; 32],
        route: Route {
            cluster: target.cluster,
            namespace: target.namespace,
            cell: target.cell.clone(),
            schema: [10; 32],
            contract: OperationContract {
                operation: "Add".into(),
                kind: OperationKind::Command,
                digest: [11; 32],
            },
            admission: CommandAdmission::Public,
            durability: Durability::Quorum,
            max_input_bytes: 4096,
            max_result_bytes: 4096,
            max_retry_window_ms: 1000,
            json_only: true,
            history_hint: Some(target.clone()),
        },
        candidate: target.clone(),
        creation: ProposalId::new([12; 16])?,
        enroll: false,
        child: CommandId::new(ClientId::new(client)?, 1)?,
        retry_until_ms: 2000,
        input: vec![],
    };
    db.execute(
        "INSERT INTO __sys_raft_binding_lanes VALUES(?1,0,?2,1)",
        rusqlite::params![intent.epoch.as_slice(), 1_u64.to_be_bytes().as_slice()],
    )?;
    db.execute(
        "INSERT INTO __sys_raft_binding_intents(parent_client,parent_sequence,ordinal,format,fingerprint,body,args,phase,next_at)
         VALUES(?1,?2,?2,1,?3,?4,X'',0,1000)",
        rusqlite::params![intent.parent.client.bytes().as_slice(), 1_u64.to_be_bytes().as_slice(), intent.fingerprint.as_slice(), wire(&intent)?],
    )?;
    let maintenance = CommandRequest {
        id: CommandId::new(ClientId::new([13; 16])?, 1)?,
        operation: recovery::CLAIM.into(),
        contract_digest: [14; 32],
        request_digest: [15; 32],
        durability: Durability::Quorum,
        retry_until_ms: 3000,
    };
    let next = || {
        Ok::<_, anyhow::Error>(DestinationSequence::tentative(&db, intent.epoch, 0, &target)?.next)
    };
    let claim = || {
        let pending = recovery::due(&db, 1000)?.unwrap();
        recovery::claim(
            &db,
            &source,
            origin,
            1000,
            &pending.claim_request(),
            &maintenance,
        )
    };
    assert_eq!(next()?, 1);
    db.execute_batch("BEGIN")?;
    assert_eq!(
        authorize_dispatch_in(&db, &intent, &target, 1000)
            .unwrap_err()
            .downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::CommandExpired)
    );
    authorize_dispatch_in(&db, &intent, &target, 999)?;
    assert_eq!(next()?, 2);
    assert_eq!(claim()?, ClaimOutcome::RetireChild);
    db.execute_batch("ROLLBACK; BEGIN")?;
    assert_eq!(claim()?, ClaimOutcome::BeforeDispatch);
    db.execute_batch("COMMIT; BEGIN")?;
    assert_eq!(
        authorize_dispatch_in(&db, &intent, &target, 999)
            .unwrap_err()
            .downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::CommandConflict)
    );
    assert_eq!(next()?, 1);
    db.execute_batch("COMMIT")?;
    Ok(())
}
