// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]

use super::super::raft_binding_recovery::{self as recovery, ClaimOutcome, Origin};
use super::*;
use crate::application::consensus::{
    CommandAdmission, Durability, OperationContract, OperationKind,
};
use crate::raft::execution::CommandRequest;
use cellule_logic::{
    cell_group::CellId,
    consensus::{ClusterId, GroupId, IncarnationId, NamespaceId, ProposalId},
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
fn install_defines_only_what_is_missing() -> Result<()> {
    let db = Connection::open_in_memory()?;
    let definitions = |db: &Connection| -> Result<i64> {
        Ok(db.query_row("PRAGMA schema_version", [], |row| row.get(0))?)
    };
    install(&db)?;
    let installed = definitions(&db)?;
    install(&db)?;
    assert_eq!(definitions(&db)?, installed);
    db.execute_batch("DROP INDEX __sys_raft_binding_due")?;
    install(&db)?;
    let restored: i64 = db.query_row(
        "SELECT count(*) FROM sqlite_schema WHERE name='__sys_raft_binding_due'",
        [],
        |row| row.get(0),
    )?;
    assert_eq!(restored, 1);
    Ok(())
}

#[test]
fn releases_a_tentative_destination_at_the_page_ceiling() -> Result<()> {
    let db = Connection::open_in_memory()?;
    db.pragma_update(None, "page_size", 512)?;
    crate::raft::receipts::install(&db)?;
    install(&db)?;
    let scope = history()?;
    let epoch = [6; 16];
    let lane = 1;
    let widths = [
        16, 16, 0, 12, 27, 18, 16, 12, 18, 14, 57, 7, 27, 3, 12, 3, 1, 57, 12, 27, 180, 57, 3, 12,
        1, 180, 1, 100, 14, 18, 27, 1, 14, 16, 14, 57, 100, 7, 27,
    ];
    let targets: Vec<_> = widths
        .into_iter()
        .enumerate()
        .map(|(index, width)| {
            Ok(CellHistory {
                cell: CellId::new(format!("c{index:04}{}", "x".repeat(width)))?,
                ..scope.clone()
            })
        })
        .collect::<Result<_>>()?;
    let unarmed = &targets[19];
    db.execute_batch("BEGIN")?;
    for target in &targets {
        DestinationSequence::tentative(&db, epoch, lane, target)?.reserve(&db)?;
        if target != unarmed {
            DestinationSequence::read(&db, epoch, lane, target)?.advance(&db)?;
        }
    }
    db.execute_batch("COMMIT")?;

    let pages: u64 = db.pragma_query_value(None, "page_count", |row| row.get(0))?;
    let free: u64 = db.pragma_query_value(None, "freelist_count", |row| row.get(0))?;
    assert_eq!(free, 0);
    db.pragma_update(None, "max_page_count", pages)?;

    db.execute_batch("BEGIN")?;
    DestinationSequence::read(&db, epoch, lane, unarmed)?.release_unarmed(&db)?;
    assert!(DestinationSequence::read(&db, epoch, lane, unarmed)?
        .previous
        .is_none());
    db.execute_batch("ROLLBACK; BEGIN")?;
    let opened = DestinationSequence::read(&db, epoch, lane, unarmed)?;
    assert_eq!(opened.previous, Some([0; 8]));
    opened.release_unarmed(&db)?;
    db.execute_batch("COMMIT")?;

    assert!(DestinationSequence::read(&db, epoch, lane, unarmed)?
        .previous
        .is_none());
    for target in targets.iter().filter(|target| *target != unarmed) {
        assert_eq!(
            DestinationSequence::tentative(&db, epoch, lane, target)?.next,
            2
        );
    }
    assert_eq!(
        db.pragma_query_value(None, "page_count", |row| row.get::<_, u64>(0))?,
        pages
    );
    Ok(())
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
    first.reserve(&tx)?;
    let competing = competing_first.reserve(&tx).unwrap_err();
    assert_eq!(
        competing.downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::CommandConflict)
    );
    assert!(DestinationSequence::tentative(&tx, epoch, 0, &target).is_err());
    DestinationSequence::read(&tx, epoch, 0, &target)?.advance(&tx)?;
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
    advance_destination(&db, epoch, 0, &target)?;
    db.execute_batch("ROLLBACK TO prepare_intent; RELEASE prepare_intent")?;
    let first = DestinationSequence::tentative(&db, epoch, 0, &target)?;
    assert_eq!(first.next, 1);
    first.reserve(&db)?;
    DestinationSequence::read(&db, epoch, 0, &target)?.advance(&db)?;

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
fn prepare_opens_only_a_resolved_target_and_rolls_back_the_reservation() -> Result<()> {
    let db = Connection::open_in_memory()?;
    let (mut intent, source, origin, _) = source_intent(&db)?;
    db.execute_batch("DELETE FROM __sys_raft_binding_intents; BEGIN; SAVEPOINT prepare_intent")?;

    let key = recovery::Key {
        client: intent.parent.client.bytes(),
        sequence: intent.parent.sequence(),
        ordinal: intent.ordinal,
        fingerprint: intent.fingerprint,
    };
    let opened = stage_intent(&db, &intent, 999)?.expect("known history opens in prepare");
    assert_eq!(opened.target.sequence, intent.child.sequence());
    assert_eq!(opened.deadline_unix_ms, intent.deadline_unix_ms);
    assert!(recovery::observe_target_source(
        &db,
        &source,
        origin,
        999,
        intent.source_durability,
        &opened,
    )?);
    let destination = DestinationSequence::read(&db, intent.epoch, intent.lane, &intent.candidate)?;
    assert_eq!(destination.previous, Some([0; 8]));
    assert_eq!(destination.next, intent.child.sequence());
    db.execute_batch("ROLLBACK TO prepare_intent; RELEASE prepare_intent")?;
    assert!(recovery::read(&db, &key)?.is_none());
    let destination = DestinationSequence::read(&db, intent.epoch, intent.lane, &intent.candidate)?;
    assert_eq!(destination.previous, None);

    intent.enroll = true;
    intent.route.history_hint = None;
    assert!(stage_intent(&db, &intent, 999)?.is_none());
    let (unresolved, phase) = recovery::read(&db, &key)?.unwrap();
    assert_eq!(phase, 0);
    assert!(unresolved.selected.is_none());
    assert!(unresolved.reservation_arm.is_none());
    db.execute_batch("ROLLBACK")?;
    Ok(())
}

#[test]
fn source_reservation_and_expired_claim_choose_one_outcome() -> Result<()> {
    let db = Connection::open_in_memory()?;
    let (intent, source, origin, maintenance) = source_intent(&db)?;
    let target = &intent.candidate;
    let next = || DestinationSequence::read(&db, intent.epoch, intent.lane, target);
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
    let check_source = |request: &PrepareRead, now| {
        recovery::observe_target_source(&db, &source, origin, now, Durability::Quorum, request)
    };

    db.execute_batch("BEGIN")?;
    let expired = open_reservation_in(&db, &intent, target, 1000)
        .map(|_| ())
        .unwrap_err();
    assert_eq!(
        expired.downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::CommandExpired)
    );
    assert_eq!(next()?.next, 1);
    let opened = open_reservation_in(&db, &intent, target, 999)?;
    assert_eq!(opened.target.sequence, 1);
    assert_eq!(opened.deadline_unix_ms, 1000);
    assert!(check_source(&opened, 999)?);
    assert!(!check_source(&opened, 1000)?);
    assert_eq!(next()?.previous, Some([0; 8]));
    let pending = recovery::due(&db, 1000)?.unwrap();
    assert_eq!(pending.target_history()?, *target);
    assert_eq!(
        serde_json::to_vec(&opened)?,
        serde_json::to_vec(&PrepareRead::from_pending(&pending)?)?
    );
    let early_claim =
        recovery::claim(&db, &source, origin, 999, &opened.intent, &maintenance).unwrap_err();
    assert_eq!(
        early_claim.downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::Unavailable)
    );
    assert_eq!(claim()?, ClaimOutcome::AbortReservation);
    assert!(!check_source(&opened, 999)?);
    let late_open = open_reservation_in(&db, &intent, target, 999)
        .map(|_| ())
        .unwrap_err();
    assert_eq!(
        late_open.downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::CommandConflict)
    );
    assert_eq!(next()?.previous, Some([0; 8]));

    db.execute_batch("ROLLBACK; BEGIN")?;
    assert_eq!(claim()?, ClaimOutcome::BeforeDispatch);
    db.execute_batch("COMMIT; BEGIN")?;
    let overtaken = open_reservation_in(&db, &intent, target, 999)
        .map(|_| ())
        .unwrap_err();
    assert_eq!(
        overtaken.downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::CommandConflict)
    );
    assert_eq!(next()?.previous, None);
    db.execute_batch("COMMIT")?;
    Ok(())
}

#[test]
fn source_reservation_requires_exact_selection_and_predecessor() -> Result<()> {
    let db = Connection::open_in_memory()?;
    let (mut intent, _, _, _) = source_intent(&db)?;
    let mut selected = intent.candidate.clone();
    selected.incarnation = IncarnationId::new([16; 16])?;
    let refuse = |result: Result<PrepareRead>| {
        assert_eq!(
            result
                .map(|_| ())
                .unwrap_err()
                .downcast_ref::<CommandFailure>(),
            Some(&CommandFailure::CommandConflict)
        );
    };
    db.execute_batch("BEGIN")?;
    refuse(open_reservation_in(&db, &intent, &selected, 999));

    advance_destination(&db, intent.epoch, intent.lane, &selected)?;
    intent.child = CommandId::new(intent.child.client, 2)?;
    db.execute(
        "UPDATE __sys_raft_binding_intents SET phase=2,selected=?1,body=?2",
        rusqlite::params![selected.incarnation.bytes().as_slice(), wire(&intent)?],
    )?;
    advance_destination(&db, intent.epoch, intent.lane, &intent.candidate)?;
    // Both histories have the same next sequence. Only the persisted selection opens.
    refuse(open_reservation_in(&db, &intent, &intent.candidate, 999));
    db.execute("UPDATE __sys_raft_binding_lanes SET busy=0", [])?;
    refuse(open_reservation_in(&db, &intent, &selected, 999));
    db.execute("UPDATE __sys_raft_binding_lanes SET busy=1", [])?;

    db.execute_batch("SAVEPOINT interfere")?;
    advance_destination(&db, intent.epoch, intent.lane, &selected)?;
    refuse(open_reservation_in(&db, &intent, &selected, 999));
    db.execute_batch("ROLLBACK TO interfere; RELEASE interfere")?;
    let opened = open_reservation_in(&db, &intent, &selected, 999)?;
    assert_eq!(opened.target.sequence, 2);
    assert!(opened.target.check_target(&selected).is_ok());
    assert_eq!(
        DestinationSequence::tentative(&db, intent.epoch, intent.lane, &selected)?.next,
        2
    );
    db.execute_batch("ROLLBACK")?;
    assert_eq!(
        DestinationSequence::tentative(&db, intent.epoch, intent.lane, &selected)?.next,
        1
    );
    Ok(())
}

#[test]
fn source_arm_advances_only_the_proven_reservation_at_full_page_capacity() -> Result<()> {
    for predecessor in [0, 1] {
        arm_at_page_capacity(predecessor)?;
    }
    Ok(())
}

fn arm_at_page_capacity(predecessor: u64) -> Result<()> {
    use crate::raft::execution::binding_seal::{
        ExpectedSourceDecision, TargetOperation, TargetRead,
    };
    use crate::raft::version::CellVersionObservation;
    use cellule_logic::cell_group::{
        CellImage, CellImageCommitment, CellVersion, CommitWitness, MutationSequence,
    };
    use cellule_logic::consensus::{LogIndex, LogPosition, Term};

    let db = Connection::open_in_memory()?;
    crate::raft::receipts::install(&db)?;
    let (mut intent, source, origin, mut maintenance) = source_intent(&db)?;
    db.execute_batch("CREATE TABLE pressure(payload BLOB); BEGIN")?;
    if predecessor != 0 {
        advance_destination(&db, intent.epoch, intent.lane, &intent.candidate)?;
        intent.child = CommandId::new(intent.child.client, predecessor + 1)?;
        db.execute(
            "UPDATE __sys_raft_binding_intents SET body=?1",
            [wire(&intent)?],
        )?;
    }
    let target = &intent.candidate;
    let schema = [23; 32];
    let next = || DestinationSequence::read(&db, intent.epoch, intent.lane, target);
    let opened = open_reservation_in(&db, &intent, target, 999)?;
    assert_eq!(next()?.previous, Some(predecessor.to_be_bytes()));
    assert_eq!(
        db.query_row(
            "SELECT reservation_arm FROM __sys_raft_binding_intents",
            [],
            |row| row.get::<_, Vec<u8>>(0)
        )?,
        [0; 32],
    );
    db.execute_batch("COMMIT")?;
    let original_limit: u64 = db.pragma_query_value(None, "max_page_count", |row| row.get(0))?;
    let pages: u64 = db.pragma_query_value(None, "page_count", |row| row.get(0))?;
    db.pragma_update(None, "max_page_count", pages)?;
    assert_eq!(
        db.execute("INSERT INTO pressure VALUES(zeroblob(1048576))", [])
            .unwrap_err()
            .sqlite_error_code(),
        Some(rusqlite::ErrorCode::DiskFull),
    );
    db.execute_batch("BEGIN")?;
    let reservation = TargetOperation::Reserve(Box::new(PrepareSource::new(
        &source,
        schema,
        1,
        opened.clone(),
    )));
    let observation = CellVersionObservation {
        version: CellVersion {
            history: target.clone(),
            sequence: MutationSequence::new(1)?,
            image: CellImage {
                epoch: 1,
                txid: 1,
                checksum: 19,
                commitment: CellImageCommitment::Materialized([17; 32]),
            },
        },
        witness: CommitWitness {
            group: origin.group,
            position: LogPosition {
                index: LogIndex::new(2),
                term: Term::new(1),
            },
            proposal: ProposalId::new([18; 16])?,
        },
    };
    let mut receipt = TargetReceipt {
        observation,
        durability: Durability::Quorum,
        kind: TargetRead::Reservation,
        operation_digest: reservation.proof_digest()?,
    };
    let try_arm = |now, receipt: &TargetReceipt| {
        arm_reservation_in(&db, &intent, target, (&source, schema), now, receipt)
    };
    receipt.operation_digest[0] ^= 1;
    assert!(try_arm(999, &receipt).is_err());
    assert_eq!(next()?.next, predecessor + 1);
    receipt.operation_digest[0] ^= 1;
    assert!(try_arm(1000, &receipt).is_err());
    assert_eq!(next()?.next, predecessor + 1);

    let proved = try_arm(999, &receipt)?;
    let mut different = proved.clone();
    let ExpectedSourceDecision::Armed(arm) = &mut different.expected else {
        anyhow::bail!("the arm must carry the reservation witness")
    };
    arm[0] ^= 1;
    let observe =
        |read| recovery::observe_target_source(&db, &source, origin, 999, Durability::Quorum, read);
    assert!(observe(&proved)?);
    assert!(!observe(&different)?);
    assert!(!observe(&opened)?);
    assert_eq!(next()?.next, predecessor + 2);
    assert_eq!(
        db.pragma_query_value(None, "page_count", |row| row.get::<_, u64>(0))?,
        pages,
    );
    db.pragma_update(None, "max_page_count", original_limit)?;
    maintenance.request_digest =
        crate::application::consensus::command_request_digest(&serde_json::to_vec(&opened.intent)?);
    let claim = || {
        let outcome = recovery::claim(&db, &source, origin, 1000, &opened.intent, &maintenance)?;
        crate::raft::receipts::record_pinned_binding_recovery(
            &db,
            &maintenance,
            vec![outcome as u8],
        )?;
        Ok::<_, anyhow::Error>(outcome)
    };
    assert_eq!(claim()?, ClaimOutcome::RetireReservation);
    assert!(!observe(&proved)?);
    assert_eq!(next()?.next, predecessor + 2);

    db.execute_batch("ROLLBACK; BEGIN")?;
    assert_eq!(next()?.next, predecessor + 1);
    assert_eq!(claim()?, ClaimOutcome::AbortReservation);
    assert!(try_arm(999, &receipt).is_err());
    assert_eq!(next()?.next, predecessor + 1);
    let pending = recovery::due(&db, 1000)?.unwrap();
    let settlement = recovery::Settlement {
        key: pending.key,
        digest: pending.digest,
        candidate_lost: false,
    };
    let mut aborted = maintenance;
    aborted.id = CommandId::new(aborted.id.client, 2)?;
    aborted.operation = recovery::SETTLE_ABORT.into();
    aborted.request_digest =
        crate::application::consensus::command_request_digest(&serde_json::to_vec(&settlement)?);
    assert!(recovery::settle(
        &db,
        &source,
        origin,
        Durability::Quorum,
        &settlement,
        &aborted,
    )?);
    crate::raft::receipts::record_pinned_binding_recovery(&db, &aborted, vec![1])?;
    assert_eq!(
        next()?.previous,
        (predecessor != 0).then_some(predecessor.to_be_bytes())
    );
    db.execute_batch("COMMIT")?;
    Ok(())
}

fn advance_destination(
    db: &Connection,
    epoch: [u8; 16],
    lane: u64,
    history: &CellHistory,
) -> Result<()> {
    let destination = DestinationSequence::tentative(db, epoch, lane, history)?;
    if destination.previous.is_none() {
        destination.reserve(db)?;
    }
    DestinationSequence::read(db, epoch, lane, history)?.advance(db)
}

fn source_intent(db: &Connection) -> Result<(Intent, CellHistory, Origin, CommandRequest)> {
    install(db)?;
    let target = history()?;
    let mut source = target.clone();
    source.cell = CellId::new("Counter:source")?;
    source.incarnation = IncarnationId::new([4; 16])?;
    let origin = Origin {
        group: cellule_logic::cell_group::GroupHistory {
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
        "INSERT INTO __sys_raft_binding_intents(parent_client,parent_sequence,ordinal,format,fingerprint,body,phase,next_at)
         VALUES(?1,?2,?2,1,?3,?4,0,1000)",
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
    Ok((intent, source, origin, maintenance))
}
