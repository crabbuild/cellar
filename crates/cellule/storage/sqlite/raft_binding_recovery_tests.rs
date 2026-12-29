// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]
use super::super::raft_bindings::destination_key;
use super::*;
use cellule_logic::{
    cell_group::CellId,
    consensus::{ClientId, ClusterId, CommandId, NamespaceId},
};

fn fixture(phase: u8) -> Result<(Connection, CellHistory, Origin, Key)> {
    fixture_on(Connection::open_in_memory()?, phase, 256 * 1024)
}

fn fixture_on(
    db: Connection,
    phase: u8,
    input_bytes: usize,
) -> Result<(Connection, CellHistory, Origin, Key)> {
    crate::raft::receipts::install(&db)?;
    super::super::raft_bindings::install(&db)?;
    db.execute_batch("CREATE TABLE business(value); INSERT INTO business VALUES(37)")?;
    let scope = CellHistory {
        cluster: ClusterId::new([1; 16])?,
        namespace: NamespaceId::new([2; 16])?,
        cell: CellId::new("Counter:source")?,
        incarnation: IncarnationId::new([4; 16])?,
    };
    let origin = Origin {
        group: GroupHistory {
            cluster: scope.cluster,
            namespace: scope.namespace,
            group: GroupId::new([3; 16])?,
            incarnation: IncarnationId::new([5; 16])?,
        },
        term: 7,
    };
    let key = Key {
        client: [6; 16],
        sequence: 1,
        ordinal: 1,
        fingerprint: [7; 32],
    };
    let mut child_client = [8; 16];
    child_client[..4].copy_from_slice(b"RCB1");
    let args = vec![0x91; input_bytes];
    let body = IntentWire {
        epoch: scope.incarnation.bytes(),
        lane: 0,
        serial: 1,
        source_cluster: scope.cluster.bytes(),
        source_namespace: scope.namespace.bytes(),
        source_group: origin.group.group.bytes(),
        source_group_incarnation: origin.group.incarnation.bytes(),
        source_term: 7,
        source_durability: 2,
        deadline_unix_ms: 1000,
        cluster: scope.cluster.bytes(),
        namespace: scope.namespace.bytes(),
        cell: "Counter:target".into(),
        schema: [9; 32],
        operation: "Add".into(),
        contract: [10; 32],
        durability: 1,
        enroll: true,
        candidate: [11; 16],
        creation: [12; 16],
        child_client,
        child_sequence: 1,
        request_digest: crate::application::consensus::command_request_digest(&args),
        retry_until_ms: 60_000,
    };
    db.execute("INSERT INTO __sys_raft_binding_intents(parent_client,parent_sequence,ordinal,format,fingerprint,body,phase,selected,result_digest,next_at) VALUES(?1,?2,?3,1,?4,?5,?6,NULL,NULL,1000)",params![key.client.as_slice(),1_u64.to_be_bytes().as_slice(),1_u64.to_be_bytes().as_slice(),key.fingerprint.as_slice(),serde_json::to_vec(&body)?,phase])?;
    db.execute(
        "INSERT INTO __sys_raft_binding_lanes VALUES(?1,0,?2,?3)",
        params![
            body.epoch.as_slice(),
            1_u64.to_be_bytes().as_slice(),
            phase != 3
        ],
    )?;
    if matches!(phase, 1 | 3 | 6) {
        let target = CellHistory {
            cell: CellId::new(&body.cell)?,
            incarnation: IncarnationId::new(body.candidate)?,
            ..scope.clone()
        };
        let destination = destination_key(body.epoch, body.lane, &target);
        db.execute(
            "INSERT INTO __sys_raft_binding_sequences VALUES(?1,?2)",
            params![destination.as_slice(), 1_u64.to_be_bytes().as_slice()],
        )?;
    }
    Ok((db, scope, origin, key))
}

fn open_fixture_reservation(db: &Connection, pending: &Pending) -> Result<()> {
    let target = pending.target_history()?;
    db.execute(
        "UPDATE __sys_raft_binding_intents SET phase=7,selected=?1,reservation_arm=zeroblob(32)",
        [target.incarnation.bytes().as_slice()],
    )?;
    let destination = destination_key(pending.body.epoch, pending.body.lane, &target);
    db.execute(
        "INSERT INTO __sys_raft_binding_sequences VALUES(?1,?2)",
        params![
            destination.as_slice(),
            (pending.body.child_sequence - 1).to_be_bytes().as_slice()
        ],
    )?;
    Ok(())
}

fn maintenance() -> crate::raft::execution::CommandRequest {
    use cellule_logic::consensus::{ClientId, CommandId};
    crate::raft::execution::CommandRequest {
        id: CommandId::new(ClientId::new([31; 16]).unwrap(), 2).unwrap(),
        operation: SETTLE.into(),
        contract_digest: [32; 32],
        request_digest: [33; 32],
        durability: Durability::S3,
        retry_until_ms: 2000,
    }
}

fn claim_request(durability: Durability) -> CommandRequest {
    let mut request = maintenance();
    request.id = CommandId::new(request.id.client, 1).unwrap();
    request.operation = CLAIM.into();
    request.durability = durability;
    request
}

fn claim(
    db: &Connection,
    scope: &CellHistory,
    origin: Origin,
    now: u64,
    claim: &Claim,
    request: &CommandRequest,
) -> Result<ClaimOutcome> {
    let mut request = request.clone();
    request.request_digest = command_request_digest(&serde_json::to_vec(claim)?);
    let outcome = super::claim(db, scope, origin, now, claim, &request)?;
    if outcome != ClaimOutcome::Gone {
        crate::raft::receipts::record_pinned_binding_recovery(db, &request, vec![outcome as u8])?;
    }
    Ok(outcome)
}

fn settle(
    db: &Connection,
    scope: &CellHistory,
    origin: Origin,
    policy: Durability,
    settlement: &Settlement,
    request: &CommandRequest,
) -> Result<bool> {
    let mut request = request.clone();
    request.request_digest = command_request_digest(&serde_json::to_vec(settlement)?);
    let changed = super::settle(db, scope, origin, policy, settlement, &request)?;
    if changed {
        crate::raft::receipts::record_pinned_binding_recovery(db, &request, vec![1])?;
    }
    Ok(changed)
}

fn pinned(db: &Connection, id: CommandId) -> Result<bool> {
    Ok(db.query_row(
        "SELECT EXISTS(SELECT 1 FROM __sys_raft_receipts
         WHERE client_id=?1 AND sequence=?2 AND binding_recovery_pin=1)",
        params![
            id.client.bytes().as_slice(),
            id.sequence().to_be_bytes().as_slice()
        ],
        |row| row.get(0),
    )?)
}

fn busy(db: &Connection) -> Result<bool> {
    Ok(
        db.query_row("SELECT busy FROM __sys_raft_binding_lanes", [], |r| {
            r.get(0)
        })?,
    )
}

fn rows(db: &Connection, table: &str) -> Result<usize> {
    Ok(db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))?)
}

#[test]
fn source_decision_binds_the_current_selection_and_claim() -> Result<()> {
    let (db, scope, origin, key) = fixture(0)?;
    let prepared = read(&db, &key)?.unwrap().0.claim_request();
    let observe =
        |request, now, minimum| observe_source_decision(&db, &scope, origin, now, minimum, request);
    assert_eq!(
        observe(&prepared, 999, Durability::S3)?,
        Some(SourceDecision::Prepared)
    );
    assert_eq!(observe(&prepared, 1000, Durability::S3)?, None);
    assert_eq!(
        observe(&prepared, 999, Durability::Quorum)
            .unwrap_err()
            .downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::UnsupportedCapability)
    );

    let replacement = [41_u8; 16];
    db.execute(
        "UPDATE __sys_raft_binding_intents SET phase=2,selected=?1",
        [replacement.as_slice()],
    )?;
    assert_eq!(observe(&prepared, 999, Durability::S3)?, None);
    let selected = read(&db, &key)?.unwrap().0.claim_request();
    assert_eq!(
        observe(&selected, 999, Durability::S3)?,
        Some(SourceDecision::Prepared)
    );
    db.execute(
        "UPDATE __sys_raft_binding_lanes SET sequence=?1",
        [2_u64.to_be_bytes().as_slice()],
    )?;
    assert_eq!(
        observe(&selected, 999, Durability::S3)
            .unwrap_err()
            .downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::CorruptState)
    );
    db.execute(
        "UPDATE __sys_raft_binding_lanes SET sequence=?1",
        [1_u64.to_be_bytes().as_slice()],
    )?;

    let request = claim_request(Durability::S3);
    db.execute_batch("BEGIN")?;
    assert_eq!(
        claim(&db, &scope, origin, 1000, &selected, &request)?,
        ClaimOutcome::BeforeDispatch
    );
    db.execute_batch("COMMIT")?;
    assert_eq!(observe(&prepared, 1000, Durability::S3)?, None);
    assert_eq!(
        observe(&selected, 1000, Durability::S3)?,
        Some(SourceDecision::Claimed(ReceiptReference::new(
            &request,
            false,
            ClaimOutcome::BeforeDispatch
        )))
    );

    let mut missing = selected.clone();
    missing.key.ordinal += 1;
    assert_eq!(observe(&missing, 1000, Durability::S3)?, None);

    db.execute_batch("BEGIN")?;
    settle(
        &db,
        &scope,
        origin,
        Durability::S3,
        &Settlement {
            key,
            digest: selected.digest,
            candidate_lost: false,
        },
        &maintenance(),
    )?;
    db.execute_batch("COMMIT")?;
    assert_eq!(observe(&selected, 1000, Durability::S3)?, None);
    Ok(())
}

#[test]
fn source_prepare_authorizes_only_the_exact_target_reservation() -> Result<()> {
    use crate::raft::execution::binding_seal::{ExpectedSourceDecision, PrepareRead, Request};

    let (db, scope, origin, key) = fixture(0)?;
    let pending = read(&db, &key)?.unwrap().0;
    let request = PrepareRead::from_pending(&pending)?;
    let observe = |request: &PrepareRead, now, policy| {
        observe_target_source(&db, &scope, origin, now, policy, request)
    };
    assert!(!observe(&request, 999, Durability::S3)?);
    assert!(db
        .execute("UPDATE __sys_raft_binding_intents SET phase=7", [])
        .is_err());
    open_fixture_reservation(&db, &pending)?;
    db.execute("UPDATE __sys_raft_binding_intents SET phase=8", [])?;
    assert!(
        read(&db, &key).is_err(),
        "the reserved arm cannot prove dispatch"
    );
    db.execute("UPDATE __sys_raft_binding_intents SET phase=7", [])?;
    let request = PrepareRead::from_pending(&read(&db, &key)?.unwrap().0)?;
    assert!(observe(&request, 999, Durability::S3)?);
    assert!(!observe(&request, 1000, Durability::S3)?);
    assert_eq!(
        observe(&request, 999, Durability::Quorum)
            .unwrap_err()
            .downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::UnsupportedCapability)
    );

    let changes: [fn(&mut Request); 9] = [
        |target| target.target_history[0] ^= 1,
        |target| target.source_claim[0] ^= 1,
        |target| target.client[15] ^= 1,
        |target| target.sequence += 1,
        |target| target.operation.push('x'),
        |target| target.contract[0] ^= 1,
        |target| target.request_digest[0] ^= 1,
        |target| target.durability = 2,
        |target| target.retry_until_ms += 1,
    ];
    for change in changes {
        let mut changed = request.clone();
        change(&mut changed.target);
        assert!(!observe(&changed, 999, Durability::S3)?);
    }
    let mut changed = request.clone();
    changed.target_schema[0] ^= 1;
    assert!(!observe(&changed, 999, Durability::S3)?);
    let mut changed = request.clone();
    changed.deadline_unix_ms += 1;
    assert!(!observe(&changed, 999, Durability::S3)?);

    db.execute_batch("DELETE FROM __sys_raft_binding_sequences")?;
    assert!(observe(&request, 999, Durability::S3).is_err());
    db.execute(
        "UPDATE __sys_raft_binding_intents SET phase=2,selected=?1,reservation_arm=NULL",
        [[41_u8; 16].as_slice()],
    )?;
    assert!(!observe(&request, 999, Durability::S3)?);
    let replaced = read(&db, &key)?.unwrap().0;
    let mut reselected = PrepareRead::from_pending(&replaced)?;
    assert!(!observe(&reselected, 999, Durability::S3)?);
    open_fixture_reservation(&db, &replaced)?;
    assert!(observe(&reselected, 999, Durability::S3)?);
    let opened = reselected.clone();
    let claim_command = claim_request(Durability::S3);
    let reference = ReceiptReference::new(&claim_command, false, ClaimOutcome::AbortReservation);
    let mut aborted = opened.clone();
    aborted.expected = ExpectedSourceDecision::Aborted(reference.clone());
    assert!(!observe(&aborted, 999, Durability::S3)?);
    reselected.target = request.target;
    assert!(!observe(&reselected, 999, Durability::S3)?);
    db.execute_batch("BEGIN")?;
    assert_eq!(
        claim(
            &db,
            &scope,
            origin,
            1000,
            &replaced.claim_request(),
            &claim_command,
        )?,
        ClaimOutcome::AbortReservation
    );
    db.execute_batch("COMMIT; BEGIN")?;
    assert!(!observe(&opened, 999, Durability::S3)?);
    assert!(observe(&aborted, 1000, Durability::S3)?);
    assert!(read(&db, &key)?.unwrap().0.reservation_arm.is_none());
    db.execute_batch("SAVEPOINT malformed_abort_arm")?;
    db.execute(
        "UPDATE __sys_raft_binding_intents SET reservation_arm=?1",
        [[1_u8; 32].as_slice()],
    )?;
    assert!(observe(&aborted, 1000, Durability::S3).is_err());
    db.execute_batch("ROLLBACK TO malformed_abort_arm; RELEASE malformed_abort_arm")?;
    let mut other_receipt = reference.clone();
    other_receipt.sequence += 1;
    aborted.expected = ExpectedSourceDecision::Aborted(other_receipt);
    assert!(!observe(&aborted, 1000, Durability::S3)?);
    aborted.expected = ExpectedSourceDecision::Aborted(reference.clone());
    aborted.target = reselected.target;
    assert!(!observe(&aborted, 1000, Durability::S3)?);
    assert_eq!(
        observe_source_decision(
            &db,
            &scope,
            origin,
            1000,
            Durability::S3,
            &replaced.claim_request()
        )?,
        Some(SourceDecision::Claimed(reference))
    );
    let settlement = Settlement {
        key,
        digest: replaced.digest,
        candidate_lost: false,
    };
    let attempted_release = settle(
        &db,
        &scope,
        origin,
        Durability::S3,
        &settlement,
        &maintenance(),
    )
    .unwrap_err();
    assert_eq!(
        attempted_release.downcast_ref::<CommandFailure>(),
        Some(&CommandFailure::CommandConflict)
    );
    assert_eq!(rows(&db, "__sys_raft_binding_sequences")?, 1);
    assert!(busy(&db)?);
    let mut proved_abort = maintenance();
    proved_abort.operation = SETTLE_ABORT.into();
    settle(
        &db,
        &scope,
        origin,
        Durability::S3,
        &settlement,
        &proved_abort,
    )?;
    assert_eq!(rows(&db, "__sys_raft_binding_sequences")?, 0);
    assert!(!busy(&db)?);
    let receipt = ReceiptReference::new(&proved_abort, false, ClaimOutcome::AbortReservation);
    assert!(
        read(&db, &settlement.key)?.unwrap().0.recovery
            == Some(RecoveryReceipt::Settlement(receipt))
    );
    db.execute_batch("ROLLBACK")?;
    Ok(())
}

#[test]
fn recovery_claim_and_exact_settlement_preserve_business_and_original_identity() -> Result<()> {
    let (db, scope, origin, key) = fixture(0)?;
    let original_input = vec![0x91; 256 * 1024];
    assert!(due(&db, 999)?.is_none());
    let discovered = due(&db, 1000)?.unwrap();
    assert!(serde_json::to_vec(&discovered)?.len() < MAX_METADATA);
    let claim_input = discovered.claim_request();
    let original_target = crate::raft::execution::binding_seal::Request::for_claim(
        &discovered,
        &discovered.target_history()?,
    )?;
    assert_eq!(
        original_target.request_digest,
        crate::application::consensus::command_request_digest(&original_input)
    );
    let command =
        crate::raft::effects::scan::DueEffect::Binding(Box::new(discovered.clone())).command()?;
    assert_eq!(command.0, CLAIM);
    assert_eq!(command.1, serde_json::to_vec(&claim_input)?);
    assert_eq!(reserved_slots(&db)?, 3);
    let request = claim_request(Durability::S3);
    db.execute_batch("BEGIN")?;
    assert!(claim(
        &db,
        &scope,
        origin,
        1000,
        &claim_input,
        &claim_request(Durability::Quorum)
    )
    .is_err());
    assert!(claim(&db, &scope, origin, 999, &claim_input, &request).is_err());
    let mut changed = claim_input.clone();
    changed.digest[0] ^= 1;
    assert!(claim(&db, &scope, origin, 1000, &changed, &request).is_err());
    assert!(due(&db, 1000)?.unwrap().recovery.is_none());
    assert_eq!(
        claim(&db, &scope, origin, 1000, &claim_input, &request)?,
        ClaimOutcome::BeforeDispatch
    );
    db.execute_batch("ROLLBACK; BEGIN")?;
    assert!(due(&db, 1000)?.unwrap().recovery.is_none());
    assert_eq!(
        claim(&db, &scope, origin, 1000, &claim_input, &request)?,
        ClaimOutcome::BeforeDispatch
    );
    assert_eq!(
        db.query_row("SELECT phase FROM __sys_raft_binding_intents", [], |r| r
            .get::<_, u8>(0))?,
        4
    );
    db.execute_batch("COMMIT; BEGIN")?;
    let rediscovered = due(&db, 3000)?.unwrap();
    assert_eq!(rediscovered.digest, discovered.digest);
    assert_eq!(
        serde_json::to_vec(&rediscovered.claim_request())?,
        command.1
    );
    let target = CellHistory {
        cell: CellId::new(&rediscovered.body.cell)?,
        incarnation: IncarnationId::new(rediscovered.body.candidate)?,
        ..scope.clone()
    };
    let retirement =
        crate::raft::execution::binding_seal::Request::for_claim(&rediscovered, &target)?;
    assert_eq!(
        retirement.source_claim,
        crate::application::consensus::command_request_digest(&command.1)
    );
    assert!(retirement == original_target);
    assert!(
        crate::raft::execution::binding_seal::Request::for_claim(&rediscovered, &scope).is_err()
    );
    let mut fresh = scope.clone();
    fresh.incarnation = IncarnationId::new([20; 16])?;
    assert!(validate_source(&rediscovered, &fresh, origin, Durability::S3).is_err());
    assert!(validate_source(&rediscovered, &scope, origin, Durability::S3).is_ok());
    assert!(
        crate::raft::effects::scan::DueEffect::Binding(Box::new(rediscovered.clone()))
            .command()
            .is_err()
    );
    assert!(
        matches!(rediscovered.recovery, Some(RecoveryReceipt::Claim(ref receipt))
        if receipt.client == request.id.client.bytes() && receipt.sequence == request.id.sequence()
        && receipt.retry_until_ms == request.retry_until_ms && receipt.durability == 2
        && receipt.outcome == ClaimOutcome::BeforeDispatch)
    );
    assert!(pinned(&db, request.id)?);
    assert_eq!(reserved_slots(&db)?, 2);
    let mut successor_claim = request.clone();
    successor_claim.id = CommandId::new(request.id.client, 2)?;
    assert!(claim(
        &db,
        &scope,
        Origin {
            term: origin.term + 1,
            ..origin
        },
        3000,
        &claim_input,
        &successor_claim
    )
    .is_err());
    assert!(due(&db, 3000)?.unwrap().recovery == rediscovered.recovery);
    let mut settlement = Settlement {
        key: key.clone(),
        digest: [99; 32],
        candidate_lost: false,
    };
    assert!(settle(
        &db,
        &scope,
        origin,
        Durability::S3,
        &settlement,
        &maintenance()
    )
    .is_err());
    assert!(busy(&db)?);
    settlement.digest = discovered.digest;
    assert!(settle(
        &db,
        &scope,
        origin,
        Durability::Quorum,
        &settlement,
        &maintenance()
    )
    .is_err());
    settle(
        &db,
        &scope,
        origin,
        Durability::S3,
        &settlement,
        &maintenance(),
    )?;
    assert!(!busy(&db)?);
    // Logical settlement survives loss of its response. Discovery and receipt
    // ownership remain until the independent output proof is confirmed.
    assert_eq!(rows(&db, "__sys_raft_binding_intents")?, 1);
    let waiting = due(&db, 1000)?.unwrap();
    let Some(RecoveryReceipt::Settlement(reference)) = waiting.recovery.clone() else {
        anyhow::bail!("expected the settlement's receipt pin");
    };
    assert_eq!(reference.client, maintenance().id.client.bytes());
    assert!(!pinned(&db, request.id)?);
    assert!(pinned(&db, maintenance().id)?);
    assert_eq!(reserved_slots(&db)?, 1);
    assert_eq!(
        claim(&db, &scope, origin, 1000, &claim_input, &request)?,
        ClaimOutcome::Gone
    );
    assert!(matches!(
        due(&db, 1000)?.unwrap().recovery,
        Some(RecoveryReceipt::Settlement(_))
    ));
    assert_eq!(rows(&db, "__sys_raft_binding_sequences")?, 0);
    assert_eq!(
        db.query_row("SELECT value FROM business", [], |r| r.get::<_, u64>(0))?,
        37
    );
    // A replay after this lane is reused cannot release the new serial.
    db.execute(
        "UPDATE __sys_raft_binding_lanes SET sequence=?1,busy=1",
        [2_u64.to_be_bytes().as_slice()],
    )?;
    assert!(!settle(
        &db,
        &scope,
        origin,
        Durability::S3,
        &settlement,
        &maintenance(),
    )?);
    assert!(busy(&db)?);
    assert!(pinned(&db, maintenance().id)?);
    let mut confirmation = Confirmation {
        key: key.clone(),
        digest: waiting.digest,
        receipt: reference,
    };
    confirmation.receipt.sequence += 1;
    assert!(confirm(&db, &scope, origin, Durability::S3, &confirmation).is_err());
    confirmation.receipt.sequence -= 1;
    assert!(confirm(&db, &scope, origin, Durability::Quorum, &confirmation).is_err());
    confirm(&db, &scope, origin, Durability::S3, &confirmation)?;
    assert!(busy(&db)?, "confirmation GC released a reused lane");
    assert_eq!(rows(&db, "__sys_raft_binding_intents")?, 0);
    assert!(!pinned(&db, maintenance().id)?);
    assert_eq!(reserved_slots(&db)?, 0);
    confirm(&db, &scope, origin, Durability::S3, &confirmation)?;
    db.execute_batch("COMMIT")?;
    Ok(())
}

#[test]
fn confirmation_removes_an_overflowed_intent_at_the_page_ceiling() -> Result<()> {
    let db = Connection::open_in_memory()?;
    db.pragma_update(None, "page_size", 1024)?;
    crate::raft::receipts::install(&db)?;
    super::super::raft_bindings::install(&db)?;

    // The variable body widths exercised a page allocation when the old
    // table had to promote a full intent into an interior B-tree cell.
    let widths = [
        768, 810, 890, 900, 920, 935, 990, 1015, 1200, 1500, 2100, 2960,
    ];
    let key_at = |index: usize| {
        let mut client = (index as u128).to_be_bytes();
        client[0] = b'S';
        Key {
            client,
            sequence: 1,
            ordinal: 1,
            fingerprint: [b'F'; 32],
        }
    };
    let reference = ReceiptReference::new(
        &claim_request(Durability::S3),
        false,
        ClaimOutcome::RetireReservation,
    )
    .encode_storage();
    db.execute_batch("BEGIN")?;
    for index in 0..297 {
        let key = key_at(index);
        let width = widths[((index * 37) ^ (index / 3 + 12)) % widths.len()];
        db.execute(
            "INSERT INTO __sys_raft_binding_intents
               (parent_client,parent_sequence,ordinal,format,fingerprint,body,phase,selected,
                next_at,recovery_receipt,reservation_arm)
             VALUES(?1,?2,?2,1,?3,zeroblob(?4),5,?5,1000,?6,?7)",
            params![
                key.client.as_slice(),
                1_u64.to_be_bytes().as_slice(),
                key.fingerprint.as_slice(),
                width,
                [b'H'; 16].as_slice(),
                reference.as_slice(),
                [b'A'; 32].as_slice()
            ],
        )?;
    }
    db.execute_batch("COMMIT")?;
    let pages: u64 = db.pragma_query_value(None, "page_count", |row| row.get(0))?;
    let free: u64 = db.pragma_query_value(None, "freelist_count", |row| row.get(0))?;
    assert_eq!(free, 0);
    db.pragma_update(None, "max_page_count", pages)?;

    let key = key_at(124);
    let mut stale = key.clone();
    stale.fingerprint = [0; 32];
    assert!(remove(&db, &stale).is_err());
    db.execute_batch("BEGIN")?;
    remove(&db, &key)?;
    assert_eq!(rows(&db, "__sys_raft_binding_intents")?, 296);
    db.execute_batch("ROLLBACK; BEGIN")?;
    assert_eq!(rows(&db, "__sys_raft_binding_intents")?, 297);
    remove(&db, &key)?;
    db.execute_batch("COMMIT")?;
    assert_eq!(rows(&db, "__sys_raft_binding_intents")?, 296);
    assert_eq!(
        db.pragma_query_value(None, "page_count", |row| row.get::<_, u64>(0))?,
        pages
    );
    Ok(())
}

#[test]
fn source_claim_reuses_the_exact_intent_record_at_the_page_ceiling() -> Result<()> {
    for page_size in [512, 4096, 65_536] {
        for phase in [0, 1, 2, 7, 8] {
            let db = Connection::open_in_memory()?;
            db.pragma_update(None, "page_size", page_size)?;
            let initial = if phase == 1 { 1 } else { 0 };
            let (db, scope, origin, key) = fixture_on(db, initial, 64)?;
            let mut padded_body = serde_json::to_vec(&read(&db, &key)?.unwrap().0.body)?;
            // Overflow the smaller pages. The metadata limit fits locally in
            // a 64 KiB rowid-table leaf.
            let overflow_size = (page_size + 128).min(MAX_METADATA);
            padded_body.resize(padded_body.len().max(overflow_size), b' ');
            db.execute(
                "UPDATE __sys_raft_binding_intents SET body=?1",
                [padded_body],
            )?;
            let pending = read(&db, &key)?.unwrap().0;
            if phase == 2 {
                db.execute(
                    "UPDATE __sys_raft_binding_intents SET phase=2,selected=?1",
                    [pending.body.candidate.as_slice()],
                )?;
            }
            if phase >= 7 {
                open_fixture_reservation(&db, &pending)?;
            }
            if phase == 8 {
                db.execute(
                    "UPDATE __sys_raft_binding_intents SET phase=8,reservation_arm=?1",
                    [[7_u8; 32].as_slice()],
                )?;
                db.execute(
                    "UPDATE __sys_raft_binding_sequences SET sequence=?1",
                    [1_u64.to_be_bytes().as_slice()],
                )?;
            }
            let before = read(&db, &key)?.unwrap().0;
            let claim = before.claim_request();
            let request = claim_request(Durability::S3);
            let pages = || db.pragma_query_value(None, "page_count", |row| row.get::<_, u32>(0));
            let free = || db.pragma_query_value(None, "freelist_count", |row| row.get::<_, u32>(0));
            let limit: u32 = db.pragma_query_value(None, "max_page_count", |row| row.get(0))?;
            db.execute_batch("VACUUM")?;
            assert_eq!(free()?, 0);
            assert_eq!(
                db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM dbstat WHERE name='__sys_raft_binding_intents' AND pagetype='overflow')",
                    [],
                    |row| row.get::<_, bool>(0),
                )?,
                page_size < MAX_METADATA
            );
            let capped_pages = pages()?;
            db.pragma_update(None, "max_page_count", capped_pages)?;
            db.execute_batch("BEGIN")?;
            let outcome = super::claim(&db, &scope, origin, 1000, &claim, &request)?;
            let (claimed, claimed_phase) = read(&db, &key)?.unwrap();
            assert_eq!(claimed_phase, 4);
            assert_eq!(claimed.digest, before.digest);
            assert_eq!(claimed.reservation_arm, before.reservation_arm);
            assert!(
                claimed.recovery
                    == Some(RecoveryReceipt::Claim(ReceiptReference::new(
                        &request, false, outcome,
                    )))
            );
            let width: usize = db.query_row(
                "SELECT length(recovery_receipt) FROM __sys_raft_binding_intents",
                [],
                |row| row.get(0),
            )?;
            assert_eq!(
                width,
                if phase <= 1 {
                    RECOVERY_REFERENCE_BYTES
                } else {
                    RECOVERY_REFERENCE_SLOT
                }
            );
            assert_eq!(pages()?, capped_pages);
            db.execute_batch("ROLLBACK")?;
            let (restored, original_phase) = read(&db, &key)?.unwrap();
            assert_eq!(original_phase, phase);
            assert_eq!(restored.digest, before.digest);
            assert!(restored.recovery.is_none());

            // Fund the ordinary claim receipt before testing the settlement
            // reference exchange under its own full-page writer.
            db.pragma_update(None, "max_page_count", limit)?;
            db.execute_batch("BEGIN")?;
            let recorded = self::claim(&db, &scope, origin, 1000, &claim, &request)?;
            assert_eq!(recorded, outcome);
            db.execute_batch("COMMIT; VACUUM")?;
            assert_eq!(free()?, 0);
            let capped_pages = pages()?;
            db.pragma_update(None, "max_page_count", capped_pages)?;
            let settlement = Settlement {
                key: key.clone(),
                digest: before.digest,
                candidate_lost: false,
            };
            let mut settler = maintenance();
            settler.operation = outcome.settlement_operation().into();
            db.execute_batch("BEGIN")?;
            assert!(super::settle(
                &db,
                &scope,
                origin,
                Durability::S3,
                &settlement,
                &settler
            )?);
            let (settled, settled_phase) = read(&db, &key)?.unwrap();
            assert_eq!(settled_phase, 5);
            assert_eq!(settled.digest, before.digest);
            assert!(!pinned(&db, request.id)?);
            assert_eq!(pages()?, capped_pages);
            db.execute_batch("ROLLBACK")?;
            assert!(pinned(&db, request.id)?);
            assert_eq!(read(&db, &key)?.unwrap().1, 4);
        }
    }
    Ok(())
}

#[test]
fn compact_reference_preserves_wire_identity_and_checks_retained_shape() -> Result<()> {
    let (db, scope, origin, key) = fixture(0)?;
    assert!(db
        .execute(
            "UPDATE __sys_raft_binding_intents SET recovery_receipt=zeroblob(35)",
            [],
        )
        .is_err());
    let prepared = read(&db, &key)?.unwrap().0;
    let request = claim_request(Durability::S3);
    db.execute_batch("BEGIN")?;
    let outcome = super::claim(
        &db,
        &scope,
        origin,
        1000,
        &prepared.claim_request(),
        &request,
    )?;
    let reference = ReceiptReference::new(&request, false, outcome);
    let encoded = reference.encode_storage();
    let decoded = ReceiptReference::decode_storage(&encoded)?;
    assert_eq!(decoded, reference);
    assert_eq!(
        serde_json::to_vec(&decoded)?,
        serde_json::to_vec(&reference)?
    );
    for (offset, value) in [(32, 0), (33, 2), (34, 0), (35, 1)] {
        let mut candidate = encoded;
        candidate[offset] = value;
        db.execute(
            "UPDATE __sys_raft_binding_intents SET recovery_receipt=?1",
            [candidate.as_slice()],
        )?;
        assert!(read(&db, &key).is_err(), "invalid storage byte {offset}");
    }
    db.execute_batch("ROLLBACK")?;
    assert!(read(&db, &key)?.unwrap().0.recovery.is_none());
    Ok(())
}

#[test]
fn source_recovery_keeps_ordinary_receipt_pins_at_the_large_page_ceiling() -> Result<()> {
    use crate::raft::receipts;
    let db = Connection::open_in_memory()?;
    db.pragma_update(None, "page_size", 65_536)?;
    let (db, scope, origin, key) = fixture_on(db, 0, 64)?;
    db.execute_batch("CREATE TABLE pressure(payload BLOB)")?;
    db.pragma_update(None, "max_page_count", 16)?;
    let pages = || db.pragma_query_value(None, "page_count", |row| row.get::<_, u32>(0));
    while pages()? < 16 {
        db.execute("INSERT INTO pressure VALUES(zeroblob(65536))", [])?;
    }
    assert_eq!(pages()?, 16);
    assert_eq!(
        db.pragma_query_value(None, "freelist_count", |row| row.get::<_, u32>(0))?,
        0
    );
    assert_eq!(
        db.execute("INSERT INTO pressure VALUES(zeroblob(1048576))", [])
            .unwrap_err()
            .sqlite_error_code(),
        Some(rusqlite::ErrorCode::DiskFull),
    );

    let pending = due(&db, 1000)?.unwrap();
    let claim = pending.claim_request();
    let mut claimant = claim_request(Durability::S3);
    claimant.request_digest = command_request_digest(&serde_json::to_vec(&claim)?);
    db.execute_batch("BEGIN")?;
    let outcome = super::claim(&db, &scope, origin, 1000, &claim, &claimant)?;
    assert_eq!(outcome, ClaimOutcome::BeforeDispatch);
    let reference = ReceiptReference::new(&claimant, false, outcome);
    assert!(due(&db, 1000)?.unwrap().recovery == Some(RecoveryReceipt::Claim(reference)));
    assert!(!pinned(&db, claimant.id)?);
    receipts::record_pinned_binding_recovery(&db, &claimant, vec![outcome as u8])?;
    db.execute_batch("COMMIT")?;
    assert!(pinned(&db, claimant.id)?);

    let settlement = Settlement {
        key: key.clone(),
        digest: pending.digest,
        candidate_lost: false,
    };
    let mut settler = maintenance();
    settler.request_digest = command_request_digest(&serde_json::to_vec(&settlement)?);
    db.execute_batch("BEGIN")?;
    assert!(super::settle(
        &db,
        &scope,
        origin,
        Durability::S3,
        &settlement,
        &settler
    )?);
    assert!(!pinned(&db, claimant.id)?);
    assert!(!pinned(&db, settler.id)?);
    db.execute_batch(
        "CREATE TEMP TRIGGER refuse_recovery_receipt BEFORE INSERT ON __sys_raft_receipts
         BEGIN SELECT RAISE(ABORT, 'injected receipt insert failure'); END",
    )?;
    let error = receipts::record_pinned_binding_recovery(&db, &settler, vec![1]).unwrap_err();
    assert!(error
        .to_string()
        .contains("injected receipt insert failure"));
    db.execute_batch("ROLLBACK; BEGIN")?;
    assert!(pinned(&db, claimant.id)?);
    assert!(busy(&db)?);
    assert_eq!(read(&db, &key)?.unwrap().1, 4);
    assert!(settle(
        &db,
        &scope,
        origin,
        Durability::S3,
        &settlement,
        &settler
    )?);
    db.execute_batch("COMMIT")?;
    assert!(!pinned(&db, claimant.id)?);
    assert!(pinned(&db, settler.id)?);

    let confirmation = Confirmation {
        key: key.clone(),
        digest: pending.digest,
        receipt: ReceiptReference::new(&settler, false, outcome),
    };
    let mut confirmer = settler.clone();
    confirmer.id = CommandId::new(settler.id.client, 3)?;
    confirmer.operation = CONFIRM.into();
    confirmer.request_digest = command_request_digest(&serde_json::to_vec(&confirmation)?);
    db.execute_batch("BEGIN")?;
    confirm(&db, &scope, origin, Durability::S3, &confirmation)?;
    assert!(!pinned(&db, settler.id)?);
    db.execute_batch("ROLLBACK; BEGIN")?;
    assert!(pinned(&db, settler.id)?);
    assert_eq!(read(&db, &key)?.unwrap().1, 5);
    confirm(&db, &scope, origin, Durability::S3, &confirmation)?;
    receipts::record(&db, &confirmer, vec![1])?;
    db.execute_batch("COMMIT")?;
    assert_eq!(pages()?, 16);
    assert!(!pinned(&db, settler.id)?);
    assert!(!pinned(&db, confirmer.id)?);
    assert!(read(&db, &key)?.is_none());
    let results: Vec<Vec<u8>> = db
        .prepare("SELECT result FROM __sys_raft_receipts ORDER BY sequence")?
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<_>>()?;
    assert_eq!(results, [vec![outcome as u8], vec![1], vec![1]]);
    Ok(())
}

#[test]
fn recovery_rejects_unclaimed_or_wrong_lineage_and_handles_physical_movement() -> Result<()> {
    let (db, scope, origin, key) = fixture(0)?;
    let pending = due(&db, 1000)?.unwrap();
    let claim_input = pending.claim_request();
    db.execute_batch("BEGIN")?;
    let settlement = Settlement {
        key: key.clone(),
        digest: pending.digest,
        candidate_lost: false,
    };
    assert!(settle(
        &db,
        &scope,
        origin,
        Durability::S3,
        &settlement,
        &maintenance()
    )
    .is_err());
    let mut fresh = scope.clone();
    fresh.incarnation = IncarnationId::new([20; 16])?;
    let request = claim_request(Durability::S3);
    assert!(claim(&db, &fresh, origin, 1000, &claim_input, &request).is_err());
    assert!(claim(
        &db,
        &scope,
        Origin { term: 6, ..origin },
        1000,
        &claim_input,
        &request
    )
    .is_err());
    let moved = Origin {
        group: GroupHistory {
            group: GroupId::new([21; 16])?,
            ..origin.group
        },
        term: 1,
    };
    assert_eq!(
        claim(&db, &scope, moved, 1000, &claim_input, &request)?,
        ClaimOutcome::BeforeDispatch
    );
    assert!(busy(&db)?);
    db.execute_batch("ROLLBACK")?;
    Ok(())
}

#[test]
fn candidate_retirement_and_outer_failure_do_not_publish_half_settlement() -> Result<()> {
    let (db, scope, origin, key) = fixture(1)?;
    let pending = due(&db, 1000)?.unwrap();
    db.execute_batch("BEGIN")?;
    assert_eq!(
        claim(
            &db,
            &scope,
            origin,
            1000,
            &pending.claim_request(),
            &claim_request(Durability::S3),
        )?,
        ClaimOutcome::RetireChild
    );
    db.execute_batch("COMMIT; BEGIN")?;
    let settlement = Settlement {
        key: key.clone(),
        digest: pending.digest,
        candidate_lost: true,
    };
    db.execute(
        "UPDATE __sys_raft_binding_lanes SET sequence=?1",
        [2_u64.to_be_bytes().as_slice()],
    )?;
    assert!(settle(
        &db,
        &scope,
        origin,
        Durability::S3,
        &settlement,
        &maintenance()
    )
    .is_err());
    db.execute_batch("ROLLBACK")?;
    assert_eq!(rows(&db, "__sys_raft_binding_sequences")?, 1);
    assert_eq!(rows(&db, "__sys_raft_binding_intents")?, 1);
    assert!(busy(&db)?);
    db.execute_batch("BEGIN")?;
    settle(
        &db,
        &scope,
        origin,
        Durability::S3,
        &settlement,
        &maintenance(),
    )?;
    db.execute_batch("COMMIT")?;
    assert_eq!(rows(&db, "__sys_raft_binding_sequences")?, 0);
    assert!(!busy(&db)?);
    Ok(())
}

#[test]
fn resolved_intents_belong_to_the_parent_and_cleanup_preserves_a_reused_lane() -> Result<()> {
    let (db, scope, origin, key) = fixture(3)?;
    let claim_input = read(&db, &key)?.unwrap().0.claim_request();
    db.execute(
        "UPDATE __sys_raft_binding_lanes SET sequence=?1,busy=1",
        [2_u64.to_be_bytes().as_slice()],
    )?;
    db.execute_batch("BEGIN")?;
    assert_eq!(
        claim(
            &db,
            &scope,
            origin,
            1000,
            &claim_input,
            &claim_request(Durability::S3)
        )?,
        ClaimOutcome::Gone
    );
    assert_eq!(rows(&db, "__sys_raft_binding_intents")?, 1);
    crate::storage::raft_bindings::clear_resolved(
        &db,
        CommandId::new(ClientId::new(key.client)?, key.sequence)?,
    )?;
    db.execute_batch("COMMIT")?;
    assert!(busy(&db)?);
    assert_eq!(rows(&db, "__sys_raft_binding_intents")?, 0);
    assert_eq!(rows(&db, "__sys_raft_binding_sequences")?, 1);
    Ok(())
}

#[test]
fn stale_source_noops_cannot_consume_another_intents_funding() -> Result<()> {
    let db = Connection::open_in_memory()?;
    db.pragma_update(None, "page_size", 512)?;
    let (db, scope, origin, key) = fixture_on(db, 0, 12)?;
    let owner = claim_request(Durability::S3).id.client;
    let mut historical = claim_request(Durability::S3);
    historical.operation = CONFIRM.into();
    db.execute_batch("BEGIN")?;
    db.execute(
        "INSERT INTO __sys_raft_clients VALUES(?1,zeroblob(8),zeroblob(8),1)",
        [owner.bytes().as_slice()],
    )?;
    crate::raft::receipts::reconcile_source_recovery(&db, owner, 1)?;
    crate::raft::receipts::record(&db, &historical, vec![1])?;
    crate::raft::receipts::reconcile_source_recovery(&db, owner, reserved_slots(&db)?)?;
    db.execute_batch("COMMIT")?;
    let free: u32 = db.pragma_query_value(None, "freelist_count", |row| row.get(0))?;
    for page in 0..free {
        db.execute_batch(&format!("CREATE TABLE pressure_{page}(v)"))?;
    }
    let pages: u32 = db.pragma_query_value(None, "page_count", |row| row.get(0))?;
    db.pragma_update(None, "max_page_count", pages)?;
    assert_eq!(
        db.pragma_query_value(None, "freelist_count", |r| r.get::<_, u32>(0))?,
        0
    );
    let mut stale = key.clone();
    stale.ordinal += 1;

    for operation in [CLAIM, CONFIRM] {
        let mut next = historical.clone();
        next.id = CommandId::new(owner, 2)?;
        next.operation = operation.into();
        db.execute_batch("BEGIN")?;
        let result = if operation == CLAIM {
            let pending = due(&db, 1000)?.unwrap();
            let mut stale_claim = pending.claim_request();
            stale_claim.key = stale.clone();
            let outcome = super::claim(&db, &scope, origin, 1000, &stale_claim, &next)?;
            assert_eq!(outcome, ClaimOutcome::Gone);
            outcome as u8
        } else {
            let pending = due(&db, 1000)?.unwrap();
            let confirmation = Confirmation {
                key: stale.clone(),
                digest: pending.digest,
                receipt: ReceiptReference::new(&historical, false, ClaimOutcome::BeforeDispatch),
            };
            super::confirm(&db, &scope, origin, Durability::S3, &confirmation)?;
            1
        };
        crate::raft::receipts::record(&db, &next, vec![result])?;
        let failed =
            crate::raft::receipts::reconcile_source_recovery(&db, owner, reserved_slots(&db)?)
                .unwrap_err();
        assert!(matches!(
            failed,
            crate::raft::execution::ExecutionError::Refused(CommandFailure::StorageFull)
        ));
        assert!(db.is_autocommit());
        assert_eq!(
            db.query_row(
                "SELECT last_sequence FROM __sys_raft_clients WHERE client_id=?1",
                [owner.bytes().as_slice()],
                |r| r.get::<_, [u8; 8]>(0),
            )?,
            1_u64.to_be_bytes()
        );
        assert_eq!(reserved_slots(&db)?, 3);
        assert!(due(&db, 1000)?.unwrap().key == key);
    }

    let pending = due(&db, 1000)?.unwrap();
    let mut current = claim_request(Durability::S3);
    current.id = CommandId::new(owner, 2)?;
    db.execute_batch("BEGIN")?;
    assert_eq!(
        self::claim(
            &db,
            &scope,
            origin,
            1000,
            &pending.claim_request(),
            &current
        )?,
        ClaimOutcome::BeforeDispatch
    );
    crate::raft::receipts::reconcile_source_recovery(&db, owner, reserved_slots(&db)?)?;
    db.execute_batch("COMMIT")?;
    let selected = due(&db, 1000)?.unwrap();
    let Some(RecoveryReceipt::Claim(reference)) = selected.recovery else {
        anyhow::bail!("winning claim did not record its exact identity");
    };
    assert_eq!(reference.sequence, 2);
    assert_eq!(reserved_slots(&db)?, 2);
    assert_eq!(
        db.pragma_query_value(None, "page_count", |r| r.get::<_, u32>(0))?,
        pages
    );
    Ok(())
}
