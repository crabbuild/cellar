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
