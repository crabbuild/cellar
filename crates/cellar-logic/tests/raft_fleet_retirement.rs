// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Pure decision-core cases. No catalog, deployed fleet or performance
//! qualification is implied.

use cellar_logic::cell_group::GroupHistory;
use cellar_logic::consensus::{ClusterId, GroupId, IncarnationId, LogIndex, NamespaceId, NodeId};
use cellar_logic::raft_fleet::*;

fn node(byte: u8) -> NodeId {
    NodeId::new([byte; 16]).unwrap()
}

fn history(group: u8) -> GroupHistory {
    GroupHistory {
        cluster: ClusterId::new([1; 16]).unwrap(),
        namespace: NamespaceId::new([2; 16]).unwrap(),
        group: GroupId::new([group; 16]).unwrap(),
        incarnation: IncarnationId::new([group; 16]).unwrap(),
    }
}

fn marker() -> RetirementMarker {
    RetirementMarker {
        history: history(7),
        index: LogIndex::new(40),
    }
}

fn applied(samples: &[(u8, u64)]) -> Vec<VoterApplied> {
    samples
        .iter()
        .map(|&(byte, durable)| VoterApplied {
            node: node(byte),
            durable: LogIndex::new(durable),
        })
        .collect()
}

/// A settled view after node 3 was evacuated to node 4.
fn settled() -> RetirementView {
    RetirementView {
        history: history(7),
        voters: [node(1), node(2), node(4)],
        joint: false,
        unresolved_actions: 0,
        applied: applied(&[(1, 40), (2, 41), (4, 40)]),
        archive_verified: Some(LogIndex::new(40)),
    }
}

fn copy(durable_bytes: u64) -> Resources {
    Resources {
        engine_slots: 1,
        durable_bytes,
        memory_bytes: 0,
    }
}

fn held(record: &RetirementRecord, view: &RetirementView) -> RetirementHold {
    match record.assess(view) {
        Err(RetirementError::Hold(reason)) => reason,
        other => panic!("expected a hold, got {other:?}"),
    }
}

#[test]
fn fleet_capacity_retirement_race() {
    let record = RetirementRecord::committed(marker());
    assert!(record.live());
    assert_eq!(record.retained(node(1)), Resources::default());

    // A concurrent evacuation is mid-transition: the inventory stays complete.
    let mut view = settled();
    view.joint = true;
    view.unresolved_actions = 1;
    assert_eq!(held(&record, &view), RetirementHold::MembershipChanging);
    view.joint = false;
    assert_eq!(held(&record, &view), RetirementHold::ActionsPending);
    view.unresolved_actions = 0;

    // The replacement voter must be observed, and must have applied the marker.
    view.applied = applied(&[(1, 40), (2, 41)]);
    assert_eq!(
        held(&record, &view),
        RetirementHold::VoterUnobserved(node(4))
    );
    view.applied = applied(&[(1, 40), (2, 41), (4, 39)]);
    assert_eq!(held(&record, &view), RetirementHold::VoterBehind(node(4)));
    view.applied = applied(&[(1, 40), (2, 41), (4, 40)]);

    // The archive obligation is separate from quorum application.
    for archive in [None, Some(LogIndex::new(39))] {
        view.archive_verified = archive;
        assert_eq!(held(&record, &view), RetirementHold::ArchiveBehind);
        assert_eq!(
            record.release(&view, [copy(10); 3]),
            Err(RetirementError::Hold(RetirementHold::ArchiveBehind))
        );
    }
    assert!(record.live());

    let released = record
        .release(&settled(), [copy(10), copy(20), copy(40)])
        .unwrap();
    assert!(!released.live());
    assert!(!released.reclaimed());
    // Physical reservations stay with the voters that held the terminal state.
    assert_eq!(released.retained(node(1)), copy(10));
    assert_eq!(released.retained(node(2)), copy(20));
    assert_eq!(released.retained(node(4)), copy(40));
    assert_eq!(released.retained(node(3)), Resources::default());
    assert_eq!(
        released.assess(&settled()),
        Err(RetirementError::WrongPhase)
    );
}

#[test]
fn fleet_capacity_retirement_reclamation() {
    let record = RetirementRecord::committed(marker());
    let permit = |byte| Reclamation {
        marker: marker(),
        node: node(byte),
    };
    // Retirement alone releases nothing.
    assert_eq!(record.reclaim(permit(1)), Err(RetirementError::WrongPhase));

    let released = record.release(&settled(), [copy(10); 3]).unwrap();
    let mut stale = permit(1);
    stale.marker.index = LogIndex::new(39);
    assert_eq!(
        released.reclaim(stale),
        Err(RetirementError::MarkerMismatch)
    );
    assert_eq!(
        released.reclaim(permit(3)),
        Err(RetirementError::UnknownCopy)
    );

    let one = released.reclaim(permit(2)).unwrap();
    assert_eq!(one.retained(node(2)), Resources::default());
    assert_eq!(one.retained(node(1)), copy(10));
    assert_eq!(one.reclaim(permit(2)), Err(RetirementError::UnknownCopy));
    assert!(!one.reclaimed());

    let done = one.reclaim(permit(1)).unwrap().reclaim(permit(4)).unwrap();
    assert!(done.reclaimed());
    assert!(!done.live());
}

#[test]
fn fleet_capacity_retirement_input() {
    let record = RetirementRecord::committed(marker());
    let invalid = |view: &RetirementView| {
        assert_eq!(record.assess(view), Err(RetirementError::InvalidInput));
    };

    let mut view = settled();
    view.history = history(8);
    invalid(&view);

    let mut view = settled();
    view.voters[2] = node(1);
    invalid(&view);

    // An observation from the evacuated node is not evidence for a voter.
    let mut view = settled();
    view.applied = applied(&[(1, 40), (2, 41), (3, 40)]);
    invalid(&view);

    let mut view = settled();
    view.applied = applied(&[(1, 40), (1, 41), (4, 40)]);
    invalid(&view);

    let mut view = settled();
    view.applied = applied(&[(1, 40), (2, 41), (4, 40), (4, 40)]);
    invalid(&view);
}
