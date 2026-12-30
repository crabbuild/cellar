// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Registry metadata tests grant no physical archive coverage.
use super::*;
use cellule_logic::cell_group::{CellRange, GroupRoute, RouteEpoch};
use cellule_logic::consensus::{ClusterId, GroupId, IncarnationId, NamespaceId};

fn selected() -> (State, CellGroupArchiveIntent) {
    let route = GroupRoute {
        history: GroupHistory {
            cluster: ClusterId::new([1; 16]).unwrap(),
            namespace: NamespaceId::new([2; 16]).unwrap(),
            group: GroupId::new([3; 16]).unwrap(),
            incarnation: IncarnationId::new([4; 16]).unwrap(),
        },
        range: CellRange::all(),
        epoch: RouteEpoch::new(1).unwrap(),
        birth_digest: [5; 32],
        schema_digest: [6; 32],
    };
    let identity = CellGroupArchiveCreation {
        domain: IDENTITY_DOMAIN.into(),
        id: [7; 32],
        route: route.clone(),
    };
    let root = Descriptor {
        object: Object {
            registry: identity.id,
            generation: 2,
            digest: [8; 32],
            length: 128,
        },
        marker: GroupManifest::genesis(route).unwrap(),
    };
    let mut state = State::empty(identity.clone());
    state.revision = 3;
    state.selected = Some(root.clone());
    state.check(&identity).unwrap();
    let intent = CellGroupArchiveIntent {
        domain: INTENT_DOMAIN.into(),
        registry: identity.id,
        revision: 4,
        nonce: [9; 32],
        action: Action::Acquire { root },
    };
    (state, intent)
}

#[test]
fn recovery_freeze_keeps_the_head_that_won_before_it_and_fences_pending_publishers() {
    let (mut state, acquire) = selected();
    let Allocation::Hold(old) = state.allocate(&acquire).unwrap() else {
        panic!("acquire did not allocate a hold");
    };
    let reserve = |state: &State, nonce| CellGroupArchiveIntent {
        revision: state.revision + 1,
        nonce: [nonce; 32],
        action: Action::Reserve {
            parent: state.selected.clone(),
        },
        ..acquire.clone()
    };
    let prepare = |state: &mut State, nonce| {
        let Allocation::Upload(ticket) = state.allocate(&reserve(state, nonce)).unwrap() else {
            panic!("reservation did not allocate a ticket");
        };
        let mut root = state.selected.clone().unwrap();
        root.object.generation = ticket.generation;
        root.object.digest = [nonce; 32];
        CellGroupArchiveIntent {
            revision: state.revision + 1,
            nonce: [nonce + 1; 32],
            action: Action::Publish { ticket, root },
            ..acquire.clone()
        }
    };
    let winner = prepare(&mut state, 20);
    let Allocation::Hold(published) = state.allocate(&winner).unwrap() else {
        panic!("publication did not allocate a hold");
    };
    let pending = prepare(&mut state, 22);
    let owner = [24; 32];
    let frozen = state.freeze_recovery(owner).unwrap();
    assert_ne!(frozen.root, old.root);
    assert_eq!(frozen.root, published.root);
    assert!(state.pending.is_empty());

    let mut reopened: State =
        serde_json::from_slice(&encode(&state, MAX_CONTROL_BYTES).unwrap()).unwrap();
    reopened.check(&state.identity).unwrap();
    let revision = reopened.revision;
    assert_eq!(reopened.freeze_recovery(owner).unwrap(), frozen);
    assert_eq!(reopened.revision, revision);
    assert!(reopened.freeze_recovery([25; 32]).is_err());
    assert!(reopened.allocate(&pending).is_err());
    assert!(reopened.allocate(&reserve(&reopened, 26)).is_err());
    assert!(matches!(reopened.allocate(&winner), Ok(Allocation::Hold(hold)) if hold == published));
    assert!(reopened.retire(Some(&frozen), None).is_err());
    assert!(reopened.retire(Some(&old), None).unwrap());
    assert_eq!(reopened.recovery_hold(owner).unwrap(), Some(frozen));
}

#[test]
fn acquire_outcome_reconciles_a_lost_response_after_unrelated_allocations() {
    let (mut state, intent) = selected();
    assert!(matches!(
        state.acquire_outcome(&intent).unwrap(),
        CellGroupArchiveAcquireOutcome::Pending
    ));
    let Allocation::Hold(hold) = state.allocate(&intent).unwrap() else {
        panic!("acquire did not allocate a hold");
    };
    let unrelated = CellGroupArchiveIntent {
        revision: 5,
        nonce: [10; 32],
        action: Action::Reserve {
            parent: state.selected.clone(),
        },
        ..intent.clone()
    };
    state.allocate(&unrelated).unwrap();
    state.check(&state.identity).unwrap();
    let CellGroupArchiveAcquireOutcome::Held(observed) = state.acquire_outcome(&intent).unwrap()
    else {
        panic!("lost response did not reconcile");
    };
    assert_eq!(*observed, *hold);
    assert_eq!(state.holds.len(), 1);
}

#[test]
fn acquire_outcome_requires_a_consumed_revision_before_reallocation() {
    let (mut state, intent) = selected();
    let competing = CellGroupArchiveIntent {
        nonce: [11; 32],
        action: Action::Reserve {
            parent: state.selected.clone(),
        },
        ..intent.clone()
    };
    assert!(matches!(
        state.acquire_outcome(&intent).unwrap(),
        CellGroupArchiveAcquireOutcome::Pending
    ));
    state.allocate(&competing).unwrap();
    assert!(matches!(
        state.acquire_outcome(&intent).unwrap(),
        CellGroupArchiveAcquireOutcome::Superseded
    ));
    assert!(matches!(
        state.allocate(&intent),
        Err(CellGroupArchiveError::Expired)
    ));
    assert!(state.holds.is_empty());
}

#[test]
fn acquire_outcome_refuses_foreign_registry_and_other_allocation_purposes() {
    let (state, mut intent) = selected();
    intent.registry = [12; 32];
    assert!(matches!(
        state.acquire_outcome(&intent),
        Err(CellGroupArchiveError::Conflict)
    ));
    intent.registry = state.identity.id;
    intent.action = Action::Reserve {
        parent: state.selected.clone(),
    };
    assert!(state.acquire_outcome(&intent).is_err());
}

#[test]
fn reservation_renewal_requires_a_consumed_slot_and_fences_delayed_originals() {
    let (mut state, acquire) = selected();
    let reservation = CellGroupArchiveIntent {
        action: Action::Reserve {
            parent: state.selected.clone(),
        },
        ..acquire.clone()
    };
    assert!(!state.reservation_superseded(&reservation).unwrap());
    state.allocate(&acquire).unwrap();
    assert!(state.reservation_superseded(&reservation).unwrap());
    assert!(matches!(
        state.allocate(&reservation),
        Err(CellGroupArchiveError::Expired)
    ));
    assert!(state.pending.is_empty());
    assert_eq!(state.holds.len(), 1);
    state.check(&state.identity).unwrap();
}

#[test]
fn reservation_renewal_preserves_committed_tickets_after_lost_replies() {
    let (mut state, acquire) = selected();
    let reservation = CellGroupArchiveIntent {
        action: Action::Reserve {
            parent: state.selected.clone(),
        },
        ..acquire.clone()
    };
    let Allocation::Upload(ticket) = state.allocate(&reservation).unwrap() else {
        panic!("reservation did not allocate a ticket")
    };
    let unrelated = CellGroupArchiveIntent {
        revision: state.revision + 1,
        nonce: [23; 32],
        ..acquire
    };
    state.allocate(&unrelated).unwrap();
    assert!(!state.reservation_superseded(&reservation).unwrap());
    assert!(
        matches!(state.reconcile(&reservation).unwrap(),Some(Allocation::Upload(actual)) if actual==ticket)
    );
    // Explicit retirement makes a delayed use impossible; absence alone did not.
    state.retire(None, Some(&ticket)).unwrap();
    assert!(state.reservation_superseded(&reservation).unwrap());
    assert!(matches!(
        state.allocate(&reservation),
        Err(CellGroupArchiveError::Expired)
    ));
    state.check(&state.identity).unwrap();
}

#[test]
fn reservation_renewal_refuses_foreign_intents_and_other_purposes() {
    let (state, acquire) = selected();
    assert!(state.reservation_superseded(&acquire).is_err());
    let mut reservation = CellGroupArchiveIntent {
        action: Action::Reserve {
            parent: state.selected.clone(),
        },
        ..acquire
    };
    reservation.registry = [26; 32];
    assert!(matches!(
        state.reservation_superseded(&reservation),
        Err(CellGroupArchiveError::Conflict)
    ));
    reservation.registry = state.identity.id;
    reservation.revision = 0;
    assert!(state.reservation_superseded(&reservation).is_err());
}

#[test]
fn cancelling_an_acquire_fences_a_delayed_allocation() {
    let (mut state, intent) = selected();
    assert!(state.cancel_acquire(&intent).unwrap());
    assert_eq!(state.revision, intent.revision);
    assert!(matches!(
        state.allocate(&intent),
        Err(CellGroupArchiveError::Expired)
    ));
    assert!(!state.cancel_acquire(&intent).unwrap());
    assert!(state.holds.is_empty());
    state.check(&state.identity).unwrap();
}

#[test]
fn cancelling_a_committed_acquire_releases_only_its_hold() {
    let (mut state, intent) = selected();
    state.allocate(&intent).unwrap();
    let unrelated = CellGroupArchiveIntent {
        revision: intent.revision + 1,
        nonce: [10; 32],
        ..intent.clone()
    };
    let Allocation::Hold(other) = state.allocate(&unrelated).unwrap() else {
        panic!("unrelated acquire did not allocate a hold");
    };
    assert!(state.cancel_acquire(&intent).unwrap());
    assert_eq!(state.holds, vec![*other]);
    assert!(!state.cancel_acquire(&intent).unwrap());
    assert!(matches!(
        state.allocate(&intent),
        Err(CellGroupArchiveError::Expired)
    ));
    state.check(&state.identity).unwrap();
}

#[test]
fn cancelling_a_superseded_acquire_preserves_the_same_revision_winner() {
    let (mut state, intent) = selected();
    let unrelated = CellGroupArchiveIntent {
        nonce: [10; 32],
        ..intent.clone()
    };
    let Allocation::Hold(other) = state.allocate(&unrelated).unwrap() else {
        panic!("unrelated acquire did not allocate a hold");
    };
    assert!(!state.cancel_acquire(&intent).unwrap());
    assert_eq!(state.holds, vec![*other]);
    state.check(&state.identity).unwrap();
}

#[test]
fn reserve_expiry_fences_delayed_attempt_and_replays_the_new_ticket() {
    let (mut state, competing) = selected();
    let expired = CellGroupArchiveIntent {
        nonce: [51; 32],
        action: Action::Reserve {
            parent: state.selected.clone(),
        },
        ..competing.clone()
    };
    state.allocate(&competing).unwrap();
    assert!(matches!(
        state.allocate(&expired),
        Err(CellGroupArchiveError::Expired)
    ));
    let next = CellGroupArchiveIntent {
        revision: state.revision + 1,
        nonce: [52; 32],
        ..expired.clone()
    };
    let Allocation::Upload(ticket) = state.allocate(&next).unwrap() else {
        panic!("expected a fresh upload ticket");
    };
    assert!(matches!(
        state.allocate(&expired),
        Err(CellGroupArchiveError::Expired)
    ));
    let Allocation::Upload(replayed) = state.allocate(&next).unwrap() else {
        panic!("expected the retained upload ticket");
    };
    assert_eq!(ticket, replayed);
    assert_eq!(state.pending.len(), 1);
    state.check(&state.identity).unwrap();
}
