// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{coalesces_persistence, LogIndex, Manager, PublicationLane};

#[test]
fn only_observed_and_published_applications_coalesce_persistence() {
    let earlier = LogIndex::new(7);
    let current = LogIndex::new(8);
    let later = LogIndex::new(9);
    assert!(coalesces_persistence(Some(current), Some(current), current));
    assert!(coalesces_persistence(Some(current), Some(current), earlier));
    assert!(!coalesces_persistence(Some(current), Some(later), later));
    assert!(!coalesces_persistence(
        Some(current),
        Some(earlier),
        current
    ));
    assert!(!coalesces_persistence(None, Some(current), current));
    assert!(!coalesces_persistence(Some(current), None, current));
}

#[test]
fn a_waiting_output_can_run_while_another_publication_is_entered() {
    let mut manager = Manager::default();
    assert_eq!(manager.publication_lane(), Some(PublicationLane::Primary));

    manager.job = Some(Box::pin(std::future::pending()));
    assert_eq!(
        manager.publication_lane(),
        Some(PublicationLane::Foreground)
    );

    manager.foreground_job = Some(Box::pin(std::future::pending()));
    assert_eq!(manager.publication_lane(), None);

    manager.job = None;
    assert_eq!(manager.publication_lane(), Some(PublicationLane::Primary));
}

#[test]
fn only_quiet_predecessor_cleanup_can_wait_for_the_next_cut() {
    use super::defer_quiet_release;
    assert!(defer_quiet_release(99, 100, true, false));
    assert!(!defer_quiet_release(100, 100, true, false));
    assert!(!defer_quiet_release(99, 100, false, false));
    assert!(!defer_quiet_release(99, 100, true, true));
    assert!(!defer_quiet_release(0, 0, true, false));
}

#[test]
fn follower_adoption_spreads_only_the_first_apply_and_never_postpones_pressure() {
    let mut adoption = super::Adoption::default();
    assert!(!adoption.waits(0, false));
    adoption.applied(100, true, false, || 500);
    assert!(adoption.waits(200, false));
    assert!(!adoption.waits(200, true));
    adoption.applied(590, false, false, || panic!("must not postpone"));
    assert!(!adoption.waits(600, false));
    adoption.applied(700, true, false, || 750);
    adoption.applied(701, false, true, || panic!("urgent cut"));
    assert!(!adoption.waits(701, false));
}
