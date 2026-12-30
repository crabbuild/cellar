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
