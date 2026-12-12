// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use super::{Manager, PublicationLane};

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
