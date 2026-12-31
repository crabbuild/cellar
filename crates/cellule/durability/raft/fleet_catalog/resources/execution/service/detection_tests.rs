// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

fn boot(process: u8) -> BootBinding {
    BootBinding {
        catalog: [1; 32],
        fleet: [2; 16],
        node: [3; 16],
        disk: [4; 16],
        engine: [5; 16],
        boot: [process; 16],
        process: [process; 16],
        epoch: u64::from(process),
        join_key: [7; 32],
    }
}

#[test]
fn fleet_failure_detection_only_direct_failure_counts() {
    assert_eq!(
        classify(&InspectionError::Unreachable),
        HealthObservation::DirectFailure
    );
    for e in [
        InspectionError::Overloaded,
        InspectionError::Unavailable,
        InspectionError::Refused,
        InspectionError::StalePeer,
    ] {
        assert_eq!(classify(&e), HealthObservation::Unknown);
    }
}

#[test]
fn fleet_failure_detection_boot_changes_and_root_errors_clear_history() {
    let mut d = Detection::new(FleetFailureDetectionOptions::default());
    let id = NodeId::new([3; 16]).unwrap();
    d.refresh_inventory(BTreeMap::from([(id, (boot(8), true))]));
    let policy = d.options.policy();
    let tracker = &mut d.nodes.get_mut(&id).unwrap().tracker;
    tracker.observe(policy, 100, 0, HealthObservation::DirectFailure);
    tracker.observe(policy, 5100, 0, HealthObservation::DirectFailure);
    assert_eq!(d.view(5100).nodes[0].health, FleetNodeHealth::Unavailable);
    d.refresh_inventory(BTreeMap::from([(id, (boot(9), true))]));
    assert_eq!(d.view(5100).nodes[0].health, FleetNodeHealth::Unknown);
    d.nodes
        .get_mut(&id)
        .unwrap()
        .tracker
        .observe(policy, 5200, 0, HealthObservation::Responsive);
    assert_eq!(d.view(5200).nodes[0].health, FleetNodeHealth::Healthy);
    d.invalidate();
    assert_eq!(d.view(5200).nodes[0].health, FleetNodeHealth::Unknown);
    d.refresh_inventory(BTreeMap::new());
    assert!(d.view(5200).nodes.is_empty());
}

#[test]
fn fleet_failure_detection_status_ages_without_worker_progress() {
    let mut d = Detection::new(FleetFailureDetectionOptions::default());
    let id = NodeId::new([3; 16]).unwrap();
    d.refresh_inventory(BTreeMap::from([(id, (boot(8), true))]));
    d.nodes.get_mut(&id).unwrap().tracker.observe(
        d.options.policy(),
        100,
        0,
        HealthObservation::Responsive,
    );
    let view = d.view(200);
    let mut stale = view.clone();
    stale.age(Some(5101));
    assert_eq!(stale.nodes[0].health, FleetNodeHealth::Unknown);
    assert_eq!(stale.nodes[0].sample_age_ms, Some(5001));
    let mut stopped = view.clone();
    stopped.age(None);
    assert_eq!(stopped.nodes[0].health, FleetNodeHealth::Unknown);
    assert_eq!(stopped.nodes[0].sample_age_ms, None);
    let mut fresh = view;
    fresh.age(Some(300));
    assert_eq!(fresh.nodes[0].health, FleetNodeHealth::Healthy);
    assert_eq!(fresh.nodes[0].sample_age_ms, Some(200));
}

#[test]
fn reviewed_progress_ages_without_advancing_and_expires_on_observer_loss() {
    let mut d = Detection::new(FleetFailureDetectionOptions::default());
    d.observe_clean(Some(11), None, 100, true);
    d.observe_clean(Some(11), None, 3100, true);
    d.completed_at = Some(3100);
    let status = d.view(3300);
    assert_eq!(status.round_age_ms, Some(200));
    assert_eq!(status.clean_window, Some((11, 3000)));
    let mut sampled = status.clone();
    sampled.age(Some(8100));
    assert_eq!(sampled.round_age_ms, Some(5000));
    assert_eq!(sampled.clean_window, Some((11, 3000)));
    for clock in [Some(8101), Some(3000), None] {
        let mut stale = status.clone();
        stale.age(clock);
        assert!(stale.clean_window.is_none());
    }
    d.invalidate();
    assert_eq!(d.view(3301).round_age_ms, None);
    assert!(d.view(3301).clean_window.is_none());
}

#[test]
fn fleet_failure_detection_bounds_preserve_grace_and_probe_ceiling() {
    let mut options = FleetFailureDetectionOptions::default();
    assert!(options.validate().is_ok());
    options.unavailability_grace = Duration::from_millis(4999);
    assert!(options.validate().is_err());
    options.unavailability_grace = Duration::from_secs(5);
    options.probe_timeout = Duration::from_millis(501);
    assert!(options.validate().is_err());
    options.probe_timeout = Duration::ZERO;
    assert!(options.validate().is_err());
}

#[test]
fn cancelled_observation_forgets_failure_grace() {
    let mut detection = Detection::new(FleetFailureDetectionOptions::default());
    let id = NodeId::new([3; 16]).unwrap();
    detection.refresh_inventory(BTreeMap::from([(id, (boot(8), true))]));
    let policy = detection.options.policy();
    let tracker = &mut detection.nodes.get_mut(&id).unwrap().tracker;
    tracker.observe(policy, 100, 0, HealthObservation::DirectFailure);
    tracker.observe(policy, 5100, 0, HealthObservation::DirectFailure);
    assert_eq!(
        detection.view(5100).nodes[0].health,
        FleetNodeHealth::Unavailable
    );
    let mut future = Box::pin(async {
        let _turn = ObservationTurn {
            detection: &mut detection,
            complete: false,
        };
        std::future::pending::<()>().await;
    });
    let mut context = std::task::Context::from_waker(futures_util::task::noop_waker_ref());
    assert!(std::future::Future::poll(future.as_mut(), &mut context).is_pending());
    drop(future);
    assert_eq!(
        detection.view(5100).nodes[0].health,
        FleetNodeHealth::Unknown
    );
    assert_eq!(detection.view(5100).nodes[0].consecutive_failures, 0);
}

#[test]
fn thousand_node_detection_rechecks_direct_failures_and_preserves_sweep() {
    let mut d = Detection::new(FleetFailureDetectionOptions::default());
    let id = |n: u128| NodeId::new(n.to_be_bytes()).unwrap();
    d.refresh_inventory(
        (1..=999)
            .map(|n| {
                let mut binding = boot(8);
                binding.node = id(n).bytes();
                (id(n), (binding, true))
            })
            .collect(),
    );
    let policy = d.options.policy();
    let hinted = id(999);
    let hint = d.nodes[&hinted].boot.clone();
    let mut seen = std::collections::BTreeSet::new();
    for round in 0..500 {
        let now = 100 + round * 1000;
        let batch = d.batch(now, Some((hinted, hint.clone())));
        assert_eq!(batch.len(), 4);
        assert!(batch.contains(&hinted));
        assert!(batch.contains(&id(1)));
        seen.extend(batch);
        d.nodes.get_mut(&id(1)).unwrap().tracker.observe(
            policy,
            now,
            0,
            HealthObservation::DirectFailure,
        );
        if round == 5 {
            assert_eq!(
                d.nodes[&id(1)].tracker.state(policy, now),
                FleetNodeHealth::Unavailable
            );
        }
    }
    assert_eq!(seen.len(), 999);
    assert_eq!(
        d.nodes[&hinted].tracker.state(policy, 499100),
        FleetNodeHealth::Unknown
    );
    d.after = None;
    assert!(!d.batch(499100, Some((hinted, boot(9)))).contains(&hinted));
}

#[test]
fn failure_storm_prioritizes_longest_streaks_without_losing_the_sweep() {
    let mut d = Detection::new(FleetFailureDetectionOptions::default());
    let id = |n: u128| NodeId::new(n.to_be_bytes()).unwrap();
    d.refresh_inventory(
        (1..=1000)
            .map(|n| {
                let mut b = boot(8);
                b.node = id(n).bytes();
                (id(n), (b, true))
            })
            .collect(),
    );
    let policy = d.options.policy();
    for (peer, node) in &mut d.nodes {
        let count = if *peer == id(999) {
            4
        } else if *peer == id(998) || *peer == id(1000) {
            3
        } else {
            2
        };
        for now in 1..=count {
            node.tracker
                .observe(policy, now, 0, HealthObservation::DirectFailure);
        }
    }
    assert_eq!(d.batch(5, None), [id(999), id(998), id(1), id(2)]);
    assert_eq!(d.batch(6, None), [id(999), id(998), id(3), id(4)]);
}

#[tokio::test]
async fn roster_reuse_requires_the_exact_node_root_and_observer() -> anyhow::Result<()> {
    use crate::bucket::{Bucket, StorageBackend};
    use crate::raft::fleet_catalog::{FleetNodeSpec, FleetRequestIdentity};
    use cellule_logic::consensus::{ClusterId, DiskLineage, IncarnationId};
    use std::sync::Arc;

    #[derive(Debug)]
    struct NoListing;

    #[async_trait::async_trait]
    impl object_store::list::PaginatedListStore for NoListing {
        async fn list_paginated(
            &self,
            _: Option<&str>,
            _: object_store::list::PaginatedListOptions,
        ) -> object_store::Result<object_store::list::PaginatedListResult> {
            panic!("probe scheduling requires a pinned roster")
        }
    }

    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let store = Arc::new(object_store::memory::InMemory::new());
    let bucket = Bucket::from_clients(
        store.clone(),
        store,
        Arc::new(NoListing),
        StorageBackend::S3,
        "test".into(),
        "".into(),
    )?;
    let catalog = FleetCatalog::new(
        &domain,
        bucket,
        ClusterId::new([1; 16])?,
        IncarnationId::new([2; 16])?,
        "probes/",
    )?;
    let timeout = Duration::from_secs(5);
    catalog.initialize(timeout).await?;
    let before = catalog.read(timeout).await?;
    let mut d = Detection::new(FleetFailureDetectionOptions::default());
    d.set_origin(NodeId::new([1; 16])?);
    let deadline = Deadline::new(&catalog, timeout)?;
    assert!(d.prepare_roster(&catalog, &before, &deadline).await?);
    let after = catalog
        .register_node(
            &before,
            &FleetRequestIdentity {
                id: [3; 16],
                operation: [4; 16],
                principal: "roster".into(),
                expected_revision: before.revision(),
            },
            &FleetNodeSpec {
                node: NodeId::new([2; 16])?,
                disk: DiskLineage::new([2; 16])?,
                physical_host: IncarnationId::new([2; 16])?,
                label: "roster-2".into(),
                server_name: "localhost".into(),
                capability_digest: [1; 32],
                storage_instance: None,
            },
            timeout,
        )
        .await?
        .snapshot;
    // Occupy the reader's only turn. A cache hit needs no I/O, whereas
    // a new root must obtain a turn and cannot substitute the old roster.
    catalog
        .run(timeout, async {
            assert!(d.prepare_roster(&catalog, &before, &deadline).await?);
            assert!(matches!(
                d.prepare_roster(&catalog, &after, &deadline).await,
                Err(FleetCatalogError::Overloaded)
            ));
            Ok(())
        })
        .await?;
    assert_eq!(d.enrollment_count, 0);
    assert!(d.prepare_roster(&catalog, &after, &deadline).await?);
    assert_eq!(d.enrollment_count, 1);
    catalog
        .run(timeout, async {
            assert!(d.prepare_roster(&catalog, &after, &deadline).await?);
            d.set_origin(NodeId::new([3; 16]).unwrap());
            assert!(matches!(
                d.prepare_roster(&catalog, &after, &deadline).await,
                Err(FleetCatalogError::Overloaded)
            ));
            Ok(())
        })
        .await?;
    domain.shutdown().await;
    Ok(())
}

#[test]
fn registered_join_wave_cannot_starve_active_probes() {
    let id = |n: u128| NodeId::new(n.to_be_bytes()).unwrap();
    let mut roster = BTreeMap::new();
    for n in 1..=999 {
        let mut b = boot(8);
        b.node = id(n).bytes();
        roster.insert(id(n), (b, n > 996));
    }
    let mut d = Detection::new(FleetFailureDetectionOptions::default());
    d.refresh_inventory(roster.clone());
    let hint = Some((id(1), roster[&id(1)].0.clone()));
    for turn in 0..5 {
        assert_eq!(d.batch(turn, hint.clone()), [id(997), id(998), id(999)]);
    }
    let view = d.view(5);
    assert_eq!(view.nodes.len(), 999);
    assert!(view
        .nodes
        .iter()
        .all(|n| n.health == FleetNodeHealth::Unknown));
    roster.get_mut(&id(1)).unwrap().1 = true;
    d.refresh_inventory(roster.clone());
    assert_eq!(d.batch(6, hint.clone()), [id(1), id(997), id(998), id(999)]);
    for (_, active) in roster.values_mut() {
        *active = false;
    }
    d.refresh_inventory(roster);
    assert!(d.batch(7, hint).is_empty());
}

#[test]
fn overlapping_direct_failures_hold_new_work_beyond_sample_expiry() {
    let mut d = Detection::new(FleetFailureDetectionOptions::default());
    let ids = [NodeId::new([3; 16]).unwrap(), NodeId::new([4; 16]).unwrap()];
    let mut other = boot(9);
    other.node = ids[1].bytes();
    d.refresh_inventory(BTreeMap::from([
        (ids[0], (boot(8), true)),
        (ids[1], (other, true)),
    ]));
    let policy = d.options.policy();
    for now in [100, 200] {
        for node in d.nodes.values_mut() {
            node.tracker
                .observe(policy, now, 0, HealthObservation::DirectFailure);
        }
        d.update_hold(now);
        assert_eq!(d.held(now), now == 200);
    }
    d.invalidate();
    assert_eq!(d.view(5200).correlated_hold_ms, 295000);
    assert!(!d.held(300200));
}

#[test]
fn registered_observer_is_visible_but_does_not_trigger_correlated_recovery() {
    let mut d = Detection::new(FleetFailureDetectionOptions::default());
    let mut other = boot(9);
    other.node = [4; 16];
    let ids = [NodeId::new([3; 16]).unwrap(), NodeId::new([4; 16]).unwrap()];
    d.refresh_inventory(BTreeMap::from([
        (ids[0], (boot(8), true)),
        (ids[1], (other.clone(), false)),
    ]));
    let policy = d.options.policy();
    for now in [100, 2600, 5100] {
        for node in d.nodes.values_mut() {
            node.tracker
                .observe(policy, now, 0, HealthObservation::DirectFailure);
        }
        d.update_hold(now);
    }
    assert!(!d.held(5100));
    let view = d.view(5100);
    assert!(view
        .nodes
        .iter()
        .all(|n| n.health == FleetNodeHealth::Unavailable));
    assert_eq!(view.nodes.iter().filter(|n| n.active).count(), 1);
    d.refresh_inventory(BTreeMap::from([
        (ids[0], (boot(8), true)),
        (ids[1], (other, true)),
    ]));
    assert_eq!(d.view(5100).nodes[1].health, FleetNodeHealth::Unknown);
}

#[test]
fn isolated_boot_counts_once_and_requires_a_distinct_active_failure() {
    let mut d = Detection::new(FleetFailureDetectionOptions::default());
    let a = boot(8);
    let mut b = boot(9);
    b.node = [4; 16];
    let id = NodeId::new(a.node).unwrap();
    d.refresh_inventory(BTreeMap::from([(id, (a.clone(), true))]));
    let policy = d.options.policy();
    for now in [100, 200] {
        d.nodes.get_mut(&id).unwrap().tracker.observe(
            policy,
            now,
            0,
            HealthObservation::DirectFailure,
        );
    }
    assert_eq!(d.overlap(200, None), None);
    assert_eq!(d.overlap(200, Some(&a)), None);
    assert_eq!(d.overlap(200, Some(&b)), Some([b.clone(), a]));
    assert_eq!(d.overlap(5201, Some(&b)), None);
}

#[test]
fn reviewed_hold_requires_uninterrupted_coverage_of_all_active_peers() {
    let mut d = Detection::new(FleetFailureDetectionOptions::default());
    let id = |n: u128| NodeId::new(n.to_be_bytes()).unwrap();
    d.refresh_inventory(
        (1..=999)
            .map(|n| {
                let mut binding = boot(8);
                binding.node = id(n).bytes();
                (id(n), (binding, true))
            })
            .collect(),
    );
    let policy = d.options.policy();
    let root = Some([1; 32]);
    for now in (100..=300100).step_by(1000) {
        for peer in d.batch(now, None) {
            if peer != id(999) {
                d.nodes.get_mut(&peer).unwrap().tracker.observe(
                    policy,
                    now,
                    0,
                    HealthObservation::Responsive,
                );
            }
        }
        d.observe_clean(Some(10), root, now, true);
        assert_eq!(d.clean_review(now), None);
    }
    let peer = d.nodes.get_mut(&id(999)).unwrap();
    peer.tracker
        .observe(policy, 300100, 0, HealthObservation::Unknown);
    assert_eq!(d.clean_review(300100), None);
    d.nodes.get_mut(&id(999)).unwrap().tracker.observe(
        policy,
        300101,
        0,
        HealthObservation::Responsive,
    );
    assert_eq!(d.clean_review(300101), Some(10));
    assert_eq!(d.clean_review(305101), None);
    d.observe_clean(Some(10), root, 305101, true);
    assert_eq!(d.clean_review(305101), None);
    assert_eq!(d.clean.as_ref().unwrap().start, 305101);
    d.observe_clean(Some(10), Some([2; 32]), 305102, true);
    assert_eq!(d.clean.as_ref().unwrap().start, 305102);
    d.observe_clean(Some(11), Some([2; 32]), 305103, true);
    assert_eq!(d.clean.as_ref().unwrap().start, 305103);
    d.observe_clean(Some(11), Some([2; 32]), 305104, false);
    assert!(d.clean.is_none());
    d.observe_clean(Some(11), root, 305105, true);
    d.invalidate();
    assert!(d.clean.is_none());
}
