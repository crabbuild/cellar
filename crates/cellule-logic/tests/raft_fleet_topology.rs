// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Executable topology witnesses. No catalog, deployed fleet or performance
//! qualification is implied by these pure decision-core cases.

use cellule_logic::cell_group::GroupHistory;
use cellule_logic::{consensus::*, raft_fleet::*};
use std::collections::{BTreeMap, BTreeSet};

fn node(n: usize) -> NodeId {
    NodeId::new([n as u8 + 1; 16]).unwrap()
}

fn resources(slots: u64, bytes: u64, memory: u64) -> Resources {
    Resources {
        engine_slots: slots,
        durable_bytes: bytes,
        memory_bytes: memory,
    }
}

fn policy() -> TopologyPolicy {
    TopologyPolicy {
        revision: 1,
        distinct_hosts: true,
        distinct_zones: true,
        distinct_regions: false,
        max_work: 50_000_000,
    }
}

fn fixture(count: usize, triples: &[[usize; 3]]) -> (TopologyView, Vec<TopologyTarget>) {
    let cluster = ClusterId::new([1; 16]).unwrap();
    let nodes = (0..count)
        .map(|n| {
            let scope = CapacityScope {
                cluster,
                incarnation: IncarnationId::new([2; 16]).unwrap(),
                catalog: [3; 32],
                node: NodeIdentity {
                    node: node(n),
                    disk: DiskLineage::new([n as u8 + 65; 16]).unwrap(),
                    process: ProcessGeneration::new([7; 16]).unwrap(),
                },
                engine: EngineInstanceId::new([n as u8 + 65; 16]).unwrap(),
                boot: [8; 16],
                profile_revision: 1,
            };
            let copies = triples.iter().filter(|t| t.contains(&n)).count() as u64;
            TopologyNode {
                ledger: LedgerSnapshot {
                    scope,
                    policy: LedgerPolicy {
                        capacity: resources(1000, 100_000, 100_000),
                        reserve: resources(1, 1, 1),
                        max_active_moves: 2,
                        max_sample_age_ms: 1000,
                    },
                    sample: PhysicalSample {
                        scope,
                        sequence: 1,
                        observed_ms: 100,
                        physical: resources(copies, copies * 10, copies * 10),
                    },
                    reservations: vec![],
                    complete: true,
                },
                host: format!("host-{n}"),
                region: "region".into(),
                zone: format!("zone-{n}"),
                keep: true,
                receives_replicas: true,
            }
        })
        .collect();
    let groups: Vec<_> = triples
        .iter()
        .enumerate()
        .map(|(i, t)| {
            let mut id = [0; 16];
            id[..8].copy_from_slice(&(i as u64 + 1).to_be_bytes());
            TopologyGroup {
                scope: GroupHistory {
                    cluster,
                    namespace: NamespaceId::new([2; 16]).unwrap(),

                    group: GroupId::new(id).unwrap(),
                    incarnation: IncarnationId::new([4; 16]).unwrap(),
                },
                revision: LogIndex::new(10),
                voters: t.map(node),
                occupied: t.map(node).to_vec(),
                resident: resources(1, 10, 10),
                peak: resources(1, 20, 20),
            }
        })
        .collect();
    let targets = groups
        .iter()
        .map(|g| TopologyTarget {
            group: g.scope,
            voters: g.voters,
        })
        .collect();
    (
        TopologyView {
            revision: [9; 32],
            complete: true,
            nodes,
            groups,
        },
        targets,
    )
}

fn symmetric() -> Vec<[usize; 3]> {
    let mut triples = vec![];
    for a in 0..5 {
        for b in a + 1..5 {
            for c in b + 1..5 {
                triples.extend(vec![[a, b, c]; 50]);
            }
        }
    }
    triples
}

fn replay(view: &TopologyView, targets: &[TopologyTarget], moves: &[ReplicaMove]) {
    let mut voters: BTreeMap<_, _> = view.groups.iter().map(|g| (g.scope, g.voters)).collect();
    for (i, m) in moves.iter().enumerate() {
        assert_eq!(m.after, i.checked_sub(1));
        let set = voters.get_mut(&m.group).unwrap();
        assert!(set.contains(&m.source.node.node));
        assert!(!set.contains(&m.target.node.node));
        *set.iter_mut().find(|n| **n == m.source.node.node).unwrap() = m.target.node.node;
        assert_ne!(set[0], set[1]);
        assert_ne!(set[1], set[2]);
        assert_ne!(set[0], set[2]);
    }
    for target in targets {
        let mut actual = voters[&target.group];
        actual.sort();
        let mut desired = target.voters;
        desired.sort();
        assert_eq!(actual, desired);
    }
}

#[test]
fn serial_evacuation_and_each_survivor_loss_fit_linear_search_budget() {
    const GROUPS: usize = 500;
    let (mut view, mut targets) = fixture(5, &[[0, 1, 2]; GROUPS]);
    view.nodes[2].keep = false;
    for target in &mut targets {
        target.voters = [node(0), node(1), node(3)];
    }
    // One direct move per group plus three RF3 repair searches, each
    // scanning five candidates and choosing and scheduling one spare.
    let mut bounded = policy();
    bounded.max_work = 22 * GROUPS as u64;
    let plan = preview_topology(&view, bounded, &targets, 100).unwrap();
    replay(&view, &targets, &plan.moves);
    assert_eq!(plan.moves.len(), GROUPS);
    assert_eq!(plan.recovery.len(), 4);
    for loss in &plan.recovery {
        let failed = loss.failed.node.node;
        let expected = if failed == node(4) { 0 } else { GROUPS };
        assert_eq!(loss.moves.len(), expected);
        assert!(loss
            .moves
            .iter()
            .all(|m| m.source.node.node == failed && m.target.node.node == node(4)));
    }
    bounded.max_work = plan.search_work - 1;
    assert_eq!(
        preview_topology(&view, bounded, &targets, 100),
        Err(TopologyError::SearchExhausted)
    );
}

#[test]
fn five_to_six_verifies_250_replacements_and_all_loss_scenarios() {
    let (view, mut targets) = fixture(6, &symmetric());
    // The ten triples in lexicographic order, each with fifty histories.
    let departing = [2, 1, 0, 0, 4, 3, 3, 1, 4, 2];
    for (i, target) in targets.iter_mut().enumerate() {
        if i % 50 < 25 {
            *target
                .voters
                .iter_mut()
                .find(|n| **n == node(departing[i / 50]))
                .unwrap() = node(5);
        }
    }
    let result = preview_topology(&view, policy(), &targets, 100).unwrap();
    assert_eq!(result.moves.len(), 250);
    assert_eq!(result.recovery.len(), 6);
    let mut counts = BTreeMap::new();
    for t in &result.assignments {
        for n in t.voters {
            *counts.entry(n).or_insert(0) += 1;
        }
    }
    assert!(counts.values().all(|n| *n == 250));
    replay(&view, &targets, &result.moves);
    for scenario in &result.recovery {
        assert_eq!(scenario.moves.len(), 250);
        assert!(scenario.moves.iter().all(
            |m| m.source == scenario.failed && m.target.node.node != scenario.failed.node.node
        ));
    }
    // All five sources keep their 300 occupied slots plus the reserve.
    for peak in &result.peaks {
        assert_eq!(
            peak.resources.engine_slots,
            if peak.scope.node.node == node(5) {
                251
            } else {
                301
            }
        );
    }
}

#[test]
fn five_to_four_requires_retained_and_recovery_headroom() {
    let (mut view, mut targets) = fixture(5, &symmetric());
    view.nodes[4].keep = false;
    for (i, t) in targets.iter_mut().enumerate() {
        if t.voters.contains(&node(4)) {
            let missing: Vec<_> = (0..4).map(node).filter(|n| !t.voters.contains(n)).collect();
            *t.voters.iter_mut().find(|n| **n == node(4)).unwrap() =
                missing[usize::from(i % 50 >= 25)];
        }
    }
    for n in &mut view.nodes {
        n.ledger.policy.capacity.engine_slots = 501;
    }
    let result = preview_topology(&view, policy(), &targets, 100).unwrap();
    assert_eq!(result.moves.len(), 300);
    assert_eq!(result.recovery.len(), 4);
    assert!(result.moves.iter().all(|m| m.target.node.node != node(4)));
    for scenario in &result.recovery {
        assert_eq!(scenario.moves.len(), 375);
        assert!(scenario
            .peaks
            .iter()
            .filter(
                |p| p.scope.node.node != scenario.failed.node.node && p.scope.node.node != node(4)
            )
            .all(|p| p.resources.engine_slots == 501));
    }
    replay(&view, &targets, &result.moves);
    for n in &mut view.nodes {
        n.ledger.policy.capacity.engine_slots = 500;
    }
    assert!(matches!(
        preview_topology(&view, policy(), &targets, 100),
        Err(TopologyError::RecoveryUnproven(_))
    ));
}

fn staging() -> (TopologyView, Vec<TopologyTarget>) {
    let (mut v, mut t) = fixture(5, &[[0, 1, 2], [0, 1, 2]]);
    v.nodes[2].keep = false;
    for t in &mut t {
        t.voters = [node(0), node(1), node(3)];
    }
    v.nodes[3].ledger.policy.capacity = resources(10, 11, 11);
    v.groups[0].resident = resources(1, 6, 1);
    v.groups[0].peak = resources(1, 8, 2);
    v.groups[1].resident = resources(1, 1, 6);
    v.groups[1].peak = resources(1, 2, 10);
    (v, t)
}

#[test]
fn staged_search_backtracks_when_first_move_blocks_the_second() {
    let (view, targets) = staging();
    let plan = preview_topology(&view, policy(), &targets, 100).unwrap();
    assert_eq!(plan.moves[0].group, view.groups[1].scope);
    assert_eq!(plan.moves[1].group, view.groups[0].scope);
    replay(&view, &targets, &plan.moves);
}

#[test]
fn final_fit_does_not_prove_a_staged_path() {
    let (mut view, targets) = staging();
    view.groups[0].peak.durable_bytes = 10;
    assert_eq!(
        preview_topology(&view, policy(), &targets, 100),
        Err(TopologyError::NoStagedPath)
    );
}

#[test]
fn recovery_assignment_backtracks_across_independent_resources() {
    let (mut view, targets) = fixture(5, &[[0, 1, 2], [0, 1, 2]]);
    view.groups[0].resident = resources(1, 6, 1);
    view.groups[0].peak = view.groups[0].resident;
    view.groups[1].resident = resources(1, 1, 6);
    view.groups[1].peak = view.groups[1].resident;
    view.nodes[3].ledger.policy.capacity = resources(10, 7, 7);
    view.nodes[4].ledger.policy.capacity = resources(10, 7, 2);
    let plan = preview_topology(&view, policy(), &targets, 100).unwrap();
    let loss = plan
        .recovery
        .iter()
        .find(|s| s.failed.node.node == node(0))
        .unwrap();
    assert_eq!(
        loss.moves
            .iter()
            .find(|m| m.group == view.groups[0].scope)
            .unwrap()
            .target
            .node
            .node,
        node(4)
    );
    assert_eq!(
        loss.moves
            .iter()
            .find(|m| m.group == view.groups[1].scope)
            .unwrap()
            .target
            .node
            .node,
        node(3)
    );
}

#[test]
fn search_exhaustion_is_not_infeasibility_or_a_partial_preview() {
    let (view, targets) = staging();
    let mut p = policy();
    p.max_work = 1;
    assert_eq!(
        preview_topology(&view, p, &targets, 100),
        Err(TopologyError::SearchExhausted)
    );
}

#[test]
fn retained_binding_and_excluded_destinations_are_refused() {
    let (mut view, mut targets) = fixture(5, &[[0, 1, 2]]);
    targets[0].voters[2] = node(3);
    view.groups[0].occupied.push(node(3));
    view.nodes[3].ledger.sample.physical.engine_slots = 1;
    assert_eq!(
        preview_topology(&view, policy(), &targets, 100),
        Err(TopologyError::OccupiedTarget)
    );
    view.groups[0].occupied.pop();
    view.nodes[3].keep = false;
    assert_eq!(
        preview_topology(&view, policy(), &targets, 100),
        Err(TopologyError::ExcludedTarget)
    );
}

#[test]
fn earlier_moves_are_reconsidered_after_a_later_source_vacates_its_domains() {
    let (mut view, mut targets) = fixture(6, &[[0, 1, 2]]);
    targets[0].voters = [node(3), node(4), node(2)];
    // Moving source 0 first would collide with source 1 in either its
    // zone or its host. Once source 1 leaves, both constraints are clear.
    view.nodes[3].zone = view.nodes[1].zone.clone();
    view.nodes[4].host = view.nodes[1].host.clone();
    let plan = preview_topology(&view, policy(), &targets, 100).unwrap();
    replay(&view, &targets, &plan.moves);
    assert_eq!(plan.moves.len(), 2);
    assert_eq!(plan.moves[0].source.node.node, node(1));
    assert_eq!(plan.moves[1].source.node.node, node(0));
}

#[test]
fn domain_policy_applies_to_stable_triples_not_four_way_union() {
    let (mut view, mut targets) = fixture(5, &[[0, 1, 2]]);
    targets[0].voters[2] = node(3);
    view.nodes[3].zone = view.nodes[2].zone.clone();
    let result = preview_topology(&view, policy(), &targets, 100).unwrap();
    assert_eq!(result.moves.len(), 1);
    view.nodes[3].zone = view.nodes[1].zone.clone();
    assert_eq!(
        preview_topology(&view, policy(), &targets, 100),
        Err(TopologyError::FailureDomains)
    );
}

#[test]
fn incomplete_stale_and_unsettled_inputs_cannot_authorize_preview() {
    let (mut view, targets) = fixture(5, &[[0, 1, 2]]);
    view.complete = false;
    assert_eq!(
        preview_topology(&view, policy(), &targets, 100),
        Err(TopologyError::Incomplete)
    );
    view.complete = true;
    assert_eq!(
        preview_topology(&view, policy(), &targets, 1101),
        Err(TopologyError::Ledger(LedgerError::StaleObservation))
    );
    let scope = view.nodes[3].ledger.scope;
    view.nodes[3].ledger.reservations.push(Reservation {
        id: ProposalId::new([5; 16]).unwrap(),
        group: view.groups[0].scope,
        scope,
        peak: resources(1, 10, 10),
        materialized: None,
    });
    assert_eq!(
        preview_topology(&view, policy(), &targets, 100),
        Err(TopologyError::UnsettledMovement)
    );
}

#[test]
fn occupied_inventory_must_cover_all_current_voters_and_physical_slots() {
    let (mut view, targets) = fixture(5, &[[0, 1, 2]]);
    view.groups[0].occupied.pop();
    assert_eq!(
        preview_topology(&view, policy(), &targets, 100),
        Err(TopologyError::Incomplete)
    );
    view.groups[0].occupied.push(node(2));
    view.nodes[2].ledger.sample.physical.engine_slots = 0;
    assert_eq!(
        preview_topology(&view, policy(), &targets, 100),
        Err(TopologyError::Incomplete)
    );
}

#[test]
fn exact_boot_and_input_revisions_survive_in_the_preview() {
    let (view, mut targets) = fixture(5, &[[0, 1, 2]]);
    targets[0].voters[2] = node(3);
    let result = preview_topology(&view, policy(), &targets, 100).unwrap();
    assert_eq!(result.input_revision, view.revision);
    assert_eq!(result.policy_revision, 1);
    assert_eq!(result.moves[0].source, view.nodes[2].ledger.scope);
    assert_eq!(result.moves[0].target, view.nodes[3].ledger.scope);
}

#[test]
fn equivalent_input_order_produces_identical_witnesses() {
    let (mut view, mut targets) = fixture(5, &[[0, 1, 2], [0, 1, 2]]);
    targets[0].voters[2] = node(3);
    let result = preview_topology(&view, policy(), &targets, 100).unwrap();
    view.nodes.reverse();
    view.groups.reverse();
    targets.reverse();
    for group in &mut view.groups {
        group.voters.reverse();
        group.occupied.reverse();
    }
    for target in &mut targets {
        target.voters.reverse();
    }
    assert_eq!(
        preview_topology(&view, policy(), &targets, 100).unwrap(),
        result
    );
}

#[test]
fn all_small_triple_changes_preserve_rf3_and_have_recovery_witnesses() {
    let mut triples = vec![];
    for a in 0..6 {
        for b in a + 1..6 {
            for c in b + 1..6 {
                triples.push([a, b, c]);
            }
        }
    }
    // The seventh node remains a fresh destination even for disjoint triples.
    for old in &triples {
        for new in &triples {
            let (view, mut targets) = fixture(7, &[*old]);
            targets[0].voters = new.map(node);
            let result = preview_topology(&view, policy(), &targets, 100).unwrap();
            assert_eq!(
                result.moves.len(),
                new.iter().filter(|n| !old.contains(n)).count()
            );
            replay(&view, &targets, &result.moves);
            for scenario in &result.recovery {
                let mut recovered = targets.clone();
                for m in &scenario.moves {
                    let t = recovered.iter_mut().find(|t| t.group == m.group).unwrap();
                    *t.voters
                        .iter_mut()
                        .find(|n| **n == m.source.node.node)
                        .unwrap() = m.target.node.node;
                }
                assert!(recovered
                    .iter()
                    .all(|t| !t.voters.contains(&scenario.failed.node.node)));
                let mut final_view = view.clone();
                final_view.groups[0].voters = targets[0].voters;
                replay(&final_view, &recovered, &scenario.moves);
            }
        }
    }
}

#[test]
fn overflow_cannot_be_reported_as_spare_capacity() {
    let (mut view, mut targets) = fixture(5, &[[0, 1, 2]]);
    targets[0].voters[2] = node(3);
    view.groups[0].peak.durable_bytes = u64::MAX;
    assert_eq!(
        preview_topology(&view, policy(), &targets, 100),
        Err(TopologyError::Ledger(LedgerError::ArithmeticOverflow))
    );
}

#[test]
fn kept_nodes_need_separate_current_receiving_eligibility() {
    let (mut view, mut targets) = fixture(4, &[[0, 1, 2]]);
    view.nodes[3].receives_replicas = false;
    assert_eq!(
        preview_topology(&view, policy(), &targets, 100),
        Err(TopologyError::RecoveryUnproven(node(0)))
    );
    targets[0].voters[2] = node(3);
    assert_eq!(
        preview_topology(&view, policy(), &targets, 100),
        Err(TopologyError::ExcludedTarget)
    );
}

fn live_counts(preview: &TopologyPreview) -> BTreeMap<NodeId, usize> {
    let mut counts = BTreeMap::new();
    for target in &preview.assignments {
        for voter in target.voters {
            *counts.entry(voter).or_default() += 1;
        }
    }
    counts
}

#[test]
fn automatic_five_to_six_generates_balanced_500_cell_assignment() {
    let (view, _) = fixture(6, &symmetric());
    let plan = balance_topology(&view, policy(), 100).unwrap();
    assert_eq!(plan.moves.len(), 250);
    assert_eq!(live_counts(&plan).len(), 6);
    assert!(live_counts(&plan).values().all(|count| *count == 250));
    assert_eq!(plan.recovery.len(), 6);
    assert!(plan.recovery.iter().all(|loss| loss.moves.len() == 250));
    replay(&view, &plan.assignments, &plan.moves);
    for peak in &plan.peaks {
        assert_eq!(
            peak.resources.engine_slots,
            if peak.scope.node.node == node(5) {
                251
            } else {
                301
            }
        );
    }
    assert!(plan.search_work <= policy().max_work);
}

#[test]
fn automatic_five_to_four_empties_departing_node_and_reserves_recovery() {
    let (mut view, _) = fixture(5, &symmetric());
    view.nodes[4].keep = false;
    for node in &mut view.nodes {
        node.ledger.policy.capacity.engine_slots = 501;
    }
    let plan = balance_topology(&view, policy(), 100).unwrap();
    assert_eq!(plan.moves.len(), 300);
    assert_eq!(live_counts(&plan).len(), 4);
    assert!(live_counts(&plan).values().all(|count| *count == 375));
    assert_eq!(plan.recovery.len(), 4);
    assert!(plan.moves.iter().all(|m| m.source.node.node == node(4)));
    assert!(plan.recovery.iter().all(|loss| loss.moves.len() == 375));
    replay(&view, &plan.assignments, &plan.moves);
    for loss in &plan.recovery {
        assert!(loss
            .peaks
            .iter()
            .filter(|peak| {
                peak.scope.node.node != loss.failed.node.node && peak.scope.node.node != node(4)
            })
            .all(|peak| peak.resources.engine_slots == 501));
    }
}

#[test]
fn six_to_four_requires_cleanup_of_previous_scale_out_sources() {
    // Current voters and former sources from the 24-group Colima deployment.
    let triples = [
        [1, 2, 5],
        [2, 3, 5],
        [3, 4, 5],
        [3, 4, 5],
        [0, 4, 5],
        [0, 1, 5],
        [1, 3, 5],
        [2, 4, 5],
        [0, 4, 5],
        [0, 1, 5],
        [0, 1, 2],
        [1, 2, 5],
        [2, 3, 5],
        [0, 3, 4],
        [0, 1, 4],
        [0, 1, 2],
        [1, 2, 3],
        [2, 3, 4],
        [0, 3, 4],
        [0, 1, 4],
        [0, 1, 2],
        [1, 2, 3],
        [2, 3, 4],
        [0, 3, 4],
    ];
    let sources = [
        (0, 0),
        (1, 1),
        (2, 2),
        (3, 0),
        (4, 1),
        (5, 2),
        (6, 2),
        (7, 3),
        (8, 3),
        (9, 4),
        (11, 3),
        (12, 4),
    ];
    let (mut cleaned, _) = fixture(6, &triples);
    for (i, current) in cleaned.nodes.iter_mut().enumerate() {
        current.keep = i < 4;
        current.ledger.policy.capacity.engine_slots = 36;
    }
    let mut retained = cleaned.clone();
    for (group, source) in sources {
        retained.groups[group].occupied.push(node(source));
        let usage = &mut retained.nodes[source].ledger.sample.physical;
        usage.engine_slots += 1;
        usage.durable_bytes += 10;
        usage.memory_bytes += 10;
    }
    let policy = TopologyPolicy {
        max_work: 5_000_000,
        ..policy()
    };
    assert!(matches!(
        balance_topology(&retained, policy, 100),
        Err(TopologyError::BalanceUnproven | TopologyError::SearchExhausted)
    ));
    let plan = balance_topology(&cleaned, policy, 100).unwrap();
    assert_eq!(plan.moves.len(), 24);
    assert!(plan.moves.iter().all(|movement| {
        movement.source.node.node == node(4) || movement.source.node.node == node(5)
    }));
    assert_eq!(
        live_counts(&plan).into_values().collect::<Vec<_>>(),
        [18; 4]
    );
    assert_eq!(plan.recovery.len(), 4);
    assert!(plan.recovery.iter().all(|loss| loss.moves.len() == 18));
    replay(&cleaned, &plan.assignments, &plan.moves);
}

#[test]
fn automatic_balance_is_stable_and_deterministic_for_reordered_inputs() {
    let (mut view, _) = fixture(5, &[[0, 1, 2], [0, 1, 2]]);
    let plan = balance_topology(&view, policy(), 100).unwrap();
    assert_eq!(plan.moves.len(), 2);
    assert!(live_counts(&plan)
        .values()
        .all(|count| *count == 1 || *count == 2));
    view.nodes.reverse();
    view.groups.reverse();
    for group in &mut view.groups {
        group.voters.reverse();
        group.occupied.reverse();
    }
    assert_eq!(balance_topology(&view, policy(), 100).unwrap(), plan);
    let (view, _) = fixture(5, &[[0, 1, 2], [2, 3, 4], [0, 1, 4], [0, 2, 3], [1, 3, 4]]);
    assert!(balance_topology(&view, policy(), 100)
        .unwrap()
        .moves
        .is_empty());
}

#[test]
fn automatic_balance_refuses_layout_without_domain_recovery() {
    let (mut view, _) = fixture(5, &[[0, 1, 2], [0, 1, 2]]);
    view.nodes[3].zone = view.nodes[1].zone.clone();
    view.nodes[4].zone = view.nodes[2].zone.clone();
    // Only node 0 represents its zone. A balanced placement cannot retain two
    // copies there and still restore its groups after losing that zone's node.
    // This fleet cannot satisfy the recovery requirement at all.
    assert_eq!(
        balance_topology(&view, policy(), 100),
        Err(TopologyError::BalanceUnproven)
    );
}

#[test]
fn automatic_balance_searches_alternate_remainder_allocations() {
    let (mut view, _) = fixture(9, &[[0, 1, 2], [0, 1, 2]]);
    // Each final node has zero or one copy. The first six quota recipients
    // would include three nodes in zone A and only one in C, which cannot hold
    // two RF3 groups. A different remainder set is feasible with spare domains.
    for (n, zone) in ["A", "B", "C", "A", "A", "B", "B", "C", "C"]
        .iter()
        .enumerate()
    {
        view.nodes[n].zone = (*zone).into();
    }
    let plan = balance_topology(&view, policy(), 100).unwrap();
    let counts = live_counts(&plan);
    assert_eq!(counts.len(), 6);
    assert!(counts.values().all(|count| *count == 1));
    assert!(counts.contains_key(&node(7)) || counts.contains_key(&node(8)));
    assert_eq!(plan.moves.len(), 3);
    assert_eq!(plan.recovery.len(), 9);
    replay(&view, &plan.assignments, &plan.moves);
}

#[test]
fn automatic_balance_refuses_missing_fresh_bindings_and_capacity() {
    let (mut view, _) = fixture(5, &[[0, 1, 2], [0, 1, 2]]);
    for group in &mut view.groups {
        group.occupied.push(node(3));
        group.occupied.push(node(4));
    }
    for node in &mut view.nodes[3..] {
        node.ledger.sample.physical = resources(2, 20, 20);
    }
    assert_eq!(
        balance_topology(&view, policy(), 100),
        Err(TopologyError::BalanceUnproven)
    );
    let (mut view, _) = fixture(5, &[[0, 1, 2], [0, 1, 2]]);
    for node in &mut view.nodes[3..] {
        node.ledger.policy.capacity = resources(1, 1, 1);
    }
    assert_eq!(
        balance_topology(&view, policy(), 100),
        Err(TopologyError::BalanceUnproven)
    );
    let (mut view, _) = fixture(5, &[[0, 1, 2], [0, 1, 2]]);
    for node in &mut view.nodes[3..] {
        node.receives_replicas = false;
    }
    assert_eq!(
        balance_topology(&view, policy(), 100),
        Err(TopologyError::BalanceUnproven)
    );
}

#[test]
fn automatic_balance_requires_complete_stable_fresh_inputs() {
    let (mut view, _) = fixture(5, &[[0, 1, 2]]);
    view.complete = false;
    assert_eq!(
        balance_topology(&view, policy(), 100),
        Err(TopologyError::Incomplete)
    );
    view.complete = true;
    assert_eq!(
        balance_topology(&view, policy(), 1101),
        Err(TopologyError::Ledger(LedgerError::StaleObservation))
    );
    let scope = view.nodes[3].ledger.scope;
    view.nodes[3].ledger.reservations.push(Reservation {
        id: ProposalId::new([5; 16]).unwrap(),
        group: view.groups[0].scope,
        scope,
        peak: resources(1, 10, 10),
        materialized: None,
    });
    assert_eq!(
        balance_topology(&view, policy(), 100),
        Err(TopologyError::UnsettledMovement)
    );
}

#[test]
fn automatic_balance_budget_covers_generation_and_verification() {
    let (view, _) = fixture(5, &[[0, 1, 2], [0, 1, 2]]);
    let plan = balance_topology(&view, policy(), 100).unwrap();
    let mut limited = policy();
    limited.max_work = plan.search_work;
    assert_eq!(balance_topology(&view, limited, 100).unwrap(), plan);
    limited.max_work -= 1;
    assert_eq!(
        balance_topology(&view, limited, 100),
        Err(TopologyError::SearchExhausted)
    );
    limited.max_work = 1;
    assert_eq!(
        balance_topology(&view, limited, 100),
        Err(TopologyError::SearchExhausted)
    );
}

#[test]
fn automatic_balance_handles_empty_inventory_and_refuses_no_recovery_spare() {
    let (mut view, _) = fixture(4, &[]);
    let plan = balance_topology(&view, policy(), 100).unwrap();
    assert!(plan.assignments.is_empty());
    assert!(plan.moves.is_empty());
    assert_eq!(plan.recovery.len(), 4);
    assert!(plan.recovery.iter().all(|loss| loss.moves.is_empty()));
    for node in &mut view.nodes {
        node.keep = false;
    }
    assert_eq!(
        balance_topology(&view, policy(), 100),
        Err(TopologyError::InvalidInput)
    );
    let (view, _) = fixture(3, &[[0, 1, 2]]);
    assert_eq!(
        balance_topology(&view, policy(), 100),
        Err(TopologyError::BalanceUnproven)
    );
}

#[test]
fn automatic_balance_all_small_two_group_layouts_preserve_rf3() {
    let mut triples = Vec::new();
    for a in 0..6 {
        for b in a + 1..6 {
            for c in b + 1..6 {
                triples.push([a, b, c]);
            }
        }
    }
    for first in &triples {
        for second in &triples {
            let (view, _) = fixture(6, &[*first, *second]);
            let plan = balance_topology(&view, policy(), 100).unwrap();
            assert_eq!(live_counts(&plan).len(), 6);
            assert!(live_counts(&plan).values().all(|count| *count == 1));
            assert_eq!(
                plan.moves.len(),
                first.iter().filter(|n| second.contains(n)).count()
            );
            replay(&view, &plan.assignments, &plan.moves);
            assert_eq!(plan.recovery.len(), 6);
            for loss in &plan.recovery {
                assert_eq!(loss.moves.len(), 1);
                let replacement = &loss.moves[0];
                let original = view
                    .groups
                    .iter()
                    .find(|g| g.scope == replacement.group)
                    .unwrap();
                let balanced = plan
                    .assignments
                    .iter()
                    .find(|g| g.group == replacement.group)
                    .unwrap();
                assert!(!original.occupied.contains(&replacement.target.node.node));
                assert!(!balanced.voters.contains(&replacement.target.node.node));
                assert_eq!(replacement.source, loss.failed);
            }
        }
    }
}

#[test]
fn topology_refuses_two_current_incarnations_of_one_physical_group() {
    let (mut view, mut targets) = fixture(4, &[[0, 1, 2], [1, 2, 3]]);
    view.groups[1].scope = view.groups[0].scope;
    view.groups[1].scope.incarnation = IncarnationId::new([77; 16]).unwrap();
    targets[1].group = view.groups[1].scope;
    assert_eq!(
        preview_topology(&view, policy(), &targets, 100),
        Err(TopologyError::InvalidInput)
    );
}

#[test]
fn topology_binds_opaque_group_ids_to_their_namespace() {
    let (mut view, mut targets) = fixture(4, &[[0, 1, 2], [1, 2, 3]]);
    view.groups[1].scope.group = view.groups[0].scope.group;
    view.groups[1].scope.namespace = NamespaceId::new([78; 16]).unwrap();
    targets[1].group = view.groups[1].scope;
    let plan = preview_topology(&view, policy(), &targets, 100).unwrap();
    assert!(plan.moves.is_empty());
    assert_eq!(plan.assignments.len(), 2);
    assert_eq!(
        plan.assignments
            .iter()
            .map(|a| a.group)
            .collect::<BTreeSet<_>>(),
        view.groups.iter().map(|g| g.scope).collect::<BTreeSet<_>>()
    );
}

#[test]
fn scale_in_batches_are_disjoint_and_preserve_every_prefix() {
    let triples = [[0, 1, 2], [3, 4, 5], [0, 6, 7], [8, 9, 10]];
    let (mut view, _) = fixture(12, &triples);
    for n in &mut view.nodes[..6] {
        n.keep = false;
    }
    let plan = preview_scale_in(&view, policy(), 101, 4).unwrap();
    verify_scale_in(&view, policy(), 101, 4, &plan).unwrap();
    for fault in 0..6 {
        let mut forged = plan.clone();
        match fault {
            0 => {
                forged.repairs.pop();
            }
            1 => {
                forged.batches.remove(0);
            }
            2 => forged.peaks[0].resources.memory_bytes -= 1,
            3 => forged.batches[0].moves[0].target.boot = [1; 16],
            4 => forged.repairs[0].replacement = forged.repairs[0].failed,
            _ => forged.revision = [1; 32],
        }
        assert!(verify_scale_in(&view, policy(), 101, 4, &forged).is_err());
    }
    let mut current: BTreeMap<_, _> = view.groups.iter().map(|g| (g.scope, g.voters)).collect();
    let mut paths = vec![current.clone()];
    for batch in &plan.batches {
        assert!(!batch.moves.is_empty() && batch.moves.len() <= 4);
        let mut touched = BTreeSet::new();
        for m in &batch.moves {
            let voters = current.get_mut(&m.group).unwrap();
            for n in *voters {
                assert!(touched.insert(n));
            }
            let target = m.target.node.node;
            assert!(touched.insert(target));
            assert!(view
                .nodes
                .iter()
                .any(|n| n.ledger.scope == m.target && n.keep));
            *voters
                .iter_mut()
                .find(|v| **v == m.source.node.node)
                .unwrap() = target;
        }
        paths.push(current.clone());
    }
    for target in &plan.assignments {
        assert_eq!(current[&target.group], target.voters);
    }
    for path in paths {
        for (group, voters) in path {
            for failed in voters {
                let repair = plan
                    .repairs
                    .iter()
                    .find(|r| r.group == group && r.failed == failed)
                    .unwrap();
                assert!(!voters.contains(&repair.replacement));
                assert!(!current[&group].contains(&repair.replacement));
            }
        }
    }
    let mut old = view.clone();
    old.complete = false;
    assert_eq!(
        preview_scale_in(&old, policy(), 101, 4),
        Err(TopologyError::Incomplete)
    );
    let mut small = policy();
    small.max_work = 1;
    assert_eq!(
        preview_scale_in(&view, small, 101, 4),
        Err(TopologyError::SearchExhausted)
    );
    view.nodes.reverse();
    view.groups.reverse();
    assert_eq!(preview_scale_in(&view, policy(), 101, 4).unwrap(), plan);
}

#[test]
fn concurrent_repair_charges_are_summed_per_failed_host() {
    let (mut view, _) = fixture(5, &[[0, 1, 2], [0, 1, 2]]);
    view.nodes[4].keep = false;
    // One spare. Either repair fits in isolation, both together exceed the
    // remaining memory after the ledger's fixed reserve.
    view.nodes[3].ledger.policy.capacity.memory_bytes = 40;
    assert!(matches!(
        preview_scale_in(&view, policy(), 101, 2),
        Err(TopologyError::RecoveryUnproven(_))
    ));
    view.nodes[3].ledger.policy.capacity.memory_bytes = 41;
    let plan = preview_scale_in(&view, policy(), 101, 2).unwrap();
    assert_eq!(plan.peaks[3].resources.memory_bytes, 41);
}

#[test]
fn sparse_scale_in_large_fleets() {
    let (template, _) = fixture(5, &[[0, 1, 2]]);
    for (total, keep) in [
        (10, 5),
        (20, 10),
        (50, 25),
        (100, 50),
        (200, 100),
        (500, 250),
        (10_000, 8_000),
        (10_000, 5_000),
    ] {
        let id = |n: usize| ((n + 1) as u128).to_be_bytes();
        let mut view = template.clone();
        view.nodes = (0..total)
            .map(|n| {
                let mut host = template.nodes[0].clone();
                let mut scope = host.ledger.scope;
                scope.node.node = NodeId::new(id(n)).unwrap();
                scope.node.disk = DiskLineage::new(id(n)).unwrap();
                scope.engine = EngineInstanceId::new(id(n)).unwrap();
                host.ledger.scope = scope;
                host.ledger.sample.scope = scope;
                host.ledger.sample.physical = resources(3, 30, 30);
                host.host = format!("host-{n}");
                host.zone = format!("zone-{}", n % 5);
                host.keep = n < keep;
                host
            })
            .collect();
        view.groups = (0..total)
            .map(|n| {
                let mut group = template.groups[0].clone();
                group.scope.group = GroupId::new(id(n)).unwrap();
                group.voters =
                    [n, (n + 1) % total, (n + 2) % total].map(|i| NodeId::new(id(i)).unwrap());
                group.occupied = group.voters.to_vec();
                group
            })
            .collect();
        let plan = preview_scale_in(&view, policy(), 101, 32).unwrap();
        verify_scale_in(&view, policy(), 101, 32, &plan).unwrap();
        let moves: usize = plan.batches.iter().map(|b| b.moves.len()).sum();
        assert_eq!(moves, 3 * (total - keep));
        assert_eq!(plan.repairs.len(), 3 * total + moves);
        assert_eq!(plan.assignments.len(), total);
        assert!(plan.search_work <= 50 * total as u64);
        assert!(plan.batches.iter().all(|b| b.moves.len() <= 32));
        assert!(plan.batches.iter().any(|b| b.moves.len() > 1) || total <= 20);
    }
}

#[test]
fn balance_thousand_nodes_and_verify_each_single_loss() {
    let (mut view, _) = fixture(4, &[[0, 1, 2]]);
    let id = |n: usize| ((n + 1) as u128).to_be_bytes();
    let base = view.nodes[0].clone();
    view.nodes = (0..1000)
        .map(|n| {
            let mut host = base.clone();
            let scope = &mut host.ledger.scope;
            scope.node.node = NodeId::new(id(n)).unwrap();
            scope.node.disk = DiskLineage::new(id(n)).unwrap();
            scope.engine = EngineInstanceId::new(id(n)).unwrap();
            host.ledger.sample.scope = *scope;
            host.ledger.sample.physical = resources(0, 0, 0);
            host.host = format!("host-{n}");
            host.zone = format!("zone-{}", n % 3);
            host
        })
        .collect();
    let template = view.groups[0].clone();
    view.groups = (0..8192)
        .map(|g| {
            let mut group = template.clone();
            group.scope.group = GroupId::new(id(g)).unwrap();
            group.voters = [0, 1, 2].map(|z| {
                let n = (g % 320) * 3 + z;
                let host = &mut view.nodes[n];
                let count = host.ledger.sample.physical.engine_slots + 1;
                host.ledger.sample.physical = resources(count, 10 * count, 10 * count);
                host.ledger.scope.node.node
            });
            group.occupied = group.voters.to_vec();
            group
        })
        .collect();
    let plan = balance_topology(&view, policy(), 101).unwrap();
    assert_eq!(plan.recovery.len(), 1000);
    assert_eq!(
        plan.recovery.iter().map(|r| r.moves.len()).sum::<usize>(),
        24576
    );
    assert!(plan
        .recovery
        .iter()
        .all(|r| (24..=25).contains(&r.moves.len()) && r.peaks.len() <= r.moves.len()));
    assert!(plan.moves.len() >= 40 * 24);
    assert!(plan.search_work < 1_000_000);
    view.nodes.reverse();
    view.groups.reverse();
    assert_eq!(balance_topology(&view, policy(), 101).unwrap(), plan);
    assert_eq!(
        preview_topology(&view, policy(), &plan.assignments, 101)
            .unwrap()
            .recovery,
        plan.recovery
    );
    let mut small = policy();
    small.max_work = plan.search_work - 1;
    assert_eq!(
        balance_topology(&view, small, 101),
        Err(TopologyError::SearchExhausted)
    );
}
