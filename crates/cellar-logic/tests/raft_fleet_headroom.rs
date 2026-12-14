// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Pure decision-core cases. No catalog, deployed fleet or performance
//! qualification is implied.

use cellar_logic::consensus::NodeId;
use cellar_logic::raft_fleet::*;
use std::collections::BTreeSet;

fn id(byte: u8) -> NodeId {
    NodeId::new([byte; 16]).unwrap()
}

fn node(byte: u8, host: &str, zone: &str) -> HeadroomNode {
    HeadroomNode {
        node: id(byte),
        host: host.into(),
        region: "region".into(),
        zone: zone.into(),
        receives_replicas: true,
    }
}

/// One node per host, each in its own zone.
fn spread(count: u8) -> Vec<HeadroomNode> {
    (1..=count)
        .map(|byte| node(byte, &format!("h{byte}"), &format!("z{byte}")))
        .collect()
}

/// Every three-node voter set, as in the equal reference fixture.
fn triples(nodes: &[HeadroomNode]) -> Vec<[NodeId; 3]> {
    let mut groups = Vec::new();
    for a in 0..nodes.len() {
        for b in a + 1..nodes.len() {
            for c in b + 1..nodes.len() {
                groups.push([nodes[a].node, nodes[b].node, nodes[c].node]);
            }
        }
    }
    groups
}

fn view(nodes: Vec<HeadroomNode>, groups: Vec<[NodeId; 3]>) -> HeadroomView {
    HeadroomView {
        complete: true,
        nodes,
        groups,
    }
}

fn policy(distinct_hosts: bool, distinct_zones: bool) -> TopologyPolicy {
    TopologyPolicy {
        revision: 1,
        distinct_hosts,
        distinct_zones,
        distinct_regions: false,
        max_work: 1,
    }
}

fn hosts(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|&name| name.to_owned()).collect()
}

#[test]
fn fleet_capacity_minimum_nodes() {
    let strict = policy(true, false);
    let four = spread(4);
    let report = assess_headroom(
        &view(four.clone(), triples(&four)),
        strict,
        FailureHeadroom::RebuildOneNode,
    )
    .unwrap();
    assert_eq!(report.nodes, 4);
    assert_eq!(report.hosts, 4);
    assert!(report.repair_spare());

    // The default contract never accepts three nodes.
    let three = spread(3);
    let groups = triples(&three);
    assert_eq!(
        assess_headroom(
            &view(three.clone(), groups.clone()),
            strict,
            FailureHeadroom::RebuildOneNode
        ),
        Err(HeadroomError::TooFewNodes {
            required: 4,
            actual: 3
        })
    );
    // The explicit quorum-only contract permits it and reports no spare.
    let report =
        assess_headroom(&view(three, groups), strict, FailureHeadroom::QuorumOnly).unwrap();
    assert_eq!(report.headroom, FailureHeadroom::QuorumOnly);
    assert!(!report.repair_spare());
    assert_eq!(report.unrepairable, hosts(&["h1", "h2", "h3"]));

    // Two nodes are refused under either contract.
    for (headroom, required) in [
        (FailureHeadroom::RebuildOneNode, 4),
        (FailureHeadroom::QuorumOnly, 3),
    ] {
        assert_eq!(
            assess_headroom(&view(spread(2), Vec::new()), strict, headroom),
            Err(HeadroomError::TooFewNodes {
                required,
                actual: 2
            })
        );
    }
}

#[test]
fn fleet_capacity_headroom_missing_zone() {
    // Five nodes in zones 2/2/1. Every group spans all three zones, so losing
    // the sole node in zone c keeps quorum but cannot restore RF3.
    let nodes = vec![
        node(1, "h1", "a"),
        node(2, "h2", "a"),
        node(3, "h3", "b"),
        node(4, "h4", "b"),
        node(5, "h5", "c"),
    ];
    let groups = vec![
        [id(1), id(3), id(5)],
        [id(1), id(4), id(5)],
        [id(2), id(3), id(5)],
        [id(2), id(4), id(5)],
    ];
    let zones = policy(true, true);
    assert_eq!(
        assess_headroom(
            &view(nodes.clone(), groups.clone()),
            zones,
            FailureHeadroom::RebuildOneNode
        ),
        Err(HeadroomError::InsufficientDomains { host: "h5".into() })
    );
    let report = assess_headroom(&view(nodes, groups), zones, FailureHeadroom::QuorumOnly).unwrap();
    assert_eq!(report.unrepairable, hosts(&["h5"]));
}

#[test]
fn fleet_capacity_headroom_shared_host() {
    // Four nodes on three hosts do not provide a repair spare: after losing
    // host x, node 2 cannot replace node 1. Hosts are examined in name order.
    let nodes = vec![
        node(1, "x", "a"),
        node(2, "x", "b"),
        node(3, "y", "c"),
        node(4, "z", "d"),
    ];
    let groups = vec![[id(1), id(3), id(4)], [id(2), id(3), id(4)]];
    assert_eq!(
        assess_headroom(
            &view(nodes.clone(), groups.clone()),
            policy(true, false),
            FailureHeadroom::RebuildOneNode
        ),
        Err(HeadroomError::InsufficientDomains { host: "x".into() })
    );

    // A placement that already shares a host violates the policy.
    let shared = vec![[id(1), id(2), id(3)]];
    assert_eq!(
        assess_headroom(
            &view(nodes.clone(), shared.clone()),
            policy(true, false),
            FailureHeadroom::QuorumOnly
        ),
        Err(HeadroomError::FailureDomains)
    );
    // Without that policy, the shared host still loses quorum.
    for headroom in [FailureHeadroom::RebuildOneNode, FailureHeadroom::QuorumOnly] {
        assert_eq!(
            assess_headroom(
                &view(nodes.clone(), shared.clone()),
                policy(false, false),
                headroom
            ),
            Err(HeadroomError::QuorumLost { host: "x".into() })
        );
    }
}

#[test]
fn fleet_capacity_headroom_input_bounds() {
    let strict = policy(true, false);
    let rebuild = FailureHeadroom::RebuildOneNode;
    let four = spread(4);
    let groups = triples(&four);

    let mut incomplete = view(four.clone(), groups.clone());
    incomplete.complete = false;
    assert_eq!(
        assess_headroom(&incomplete, strict, rebuild),
        Err(HeadroomError::Incomplete)
    );

    let mut duplicate = four.clone();
    duplicate.push(node(1, "h9", "z9"));
    assert_eq!(
        assess_headroom(&view(duplicate, groups.clone()), strict, rebuild),
        Err(HeadroomError::InvalidInput)
    );

    let mut unlabelled = four.clone();
    unlabelled[0].zone.clear();
    assert_eq!(
        assess_headroom(&view(unlabelled, groups.clone()), strict, rebuild),
        Err(HeadroomError::InvalidInput)
    );

    // A departing node outside the keep set is not a voter or a candidate.
    for voters in [[id(1), id(2), id(9)], [id(1), id(1), id(2)]] {
        assert_eq!(
            assess_headroom(&view(four.clone(), vec![voters]), strict, rebuild),
            Err(HeadroomError::InvalidInput)
        );
    }

    let wide = (0..=MAX_HEADROOM_NODES)
        .map(|n| {
            let byte = u8::try_from(n + 1).unwrap();
            node(byte, &format!("h{n}"), &format!("z{n}"))
        })
        .collect();
    assert_eq!(
        assess_headroom(&view(wide, Vec::new()), strict, rebuild),
        Err(HeadroomError::Limit)
    );
}

#[test]
fn fleet_capacity_headroom_needs_receiving_spare() {
    // A kept node that cannot receive replicas is not a repair spare.
    let mut nodes = spread(4);
    nodes[3].receives_replicas = false;
    let groups = vec![[id(1), id(2), id(3)]];
    assert_eq!(
        assess_headroom(
            &view(nodes.clone(), groups.clone()),
            policy(true, false),
            FailureHeadroom::RebuildOneNode
        ),
        Err(HeadroomError::InsufficientDomains { host: "h1".into() })
    );
    let report = assess_headroom(
        &view(nodes, groups),
        policy(true, false),
        FailureHeadroom::QuorumOnly,
    )
    .unwrap();
    assert_eq!(report.unrepairable, hosts(&["h1", "h2", "h3"]));
}
