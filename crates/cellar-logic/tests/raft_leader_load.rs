// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Pure decision-core cases. No catalog, deployed fleet or performance
//! qualification is implied.

use cellar_logic::consensus::{
    ClusterId, DiskLineage, GroupId, GroupScope, IncarnationId, LogIndex, MemberId, NamespaceId,
    NodeId, Term,
};
use cellar_logic::raft_leader_load::*;
use cellar_logic::raft_leadership::{LeaderSample, LeaderView};
use cellar_logic::raft_placement::{NodeHealth, PlacedMember};

const T0: u64 = 1_000_000;
const WINDOW: u64 = 10_000;
const CAPACITY: u64 = 1_000_000;

fn node(id: u8) -> NodeId {
    NodeId::new([id; 16]).unwrap()
}

fn member(id: u8) -> PlacedMember {
    PlacedMember {
        member: MemberId::new(u64::from(id)).unwrap(),
        node: node(id),
        disk: DiskLineage::new([id + 10; 16]).unwrap(),
    }
}

fn scope(cell: &str) -> GroupScope {
    GroupScope {
        cluster: ClusterId::new([1; 16]).unwrap(),
        namespace: NamespaceId::new([2; 16]).unwrap(),
        cell: cell.into(),
        group: GroupId::new([3; 16]).unwrap(),
        incarnation: IncarnationId::new([4; 16]).unwrap(),
    }
}

/// A caught-up RF3 group led by member 1 on node 1.
fn view(cell: &str) -> LeaderView {
    LeaderView {
        scope: scope(cell),
        term: Term::new(2),
        revision: LogIndex::new(1),
        current: member(1).member,
        committed: LogIndex::new(50),
        voters: (1..=3).map(member).collect(),
        joint: false,
        repairing: false,
        last_transfer_ms: 0,
    }
}

fn voter_samples(now: u64) -> Vec<LeaderSample> {
    (1..=3)
        .map(|id| LeaderSample {
            binding: member(id),
            sampled_ms: now,
            health: NodeHealth::Healthy,
            compatible: true,
            draining: false,
            leaders: u32::from(id == 1),
            leader_capacity: 100,
            matched: LogIndex::new(50),
            applied: LogIndex::new(50),
        })
        .collect()
}

fn load(id: u8, follower: u64, leader: u64) -> NodeWindow {
    NodeWindow {
        node: node(id),
        profile_revision: 1,
        histories_required: 1,
        histories_observed: 1,
        capacity_micros: CAPACITY,
        fixed_micros: 0,
        follower_micros: follower,
        leader_micros: leader,
        background_micros: 0,
        archive_backlog: 0,
        throttled: false,
        traffic: Traffic::Measured {
            requests: 100,
            rejected: 0,
            p99_micros: 500,
        },
    }
}

/// Node 1 leads at 60% pressure; nodes 2 and 3 follow at 10%.
fn skewed() -> Vec<NodeWindow> {
    vec![
        load(1, 100_000, 500_000),
        load(2, 100_000, 0),
        load(3, 100_000, 0),
    ]
}

fn with_traffic(traffic: Traffic) -> Vec<NodeWindow> {
    skewed()
        .into_iter()
        .map(|mut node| {
            node.traffic = traffic;
            node
        })
        .collect()
}

fn measured(p99_micros: u64) -> Traffic {
    Traffic::Measured {
        requests: 100,
        rejected: 0,
        p99_micros,
    }
}

fn window(index: u64, nodes: Vec<NodeWindow>) -> FleetWindow {
    let start_ms = T0 + index * WINDOW;
    let inventory = nodes.iter().map(|node| node.node).collect();
    FleetWindow {
        start_ms,
        end_ms: start_ms + WINDOW,
        inventory,
        nodes,
    }
}

fn end(index: u64) -> u64 {
    T0 + (index + 1) * WINDOW
}

fn feed(balancer: &mut LoadBalancer, index: u64, nodes: Vec<NodeWindow>) {
    assert_eq!(
        balancer.observe(window(index, nodes), end(index)),
        Ok(WindowStatus::Complete)
    );
}

/// A balancer that has observed `count` skewed windows from index zero.
fn warmed(count: u64) -> LoadBalancer {
    let mut balancer = LoadBalancer::new(LoadPolicy::initial(1_000)).unwrap();
    for index in 0..count {
        feed(&mut balancer, index, skewed());
    }
    balancer
}

fn decide(
    balancer: &LoadBalancer,
    view: &LeaderView,
    leader_micros: u64,
    now: u64,
) -> LoadDecision {
    let samples = voter_samples(now);
    let candidate = LoadCandidate {
        view,
        samples: &samples,
        leader_micros,
    };
    balancer.plan(&[candidate], now).unwrap()
}

#[test]
fn fleet_load_hot_leader() {
    let balancer = warmed(3);
    let view = view("Counter:hot");
    let LoadDecision::Transfer(action) = decide(&balancer, &view, 300_000, end(2)) else {
        panic!("a sustained hot leader should move");
    };
    assert_eq!(action.transfer.scope, view.scope);
    assert_eq!(action.transfer.expected_term, view.term);
    assert_eq!(action.transfer.expected_revision, view.revision);
    assert_eq!(action.transfer.target, member(2));
    assert_eq!((action.source, action.target), (node(1), node(2)));
    assert_eq!(action.moved_micros, 300_000);
    assert_eq!(action.source_demand_micros, 600_000);
    // The source falls to 30% and the target rises to 40%: the peak drops
    // from 60% while both nodes keep their follower apply work.
    assert_eq!(action.predicted_peak_basis_points, 4_000);
}

#[test]
fn fleet_load_lagging_target() {
    let balancer = warmed(3);
    let view = view("Counter:hot");
    let now = end(2);
    let mut samples = voter_samples(now);
    samples[1].matched = LogIndex::new(49);
    samples[2].applied = LogIndex::new(49);
    let candidate = LoadCandidate {
        view: &view,
        samples: &samples,
        leader_micros: 300_000,
    };
    assert_eq!(
        balancer.plan(&[candidate], now),
        Ok(LoadDecision::Hold(HoldReason::NoEligibleLeaderTarget))
    );
    samples[2].applied = view.committed;
    let candidate = LoadCandidate {
        view: &view,
        samples: &samples,
        leader_micros: 300_000,
    };
    let Ok(LoadDecision::Transfer(action)) = balancer.plan(&[candidate], now) else {
        panic!("the published voter should be eligible");
    };
    assert_eq!(action.transfer.target, member(3));
}

#[test]
fn fleet_load_partial_sample() {
    let view = view("Counter:hot");
    let mut balancer = warmed(3);

    // A missing node is unknown load, not idle load.
    let mut missing = window(3, skewed());
    missing.nodes.pop();
    assert_eq!(
        balancer.observe(missing, end(3)),
        Ok(WindowStatus::Incomplete)
    );
    assert_eq!(
        decide(&balancer, &view, 300_000, end(3)),
        LoadDecision::Hold(HoldReason::IncompleteSample)
    );

    // So is a history the inventory requires but the node did not observe.
    let mut nodes = skewed();
    nodes[2].histories_observed = 0;
    assert_eq!(
        balancer.observe(window(4, nodes), end(4)),
        Ok(WindowStatus::Incomplete)
    );

    // A fresh streak needs every trigger window again.
    feed(&mut balancer, 5, skewed());
    feed(&mut balancer, 6, skewed());
    assert_eq!(
        decide(&balancer, &view, 300_000, end(6)),
        LoadDecision::Hold(HoldReason::IncompleteSample)
    );
    feed(&mut balancer, 7, skewed());
    assert!(matches!(
        decide(&balancer, &view, 300_000, end(7)),
        LoadDecision::Transfer(_)
    ));

    // An expired window cannot justify a move.
    let late = end(7) + LoadPolicy::initial(1_000).max_window_age_ms + 1;
    assert_eq!(
        decide(&balancer, &view, 300_000, late),
        LoadDecision::Hold(HoldReason::IncompleteSample)
    );

    // A window observed after its age limit is incomplete.
    assert_eq!(
        balancer.observe(window(8, skewed()), end(8) + 10_001),
        Ok(WindowStatus::Incomplete)
    );

    // A changed process profile restarts the streak.
    let mut balancer = warmed(2);
    let mut upgraded = skewed();
    upgraded[1].profile_revision = 2;
    feed(&mut balancer, 2, upgraded);
    assert_eq!(
        decide(&balancer, &view, 300_000, end(2)),
        LoadDecision::Hold(HoldReason::IncompleteSample)
    );
}

#[test]
fn fleet_load_attempt_budget() {
    let mut balancer = warmed(3);
    let view = view("Counter:hot");
    let now = end(2);
    let LoadDecision::Transfer(action) = decide(&balancer, &view, 300_000, now) else {
        panic!("a sustained hot leader should move");
    };
    balancer.record_attempt(&action, now).unwrap();
    assert_eq!(
        balancer.record_attempt(&action, now),
        Err(LoadError::ActionPending)
    );
    assert_eq!(
        decide(&balancer, &view, 300_000, now),
        LoadDecision::Hold(HoldReason::AwaitingSettlement)
    );
    assert_eq!(
        balancer.settle(&scope("Counter:other"), TransferOutcome::Failed, now),
        Err(LoadError::UnknownAction)
    );
    balancer
        .settle(&view.scope, TransferOutcome::Failed, now)
        .unwrap();

    // The failed attempt consumed the source's interval, so retries inside it
    // cannot turn into a transfer storm toward any target.
    for retry in 0..5 {
        assert_eq!(
            decide(&balancer, &view, 300_000, now + retry * 1_000),
            LoadDecision::Hold(HoldReason::MoveBudgetExhausted)
        );
    }
    assert!(matches!(
        decide(&balancer, &view, 300_000, now + 5_000),
        LoadDecision::Transfer(_)
    ));

    // The group's own cooldown also counts failed attempts.
    let mut cooling = self::view("Counter:hot");
    cooling.last_transfer_ms = now;
    assert_eq!(
        decide(&balancer, &cooling, 300_000, now + 5_000),
        LoadDecision::Hold(HoldReason::CoolingDown)
    );
}

#[test]
fn fleet_load_telemetry_bounds() {
    let mut invalid = LoadPolicy::initial(1_000);
    invalid.trigger_windows = MAX_STREAK + 1;
    assert_eq!(invalid.validate(), Err(LoadError::InvalidPolicy));

    let mut balancer = warmed(0);
    let crowded = (1..=65).map(|id| load(id, 0, 0)).collect();
    assert_eq!(
        balancer.observe(window(0, crowded), end(0)),
        Err(LoadError::InvalidWindow)
    );
    let mut oversized = skewed();
    oversized[0].follower_micros = MAX_WORK_MICROS + 1;
    assert_eq!(
        balancer.observe(window(0, oversized), end(0)),
        Err(LoadError::InvalidWindow)
    );
    let mut duplicate = skewed();
    duplicate[2].node = node(1);
    assert_eq!(
        balancer.observe(window(0, duplicate), end(0)),
        Err(LoadError::InvalidWindow)
    );
    // A node without requests must report Idle, never a zero latency.
    let mut silent = skewed();
    silent[1].traffic = Traffic::Measured {
        requests: 0,
        rejected: 0,
        p99_micros: 0,
    };
    assert_eq!(
        balancer.observe(window(0, silent), end(0)),
        Err(LoadError::InvalidWindow)
    );
    feed(&mut balancer, 0, skewed());
    // Windows cannot overlap or run backwards.
    assert_eq!(
        balancer.observe(window(0, skewed()), end(1)),
        Err(LoadError::InvalidWindow)
    );

    let view = view("Counter:hot");
    let samples = voter_samples(end(0));
    let candidates: Vec<_> = (0..=MAX_CANDIDATES)
        .map(|_| LoadCandidate {
            view: &view,
            samples: &samples,
            leader_micros: 0,
        })
        .collect();
    assert_eq!(
        balancer.plan(&candidates, end(0)),
        Err(LoadError::InvalidCandidate)
    );

    // A group cannot claim more leader work than its node reported.
    let balancer = warmed(3);
    let samples = voter_samples(end(2));
    let candidate = LoadCandidate {
        view: &view,
        samples: &samples,
        leader_micros: 500_001,
    };
    assert_eq!(
        balancer.plan(&[candidate], end(2)),
        Err(LoadError::InvalidCandidate)
    );
}

#[test]
fn fleet_load_follower_cost() {
    // Node 1 is hot mostly from follower apply, which a transfer cannot move.
    let follower_heavy = |leader: u64| {
        vec![
            load(1, 550_000, leader),
            load(2, 100_000, 0),
            load(3, 100_000, 0),
        ]
    };
    let mut balancer = LoadBalancer::new(LoadPolicy::initial(1_000)).unwrap();
    for index in 0..3 {
        feed(&mut balancer, index, follower_heavy(50_000));
    }
    let view = view("Counter:apply");
    let now = end(2);
    let LoadDecision::Transfer(action) = decide(&balancer, &view, 50_000, now) else {
        panic!("the incremental leader work should still move");
    };
    // Only incremental leader work moves: the source keeps 55%.
    assert_eq!(action.predicted_peak_basis_points, 5_500);
    balancer.record_attempt(&action, now).unwrap();
    let settled = now + 1_000;
    balancer
        .settle(&view.scope, TransferOutcome::Transferred, settled)
        .unwrap();

    // A window that began before settlement includes transfer-time effects.
    feed(&mut balancer, 3, follower_heavy(50_000));
    assert_eq!(balancer.last_observed(), None);
    assert_eq!(
        decide(&balancer, &view, 50_000, end(3)),
        LoadDecision::Hold(HoldReason::AwaitingObservation)
    );

    // The first window wholly after settlement shows a fifth of the relief.
    feed(&mut balancer, 4, follower_heavy(40_000));
    let observed = balancer.last_observed().unwrap();
    assert_eq!(observed.observed_micros, 10_000);
    assert!(!observed.supported);

    // The unsupported group is suppressed; other groups remain candidates.
    assert_eq!(
        decide(&balancer, &view, 40_000, end(4)),
        LoadDecision::Hold(HoldReason::CoolingDown)
    );
    let other = self::view("Counter:other");
    assert!(matches!(
        decide(&balancer, &other, 40_000, end(4)),
        LoadDecision::Transfer(_)
    ));
}

#[test]
fn fleet_load_rejected_traffic_is_not_relief() {
    for (rejected, supported) in [(0, true), (10, false)] {
        let mut balancer = warmed(3);
        let view = view("Counter:hot");
        let now = end(2);
        let LoadDecision::Transfer(action) = decide(&balancer, &view, 300_000, now) else {
            panic!("a sustained hot leader should move");
        };
        balancer.record_attempt(&action, now).unwrap();
        balancer
            .settle(&view.scope, TransferOutcome::Transferred, now)
            .unwrap();
        let mut after = vec![
            load(1, 100_000, 200_000),
            load(2, 100_000, 300_000),
            load(3, 100_000, 0),
        ];
        after[0].traffic = Traffic::Measured {
            requests: 100,
            rejected,
            p99_micros: 500,
        };
        feed(&mut balancer, 3, after);
        let observed = balancer.last_observed().unwrap();
        assert_eq!(observed.observed_micros, 300_000);
        assert_eq!(observed.supported, supported);
    }
}

#[test]
fn fleet_load_hysteresis_recovery() {
    let view = view("Counter:hot");
    let mut balancer = warmed(3);
    let paused = |healthy| Gate::Paused { healthy };

    feed(&mut balancer, 3, with_traffic(measured(1_500)));
    assert_eq!(balancer.gate(), paused(0));
    assert_eq!(
        decide(&balancer, &view, 300_000, end(3)),
        LoadDecision::Hold(HoldReason::Paused)
    );

    // Idle windows carry no latency evidence and cannot resume movement.
    feed(&mut balancer, 4, with_traffic(Traffic::Idle));
    feed(&mut balancer, 5, with_traffic(Traffic::Idle));
    assert_eq!(balancer.gate(), paused(0));

    // Below the ceiling but above the 80% watermark is not healthy.
    feed(&mut balancer, 6, with_traffic(measured(900)));
    assert_eq!(balancer.gate(), paused(0));

    feed(&mut balancer, 7, with_traffic(measured(500)));
    feed(&mut balancer, 8, with_traffic(measured(500)));
    assert_eq!(balancer.gate(), paused(2));

    // Throttling restarts the count.
    let mut throttled = with_traffic(measured(500));
    throttled[2].throttled = true;
    feed(&mut balancer, 9, throttled);
    assert_eq!(balancer.gate(), paused(0));

    for index in 10..12 {
        feed(&mut balancer, index, with_traffic(measured(500)));
    }
    assert_eq!(balancer.gate(), paused(2));
    feed(&mut balancer, 12, with_traffic(measured(500)));
    assert_eq!(balancer.gate(), Gate::Running);
    assert!(matches!(
        decide(&balancer, &view, 300_000, end(12)),
        LoadDecision::Transfer(_)
    ));
}

#[test]
fn fleet_load_growing_archive_backlog_pauses() {
    let mut balancer = warmed(1);
    for index in 1..4 {
        let mut nodes = skewed();
        nodes[0].archive_backlog = index * 10;
        feed(&mut balancer, index, nodes);
        let expected = if index < 3 {
            Gate::Running
        } else {
            Gate::Paused { healthy: 0 }
        };
        assert_eq!(balancer.gate(), expected);
    }
}

#[test]
fn fleet_load_requires_sustained_gap_improvement_and_margin() {
    let view = view("Counter:hot");
    let balanced = || {
        vec![
            load(1, 100_000, 100_000),
            load(2, 200_000, 0),
            load(3, 200_000, 0),
        ]
    };

    // Balanced nodes never trigger optional movement.
    let mut even = LoadBalancer::new(LoadPolicy::initial(1_000)).unwrap();
    for index in 0..3 {
        feed(&mut even, index, balanced());
    }
    assert_eq!(
        decide(&even, &view, 100_000, end(2)),
        LoadDecision::Hold(HoldReason::Untriggered)
    );

    // A gap in only the latest windows is not sustained.
    let mut recent = LoadBalancer::new(LoadPolicy::initial(1_000)).unwrap();
    feed(&mut recent, 0, balanced());
    feed(&mut recent, 1, skewed());
    feed(&mut recent, 2, skewed());
    assert_eq!(
        decide(&recent, &view, 300_000, end(2)),
        LoadDecision::Hold(HoldReason::Untriggered)
    );

    let balancer = warmed(3);
    // Moving all leader work only swaps the hot node: P and E are unchanged.
    assert_eq!(
        decide(&balancer, &view, 500_000, end(2)),
        LoadDecision::Hold(HoldReason::NoImprovement)
    );
    // Relief inside the measurement margin is not worth a transfer.
    assert_eq!(
        decide(&balancer, &view, 50, end(2)),
        LoadDecision::Hold(HoldReason::BelowUncertaintyMargin)
    );
}
