// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;

fn plan(policy: CellQueryRouting) -> Ranking {
    Ranking {
        policy,
        recent_commits: false,
        now: 1_000_000,
        leader: Some(MemberId::new(1).unwrap()),
        local: Some(MemberId::new(2).unwrap()),
        local_load: None,
        zone: 42,
    }
}

fn peer(latency_us: u64) -> Peer {
    Peer {
        latency_us,
        last_us: 900_000,
        ..Default::default()
    }
}

#[test]
fn routing_scores_distinguish_latency_load_and_role() {
    let leader = MemberId::new(1).unwrap();
    let follower = MemberId::new(2).unwrap();
    let mut quick = peer(200);
    quick.pending = 2;
    let slow = peer(1000);
    let mut ranking = plan(CellQueryRouting::NearestReplica);
    assert!(quick.score(&ranking, leader) < slow.score(&ranking, follower));
    ranking.policy = CellQueryRouting::LeastLoaded;
    assert!(quick.score(&ranking, leader) > slow.score(&ranking, follower));
    quick.pending = 0;
    quick.load = Some((
        ranking.now,
        ReadLoad {
            sql: 128,
            ..Default::default()
        },
    ));
    assert!(quick.score(&ranking, leader) > slow.score(&ranking, follower));
    ranking.now += LOAD_US;
    assert!(quick.score(&ranking, leader) < slow.score(&ranking, follower));
    ranking.policy = CellQueryRouting::FollowerPreferred;
    assert!(quick.score(&ranking, leader) > slow.score(&ranking, follower));
    let mut refused = slow;
    refused.retry_us = ranking.now + 1;
    assert!(quick.score(&ranking, leader) < refused.score(&ranking, follower));
}

#[test]
fn adaptive_scores_expire_and_account_for_locality_lag_and_writes() {
    let mut ranking = plan(CellQueryRouting::Adaptive);
    let replica = MemberId::new(3).unwrap();
    let p = peer(500);
    let idle = p.score(&ranking, replica);
    assert!(p.score(&ranking, ranking.local.unwrap()) < idle);
    let mut remote = peer(500);
    let mut load = ReadLoad {
        zone: 42,
        ..Default::default()
    };
    remote.load = Some((ranking.now, load));
    assert!(remote.score(&ranking, replica) < idle);
    load.apply_lag = 4;
    remote.load = Some((ranking.now, load));
    assert!(remote.score(&ranking, replica) > idle);
    load.apply_lag = 0;
    load.writes = 2;
    remote.load = Some((ranking.now, load));
    let leader = ranking.leader.unwrap();
    assert!(remote.score(&ranking, leader) > p.score(&ranking, leader));
    ranking.now += LOAD_US;
    assert_eq!(remote.score(&ranking, leader), p.score(&ranking, leader));
    assert_eq!(remote.latency(ranking.now + ESTIMATE_US), 0);
}

#[test]
fn only_advancing_commits_temporarily_prefer_a_responsive_leader() {
    let mut progress = Progress::default();
    progress.observe(10, 1);
    assert_eq!(progress.until_us, 0);
    progress.observe(11, 10);
    progress.observe(10, 500);
    progress.observe(11, 800);
    assert_eq!(progress.until_us, 1_000_010);

    let mut ranking = plan(CellQueryRouting::Adaptive);
    ranking.recent_commits = ranking.now < progress.until_us;
    let leader = ranking.leader.unwrap();
    let follower = ranking.local.unwrap();
    let mut primary = peer(500);
    let other = peer(500);
    assert!(primary.score(&ranking, leader) < other.score(&ranking, follower));
    primary.load = Some((
        ranking.now,
        ReadLoad {
            sql: 128,
            ..Default::default()
        },
    ));
    assert!(primary.score(&ranking, leader) > other.score(&ranking, follower));
    primary.load = None;
    primary.retry_us = ranking.now + 1;
    assert!(primary.score(&ranking, leader) > other.score(&ranking, follower));
    ranking.now = progress.until_us;
    ranking.recent_commits = ranking.now < progress.until_us;
    assert!(primary.score(&ranking, leader) > other.score(&ranking, follower));
}

#[test]
fn burst_leader_hedge_does_not_duplicate_quiet_period_timing() {
    assert_eq!(hedge_delay(4_000, false), 16);
    assert_eq!(hedge_delay(4_000, true), 250);
    assert_eq!(hedge_delay(0, true), 250);
    assert_eq!(hedge_delay(80_000, true), 320);
}
