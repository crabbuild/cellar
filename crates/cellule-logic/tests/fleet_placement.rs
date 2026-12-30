// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use cellule_logic::{
    fleet_placement::{select, spread, Candidate, Follower},
    log_evict::{EvictionPolicy, FollowerHealth, Search},
    log_tier::FollowerPolicy,
};
use std::collections::{BTreeMap, BTreeSet};

fn peer(name: &str) -> Candidate<'_> {
    Candidate {
        name,
        host: name,
        region: "east",
        zone: name,
        disk: name,
        retained: false,
    }
}

#[test]
fn same_width_replacement_and_ambiguous_identity() {
    let policy = FollowerPolicy::new(2, 2).unwrap();
    let owner = peer("owner");
    let a = Candidate {
        retained: true,
        ..peer("a")
    };
    let b = Candidate {
        retained: true,
        zone: "a",
        ..peer("b")
    };
    assert_eq!(select(owner, &[b, a, peer("c")], policy, true), ["a", "c"]);
    assert_eq!(select(owner, &[a, peer("c"), b], policy, false), ["a", "b"]);
    for invalid in [
        Candidate { disk: "a", ..b },
        Candidate { host: "a", ..b },
        Candidate { host: "owner", ..b },
        Candidate { name: "owner", ..b },
    ] {
        assert!(select(owner, &[a, invalid], policy, false).is_empty());
    }
    assert!(select(owner, &[a; 256], policy, false).is_empty());
}

#[test]
fn search_skips_an_incompatible_first_choice() {
    let p = FollowerPolicy::new(2, 2).unwrap();
    let b = Candidate {
        host: "a",
        ..peer("b")
    };
    let c = Candidate {
        zone: "a",
        ..peer("c")
    };
    assert_eq!(select(peer("o"), &[peer("a"), c, b], p, true), ["b", "c"]);
}

#[test]
fn receiver_pressure_never_bypasses_domains_and_moves_require_fresh_benefit() {
    use cellule_logic::fleet_placement::{ranked, Balance};
    let p = FollowerPolicy::new(2, 2).unwrap();
    let peers = [
        Candidate {
            retained: true,
            ..peer("a")
        },
        Candidate {
            retained: true,
            ..peer("b")
        },
        peer("c"),
        Candidate {
            host: "o",
            ..peer("d")
        },
    ];
    let mut samples = std::collections::BTreeMap::from([
        ("a", [9800, 0, 0, 2]),
        ("b", [4200, 0, 0, 1]),
        ("c", [1000, 0, 0, 0]),
        ("d", [0; 4]),
    ]);
    let choice = ranked(peer("o"), &peers, p, true, &samples);
    assert_eq!(choice, ["b", "c"]);
    samples.remove("c");
    assert_eq!(ranked(peer("o"), &peers, p, true, &samples), ["a", "b"]);
    let mut state = Balance::default();
    for t in 1..30 {
        assert!(!state.consider(t, (t, t), &choice, [5000, 0, 0, 1], [4500 + t % 2, 0, 0, 0]));
    }
    for t in [31, 31, 32, 33, 10031] {
        assert_eq!(
            state.consider(t, (t, t), &choice, [5000, 0, 15000, 1], [5000, 0, 1000, 0]),
            t == 10031
        );
    }
    let mut overlapping = Balance::default();
    for t in 1..=15 {
        assert!(!overlapping.consider(t * 1000, (t, 20), &choice, [9000; 4], [0; 4]));
    }
    assert!(!overlapping.consider(16000, (21, 30), &choice, [9000; 4], [0; 4]));
    assert!(overlapping.consider(17000, (31, 36), &choice, [9000; 4], [0; 4]));
    state.installed(10031);
    for t in 10032..10100 {
        assert!(!state.consider(t, (t, t), &choice, [8000; 4], [0; 4]));
    }
    assert_eq!(state.observe(10100, true), (0, 0));
    state.installed(70100);
    assert_eq!(state.observe(70100, false), (1, 60000));
}

#[test]
fn freeze_serializes_partial_recruits_renewals_and_lost_replies() {
    use cellule_logic::fleet_admission::*;

    // Two owners racing a freeze on their shared second target. Their first
    // target is held throughout. A crash drops any subset of completions.
    #[derive(Clone, Copy, Default, Ord, PartialOrd, Eq, PartialEq)]
    struct State {
        frozen: bool,
        crashed: [bool; 2],
        held: [bool; 2],
        renewed: [bool; 2],
        landed: [bool; 2],
        sealed: [bool; 2],
    }
    let mut queue = vec![State::default()];
    let mut seen = std::collections::BTreeSet::new();
    while let Some(s) = queue.pop() {
        if !seen.insert(s) {
            continue;
        }
        queue.push(State { frozen: true, ..s });
        for i in 0..2 {
            if s.landed[i] && !s.sealed[i] {
                assert!(s.held[i]);
            }
            let mut next = s;
            let grant = reserve(
                s.frozen,
                s.held[i].then_some(true),
                s.held.iter().filter(|v| **v).count(),
            );
            next.crashed[i] = true;
            queue.push(next);
            let mut next = s;
            if grant == Grant::Insert && !s.crashed[i] {
                assert!(!s.frozen);
                next.held[i] = true;
                queue.push(next);
            }
            let mut next = s;
            next.renewed[i] = true;
            queue.push(next);
            if s.held[i] && publication(!s.renewed[i], s.landed[i]) == Publication::Publish {
                next.landed[i] = true;
                queue.push(next);
            }
            if s.landed[i] {
                next.sealed[i] = true;
                queue.push(next);
            }
            let evidence = if s.sealed[i] {
                Evidence::Sealed
            } else if s.landed[i] {
                Evidence::Bound
            } else if s.renewed[i] {
                Evidence::Cancelled
            } else {
                Evidence::Predecessor
            };
            if release(evidence) {
                let mut next = s;
                next.held[i] = false;
                queue.push(next);
            }
        }
    }
    assert_eq!(seen.len(), 392);
    assert!(!release(Evidence::Unknown));
    assert_eq!(reserve(false, None, MAX_INCOMING), Grant::Refuse);
    assert_eq!(reserve(true, Some(true), MAX_INCOMING), Grant::Replay);
    assert_eq!(reserve(false, Some(false), 0), Grant::Refuse);
}

#[test]
fn retirement_rechecks_each_dependency_through_terminal_cas() {
    use cellule_logic::fleet_admission::{advance, Block, Step::*};
    assert_eq!(advance(Frozen, 1, false, false, false), Ok(Evacuating));
    for step in [Evacuating, Drained, Excluded] {
        assert_eq!(advance(step, 1, true, true, true), Err(Block::Incoming));
        assert_eq!(advance(step, 0, false, true, true), Err(Block::Handoff));
        assert_eq!(advance(step, 0, true, false, true), Err(Block::OpenLog));
    }
    assert_eq!(advance(Evacuating, 0, true, true, false), Ok(Drained));
    assert_eq!(
        advance(Drained, 0, true, true, false),
        Err(Block::Exclusion)
    );
    assert_eq!(advance(Drained, 0, true, true, true), Ok(Excluded));
    assert_eq!(
        advance(Excluded, 0, true, true, false),
        Err(Block::Exclusion)
    );
    assert_eq!(advance(Excluded, 0, true, true, true), Ok(Removable));
}

/// A fleet in which each owner knows what the others published.
#[derive(Default)]
struct Fleet {
    followers: BTreeMap<String, Vec<String>>,
}

impl Fleet {
    fn owners(&self, node: &str, except: &str) -> usize {
        self.followers
            .iter()
            .filter(|(owner, followers)| *owner != except && followers.iter().any(|f| f == node))
            .count()
    }

    /// All `choosing` nodes decide from the same published state.
    fn choose(&mut self, choosing: &[String]) {
        let chosen = choosing
            .iter()
            .map(|owner| {
                let nodes = self
                    .followers
                    .keys()
                    .filter(|name| *name != owner)
                    .map(|name| Follower {
                        name,
                        doubtful: false,
                        owners: self.owners(name, owner),
                    })
                    .collect();
                let followers = spread(owner, nodes, 2).into_iter().map(str::to_owned);
                (owner.clone(), followers.collect())
            })
            .collect::<Vec<(_, Vec<_>)>>();
        self.followers.extend(chosen);
    }

    fn join(&mut self, names: &[String]) {
        for name in names {
            self.followers.insert(name.clone(), Vec::new());
        }
        self.choose(names);
    }

    /// Nodes stop at once, and every owner that lost one repairs at once.
    fn stop(&mut self, names: &[String]) {
        for name in names {
            self.followers.remove(name);
        }
        let short = self
            .followers
            .iter()
            .filter(|(_, followers)| followers.iter().any(|f| names.contains(f)))
            .map(|(owner, _)| owner.clone())
            .collect::<Vec<_>>();
        self.choose(&short);
    }

    /// The most owners that stream to one node.
    fn busiest(&self) -> usize {
        self.followers
            .keys()
            .map(|node| self.owners(node, ""))
            .max()
            .unwrap_or(0)
    }
}

fn names(count: usize) -> Vec<String> {
    (0..count).map(|index| format!("node-{index}")).collect()
}

#[test]
fn nodes_that_start_together_follow_two_owners_each() {
    for count in [3, 4, 10, 100] {
        let mut fleet = Fleet::default();
        fleet.join(&names(count));
        assert!(fleet
            .followers
            .iter()
            .all(|(owner, followers)| followers.len() == 2 && fleet.owners(owner, "") == 2));
    }
}

#[test]
fn no_node_follows_a_large_part_of_the_fleet() {
    let names = names(100);
    let mut fleet = Fleet::default();
    for name in &names {
        fleet.join(std::slice::from_ref(name));
        // The first two nodes had fewer than two others to choose from.
        let short = fleet
            .followers
            .iter()
            .filter(|(_, followers)| followers.len() < 2)
            .map(|(owner, _)| owner.clone())
            .collect::<Vec<_>>();
        fleet.choose(&short);
    }
    assert!(fleet.busiest() <= 4, "{}", fleet.busiest());
    // A rolling restart, one node at a time.
    for name in &names {
        fleet.stop(std::slice::from_ref(name));
        fleet.join(std::slice::from_ref(name));
    }
    assert!(fleet.busiest() <= 4, "{}", fleet.busiest());
    // Every third node stops at the same moment, as when a zone is lost.
    fleet.stop(&names.iter().step_by(3).cloned().collect::<Vec<_>>());
    assert!(fleet.busiest() <= 5, "{}", fleet.busiest());
}

#[test]
fn repairs_do_not_flock_to_nodes_that_just_died() {
    let names = names(100);
    let mut fleet = Fleet::default();
    fleet.join(&names);
    // The leases of these still look live, while their owners leave them.
    let (dead, alive) = names.split_at(5);
    let (mut repairs, mut failed) = (0, 0);
    for owner in alive {
        let lost = fleet.followers[owner].clone();
        if !lost.iter().any(|follower| dead.contains(follower)) {
            continue;
        }
        let nodes = fleet
            .followers
            .keys()
            .filter(|name| *name != owner)
            .map(|name| Follower {
                name,
                doubtful: lost.contains(name) && dead.contains(name),
                owners: fleet.owners(name, owner),
            })
            .collect();
        let chosen = spread(owner, nodes, 2);
        repairs += 1;
        failed += usize::from(chosen.iter().any(|name| dead.iter().any(|d| d == name)));
        let chosen = chosen.into_iter().map(str::to_owned).collect();
        fleet.followers.insert(owner.clone(), chosen);
    }
    assert!(
        repairs >= 5 && failed * 3 <= repairs,
        "{failed} of {repairs}"
    );
}

#[test]
fn a_follower_that_failed_is_the_last_choice_but_still_one() {
    let policy = EvictionPolicy::default();
    let mut health = FollowerHealth::default();
    health.append_failed(&policy, "a", 0, 1_000);
    health.evicted(&policy, "b", 1_000);
    let choose = |names: &[&'static str], now_ms| {
        let nodes = names.iter().map(|name| Follower {
            name,
            doubtful: health.doubtful(name, now_ms),
            // Busy nodes, so that only the doubt can put them first.
            owners: if ["a", "b"].contains(name) { 0 } else { 9 },
        });
        let mut chosen = spread("owner", nodes.collect(), 2);
        chosen.sort_unstable();
        chosen
    };
    assert_eq!(choose(&["a", "b", "c", "d"], 2_000), ["c", "d"]);
    assert_eq!(choose(&["a", "b"], 2_000), ["a", "b"]);
    assert_eq!(choose(&["a"], 2_000), ["a"]);
    // The doubt ends by itself, and a new ensemble does not end it.
    health.reset(1);
    assert!(health.doubtful("a", 1_000 + policy.quarantine_ms - 1));
    assert!(!health.doubtful("a", 1_000 + policy.quarantine_ms));
    assert!(!health.quarantined("a", 2_000));
}

/// An owner whose followers "a" and "b" serve until `cut` is out of reach. It
/// writes all the time. It looks for followers when an ensemble ends and when
/// one may return. Returns how often an opening took a follower that failed at
/// once, and for how long there was no ensemble.
fn followers_out_of_reach(cut: &[&str], healed_ms: u64, end_ms: u64) -> (u32, u64, Vec<String>) {
    let policy = EvictionPolicy::default();
    let mut health = FollowerHealth::default();
    let mut members: BTreeSet<&str> = ["a", "b"].into();
    let (mut doomed, mut without_ms, mut epoch) = (0, 0, 0);
    let mut look_at = Some(0);
    for now_ms in (0..end_ms).step_by(100) {
        let reached = |name: &str| now_ms >= healed_ms || !cut.contains(&name);
        if look_at.is_some_and(|at| at <= now_ms) {
            let may_take = health.recruits(["a", "b"], |nodes| nodes.len(), now_ms);
            if may_take.len() > members.len() {
                members = may_take;
                epoch += 1;
                health.reset(epoch);
                doomed += u32::from(members.iter().any(|name| !reached(name)));
            }
            look_at = health.next_return(now_ms);
        }
        without_ms += if members.is_empty() { 100 } else { 0 };
        let failed: Vec<_> = members.iter().filter(|name| !reached(name)).collect();
        for name in members.iter().filter(|name| reached(name)) {
            health.append_confirmed(name, epoch);
        }
        // Several appends were on their way.
        for name in failed.iter().chain(&failed) {
            health.append_failed(&policy, name, epoch, now_ms);
        }
        if !failed.is_empty() {
            members.clear();
            look_at = Some(now_ms);
        }
    }
    let members = members.into_iter().map(str::to_owned).collect();
    (doomed, without_ms, members)
}

#[test]
fn a_follower_out_of_reach_does_not_cost_the_others() {
    // It never comes back. Each try waits twice as long as the one before, so
    // the fifth comes after 62 s. Then there is one per minute.
    let (doomed, without_ms, members) = followers_out_of_reach(&["b"], u64::MAX, 600_000);
    assert_eq!(doomed, 5 + 8);
    assert!(without_ms <= 100 * u64::from(doomed + 1), "{without_ms}");
    assert_eq!(members, ["a"]);
    // It comes back within a minute.
    for healed_ms in [1_000, 5_000, 20_000, 60_000, 300_000] {
        let back_ms = healed_ms + healed_ms.clamp(2_000, 60_000) + 1_000;
        let (_, _, members) = followers_out_of_reach(&["b"], healed_ms, back_ms);
        assert_eq!(members, ["a", "b"], "healed at {healed_ms}");
    }
}

#[test]
fn an_owner_that_lost_all_followers_keeps_trying() {
    let (doomed, _, _) = followers_out_of_reach(&["a", "b"], u64::MAX, 600_000);
    assert!(
        (55..=65).contains(&doomed),
        "one every ten seconds: {doomed}"
    );
    for healed_ms in [100, 1_000, 5_000, 20_000, 300_000] {
        let back_ms = healed_ms + 10_100;
        let (_, _, members) = followers_out_of_reach(&["a", "b"], healed_ms, back_ms);
        assert_eq!(members, ["a", "b"], "healed at {healed_ms}");
    }
}

/// How many followers an owner gets that wants two and needs `minimum`.
fn width_of(minimum: usize) -> impl Fn(&BTreeSet<&str>) -> usize {
    move |nodes| match nodes.len() {
        len if len < minimum => 0,
        len => len.min(2),
    }
}

#[test]
fn a_follower_that_worked_until_now_returns_at_once_if_nobody_else_serves() {
    let policy = EvictionPolicy::default();
    let mut health = FollowerHealth::default();
    let may_take = |health: &FollowerHealth, names: &[&'static str], minimum, now_ms| {
        let taken = health.recruits(names.iter().copied(), width_of(minimum), now_ms);
        taken.into_iter().collect::<Vec<_>>()
    };
    // A two-node fleet whose only follower stumbles once a minute.
    for minute in 1..=20 {
        let now_ms = minute * 60_000;
        health.append_failed(&policy, "b", minute - 1, now_ms);
        assert_eq!(may_take(&health, &["b"], 1, now_ms), ["b"]);
        health.reset(minute);
        health.append_confirmed("b", minute);
    }
    let now_ms = 21 * 60_000;
    health.append_failed(&policy, "b", 20, now_ms);
    // Another one can serve, unless the policy needs both.
    assert_eq!(may_take(&health, &["a", "b"], 1, now_ms), ["a"]);
    assert_eq!(may_take(&health, &["a", "b"], 2, now_ms), ["a", "b"]);
    // The next ensemble fails for the same reason.
    health.reset(21);
    health.append_failed(&policy, "b", 21, now_ms + 500);
    assert_eq!(
        may_take(&health, &["b"], 1, now_ms + 500),
        Vec::<&str>::new()
    );
    assert_eq!(may_take(&health, &["a", "b"], 2, now_ms + 500), ["a"]);
    assert_eq!(may_take(&health, &["b"], 1, now_ms + 4_500), ["b"]);
    // A stumble of "a" does not bring back the one that keeps failing.
    health.append_failed(&policy, "a", 21, now_ms + 600);
    assert_eq!(may_take(&health, &["a", "b"], 1, now_ms + 600), ["a"]);
    // An incapable node is no choice at all.
    health.append_incapable(&policy, "a", now_ms + 700);
    assert_eq!(
        may_take(&health, &["a", "b"], 1, now_ms + 700),
        Vec::<&str>::new()
    );
}

/// What was queued for a follower that hangs goes out when its ensemble has
/// ended, and fails once the next one is open.
#[test]
fn a_late_answer_does_not_count_against_the_next_ensemble() {
    let policy = EvictionPolicy::default();
    let mut health = FollowerHealth::default();
    let only = |health: &FollowerHealth, now_ms| {
        let taken = health.recruits(["b"], |nodes| nodes.len(), now_ms);
        !taken.is_empty()
    };
    health.reset(1);
    health.append_failed(&policy, "b", 1, 1_000);
    health.reset(2);
    health.append_failed(&policy, "b", 1, 3_000);
    assert!(only(&health, 3_000), "one hang is one failure");
    health.append_failed(&policy, "b", 2, 4_000);
    assert!(!only(&health, 4_000));
    health.reset(3);
    health.append_confirmed("b", 2);
    assert!(
        !only(&health, 4_000),
        "that answer is older than the failure"
    );
    health.append_confirmed("b", 3);
    assert!(only(&health, 4_000));
}

/// An owner whose followers all hang at once may be cut off itself, but they
/// may also be gone for good.
#[test]
fn an_owner_that_hears_nobody_asks_others_more_and_more_rarely() {
    let mut health = FollowerHealth::default();
    assert_eq!(health.search(0), Search::Anyone);
    health.suspect_self(1_000);
    let mut asked = Vec::new();
    for second in 1..=60 {
        match health.search(second * 1_000) {
            Search::Anyone => panic!("nobody answered"),
            Search::Others => {
                asked.push(second);
                health.suspect_self(second * 1_000);
            }
            Search::Nobody => {}
        }
    }
    assert_eq!(asked, [3, 7, 15, 25, 35, 45, 55]);
    // The first answer ends it, whoever it is from.
    health.append_confirmed("c", 7);
    assert_eq!(health.search(60_000), Search::Anyone);
    health.suspect_self(60_000);
    assert_eq!(health.search(61_999), Search::Nobody);
    assert_eq!(health.search(62_000), Search::Others);
    health.answered();
    assert_eq!(health.search(62_000), Search::Anyone);
}

/// The policy of a protected fleet chooses by name or load, so it would name
/// the same silent nodes each time.
#[test]
fn a_search_asks_nobody_twice_before_the_others() {
    let policy = EvictionPolicy::default();
    for minimum in [1, 2] {
        let mut health = FollowerHealth::default();
        let next = |health: &FollowerHealth, now_ms| -> Vec<&str> {
            let nodes = health.recruits(["d", "e", "f", "g", "h"], width_of(minimum), now_ms);
            nodes.into_iter().take(2).collect()
        };
        health.suspect_self(0);
        let mut asked = Vec::new();
        for now_ms in (60_000..).step_by(60_000).take(5) {
            let nodes = next(&health, now_ms);
            for node in &nodes {
                health.stayed_silent(&policy, node, 0, now_ms);
            }
            asked.push(nodes.concat());
        }
        assert_eq!(asked, ["de", "fg", "dh", "ef", "dg"]);
        // An answer ends the search and with it the turns.
        health.answered();
        assert_eq!(next(&health, 360_000), ["d", "e"]);
        health.stayed_silent(&policy, "d", 0, 360_000);
        assert_eq!(next(&health, 420_000), ["d", "e"]);
    }
}

/// The latency rule can judge a slow follower again, so it is not shut out by
/// a clock. An append that hangs is a failure.
#[test]
fn a_slow_follower_does_not_rest_but_one_that_hangs_does() {
    let policy = EvictionPolicy::default();
    let evicted_ms = policy.backstop_ms;
    for (answered, left) in [(true, vec!["a", "b"]), (false, vec!["a"])] {
        let mut health = FollowerHealth::default();
        health.append_started("b", 0);
        if answered {
            health.append_completed("b", evicted_ms, evicted_ms);
        }
        health.evicted(&policy, "b", evicted_ms);
        assert!(health.doubtful("b", evicted_ms));
        let taken = health.recruits(["a", "b"], |nodes| nodes.len(), evicted_ms);
        assert_eq!(taken.into_iter().collect::<Vec<_>>(), left);
    }
}
