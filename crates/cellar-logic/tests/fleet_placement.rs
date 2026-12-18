// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use cellar_logic::{
    fleet_placement::{select, Candidate},
    log_tier::FollowerPolicy,
};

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
    use cellar_logic::fleet_placement::{ranked, Balance};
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
    use cellar_logic::fleet_admission::*;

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
    use cellar_logic::fleet_admission::{advance, Block, Step::*};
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
