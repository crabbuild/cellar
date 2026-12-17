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
