// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use cellule_logic::log_tier::{FollowerPolicy, LeaderView};
use std::collections::BTreeMap;

#[test]
fn width_validation_rejects_impossible_policies() {
    for minimum in [0, 1, 2, 3, usize::MAX] {
        for target in [0, 1, 2, 3, usize::MAX] {
            assert_eq!(
                FollowerPolicy::new(minimum, target).is_some(),
                matches!((minimum, target), (1, 1) | (1, 2) | (2, 2))
            );
        }
    }
    assert_eq!(FollowerPolicy::new(1, 2), Some(FollowerPolicy::ORDINARY));
}

#[test]
fn each_legal_width_requires_all_installed_members_and_current_activation() {
    for (minimum, target) in [(1, 1), (1, 2), (2, 2)] {
        let policy = FollowerPolicy::new(minimum, target).unwrap();
        for width in 0..=3 {
            let view = LeaderView {
                epoch: 9,
                ensemble: (0..width).map(|n| format!("peer-{n}")).collect(),
            };
            let mut ends: BTreeMap<_, _> =
                view.ensemble.iter().map(|id| (id.clone(), 11)).collect();
            for marker in [None, Some(8), Some(9), Some(10)] {
                assert_eq!(
                    policy.allows_credit(&view, &ends, 11, marker),
                    (minimum..=target).contains(&width) && marker == Some(9)
                );
            }
            // A spare, an early reply and a short response cannot stand
            // in for the slow member of the installed set.
            ends.insert("spare".into(), 12);
            for id in &view.ensemble {
                ends.remove(id);
                assert!(!policy.allows_credit(&view, &ends, 11, Some(9)));
                ends.insert(id.clone(), 10);
                assert!(!policy.allows_credit(&view, &ends, 11, Some(9)));
                ends.insert(id.clone(), 11);
            }
        }
    }
}
