// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use cellule_logic::raft_fleet::scale_in::{next, Departure::*, Step::*};

#[test]
fn exhaustive_retirement_frontiers() {
    assert_eq!(next(true, &[]), None);
    for size in 1..=8 {
        // Enumerate every mixture of phases, including out-of-order and
        // conflicting partial work. Compare against the linear protocol trace.
        for bits in 0..4_usize.pow(size) {
            let state: Vec<_> = (0..size)
                .map(|i| [Active, Draining, Finalizing, Removed][(bits >> (2 * i)) & 3])
                .collect();
            assert_eq!(next(false, &state), (bits == 0).then_some(WaitForPlacement));
            let mut trace = vec![Active; size as usize];
            let mut expected = None;
            for i in 0..trace.len() {
                for (step, after) in [
                    (Exclude(i), Draining),
                    (Verify(i), Finalizing),
                    (ReconcileStop(i), Removed),
                ] {
                    if trace == state {
                        expected = Some(step);
                    }
                    trace[i] = after;
                }
            }
            if trace == state {
                expected = Some(AllRemoved);
            }
            assert_eq!(next(true, &state), expected, "{state:?}");
        }
    }
}

#[test]
fn lost_responses_and_restarts_never_skip_a_child() {
    for n in 1..=60 {
        let mut cut = vec![Active; n];
        for i in 0..n {
            for (step, after) in [
                (Exclude(i), Draining),
                (Verify(i), Finalizing),
                (ReconcileStop(i), Removed),
            ] {
                // Timeout before commit, including repeated proof walks.
                for _ in 0..3 {
                    assert_eq!(next(true, &cut), Some(step));
                }
                // Commit then lose the reply. Rebuild only from the next cut.
                cut[i] = after;
            }
        }
        assert_eq!(next(true, &cut), Some(AllRemoved));
    }
}
