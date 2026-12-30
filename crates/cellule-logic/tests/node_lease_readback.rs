// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A lost response retains its original candidate; readback cannot revive a gap.
use cellule_logic::{
    log_tier::LogState, on_event, Config, Effect, Event, Failure, HaltReason, LeaseCasOutcome,
    NodeLeaseRecord, NodeLeaseSpec, OwnershipOnEvict, State, Timer,
};

fn read_op(effects: &[Effect]) -> u64 {
    effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ReadSelfNodeLease { op } => Some(*op),
            _ => None,
        })
        .expect("lease read")
}

fn write(effects: &[Effect]) -> (u64, NodeLeaseRecord) {
    effects
        .iter()
        .find_map(|effect| match effect {
            Effect::CasNodeLease { op, record, .. } => Some((*op, record.clone())),
            _ => None,
        })
        .expect("lease write")
}

fn renew(effects: &[Effect]) -> Timer {
    effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ScheduleTimer {
                timer: Timer::NodeLeaseRenew { generation },
                ..
            } => Some(Timer::NodeLeaseRenew {
                generation: *generation,
            }),
            _ => None,
        })
        .expect("renewal timer")
}

fn held_lease() -> (State, Timer, NodeLeaseRecord) {
    let mut state = State::new(
        "owner",
        Config {
            max_resident: 16,
            max_cached_routes: 16,
            max_activations: 8,
            max_evictions: 4,
            max_releases: 4,
            max_outbound_websockets: 8,
            ownership_on_evict: OwnershipOnEvict::Sticky,
            require_node_lease: true,
            peer_protocol: 1,
            operation_deadline_ms: Some(10_000),
            owner_log_recovery_backoff_ms: 50,
            owner_log_recovery_attempts: 3,
            alarm_resident_ms: 100,
            idle_evict_ms: None,
            pressure: Default::default(),
        },
    );
    let effects = on_event(
        &mut state,
        Event::StartNodeLease {
            now_ms: 10_000,
            now_mono_ms: 10_000,
            spec: NodeLeaseSpec {
                lineage: Some("fixture-lineage".into()),
                addr: "owner:8081".into(),
                peer_protocol: 1,
                generation: "generation".into(),
                resume_generation: None,
                ttl_ms: 1_000,
            },
        },
    );
    let op = read_op(&effects);
    let effects = on_event(
        &mut state,
        Event::SelfNodeLeaseRead {
            op,
            now_ms: 10_000,
            now_mono_ms: 10_000,
            result: Ok(None),
        },
    );
    let (op, mut prior) = write(&effects);
    prior.etag = "prior".into();
    let effects = on_event(
        &mut state,
        Event::NodeLeaseCasCompleted {
            op,
            now_ms: 10_000,
            now_mono_ms: 10_000,
            result: Ok(LeaseCasOutcome::Applied {
                etag: prior.etag.clone(),
            }),
            stamped_log_state: None,
        },
    );
    let timer = renew(&effects);
    on_event(&mut state, Event::LocalCellsRead { result: Ok(vec![]) });
    (state, timer, prior)
}

fn after_lost_write_and_rejected_retry(stamp: Option<LogState>) -> (State, u64, NodeLeaseRecord) {
    let (mut state, timer, prior) = held_lease();
    let effects = on_event(
        &mut state,
        Event::TimerFired {
            timer,
            now_ms: 10_333,
            now_mono_ms: 10_333,
        },
    );
    let (op, mut late) = write(&effects);
    assert_eq!(late.expires_ms, 11_333);
    late.etag = "late-original-write".into();
    let effects = on_event(
        &mut state,
        Event::NodeLeaseCasCompleted {
            op,
            now_ms: 10_667,
            now_mono_ms: 10_667,
            result: Err(Failure::Ambiguous),
            stamped_log_state: None,
        },
    );
    // The physical write is still running: this old read is not proof that
    // it cannot commit after readback and before the next conditional write.
    let op = read_op(&effects);
    on_event(
        &mut state,
        Event::SelfNodeLeaseRead {
            op,
            now_ms: 10_668,
            now_mono_ms: 10_668,
            result: Ok(Some(prior)),
        },
    );
    let effects = on_event(
        &mut state,
        Event::NudgeNodeLease {
            now_ms: 10_700,
            now_mono_ms: 10_700,
        },
    );
    let (op, next) = write(&effects);
    assert_eq!(next.expires_ms, 11_700);
    // The original write won the ETag. A new folded-log state was sampled
    // for this rejected attempt; it does not change the original candidate.
    let effects = on_event(
        &mut state,
        Event::NodeLeaseCasCompleted {
            op,
            now_ms: 10_701,
            now_mono_ms: 10_701,
            result: Ok(LeaseCasOutcome::Rejected),
            stamped_log_state: stamp,
        },
    );
    state.validate().unwrap();
    (state, read_op(&effects), late)
}

fn observed(
    state: &mut State,
    op: u64,
    record: NodeLeaseRecord,
    wall: u64,
    mono: u64,
) -> Vec<Effect> {
    on_event(
        state,
        Event::SelfNodeLeaseRead {
            op,
            now_ms: wall,
            now_mono_ms: mono,
            result: Ok(Some(record)),
        },
    )
}

fn assert_fenced(state: &State, effects: &[Effect], expected: HaltReason) {
    assert!(state.is_fenced());
    assert!(!state.node_authoritative());
    assert!(effects
        .iter()
        .any(|effect| matches!(effect, Effect::Halt { reason, .. } if *reason == expected)));
    state.validate().unwrap();
}

#[test]
fn original_ambiguous_candidate_survives_a_changed_retry_stamp() {
    let (mut state, op, late) = after_lost_write_and_rejected_retry(Some(LogState::Open));
    let effects = observed(&mut state, op, late, 10_702, 10_702);
    assert!(
        !state.is_fenced(),
        "forgot the exact original ambiguous candidate"
    );
    assert!(state.node_authoritative());
    assert!(!effects
        .iter()
        .any(|effect| matches!(effect, Effect::Halt { .. })));
    let deadline = effects.iter().find_map(|effect| match effect {
        Effect::ScheduleTimer {
            timer: Timer::NodeLeaseFence { .. },
            at_mono_ms,
        } => Some(*at_mono_ms),
        _ => None,
    });
    assert_eq!(deadline, Some(11_333));
    state.validate().unwrap();
}

#[test]
fn same_stamp_late_candidate_preserves_existing_adoption() {
    let (mut state, op, late) = after_lost_write_and_rejected_retry(None);
    let effects = observed(&mut state, op, late, 10_702, 10_702);
    assert!(!state.is_fenced());
    assert!(state.node_authoritative());
    assert!(!effects
        .iter()
        .any(|effect| matches!(effect, Effect::Halt { .. })));
    state.validate().unwrap();
}

#[test]
fn late_candidate_cannot_revive_expired_monotonic_authority() {
    let (mut state, op, late) = after_lost_write_and_rejected_retry(None);
    on_event(
        &mut state,
        Event::RequestAt {
            request: 1,
            cell: "Counter:refused-after-expiry".into(),
            now_mono_ms: 11_001,
        },
    );
    assert!(!state.node_authoritative());
    let effects = observed(&mut state, op, late, 11_001, 11_001);
    assert_fenced(&state, &effects, HaltReason::NodeLeaseExpired);
}

#[test]
fn late_candidate_cannot_cross_the_prior_published_wall_deadline() {
    let (mut state, op, late) = after_lost_write_and_rejected_retry(None);
    let effects = observed(&mut state, op, late, 11_001, 10_702);
    assert_fenced(&state, &effects, HaltReason::NodeLeaseExpired);
}

#[test]
fn recovery_stamps_and_foreign_identity_still_refuse() {
    for change in 0..7 {
        let (mut state, op, mut late) = after_lost_write_and_rejected_retry(None);
        match change {
            0 => late.log_state = Some(LogState::Recovering),
            1 => late.log_state = Some(LogState::Sealed),
            2 => late.generation = "foreign-generation".into(),
            3 => late.lineage = Some("foreign-lineage".into()),
            4 => late.node = "foreign-node".into(),
            5 => late.addr = "foreign:8081".into(),
            6 => late.peer_protocol = 2,
            _ => unreachable!(),
        }
        let effects = observed(&mut state, op, late, 10_702, 10_702);
        assert_fenced(&state, &effects, HaltReason::NodeLeaseMismatch);
    }
}

fn original_prior(late: &NodeLeaseRecord) -> NodeLeaseRecord {
    let mut prior = late.clone();
    prior.expires_ms = 11_000;
    prior.etag = "prior".into();
    prior.log_state = None;
    prior
}

#[test]
fn rejected_attempt_does_not_authorize_an_unwritten_stamp_or_expiry() {
    for change in 0..3 {
        let (mut state, op, mut late) = after_lost_write_and_rejected_retry(Some(LogState::Open));
        match change {
            0 => late.log_state = Some(LogState::Open),
            1 => late.expires_ms = 11_500,
            2 => late.expires_ms = 11_332,
            _ => unreachable!(),
        }
        let effects = observed(&mut state, op, late, 10_702, 10_702);
        assert_fenced(&state, &effects, HaltReason::NodeLeaseMismatch);
    }
}

#[test]
fn multiple_ambiguous_attempts_keep_both_ordinary_stamps_and_the_earliest_bound() {
    for stamp in [None, Some(LogState::Open)] {
        for choose_original in [false, true] {
            let (mut state, op, original) =
                after_lost_write_and_rejected_retry(Some(LogState::Open));
            let prior = original_prior(&original);
            observed(&mut state, op, prior.clone(), 10_702, 10_702);
            let effects = on_event(
                &mut state,
                Event::NudgeNodeLease {
                    now_ms: 10_750,
                    now_mono_ms: 10_750,
                },
            );
            let (op, mut later) = write(&effects);
            later.log_state = stamp;
            later.etag = "another-possible-winner".into();
            let effects = on_event(
                &mut state,
                Event::NodeLeaseCasCompleted {
                    op,
                    now_ms: 10_751,
                    now_mono_ms: 10_751,
                    result: Err(Failure::Ambiguous),
                    stamped_log_state: stamp,
                },
            );
            observed(&mut state, read_op(&effects), prior, 10_752, 10_752);
            let effects = on_event(
                &mut state,
                Event::NudgeNodeLease {
                    now_ms: 10_800,
                    now_mono_ms: 10_800,
                },
            );
            let (op, _) = write(&effects);
            let effects = on_event(
                &mut state,
                Event::NodeLeaseCasCompleted {
                    op,
                    now_ms: 10_801,
                    now_mono_ms: 10_801,
                    result: Ok(LeaseCasOutcome::Rejected),
                    stamped_log_state: Some(LogState::Open),
                },
            );
            let candidate = if choose_original { original } else { later };
            let effects = observed(&mut state, read_op(&effects), candidate, 10_802, 10_802);
            assert!(!state.is_fenced());
            assert!(state.node_authoritative());
            let deadline = if choose_original || stamp.is_none() {
                11_333
            } else {
                11_750
            };
            assert!(effects.iter().any(|effect| matches!(effect,
                Effect::ScheduleTimer { timer: Timer::NodeLeaseFence { .. }, at_mono_ms }
                if *at_mono_ms == deadline)));
            state.validate().unwrap();
        }
    }
}

#[test]
fn changed_etag_invalidates_unresolved_old_guards() {
    let (mut state, op, late) = after_lost_write_and_rejected_retry(Some(LogState::Open));
    let mut prior = original_prior(&late);
    prior.etag = "new-guard-with-same-body".into();
    observed(&mut state, op, prior, 10_702, 10_702);
    let effects = on_event(
        &mut state,
        Event::NudgeNodeLease {
            now_ms: 10_750,
            now_mono_ms: 10_750,
        },
    );
    let (op, _) = write(&effects);
    let effects = on_event(
        &mut state,
        Event::NodeLeaseCasCompleted {
            op,
            now_ms: 10_751,
            now_mono_ms: 10_751,
            result: Ok(LeaseCasOutcome::Rejected),
            stamped_log_state: Some(LogState::Open),
        },
    );
    let effects = observed(&mut state, read_op(&effects), late, 10_752, 10_752);
    assert_fenced(&state, &effects, HaltReason::NodeLeaseMismatch);
}

#[test]
fn a_stale_read_sample_cannot_reverse_observed_expiry() {
    let (mut state, op, late) = after_lost_write_and_rejected_retry(None);
    on_event(
        &mut state,
        Event::RequestAt {
            request: 1,
            cell: "Counter:refused-after-expiry".into(),
            now_mono_ms: 11_001,
        },
    );
    let effects = observed(&mut state, op, late, 10_702, 10_702);
    assert_fenced(&state, &effects, HaltReason::NodeLeaseExpired);
}

#[test]
fn matching_current_body_cannot_replace_an_older_candidates_sample() {
    let (mut state, op, late) = after_lost_write_and_rejected_retry(Some(LogState::Open));
    let prior = original_prior(&late);
    observed(&mut state, op, prior, 10_702, 10_702);
    // A backward wall step makes the retry serialize the original expiry.
    let effects = on_event(
        &mut state,
        Event::NudgeNodeLease {
            now_ms: 10_333,
            now_mono_ms: 10_800,
        },
    );
    let (op, current) = write(&effects);
    assert_eq!(current.expires_ms, late.expires_ms);
    let effects = on_event(
        &mut state,
        Event::NodeLeaseCasCompleted {
            op,
            now_ms: 10_801,
            now_mono_ms: 10_801,
            result: Ok(LeaseCasOutcome::Rejected),
            stamped_log_state: None,
        },
    );
    let effects = observed(&mut state, read_op(&effects), late, 10_702, 10_802);
    assert!(state.node_authoritative());
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::ScheduleTimer {
            timer: Timer::NodeLeaseFence { .. },
            at_mono_ms: 11_333
        }
    )));
    state.validate().unwrap();
}

#[test]
fn applied_result_cannot_cross_a_wall_deadline_already_observed_elsewhere() {
    let (mut state, op, late) = after_lost_write_and_rejected_retry(None);
    let prior = original_prior(&late);
    observed(&mut state, op, prior, 10_702, 10_702);
    let effects = on_event(
        &mut state,
        Event::NudgeNodeLease {
            now_ms: 10_750,
            now_mono_ms: 10_750,
        },
    );
    let (op, _) = write(&effects);
    on_event(
        &mut state,
        Event::TimerFired {
            timer: Timer::NodeLeaseFence {
                generation: u64::MAX,
            },
            now_ms: 11_000,
            now_mono_ms: 10_751,
        },
    );
    assert!(!state.node_authoritative());
    let effects = on_event(
        &mut state,
        Event::NodeLeaseCasCompleted {
            op,
            now_ms: 10_752,
            now_mono_ms: 10_752,
            result: Ok(LeaseCasOutcome::Applied {
                etag: "late-applied".into(),
            }),
            stamped_log_state: None,
        },
    );
    assert_fenced(&state, &effects, HaltReason::NodeLeaseExpired);
}

#[test]
fn rewind_skips_an_already_expired_lease_candidate() {
    let (mut state, timer, prior) = held_lease();
    let effects = on_event(
        &mut state,
        Event::TimerFired {
            timer: timer.clone(),
            now_ms: 8_900,
            now_mono_ms: 10_333,
        },
    );
    assert!(!effects
        .iter()
        .any(|effect| matches!(effect, Effect::CasNodeLease { .. })));
    assert!(state.node_authoritative());
    let retry_at = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ScheduleTimer {
                timer: retry,
                at_mono_ms,
            } if *retry == timer => Some(*at_mono_ms),
            _ => None,
        })
        .expect("retry the same held lease");
    assert!(retry_at > 10_333 && retry_at < 11_000);

    let effects = on_event(
        &mut state,
        Event::TimerFired {
            timer,
            now_ms: retry_at,
            now_mono_ms: retry_at,
        },
    );
    let (_, candidate) = write(&effects);
    assert_eq!(candidate.expires_ms, retry_at + 1000);
    assert!(effects.iter().any(|effect| matches!(effect,
        Effect::CasNodeLease { guard: cellule_logic::CasGuard::Match(etag), .. }
        if etag == &prior.etag)));
    state.validate().unwrap();
}

#[test]
fn rewind_cannot_move_the_original_monotonic_fence() {
    let (mut state, timer, _) = held_lease();
    let Timer::NodeLeaseRenew { generation } = timer else {
        panic!("expected renewal timer");
    };
    let effects = on_event(
        &mut state,
        Event::TimerFired {
            timer,
            now_ms: 8_900,
            now_mono_ms: 10_333,
        },
    );
    assert!(!effects
        .iter()
        .any(|effect| matches!(effect, Effect::CasNodeLease { .. })));
    let effects = on_event(
        &mut state,
        Event::TimerFired {
            timer: Timer::NodeLeaseFence { generation },
            now_ms: 9_400,
            now_mono_ms: 11_000,
        },
    );
    assert_fenced(&state, &effects, HaltReason::NodeLeaseExpired);
}

#[test]
fn lease_nudge_observes_either_original_deadline() {
    for (now_ms, now_mono_ms) in [(11_000, 10_333), (8_900, 11_000)] {
        let (mut state, _, _) = held_lease();
        let effects = on_event(
            &mut state,
            Event::NudgeNodeLease {
                now_ms,
                now_mono_ms,
            },
        );
        assert!(!effects
            .iter()
            .any(|effect| matches!(effect, Effect::CasNodeLease { .. })));
        assert_fenced(&state, &effects, HaltReason::NodeLeaseExpired);
    }
}

#[test]
fn renewal_completion_observes_the_original_wall_deadline() {
    for result in [
        Ok(LeaseCasOutcome::Applied {
            etag: "completed".into(),
        }),
        Ok(LeaseCasOutcome::Rejected),
        Err(Failure::Ambiguous),
    ] {
        let (mut state, timer, prior) = held_lease();
        let effects = on_event(
            &mut state,
            Event::TimerFired {
                timer,
                now_ms: 10_333,
                now_mono_ms: 10_333,
            },
        );
        let (op, candidate) = write(&effects);
        assert!(candidate.expires_ms > prior.expires_ms);
        let effects = on_event(
            &mut state,
            Event::NodeLeaseCasCompleted {
                op,
                now_ms: prior.expires_ms,
                // The wall step crossed the deadline while monotonic time
                // was still safely inside both lease windows.
                now_mono_ms: 10_334,
                result,
                stamped_log_state: None,
            },
        );
        assert_fenced(&state, &effects, HaltReason::NodeLeaseExpired);
    }
}

fn scheduled_renewal(effects: &[Effect]) -> (Timer, u64) {
    let timer = renew(effects);
    let at = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ScheduleTimer {
                timer: candidate,
                at_mono_ms,
            } if candidate == &timer => Some(*at_mono_ms),
            _ => None,
        })
        .unwrap();
    (timer, at)
}

fn fire_renewal(state: &mut State, timer: Timer, at: u64) -> Vec<Effect> {
    on_event(
        state,
        Event::TimerFired {
            timer,
            now_ms: at,
            now_mono_ms: at,
        },
    )
}

#[test]
fn a_slow_renewal_reserves_time_for_the_next_submitted_write_and_readback() {
    let (mut state, timer, _) = held_lease();
    let (op, prior) = write(&fire_renewal(&mut state, timer, 10_333));
    let effects = on_event(
        &mut state,
        Event::NodeLeaseCasCompleted {
            op,
            now_ms: 10_433,
            now_mono_ms: 10_433,
            result: Ok(LeaseCasOutcome::Applied {
                etag: "renewed".into(),
            }),
            stamped_log_state: None,
        },
    );
    let (timer, at) = scheduled_renewal(&effects);
    assert_eq!(at, 10_566);
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::ScheduleTimer {
            timer: Timer::NodeLeaseFence { .. },
            at_mono_ms: 11_333
        }
    )));
    let (op, mut candidate) = write(&fire_renewal(&mut state, timer, at));
    let effects = on_event(
        &mut state,
        Event::NodeLeaseCasCompleted {
            op,
            now_ms: at + 250,
            now_mono_ms: at + 250,
            result: Err(Failure::Ambiguous),
            stamped_log_state: None,
        },
    );
    // A 68.4% TTL round trip exceeds the old two-thirds window.
    let landed = at + 684;
    assert!(landed < prior.expires_ms);
    candidate.etag = "read-back".into();
    let effects = observed(&mut state, read_op(&effects), candidate, landed, landed);
    assert!(state.node_authoritative());
    assert_eq!(scheduled_renewal(&effects).1, at + 166);
    assert!(effects.iter().any(|effect| matches!(
        effect,
        Effect::ScheduleTimer {
            timer: Timer::NodeLeaseFence { .. },
            at_mono_ms: 11_566
        }
    )));
    state.validate().unwrap();
}

#[test]
fn stalled_registry_consumes_retry_backoff_without_extending_the_prior_guard() {
    let (mut state, timer, prior) = held_lease();
    let (op, _) = write(&fire_renewal(&mut state, timer, 10_408));
    let effects = on_event(
        &mut state,
        Event::NodeLeaseCasCompleted {
            op,
            now_ms: 10_658,
            now_mono_ms: 10_658,
            result: Err(Failure::Definite),
            stamped_log_state: None,
        },
    );
    let (timer, at) = scheduled_renewal(&effects);
    assert_eq!(at, 10_683);
    let effects = fire_renewal(&mut state, timer, at);
    assert!(effects
        .iter()
        .any(|effect| matches!(effect, Effect::CasNodeLease {
        guard: cellule_logic::CasGuard::Match(etag), authority_expires_ms: Some(11_000), ..
    } if etag == &prior.etag)));
    let (op, _) = write(&effects);
    let effects = on_event(
        &mut state,
        Event::NodeLeaseCasCompleted {
            op,
            now_ms: 10_963,
            now_mono_ms: 10_963,
            result: Ok(LeaseCasOutcome::Applied {
                etag: "retry".into(),
            }),
            stamped_log_state: None,
        },
    );
    assert!(state.node_authoritative());
    assert_eq!(scheduled_renewal(&effects).1, at + 166);
    state.validate().unwrap();
}

#[test]
fn a_fast_publication_does_not_erase_recent_store_latency() {
    let (mut state, mut timer, _) = held_lease();
    let mut at = 10_333;
    // Slow store, fast write, then a 72.4% TTL tail. On the old
    // last-sample cadence that tail would cross the second expiry.
    for (index, delay) in [158, 39, 724].into_iter().enumerate() {
        let (op, _) = write(&fire_renewal(&mut state, timer, at));
        let effects = on_event(
            &mut state,
            Event::NodeLeaseCasCompleted {
                op,
                now_ms: at + delay,
                now_mono_ms: at + delay,
                result: Ok(LeaseCasOutcome::Applied {
                    etag: index.to_string(),
                }),
                stamped_log_state: None,
            },
        );
        assert!(state.node_authoritative());
        let next = scheduled_renewal(&effects);
        assert_eq!(next.1, at + 166);
        timer = next.0;
        at = next.1.max(at + delay);
    }
    // Maintain continuity with fast proofs until the slow sample ages out.
    let recovered_at = at + 3_000;
    loop {
        let (op, _) = write(&fire_renewal(&mut state, timer, at));
        let effects = on_event(
            &mut state,
            Event::NodeLeaseCasCompleted {
                op,
                now_ms: at,
                now_mono_ms: at,
                result: Ok(LeaseCasOutcome::Applied {
                    etag: at.to_string(),
                }),
                stamped_log_state: None,
            },
        );
        let next = scheduled_renewal(&effects);
        if at >= recovered_at {
            assert_eq!(next.1, at + 333);
            break;
        }
        assert_eq!(next.1, at + 166);
        timer = next.0;
        at = next.1;
    }
    state.validate().unwrap();
}

#[test]
fn failed_readback_at_either_deadline_fences_without_another_attempt() {
    for (wall, mono) in [(11_000, 10_700), (10_700, 11_000)] {
        let (mut state, op, _) = after_lost_write_and_rejected_retry(None);
        let effects = on_event(
            &mut state,
            Event::SelfNodeLeaseRead {
                op,
                now_ms: wall,
                now_mono_ms: mono,
                result: Err(Failure::Definite),
            },
        );
        assert_fenced(&state, &effects, HaltReason::NodeLeaseExpired);
        assert!(!effects.iter().any(|effect| matches!(
            effect,
            Effect::ScheduleTimer {
                timer: Timer::NodeLeaseRenew { .. },
                ..
            }
        )));
    }
}

#[test]
fn observing_two_winners_of_one_lease_guard_fences_the_node() {
    use cellule_logic::CasGuard;
    let (mut state, _, prior) = held_lease();
    let mut candidates = Vec::new();
    for (i, now) in [10_170, 10_480, 10_790, 10_810].into_iter().enumerate() {
        let effects = on_event(
            &mut state,
            Event::NudgeNodeLease {
                now_ms: now,
                now_mono_ms: now,
            },
        );
        let (op, mut candidate) = write(&effects);
        let guard = effects
            .iter()
            .find_map(|e| match e {
                Effect::CasNodeLease {
                    guard: CasGuard::Match(tag),
                    ..
                } => Some(tag.as_str()),
                _ => None,
            })
            .unwrap();
        assert_eq!(guard, if i < 3 { "prior" } else { "winner-0" });
        candidate.etag = format!("winner-{i}");
        candidate.log_state = Some(LogState::Open);
        candidates.push(candidate);
        let completed = if i < 2 { now + 250 } else { now + 1 };
        let effects = on_event(
            &mut state,
            Event::NodeLeaseCasCompleted {
                op,
                now_ms: completed,
                now_mono_ms: completed,
                result: if i < 2 {
                    Err(Failure::Ambiguous)
                } else {
                    Ok(LeaseCasOutcome::Rejected)
                },
                stamped_log_state: Some(LogState::Open),
            },
        );
        let record = match i {
            0 | 1 => prior.clone(),
            _ => candidates[i - 2].clone(),
        };
        let effects = observed(
            &mut state,
            read_op(&effects),
            record,
            completed + 1,
            completed + 1,
        );
        if i < 3 {
            assert!(state.node_authoritative());
        } else {
            assert_fenced(&state, &effects, HaltReason::NodeLeaseMismatch);
        }
    }
}
