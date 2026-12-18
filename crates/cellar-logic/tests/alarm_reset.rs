// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Alarm dispatch, proof and eviction can overlap on the same cell.
use cellar_logic::{
    on_event,
    wake::{AlarmSnapshot, AlarmSource, PublicationId},
    CasOutcome, Channel, Config, Effect, Event, Failure, OwnerRecord, OwnershipOnEvict, Phase,
    ProofSource, RequestError, RestoreOutcome, State, StopCause, Timer,
};

const CELL: &str = "__Queue:reset";

fn resident() -> State {
    let mut state = State::new(
        "owner",
        Config {
            max_resident: 8,
            max_cached_routes: 8,
            max_activations: 8,
            max_evictions: 4,
            max_releases: 4,
            max_outbound_websockets: 8,
            ownership_on_evict: OwnershipOnEvict::Sticky,
            require_node_lease: false,
            peer_protocol: 1,
            operation_deadline_ms: Some(30_000),
            owner_log_recovery_backoff_ms: 1_000,
            owner_log_recovery_attempts: 2,
            alarm_resident_ms: 1_000,
            idle_evict_ms: None,
            pressure: Default::default(),
        },
    );
    let effects = on_event(
        &mut state,
        Event::Request {
            request: 1,
            cell: CELL.into(),
        },
    );
    let op = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::ReadOwner { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap();
    on_event(
        &mut state,
        Event::OwnerRead {
            op,
            now_ms: 0,
            result: Ok(Some(OwnerRecord {
                lineage: None,
                node: Some("owner".into()),
                epoch: 7,
                etag: "owner".into(),
            })),
        },
    );
    for _ in 0..4 {
        let event = match state.phase(CELL).cloned().unwrap() {
            Phase::Acquiring { op, .. } => Event::OwnerCasCompleted {
                op,
                result: Ok(CasOutcome::Applied),
            },
            Phase::Restoring { op, .. } => Event::RestoreCompleted {
                op,
                result: Ok(RestoreOutcome {
                    restored: true,
                    alarm: None,
                }),
            },
            Phase::Starting { op, .. } => Event::RuntimeStarted {
                op,
                isolate: None,
                generation: 1,
                result: Ok(()),
            },
            Phase::Publishing { op, .. } => Event::Published { op, result: Ok(()) },
            phase => panic!("unexpected activation {phase:?}"),
        };
        on_event(&mut state, event);
    }
    assert_eq!(state.phase(CELL), Some(&Phase::Resident { epoch: 8 }));
    state
}

fn installation(sequence: u64, at_ms: i64) -> AlarmSnapshot {
    AlarmSnapshot::committed(
        Some(at_ms),
        AlarmSource {
            id: PublicationId { epoch: 8, sequence },
            position: sequence,
        },
    )
}

fn firing(initial: AlarmSnapshot) -> (State, cellar_logic::OpId) {
    let mut state = resident();
    let armed = on_event(
        &mut state,
        Event::AlarmObserved {
            cell: CELL.into(),
            alarm: initial,
            covered: true,
            now_ms: 1_000,
            now_mono_ms: 1_000,
        },
    );
    let timer = armed
        .into_iter()
        .find_map(|effect| match effect {
            Effect::ScheduleTimer {
                timer: timer @ Timer::CellAlarm { .. },
                ..
            } => Some(timer),
            _ => None,
        })
        .unwrap();
    let fired = on_event(
        &mut state,
        Event::TimerFired {
            timer,
            now_ms: 1_000,
            now_mono_ms: 1_000,
        },
    );
    let alarm = fired
        .iter()
        .find_map(|effect| match effect {
            Effect::FireAlarm { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap();

    (state, alarm)
}

#[test]
fn deadlines_keep_one_firing_until_its_completion_and_write_proof() {
    let (mut state, alarm) = firing(installation(1, 1_000));
    let deadline = |now| Event::TimerFired {
        timer: Timer::OperationDeadline { op: alarm },
        now_ms: now,
        now_mono_ms: now,
    };
    for now in [31_000, 61_000] {
        let effects = on_event(&mut state, deadline(now));
        assert_eq!(
            effects,
            vec![Effect::ScheduleTimer {
                timer: Timer::OperationDeadline { op: alarm },
                at_mono_ms: now + 30_000,
            }]
        );
        assert!(state.owned_cell_page(None, 1).items[0].alarm_firing);
        state.validate().unwrap();
    }

    let effects = on_event(
        &mut state,
        Event::AlarmFinished {
            op: alarm,
            cell: CELL.into(),
            epoch: 8,
            now_ms: 61_001,
            now_mono_ms: 61_001,
            result: Ok((AlarmSnapshot::without_wake(None), true, Some(42))),
        },
    );
    let proof = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::AwaitDurable {
                op, position: 42, ..
            } => Some(*op),
            _ => None,
        })
        .expect("late alarm commit must still be gated");
    assert!(state.owned_cell_page(None, 1).items[0].alarm_firing);
    let settled = on_event(
        &mut state,
        Event::DurableReached {
            op: proof,
            result: Ok(42),
            source: ProofSource::Fleet,
        },
    );
    assert!(settled.iter().any(
        |effect| matches!(effect, Effect::ReconcileWakeEntry {alarm, ..} if alarm.at_ms().is_none())
    ));
    assert!(!state.owned_cell_page(None, 1).items[0].alarm_firing);
    assert!(on_event(&mut state, deadline(91_000)).is_empty());
    state.validate().unwrap();
}

#[test]
fn dispatch_failure_cannot_evict_over_a_newer_uncovered_installation() {
    for due in [1_000, 50_000] {
        let (mut state, alarm) = firing(installation(1, 1_000));
        let observation = |sequence, covered| Event::AlarmObserved {
            cell: CELL.into(),
            alarm: installation(sequence, if sequence == 1 { 1_000 } else { due }),
            covered,
            now_ms: 1_001,
            now_mono_ms: 1_001,
        };
        on_event(&mut state, observation(2, false));
        on_event(&mut state, Event::ActivityFinished { request: 1 });
        let effects = on_event(
            &mut state,
            Event::AlarmFinished {
                op: alarm,
                cell: CELL.into(),
                epoch: 8,
                now_ms: 1_001,
                now_mono_ms: 1_001,
                result: Err(Failure::Definite),
            },
        );
        assert!(effects.iter().any(|effect| matches!(
            effect,
            Effect::ScheduleTimer {
                timer: Timer::CellAlarm { .. },
                at_mono_ms: 1_501
            }
        )));
        // The earlier installation can receive a delayed coverage confirmation.
        on_event(&mut state, observation(1, true));
        on_event(&mut state, Event::ReleaseAll);
        assert_eq!(
            state
                .drain_pins()
                .first()
                .and_then(|pin| pin.eviction_refusal),
            Some(cellar_logic::EvictRefusal::AlarmUncovered),
            "a stale wake confirmation must not allow eviction",
        );
        let released = on_event(&mut state, observation(2, true));
        assert!(released.iter().any(|effect| matches!(effect, Effect::ReconcileWakeEntry {alarm, ..} if *alarm == installation(2, due))));
        assert!(released
            .iter()
            .any(|effect| matches!(effect, Effect::EnsureDurable { .. })));
        state.validate().unwrap();
    }
}

#[test]
fn failed_output_proof_retires_running_and_gated_alarms_before_reset() {
    for alarm_gated in [false, true] {
        let (mut state, alarm) = firing(AlarmSnapshot::without_wake(Some(1_000)));
        if alarm_gated {
            let gated = on_event(
                &mut state,
                Event::AlarmFinished {
                    op: alarm,
                    cell: CELL.into(),
                    epoch: 8,
                    now_ms: 1_000,
                    now_mono_ms: 1_000,
                    result: Ok((AlarmSnapshot::without_wake(None), false, Some(1))),
                },
            );
            assert!(gated
                .iter()
                .any(|effect| matches!(effect, Effect::AwaitDurable { .. })));
        }
        let output = on_event(
            &mut state,
            Event::Output {
                request: 1,
                channel: Channel::CellRpc,
                position: Some(2),
                observed: None,
                epoch: Some(8),
            },
        );
        let proof = output
            .iter()
            .find_map(|effect| match effect {
                Effect::AwaitDurable { op, .. } => Some(*op),
                _ => None,
            })
            .unwrap();
        let failed = on_event(
            &mut state,
            Event::DurableReached {
                op: proof,
                result: Err(Failure::Ambiguous),
                source: ProofSource::Bucket,
            },
        );
        assert!(failed.iter().any(|effect| matches!(
            effect,
            Effect::Release {
                request: 1,
                result: Err(RequestError::DurabilityUnproven),
                ..
            }
        )));
        let stop = failed
            .iter()
            .find_map(|effect| match effect {
                Effect::StopRuntime {
                    op,
                    cause: StopCause::Reset,
                    bounded: false,
                    ..
                } => Some(*op),
                _ => None,
            })
            .expect("failed proof must discard the runtime");
        assert!(
            !failed
                .iter()
                .any(|effect| matches!(effect, Effect::ReconcileWakeEntry { .. })),
            "unproven alarm consumption must not retire its discoverable wake: {failed:?}"
        );
        state.validate().unwrap();
        assert!(!state.owned_cell_page(None, 100).items[0].alarm_firing);
        assert!(matches!(
            state.phase(CELL),
            Some(Phase::Cleaning {
                cause: StopCause::Reset,
                ..
            })
        ));
        // No proof of the consuming alarm write exists. A late completion must
        // neither acknowledge it nor publish a new durability barrier.
        let late = on_event(
            &mut state,
            Event::AlarmFinished {
                op: alarm,
                cell: CELL.into(),
                epoch: 8,
                now_ms: 1_001,
                now_mono_ms: 1_001,
                result: Ok((AlarmSnapshot::without_wake(None), false, Some(9))),
            },
        );
        assert!(
            late.is_empty(),
            "retired alarm completion changed reset state: {late:?}"
        );
        on_event(&mut state, Event::RuntimeStopped { op: stop });
        state.validate().unwrap();
        assert!(!state
            .owned_cell_page(None, 100)
            .items
            .iter()
            .any(|cell| cell.alarm_firing));
    }
}

#[test]
fn handoff_reports_the_current_refusal_until_alarm_coverage_arrives() {
    let mut state = resident();
    let observation = |covered| Event::AlarmObserved {
        cell: CELL.into(),
        alarm: AlarmSnapshot::without_wake(Some(5_000)),
        covered,
        now_ms: 1_000,
        now_mono_ms: 1_000,
    };
    on_event(&mut state, observation(false));
    on_event(&mut state, Event::ReleaseAll);
    let reason = |state: &State| state.drain_pins()[0].eviction_refusal;
    assert_eq!(reason(&state), Some(cellar_logic::EvictRefusal::CellActive));
    on_event(&mut state, Event::ActivityFinished { request: 1 });
    assert_eq!(
        reason(&state),
        Some(cellar_logic::EvictRefusal::AlarmUncovered)
    );
    let effects = on_event(&mut state, observation(true));
    assert!(effects
        .iter()
        .any(|effect| matches!(effect, Effect::EnsureDurable { .. })));
    assert!(state.drain_pins().is_empty());
}

fn write_gate(state: &mut State, request: u64, position: u64) -> cellar_logic::OpId {
    if request != 1 {
        on_event(
            state,
            Event::Request {
                request,
                cell: CELL.into(),
            },
        );
    }
    on_event(
        state,
        Event::Output {
            request,
            channel: Channel::Response,
            position: Some(position),
            observed: None,
            epoch: Some(8),
        },
    )
    .into_iter()
    .find_map(|effect| match effect {
        Effect::AwaitDurable { op, .. } => Some(op),
        _ => None,
    })
    .unwrap()
}

fn bucket(state: &mut State, op: cellar_logic::OpId, position: u64) -> Vec<Effect> {
    on_event(
        state,
        Event::DurableReached {
            op,
            result: Ok(position),
            source: ProofSource::Bucket,
        },
    )
}

#[test]
fn concurrent_bucket_proofs_share_only_the_pre_read_position() {
    let mut state = resident();
    let high = write_gate(&mut state, 1, 8);
    let low = write_gate(&mut state, 2, 7);
    let new = write_gate(&mut state, 3, 10);
    let equal = write_gate(&mut state, 4, 9);
    assert!(
        matches!(bucket(&mut state, high, 9).as_slice(), [Effect::VerifyOwnership { op, .. }] if *op == high)
    );
    // A follower's higher proof arrived after the first GET started.
    assert!(bucket(&mut state, low, 10).is_empty());
    assert!(bucket(&mut state, equal, 9).is_empty());
    assert!(
        matches!(bucket(&mut state, new, 10).as_slice(), [Effect::VerifyOwnership { op, .. }] if *op == new)
    );
    assert!(on_event(
        &mut state,
        Event::OwnershipVerified {
            op: low,
            result: Ok(())
        }
    )
    .is_empty());
    let releases = on_event(
        &mut state,
        Event::OwnershipVerified {
            op: high,
            result: Ok(()),
        },
    );
    assert_eq!(
        releases
            .into_iter()
            .filter_map(|effect| match effect {
                Effect::Release {
                    request,
                    result: Ok(()),
                    ..
                } => Some(request),
                _ => None,
            })
            .collect::<Vec<_>>(),
        vec![1, 2, 4]
    );
    assert!(on_event(
        &mut state,
        Event::OwnershipVerified {
            op: high,
            result: Ok(())
        }
    )
    .is_empty());
    assert!(matches!(
        on_event(
            &mut state,
            Event::OwnershipVerified {
                op: new,
                result: Ok(())
            }
        )
        .as_slice(),
        [Effect::Release {
            request: 3,
            result: Ok(()),
            ..
        }]
    ));
    state.validate().unwrap();
}

#[test]
fn shared_verification_failure_or_waiter_deadline_resets_alarm_and_output() {
    for timeout in [false, true] {
        let (mut state, alarm) = firing(installation(1, 1_000));
        let gate = on_event(
            &mut state,
            Event::AlarmFinished {
                op: alarm,
                cell: CELL.into(),
                epoch: 8,
                now_ms: 1_001,
                now_mono_ms: 1_001,
                result: Ok((AlarmSnapshot::without_wake(None), true, Some(4))),
            },
        )
        .into_iter()
        .find_map(|effect| match effect {
            Effect::AwaitDurable { op, .. } => Some(op),
            _ => None,
        })
        .unwrap();
        let output = write_gate(&mut state, 1, 5);
        assert!(matches!(
            bucket(&mut state, output, 5).as_slice(),
            [Effect::VerifyOwnership { .. }]
        ));
        assert!(bucket(&mut state, gate, 4).is_empty());
        let event = if timeout {
            Event::TimerFired {
                timer: Timer::OperationDeadline { op: gate },
                now_ms: 31_001,
                now_mono_ms: 31_001,
            }
        } else {
            Event::OwnershipVerified {
                op: output,
                result: Err(Failure::Definite),
            }
        };
        let effects = on_event(&mut state, event);
        assert!(effects.iter().any(|e| matches!(
            e,
            Effect::Release {
                request: 1,
                result: Err(RequestError::DurabilityUnproven),
                ..
            }
        )));
        assert!(!effects
            .iter()
            .any(|e| matches!(e, Effect::ReconcileWakeEntry { .. })));
        assert!(matches!(
            state.phase(CELL),
            Some(Phase::Cleaning {
                cause: StopCause::Reset,
                ..
            })
        ));
        assert!(on_event(
            &mut state,
            Event::OwnershipVerified {
                op: output,
                result: Ok(())
            }
        )
        .is_empty());
        state.validate().unwrap();
    }
}
