// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Alarm dispatch, proof and eviction can overlap on the same cell.
use cellule_logic::{
    on_event,
    pressure::Load,
    wake::{AlarmSnapshot, AlarmSource, PublicationId},
    CasOutcome, Channel, Config, Effect, Event, Failure, OpId, OwnerRecord, OwnershipOnEvict,
    Phase, ProofSource, RequestError, RestoreOutcome, State, StopCause, Timer,
};

const CELL: &str = "__Queue:reset";

fn resident() -> State {
    resident_among(8)
}

fn resident_among(max_resident: usize) -> State {
    let mut state = State::new(
        "owner",
        Config {
            max_resident,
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
            idle_evict_ms: Some(0),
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

fn firing(initial: AlarmSnapshot) -> (State, OpId) {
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
            Some(cellule_logic::EvictRefusal::AlarmUncovered),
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
    assert_eq!(
        reason(&state),
        Some(cellule_logic::EvictRefusal::CellActive)
    );
    on_event(&mut state, Event::ActivityFinished { request: 1 });
    assert_eq!(
        reason(&state),
        Some(cellule_logic::EvictRefusal::AlarmUncovered)
    );
    let effects = on_event(&mut state, observation(true));
    assert!(effects
        .iter()
        .any(|effect| matches!(effect, Effect::EnsureDurable { .. })));
    assert!(state.drain_pins().is_empty());
}

/// A handler consumes its alarm and arms another. The runtime announces both moves
/// at once, and the completion follows when the new wake entry is stored. The core
/// takes messages and finished work in any order.
fn rearm(state: &mut State, alarm: OpId, finished_after: usize) {
    let consumed = AlarmSnapshot::committed(None, installation(2, 0).source().unwrap());
    let rearmed = installation(3, 50_000);
    let mut events = [consumed, rearmed]
        .map(|alarm| Event::AlarmObserved {
            cell: CELL.into(),
            alarm,
            covered: false,
            now_ms: 1_001,
            now_mono_ms: 1_001,
        })
        .to_vec();
    let finished = Event::AlarmFinished {
        op: alarm,
        cell: CELL.into(),
        epoch: 8,
        now_ms: 1_001,
        now_mono_ms: 1_001,
        result: Ok((rearmed, true, None)),
    };
    events.insert(finished_after, finished);
    for event in events {
        on_event(state, event);
        state.validate().unwrap();
    }
}

#[test]
fn a_draining_cell_leaves_after_its_firing_armed_another_alarm() {
    let stuck = (0..=2).filter(|&finished_after| {
        let (mut state, alarm) = firing(installation(1, 1_000));
        on_event(&mut state, Event::ActivityFinished { request: 1 });
        on_event(&mut state, Event::ReleaseAll);
        rearm(&mut state, alarm, finished_after);
        !matches!(state.phase(CELL), Some(Phase::EnsuringDurability { .. }))
    });
    assert_eq!(stuck.collect::<Vec<_>>(), []);
}

fn alarm_timer(effects: &[Effect]) -> Option<Timer> {
    effects.iter().rev().find_map(|effect| match effect {
        Effect::ScheduleTimer {
            timer: timer @ Timer::CellAlarm { .. },
            ..
        } => Some(timer.clone()),
        _ => None,
    })
}

fn alarm_finished(op: OpId, result: Result<(AlarmSnapshot, bool), Failure>) -> Event {
    Event::AlarmFinished {
        op,
        cell: CELL.into(),
        epoch: 8,
        now_ms: 1_001,
        now_mono_ms: 1_001,
        result: result.map(|(alarm, covered)| (alarm, covered, None)),
    }
}

/// The successor fires the alarm of a cell that the drain gives away. Fired
/// here, a chain of alarms calls its cell back again and again.
#[test]
fn a_due_alarm_calls_a_cell_back_from_an_eviction_but_not_from_a_drain() {
    for (leave, called_back) in [
        (Event::ReleaseAll, false),
        (Event::Evict { cell: CELL.into() }, true),
    ] {
        let (mut state, alarm) = firing(installation(1, 1_000));
        on_event(&mut state, Event::ActivityFinished { request: 1 });
        let rearmed = Ok((installation(2, 50_000), true));
        let armed = on_event(&mut state, alarm_finished(alarm, rearmed));
        on_event(&mut state, leave);
        assert!(matches!(
            state.phase(CELL),
            Some(Phase::EnsuringDurability { .. })
        ));
        let due = on_event(
            &mut state,
            Event::TimerFired {
                timer: alarm_timer(&armed).unwrap(),
                now_ms: 50_000,
                now_mono_ms: 50_000,
            },
        );
        state.validate().unwrap();
        let fires = due.iter().any(|e| matches!(e, Effect::FireAlarm { .. }));
        assert_eq!(fires, called_back, "{due:?}");
        let resident = matches!(state.phase(CELL), Some(Phase::Resident { .. }));
        assert_eq!(resident, called_back);
        // The handoff can still fail. The alarm then has to be alive.
        assert_eq!(alarm_timer(&due).is_some(), !called_back, "{due:?}");
    }
}

/// The unhurried upkeep of the wake entries would hold the cell for seconds.
#[test]
fn a_cell_that_only_waits_for_its_wake_entry_asks_for_it_at_once() {
    let asks = |effects: &[Effect]| {
        let asked = |effect: &&Effect| matches!(effect, Effect::CoverAlarm { .. });
        effects.iter().filter(asked).count()
    };
    let observation = |covered| Event::AlarmObserved {
        cell: CELL.into(),
        alarm: installation(2, 50_000),
        covered,
        now_ms: 1_002,
        now_mono_ms: 1_002,
    };
    let other = || Event::ActivityFinished { request: 9 };
    // The firing armed another alarm, or failed after another activity did.
    for failed in [false, true] {
        let (mut state, alarm) = firing(installation(1, 1_000));
        on_event(&mut state, Event::ReleaseAll);
        let result = if failed {
            on_event(&mut state, observation(false));
            Err(Failure::Definite)
        } else {
            Ok((installation(2, 50_000), false))
        };
        let effects = on_event(&mut state, alarm_finished(alarm, result));
        assert_eq!(asks(&effects), 0, "the request can still move the alarm");
        let effects = on_event(&mut state, Event::ActivityFinished { request: 1 });
        assert_eq!(asks(&effects), 1, "{effects:?}");
        assert_eq!(asks(&on_event(&mut state, other())), 0, "it is under way");
        // Without an entry the report says so, and the cell asks again.
        assert_eq!(asks(&on_event(&mut state, observation(false))), 1);
        assert_eq!(asks(&on_event(&mut state, observation(true))), 0);
        assert!(matches!(
            state.phase(CELL),
            Some(Phase::EnsuringDurability { .. })
        ));
        state.validate().unwrap();
    }
    // A cell that stays leaves it to the upkeep.
    let mut state = resident();
    on_event(&mut state, Event::ActivityFinished { request: 1 });
    assert_eq!(asks(&on_event(&mut state, observation(false))), 0);
    assert_eq!(asks(&on_event(&mut state, other())), 0);
}

#[test]
fn an_idle_cell_hibernates_after_its_firing_armed_another_alarm() {
    let load = Load {
        resident_cells: 1,
        rss_bytes: 0,
        in_use_bytes: 0,
        cgroup_working_set_bytes: None,
        cgroup_current_bytes: None,
        container_reserved_bytes: 0,
    };
    let stuck = (0..=2).filter(|&finished_after| {
        let (mut state, alarm) = firing(installation(1, 1_000));
        on_event(&mut state, Event::ActivityFinished { request: 1 });
        rearm(&mut state, alarm, finished_after);
        let now_mono_ms = 1_002;
        on_event(&mut state, Event::LoadSampled { load, now_mono_ms });
        !matches!(state.phase(CELL), Some(Phase::EnsuringDurability { .. }))
    });
    assert_eq!(stuck.collect::<Vec<_>>(), []);
}

#[test]
fn a_later_alarm_waits_for_its_own_wake_entry() {
    let (mut state, alarm) = firing(installation(1, 1_000));
    let observation = |sequence, covered| Event::AlarmObserved {
        cell: CELL.into(),
        alarm: installation(sequence, 50_000),
        covered,
        now_ms: 1_001,
        now_mono_ms: 1_001,
    };
    // Another activity arms the alarm again, for the same time, before the firing ends.
    on_event(&mut state, observation(3, false));
    let finished = Event::AlarmFinished {
        op: alarm,
        cell: CELL.into(),
        epoch: 8,
        now_ms: 1_001,
        now_mono_ms: 1_001,
        result: Ok((installation(2, 50_000), true, None)),
    };
    on_event(&mut state, finished);
    on_event(&mut state, Event::ActivityFinished { request: 1 });
    on_event(&mut state, Event::ReleaseAll);
    assert_eq!(
        state.drain_pins()[0].eviction_refusal,
        Some(cellule_logic::EvictRefusal::AlarmUncovered)
    );

    on_event(&mut state, observation(3, true));
    assert!(state.drain_pins().is_empty());
}

#[test]
fn an_alarm_asks_for_a_wake_entry_until_it_has_its_own() {
    let mut state = resident();
    let mut asks = |sequence, covered| {
        let observation = Event::AlarmObserved {
            cell: CELL.into(),
            alarm: installation(sequence, 50_000),
            covered,
            now_ms: 1_000,
            now_mono_ms: 1_000,
        };
        let effects = on_event(&mut state, observation);
        let asked = |effect: &Effect| matches!(effect, Effect::ReconcileWakeEntry { .. });
        effects.iter().any(asked)
    };
    assert!(asks(1, false));
    // The upkeep found no runtime, and the restarted one repeats its report.
    assert!(asks(1, false));
    assert!(!asks(1, true));
    assert!(!asks(1, false), "a late report cannot revoke the entry");
    assert!(asks(2, false));
}

#[test]
fn a_cold_start_on_a_full_node_goes_on_once_an_alarm_is_covered() {
    let mut state = resident_among(1);
    let observation = |covered| Event::AlarmObserved {
        cell: CELL.into(),
        alarm: installation(1, 50_000),
        covered,
        now_ms: 1_000,
        now_mono_ms: 1_000,
    };
    on_event(&mut state, observation(false));
    on_event(&mut state, Event::ActivityFinished { request: 1 });
    let cold = Event::Request {
        request: 2,
        cell: "Order:cold".into(),
    };
    let lookup = on_event(&mut state, cold);
    let op = lookup.iter().find_map(|effect| match effect {
        Effect::ReadOwner { op, .. } => Some(*op),
        _ => None,
    });
    let unowned = Event::OwnerRead {
        op: op.unwrap(),
        now_ms: 1_000,
        result: Ok(None),
    };
    let leaves = |effects: &[Effect]| {
        let leaves = |effect: &Effect| matches!(effect, Effect::EnsureDurable { .. });
        effects.iter().any(leaves)
    };
    let effects = on_event(&mut state, unowned);
    assert_eq!(state.phase("Order:cold"), Some(&Phase::WaitingCapacity));
    assert!(!leaves(&effects), "{effects:?}");
    let effects = on_event(&mut state, observation(true));
    assert!(leaves(&effects), "{effects:?}");
    state.validate().unwrap();
}

#[test]
fn only_news_of_an_alarm_rescues_a_cell_from_eviction() {
    for (sequence, stays) in [(1, false), (2, true)] {
        let mut state = resident();
        let observation = |sequence| Event::AlarmObserved {
            cell: CELL.into(),
            alarm: installation(sequence, 50_000),
            covered: true,
            now_ms: 1_000,
            now_mono_ms: 1_000,
        };
        on_event(&mut state, observation(1));
        on_event(&mut state, Event::ActivityFinished { request: 1 });
        let evicted = on_event(&mut state, Event::Evict { cell: CELL.into() });
        assert!(
            matches!(state.phase(CELL), Some(Phase::EnsuringDurability { .. })),
            "{evicted:?}"
        );
        // The node repeats a report when it has looked after the wake entry.
        on_event(&mut state, observation(sequence));
        state.validate().unwrap();
        let resident = matches!(state.phase(CELL), Some(Phase::Resident { .. }));
        assert_eq!(resident, stays, "report of installation {sequence}");
    }
}

#[test]
fn shared_barrier_counts_one_verdict_and_each_output_only_after_authority() {
    for decision in [Some(true), Some(false), None] {
        let accepted = decision == Some(true);
        let mut state = resident();
        let output = |request, position| Event::Output {
            request,
            channel: Channel::Response,
            position,
            observed: None,
            epoch: Some(8),
        };
        on_event(
            &mut state,
            Event::Request {
                request: 2,
                cell: CELL.into(),
            },
        );
        let effects = on_event(&mut state, output(1, Some(2)));
        let op = effects
            .iter()
            .find_map(|effect| match effect {
                Effect::AwaitDurable { op, .. } => Some(*op),
                _ => None,
            })
            .unwrap();
        let trailing = on_event(&mut state, output(2, None));
        assert!(!trailing
            .iter()
            .any(|effect| matches!(effect, Effect::Release { .. })));
        let verify = on_event(
            &mut state,
            Event::DurableReached {
                op,
                source: ProofSource::Bucket,
                result: Ok(2),
            },
        );
        assert!(verify
            .iter()
            .any(|effect| matches!(effect, Effect::VerifyOwnership { .. })));
        assert_eq!(state.gate_outcomes(), Default::default());
        let verdict = match decision {
            Some(accepted) => Event::OwnershipVerified {
                op,
                result: if accepted {
                    Ok(())
                } else {
                    Err(Failure::Ambiguous)
                },
            },
            None => Event::TimerFired {
                timer: Timer::OperationDeadline { op },
                now_ms: 30_001,
                now_mono_ms: 30_001,
            },
        };
        let effects = on_event(&mut state, verdict);
        let releases = effects.iter().filter(
            |effect| matches!(effect, Effect::Release { result, .. } if result.is_ok() == accepted),
        );
        assert_eq!(releases.count(), 2);
        let outcomes = state.gate_outcomes();
        assert_eq!(outcomes.bucket.accepted, u64::from(accepted));
        assert_eq!(outcomes.bucket.rejected, u64::from(!accepted));
        assert_eq!(outcomes.bucket.released_outputs, 2 * u64::from(accepted));
        assert_eq!(outcomes.bucket.refused_outputs, 2 * u64::from(!accepted));
        assert_eq!(outcomes.last.unwrap().op, op);
        let late = on_event(&mut state, Event::OwnershipVerified { op, result: Ok(()) });
        assert!(!late
            .iter()
            .any(|effect| matches!(effect, Effect::Release { .. })));
        assert_eq!(state.gate_outcomes(), outcomes);
    }
}

#[test]
fn fence_after_adapter_success_refuses_the_gate_before_a_late_ownership_reply() {
    let mut state = resident();
    let effects = on_event(
        &mut state,
        Event::Output {
            request: 1,
            channel: Channel::Response,
            position: Some(5),
            observed: None,
            epoch: Some(8),
        },
    );
    let op = effects
        .iter()
        .find_map(|effect| match effect {
            Effect::AwaitDurable { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap();
    on_event(
        &mut state,
        Event::DurableReached {
            op,
            source: ProofSource::Bucket,
            result: Ok(5),
        },
    );
    let refused = on_event(&mut state, Event::NodeFenced);
    assert!(refused.iter().any(|effect| matches!(
        effect,
        Effect::Release {
            request: 1,
            result: Err(RequestError::NodeFenced),
            ..
        }
    )));
    let outcomes = state.gate_outcomes();
    assert_eq!(outcomes.bucket.accepted, 0);
    assert_eq!(outcomes.bucket.rejected, 1);
    assert_eq!(outcomes.bucket.refused_outputs, 1);
    let late = on_event(&mut state, Event::OwnershipVerified { op, result: Ok(()) });
    assert!(!late
        .iter()
        .any(|effect| matches!(effect, Effect::Release { .. })));
    assert_eq!(state.gate_outcomes(), outcomes);
    assert_eq!(resident().gate_outcomes(), Default::default());
}

#[test]
fn demand_during_reset_rechecks_ownership_without_reviving_the_old_gate() {
    let mut state = resident();
    let output = on_event(
        &mut state,
        Event::Output {
            request: 1,
            channel: Channel::Response,
            position: Some(5),
            observed: None,
            epoch: Some(8),
        },
    );
    let op = output
        .iter()
        .find_map(|effect| match effect {
            Effect::AwaitDurable { op, .. } => Some(*op),
            _ => None,
        })
        .unwrap();
    on_event(
        &mut state,
        Event::DurableReached {
            op,
            source: ProofSource::Bucket,
            result: Ok(5),
        },
    );
    let failed = on_event(
        &mut state,
        Event::OwnershipVerified {
            op,
            result: Err(Failure::Definite),
        },
    );
    let stop = failed
        .iter()
        .find_map(|effect| match effect {
            Effect::StopRuntime {
                op,
                cause: StopCause::Reset,
                ..
            } => Some(*op),
            _ => None,
        })
        .unwrap();
    assert!(failed.iter().any(|effect| matches!(
        effect,
        Effect::Release {
            request: 1,
            result: Err(RequestError::DurabilityUnproven),
            ..
        }
    )));
    let late = on_event(
        &mut state,
        Event::GateRequestAt {
            request: 2,
            cell: CELL.into(),
            now_mono_ms: 1,
        },
    );
    assert!(late.iter().any(|effect| matches!(
        effect,
        Effect::Complete {
            request: 2,
            result: Err(RequestError::DurabilityUnproven)
        }
    )));
    for request in [3, 4] {
        let queued = on_event(
            &mut state,
            Event::Request {
                request,
                cell: CELL.into(),
            },
        );
        assert!(!queued
            .iter()
            .any(|effect| matches!(effect, Effect::Complete { .. } | Effect::ReadOwner { .. })));
    }
    state.validate().unwrap();
    let restarted = on_event(&mut state, Event::RuntimeStopped { op: stop });
    assert_eq!(
        restarted
            .iter()
            .filter(|effect| matches!(effect, Effect::ReadOwner { .. }))
            .count(),
        1
    );
    assert!(!restarted.iter().any(|effect| matches!(
        effect,
        Effect::Complete { .. } | Effect::StartRuntime { .. }
    )));
    state.validate().unwrap();
    let fenced = on_event(&mut state, Event::NodeFenced);
    for pending in [3, 4] {
        assert!(fenced.iter().any(|effect| matches!(effect, Effect::Complete {request, result:Err(RequestError::NodeFenced)} if *request == pending)));
    }
    state.validate().unwrap();
}

fn write_gate(state: &mut State, request: u64, position: u64) -> cellule_logic::OpId {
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

fn bucket(state: &mut State, op: cellule_logic::OpId, position: u64) -> Vec<Effect> {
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
    // A duplicate completion cannot release a waiter or relabel its proof.
    assert!(on_event(
        &mut state,
        Event::DurableReached {
            op: low,
            result: Ok(10),
            source: ProofSource::Fleet,
        },
    )
    .is_empty());
    assert_eq!(state.gate_outcomes(), Default::default());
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
    let outcomes = state.gate_outcomes();
    assert_eq!(outcomes.bucket.accepted, 3);
    assert_eq!(outcomes.bucket.released_outputs, 3);
    assert_eq!(outcomes.fleet, Default::default());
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
    assert_eq!(state.gate_outcomes().bucket.accepted, 4);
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
        let outcomes = state.gate_outcomes();
        assert_eq!(outcomes.bucket.rejected, 2);
        assert_eq!(outcomes.bucket.refused_outputs, 1);
        assert_eq!(outcomes.unknown, Default::default());
        state.validate().unwrap();
    }
}
