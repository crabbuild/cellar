// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use cellule_logic::Timer;

#[tokio::test]
async fn far_future_timer_is_bounded_without_firing_early_or_reviving_displaced_arms() {
    let mut delays = DelayQueue::new();
    let mut slots = TimerSlots::default();
    let timer = Timer::CellAlarm {
        cell: "future".into(),
        generation: 1,
    };
    let (arm, _) = TimerSlots::default().arm(timer.clone(), u64::MAX, ());
    assert_eq!(
        timer_delay(&arm, 0).as_millis(),
        u128::from(TIMER_CHECKPOINT_MS)
    );
    let key = delays.insert(arm.clone(), timer_delay(&arm, 0));
    slots.install(&arm, key);
    // Simulate a checkpoint being removed from DelayQueue's wheel.
    delays.remove(&key);
    assert!(ready_timer(arm.clone(), &mut delays, &mut slots, TIMER_CHECKPOINT_MS).is_none());
    assert_eq!(delays.len(), 1);
    let current = slots.fire(&arm.slot, arm.ordinal).unwrap();
    delays.remove(&current);
    assert!(ready_timer(arm.clone(), &mut delays, &mut slots, u64::MAX).is_none());
    assert!(delays.is_empty(), "an already-displaced arm was revived");
    let key = delays.insert(arm.clone(), timer_delay(&arm, u64::MAX));
    slots.install(&arm, key);
    delays.remove(&key);
    assert_eq!(
        ready_timer(arm, &mut delays, &mut slots, u64::MAX),
        Some(timer)
    );
    assert!(delays.is_empty());
}

#[cfg(not(cellule_internal_tests))]
#[tokio::test]
async fn closing_with_a_detached_effect_does_not_panic_or_report_completion() {
    use futures_util::FutureExt;

    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut out = StepOutput::default();
    domain
        .run(async { out.spawn_detached(std::future::pending()) })
        .await
        .unwrap();
    domain.shutdown().await;

    // Exercise the last poll after cancellation wins the race with the
    // actor. A cancelled restore or durability wait supplies no proof.
    let Some(EffectJob::Spawn(effect)) = out.effects.pop() else {
        panic!("missing effect");
    };
    assert!(effect.now_or_never().is_none());
}

#[cfg(not(cellule_internal_tests))]
#[tokio::test]
async fn closure_during_a_step_refuses_detached_work_at_drain() {
    let domain = crate::asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut out = StepOutput::default();
    domain
        .run(async {
            domain.close();
            out.spawn_detached(std::future::pending());
            assert!(drain_step_output(
                &mut out,
                &mut FuturesUnordered::new(),
                &mut DelayQueue::new(),
                &mut TimerSlots::default(),
            )
            .is_err());
        })
        .await
        .unwrap();
    domain.shutdown().await;
}
