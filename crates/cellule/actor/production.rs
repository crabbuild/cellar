// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified for Cellule.

//! The production selector for the Actor execution domain.

use super::*;
use futures_util::{FutureExt as _, StreamExt as _};

fn bucket_position(completed: &CompletedEffect) -> Option<u64> {
    match completed.event {
        Event::DurableReached {
            result: Ok(position),
            source: cellule_logic::ProofSource::Bucket,
            ..
        } => Some(position),
        _ => None,
    }
}

/// Drain only already-ready bucket waiters. A high position can cover lower
/// positions in the same turn. Stop at any other completion (including failure)
/// and bound the batch so timers and messages retain their turn.
fn collect_bucket_proofs(
    ready: &mut Vec<CompletedEffect>,
    first: CompletedEffect,
    mut next: impl FnMut() -> Option<CompletedEffect>,
) {
    const READY_PROOFS: usize = 32;
    ready.push(first);
    while ready.len() < READY_PROOFS {
        let Some(event) = next() else { break };
        let stop = bucket_position(&event).is_none();
        ready.push(event);
        if stop {
            break;
        }
    }
    // Descending positions, then the first unrelated completion. Stable
    // sorting preserves the original order at equal positions.
    ready.sort_by_key(|event| std::cmp::Reverse(bucket_position(event)));
}

impl Actor {
    pub(super) fn ensure_owner(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.host_services.accepts_work()
                && Arc::ptr_eq(&self.host_services, &crate::asyncrt::services()),
            "actor belongs to another or closed execution domain"
        );
        Ok(())
    }

    /// Run on a caller-owned core executor while effects use the domain's
    /// host executor. The caller retains the task result and fencing receiver
    /// and decides how its application responds to either outcome.
    #[cfg(not(cellule_internal_tests))]
    pub fn spawn(
        self,
        domain: &crate::asyncrt::ExecutionDomain,
        core_executor: &tokio::runtime::Handle,
        rx: mpsc::UnboundedReceiver<Message>,
    ) -> anyhow::Result<crate::asyncrt::TaskHandle<anyhow::Result<()>>> {
        anyhow::ensure!(
            Arc::ptr_eq(&self.host_services, &domain.services()),
            "actor belongs to another execution domain"
        );
        Ok(domain.spawn_on(core_executor, self.run(rx))?)
    }

    /// Runs the production start-select-step loop.
    ///
    /// This selector stays unbiased because production permits every
    /// ready-input order. Direct callers can use [`Actor::start`] and
    /// [`Actor::step`] without this raw Tokio select.
    pub async fn run(self, rx: mpsc::UnboundedReceiver<Message>) -> anyhow::Result<()> {
        let services = self.host_services.clone();
        let result = self.run_open(rx).await;
        if !services.accepts_work() && Arc::ptr_eq(&services, &crate::asyncrt::services()) {
            // Abort cannot interrupt a poll already in progress. Preserve the
            // owning task's cancellation result instead of returning a normal
            // task completion or turning closure into a core failure.
            return std::future::pending().await;
        }
        result
    }

    async fn run_open(mut self, mut rx: mpsc::UnboundedReceiver<Message>) -> anyhow::Result<()> {
        self.ensure_owner()?;
        let mut effects = FuturesUnordered::new();
        let mut delays = DelayQueue::new();
        let mut timer_slots = TimerSlots::<delay_queue::Key>::default();
        let mut out = StepOutput::default();
        let mut ready = Vec::new();
        self.try_start(&mut out)?;
        drain_step_output(&mut out, &mut effects, &mut delays, &mut timer_slots)?;
        loop {
            crate::asyncrt::select! {
                message = rx.recv() => {
                    let Some(message) = message else {
                        break;
                    };
                    self.try_step(ActorInput::Message(message), &mut out)?;
                }
                Some(completed) = effects.next(), if !effects.is_empty() => {
                    if bucket_position(&completed).is_some() {
                        collect_bucket_proofs(&mut ready, completed, || effects.next().now_or_never().flatten());
                        for event in ready.drain(..) {
                            self.try_step(ActorInput::Completed(event), &mut out)?;
                            drain_step_output(&mut out, &mut effects, &mut delays, &mut timer_slots)?;
                        }
                    } else {
                        self.try_step(ActorInput::Completed(completed), &mut out)?;
                    }
                }
                Some(expired) = delays.next(), if !delays.is_empty() => {
                    let arm = expired.into_inner();
                    if let Some(timer) = effects::ready_timer(arm, &mut delays, &mut timer_slots, crate::asyncrt::mono_ms()) {
                        self.try_step(ActorInput::TimerFired(timer), &mut out)?;
                    }
                }
            }
            drain_step_output(&mut out, &mut effects, &mut delays, &mut timer_slots)?;
        }
        Ok(())
    }
}

#[cfg(test)]
#[test]
fn bucket_batch_orders_highest_first_and_stops_at_a_failure() {
    let proof = |op, result| {
        CompletedEffect::plain(Event::DurableReached {
            op,
            result,
            source: cellule_logic::ProofSource::Bucket,
        })
    };
    let mut queued = [
        proof(2, Ok(8)),
        proof(3, Ok(8)),
        proof(4, Err(Failure::Ambiguous)),
        proof(5, Ok(9)),
    ]
    .into_iter();
    let mut batch = Vec::new();
    collect_bucket_proofs(&mut batch, proof(1, Ok(4)), || queued.next());
    assert_eq!(
        batch
            .iter()
            .map(|event| match event.event {
                Event::DurableReached { op, .. } => op,
                _ => unreachable!(),
            })
            .collect::<Vec<_>>(),
        [2, 3, 1, 4]
    );
    assert_eq!(queued.len(), 1);
}
