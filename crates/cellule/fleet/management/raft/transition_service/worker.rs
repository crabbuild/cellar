// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::super::poll_backoff::PollBackoff;
use super::*;
use std::collections::BTreeMap;

pub(super) struct Work {
    control: RaftFleetControl,
    pub(super) options: RaftFleetTransitionServiceOptions,
    lease: ControlServiceLease,
    stop: watch::Receiver<bool>,
    status: watch::Sender<RaftFleetTransitionServiceStatus>,
    finished: watch::Sender<bool>,
    pub(super) local: BTreeMap<GroupHistory, RaftFleetTransitionChildStep>,
    pub(super) initialized: Vec<GroupHistory>,
    // At most this plan's two parents. New operations and restarted workers
    // revalidate retirement instead of inheriting another owner's success.
    pub(super) quiesced: Vec<GroupHistory>,
    cursor: usize,
    operation: Option<[u8; 16]>,
    budget: TurnBudget,
}

/// Preparing, capturing, installing and verifying all read the same parents, so
/// a budget that one step needed also serves the operation's later steps.
#[derive(Default)]
struct TurnBudget {
    expired: u32,
}

impl TurnBudget {
    fn timeout(&self, configured: Duration) -> Duration {
        configured
            .saturating_mul(1 << self.expired.min(16))
            .min(Turn::MAX)
    }

    fn observe(&mut self, turn: &Turn<'_>) {
        if turn.remaining().is_err() {
            self.expired = self.expired.saturating_add(1);
        }
    }
}

#[derive(PartialEq, Eq)]
struct Progress {
    operation: Option<[u8; 16]>,
    phase: Option<TransitionPhase>,
    local: BTreeMap<GroupHistory, RaftFleetTransitionChildStep>,
    initialized: usize,
    quiesced: usize,
}

impl Work {
    pub(super) fn new(
        control: RaftFleetControl,
        options: RaftFleetTransitionServiceOptions,
        lease: ControlServiceLease,
        stop: watch::Receiver<bool>,
        status: watch::Sender<RaftFleetTransitionServiceStatus>,
        finished: watch::Sender<bool>,
    ) -> Self {
        Self {
            control,
            options,
            lease,
            stop,
            status,
            finished,
            local: BTreeMap::new(),
            initialized: Vec::new(),
            quiesced: Vec::new(),
            cursor: 0,
            operation: None,
            budget: TurnBudget::default(),
        }
    }

    pub(super) async fn run(mut self) {
        let _done = ControlServiceCompletion::new(self.finished.clone());
        let mut requested_stop = self.stop.clone();
        let mut node_stop = self.lease.stop_receiver();
        let mut backoff = PollBackoff::default();
        self.status.send_modify(|s| s.running = true);
        loop {
            if *self.stop.borrow() || *node_stop.borrow() {
                break;
            }
            let control = self.control.clone();
            let before = self.progress();
            let result = crate::asyncrt::select! {
                _ = requested_stop.changed() => break,
                _ = node_stop.changed() => break,
                result = Box::pin(self.turn(&control)) => result,
            };
            self.status.send_modify(|s| {
                s.rounds = s.rounds.saturating_add(1);
                match result {
                    Ok(()) => {
                        s.last_failure = None;
                        s.consecutive_failures = 0;
                    }
                    Err(error) => {
                        s.needs_operator = matches!(
                            error.code,
                            RaftFleetFailureCode::InvalidInput
                                | RaftFleetFailureCode::PayloadConflict
                                | RaftFleetFailureCode::Forbidden
                                | RaftFleetFailureCode::Unsupported
                        );
                        s.last_failure = Some(error);
                        s.consecutive_failures = s.consecutive_failures.saturating_add(1);
                    }
                }
            });
            if self.status.borrow().needs_operator {
                break;
            }
            let failures = self.status.borrow().consecutive_failures;
            let delay = backoff.delay(
                self.progress() != before,
                failures,
                self.options.interval,
                self.options.retry_max_interval,
            );
            let Ok(now) = self.control.domain.mono_ms() else {
                break;
            };
            let Ok(timer) = self
                .control
                .domain
                .sleep_until(now.saturating_add(delay.as_millis() as u64))
            else {
                break;
            };
            crate::asyncrt::select! {
                _ = requested_stop.changed() => break,
                _ = node_stop.changed() => break,
                _ = timer => (),
            }
        }
        self.status.send_modify(|s| s.running = false);
        // Registry admission outlives every callback future. Entered install
        // and pre-copy jobs keep their separate physical owners after this join.
        drop(self.lease);
    }

    fn progress(&self) -> Progress {
        Progress {
            operation: self.operation,
            phase: self.status.borrow().phase,
            local: self.local.clone(),
            initialized: self.initialized.len(),
            quiesced: self.quiesced.len(),
        }
    }

    async fn turn(&mut self, control: &RaftFleetControl) -> Result<()> {
        let budget = self.budget.timeout(self.options.turn_timeout);
        let turn = Turn::new(&control.domain, budget)?;
        let result = Box::pin(self.advance(control, &turn)).await;
        self.budget.observe(&turn);
        result
    }

    async fn advance(&mut self, control: &RaftFleetControl, turn: &Turn<'_>) -> Result<()> {
        let Some(active) = control
            .catalog
            .active_transition_execution(&control.namespaces, turn.remaining()?)
            .await?
        else {
            self.select(None);
            return Ok(());
        };
        let directory = active.directory;
        let consent = active.consent;
        let transition = active.transition;
        self.select(Some(consent.identity.operation));
        if transition.plan.digest() != consent.plan
            || transition.request.principal != consent.identity.principal
        {
            return Err(FleetCatalogError::PayloadConflict.into());
        }
        let phase = transition.journal.as_ref().map(|j| j.phase());
        self.status.send_modify(|s| s.phase = phase);
        let (parents, children) = directory
            .transition_routes(&transition.plan)
            .map_err(FleetCatalogError::from)?;
        if parents.is_empty() || parents.len() > 2 || children.is_empty() || children.len() > 2 {
            return Err(RaftFleetFailure::invalid(
                "transition service supports binary split/merge",
            ));
        }
        let context = actions::Context {
            control,
            directory,
            consent: &consent,
            transition: &transition,
            parents: &parents,
            children: &children,
        };
        let index = self.cursor;
        self.cursor = self.cursor.wrapping_add(1);
        let local = Box::pin(actions::local(&context, self, index, turn)).await;
        let coordinated = if self.options.coordinate {
            Box::pin(actions::coordinate(&context, self, index, turn)).await
        } else {
            Ok(())
        };
        coordinated.and(local)
    }

    fn select(&mut self, operation: Option<[u8; 16]>) {
        if self.operation == operation {
            return;
        }
        self.operation = operation;
        self.local.clear();
        self.initialized.clear();
        self.quiesced.clear();
        self.cursor = 0;
        self.budget = TurnBudget::default();
        self.status.send_modify(|s| {
            s.operation_id = operation.map(hex::encode);
            s.phase = None;
            s.last_action = None;
            s.last_failure = None;
            s.consecutive_failures = 0;
        });
    }

    pub(super) fn action(&self, action: &'static str) {
        self.status.send_modify(|s| s.last_action = Some(action));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expired_turns_double_the_next_budget_up_to_the_catalog_limit() {
        let after = |expired, configured| TurnBudget { expired }.timeout(configured);
        let configured = Duration::from_secs(5);
        assert_eq!(
            [0, 1, 2, 3, 4].map(|expired| after(expired, configured).as_secs()),
            [5, 10, 20, 40, 60]
        );
        assert_eq!(after(16, Duration::from_millis(1)), Turn::MAX);
        assert_eq!(after(u32::MAX, Turn::MAX), Turn::MAX);
    }
}
