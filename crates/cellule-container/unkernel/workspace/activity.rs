// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Track manager calls at the provider boundary, including futures dropped
//! while queued. No tenant, operation argument or result bytes are recorded.
use super::WorkspaceFenced;
use cellule::{
    asyncrt,
    sdk::{
        containers::LinuxRuntimeLoad,
        linux_sandbox::{Outcome, Reply},
    },
};
use std::{sync::Mutex, time::Instant};

pub(super) struct Activity<'a> {
    metrics: &'a Mutex<LinuxRuntimeLoad>,
    start: Instant,
    outcome: End,
}

enum End {
    Success,
    Nonzero,
    Fenced,
    Error,
    Dropped,
}

impl<'a> Activity<'a> {
    pub(super) fn begin(metrics: &'a Mutex<LinuxRuntimeLoad>) -> Self {
        let start = asyncrt::instant();
        let mut load = metrics.lock().unwrap();
        load.sandbox_in_flight = load.sandbox_in_flight.saturating_add(1);
        Self {
            metrics,
            start,
            outcome: End::Dropped,
        }
    }

    pub(super) fn finish(mut self, result: &anyhow::Result<Reply>) {
        self.outcome = match result {
            Ok(reply) if matches!(&reply.result, Outcome::Executed { exit_code, .. } if *exit_code != 0) => {
                End::Nonzero
            }
            Ok(_) => End::Success,
            Err(error) if error.is::<WorkspaceFenced>() => End::Fenced,
            Err(_) => End::Error,
        };
    }
}

impl Drop for Activity<'_> {
    fn drop(&mut self) {
        // Cancellation can drop the future after its execution domain exits.
        // The captured monotonic instant still measures that entire lifetime.
        let elapsed = self.start.elapsed();
        let mut load = self.metrics.lock().unwrap();
        load.sandbox_in_flight -= 1;
        load.sandbox_finished = load.sandbox_finished.saturating_add(1);
        load.sandbox_elapsed_us = load
            .sandbox_elapsed_us
            .saturating_add(elapsed.as_micros() as u64);
        let count = match self.outcome {
            End::Success => return,
            End::Nonzero => &mut load.sandbox_nonzero,
            End::Fenced => &mut load.sandbox_fenced,
            End::Error => &mut load.sandbox_errors,
            End::Dropped => &mut load.sandbox_dropped,
        };
        *count = count.saturating_add(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn dropped_and_failed_calls_leave_distinct_counts() {
        let metrics = Mutex::new(LinuxRuntimeLoad::default());
        let domain = asyncrt::ExecutionDomain::new(tokio::runtime::Handle::current());
        let abandoned = domain
            .run(async {
                let pending = Activity::begin(&metrics);
                Activity::begin(&metrics).finish(&Err(WorkspaceFenced.into()));
                Activity::begin(&metrics).finish(&Err(anyhow::anyhow!("fixture")));
                pending
            })
            .await
            .unwrap();
        domain.shutdown().await;
        drop(domain);
        assert_eq!(metrics.lock().unwrap().sandbox_in_flight, 1);
        drop(abandoned);
        let load = metrics.lock().unwrap();
        assert_eq!(load.sandbox_in_flight, 0);
        assert_eq!(load.sandbox_finished, 3);
        assert_eq!(load.sandbox_fenced, 1);
        assert_eq!(load.sandbox_errors, 1);
        assert_eq!(load.sandbox_dropped, 1);
        assert_eq!(load.sandbox_nonzero, 0);
    }
}
