// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! At most one archive CAS and one private SQL group in flight. The
//! publication is joined even on helper failure. Later results (including
//! reads) are discarded if their predecessor cannot be proven.

use super::{
    asyncrt, capacity,
    operations::{Control, Metrics},
    Answer, Job, Permit, Work, Working, CAPACITY,
};
use anyhow::{ensure, Result};
use cellar_pglite::{Command, Outcome};
use std::sync::{atomic::Ordering, Arc};
use tokio::sync::{mpsc, oneshot};

#[derive(Default)]
pub(super) struct Batch {
    pub jobs: Vec<Job>,
    pub control: Option<Control>,
    pub barrier: Option<oneshot::Sender<()>>,
}

impl Batch {
    pub fn bounded(&self) -> bool {
        self.control.is_some() || self.barrier.is_some()
    }

    pub fn ready(&mut self, mut first: Work, queue: &mut mpsc::Receiver<Work>, limit: usize) {
        loop {
            match first {
                Work::Execute(job) => self.jobs.push(job),
                Work::Control(command) => {
                    self.control = Some(command);
                    break;
                }
                Work::Drain(reply) => {
                    self.barrier = Some(reply);
                    break;
                }
            }
            if self.jobs.len() >= limit {
                break;
            }
            let Ok(item) = queue.try_recv() else {
                break;
            };
            first = item;
        }
    }

    /// Only collect while the prior proof is pending. Its completion
    /// cancels this wait without losing jobs already removed from the queue.
    pub async fn gather(&mut self, queue: &mut mpsc::Receiver<Work>, target: usize, limit: usize) {
        while !self.bounded() && self.jobs.len() < target.min(limit) {
            let Some(first) = queue.recv().await else {
                break;
            };
            self.ready(first, queue, limit);
            if self
                .jobs
                .iter()
                .any(|job| job.deadline <= asyncrt::mono_ms().saturating_add(2))
            {
                break;
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Controller {
    per_request: u64,
    publish: u64,
    bytes_per_request: u64,
}

impl Controller {
    pub fn sample(&mut self, execution: u64, n: usize, publication: u64, wal_bytes: u64) {
        let smooth = |old: u64, new: u64| {
            if old == 0 {
                new
            } else {
                old.saturating_mul(3).saturating_add(new) / 4
            }
        };
        self.per_request = smooth(self.per_request, execution / (n.max(1) as u64));
        self.publish = smooth(self.publish, publication);
        self.bytes_per_request =
            smooth(self.bytes_per_request, wal_bytes.div_ceil(n.max(1) as u64));
    }

    /// Bound even a burst already queued when the preceding proof completes.
    /// These estimates control scheduling only. Eligibility is always checked
    /// against the actual captured bytes and every transaction still commits
    /// synchronously. A large individual transaction can use the archive.
    pub fn limit(&self, under_pressure: bool) -> usize {
        // When publication is slower than a short SQL batch, forcing
        // smaller batches under pressure adds more publications to the
        // bottleneck. Use up to one publication interval, still capped
        // by the normal execution budget and the independent WAL limit.
        let budget = if under_pressure {
            self.publish.clamp(4000, 8000)
        } else {
            8000
        };
        (budget / self.per_request.max(1))
            .min(super::fleet::PEER_BYTES / self.bytes_per_request.max(1))
            .clamp(1, CAPACITY as u64) as usize
    }

    pub fn target(&self) -> usize {
        // Hide roughly one publication behind execution. Leave capacity
        // for the pending group. A lone client never incurs a fill timer.
        self.publish
            .div_ceil(self.per_request.max(1))
            .clamp(1, (CAPACITY / 2) as u64) as usize
    }
}

type Waiter = (Permit, oneshot::Sender<Result<Answer>>);

#[derive(Default)]
pub(super) struct Executed {
    replies: Vec<(Waiter, Answer)>,
    pub rebuild: bool,
    pub micros: u64,
}

impl Executed {
    pub fn release(&mut self) {
        for ((permit, reply), answer) in self.replies.drain(..) {
            drop(permit);
            let _ = reply.send(Ok(answer));
        }
    }

    pub fn len(&self) -> usize {
        self.replies.len()
    }

    fn issue(
        &mut self,
        work: &mut Working,
        metrics: &Metrics,
        commands: Vec<Command>,
        waiters: Vec<Waiter>,
    ) -> Result<()> {
        if commands.is_empty() {
            return Ok(());
        }
        let start = asyncrt::mono_us();
        let mut ticket = work.db.position().ticket;
        let responses = work.db.call_group(commands)?;
        let stages = &metrics.stages;
        stages.exchange.finish(start);
        stages
            .issued
            .fetch_add(responses.len() as u64, Ordering::Relaxed);
        let mut waiters = waiters.into_iter();
        for response in responses {
            let timing = response.timing;
            stages.helper.record(timing.helper_us);
            stages.sql.record(timing.sql_us);
            stages.commit.record(timing.commit_us);
            stages.quota.record(timing.quota_us);
            stages
                .scans
                .fetch_add(u64::from(timing.full_scan), Ordering::Relaxed);
            let result = response.result;
            self.rebuild = matches!(result, Outcome::Refused { rebuild: true, .. });
            let after = match &result {
                Outcome::Applied { position, .. } => position.ticket,
                _ => ticket,
            };
            let write = (after > ticket).then_some(after);
            let observed = (write.is_none() && after > 0).then_some(after);
            ticket = after;
            let waiter = waiters
                .next()
                .ok_or_else(|| anyhow::anyhow!("unexpected helper result"))?;
            self.replies.push((
                waiter,
                Answer {
                    result,
                    write,
                    observed,
                },
            ));
        }
        ensure!(
            self.rebuild || waiters.len() == 0,
            "incomplete PostgreSQL group"
        );
        for (_, reply) in waiters {
            let _ = reply.send(Err(crate::engine_api::CellOverloaded.into()));
        }
        Ok(())
    }
}

pub(super) async fn execute(
    mut work: Working,
    jobs: Vec<Job>,
    metrics: Arc<Metrics>,
) -> Result<(Working, Executed)> {
    if jobs.is_empty() {
        return Ok((work, Executed::default()));
    }
    asyncrt::blocking(move || {
        let start = asyncrt::mono_us();
        let mut executed = Executed::default();
        let all_queries = jobs.iter().all(|j| matches!(j.command, Command::Query(_)));
        let mut commands = Vec::with_capacity(jobs.len());
        let mut waiters = Vec::with_capacity(jobs.len());
        let mut writable = None;
        for job in jobs {
            let Some(Job {
                permit,
                command,
                reply,
                queued_us,
                ..
            }) = job.claim(&metrics)
            else {
                continue;
            };
            if executed.rebuild {
                let _ = reply.send(Err(crate::engine_api::CellOverloaded.into()));
                continue;
            }
            metrics.stages.queue.finish(queued_us);
            let mutating = matches!(&command, Command::Script { .. })
                || matches!(&command,Command::Query(q) if !q.read_only);
            if mutating && writable.is_none() {
                writable = Some(capacity::admit_write(work.root.path(), work.limits)?);
            }
            if mutating && writable == Some(false) {
                executed.replies.push((
                    (permit, reply),
                    Answer {
                        result: Outcome::Refused {
                            code: "53100".into(),
                            message: "PostgreSQL free space floor reached".into(),
                            rebuild: false,
                        },
                        write: None,
                        observed: None,
                    },
                ));
                continue;
            }
            commands.push(command);
            waiters.push((permit, reply));
            if !all_queries {
                executed.issue(
                    &mut work,
                    &metrics,
                    std::mem::take(&mut commands),
                    std::mem::take(&mut waiters),
                )?;
            }
        }
        executed.issue(&mut work, &metrics, commands, waiters)?;
        executed.micros = asyncrt::mono_us().saturating_sub(start);
        anyhow::Ok((work, executed))
    })
    .await?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queued_bursts_respect_execution_and_wal_budgets() {
        let mut sizing = Controller::default();
        assert_eq!(sizing.limit(false), CAPACITY);
        sizing.sample(8000, 4, 400, 128);
        assert_eq!(sizing.limit(false), 4);
        assert_eq!(sizing.limit(true), 2);
        sizing.sample(8000, 4, 400, super::super::fleet::PEER_BYTES * 8);
        assert_eq!(sizing.limit(false), 1);
        for _ in 0..48 {
            sizing.sample(200, 2, 400, 500);
        }
        assert_eq!(sizing.limit(false), CAPACITY);
    }

    #[test]
    fn slow_publication_can_fill_a_bounded_group_under_pressure() {
        for (cost, expected) in [(500, 2), (6000, 3), (9000, 4), (100000, 4)] {
            let mut sizing = Controller::default();
            sizing.sample(8000, 4, cost, 16 * 1024);
            assert_eq!(sizing.limit(true), expected);
            assert_eq!(sizing.limit(false), 4);
        }
        let mut large = Controller::default();
        large.sample(8000, 4, 9000, 4 * super::super::fleet::PEER_BYTES);
        assert_eq!(large.limit(true), 1);
    }

    #[test]
    fn grouping_follows_relative_cost_and_is_bounded() {
        let mut controller = Controller::default();
        assert_eq!(controller.target(), 1);
        controller.sample(1000, 2, 1900, 1024);
        assert_eq!(controller.target(), 4);
        controller.sample(200, 1, 100000, 128);
        assert_eq!(controller.target(), CAPACITY / 2);
        for _ in 0..64 {
            controller.sample(5000, 1, 20, 512);
        }
        assert_eq!(controller.target(), 1);
    }
}
