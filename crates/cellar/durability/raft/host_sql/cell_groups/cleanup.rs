// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Keep resolved producer custody on SQL while physical cleanup progresses.

use super::super::cleanup_task::CleanupTask;
use super::*;
use crate::raft::cell_groups::CellActivationFence;
use crate::raft::execution::{CellPrivateRetirement, ReceiptSettlementReconciliation};
use cellar_logic::cell_group::CellVersion;
use std::task::{Context, Poll, Waker};

enum Settlement {
    Finished {
        receipt: Box<CellCommittedReceipt>,
        fence: Box<CellActivationFence>,
        started: Box<CellActivationFence>,
        maintenance: bool,
    },
    Binding(ReceiptSettlementReconciliation),
    Reconciled {
        resolution: CellReconciliation,
        expected: Option<CellVersion>,
        started: Box<CellActivationFence>,
        maintenance: bool,
    },
}

impl Settlement {
    // Dispatch normally settles by observing a reconciled receipt. A later
    // receipt may prove completion but cannot validate this frozen writer.
    fn writer_fence(&self, executor: &CellPrivateExecutor) -> Option<CellActivationFence> {
        let fence = match self {
            Self::Finished {
                receipt,
                fence,
                maintenance: false,
                ..
            } if executor.can_park(&receipt.version) => (**fence).clone(),
            Self::Reconciled {
                resolution: CellReconciliation::Committed(receipt),
                expected: Some(expected),
                started,
                maintenance: false,
            } if expected == &receipt.version && executor.can_park(expected) => {
                started.advanced(expected)?
            }
            _ => return None,
        };
        fence.current().then_some(fence)
    }

    fn action(&self) -> &'static str {
        match self {
            Self::Finished { .. } => "finish",
            Self::Binding(..) => "finish-binding",
            Self::Reconciled { .. } => "reconcile",
        }
    }

    fn complete(
        self,
        cell: CellHistory,
        prepared: CellSqlPrepared,
        activation: Option<RpcActivation>,
        cache: &RpcCache,
        at: u64,
    ) -> SqlReply {
        match self {
            Self::Finished {
                receipt,
                fence,
                started,
                maintenance,
            } => {
                if let Some(mut activation) = activation {
                    activation.fence = *fence;
                    activation.committed(&receipt.receipt);
                    cache.put(cell, activation, at)?;
                } else {
                    let committed = maintenance.then_some(&receipt.version);
                    cache.settle_maintenance(&cell, &started, committed)?;
                }
                Ok(CellSqlOutcome::Receipt(Box::new(CellSqlReceipt {
                    receipt: *receipt,
                    _retention: OutputRetention::Sql {
                        _bytes: prepared._bytes,
                    },
                })))
            }
            Self::Binding(resolution) => {
                if let Some(activation) = activation {
                    activation.close()?;
                    return Err(ExecutionError::Invalid(
                        "binding settlement opened an activation",
                    ));
                }
                Ok(match resolution {
                    ReceiptSettlementReconciliation::Observed(proof) => CellSqlOutcome::Queried(
                        CellSqlQueryResult::receipt_settlement(*proof, prepared._bytes),
                    ),
                    ReceiptSettlementReconciliation::Excluded => {
                        CellSqlOutcome::Reconciled(CellSqlReconciliation::NotCommitted)
                    }
                })
            }
            Self::Reconciled {
                resolution,
                expected,
                started,
                maintenance,
            } => {
                if activation.is_none() {
                    let committed = match &resolution {
                        CellReconciliation::Committed(receipt)
                            if maintenance && expected.as_ref() == Some(&receipt.version) =>
                        {
                            Some(&receipt.version)
                        }
                        _ => None,
                    };
                    cache.settle_maintenance(&cell, &started, committed)?;
                }
                if let Some(mut activation) = activation {
                    // A later image/term cannot show this native instance still
                    // matches. Cache admission rechecks its current live fence.
                    let fence = match &resolution {
                        CellReconciliation::Committed(receipt)
                            if expected.as_ref() == Some(&receipt.version) =>
                        {
                            activation.fence.advanced(&receipt.version)
                        }
                        _ => None,
                    };
                    if let Some(fence) = fence {
                        activation.fence = fence;
                        if let CellReconciliation::Committed(receipt) = &resolution {
                            activation.committed(&receipt.receipt);
                        }
                        cache.put(cell, activation, at)?;
                    } else {
                        activation.close()?;
                    }
                }
                let resolution = match resolution {
                    CellReconciliation::Committed(receipt) => {
                        CellSqlReconciliation::Committed(Box::new(CellSqlReceipt {
                            receipt: *receipt,
                            _retention: OutputRetention::Sql {
                                _bytes: prepared._bytes,
                            },
                        }))
                    }
                    CellReconciliation::NotCommitted => CellSqlReconciliation::NotCommitted,
                    CellReconciliation::Refused(failure) => CellSqlReconciliation::Refused(failure),
                };
                Ok(CellSqlOutcome::Reconciled(resolution))
            }
        }
    }
}

// The one-entry queue is reusable after dequeue; physical users still retain
// the shared progress lane, as ApplyTasks does, and the original producer bank.
pub(super) enum Reservation {
    Ordinary {
        _permit: tokio::sync::OwnedSemaphorePermit,
    },
    Progress {
        _lane: Arc<tokio::sync::OwnedSemaphorePermit>,
    },
}

impl From<WorkerReservation> for Reservation {
    fn from(slot: WorkerReservation) -> Self {
        match slot {
            WorkerReservation::Ordinary { _permit } => Self::Ordinary { _permit },
            WorkerReservation::Progress { _lane, _queue } => {
                drop(_queue);
                Self::Progress { _lane }
            }
        }
    }
}

enum Release {
    Close(Box<crate::raft::execution::CellPrivateCleanup>),
    Retire(Box<CellPrivateRetirement>),
}

impl super::super::cleanup_task::CleanupWork for Release {
    type Output = ();

    fn finish(self) -> Result<(), ExecutionError> {
        self.finish_observed(None)
    }

    fn finish_observed(
        self,
        performance: Option<&std::sync::Arc<crate::raft::performance::Registry>>,
    ) -> Result<(), ExecutionError> {
        match self {
            Self::Close(work) => work.finish_observed(performance),
            Self::Retire(work) => work.finish_observed(performance),
        }
    }
}

type IdleWriter = Option<Box<crate::raft::execution::WarmCellWriter>>;

pub(super) struct Retiring {
    // Join also on unwinding, before activation, lease, bytes or lane drop.
    task: CleanupTask<Release>,
    candidate: IdleWriter,
    cleanup_timer: crate::raft::performance::Timer,
    pub(super) cell: CellHistory,
    prepared: CellSqlPrepared,
    activation: Option<RpcActivation>,
    settlement: Settlement,
    reply: oneshot::Sender<SqlReply>,
    timer: crate::raft::performance::Timer,
    at: u64,
    waker: Waker,
    _lease: CellLease,
    _slot: Reservation,
}

impl Retiring {
    fn finish(
        mut self,
        cache: &RpcCache,
        cleaned: Result<(), ExecutionError>,
        idle: Option<&mut IdleWriter>,
        closure: rpc::Closure,
    ) -> Result<(), ExecutionError> {
        let action = self.settlement.action();
        self.cleanup_timer.finish(cleaned.is_ok());
        let mut result = match cleaned {
            Ok(()) => self.settlement.complete(
                self.cell,
                self.prepared,
                self.activation.take(),
                cache,
                self.at,
            ),
            Err(error) => {
                if let Some(activation) = self.activation.take() {
                    if let Err(close) = activation.close() {
                        tracing::error!(%close, "failed to close activation after private cleanup failure");
                    }
                }
                Err(error)
            }
        };
        if let Some(candidate) = self.candidate {
            if let Some(slot) =
                idle.filter(|slot| slot.is_none() && result.is_ok() && !self.reply.is_closed())
            {
                *slot = Some(candidate);
            } else if let Err(error) = candidate.close() {
                result = Err(error);
            }
        }
        if let Err(error) = &result {
            tracing::trace!(target: "cellar::raft::sql_publish", action, ?error,
                "private publication cleanup failed");
        }
        // Deliver the original typed failure to its waiter. Shutdown also
        // reports failures even when that waiter has already disappeared.
        let closed = result.as_ref().map(|_| ()).map_err(|error| {
            crate::raft::execution::storage(anyhow::anyhow!("private cleanup completion: {error}"))
        });
        self.timer.finish(result.is_ok());
        // The receiver may run immediately inside send's wake. Physical
        // cleanup is joined here; return the writer and progress-lane custody
        // before making its settlement visible, not when this frame returns.
        // The result keeps its independently charged output bytes until drop.
        drop(self.task);
        drop(self._lease);
        drop(self._slot);
        if matches!(closure, rpc::Closure::Graceful) {
            let _ = self.reply.send(result);
        }
        closed
    }

    pub(super) fn close(
        mut self,
        cache: &RpcCache,
        closure: rpc::Closure,
    ) -> Result<(), ExecutionError> {
        let result = self.task.join(&self.waker);
        self.finish(cache, result, None, closure)
    }
}

enum Prepared {
    Pending,
    Retained,
    Cleanup(Box<(Pending, Settlement, CellPrivateRetirement)>),
}

pub(super) struct Completion {
    pub(super) reply: oneshot::Sender<SqlReply>,
    pub(super) slot: WorkerReservation,
    pub(super) timer: crate::raft::performance::Timer,
    pub(super) at: u64,
}

impl Cells {
    fn prepare_settlement(
        &mut self,
        cell: &CellHistory,
        action: Action,
    ) -> Result<Prepared, ExecutionError> {
        if self.retiring.iter().any(|frame| &frame.cell == cell) {
            return Err(ExecutionError::Busy);
        }
        let pending = self
            .pending
            .get_mut(cell)
            .ok_or(ExecutionError::Uncertain)?;
        let (settlement, retirement) = match action {
            Action::Finish(authority) => {
                let fence = Box::new(authority.activation_fence());
                let executor = pending.producer.command()?;
                let started = Box::new(executor.rpc_activation_fence());
                let maintenance = executor.pending_binding_maintenance();
                let (receipt, retirement) = executor.finish_for_cleanup(*authority)?;
                (
                    Settlement::Finished {
                        receipt: Box::new(receipt),
                        fence,
                        started,
                        maintenance,
                    },
                    retirement,
                )
            }
            Action::FinishReceiptSettlement(authority) => {
                let (proof, retirement) = pending
                    .producer
                    .command()?
                    .finish_receipt_settlement(*authority)?;
                (
                    Settlement::Binding(ReceiptSettlementReconciliation::Observed(Box::new(proof))),
                    retirement,
                )
            }
            Action::ReconcileReceiptSettlement(proposal, authority) => {
                let (resolution, retirement) = match pending
                    .producer
                    .command()?
                    .reconcile_receipt_settlement(proposal, *authority)
                {
                    Ok(Some(resolution)) => resolution,
                    Ok(None) => return Ok(Prepared::Pending),
                    Err(ExecutionError::Uncertain) if pending.prepared.proposal() == proposal => {
                        return Ok(Prepared::Retained)
                    }
                    Err(error) => return Err(error),
                };
                (Settlement::Binding(resolution), retirement)
            }
            Action::Reconcile(proposal, authority) => {
                let expected = pending.producer.command()?.prepared_final_version();
                let started = Box::new(pending.producer.command()?.rpc_activation_fence());
                let maintenance = pending.producer.command()?.pending_binding_maintenance();
                let (resolution, retirement) = match pending
                    .producer
                    .command()?
                    .reconcile_for_cleanup(proposal, *authority)
                {
                    Ok(Some(resolution)) => resolution,
                    Ok(None) => return Ok(Prepared::Pending),
                    Err(ExecutionError::Uncertain) if pending.prepared.proposal() == proposal => {
                        return Ok(Prepared::Retained)
                    }
                    Err(error) => return Err(error),
                };
                (
                    Settlement::Reconciled {
                        resolution,
                        expected,
                        started,
                        maintenance,
                    },
                    retirement,
                )
            }
            _ => return Err(ExecutionError::Invalid("private cleanup dispatch")),
        };
        let pending = self
            .pending
            .remove(cell)
            .ok_or(ExecutionError::Invalid("cell producer changed"))?;
        Ok(Prepared::Cleanup(Box::new((
            pending, settlement, retirement,
        ))))
    }

    pub(super) fn start_settlement(
        &mut self,
        cell: CellHistory,
        action: Action,
        completion: Completion,
        domain: &crate::asyncrt::DomainToken,
    ) {
        let Completion {
            reply,
            slot,
            timer,
            at,
        } = completion;
        let result = match self.prepare_settlement(&cell, action) {
            Ok(Prepared::Pending) => Ok(CellSqlOutcome::ReconciliationPending),
            Ok(Prepared::Retained) => Ok(CellSqlOutcome::ReconciliationRetained),
            Ok(Prepared::Cleanup(work)) => {
                let (pending, settlement, retirement) = *work;
                let Pending {
                    captured,
                    producer,
                    prepared,
                    _lease,
                    activation,
                    submitted,
                } = pending;
                // Receipt/proposal resolution is complete. Physical cleanup has
                // separate queue and I/O timers.
                if let Some(workspace) = captured {
                    workspace.elapsed.finish(true);
                }
                let cleanup_timer = self
                    .performance
                    .timer(crate::raft::performance::Operation::SqlWriterCleanup);
                // The SQL owner keeps the connection. Only the retirement proof
                // and physical reservation travel to the blocking task.
                let mut candidate = None;
                let cleanup = match producer {
                    Producer::Command(executor) => {
                        let fence = if self.reuse_cell_writers
                            && submitted
                            && activation.is_none()
                            && self.warm.is_none()
                            && self.evicting.is_none()
                            && !self.retiring.iter().any(|task| task.candidate.is_some())
                        {
                            settlement.writer_fence(&executor)
                        } else {
                            None
                        };
                        if let Some(fence) = fence {
                            (*executor).park(fence, at).map(|writer| {
                                candidate = Some(writer);
                                Release::Retire(Box::new(retirement))
                            })
                        } else {
                            (*executor)
                                .close_writer(retirement)
                                .map(Box::new)
                                .map(Release::Close)
                        }
                    }
                    Producer::Enrollment(executor) => (*executor)
                        .close()
                        .and(Err(ExecutionError::Invalid("command cleanup required"))),
                };
                match cleanup {
                    Ok(cleanup) => {
                        self.retiring.push_back(Retiring {
                            candidate,
                            cleanup_timer,
                            task: CleanupTask::observed(cleanup, domain, self.performance.clone()),
                            cell,
                            prepared,
                            activation,
                            settlement,
                            reply,
                            timer,
                            at,
                            waker: Waker::from(Arc::new(crate::raft::host_sql::ApplyWake(
                                self.wake.clone(),
                            ))),
                            _lease,
                            _slot: slot.into(),
                        });
                        return;
                    }
                    Err(error) => {
                        cleanup_timer.finish(false);
                        if let Some(activation) = activation {
                            if let Err(close) = activation.close() {
                                tracing::error!(%close, "failed to close activation after writer close failure");
                            }
                        }
                        Err(error)
                    }
                }
            }
            Err(error) => Err(error),
        };
        timer.finish(
            result.is_ok()
                && !matches!(
                    &result,
                    Ok(CellSqlOutcome::ReconciliationPending
                        | CellSqlOutcome::ReconciliationRetained)
                ),
        );
        let _ = reply.send(result);
    }

    pub(super) fn poll_retiring(&mut self) -> Result<bool, ExecutionError> {
        for _ in 0..self.retiring.len() {
            let Some(mut frame) = self.retiring.pop_front() else {
                break;
            };
            let result = match frame.task.poll(&mut Context::from_waker(&frame.waker)) {
                Poll::Pending => {
                    self.retiring.push_back(frame);
                    continue;
                }
                Poll::Ready(Err(error)) if preparation::task_failed(&error) => {
                    self.retiring.push_front(frame);
                    return Err(error);
                }
                Poll::Ready(result) => result,
            };
            let _ = frame.finish(
                &self.activations,
                result,
                Some(&mut self.warm),
                rpc::Closure::Graceful,
            );
            return Ok(true);
        }
        Ok(false)
    }
}
