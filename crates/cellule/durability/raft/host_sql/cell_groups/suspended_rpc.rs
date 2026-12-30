// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Keep suspended RPCs on their existing worker without occupying its queue.

use super::super::checkpoint_task::CheckpointTask;
use super::super::cleanup_task::CleanupTask;
use super::super::rpc_commit::{wait_checkpoint, CheckpointProof};
use super::*;
use crate::raft::execution::{
    CellCheckpointRetirement, CellPrivateRetirement, CellRpcDispatch, CellRpcEnvironment,
    CellRpcStart, CellRpcTurn,
};
use futures_util::future::BoxFuture;
use std::task::{Context, Poll, Wake, Waker};

#[path = "rpc_resume.rs"]
mod resume;

#[cfg(test)]
#[path = "suspended_rpc_tests.rs"]
mod tests;

struct Ready(AtomicBool, Arc<crate::raft::host_sql::WorkerWake>);

impl Wake for Ready {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.store(true, Ordering::Release);
        self.1.wake();
    }
}

#[derive(Clone)]
struct RpcReply(Arc<Mutex<Option<oneshot::Sender<SqlReply>>>>);

impl RpcReply {
    fn new(reply: oneshot::Sender<SqlReply>) -> Self {
        Self(Arc::new(Mutex::new(Some(reply))))
    }

    fn is_closed(&self) -> bool {
        self.0
            .lock()
            .unwrap()
            .as_ref()
            .is_none_or(oneshot::Sender::is_closed)
    }

    fn take(&self) -> Option<oneshot::Sender<SqlReply>> {
        self.0.lock().unwrap().take()
    }

    fn send(self, result: SqlReply) {
        if let Some(reply) = self.take() {
            let _ = reply.send(result);
        }
    }
}

pub(super) struct Suspended {
    // Physical preparation joins before any callback/lease field drops.
    checkpoint: Option<Checkpoint>,
    opening: Option<resume::ResumeOpening>,
    cell: CellHistory,
    turn: Box<CellRpcTurn>,
    executor: Option<CellPrivateExecutor>,
    options: CellSqlOptions,
    root_apply_limits: Option<cellule_ltx::apply::ApplyLimits>,
    class: Arc<crate::application::consensus::RaftClass>,
    resuming: Option<BoxFuture<'static, Result<CellExecutionAuthority, ExecutionError>>>,
    mode: CellSqlStageMode,
    ready: Arc<Ready>,
    reply: RpcReply,
    retention: StageRetention,
    commits: Option<RpcCommitContext>,
    activation: Option<RpcActivation>,
}

enum Checkpoint {
    Preparing {
        reply: oneshot::Sender<Result<(), String>>,
        task: CheckpointTask,
    },
    Submitted(Box<SubmittedCheckpoint>),
}

struct SubmittedCheckpoint {
    reply: oneshot::Sender<Result<(), String>>,
    prepared: crate::raft::execution::CellPreparedCommand,
    expected: cellule_logic::cell_group::CellVersion,
    archive: Option<CheckpointArchive>,
    phase: CheckpointPhase,
}

enum CheckpointPhase {
    Applying(BoxFuture<'static, Result<CheckpointProof, ExecutionError>>),
    Retiring(RetiringCheckpoint),
    Reconciled(CleanupTask<CellPrivateRetirement>),
    Archiving(
        BoxFuture<
            'static,
            Result<Option<Arc<crate::raft::cell_groups::S3ReadSourceProof>>, ExecutionError>,
        >,
    ),
}

type CheckpointArchive =
    BoxFuture<'static, Result<crate::raft::cell_groups::S3CommandSettled, ExecutionError>>;

struct RetiringCheckpoint {
    // Join physical work before releasing even a completed archive proof.
    task: CleanupTask<CellCheckpointRetirement>,
    archive: Option<CheckpointArchive>,
}

async fn finish_checkpoint_archive(
    archive: CheckpointArchive,
    receipt: CellCommittedReceipt,
    commits: RpcCommitContext,
    domain: crate::asyncrt::DomainToken,
) -> Result<Option<Arc<crate::raft::cell_groups::S3ReadSourceProof>>, ExecutionError> {
    let settled = archive.await?;
    let observed = settled.receipt.receipt();
    if observed.receipt != receipt.receipt
        || observed.version != receipt.version
        || observed.position != receipt.position
        || observed.witness != receipt.witness
    {
        return Err(ExecutionError::Invalid("RPC checkpoint archive identity"));
    }
    // A proof obtained before retirement may have lost authority during that
    // wait. Strong coverage/journal custody survives this fresh admission gate.
    commits
        .runtime
        .log()
        .performance()
        .measure(
            crate::raft::performance::Operation::CellCommandS3Freshness,
            settled.proof.require_current(&domain, commits.deadline),
        )
        .await
        .map_err(crate::raft::execution::storage)?;
    Ok(Some(settled.into_read_source()))
}

// Keep an immediately ready outcome for normal proof/reply-bridge processing.
// Polling the completed submission again would violate its future contract.
fn prime_submission<T: Send + 'static>(
    future: &mut BoxFuture<'static, Result<T, ExecutionError>>,
    cx: &mut Context<'_>,
) {
    if let Poll::Ready(result) = future.as_mut().poll(cx) {
        *future = Box::pin(std::future::ready(result));
    }
}

impl Suspended {
    pub(super) fn belongs_to(&self, cell: &CellHistory) -> bool {
        &self.cell == cell
    }

    pub(super) fn close(mut self, closure: Closure) -> Result<(), ExecutionError> {
        let opening = self.opening.as_mut().map_or(Ok(()), |opening| {
            opening.close(&Waker::from(self.ready.clone()))
        });
        let joined = match &mut self.checkpoint {
            Some(Checkpoint::Preparing { task, .. }) => {
                let returned = task.join(&Waker::from(self.ready.clone()));
                let adopted = returned.producer.map_or(Ok(()), |producer| {
                    self.executor
                        .as_mut()
                        .ok_or_else(unavailable)?
                        .adopt_checkpoint(producer)
                });
                adopted.and(returned.outcome.map(|_| ()))
            }
            Some(Checkpoint::Submitted(checkpoint)) => match &mut checkpoint.phase {
                CheckpointPhase::Retiring(retiring) => retiring
                    .task
                    .join(&Waker::from(self.ready.clone()))
                    .map(drop),
                CheckpointPhase::Reconciled(task) => task.join(&Waker::from(self.ready.clone())),
                _ => Ok(()),
            },
            _ => Ok(()),
        };
        let rolled_back = match self.executor.take() {
            Some(mut executor) => {
                let aborted = executor.abort_rpc(*self.turn);
                aborted.and(executor.close())
            }
            None => self.turn.close_parked(),
        };
        let retired = self.activation.take().map_or(Ok(()), RpcActivation::close);
        if let Some(reply) = self.reply.take() {
            closure.complete(reply);
        }
        opening.and(joined).and(rolled_back).and(retired)
    }

    fn retry_checkpoint(
        &self,
        prepared: &crate::raft::execution::CellPreparedCommand,
        expected: &cellule_logic::cell_group::CellVersion,
        domain: &crate::asyncrt::DomainToken,
        cx: &mut Context<'_>,
    ) -> Result<CheckpointPhase, ExecutionError> {
        let commits = self.commits.as_ref().ok_or_else(unavailable)?;
        let fence = self
            .executor
            .as_ref()
            .ok_or_else(unavailable)?
            .rpc_activation_fence();
        let mut future: BoxFuture<'static, Result<CheckpointProof, ExecutionError>> =
            Box::pin(wait_checkpoint(
                commits.runtime.clone(),
                domain.clone(),
                prepared.clone(),
                expected.clone(),
                fence,
                self.retention.bytes.clone(),
                Some(commits.deadline),
            ));
        prime_submission(&mut future, cx);
        Ok(CheckpointPhase::Applying(future))
    }

    fn begin_checkpoint(
        &mut self,
        reply: oneshot::Sender<Result<(), String>>,
        domain: &crate::asyncrt::DomainToken,
        stopped: Arc<AtomicBool>,
    ) -> Result<(), ExecutionError> {
        let commits = self.commits.as_ref().ok_or(ExecutionError::Refused(
            CommandFailure::UnsupportedCapability,
        ))?;
        let executor = self.executor.as_mut().ok_or_else(unavailable)?;
        let (captured, grant) = executor.stage_rpc_checkpoint(&mut self.turn)?;
        let needed = capture_growth_bytes(captured.encoded_bytes_len(), self.retention.max_result)
            .ok_or_else(overloaded)?;
        Bytes::grow_at_least(&mut self.retention.bytes, needed)?;
        let fence = executor.rpc_activation_fence();
        tracing::debug!(target: "cellule::raft::checkpoint", phase = "captured",
            history = ?self.cell, at_ms = ?domain.mono_ms().ok());
        let waiter = self.reply.clone();
        let mode = self.mode;
        let activation = self.activation.as_ref().and_then(|a| a.activation.clone());
        let clock = domain.clone();
        self.checkpoint = Some(Checkpoint::Preparing {
            reply,
            task: CheckpointTask::new(
                captured,
                grant,
                domain.clone(),
                commits.clone(),
                fence,
                self.retention.bytes.clone(),
                move || {
                    check_waiter(
                        mode,
                        waiter.is_closed(),
                        clock.mono_ms().map_err(|_| unavailable())?,
                    )?;
                    if stopped.load(Ordering::Acquire)
                        || activation.as_ref().is_some_and(|a| !a.live())
                    {
                        return Err(unavailable());
                    }
                    Ok(())
                },
            )?,
        });
        self.ready.0.store(true, Ordering::Release);
        Ok(())
    }

    fn start_checkpoint_archive(
        &self,
        receipt: CellCommittedReceipt,
    ) -> Result<CheckpointArchive, ExecutionError> {
        let commits = self.commits.as_ref().ok_or_else(unavailable)?.clone();
        let archive = commits.archive.ok_or(ExecutionError::Refused(
            CommandFailure::UnsupportedCapability,
        ))?;
        let receipt = Box::new(CellSqlReceipt {
            receipt,
            _retention: OutputRetention::Sql {
                _bytes: self.retention.bytes.clone(),
            },
        });
        Ok(Box::pin(async move {
            archive
                .checkpoint(
                    &commits.runtime,
                    commits.route,
                    receipt,
                    commits.limits,
                    commits.deadline,
                )
                .await
                .map_err(crate::raft::execution::storage)
        }))
    }

    fn poll_checkpoint(
        &mut self,
        cx: &mut Context<'_>,
        domain: &crate::asyncrt::DomainToken,
    ) -> Poll<Result<(), ExecutionError>> {
        let mut checkpoint = match self.checkpoint.take().expect("owned RPC checkpoint") {
            Checkpoint::Submitted(checkpoint) => *checkpoint,
            Checkpoint::Preparing { reply, mut task } => {
                let returned = match task.poll(cx) {
                    Poll::Pending => {
                        self.checkpoint = Some(Checkpoint::Preparing { reply, task });
                        return Poll::Pending;
                    }
                    Poll::Ready(result) => result,
                };
                let producer = returned.producer;
                let prepared = producer.as_ref().map(|p| p.command().clone());
                let expected = producer.as_ref().map(|p| p.expected().clone());
                // Even rejection/error returns producer custody before the
                // original error path can close or reconcile the invocation.
                if let Some(producer) = producer {
                    self.executor
                        .as_mut()
                        .ok_or_else(unavailable)?
                        .adopt_checkpoint(producer)?;
                }
                if !returned.outcome? {
                    return Poll::Ready(Err(unavailable()));
                }
                let prepared = prepared.ok_or_else(unavailable)?;
                let expected = expected.ok_or_else(unavailable)?;
                let proof = returned.proof.ok_or_else(unavailable)?;
                SubmittedCheckpoint {
                    reply,
                    prepared,
                    expected,
                    archive: returned.archive.map(|queued| -> CheckpointArchive {
                        Box::pin(async move {
                            queued
                                .response()
                                .await
                                .map_err(crate::raft::execution::storage)
                        })
                    }),
                    phase: CheckpointPhase::Applying(Box::pin(std::future::ready(Ok(proof)))),
                }
            }
        };
        let result = match &mut checkpoint.phase {
            CheckpointPhase::Applying(future) => match future.as_mut().poll(cx) {
                Poll::Pending => {
                    self.checkpoint = Some(Checkpoint::Submitted(Box::new(checkpoint)));
                    return Poll::Pending;
                }
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Ready(Ok(CheckpointProof::Rejected)) => {
                    return Poll::Ready(Err(unavailable()))
                }
                Poll::Ready(Ok(CheckpointProof::Reconcile(proof))) => {
                    match self
                        .executor
                        .as_mut()
                        .ok_or_else(unavailable)?
                        .reconcile_for_cleanup(checkpoint.prepared.proposal(), *proof)
                    {
                        Ok(Some((_, retirement))) => {
                            checkpoint.phase =
                                CheckpointPhase::Reconciled(CleanupTask::new(retirement, domain));
                            self.checkpoint = Some(Checkpoint::Submitted(Box::new(checkpoint)));
                            self.ready.0.store(true, Ordering::Release);
                            return Poll::Pending;
                        }
                        Ok(None) => Err(ExecutionError::Uncertain),
                        Err(error) => Err(error),
                    }
                }
                Poll::Ready(Ok(CheckpointProof::Current(execution, proof))) => {
                    match self
                        .executor
                        .as_mut()
                        .ok_or_else(unavailable)?
                        .prepare_rpc_checkpoint_retirement(*execution, *proof)
                    {
                        Ok(retirement) => {
                            let receipt = retirement.archive_receipt();
                            // Own cleanup before any fallible S3 setup. Rejection
                            // must still join the original physical custodian.
                            let task = CleanupTask::new(retirement, domain);
                            let archive = match checkpoint.archive.take() {
                                Some(archive) => {
                                    if receipt.is_none() {
                                        return Poll::Ready(Err(ExecutionError::Invalid(
                                            "RPC checkpoint archive minimum",
                                        )));
                                    }
                                    Some(archive)
                                }
                                None => receipt
                                    .map(|receipt| self.start_checkpoint_archive(receipt))
                                    .transpose()?,
                            };
                            checkpoint.phase =
                                CheckpointPhase::Retiring(RetiringCheckpoint { task, archive });
                            self.checkpoint = Some(Checkpoint::Submitted(Box::new(checkpoint)));
                            self.ready.0.store(true, Ordering::Release);
                            return Poll::Pending;
                        }
                        Err(error) => Err(error),
                    }
                }
            },
            CheckpointPhase::Reconciled(task) => match task.poll(cx) {
                Poll::Pending => {
                    self.checkpoint = Some(Checkpoint::Submitted(Box::new(checkpoint)));
                    return Poll::Pending;
                }
                Poll::Ready(result) => return Poll::Ready(result.and(Err(unavailable()))),
            },
            CheckpointPhase::Retiring(retiring) => {
                if let Some(archive) = &mut retiring.archive {
                    // Retain strong coverage, its journal and bounded permit
                    // while cleanup joins, without re-polling a completed owner.
                    prime_submission(archive, cx);
                }
                match retiring.task.poll(cx) {
                    Poll::Pending => {
                        self.checkpoint = Some(Checkpoint::Submitted(Box::new(checkpoint)));
                        return Poll::Pending;
                    }
                    Poll::Ready(result) => {
                        match result.and_then(|retired| {
                            self.executor
                                .as_mut()
                                .ok_or_else(unavailable)?
                                .adopt_rpc_checkpoint(retired)
                        }) {
                            Ok(receipt) => {
                                tracing::debug!(target: "cellule::raft::checkpoint", phase = "applied",
                                    history = ?self.cell, sequence = checkpoint.expected.sequence.get(),
                                    at_ms = ?domain.mono_ms().ok());
                                self.check(domain.mono_ms().map_err(|_| unavailable())?)?;
                                if let Some(archive) = retiring.archive.take() {
                                    let commits =
                                        self.commits.as_ref().ok_or_else(unavailable)?.clone();
                                    let domain = domain.clone();
                                    checkpoint.phase = CheckpointPhase::Archiving(Box::pin(
                                        finish_checkpoint_archive(
                                            archive, receipt, commits, domain,
                                        ),
                                    ));
                                    self.checkpoint =
                                        Some(Checkpoint::Submitted(Box::new(checkpoint)));
                                    self.ready.0.store(true, Ordering::Release);
                                    return Poll::Pending;
                                }
                                Ok(None)
                            }
                            Err(error) => Err(error),
                        }
                    }
                }
            }
            CheckpointPhase::Archiving(future) => match future.as_mut().poll(cx) {
                Poll::Pending => {
                    self.checkpoint = Some(Checkpoint::Submitted(Box::new(checkpoint)));
                    return Poll::Pending;
                }
                Poll::Ready(result) => result,
            },
        };
        let source = match result {
            Ok(source) => source,
            Err(error) => {
                if matches!(
                    error,
                    ExecutionError::Uncertain
                        | ExecutionError::Refused(CommandFailure::Unavailable)
                ) && self
                    .executor
                    .as_ref()
                    .is_some_and(|executor| executor.rpc_checkpoint_version().is_ok())
                {
                    checkpoint.phase = self.retry_checkpoint(
                        &checkpoint.prepared,
                        &checkpoint.expected,
                        domain,
                        cx,
                    )?;
                    self.checkpoint = Some(Checkpoint::Submitted(Box::new(checkpoint)));
                    self.ready.0.store(true, Ordering::Release);
                    return Poll::Pending;
                }
                return Poll::Ready(Err(error));
            }
        };
        self.check(domain.mono_ms().map_err(|_| unavailable())?)?;
        self.executor
            .as_mut()
            .ok_or_else(unavailable)?
            .continue_rpc_checkpoint(&mut self.turn)?;
        if let Some(source) = source {
            self.executor
                .as_ref()
                .ok_or_else(unavailable)?
                .bind_rpc_s3_read_source(&self.turn, source)?;
        }
        tracing::debug!(target: "cellule::raft::checkpoint", phase = "continued",
            history = ?self.cell, sequence = checkpoint.expected.sequence.get(),
            at_ms = ?domain.mono_ms().ok());
        let _ = checkpoint.reply.send(Ok(()));
        self.ready.0.store(true, Ordering::Release);
        Poll::Ready(Ok(()))
    }

    fn check_poll(
        &self,
        domain: &crate::asyncrt::DomainToken,
        stopped: &AtomicBool,
    ) -> Result<(), ExecutionError> {
        if stopped.load(Ordering::Acquire) {
            return Err(unavailable());
        }
        self.check(domain.mono_ms().map_err(|_| unavailable())?)?;
        self.executor.as_ref().ok_or_else(unavailable)?.check_rpc()
    }

    fn check(&self, now: u64) -> Result<(), ExecutionError> {
        check_waiter(self.mode, self.reply.is_closed(), now)?;
        if !self.executor.as_ref().map_or_else(
            || {
                self.activation
                    .as_ref()
                    .is_some_and(|activation| activation.fence.term_current())
            },
            CellPrivateExecutor::rpc_term_current,
        ) || self
            .activation
            .as_ref()
            .and_then(|activation| activation.activation.as_ref())
            .is_some_and(|activation| !activation.live())
        {
            return Err(unavailable());
        }
        Ok(())
    }
}

// Whether this pass takes a suspended frame, consuming its wake only when it
// will poll the frame. A contended yield parks the writer without polling, so
// a wake from owned I/O that has already completed must survive it: that I/O
// will not wake the parked frame again, and consuming its wake would strand
// the frame until its deadline.
fn take_poll(ready: &AtomicBool, admitted: bool, yield_io: bool) -> bool {
    !admitted || yield_io || ready.swap(false, Ordering::AcqRel)
}

fn check_waiter(mode: CellSqlStageMode, closed: bool, now: u64) -> Result<(), ExecutionError> {
    if mode.expired(now) {
        return Err(crate::raft::execution::authority_failure(
            RuntimeError::DeadlineExceeded,
        ));
    }
    if closed {
        return Err(unavailable());
    }
    Ok(())
}

impl Preparing {
    pub(super) fn close(mut self, closure: Closure) -> Result<(), ExecutionError> {
        let joined = self.task.join(&self.waker);
        let closed = self.executor.close();
        let retired = self.activation.take().map_or(Ok(()), RpcActivation::close);
        closure.complete(self.reply);
        joined.and(closed).and(retired)
    }
}

impl Cells {
    fn poll_preparing(&mut self, stopped: &AtomicBool, now: u64) -> Result<bool, ExecutionError> {
        for _ in 0..self.preparing.len() {
            let Some(mut preparation) = self.preparing.pop_front() else {
                break;
            };
            let mut cx = Context::from_waker(&preparation.waker);
            let image = match preparation
                .task
                .poll(&mut cx, stopped.load(Ordering::Acquire))
            {
                Poll::Pending => {
                    if !stopped.load(Ordering::Acquire) {
                        if let Some((captured, input)) = preparation
                            .retention
                            .captured
                            .as_mut()
                            .zip(preparation.task.retry_input())
                        {
                            if let Some(cleanup) =
                                captured.try_release(&self.detached, &self.performance, || {
                                    preparation.executor.release_captured_workspace(input)
                                })
                            {
                                preparation.task.clean_before_resume(
                                    None,
                                    cleanup,
                                    self.performance.clone(),
                                );
                                self.preparing.push_back(preparation);
                                return Ok(true);
                            }
                        }
                    }
                    self.preparing.push_back(preparation);
                    continue;
                }
                Poll::Ready(Err(error)) if preparation::task_failed(&error) => {
                    // Preserve the reply and private producer through joined
                    // worker closure; do not deliver this as a callback refusal.
                    self.preparing.push_front(preparation);
                    return Err(error);
                }
                // A disposable command can miss a release slot at capture.
                // Recheck after immutable preparation joins, before publication.
                Poll::Ready(Ok(mut image)) if !stopped.load(Ordering::Acquire) => {
                    let cleanup = preparation
                        .retention
                        .captured
                        .as_mut()
                        .and_then(|captured| {
                            captured.try_release(&self.detached, &self.performance, || {
                                preparation.executor.release_prepared_workspace(&mut image)
                            })
                        });
                    if let Some(cleanup) = cleanup {
                        preparation.task.clean_before_resume(
                            Some(image),
                            cleanup,
                            self.performance.clone(),
                        );
                        self.preparing.push_back(preparation);
                        return Ok(true);
                    }
                    Ok(image)
                }
                Poll::Ready(result) => result,
            };
            let staged = image.and_then(|image| {
                // The caller may drop its response after the private producer
                // has entered. Retain that exact prepared producer for resume;
                // its lease and current authority bound the pending entry.
                // Only a caller that cancels before opening is refused.
                let check = check_waiter(preparation.mode, false, now).and_then(|()| {
                    if stopped.load(Ordering::Acquire)
                        || preparation
                            .activation
                            .as_ref()
                            .and_then(|a| a.activation.as_ref())
                            .is_some_and(|activation| !activation.live())
                    {
                        Err(unavailable())
                    } else {
                        Ok(())
                    }
                });
                let image = image.checked(check)?;
                preparation.executor.complete_preparation(image)
            });
            let result = self.publish_stage(
                preparation.cell,
                preparation.executor,
                staged,
                preparation.retention,
                preparation.activation,
                now,
            );
            let _ = preparation.reply.send(result);
            return Ok(true);
        }
        Ok(false)
    }

    pub(super) fn capture_rpc(
        &mut self,
        cell: CellHistory,
        stage: Capture,
        reply: oneshot::Sender<SqlReply>,
        opened: (CellPrivateExecutor, RpcActivation),
        domain: &crate::asyncrt::DomainToken,
        now: u64,
    ) -> bool {
        let (mut executor, mut activation) = opened;
        let started = (|| {
            let Capture {
                options,
                attempt,
                mode,
                callback,
                lease,
                bytes,
            } = stage;
            let Callback::Registered {
                class,
                input,
                admission,
                commits,
            } = callback
            else {
                return Err(ExecutionError::Invalid("cell RPC callback"));
            };
            let commits = commits.map(|context| *context);
            let max_result = options.limits().max_result_bytes;
            let permit = &mut activation.permit;
            let mut admitted = false;
            let mut reserve = || {
                if permit.is_none() {
                    *permit = Some(Arc::new(self.activations.reserve()?));
                }
                admitted = true;
                Ok(())
            };
            let start = domain
                .mono_ms()
                .map_err(|_| unavailable())
                .and_then(|now| check_waiter(mode, reply.is_closed(), now))
                .and_then(|()| {
                    executor.start_rpc(
                        attempt,
                        &class,
                        &input,
                        mode.allows_new(),
                        commits.is_some(),
                        CellRpcEnvironment {
                            admission,
                            reserved_binding: commits
                                .as_ref()
                                .and_then(|commits| commits.reserved_binding),
                            activation: &mut activation.activation,
                            reserve: &mut reserve,
                            dispatch: commits.as_ref().map(|commits| CellRpcDispatch {
                                domain: domain.clone(),
                                deadline: commits.deadline,
                                bindings: commits.bindings.clone(),
                                max_unfinished_invocations: commits.max_unfinished_invocations,
                            }),
                        },
                    )
                });
            Ok((
                executor,
                start,
                mode,
                StageRetention {
                    captured: None,
                    lease,
                    bytes,
                    max_result,
                },
                commits,
                activation,
                admitted,
                options,
                class,
            ))
        })();
        let result = match started {
            Ok((
                executor,
                start,
                mode,
                retention,
                commits,
                activation,
                admitted,
                options,
                class,
            )) => {
                let result = match start {
                    Ok(CellRpcStart::Open(turn)) => {
                        self.suspended.push_back(Suspended {
                            cell,
                            turn,
                            executor: Some(executor),
                            options,
                            root_apply_limits: self.root_apply_limits,
                            class,
                            resuming: None,
                            opening: None,
                            mode,
                            ready: Arc::new(Ready(AtomicBool::new(true), self.wake.clone())),
                            reply: RpcReply::new(reply),
                            retention,
                            commits,
                            checkpoint: None,
                            activation: Some(activation),
                        });
                        return true;
                    }
                    Ok(CellRpcStart::Duplicate(receipt)) => {
                        Ok(CellStageOutcome::Duplicate(receipt))
                    }
                    Err(error) if !admitted => {
                        // Receipt/input admission has not entered the native
                        // instance. A refused retry must not discard healthy
                        // local state or rerun its constructor on the next call.
                        let result = executor
                            .close()
                            .and_then(|()| self.activations.put(cell, activation, now))
                            .and_then(|()| match error {
                                ExecutionError::Refused(CommandFailure::Overloaded) => {
                                    Ok(CellSqlOutcome::OverloadedBeforeRpcEntry)
                                }
                                error => Err(error),
                            });
                        let _ = reply.send(result);
                        return false;
                    }
                    Err(error) => Err(error),
                };
                self.publish_stage(cell, executor, result, retention, Some(activation), now)
            }
            Err(error) => Err(error),
        };
        let success = result.is_ok();
        let _ = reply.send(result);
        success
    }

    fn finish_suspended(
        &mut self,
        mut rpc: Suspended,
        result: anyhow::Result<Vec<u8>>,
        now: u64,
        domain: &crate::asyncrt::DomainToken,
    ) -> bool {
        // An entered workspace belongs to this invocation even after its
        // deadline or domain closes. Join before the parked VM or lease moves.
        let joined = rpc.opening.as_mut().map_or(Ok(()), |opening| {
            opening.close(&Waker::from(rpc.ready.clone()))
        });
        let result = joined.map_err(anyhow::Error::new).and(result);
        // Until a root checkpoint is staged, nothing this attempt ran can
        // commit. Parking requires one, so only a running callback fails here.
        let checkpointed = rpc.turn.staged_checkpoint();
        let mut rolled_back = false;
        let outcome = match rpc.executor.take() {
            Some(mut executor) => {
                let failed_callback = result.as_ref().err().is_some_and(|error| {
                    error.is::<crate::application::consensus::native_work::Failure>()
                });
                let staged = executor.finish_rpc(*rpc.turn, result);
                let staged = if failed_callback {
                    // The retry receipt is a successful framework mutation,
                    // but the failed application's memory is never reusable.
                    let retired = rpc
                        .activation
                        .take()
                        .map_or(Ok(()), |activation| self.activations.retire(activation));
                    staged.and_then(|outcome| retired.map(|()| outcome))
                } else {
                    staged
                };
                match staged {
                    Ok(captured) => {
                        let needed = capture_growth_bytes(
                            captured.encoded_bytes_len(),
                            rpc.retention.max_result,
                        )
                        .ok_or_else(overloaded);
                        if let Err(error) =
                            needed.and_then(|n| Bytes::grow_at_least(&mut rpc.retention.bytes, n))
                        {
                            rolled_back = !checkpointed;
                            self.publish_stage(
                                rpc.cell,
                                executor,
                                Err(error),
                                rpc.retention,
                                rpc.activation,
                                now,
                            )
                        } else {
                            self.count_update(&captured);
                            self.preparing.push_back(Preparing {
                                task: Preparation::new(captured, domain.clone(), rpc.mode),
                                executor,
                                cell: rpc.cell,
                                mode: rpc.mode,
                                reply: rpc.reply.take().expect("owned RPC reply"),
                                retention: rpc.retention,
                                activation: rpc.activation,
                                waker: Waker::from(rpc.ready),
                            });
                            return true;
                        }
                    }
                    Err(error) => {
                        rolled_back = !checkpointed;
                        self.publish_stage(
                            rpc.cell,
                            executor,
                            Err(error),
                            rpc.retention,
                            rpc.activation,
                            now,
                        )
                    }
                }
            }
            None => {
                let closed = rpc.turn.close_parked();
                let error = match result {
                    Err(error) => error
                        .downcast::<ExecutionError>()
                        .unwrap_or_else(crate::raft::execution::storage),
                    Ok(_) => ExecutionError::Invalid("parked RPC produced output"),
                };
                let retired = if matches!(
                    error,
                    ExecutionError::Refused(CommandFailure::InvocationRetired)
                ) {
                    // The cache or another admitted callback still owns the
                    // activation. Drop only this parked callback's reference.
                    Ok(())
                } else {
                    rpc.activation.take().map_or(Ok(()), RpcActivation::close)
                };
                let closed = closed.and(retired);
                let remembered = closed
                    .as_ref()
                    .err()
                    .map_or(Ok(()), |error| self.activations.record_failure(error));
                closed.and(remembered).and(Err(error))
            }
        };
        let success = outcome.is_ok();
        let outcome = match outcome {
            Err(error) if rolled_back => Ok(CellSqlOutcome::FailedBeforeCheckpoint(error)),
            outcome => outcome,
        };
        rpc.reply.send(outcome);
        success
    }

    pub(in crate::raft::host_sql) fn poll_suspended(
        &mut self,
        domain: &crate::asyncrt::DomainToken,
        stopped: &Arc<AtomicBool>,
        retire_parked: &AtomicBool,
        performance: &Arc<crate::raft::performance::Registry>,
    ) -> Result<bool, ExecutionError> {
        if self.poll_retiring()? {
            return Ok(true);
        }
        // An idle detached permit (returned by a settlement or an abandoned
        // producer) belongs to a frozen submitted producer, not to the next
        // capture. Drain it on every turn so a retained workspace is released
        // as soon as a permit is available, without requiring an opening to
        // wait first.
        self.release_retained_scratch(domain);
        let Ok(now) = domain.mono_ms() else {
            return Ok(false);
        };
        // A newly opened callback cannot monopolize continuation progress.
        // Finish the bounded existing pass as well before serving queued work.
        let opened = self.poll_opening(domain, stopped, now)?;
        if self.poll_preparing(stopped, now)? {
            return Ok(true);
        }
        let _ = self.activations.prune(now);
        if self.poll_warm_writers(domain, retire_parked, now)? {
            return Ok(true);
        }
        for _ in 0..self.suspended.len() {
            let Some(mut rpc) = self.suspended.pop_front() else {
                break;
            };
            // A submitted producer outlives deadline/term loss until exact
            // reconciliation; a parked invocation owns no submitted producer.
            let mut admitted = if rpc.checkpoint.is_some() || rpc.opening.is_some() {
                Ok(())
            } else {
                rpc.check(now)
            };
            // A parked frame has released its writer at a proved checkpoint.
            // Let ready continuations and entered host I/O run as usual.
            if admitted.is_ok()
                && retire_parked.load(Ordering::Acquire)
                && rpc.executor.is_none()
                && rpc.checkpoint.is_none()
                && rpc.opening.is_none()
                && rpc.resuming.is_none()
                && !rpc.retention.lease.resuming()
                && !rpc.turn.waiting_on_owned_io()
                && !rpc.turn.can_poll_parked_io()
                && !rpc.ready.0.load(Ordering::Acquire)
            {
                admitted = Err(ExecutionError::Refused(CommandFailure::InvocationRetired));
            }
            let mut yield_io = false;
            if admitted.is_ok()
                && rpc.executor.is_some()
                && rpc.checkpoint.is_none()
                && rpc.retention.lease.contended()
                && rpc.turn.waiting_on_owned_io()
            {
                match rpc.turn.can_park() {
                    Ok(ready) => yield_io = ready,
                    Err(error) => admitted = Err(error),
                }
            }
            if !take_poll(&rpc.ready.0, admitted.is_ok(), yield_io) {
                self.suspended.push_back(rpc);
                continue;
            }
            let timer = performance.timer(crate::raft::performance::Operation::SqlStage);
            let waker = Waker::from(rpc.ready.clone());
            let mut cx = Context::from_waker(&waker);
            if let Err(error) = admitted {
                timer.finish(self.finish_suspended(rpc, Err(error.into()), now, domain));
                return Ok(true);
            }
            if yield_io {
                // The SQL owner observes contention even if remote owned I/O
                // has not woken. Yield before polling application continuation.
                match rpc.try_park(&self.activations, now, performance) {
                    Ok(()) => {
                        self.suspended.push_back(rpc);
                        timer.finish(true);
                    }
                    Err(error) => {
                        timer.finish(self.finish_suspended(rpc, Err(error.into()), now, domain));
                    }
                }
                return Ok(true);
            }
            if rpc.checkpoint.is_some() {
                match rpc.poll_checkpoint(&mut cx, domain) {
                    Poll::Pending => {
                        self.suspended.push_back(rpc);
                        timer.finish(true);
                        return Ok(true);
                    }
                    Poll::Ready(Err(error)) if preparation::task_failed(&error) => {
                        self.suspended.push_front(rpc);
                        timer.finish(false);
                        return Err(error);
                    }
                    Poll::Ready(Err(error)) => {
                        timer.finish(self.finish_suspended(rpc, Err(error.into()), now, domain));
                        return Ok(true);
                    }
                    Poll::Ready(Ok(()))
                        if rpc.retention.lease.contended() && rpc.turn.waiting_on_owned_io() =>
                    {
                        // Keep the existing source-query handoff before its VM
                        // resumes when another writer is already waiting.
                        self.suspended.push_back(rpc);
                        timer.finish(true);
                        return Ok(true);
                    }
                    Poll::Ready(Ok(())) => {
                        // The completed proof permits one dependent poll in
                        // this worker turn. Refresh the same checks that the
                        // next turn would have performed after queued I/O.
                        if let Err(error) = rpc.check_poll(domain, stopped) {
                            timer.finish(self.finish_suspended(
                                rpc,
                                Err(error.into()),
                                now,
                                domain,
                            ));
                            return Ok(true);
                        }
                        // Consume the checkpoint's ready notification before
                        // polling. A new wake during that poll stays pending.
                        let _ = rpc.ready.0.swap(false, Ordering::AcqRel);
                        // Settle the framework's checkpoint reply bridge before
                        // the handler observes it. Pending application I/O still
                        // takes the ordinary checkpoint/park path below.
                        if let Err(error) = rpc.turn.poll_checkpoint_work(&mut cx) {
                            timer.finish(self.finish_suspended(rpc, Err(error), now, domain));
                            return Ok(true);
                        }
                        if rpc.retention.lease.contended() {
                            // Keep the existing FIFO handoff at a proven root.
                            // A reply made ready above stays ready across park.
                            if let Err(error) = rpc.try_park(&self.activations, now, performance) {
                                timer.finish(self.finish_suspended(
                                    rpc,
                                    Err(error.into()),
                                    now,
                                    domain,
                                ));
                                return Ok(true);
                            }
                            if rpc.executor.is_none() {
                                self.suspended.push_back(rpc);
                                timer.finish(true);
                                return Ok(true);
                            }
                        }
                    }
                }
            }
            if rpc.executor.is_none() && rpc.opening.is_none() && rpc.turn.can_poll_parked_io() {
                match rpc.turn.poll_parked_io(&mut cx) {
                    Ok(true) => {
                        self.suspended.push_back(rpc);
                        timer.finish(true);
                        return Ok(true);
                    }
                    Ok(false) => (),
                    Err(error) => {
                        timer.finish(self.finish_suspended(rpc, Err(error.into()), now, domain));
                        return Ok(true);
                    }
                }
            }
            if rpc.executor.is_none() {
                match rpc.poll_resume(
                    &self.activations,
                    &mut cx,
                    domain,
                    performance,
                    self.workspace_lane.clone(),
                    stopped,
                ) {
                    Poll::Pending => {
                        self.suspended.push_back(rpc);
                        timer.finish(true);
                        // Waiting for this cell's writer is not a completed
                        // work quantum. Another callback may already be ready
                        // without a new queue entry or wake. Finish this bounded
                        // pass before letting the owner serve queued work/idle.
                        continue;
                    }
                    Poll::Ready(Err(error)) if preparation::task_failed(&error) => {
                        self.suspended.push_front(rpc);
                        timer.finish(false);
                        return Err(error);
                    }
                    Poll::Ready(Err(error)) => {
                        timer.finish(self.finish_suspended(rpc, Err(error.into()), now, domain));
                        return Ok(true);
                    }
                    Poll::Ready(Ok(())) => (),
                }
            }
            let outcome = match rpc.check_poll(domain, stopped) {
                Ok(()) => rpc.turn.poll(&mut cx),
                Err(error) => Poll::Ready(Err(error.into())),
            };
            let Poll::Ready(result) = outcome else {
                let progress = if let Some(reply) = rpc.turn.take_checkpoint() {
                    // Start the owned submission before queued SQL occupies this
                    // worker; process proofs in the normal continuation turn.
                    rpc.begin_checkpoint(reply, domain, stopped.clone())
                } else if !rpc.ready.0.load(Ordering::Acquire) || rpc.retention.lease.contended() {
                    rpc.try_park(&self.activations, now, performance)
                } else {
                    Ok(())
                };
                if let Err(error) = progress {
                    timer.finish(self.finish_suspended(rpc, Err(error.into()), now, domain));
                } else {
                    self.suspended.push_back(rpc);
                    timer.finish(true);
                }
                return Ok(true);
            };
            let result = result.and_then(|result| {
                if stopped.load(Ordering::Acquire) {
                    return Err(unavailable().into());
                }
                rpc.check(domain.mono_ms().map_err(|_| unavailable())?)?;
                Ok(result)
            });
            timer.finish(self.finish_suspended(rpc, result, now, domain));
            return Ok(true);
        }
        Ok(opened)
    }
}

#[derive(Clone, Copy)]
pub(super) enum Closure {
    Graceful,
    Failed,
}

impl Closure {
    pub(super) fn complete(self, reply: oneshot::Sender<SqlReply>) {
        if matches!(self, Self::Graceful) {
            let _ = reply.send(Err(unavailable()));
        }
        // A fatal worker did not return an ordinary Stage refusal. Drop the
        // reply only after physical cleanup, preserving unresolved origin
        // custody and the controller's joined node-shutdown boundary.
    }
}
