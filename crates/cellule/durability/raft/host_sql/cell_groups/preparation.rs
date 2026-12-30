// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One bounded immutable preparation per admitted SQL producer. Entered I/O is
//! joined before its producer, cell lease or byte reservation can be released.

use super::*;
use crate::raft::execution::{CellPrivatePreparation, CellPrivatePrepared};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Wake, Waker};

type CapturedCleanup = (
    super::cleanup_task::CleanupTask,
    crate::raft::performance::Timer,
);

pub(super) struct Preparation {
    cleanup: Option<CapturedCleanup>,
    // The original verified image waits for late scratch cleanup. Never
    // prepare it a second time or publish before the cleanup has joined.
    verified: Option<CellPrivatePrepared>,
    task: Option<crate::asyncrt::TaskHandle<Result<CellPrivatePrepared, ExecutionError>>>,
    input: Option<Arc<CellPrivatePreparation>>,
    retry: Option<crate::asyncrt::Sleep>,
    domain: crate::asyncrt::DomainToken,
    deadline: u64,
}

fn busy(error: &ExecutionError) -> bool {
    matches!(error, ExecutionError::Storage(cause)
        if matches!(cause.downcast_ref::<cellule_ltx::internal::StoreError>(),
            Some(cellule_ltx::internal::StoreError::Busy)))
}

// A joined host task failure is not a returned storage refusal. Its owner lost
// the physical operation's completion and must close before admission resumes.
pub(super) fn task_failed(error: &ExecutionError) -> bool {
    matches!(error, ExecutionError::Storage(cause) if cause.is::<crate::asyncrt::TaskPanic>())
}

impl Preparation {
    pub fn new(
        input: CellPrivatePreparation,
        domain: crate::asyncrt::DomainToken,
        mode: CellSqlStageMode,
    ) -> Self {
        Self {
            cleanup: None,
            verified: None,
            task: None,
            input: Some(Arc::new(input)),
            retry: None,
            domain,
            deadline: match mode {
                CellSqlStageMode::InvokeBefore(at) => at,
                _ => u64::MAX,
            },
        }
    }

    pub(super) fn with_cleanup(mut self, cleanup: Option<CapturedCleanup>) -> Self {
        self.cleanup = cleanup;
        self
    }

    // Between inventory attempts the blocking owner has joined and
    // only this task can still own the captured input. Never race preview.
    pub(super) fn retry_input(&mut self) -> Option<&mut CellPrivatePreparation> {
        self.retry.as_ref()?;
        Arc::get_mut(self.input.as_mut()?)
    }

    pub(super) fn clean_before_resume(
        &mut self,
        image: Option<CellPrivatePrepared>,
        work: crate::raft::execution::CellPrivateCleanup,
        performance: Arc<crate::raft::performance::Registry>,
    ) {
        debug_assert!(self.task.is_none() && self.cleanup.is_none() && self.verified.is_none());
        debug_assert_eq!(self.input.is_none(), image.is_some());
        let timer = performance.timer(crate::raft::performance::Operation::SqlCapturedCleanup);
        self.verified = image;
        self.cleanup = Some((
            super::cleanup_task::CleanupTask::observed(work, &self.domain, performance),
            timer,
        ));
    }

    fn poll_cleanup(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ExecutionError>> {
        if let Some((cleanup, _)) = &mut self.cleanup {
            let result = std::task::ready!(cleanup.poll(cx));
            if let Some((_, timer)) = self.cleanup.take() {
                timer.finish(result.is_ok());
            }
            return Poll::Ready(result);
        }
        Poll::Ready(Ok(()))
    }

    pub fn poll(
        &mut self,
        cx: &mut Context<'_>,
        stopped: bool,
    ) -> Poll<Result<CellPrivatePrepared, ExecutionError>> {
        std::task::ready!(self.poll_cleanup(cx))?;
        if let Some(image) = self.verified.take() {
            return Poll::Ready(Ok(image));
        }
        loop {
            if let Some(task) = &mut self.task {
                let joined = match Pin::new(task).poll(cx) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(joined) => joined,
                };
                self.task = None;
                let result = joined.map_err(crate::raft::execution::storage)?;
                match result {
                    Err(error) if busy(&error) && !stopped => {
                        let now = self.domain.mono_ms().map_err(|_| unavailable())?;
                        if now >= self.deadline {
                            return Poll::Ready(Err(crate::raft::execution::authority_failure(
                                RuntimeError::DeadlineExceeded,
                            )));
                        }
                        // Only physical inventory contention retries here. SQL,
                        // callbacks, command IDs and captured bytes never replay.
                        self.retry = Some(
                            self.domain
                                .sleep_until(now.saturating_add(5).min(self.deadline))
                                .map_err(|_| unavailable())?,
                        );
                    }
                    result => {
                        self.input.take();
                        return Poll::Ready(result);
                    }
                }
            }
            if stopped {
                return Poll::Ready(Err(unavailable()));
            }
            if self.domain.mono_ms().map_err(|_| unavailable())? >= self.deadline {
                return Poll::Ready(Err(crate::raft::execution::authority_failure(
                    RuntimeError::DeadlineExceeded,
                )));
            }
            if let Some(retry) = &mut self.retry {
                if retry.as_mut().poll(cx).is_pending() {
                    return Poll::Pending;
                }
                self.retry = None;
            }
            if self.input.as_ref().is_some_and(|input| input.is_settled()) {
                // Nothing to write: the SQL owner continues without a worker.
                let input = self.input.take().ok_or_else(unavailable)?;
                return Poll::Ready(input.prepare());
            }
            let input = self.input.as_ref().ok_or_else(unavailable)?.clone();
            self.task = Some(
                self.domain
                    .blocking(move || input.prepare())
                    .map_err(|_| unavailable())?,
            );
        }
    }

    pub fn join(&mut self, waker: &Waker) -> Result<(), ExecutionError> {
        let mut cx = Context::from_waker(waker);
        loop {
            match self.poll_join(&mut cx) {
                Poll::Pending => std::thread::park(),
                Poll::Ready(result) => return result,
            }
        }
    }

    pub(super) fn poll_join(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ExecutionError>> {
        std::task::ready!(self.poll_cleanup(cx))?;
        self.retry = None;
        if let Some(image) = self.verified.take() {
            return Poll::Ready(image.discard());
        }
        self.input.take();
        if let Some(task) = &mut self.task {
            let joined = match Pin::new(task).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(joined) => joined,
            };
            self.task = None;
            return Poll::Ready(match joined.map_err(crate::raft::execution::storage)? {
                Ok(prepared) => prepared.discard(),
                Err(error) if busy(&error) => Ok(()),
                Err(error) => Err(error),
            });
        }
        Poll::Ready(Ok(()))
    }
}

struct ThreadWake(std::thread::Thread);

impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

impl Drop for Preparation {
    fn drop(&mut self) {
        // Also join if an owning SQL turn unwinds. The enclosing frame declares
        // preparation before the executor/lease, preserving physical custody.
        let waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
        if let Err(error) = self.join(&waker) {
            tracing::error!(%error, "failed to join private image preparation");
        }
    }
}
