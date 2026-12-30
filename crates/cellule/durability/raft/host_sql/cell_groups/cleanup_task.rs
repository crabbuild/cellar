// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Join physical cleanup before returning any of its SQL owner's custody.

use super::*;
use crate::raft::execution::{
    CellCheckpointRetired, CellCheckpointRetirement, CellPrivateCleanup, CellPrivateRetirement,
};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Wake, Waker};

pub(super) trait CleanupWork: Sized + Send + 'static {
    type Output: Send + 'static;

    fn finish(self) -> Result<Self::Output, ExecutionError>;

    /// Whether finishing touches no file. The SQL owner then finishes in place,
    /// which costs less than handing the work to a blocking task and back.
    fn is_light(&self) -> bool {
        false
    }

    fn finish_observed(
        self,
        _performance: Option<&std::sync::Arc<crate::raft::performance::Registry>>,
    ) -> Result<Self::Output, ExecutionError> {
        self.finish()
    }
}

impl CleanupWork for CellPrivateCleanup {
    type Output = ();

    fn finish(self) -> Result<Self::Output, ExecutionError> {
        self.finish()
    }

    fn is_light(&self) -> bool {
        self.is_light()
    }

    fn finish_observed(
        self,
        performance: Option<&std::sync::Arc<crate::raft::performance::Registry>>,
    ) -> Result<Self::Output, ExecutionError> {
        CellPrivateCleanup::finish_observed(self, performance)
    }
}

impl CleanupWork for CellPrivateRetirement {
    type Output = ();

    fn finish(self) -> Result<Self::Output, ExecutionError> {
        self.finish()
    }

    fn finish_observed(
        self,
        performance: Option<&std::sync::Arc<crate::raft::performance::Registry>>,
    ) -> Result<Self::Output, ExecutionError> {
        CellPrivateRetirement::finish_observed(self, performance)
    }
}

impl CleanupWork for CellCheckpointRetirement {
    type Output = CellCheckpointRetired;

    fn finish(self) -> Result<Self::Output, ExecutionError> {
        self.finish()
    }
}

pub(super) struct CleanupTask<T: CleanupWork = CellPrivateCleanup> {
    task: Option<crate::asyncrt::TaskHandle<Result<T::Output, ExecutionError>>>,
    input: Arc<Mutex<Option<T>>>,
    done: bool,
}

impl<T: CleanupWork> CleanupTask<T> {
    pub(super) fn new(input: T, domain: &crate::asyncrt::DomainToken) -> Self {
        Self::start(input, domain, None)
    }

    pub(super) fn observed(
        input: T,
        domain: &crate::asyncrt::DomainToken,
        performance: Arc<crate::raft::performance::Registry>,
    ) -> Self {
        Self::start(input, domain, Some(performance))
    }

    fn start(
        input: T,
        domain: &crate::asyncrt::DomainToken,
        performance: Option<Arc<crate::raft::performance::Registry>>,
    ) -> Self {
        use crate::raft::performance::Operation;
        let light = input.is_light();
        // The owner exists before spawning. A rejected/unentered closure owns
        // only a clone of this slot, never its last physical workspace pin.
        let mut owner = Self {
            task: None,
            input: Arc::new(Mutex::new(Some(input))),
            done: false,
        };
        if light {
            // Unentered work finishes on the owner's next poll or join.
            return owner;
        }
        let queue = performance
            .as_ref()
            .map(|p| p.timer(Operation::SqlCleanupQueue));
        let input = owner.input.clone();
        owner.task = domain
            .blocking(move || {
                if let Some(timer) = queue {
                    timer.finish(true);
                }
                let input = input.lock().unwrap().take().ok_or_else(unavailable)?;
                let physical = performance
                    .as_ref()
                    .map(|p| p.timer(Operation::SqlCleanupPhysical));
                let result = input.finish_observed(performance.as_ref());
                if let Some(timer) = physical {
                    timer.finish(result.is_ok());
                }
                result
            })
            .ok();
        owner
    }

    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<T::Output, ExecutionError>> {
        if self.done {
            return Poll::Ready(Err(ExecutionError::Invalid("cleanup already joined")));
        }
        let joined = if let Some(task) = &mut self.task {
            let joined = match Pin::new(task).poll(cx) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(joined) => joined,
            };
            self.task = None;
            Some(
                joined
                    .map_err(crate::raft::execution::storage)
                    .and_then(|result| result),
            )
        } else {
            None
        };
        let unentered = self.input.lock().unwrap().take();
        self.done = true;
        Poll::Ready(match unentered {
            // Admission refusal/cancellation never entered physical cleanup.
            // Finish it on the original blocking owner, as before the handoff.
            Some(input) => input.finish(),
            None => joined.unwrap_or_else(|| Err(ExecutionError::Invalid("cleanup input missing"))),
        })
    }

    pub(super) fn join(&mut self, waker: &Waker) -> Result<T::Output, ExecutionError> {
        let mut cx = Context::from_waker(waker);
        loop {
            match self.poll(&mut cx) {
                Poll::Pending => std::thread::park(),
                Poll::Ready(result) => return result,
            }
        }
    }
}

impl CleanupTask {
    pub(super) fn join_current(mut self) -> Result<(), ExecutionError> {
        self.join(&Waker::from(Arc::new(ThreadWake(std::thread::current()))))
    }
}

/// Both physical owners start independently. Join both even if the earlier
/// scratch release failed. The SQL worker keeps custody until both complete.
pub(super) struct WriterCleanup {
    scratch: Option<CleanupTask>,
    writer: CleanupTask,
    released: Result<(), ExecutionError>,
}

impl WriterCleanup {
    pub(super) fn new(scratch: Option<CleanupTask>, writer: CleanupTask) -> Self {
        Self {
            scratch,
            writer,
            released: Ok(()),
        }
    }

    pub(super) fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), ExecutionError>> {
        if let Some(scratch) = self.scratch.as_mut() {
            self.released = std::task::ready!(scratch.poll(cx));
            self.scratch = None;
        }
        let closed = std::task::ready!(self.writer.poll(cx));
        if matches!(&closed, Err(error) if super::preparation::task_failed(error)) {
            return Poll::Ready(closed);
        }
        Poll::Ready(std::mem::replace(&mut self.released, Ok(())).and(closed))
    }

    pub(super) fn join(&mut self, waker: &Waker) -> Result<(), ExecutionError> {
        let mut cx = Context::from_waker(waker);
        loop {
            match self.poll(&mut cx) {
                Poll::Pending => std::thread::park(),
                Poll::Ready(result) => return result,
            }
        }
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

impl<T: CleanupWork> Drop for CleanupTask<T> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        let waker = Waker::from(Arc::new(ThreadWake(std::thread::current())));
        if let Err(error) = self.join(&waker) {
            tracing::error!(%error, "failed to join private cleanup");
        }
    }
}

#[cfg(test)]
#[path = "cleanup_task_tests.rs"]
mod tests;
