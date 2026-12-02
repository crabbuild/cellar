// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Shared-group critical sections and joined invocation work.
//!
//! A shared-group invocation holds its cell's writer while it runs. A proven
//! SDK wait can park that writer only when every active framework task is
//! proven external I/O. A critical section is ordinary framework work, so while
//! it runs the writer stays installed and no other invocation of the cell
//! enters. The command joins the work before its receipt, so it also survives a
//! dropped result future. See
//! `docs/design/multi-raft/cell-groups/auxiliary-apis.md`.

use super::*;
use crate::native_worker::Ready;
use futures_util::future::FutureExt;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::Poll;
use std::time::Duration;

const MAX_DEPTH: usize = 64;
const LIMIT: Duration = Duration::from_secs(30);
const TIMED_OUT: &str = "A call to blockConcurrencyWhile() in a Durable Object waited for too \
     long. The call was canceled and the Durable Object was reset.";

/// Critical sections of one shared invocation or constructor context.
#[derive(Default)]
pub(crate) struct Blocks {
    current: Mutex<Option<Arc<Block>>>,
    initializing: AtomicBool,
    initialization: Mutex<Vec<Ready>>,
}

impl Blocks {
    /// Mark constructor execution. Top-level blocks started before
    /// `finish_initialization` gate the constructed instance's invocations.
    pub(crate) fn begin_initialization(&self) {
        self.initializing.store(true, Ordering::Release);
    }

    pub(crate) fn finish_initialization(&self) -> Vec<Ready> {
        self.initializing.store(false, Ordering::Release);
        std::mem::take(&mut *self.initialization.lock().unwrap())
    }
}

struct Block {
    depth: usize,
    children: Mutex<Vec<Ready>>,
}

struct Current<'a> {
    blocks: &'a Blocks,
    previous: Option<Arc<Block>>,
}

impl<'a> Current<'a> {
    fn enter(blocks: &'a Blocks, block: Arc<Block>) -> Self {
        let previous = blocks.current.lock().unwrap().replace(block);
        Self { blocks, previous }
    }
}

impl Drop for Current<'_> {
    fn drop(&mut self) {
        *self.blocks.current.lock().unwrap() = self.previous.take();
    }
}

/// Schedule framework work that the command joins before its receipt. The work
/// is not external I/O, so the command keeps its writer until it finishes.
pub(crate) fn schedule_joined(context: &Context, work: HandlerFuture<()>) -> Result<()> {
    let authority = context
        .raft_storage
        .as_ref()
        .ok_or(consensus::CommandFailure::UnsupportedCapability)?;
    crate::storage::schedule_raft_work(authority, work)
}

impl Context {
    pub(super) fn shared_block_concurrency_while<T, F, Fut>(&self, callback: F) -> HandlerFuture<T>
    where
        T: Send + 'static,
        F: FnOnce(Context) -> Fut + Send + 'static,
        Fut: Future<Output = Result<T>> + Send + 'static,
    {
        let prepared = (|| -> Result<_> {
            self.check_binding_turn()?;
            anyhow::ensure!(
                self.identity.is_some(),
                "stateless handlers have no cell input gate"
            );
            let resources = self
                .raft_storage
                .as_ref()
                .ok_or(consensus::CommandFailure::UnsupportedCapability)?
                .resources
                .clone();
            let blocks = &self.state.shared_blocks;
            let parent = blocks.current.lock().unwrap().clone();
            let depth = parent.as_ref().map_or(1, |parent| parent.depth + 1);
            anyhow::ensure!(
                depth <= MAX_DEPTH,
                "blockConcurrencyWhile() calls are nested too deeply."
            );
            let block = Arc::new(Block {
                depth,
                children: Mutex::new(Vec::new()),
            });
            let (done, receive_done) = tokio::sync::oneshot::channel();
            let ready: Ready = async move {
                receive_done
                    .await
                    .unwrap_or_else(|_| Err("native critical section was abandoned".into()))
            }
            .boxed()
            .shared();
            let (answer, receive) = tokio::sync::oneshot::channel();
            let context = self.clone();
            let work: HandlerFuture<()> = Box::pin(async move {
                let result: Result<T> = async {
                    context.check_binding_turn()?;
                    let future = {
                        let _current = Current::enter(&context.state.shared_blocks, block.clone());
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            callback(context.clone())
                        }))
                        .map_err(crate::native_worker::panic_error)?
                    };
                    let mut future = std::pin::pin!(future);
                    let polled = std::future::poll_fn(|cx| {
                        let _current = Current::enter(&context.state.shared_blocks, block.clone());
                        std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                            future.as_mut().poll(cx)
                        }))
                        .unwrap_or_else(|panic| {
                            Poll::Ready(Err(crate::native_worker::panic_error(panic)))
                        })
                    });
                    let value = crate::asyncrt::timeout(LIMIT, polled)
                        .await
                        .map_err(|_| anyhow!(TIMED_OUT))??;
                    // Nested blocks that the callback started without awaiting
                    // still finish before this one, as with Fleet.
                    loop {
                        let children = std::mem::take(&mut *block.children.lock().unwrap());
                        if children.is_empty() {
                            break;
                        }
                        for child in children {
                            child.await.map_err(anyhow::Error::msg)?;
                        }
                    }
                    Ok(value)
                }
                .await;
                match result {
                    Ok(value) => {
                        let _ = done.send(Ok(()));
                        let _ = answer.send(Ok(value));
                        Ok(())
                    }
                    Err(error) => {
                        // Fleet resets the object. Fail the whole invocation,
                        // discarding its private writes, and never return the
                        // instance to the activation cache.
                        let reason = format!("{error:#}");
                        resources.retire_after_commit.store(true, Ordering::Release);
                        let _ = done.send(Err(reason.clone()));
                        let _ = answer.send(Err(anyhow!(reason)));
                        Err(error)
                    }
                }
            });
            schedule_joined(self, work)?;
            // Register only scheduled work, so a refused block never leaves its
            // parent or the first invocation waiting on an abandoned child.
            if let Some(parent) = parent {
                parent.children.lock().unwrap().push(ready);
            } else if blocks.initializing.load(Ordering::Acquire) {
                blocks.initialization.lock().unwrap().push(ready);
            }
            Ok(receive)
        })();
        Box::pin(async move {
            prepared?
                .await
                .unwrap_or_else(|_| Err(anyhow!("native critical section was abandoned")))
        })
    }
}

/// A shared cell whose constructor started critical sections. Every invocation
/// waits for them, so a handler never observes uninitialized state.
pub(crate) struct Initialized {
    cell: Arc<dyn Cell>,
    pending: Mutex<Vec<Ready>>,
}

impl Initialized {
    pub(crate) fn wrap(cell: Arc<dyn Cell>, pending: Vec<Ready>) -> Arc<dyn Cell> {
        if pending.is_empty() {
            return cell;
        }
        Arc::new(Self {
            cell,
            pending: Mutex::new(pending),
        })
    }
}

impl Cell for Initialized {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        let pending = self.pending.lock().unwrap().clone();
        if pending.is_empty() {
            return self.cell.clone().invoke(context, invocation);
        }
        Box::pin(async move {
            for ready in pending {
                ready.await.map_err(anyhow::Error::msg)?;
            }
            self.pending.lock().unwrap().clear();
            self.cell.clone().invoke(context, invocation).await
        })
    }
}
