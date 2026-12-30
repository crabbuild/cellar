// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Replacements for the async workers that long synchronous turns hold.
//!
//! `tokio::task::block_in_place` wakes a replacement thread before it runs its
//! closure. Most turns end before that thread gets going, and then the wake-up
//! costs more than the turn. Here the replacement waits until it is needed:
//!
//! 1. Tokio starts it in the blocking pool of the entered runtime. A turn enters
//!    a runtime whose blocking threads all stand by, so it only joins a queue.
//! 2. A turn that ends takes its worker back, and its replacement has no work.
//! 3. A watcher calls one of the threads when a turn lasts longer than a tick.
//!    That thread runs the queue, and so becomes the worker of the long turn.
//!
//! A turn may therefore block, and even wait for a task that it woke: other
//! tasks lose its worker for a few milliseconds at most.
//!
//! The threads belong to the process. They hold nothing of a node, and all of
//! them sleep while no turn runs. They are not threads of the executor either:
//! the stack size, hooks and shutdown that its host chose do not apply to them.
//! A task of a domain therefore first passes the worker on to a thread of the
//! executor, and runs here only if that has none to spare. Other tasks can run
//! here until then.

// Turns run inside a domain. This module only decides which thread polls the
// tasks of their executor, below the boundary that the lint protects.
#![allow(clippy::disallowed_methods)]

use std::cell::Cell;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Condvar, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};

/// How often the watcher looks for long turns.
const TICK: Duration = Duration::from_millis(2);
/// The stack of a thread. Tasks of the host can run here, and a host whose tasks
/// need more than the default gave its own threads more. A thread takes memory
/// only for the part that it uses.
const STACK_BYTES: usize = 8 * 1024 * 1024;
/// How long a thread keeps a worker that no thread of its executor could take.
const KEEP: Duration = Duration::from_millis(50);
/// The watcher sleeps after so many ticks without a new turn.
const IDLE_TICKS: usize = 50;
/// The replacements of ended turns are cleared once so many wait, and before the
/// watcher sleeps. Each of them keeps a part of its executor alive.
const CLEAR: usize = 2048;

thread_local! {
    /// Whether this thread polls an executor that it does not belong to.
    static STANDS_IN: Cell<bool> = const { Cell::new(false) };
    /// When the executor last had no thread for the worker of this one.
    static REFUSED: Cell<Option<Instant>> = const { Cell::new(None) };
}

struct Relief {
    /// Only its blocking pool is used, and only for replacements.
    runtime: tokio::runtime::Runtime,
    /// Counts the calls of the watcher.
    calls: Mutex<usize>,
    called: Condvar,
    /// Threads that wait for a call.
    ready: AtomicUsize,
    /// Turns in progress, by the parity of the tick in which they began.
    turns: [AtomicUsize; 2],
    tick: AtomicUsize,
    /// Replacements that joined the queue since the last call.
    queued: AtomicUsize,
    asleep: AtomicBool,
    watcher: OnceLock<std::thread::Thread>,
}

struct Turn(&'static AtomicUsize);

impl Drop for Turn {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

/// Run a synchronous turn on a worker of `executor`, the multi-thread runtime
/// that polls the current task.
pub(crate) fn run<T>(executor: &tokio::runtime::Handle, turn: impl FnOnce() -> T) -> T {
    if STANDS_IN.get() {
        return tokio::task::block_in_place(|| {
            if returnable() {
                return_worker(executor);
            }
            turn()
        });
    }
    let Some((relief, _turn)) = relief().and_then(Relief::begin) else {
        return tokio::task::block_in_place(turn);
    };
    let _queue = relief.runtime.enter();
    tokio::task::block_in_place(|| {
        let _executor = executor.enter();
        turn()
    })
}

/// Pass the worker that polls the current task on, if this thread stands in for
/// one of its executor. False if the task can go on here. That also holds when
/// the executor has no thread to spare, since its tasks must not wait for one.
pub(crate) fn hand_worker_back() -> bool {
    STANDS_IN.get() && returnable() && {
        let executor = tokio::runtime::Handle::current();
        tokio::task::block_in_place(|| return_worker(&executor))
    }
}

/// Wait until a thread of `executor` has the worker that this thread gave up.
fn return_worker(executor: &tokio::runtime::Handle) -> bool {
    let (taken, wait) = std::sync::mpsc::channel::<()>();
    // The replacement is ahead of this job in the queue of the executor.
    executor.spawn_blocking(move || drop(taken));
    let returned = wait.recv_timeout(TICK) != Err(std::sync::mpsc::RecvTimeoutError::Timeout);
    REFUSED.set((!returned).then(Instant::now));
    returned
}

/// Whether the executor is worth another wait.
fn returnable() -> bool {
    REFUSED
        .get()
        .is_none_or(|refused| refused.elapsed() >= KEEP)
}

/// None if the threads could not start: then every turn wakes its replacement.
fn relief() -> Option<&'static Relief> {
    static RELIEF: OnceLock<Option<&'static Relief>> = OnceLock::new();
    *RELIEF.get_or_init(|| Relief::start().ok())
}

impl Relief {
    fn start() -> std::io::Result<&'static Self> {
        // Each worker can run one turn and still miss the thread that an
        // earlier turn needed.
        let threads = 2 * std::thread::available_parallelism().map_or(1, usize::from) + 2;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(threads)
            .thread_name("cellule-relief")
            .thread_stack_size(STACK_BYTES)
            .on_thread_start(|| STANDS_IN.set(true))
            .build()?;
        let relief: &'static Self = Box::leak(Box::new(Self {
            runtime,
            calls: Mutex::new(0),
            called: Condvar::new(),
            ready: AtomicUsize::new(0),
            turns: [AtomicUsize::new(0), AtomicUsize::new(0)],
            tick: AtomicUsize::new(0),
            queued: AtomicUsize::new(0),
            asleep: AtomicBool::new(false),
            watcher: OnceLock::new(),
        }));
        let watcher = std::thread::Builder::new()
            .name("cellule-relief".into())
            .spawn(|| relief.watch())?;
        relief.watcher.get_or_init(|| watcher.thread().clone());
        for _ in 0..threads {
            relief.runtime.spawn_blocking(|| relief.stand_by(0));
        }
        Ok(relief)
    }

    /// None if the turn could last and find no thread that stands by.
    fn begin(&'static self) -> Option<(&'static Self, Turn)> {
        let turns = &self.turns[self.tick.load(Ordering::SeqCst) % 2];
        turns.fetch_add(1, Ordering::SeqCst);
        let turn = Turn(turns);
        if self.turns() > self.ready.load(Ordering::SeqCst) {
            return None;
        }
        self.queued.fetch_add(1, Ordering::Relaxed);
        if self.asleep.load(Ordering::SeqCst) && self.asleep.swap(false, Ordering::SeqCst) {
            if let Some(watcher) = self.watcher.get() {
                watcher.unpark();
            }
        }
        Some((self, turn))
    }

    fn turns(&self) -> usize {
        let turns = |turns: &AtomicUsize| turns.load(Ordering::SeqCst);
        self.turns.iter().map(turns).sum()
    }

    /// Wait for a call, then run the replacements that were queued before it.
    fn stand_by(&'static self, joined: usize) {
        // The next worker can be one of another executor.
        REFUSED.set(None);
        let mut calls = self.calls.lock().unwrap_or_else(PoisonError::into_inner);
        self.ready.fetch_add(1, Ordering::SeqCst);
        while *calls == joined {
            calls = self
                .called
                .wait(calls)
                .unwrap_or_else(PoisonError::into_inner);
        }
        self.ready.fetch_sub(1, Ordering::SeqCst);
        let joined = *calls;
        drop(calls);
        // The pool is first in, first out. It has as many of these jobs as
        // threads, so none of its threads is ever idle and woken by a turn.
        self.runtime.spawn_blocking(move || self.stand_by(joined));
    }

    fn call(&self) {
        self.queued.store(0, Ordering::Relaxed);
        *self.calls.lock().unwrap_or_else(PoisonError::into_inner) += 1;
        self.called.notify_one();
    }

    fn watch(&self) {
        let (mut seen, mut idle) = (0, 0);
        loop {
            std::thread::park_timeout(TICK);
            let tick = self.tick.load(Ordering::Relaxed);
            let queued = self.queued.load(Ordering::Relaxed);
            idle = if queued == seen { idle + 1 } else { 0 };
            seen = queued;
            // The other parity counts the turns that began before this tick.
            let long = self.turns[(tick + 1) % 2].load(Ordering::SeqCst) > 0;
            let rest = idle >= IDLE_TICKS;
            if long || queued >= CLEAR || (rest && queued > 0) {
                self.call();
                seen = 0;
            }
            if !long {
                self.tick.store(tick.wrapping_add(1), Ordering::SeqCst);
            }
            if rest {
                idle = 0;
                self.sleep();
            }
        }
    }

    fn sleep(&self) {
        self.asleep.store(true, Ordering::SeqCst);
        // A turn that began earlier saw nobody to wake.
        if self.turns() > 0 {
            self.asleep.store(false, Ordering::SeqCst);
        }
        while self.asleep.load(Ordering::SeqCst) {
            std::thread::park();
        }
    }
}

#[cfg(test)]
#[path = "turn_relief_tests.rs"]
mod tests;
