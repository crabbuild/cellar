// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use std::sync::{mpsc, Arc, Barrier};
use tokio::runtime::{Handle, Runtime};

fn executor(workers: usize) -> (Runtime, Arc<AtomicUsize>) {
    let threads = Arc::new(AtomicUsize::new(0));
    let started = threads.clone();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(workers)
        .enable_all()
        .on_thread_start(move || {
            started.fetch_add(1, Ordering::SeqCst);
        })
        .build()
        .unwrap();
    (runtime, threads)
}

fn turn<T>(turn: impl FnOnce() -> T) -> T {
    run(&Handle::current(), turn)
}

/// Run one task on a worker, not on the thread that waits for it.
fn on_worker<T, F>(runtime: &Runtime, task: F) -> T
where
    T: Send + 'static,
    F: std::future::Future<Output = T> + Send + 'static,
{
    runtime.block_on(runtime.spawn(task)).unwrap()
}

/// A turn that blocks until a task of the same executor answers. The turn wakes
/// that task itself, so no other worker can have run it before.
async fn wait_for_a_task() -> Duration {
    let (ask, asked) = tokio::sync::oneshot::channel::<()>();
    let (answer, answered) = mpsc::channel();
    tokio::spawn(async move {
        asked.await.unwrap();
        tokio::time::sleep(Duration::from_millis(1)).await;
        answer.send(()).unwrap();
    });
    let started = Instant::now();
    turn(|| {
        ask.send(()).unwrap();
        answered
            .recv_timeout(Duration::from_secs(10))
            .expect("the turn starved the task that it woke");
    });
    started.elapsed()
}

#[test]
fn short_turns_wake_no_replacement() {
    // Waking a replacement starts a thread on the first turn of an executor. A
    // busy machine can stop a turn for long enough to need one, so try again.
    let quiet = (0..50).any(|_| {
        let (runtime, threads) = executor(2);
        on_worker(&runtime, async {
            for _ in 0..200 {
                turn(|| std::hint::black_box((0..100).sum::<u64>()));
                tokio::task::yield_now().await;
            }
        });
        let started = threads.load(Ordering::SeqCst);
        std::thread::sleep(Duration::from_millis(5));
        started <= 2
    });
    assert!(quiet, "short turns keep waking threads");
}

#[test]
fn a_long_turn_can_wait_for_a_task_that_it_woke() {
    for workers in [1, 2] {
        let (runtime, _) = executor(workers);
        for _ in 0..10 {
            let waited = on_worker(&runtime, wait_for_a_task());
            assert!(waited < Duration::from_secs(5), "{waited:?}");
        }
    }
}

#[test]
fn long_turns_that_wait_for_each_other_all_run() {
    // More than the threads that stand by, so that some wake a replacement.
    let threads = std::thread::available_parallelism().map_or(1, usize::from);
    let turns = 2 * threads + 20;
    let (runtime, _) = executor(1);
    let barrier = Arc::new(Barrier::new(turns));
    let tasks = (0..turns).map(|_| {
        let barrier = barrier.clone();
        runtime.spawn(async move {
            turn(|| barrier.wait());
        })
    });
    for task in tasks.collect::<Vec<_>>() {
        let ended = async { tokio::time::timeout(Duration::from_secs(30), task).await };
        runtime.block_on(ended).unwrap().unwrap();
    }
}

#[test]
fn a_turn_keeps_its_executor_and_reports_its_panic() {
    let (runtime, _) = executor(1);
    let id = runtime.handle().id();
    let inside = on_worker(&runtime, async { turn(|| Handle::current().id()) });
    assert_eq!(inside, id);
    let failed = runtime.spawn(async { turn(|| panic!("turn panic fixture")) });
    assert!(runtime.block_on(failed).unwrap_err().is_panic());
    // The worker is back, and a turn may still block on a future.
    let answer = on_worker(&runtime, async {
        turn(|| Handle::current().block_on(async { 7 }))
    });
    assert_eq!(answer, 7);
}

#[test]
fn a_worker_returns_to_its_executor_at_the_next_turn() {
    let (runtime, _) = executor(1);
    on_worker(&runtime, wait_for_a_task());
    let polled_by_relief = || on_worker(&runtime, async { STANDS_IN.get() });
    let started = Instant::now();
    loop {
        on_worker(&runtime, async { turn(|| ()) });
        if !polled_by_relief() {
            break;
        }
        assert!(started.elapsed() < Duration::from_secs(10));
    }
}

#[test]
fn the_tasks_of_a_domain_run_on_threads_of_their_executor() {
    const HOST: &str = "executor-thread";
    let calls = || *relief().unwrap().calls.lock().unwrap();
    let started = Instant::now();
    let elsewhere = |workers| loop {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(workers)
            .thread_name(HOST)
            .enable_all()
            .build()
            .unwrap();
        let domain = crate::asyncrt::ExecutionDomain::new(runtime.handle().clone());
        let before = calls();
        let turns = domain.spawn(async {
            let mut elsewhere = 0;
            for _ in 0..20 {
                let (ask, asked) = tokio::sync::oneshot::channel::<()>();
                let (answer, answered) = mpsc::channel();
                crate::asyncrt::spawn(async move {
                    asked.await.unwrap();
                    let thread = std::thread::current().name().map(str::to_string);
                    answer.send(thread).unwrap();
                })
                .detach();
                let polled_by = crate::asyncrt::turn_region(|| {
                    ask.send(()).unwrap();
                    answered
                        .recv_timeout(Duration::from_secs(10))
                        .expect("the turn starved the task that it woke")
                });
                elsewhere += usize::from(polled_by.as_deref() != Some(HOST));
            }
            elsewhere
        });
        let elsewhere = runtime.block_on(turns.unwrap()).unwrap();
        runtime.block_on(domain.shutdown());
        if calls() > before {
            break elsewhere;
        }
        // The turns of other tests can hold all relief threads for a while.
        assert!(
            started.elapsed() < Duration::from_secs(60),
            "no turn needed a relief thread"
        );
    };
    // A busy machine can start the thread of an executor too late, so try again.
    for workers in [1, 2] {
        assert!((0..50).any(|_| elsewhere(workers) == 0));
    }
}

#[test]
fn a_task_of_the_host_can_use_more_than_the_default_stack() {
    /// Uses 4 MiB, twice what a thread has by default.
    #[inline(never)]
    fn descend(frames: usize) -> usize {
        let mut frame = [0_u8; 16 * 1024];
        std::hint::black_box(&mut frame);
        let below = if frames > 1 { descend(frames - 1) } else { 0 };
        below + std::hint::black_box(&frame).len()
    }
    let (runtime, _) = executor(1);
    let started = Instant::now();
    let used = loop {
        on_worker(&runtime, wait_for_a_task());
        let task = async { STANDS_IN.get().then(|| descend(256)) };
        if let Some(used) = on_worker(&runtime, task) {
            break used;
        }
        assert!(started.elapsed() < Duration::from_secs(60));
    };
    assert_eq!(used, 4 * 1024 * 1024);
}

#[test]
fn an_executor_without_a_free_thread_does_not_hold_up_its_tasks() {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .max_blocking_threads(1)
        .enable_all()
        .build()
        .unwrap();
    let started = Instant::now();
    while !on_worker(&runtime, async { STANDS_IN.get() }) {
        assert!(started.elapsed() < Duration::from_secs(60));
        on_worker(&runtime, wait_for_a_task());
    }
    // These jobs keep all threads of the executor busy until a check fails or
    // the test releases them.
    let release = [(); 2].map(|()| {
        let (release, held) = mpsc::channel::<()>();
        let (begin, begun) = mpsc::channel();
        runtime.spawn_blocking(move || {
            begin.send(()).unwrap();
            held.recv()
        });
        begun.recv_timeout(Duration::from_secs(60)).unwrap();
        release
    });
    let waited = on_worker(&runtime, async {
        let started = Instant::now();
        for _ in 0..1_000 {
            assert!(STANDS_IN.get() && !hand_worker_back());
            turn(|| ());
        }
        started.elapsed()
    });
    // Each of them would have waited for a tick.
    assert!(waited < 1_000 * TICK / 2, "{waited:?}");
    drop(release);
    let started = Instant::now();
    while !on_worker(&runtime, async { !STANDS_IN.get() || hand_worker_back() }) {
        assert!(started.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn a_dropped_executor_leaves_nothing_behind() {
    // Every handle of the executor shares its thread hook, which holds this count.
    let (runtime, threads) = executor(1);
    let started = Instant::now();
    // A turn that finds no thread standing by queues no replacement.
    while relief().unwrap().ready.load(Ordering::SeqCst) == 0 {
        assert!(started.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(1));
    }
    on_worker(&runtime, async { turn(|| ()) });
    drop(runtime);
    while Arc::strong_count(&threads) > 1 {
        assert!(started.elapsed() < Duration::from_secs(10));
        std::thread::sleep(Duration::from_millis(5));
    }
}

#[test]
fn turns_of_mixed_length_finish_under_load() {
    let (runtime, _) = executor(4);
    let tasks = (0..100_u64).map(|task| {
        runtime.spawn(async move {
            let mut state = task.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
            for _ in 0..30 {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                match state % 30 {
                    0 => assert!(wait_for_a_task().await < Duration::from_secs(5)),
                    1 | 2 => turn(|| std::thread::sleep(Duration::from_micros(state % 5_000))),
                    3..=5 => tokio::time::sleep(Duration::from_micros(state % 900)).await,
                    _ => {
                        turn(|| std::hint::black_box((0..state % 5_000).sum::<u64>()));
                    }
                }
            }
        })
    });
    for task in tasks.collect::<Vec<_>>() {
        runtime.block_on(task).unwrap();
    }
}
