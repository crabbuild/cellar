// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Production worker and cell limits in independently configured library hosts.
#![allow(clippy::disallowed_methods)]
#[path = "support/html.rs"]
mod fixture;
use anyhow::{ensure, Result};
use cellule::engine_api::{HttpResponse, RuntimeFetch, RuntimeOptions};
use cellule::generation::Generation;
use cellule::runtime::{RuntimeManager, StatelessRuntime};
use cellule::sdk::{
    Application, Cell, Context, ExecutionDomain, HandlerFuture, Invocation, Output, Registry,
    RuntimePolicy,
};
use cellule::worker_config::WorkerConfig;
use std::sync::atomic::{AtomicI64, Ordering};
use std::{collections::HashMap, future::Future, sync::Arc, time::Duration};
use tokio::sync::{mpsc, Semaphore};

struct Signals {
    started: mpsc::UnboundedSender<()>,
    release: Semaphore,
}

fn handler(signals: Arc<Signals>, event: Invocation) -> HandlerFuture<Output> {
    Box::pin(async move {
        let Invocation::Fetch(request) = event else {
            return Ok(Output::Done);
        };
        if request.url.ends_with("/hold") {
            signals.started.send(())?;
            signals.release.acquire().await?.forget();
        }
        Ok(Output::Http(HttpResponse {
            status: 200,
            body: b"answered".to_vec(),
            headers: Vec::new(),
            stream: None,
            websocket: None,
            write_position: None,
            observed_position: None,
        }))
    })
}

struct WaitingCell(Arc<Signals>);

/// Too far away to fire during a test.
const ALARM_MS: i64 = 4_000_000_000_000;

impl Cell for WaitingCell {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        let arms = matches!(&event, Invocation::Fetch(request) if request.url.ends_with("/alarm"));
        let answer = handler(self.0.clone(), event);
        Box::pin(async move {
            if arms {
                context.storage()?.set_alarm(ALARM_MS)?;
            }
            answer.await
        })
    }
}

fn signals() -> (Arc<Signals>, mpsc::UnboundedReceiver<()>) {
    let (started, receive) = mpsc::unbounded_channel();
    (
        Arc::new(Signals {
            started,
            release: Semaphore::new(0),
        }),
        receive,
    )
}

fn registry(signals: Arc<Signals>) -> Result<Registry> {
    let cells = signals.clone();
    Registry::new(move |_, event| handler(signals.clone(), event)).cell("Waiting", move |_, _| {
        Ok(Arc::new(WaitingCell(cells.clone())))
    })
}

fn policy(requests: usize, cells: usize, budget: Duration) -> RuntimePolicy {
    RuntimePolicy {
        max_stateless_workers: cells,
        max_stateless_requests: Some(requests),
        max_cells_per_worker: cells,
        max_cell_requests: requests,
        admission_wait: Duration::ZERO,
        handler_budget: budget,
        ..RuntimePolicy::default()
    }
}

async fn stateless(domain: &ExecutionDomain, signals: Arc<Signals>) -> Result<StatelessRuntime> {
    domain
        .run(async move {
            let config = WorkerConfig::new(fixture::graph("policy", "", vec![]).primary.options)
                .with_native_application(Arc::new(registry(signals)?));
            StatelessRuntime::start(Arc::new(config), "test".into(), "test".into())
        })
        .await?
}

fn fetch(
    runtime: &StatelessRuntime,
    path: &str,
) -> impl std::future::Future<Output = Result<HttpResponse>> + Send + 'static {
    runtime.fetch(
        format!("http://policy/{path}"),
        "GET".into(),
        Vec::new().into(),
        Vec::new(),
        None,
    )
}

async fn started(receive: &mut mpsc::UnboundedReceiver<()>) -> Result<()> {
    ensure!(tokio::time::timeout(Duration::from_secs(2), receive.recv())
        .await?
        .is_some());
    Ok(())
}

// A running turn plus a queued turn reaches the real pool's growth threshold.
// Keep the running turn on the blocking executor so the application's async
// executor remains free to admit the next event.
async fn saturated_worker_pool(
    domain: &ExecutionDomain,
    runtime: &StatelessRuntime,
    grows: bool,
) -> Result<()> {
    let slot = domain
        .run(async { runtime.isolates.admit(false).map(|a| a.slot().clone()) })
        .await??;
    let working = slot.clone();
    let (entered, receive) = tokio::sync::oneshot::channel();
    let (release, waiting) = std::sync::mpsc::channel();
    let active = domain.blocking(move || {
        tokio::runtime::Handle::current().block_on(working.turn(|_| {
            let _ = entered.send(());
            let _ = waiting.recv();
        }))
    })?;
    tokio::time::timeout(Duration::from_secs(2), receive).await??;
    let mut queued = Box::pin(slot.turn(|_| ()));
    std::future::poll_fn(|cx| {
        assert!(queued.as_mut().poll(cx).is_pending());
        std::task::Poll::Ready(())
    })
    .await;
    let admitted = domain
        .run(async { runtime.isolates.admit(false) })
        .await??;
    assert_eq!(admitted.slot().heap_id() != slot.heap_id(), grows);
    drop(admitted);
    drop(queued);
    release.send(())?;
    active.await?;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn caller_owned_local_set_can_still_enter_a_turn() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (signals, _) = signals();
    let runtime = stateless(&domain, signals).await?;
    let slot = domain
        .run(async { runtime.isolates.admit(false).map(|a| a.slot().clone()) })
        .await??;
    tokio::task::LocalSet::new()
        .run_until(domain.run(async { slot.turn(|_| 42).await }))
        .await?;
    drop(runtime);
    domain.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn domain_shutdown_joins_an_active_synchronous_turn() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (signals, _) = signals();
    let runtime = stateless(&domain, signals).await?;
    let slot = domain
        .run(async { runtime.isolates.admit(false).map(|a| a.slot().clone()) })
        .await??;
    let (entered, receive) = tokio::sync::oneshot::channel();
    let (release, waiting) = std::sync::mpsc::channel();
    let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let finished = completed.clone();
    let turn = domain.spawn(async move {
        slot.turn(move |_| {
            let _ = entered.send(());
            let _ = waiting.recv_timeout(Duration::from_secs(2));
            finished.store(true, std::sync::atomic::Ordering::Release);
        })
        .await;
    })?;
    receive.await?;
    domain.close();
    let mut shutdown = Box::pin(domain.shutdown());
    ensure!(
        tokio::time::timeout(Duration::from_millis(20), &mut shutdown)
            .await
            .is_err(),
        "shutdown returned while a synchronous turn was still active"
    );
    ensure!(!completed.load(std::sync::atomic::Ordering::Acquire));
    release.send(())?;
    shutdown.await;
    // Cancellation may discard the reply, but shutdown must join physical work.
    let _ = turn.await;
    ensure!(completed.load(std::sync::atomic::Ordering::Acquire));
    drop(runtime);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
async fn sqlite_turn_keeps_host_timers_running() -> Result<()> {
    host_timer_runs_during_a_sqlite_turn().await
}

// The turn wakes the timer's task on its own worker, where an idle worker
// cannot take it over.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlite_turn_keeps_host_timers_running_beside_an_idle_worker() -> Result<()> {
    host_timer_runs_during_a_sqlite_turn().await
}

// A SQLite busy wait in a synchronous turn must not strand the host timer
// that releases the writer. The external thread has a fallback so a regression
// fails boundedly instead of deadlocking the test runner.
async fn host_timer_runs_during_a_sqlite_turn() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let (signals, _) = signals();
    let runtime = stateless(&domain, signals).await?;
    let slot = domain
        .run(async { runtime.isolates.admit(false).map(|a| a.slot().clone()) })
        .await??;
    let directory = tempfile::tempdir()?;
    let path = directory.path().join("busy.sqlite");
    let writer = rusqlite::Connection::open(&path)?;
    writer.execute_batch("CREATE TABLE counter (value INTEGER); BEGIN IMMEDIATE")?;
    let reader = rusqlite::Connection::open(&path)?;
    reader.busy_timeout(Duration::from_secs(2))?;
    let (release, waiting) = std::sync::mpsc::channel();
    let writer = std::thread::spawn(move || -> Result<bool> {
        let timer_progressed = waiting.recv_timeout(Duration::from_secs(1)).is_ok();
        writer.execute_batch("COMMIT")?;
        Ok(timer_progressed)
    });
    let (entered, receive) = tokio::sync::oneshot::channel();
    let timer = domain.spawn(async move {
        receive.await?;
        cellule::asyncrt::sleep(Duration::from_millis(10)).await;
        let _ = release.send(());
        Ok::<_, anyhow::Error>(())
    })?;
    let services = domain.services();
    let turn = domain.spawn(async move {
        slot.turn(move |_| {
            ensure!(Arc::ptr_eq(&services, &cellule::asyncrt::services()));
            let _ = entered.send(());
            reader.execute_batch("BEGIN IMMEDIATE; INSERT INTO counter VALUES (1); COMMIT")?;
            Ok::<_, anyhow::Error>(())
        })
        .await
    })?;
    turn.await??;
    timer.await??;
    let progressed = writer.join().expect("SQLite writer panicked")?;
    drop(runtime);
    domain.shutdown().await;
    ensure!(progressed, "synchronous SQLite turn starved the host timer");
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn separate_hosts_enforce_worker_admission_and_handler_budgets() -> Result<()> {
    let first = ExecutionDomain::new(tokio::runtime::Handle::current());
    let second = ExecutionDomain::new(tokio::runtime::Handle::current());
    first
        .services()
        .configure_runtime(policy(1, 1, Duration::from_millis(250)))?;
    second
        .services()
        .configure_runtime(policy(3, 2, Duration::from_secs(10)))?;
    let (signals_a, mut started_a) = signals();
    let (signals_b, mut started_b) = signals();
    let runtime_a = stateless(&first, signals_a).await?;
    let runtime_b = stateless(&second, signals_b.clone()).await?;

    // Actual pool admission and placement use each host's own bounds.
    let a = first
        .run(async { runtime_a.isolates.admit(false) })
        .await??;
    assert!(first
        .run(async { runtime_a.isolates.admit(false) })
        .await?
        .is_err());
    let b = second
        .run(async {
            Ok::<_, anyhow::Error>((
                runtime_b.isolates.admit(false)?,
                runtime_b.isolates.admit(false)?,
                runtime_b.isolates.admit(false)?,
            ))
        })
        .await??;
    drop((a, b));
    saturated_worker_pool(&first, &runtime_a, false).await?;
    saturated_worker_pool(&second, &runtime_b, true).await?;
    assert_eq!(runtime_a.isolates.len(), 1);
    assert_eq!(runtime_b.isolates.len(), 2);

    // Build the drive in a different domain, then run it in the slot's owner.
    // Choosing the budget from the construction scope would select ten seconds.
    let slot = first
        .run(async { runtime_a.isolates.admit(false).map(|a| a.slot().clone()) })
        .await??;
    let (reply, receive) = tokio::sync::oneshot::channel();
    #[allow(clippy::async_yields_async)]
    // Construction and execution deliberately use different domains.
    let driving = second
        .run(async move {
            cellule::runtime::drive(
                slot,
                cellule::WorkerJob::Fetch {
                    queued_at: std::time::Instant::now(),
                    entrypoint: None,
                    invocation_limits: None,
                    url: "http://policy/hold".into(),
                    method: "GET".into(),
                    body: Vec::new().into(),
                    headers: Vec::new(),
                    request_id: None,
                    tail_report: None,
                    reply,
                },
                None,
            )
        })
        .await?;
    let drive_a = first.spawn(driving)?;
    started(&mut started_a).await?;
    let pending_b1 = second.spawn(fetch(&runtime_b, "hold"))?;
    let pending_b2 = second.spawn(fetch(&runtime_b, "hold"))?;
    started(&mut started_b).await?;
    started(&mut started_b).await?;
    assert!(first.run(fetch(&runtime_a, "instant")).await?.is_err());
    assert_eq!(second.run(fetch(&runtime_b, "instant")).await??.status, 200);
    let error = tokio::time::timeout(Duration::from_secs(2), receive)
        .await??
        .err()
        .expect("the owning host must expire its handler");
    assert!(format!("{error:#}").contains("250ms budget"), "{error:#}");
    drive_a.await?;
    assert_eq!(
        runtime_b.isolates.census().requests,
        2,
        "the other host still owns two pending handlers"
    );
    signals_b.release.add_permits(2);
    assert_eq!(pending_b1.await??.status, 200);
    assert_eq!(pending_b2.await??.status, 200);
    assert_eq!(first.run(fetch(&runtime_a, "instant")).await??.status, 200);
    first.shutdown().await;
    assert_eq!(second.run(fetch(&runtime_b, "instant")).await??.status, 200);
    second.shutdown().await;
    Ok(())
}

async fn cells(
    domain: &ExecutionDomain,
    signals: Arc<Signals>,
    options: RuntimeOptions,
) -> Result<RuntimeManager> {
    domain
        .run(async move {
            for cell in ["Waiting:one", "Waiting:two"] {
                std::fs::create_dir_all(options.data_dir.join(cell).join("ltx/e1"))?;
            }
            let generation = Generation::build_native(
                1,
                fixture::graph("policy", "", vec!["Waiting".into()]),
                fixture::generation_options(),
                HashMap::from([(
                    "policy".into(),
                    Arc::new(registry(signals)?) as Arc<dyn Application>,
                )]),
            )?;
            RuntimeManager::start(generation, options)
        })
        .await?
}

fn request(path: &str) -> RuntimeFetch {
    RuntimeFetch {
        url: format!("http://policy/{path}"),
        method: "GET".into(),
        body: Vec::new().into(),
        headers: Vec::new(),
        request_id: None,
        order: None,
        parent: None,
    }
}

async fn cell_fetch(runtime: RuntimeManager) -> Result<HttpResponse> {
    runtime
        .fetch_cell("Waiting:one".into(), None, request("hold"), None)
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn separate_hosts_enforce_cell_admission_and_cells_per_worker() -> Result<()> {
    let first = ExecutionDomain::new(tokio::runtime::Handle::current());
    let second = ExecutionDomain::new(tokio::runtime::Handle::current());
    first
        .services()
        .configure_runtime(policy(1, 1, Duration::from_secs(10)))?;
    second
        .services()
        .configure_runtime(policy(2, 2, Duration::from_secs(10)))?;
    let (signals_a, mut started_a) = signals();
    let (signals_b, mut started_b) = signals();
    let directory = tempfile::tempdir()?;
    let [options_a, options_b] =
        ["a", "b"].map(|name| fixture::runtime_options(directory.path().join(name)));
    let runtime_a = cells(&first, signals_a.clone(), options_a).await?;
    let runtime_b = cells(&second, signals_b.clone(), options_b).await?;
    for (domain, runtime, share_worker) in
        [(&first, &runtime_a, false), (&second, &runtime_b, true)]
    {
        domain
            .run(async {
                let (one, _) = runtime.start_cell("Waiting:one".into(), 1, false).await?;
                let (two, _) = runtime.start_cell("Waiting:two".into(), 1, false).await?;
                assert_eq!(one == two, share_worker);
                runtime.publish_cell("Waiting:one", 1)?;
                runtime.publish_cell("Waiting:two", 1)
            })
            .await??;
    }
    let a = first.spawn(cell_fetch(runtime_a.clone()))?;
    let b1 = second.spawn(cell_fetch(runtime_b.clone()))?;
    started(&mut started_a).await?;
    started(&mut started_b).await?;
    let refused_a = first.run(cell_fetch(runtime_a.clone())).await??;
    assert_eq!(refused_a.status, 503);
    assert!(refused_a
        .headers
        .contains(&("x-cellule-overload".into(), "cell".into())));
    let b2 = second.spawn(cell_fetch(runtime_b.clone()))?;
    started(&mut started_b).await?;
    assert_eq!(
        second.run(cell_fetch(runtime_b.clone())).await??.status,
        503
    );
    signals_a.release.add_permits(1);
    signals_b.release.add_permits(2);
    for answered in [a.await??, b1.await??, b2.await??] {
        assert_eq!(answered.status, 200);
    }
    for (domain, runtime) in [(&first, &runtime_a), (&second, &runtime_b)] {
        domain
            .run(async {
                runtime.swap_out_cell("Waiting:one", 1).await?;
                runtime.swap_out_cell("Waiting:two", 1).await
            })
            .await??;
    }
    first.shutdown().await;
    second.shutdown().await;
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn serial_callers_on_busy_cells_release_admission_after_reply() -> Result<()> {
    // A caller can issue its next request before the previous
    // driver exits. All cells sharing a worker must release admission promptly.
    const CELLS: usize = 16;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    domain
        .services()
        .configure_runtime(policy(4, CELLS, Duration::from_secs(10)))?;
    let directory = tempfile::tempdir()?;
    let path = directory.path();
    let names = (0..CELLS)
        .map(|i| format!("Waiting:{i}"))
        .collect::<Vec<_>>();
    for name in &names {
        std::fs::create_dir_all(path.join(name).join("ltx/e1"))?;
    }
    let runtime = cells(&domain, signals().0, fixture::runtime_options(path.into())).await?;
    domain
        .run(async {
            let mut worker = None;
            for name in &names {
                let (id, _) = runtime.start_cell(name.clone(), 1, false).await?;
                assert_eq!(*worker.get_or_insert(id), id);
                runtime.publish_cell(name, 1)?;
            }
            let callers = names.iter().map(|name| {
                let runtime = runtime.clone();
                async move {
                    for _ in 0..64 {
                        let response = runtime
                            .fetch_cell(name.clone(), None, request("read"), None)
                            .await?;
                        assert_eq!(response.status, 200, "one active caller on {name}");
                    }
                    Ok::<_, anyhow::Error>(())
                }
            });
            futures_util::future::try_join_all(callers).await?;
            for name in &names {
                runtime.swap_out_cell(name, 1).await?;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await??;
    domain.shutdown().await;
    Ok(())
}

// A caller may act on its answer at once: wait for the alarm, or send the next
// event. The host must not be behind it then.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_hears_of_an_alarm_before_its_caller_is_answered() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let directory = tempfile::tempdir()?;
    let heard = Arc::new(AtomicI64::new(0));
    let observed = heard.clone();
    let options = RuntimeOptions {
        alarm_observer: Arc::new(move |_, alarm| {
            // An answer that does not wait for the host arrives meanwhile.
            std::thread::sleep(Duration::from_millis(50));
            observed.store(alarm.at_ms().unwrap_or(0), Ordering::SeqCst);
        }),
        ..fixture::runtime_options(directory.path().into())
    };
    let runtime = cells(&domain, signals().0, options).await?;
    domain
        .run(async {
            runtime.start_cell("Waiting:one".into(), 1, false).await?;
            runtime.publish_cell("Waiting:one", 1)?;
            let answer = runtime
                .fetch_cell("Waiting:one".into(), None, request("alarm"), None)
                .await?;
            assert_eq!(answer.status, 200);
            assert_eq!(heard.load(Ordering::SeqCst), ALARM_MS);
            runtime.swap_out_cell("Waiting:one", 1).await
        })
        .await??;
    domain.shutdown().await;
    Ok(())
}

#[tokio::test]
async fn runtime_policy_rejects_invalid_limits_and_reconfiguration() -> Result<()> {
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    for invalid in [
        RuntimePolicy {
            max_stateless_workers: 0,
            ..Default::default()
        },
        RuntimePolicy {
            max_stateless_requests: Some(0),
            ..Default::default()
        },
        RuntimePolicy {
            max_cells_per_worker: 0,
            ..Default::default()
        },
        RuntimePolicy {
            max_cell_requests: 0,
            ..Default::default()
        },
        RuntimePolicy {
            max_outbound_rpc_requests: 0,
            ..Default::default()
        },
        RuntimePolicy {
            max_outbound_rpc_requests: usize::MAX,
            ..Default::default()
        },
        RuntimePolicy {
            max_outbound_rpc_bytes: 128 * 1024 - 1,
            ..Default::default()
        },
        RuntimePolicy {
            max_outbound_rpc_bytes: usize::MAX,
            ..Default::default()
        },
        RuntimePolicy {
            handler_budget: Duration::ZERO,
            ..Default::default()
        },
        RuntimePolicy {
            max_inbound_rpc_requests: 0,
            ..Default::default()
        },
        RuntimePolicy {
            max_inbound_rpc_tunnels: 0,
            ..Default::default()
        },
        RuntimePolicy {
            max_rpc_tunnels_per_peer: 0,
            ..Default::default()
        },
        RuntimePolicy {
            max_inbound_rpc_bytes: 128 * 1024 - 1,
            ..Default::default()
        },
        RuntimePolicy {
            rpc_tunnel_idle_timeout: Duration::ZERO,
            ..Default::default()
        },
        RuntimePolicy {
            rpc_tunnel_idle_timeout: Duration::from_nanos(1),
            ..Default::default()
        },
        RuntimePolicy {
            rpc_tunnel_idle_timeout: Duration::MAX,
            ..Default::default()
        },
    ] {
        assert!(domain.services().configure_runtime(invalid).is_err());
    }
    let valid = RuntimePolicy {
        max_stateless_requests: None,
        admission_wait: Duration::ZERO,
        ..Default::default()
    };
    domain.services().configure_runtime(valid)?;
    domain.services().configure_runtime(valid)?;
    assert_eq!(domain.services().runtime_policy(), valid);
    assert!(domain
        .services()
        .configure_runtime(RuntimePolicy::default())
        .is_err());
    let defaults = ExecutionDomain::new(tokio::runtime::Handle::current());
    assert_eq!(
        defaults.services().runtime_policy(),
        RuntimePolicy::default()
    );
    assert!(defaults.services().configure_runtime(valid).is_err());
    defaults.shutdown().await;
    domain.shutdown().await;
    assert!(domain.services().configure_runtime(valid).is_err());
    Ok(())
}

#[test]
fn library_runtime_policy_does_not_depend_on_process_environment() -> Result<()> {
    let output = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "separate_hosts_enforce_worker_admission_and_handler_budgets",
            "--nocapture",
        ])
        .env("CELLULE_MAX_STATELESS_ISOLATES", "unusable")
        .env("CELLULE_MAX_REQUESTS", "unusable")
        .env("CELLULE_MAX_CELL_REQUESTS", "unusable")
        .env("CELLULE_MAX_OUTBOUND_RPC_REQUESTS", "unusable")
        .env("CELLULE_MAX_OUTBOUND_RPC_BYTES", "unusable")
        .env("CELLULE_MAX_INBOUND_RPC_REQUESTS", "unusable")
        .env("CELLULE_MAX_INBOUND_RPC_BYTES", "unusable")
        .env("CELLULE_MAX_INBOUND_RPC_TUNNELS", "unusable")
        .env("CELLULE_MAX_RPC_TUNNELS_PER_PEER", "unusable")
        .env("CELLULE_RPC_TUNNEL_IDLE_MS", "unusable")
        .env("CELLULE_ADMISSION_WAIT_MS", "unusable")
        .env("CELLULE_HANDLER_BUDGET_S", "unusable")
        .output()?;
    ensure!(
        output.status.success(),
        "library runtime read the process environment:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

// Environment changes are confined to an exact-test subprocess.
#[test]
fn command_line_policy_resolves_environment_once() -> Result<()> {
    const CHILD: &str = "CELLULE_RUNTIME_POLICY_ADAPTER_CHILD";
    if std::env::var(CHILD).as_deref() == Ok("1") {
        let policy = RuntimePolicy::from_env()?;
        assert_eq!(
            policy,
            RuntimePolicy {
                max_stateless_workers: 2,
                max_stateless_requests: Some(7),
                max_cell_requests: 11,
                max_outbound_rpc_requests: 9,
                max_outbound_rpc_bytes: 128 * 1024,
                max_inbound_rpc_requests: 5,
                max_inbound_rpc_bytes: 128 * 1024,
                max_inbound_rpc_tunnels: 3,
                max_rpc_tunnels_per_peer: 2,
                rpc_tunnel_idle_timeout: Duration::from_millis(1_500),
                admission_wait: Duration::ZERO,
                handler_budget: Duration::from_secs(3),
                ..Default::default()
            }
        );
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let domain = ExecutionDomain::new(runtime.handle().clone());
        domain.services().configure_runtime(policy)?;
        std::env::set_var("CELLULE_HANDLER_BUDGET_S", "unusable");
        assert!(RuntimePolicy::from_env().is_err());
        runtime.block_on(domain.run(async {
            assert_eq!(
                cellule::engine_api::handler_budget(),
                Duration::from_secs(3)
            );
            assert_eq!(cellule::engine_api::admission_wait(), Duration::ZERO);
        }))?;
        runtime.block_on(domain.shutdown());
        return Ok(());
    }
    let output = std::process::Command::new(std::env::current_exe()?)
        .args([
            "--exact",
            "command_line_policy_resolves_environment_once",
            "--nocapture",
        ])
        .env_clear()
        .env(CHILD, "1")
        .env("CELLULE_MAX_STATELESS_ISOLATES", "2")
        .env("CELLULE_MAX_REQUESTS", "7")
        .env("CELLULE_MAX_CELL_REQUESTS", "11")
        .env("CELLULE_MAX_OUTBOUND_RPC_REQUESTS", "9")
        .env("CELLULE_MAX_OUTBOUND_RPC_BYTES", "131072")
        .env("CELLULE_MAX_INBOUND_RPC_REQUESTS", "5")
        .env("CELLULE_MAX_INBOUND_RPC_BYTES", "131072")
        .env("CELLULE_MAX_INBOUND_RPC_TUNNELS", "3")
        .env("CELLULE_MAX_RPC_TUNNELS_PER_PEER", "2")
        .env("CELLULE_RPC_TUNNEL_IDLE_MS", "1500")
        .env("CELLULE_ADMISSION_WAIT_MS", "0")
        .env("CELLULE_HANDLER_BUDGET_S", "3")
        .output()?;
    ensure!(
        output.status.success(),
        "CLI policy adapter failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    Ok(())
}

struct CloseDuringValidation {
    owner: Arc<ExecutionDomain>,
    validations: Arc<std::sync::atomic::AtomicUsize>,
    invocations: Arc<std::sync::atomic::AtomicUsize>,
    drops: Arc<std::sync::atomic::AtomicUsize>,
}

impl Application for CloseDuringValidation {
    fn invoke(self: Arc<Self>, _: Context, _: Invocation) -> HandlerFuture<Output> {
        self.invocations
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Box::pin(async { Ok(Output::Done) })
    }

    fn supports_cell(&self, _: &str) -> bool {
        self.validations
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        // This is a real application callback inside worker warmup. A caller
        // closing the owner can win while this synchronous poll is entered.
        self.owner.close();
        true
    }

    fn create_cell(
        &self,
        _: Context,
        _: &cellule::application::CellIdentity,
    ) -> Result<Arc<dyn Cell>> {
        anyhow::bail!("cell creation is not part of stateless warmup")
    }
}

impl Drop for CloseDuringValidation {
    fn drop(&mut self) {
        self.drops.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn closing_during_native_warmup_refuses_maintenance_without_panicking() -> Result<()> {
    use std::sync::atomic::{AtomicUsize, Ordering};
    let owner = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
    let validations = Arc::new(AtomicUsize::new(0));
    let invocations = Arc::new(AtomicUsize::new(0));
    let drops = Arc::new(AtomicUsize::new(0));
    let config = WorkerConfig::new(
        fixture::graph("closing-warmup", "", vec!["Closing".into()])
            .primary
            .options,
    )
    .with_native_application(Arc::new(CloseDuringValidation {
        owner: owner.clone(),
        validations: validations.clone(),
        invocations: invocations.clone(),
        drops: drops.clone(),
    }));
    let observed = owner
        .run(async move {
            std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                StatelessRuntime::start(Arc::new(config), "test".into(), "test".into())
            }))
        })
        .await;
    // Join before checking the result, including the failing pre-fix path.
    owner.shutdown().await;
    // Warmup may poll supports_cell again when its raft-class scan resolves
    // every class, so this proves only that the close happened in validation.
    ensure!(
        validations.load(Ordering::SeqCst) >= 1,
        "native validation did not enter"
    );
    ensure!(owner.is_closed());
    let result =
        observed?.map_err(|_| anyhow::anyhow!("native warmup panicked after domain closure"))?;
    let error = result
        .err()
        .ok_or_else(|| anyhow::anyhow!("closed-domain warmup returned a serving runtime"))?;
    ensure!(
        error
            .downcast_ref::<cellule::asyncrt::DomainClosed>()
            .is_some(),
        "closed-domain admission lost its typed cause: {error:#}"
    );
    ensure!(
        invocations.load(Ordering::SeqCst) == 0,
        "closed owner executed an application request"
    );
    ensure!(
        drops.load(Ordering::SeqCst) == 1,
        "closed warmup retained its application"
    );
    ensure!(
        tokio::spawn(async { 7 }).await? == 7,
        "closing the domain stopped its caller executor"
    );
    Ok(())
}
