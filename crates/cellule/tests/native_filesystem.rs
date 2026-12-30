// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Filesystem conformance through production invocation, transaction and proof paths.
// Cell's auto-trait checks traverse the native activation and HTTP client types.
#![recursion_limit = "256"]

use anyhow::{anyhow, Result};
use cellule::engine_api::{
    Compat, HttpResponse, RuntimeFetch, RuntimeOptions, WorkerConfigOptions,
};
use cellule::fleet::LoadedDeployment;
use cellule::generation::{DeploymentGraph, Generation, GenerationOptions};
use cellule::runtime::RuntimeManager;
use cellule::sdk::filesystem::{
    Directory, Errno, File, Filesystem, OpenOptions, Outcome, Policy, Seek, StatVfs,
};
use cellule::sdk::{Cell, Context, HandlerFuture, Invocation, Output, Registry, Storage};
use serde_json::json;
use std::{
    sync::{
        atomic::{AtomicBool, AtomicI64, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

#[path = "support/filesystem_admission.rs"]
mod admission;
#[path = "../../cellule-javascript/tests/support/native.rs"]
mod native;
#[path = "support/filesystem_readonly.rs"]
mod readonly;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readonly_filesystem_recovers_and_preserves_business_transactions() -> Result<()> {
    readonly::exercise(readonly::application(true)?, |_| {}).await
}
#[path = "support/filesystem_contracts.rs"]
mod contracts;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn host_filesystem_handle_admission_is_domain_owned() -> Result<()> {
    admission::run().await
}

fn response(value: &str) -> Output {
    Output::Http(HttpResponse {
        status: 200,
        body: value.as_bytes().to_vec(),
        stream: None,
        headers: Vec::new(),
        websocket: None,
        write_position: None,
        observed_position: None,
    })
}

#[derive(Default)]
struct Signals {
    retained_context: Mutex<Option<Context>>,
    retained_view: Mutex<Option<Filesystem>>,
    retained_storage: Mutex<Option<Storage>>,
    retained: Mutex<Option<File>>,
    retained_dir: Mutex<Option<Directory>>,
    clock: Arc<AtomicI64>,
    background_started: tokio::sync::Notify,
    background_release: tokio::sync::Notify,
    background_done: tokio::sync::Notify,
    background_baseline: Mutex<Option<StatVfs>>,
    transaction_started: tokio::sync::Notify,
    transaction_dropped: Arc<AtomicBool>,
    transaction_baseline: Mutex<Option<StatVfs>>,
}

struct DropFlag(Arc<AtomicBool>);

impl Drop for DropFlag {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

struct Workspace {
    signals: Arc<Signals>,
}

impl Cell for Workspace {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = invocation else {
                return Ok(Output::Done);
            };
            let path = url::Url::parse(&request.url)?.path().to_string();
            if path == "/denied" {
                let error = context.fs().err().unwrap();
                assert_eq!(error.code, "CapabilityMissing");
                assert_eq!(error.operation, "filesystem.acquire");
                return Ok(response("denied"));
            }
            let fs = context.fs()?;
            match path.as_str() {
                "/overwrite" => {
                    // No maintenance runs inside this turn. Replacing the
                    // same chunk must not fill the discarded-range quota.
                    let path = "/overwrite";
                    fs.write_file(path, b"seed")?;
                    let file = fs.open(path, OpenOptions::read_only())?;
                    let initial = file.fstat()?;
                    for i in 0..=fs.capabilities()?.limits.max_discarded_ranges {
                        let bytes = [i as u8; 256];
                        fs.write_file(path, &bytes)?;
                        assert_eq!(fs.read_file(path)?, bytes);
                    }
                    let overwritten = file.fstat()?;
                    assert_eq!(overwritten.inode, initial.inode);
                    assert_ne!(overwritten.version, initial.version);
                    fs.write_file(path, b"end")?;
                    assert_eq!(fs.read_file(path)?, b"end");
                    fs.truncate(path, 5)?;
                    assert_eq!(fs.read_file(path)?, b"end\0\0");
                    fs.write_file(path, b"")?;
                    assert!(fs.read_file(path)?.is_empty());
                    file.close()?;
                    Ok(response("overwritten"))
                }
                "/transactions" => {
                    contracts::transactions(&context).await?;
                    Ok(response("transactions"))
                }
                "/metadata" => {
                    contracts::metadata(&fs, &self.signals.clock)?;
                    contracts::directory_mutation(&fs)?;
                    contracts::directory_relative(&fs)?;
                    Ok(response("metadata"))
                }
                "/namespace" => {
                    contracts::namespace(&context)?;
                    Ok(response("namespace"))
                }
                "/reserved-namespace" => {
                    contracts::reserved_namespace(&fs)?;
                    Ok(response("reserved namespace"))
                }
                "/background" => {
                    while fs.collect_garbage()? > 0 {}
                    *self.signals.background_baseline.lock().unwrap() = Some(fs.statvfs()?);
                    fs.write_file("/background", b"before")?;
                    let file = fs.open("/background", OpenOptions::read_write())?;
                    fs.unlink("/background")?;
                    *self.signals.retained.lock().unwrap() = Some(file.dup()?);
                    *self.signals.retained_dir.lock().unwrap() = Some(fs.opendir("/")?);
                    *self.signals.retained_context.lock().unwrap() = Some(context.clone());
                    let before_foreign_calls = (fs.stat("/")?, fs.statvfs()?);
                    let signals = self.signals.clone();
                    context.wait_until(async move {
                        signals.background_started.notify_one();
                        signals.background_release.notified().await;
                        assert_eq!((fs.stat("/")?, fs.statvfs()?), before_foreign_calls);
                        assert_eq!(file.lseek(Seek::Current(0))?, 0);
                        file.pwrite(b"after!", 0)?;
                        fs.collect_garbage()?;
                        assert_eq!(file.fstat()?.nlink, 0);
                        let mut bytes = [0; 6];
                        file.read_exact(&mut bytes)?;
                        assert_eq!(&bytes, b"after!");
                        file.close()?;
                        fs.sync().await?;
                        signals.background_done.notify_one();
                        Ok(())
                    })?;
                    Ok(response("background accepted"))
                }
                "/foreign-handles" => {
                    let file = self.signals.retained.lock().unwrap();
                    let mut bytes = [0];
                    let error = file.as_ref().unwrap().read(&mut bytes).unwrap_err();
                    assert_eq!(
                        (error.errno, error.outcome),
                        (Errno::ESTALE, Outcome::NotApplied)
                    );
                    let directory = self.signals.retained_dir.lock().unwrap();
                    contracts::foreign_directory(
                        &context,
                        directory.as_ref().unwrap(),
                        Errno::ESTALE,
                    )?;
                    Ok(response("foreign handles refused"))
                }
                "/background-expired" => {
                    let error = self
                        .signals
                        .retained
                        .lock()
                        .unwrap()
                        .as_ref()
                        .unwrap()
                        .fstat()
                        .unwrap_err();
                    if error.errno == Errno::ESTALE {
                        return Ok(response("retiring"));
                    }
                    assert_eq!(error.errno, Errno::EBADF);
                    while fs.collect_garbage()? > 0 {}
                    let current = fs.statvfs()?;
                    let prior = self.signals.background_baseline.lock().unwrap();
                    let prior = prior.as_ref().unwrap();
                    assert_eq!(
                        (
                            current.logical_bytes,
                            current.allocated_bytes,
                            current.inodes
                        ),
                        (prior.logical_bytes, prior.allocated_bytes, prior.inodes)
                    );
                    self.signals
                        .retained
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap()
                        .close()?;
                    self.signals
                        .retained_dir
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap()
                        .closedir()?;
                    self.signals.retained_context.lock().unwrap().take();
                    Ok(response("background expired"))
                }
                "/retire-transaction" => {
                    *self.signals.transaction_baseline.lock().unwrap() = Some(fs.statvfs()?);
                    let nested_context = context.clone();
                    let signals = self.signals.clone();
                    context
                        .storage()?
                        .transaction(&context, move |outer| async move {
                            outer.fs()?.write_file("/retired-root", b"root")?;
                            outer.put_json("retired-root", &json!(true))?;
                            drop(outer.transaction(&nested_context, move |child| async move {
                                let _dropped = DropFlag(signals.transaction_dropped.clone());
                                let fs = child.fs()?;
                                fs.write_file("/retired-child", b"child")?;
                                child.put_json("retired-child", &json!(true))?;
                                let file = fs.open("/retired-child", OpenOptions::read_write())?;
                                *signals.retained.lock().unwrap() = Some(file.dup()?);
                                signals.transaction_started.notify_one();
                                std::future::pending::<()>().await;
                                file.close()?;
                                Ok(())
                            }));
                            std::future::pending::<()>().await;
                            Ok(())
                        })
                        .await?;
                    Err(anyhow!("retired transaction unexpectedly completed"))
                }
                "/retired-transaction-check" => {
                    for path in ["/retired-root", "/retired-child"] {
                        assert_eq!(fs.stat(path).unwrap_err().errno, Errno::ENOENT);
                    }
                    let storage = context.storage()?;
                    assert!(storage.get_json("retired-root")?.is_none());
                    assert!(storage.get_json("retired-child")?.is_none());
                    let current = fs.statvfs()?;
                    let prior = self.signals.transaction_baseline.lock().unwrap();
                    let prior = prior.as_ref().unwrap();
                    assert_eq!(
                        (
                            current.logical_bytes,
                            current.allocated_bytes,
                            current.inodes
                        ),
                        (prior.logical_bytes, prior.allocated_bytes, prior.inodes)
                    );
                    fs.write_file("/retired-child", b"new")?;
                    let old = self.signals.retained.lock().unwrap().take().unwrap();
                    assert_eq!(old.fstat().unwrap_err().errno, Errno::EBADF);
                    old.close()?;
                    assert_eq!(fs.read_file("/retired-child")?, b"new");
                    Ok(response("retired transaction rolled back"))
                }
                "/contracts" => {
                    contracts::permissions_and_sync_affinity(&context, &fs).await?;
                    Ok(response("contracts"))
                }
                "/exercise" => {
                    contracts::io_and_partial_outcomes(&context, &fs).await?;
                    Ok(response("exercised"))
                }
                "/capture" => {
                    *self.signals.retained_context.lock().unwrap() = Some(context.clone());
                    *self.signals.retained_view.lock().unwrap() = Some(fs.clone());
                    *self.signals.retained_storage.lock().unwrap() = Some(context.storage()?);
                    *self.signals.retained.lock().unwrap() =
                        Some(fs.open("/receipt.txt", OpenOptions::read_only())?);
                    Ok(response("captured"))
                }
                "/foreign-views" | "/retired-views" => {
                    let previous = self.signals.retained_view.lock().unwrap().clone().unwrap();
                    let storage = self
                        .signals
                        .retained_storage
                        .lock()
                        .unwrap()
                        .clone()
                        .unwrap();
                    contracts::preflight_authority(&context, &previous, &storage).await?;
                    if path == "/retired-views" {
                        self.signals.retained_view.lock().unwrap().take();
                        self.signals.retained_storage.lock().unwrap().take();
                    }
                    Ok(response("authority preflight refused"))
                }
                "/expired" => {
                    let retained = self.signals.retained.lock().unwrap().take().unwrap();
                    assert_eq!(retained.fstat().unwrap_err().errno, Errno::EBADF);
                    let previous = self
                        .signals
                        .retained_context
                        .lock()
                        .unwrap()
                        .take()
                        .unwrap();
                    let error = previous.fs().err().unwrap();
                    assert_eq!(
                        (error.operation, error.outcome),
                        ("filesystem.acquire", Outcome::NotApplied)
                    );
                    Ok(response("expired"))
                }
                "/recovered" => {
                    assert_eq!(fs.read_file("/receipt.txt")?, b"committed together");
                    assert_eq!(
                        context.storage()?.get_json("receipt")?,
                        Some(json!({"saved":true}))
                    );
                    fs.write_file("/after-recovery", b"new write")?;
                    fs.sync().await?;
                    Ok(response("recovered"))
                }
                "/isolated" => {
                    assert_eq!(fs.stat("/receipt.txt").unwrap_err().errno, Errno::ENOENT);
                    Ok(response("isolated"))
                }
                _ => Err(anyhow!("unknown filesystem test path")),
            }
        })
    }
}

fn deployment(script: &str, classes: Vec<String>, delete_alarm: bool) -> LoadedDeployment {
    LoadedDeployment {
        event_streams: Vec::new(),
        native: None,
        options: WorkerConfigOptions {
            stream_bindings: Vec::new(),
            src: String::new(),
            script_name: script.into(),
            do_classes: classes,
            bindings: Vec::new(),
            blob_bindings: Vec::new(),
            sql_bindings: Vec::new(),
            kv_bindings: Vec::new(),
            queue_bindings: Vec::new(),
            queue_consumers: Vec::new(),
            workflow_bindings: Vec::new(),
            vars: Vec::new(),
            node: "test".into(),
            modules: Vec::new(),
            compat: Compat {
                delete_all_deletes_alarm: delete_alarm,
                ..Default::default()
            },
        },
        script_name: script.into(),
        version: "test".into(),
        prefix: "test/".into(),
        asset_binding: None,
        loader_bindings: Vec::new(),
        assets: None,
        services: Vec::new(),
        crons: Vec::new(),
        cron_revision: None,
        containers: Vec::new(),
        fence_image: None,
        container_images: Vec::new(),
    }
}

async fn fetch(runtime: &RuntimeManager, scope: &str, path: &str) -> Result<HttpResponse> {
    runtime
        .fetch_cell(
            scope.into(),
            None,
            RuntimeFetch {
                url: format!("http://cell{path}"),
                method: "GET".into(),
                body: Vec::new().into(),
                headers: Vec::new(),
                request_id: Some(cellule::engine_api::next_request_id()),
                order: None,
                parent: None,
            },
            None,
        )
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn context_filesystem_transactions_descriptors_and_recovery() -> Result<()> {
    let clock = Arc::new(AtomicI64::new(1_700_000_000_000));
    let sample = clock.clone();
    let domain = cellule::sdk::ExecutionDomain::with_wall_clock(
        tokio::runtime::Handle::current(),
        Arc::new(move || sample.load(Ordering::SeqCst)),
    );
    let result = domain
        .run(async move { cellule::asyncrt::timeout(Duration::from_secs(45), run(clock)).await? })
        .await;
    domain.shutdown().await;
    result??;
    Ok(())
}

async fn run(clock: Arc<AtomicI64>) -> Result<()> {
    let limits = cellule::sdk::CellLimits {
        filesystem: cellule::sdk::filesystem::FilesystemLimits {
            max_transfer_bytes: 8,
            ..Default::default()
        },
        ..Default::default()
    };
    cellule::asyncrt::services().configure_cell_limits(limits)?;
    let signals = Arc::new(Signals {
        clock,
        ..Default::default()
    });
    let mut registry = Registry::new(|context, _| {
        Box::pin(async move {
            let error = context.fs().err().unwrap();
            assert_eq!(
                (error.operation, error.outcome),
                ("filesystem.acquire", Outcome::NotApplied)
            );
            Ok(response("stateless"))
        })
    });
    for class in ["Workspace", "Denied"] {
        let signals = signals.clone();
        registry = registry.cell(class, move |_, _| {
            Ok(Arc::new(Workspace {
                signals: signals.clone(),
            }))
        })?;
    }
    registry = registry.filesystem("Workspace", Policy::default())?;
    let application = Arc::new(registry) as Arc<dyn cellule::sdk::Application>;
    let graph = DeploymentGraph::single(deployment(
        "native-filesystem",
        vec!["Workspace".into(), "Denied".into()],
        false,
    ));
    let generation = Generation::build_native(
        1,
        graph,
        GenerationOptions {
            node: "test".into(),
            region: "test".into(),
        },
        std::collections::HashMap::from([("native-filesystem".into(), application)]),
    )?;
    let directory = tempfile::tempdir()?;
    let runtime = RuntimeManager::start(
        generation,
        RuntimeOptions {
            data_dir: directory.path().into(),
            replication: None,
            wake: None,
            alarm_observer: Arc::new(|_, _| {}),
            node: "test".into(),
            region: "test".into(),
            bucket: None,
        },
    )?;
    for scope in ["Workspace:one", "Workspace:two", "Denied:one"] {
        runtime
            .restore_cell(
                scope,
                &cellule_logic::RestoreSpec {
                    epoch: 1,
                    fresh: true,
                    took_over: false,
                    resume_local: false,
                    prior: None,
                },
            )
            .await?;
        runtime.start_cell(scope.into(), 1, true).await?;
        runtime.publish_cell(scope, 1)?;
    }
    let (gates, mut requests) = tokio::sync::mpsc::unbounded_channel();
    cellule::host_channels::set_gate_tx(gates);
    let (shutdown, mut shutdown_rx) = tokio::sync::watch::channel(false);
    let tickets = Arc::new(Mutex::new(Vec::new()));
    let collected = tickets.clone();
    let adapter = cellule::asyncrt::spawn(async move {
        while let Some(request) = cellule::asyncrt::select_biased! { "filesystem test proof adapter shutdown";
            _=shutdown_rx.changed()=>None,
            request=requests.recv()=>request,
        } {
            collected.lock().unwrap().push(request.ticket);
            let _ = request.reply.send(Ok(()));
        }
    });
    assert_eq!(
        runtime
            .fetch_worker("http://worker/".into(), "GET".into(), vec![], vec![])
            .await?
            .body,
        b"stateless"
    );
    assert_eq!(
        fetch(&runtime, "Denied:one", "/denied").await?.body,
        b"denied"
    );
    assert_eq!(
        fetch(&runtime, "Workspace:one", "/exercise").await?.body,
        b"exercised"
    );
    assert_eq!(
        fetch(&runtime, "Workspace:one", "/contracts").await?.body,
        b"contracts"
    );
    assert_eq!(
        fetch(&runtime, "Workspace:one", "/transactions")
            .await?
            .body,
        b"transactions"
    );
    assert_eq!(
        fetch(&runtime, "Workspace:one", "/overwrite").await?.body,
        b"overwritten"
    );
    assert_eq!(
        fetch(&runtime, "Workspace:one", "/metadata").await?.body,
        b"metadata"
    );
    assert_eq!(
        fetch(&runtime, "Workspace:one", "/namespace").await?.body,
        b"namespace"
    );
    assert_eq!(
        fetch(&runtime, "Workspace:one", "/reserved-namespace")
            .await?
            .body,
        b"reserved namespace"
    );
    let host = runtime.clone();
    let background =
        cellule::asyncrt::spawn(async move { fetch(&host, "Workspace:one", "/background").await });
    signals.background_started.notified().await;
    // The response completes while accepted background work still owns its
    // descriptors. A different cell cannot borrow them during that interval.
    assert_eq!(
        cellule::asyncrt::timeout(Duration::from_secs(2), background)
            .await???
            .body,
        b"background accepted"
    );
    assert_eq!(
        fetch(&runtime, "Workspace:two", "/foreign-handles")
            .await?
            .body,
        b"foreign handles refused"
    );
    signals.background_release.notify_one();
    signals.background_done.notified().await;
    let mut expired = false;
    for _ in 0..64 {
        if fetch(&runtime, "Workspace:one", "/background-expired")
            .await?
            .body
            == b"background expired"
        {
            expired = true;
            break;
        }
    }
    assert!(
        expired,
        "completed background event did not retire its file capabilities"
    );
    let host = runtime.clone();
    let transaction = cellule::asyncrt::spawn(async move {
        fetch(&host, "Workspace:one", "/retire-transaction").await
    });
    signals.transaction_started.notified().await;
    runtime.swap_out_cell("Workspace:one", 1).await?;
    assert!(transaction.await?.is_err());
    assert!(signals.transaction_dropped.load(Ordering::SeqCst));
    runtime.start_cell("Workspace:one".into(), 1, false).await?;
    runtime.publish_cell("Workspace:one", 1)?;
    assert_eq!(
        fetch(&runtime, "Workspace:one", "/retired-transaction-check")
            .await?
            .body,
        b"retired transaction rolled back"
    );
    assert_eq!(
        fetch(&runtime, "Workspace:one", "/capture").await?.body,
        b"captured"
    );
    assert_eq!(
        fetch(&runtime, "Workspace:two", "/foreign-views")
            .await?
            .body,
        b"authority preflight refused"
    );
    assert_eq!(
        fetch(&runtime, "Workspace:one", "/expired").await?.body,
        b"expired"
    );
    assert_eq!(
        fetch(&runtime, "Workspace:two", "/isolated").await?.body,
        b"isolated"
    );
    runtime.swap_out_cell("Workspace:one", 1).await?;
    runtime.start_cell("Workspace:one".into(), 1, false).await?;
    runtime.publish_cell("Workspace:one", 1)?;
    assert_eq!(
        fetch(&runtime, "Workspace:one", "/retired-views")
            .await?
            .body,
        b"authority preflight refused"
    );
    assert_eq!(
        fetch(&runtime, "Workspace:one", "/recovered").await?.body,
        b"recovered"
    );
    assert!(tickets
        .lock()
        .unwrap()
        .iter()
        .any(|ticket| ticket.channel == cellule_logic::Channel::Sync
            && ticket.epoch == Some(1)
            && ticket.position.is_some()));
    for scope in ["Workspace:one", "Workspace:two", "Denied:one"] {
        runtime.swap_out_cell(scope, 1).await?;
    }
    shutdown.send(true)?;
    adapter.await?;
    Ok(())
}
