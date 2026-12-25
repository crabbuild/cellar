// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

#![cfg(any(feature = "unkernel", feature = "unkernel-wasmtime"))]
#![allow(clippy::disallowed_methods)]

use anyhow::{ensure, Result};
use cellar::sdk::*;
use cellar_container::{
    unkernel::{Config, Job, Unkernel},
    Adapter, Limits, Operation, Ownership, Validation,
};
use serde_json::{json, Value};
use std::{path::PathBuf, sync::Arc, time::Duration};

#[path = "../../cellar-javascript/tests/support/native.rs"]
mod native;

struct App(Arc<Unkernel>);

impl Application for App {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let name = if matches!(
                request.url.rsplit('/').next(),
                Some("full" | "reuse" | "busy")
            ) {
                "bob"
            } else {
                "alice"
            };
            let response = context
                .namespace("COUNTERS")?
                .get_by_name(name)
                .fetch(&context, request)
                .await?;
            Ok(Output::Http(response))
        })
    }

    fn supports_cell(&self, class: &str) -> bool {
        class == "Counter"
    }

    fn create_cell(&self, _: Context, _: &CellIdentity) -> Result<Arc<dyn Cell>> {
        Ok(Arc::new(Root(self.0.clone())))
    }
}

struct Root(Arc<Unkernel>);

impl Cell for Root {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            use Operation::*;
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let session = Adapter::new(self.0.clone()).session();
            let limits = Limits {
                max_body_bytes: 8192,
            };
            let call = async |op: Operation, input: Value| {
                session.execute(&context, op, input, &limits).await
            };
            let start = async || call(Start, json!({"options":{}})).await;
            let file = "/tmp/data ' ?é";
            match request.url.rsplit('/').next().unwrap() {
                "job" => {
                    let job = Job::new([
                        "sh",
                        "-ec",
                        r#"cat "$1"; cat "$2" >&2; exit 9"#,
                        "test",
                        "/tmp/a b",
                        "/tmp/c",
                    ])
                    .file("/tmp/a b", [0, 255])
                    .file("/tmp/c", [128, 42])
                    .max_output_bytes(4);
                    let result = self.0.run(&context, job).await?;
                    ensure!(result.stdout == [0, 255] && result.stderr == [128, 42]);
                    ensure!(result.exit_code == 9);
                }
                "job-errors" => {
                    let bad = Job::new(["cat"]).file("../bad", []);
                    ensure!(self
                        .0
                        .run(&context, bad)
                        .await
                        .unwrap_err()
                        .is::<Validation>());
                    let missing = Job::new(["true"]).file("/no-such-dir/data", b"x");
                    ensure!(self.0.run(&context, missing).await.is_err());
                    ensure!(self.0.active_guests() == 0);
                    let large =
                        Job::new(["sh", "-ec", "printf ab; printf cd >&2"]).max_output_bytes(3);
                    ensure!(self.0.run(&context, large).await.is_err());
                    ensure!(self.0.active_guests() == 0);
                    let clean = Job::new(["sh", "-ec", "test ! -e '/tmp/a b' && test ! -e /tmp/c"]);
                    ensure!(self.0.run(&context, clean).await?.exit_code == 0);
                }
                "job-cancel" => {
                    let work = self.0.run(&context, Job::new(["sleep", "30"]));
                    ensure!(cellar::asyncrt::timeout(Duration::from_secs(1), work)
                        .await
                        .is_err());
                    cellar::asyncrt::timeout(Duration::from_secs(5), async {
                        while self.0.active_guests() != 0 {
                            cellar::asyncrt::sleep(Duration::from_millis(10)).await;
                        }
                    })
                    .await?;
                }
                "job-full" => {
                    ensure!(session.running_snapshot(&context)?);
                    let denied = self.0.run(&context, Job::new(["true"])).await;
                    ensure!(denied.unwrap_err().is::<Validation>());
                    ensure!(session.running_snapshot(&context)?);
                }
                "parallel" => {
                    let job = |data: u8| Job::new(["cat", "/tmp/data"]).file("/tmp/data", [data]);
                    let (a, b) = futures_util::join!(
                        self.0.run(&context, job(1)),
                        self.0.run(&context, job(2))
                    );
                    ensure!(a?.stdout == [1] && b?.stdout == [2]);
                }
                "start" => {
                    ensure!(!session.running_snapshot(&context)?);
                    for options in [
                        json!({"enable_internet":true}),
                        json!({"snapshot":"old"}),
                        json!({"entrypoint":[]}),
                    ] {
                        ensure!(call(Start, json!({"options":options}))
                            .await
                            .unwrap_err()
                            .is::<Validation>());
                    }
                    context.storage()?.put_json("progress", &json!(42))?;
                    ensure!(start().await?.is_string());
                    let output = call(ExecOutput, json!({"options":{"cmd":["sh","-c","ls /sys/class/net; printf err >&2; exit 7"]},"max_bytes":6})).await?;
                    ensure!(
                        output == json!({"exit_code":7,"stdout":"bG8K","stderr":"ZXJy"}),
                        "{output}"
                    );
                    call(WriteFile, json!({"path":file,"mode":416,"data":"AP8q"})).await?;
                    // A warm guest can outlive the invocation that opened a pipe.
                    let handle = call(Exec, json!({"options":{"cmd":["cat"]}})).await?;
                    context.storage()?.put_json("old_handle", &handle)?;
                }
                "full" => {
                    ensure!(!session.running_snapshot(&context)?);
                    ensure!(start().await.unwrap_err().is::<Validation>());
                }
                "restored" => {
                    ensure!(!session.running_snapshot(&context)?);
                    ensure!(context.storage()?.get_json("progress")? == Some(json!(42)));
                    start().await?;
                    let command = ["sh", "-c", r#"test ! -e "$1" && uname -s"#, "check", file];
                    let result = call(
                        ExecOutput,
                        json!({"options":{"cmd":command},"max_bytes":32}),
                    )
                    .await?;
                    ensure!(
                        result["exit_code"] == 0 && result["stdout"] == "TGludXgK",
                        "{result}"
                    );
                    call(Destroy, json!({})).await?;
                }
                "expiry" => {
                    start().await?;
                    ensure!(session.running_snapshot(&context)?);
                    ensure!(call(Monitor, json!({})).await? == 137);
                    ensure!(!session.running_snapshot(&context)?);
                }
                "reuse" => {
                    start().await?;
                    ensure!(call(WaitPort, json!({"port":8081,"timeout_ms":50}))
                        .await
                        .is_err());
                    let listener = call(
                        Exec,
                        json!({"options":{"cmd":["nc","-l","-p","8081","127.0.0.1"]}}),
                    )
                    .await?;
                    call(WaitPort, json!({"port":8081,"timeout_ms":2000})).await?;
                    call(Release, json!({"id":listener})).await?;
                    call(Destroy, json!({})).await?;
                }
                "files" => {
                    ensure!(session.running_snapshot(&context)?);
                    let old = context.storage()?.get_json("old_handle")?.unwrap();
                    ensure!(call(ExecInfo, json!({"id":old})).await.is_err());
                    ensure!(call(ReadFile, json!({"path":file,"max_bytes":3})).await? == "AP8q");
                    let stat = call(StatFile, json!({"path":file})).await?;
                    ensure!(stat["mode"] == 416 && stat["size"] == 3);
                    let list = call(
                        ListFiles,
                        json!({"path":"/tmp","max_entries":16,"max_bytes":4096}),
                    )
                    .await?;
                    ensure!(list.as_array().unwrap().contains(&stat));
                    ensure!(!call(ReadFile, json!({"path":file,"max_bytes":2}))
                        .await
                        .unwrap_err()
                        .is::<Validation>());
                    ensure!(call(ExecOutput,json!({"options":{"cmd":["sh","-c","printf abc; printf def >&2"]},"max_bytes":5})).await.is_err());
                    call(Signal, json!({"signal":15})).await?;
                    ensure!(call(Monitor, json!({})).await? == 143);
                }
                "replace" => {
                    ensure!(call(Reconcile, json!({})).await?["state"] == "stopped");
                    start().await?;
                    ensure!(context.storage()?.get_json("progress")? == Some(json!(42)));
                    let output = call(
                        ExecOutput,
                        json!({"options":{"cmd":["test","!","-e",file]},"max_bytes":32}),
                    )
                    .await?;
                    ensure!(output["exit_code"] == 0);
                    let id = call(Exec, json!({"options":{"cmd":["cat"]}})).await?;
                    call(WriteStdin, json!({"id":id,"data":"AP8q"})).await?;
                    call(CloseStdin, json!({"id":id})).await?;
                    ensure!(call(ReadStdout, json!({"id":id})).await? == "AP8q");
                    ensure!(call(ReadStdout, json!({"id":id})).await? == "");
                    ensure!(call(ReadStderr, json!({"id":id})).await? == "");
                    ensure!(call(WaitExec, json!({"id":id})).await? == 0);
                    call(Release, json!({"id":id})).await?;
                    let tty = call(Exec,json!({"options":{"cmd":["sh","-c","stty size; exec cat"],"pty":{"cols":83,"rows":32}}})).await?;
                    ensure!(call(ExecInfo, json!({"id":tty})).await?["is_pty"] == true);
                    ensure!(call(ReadStdout, json!({"id":tty})).await? == "MzIgODMNCg==");
                    call(ResizeExec, json!({"id":tty,"cols":100,"rows":40})).await?;
                    call(KillExec, json!({"id":tty,"signal":9})).await?;
                    ensure!(call(ReadStdout, json!({"id":tty})).await? == "");
                    ensure!(call(WaitExec, json!({"id":tty})).await? == 137);
                    call(Release, json!({"id":tty})).await?;
                    let old = call(Exec, json!({"options":{"cmd":["cat"]}})).await?;
                    start().await?;
                    ensure!(call(ExecInfo, json!({"id":old})).await.is_err());
                    call(Destroy, json!({})).await?;
                    ensure!(!session.running_snapshot(&context)?);
                }
                "busy" => {
                    // Exercise two guests sharing one compiled image. Bob must
                    // have private RAM and his interruption must spare Alice.
                    start().await?;
                    ensure!(call(ReadFile, json!({"path":file,"max_bytes":3}))
                        .await
                        .is_err());
                    let data = "AP8q".repeat(2048);
                    call(WriteFile, json!({"path":file,"mode":384,"data":data})).await?;
                    ensure!(call(ReadFile, json!({"path":file,"max_bytes":8192})).await? == data);
                    let work = call(
                        ExecOutput,
                        json!({"options":{"cmd":["sh","-c","while :; do :; done"]},"max_bytes":32}),
                    );
                    ensure!(cellar::asyncrt::timeout(Duration::from_secs(1), work)
                        .await
                        .is_err());
                    ensure!(call(Monitor, json!({})).await? == 137);
                }
                "cancel" => {
                    start().await?;
                    let work = call(
                        ExecOutput,
                        json!({"options":{"cmd":["sleep","30"]},"max_bytes":32}),
                    );
                    ensure!(cellar::asyncrt::timeout(Duration::from_secs(1), work)
                        .await
                        .is_err());
                    ensure!(call(Monitor, json!({})).await? == 137);
                }
                "exit" => {
                    call(
                        Start,
                        json!({"options":{"entrypoint":["sh","-c","exit 19"]}}),
                    )
                    .await?;
                    ensure!(call(Monitor, json!({})).await? == 19);
                    ensure!(!session.running_snapshot(&context)?);
                }
                _ => anyhow::bail!("unknown fixture route"),
            }
            Ok(Output::Http(
                http::Response::from_json(&json!(true))?.into_http(&context)?,
            ))
        })
    }
}

#[cfg(feature = "unkernel")]
#[test]
fn configuration_requires_explicit_ownership_and_host_paths() {
    assert!(Config::new("Counter", "/node", "/sdk", Ownership::RequireProviderFence).is_err());
    assert!(Config::new("Counter", "node", "/sdk", Ownership::LocalChecksAndExpiry).is_err());
    let config = Config::new("Counter", "/node", "/sdk", Ownership::LocalChecksAndExpiry).unwrap();
    assert!(config.limits(0, 96, Duration::from_secs(60)).is_err());
}

const LIFECYCLE: &[(&str, usize)] = &[
    ("job", 0),
    ("job-errors", 0),
    ("job-cancel", 0),
    ("start", 1),
    ("job-full", 1),
    ("full", 1),
    ("files", 0),
    ("replace", 0),
    ("cancel", 0),
    ("exit", 0),
    ("start", 1),
];
const EXPIRY: &[(&str, usize)] = &[("expiry", 0), ("reuse", 0)];

#[cfg(feature = "unkernel-wasmtime")]
#[test]
fn refuse_a_different_kernel_before_compilation() {
    assert!(cellar_container::unkernel::Image::compile(b"not unkernel").is_err());
}

#[cfg(feature = "unkernel-wasmtime")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires python3 tools/qualification/unkernel/fetch.py"]
async fn embedded_wasmtime_without_node() -> Result<()> {
    use cellar_container::unkernel::Image;
    let kernel = std::fs::read(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/qualification/unkernel/unkernel.wasm"),
    )?;
    let image = Arc::new(Image::compile(&kernel)?);
    drop(kernel);
    ensure!(Config::wasmtime("Counter", image.clone(), Ownership::RequireProviderFence).is_err());
    let config = || Config::wasmtime("Counter", image.clone(), Ownership::LocalChecksAndExpiry);
    let directory = tempfile::tempdir()?;
    exercise(&directory, config()?, 1, 120, LIFECYCLE).await?;
    exercise(&directory, config()?, 1, 120, &[("restored", 0)]).await?;
    exercise(
        &directory,
        config()?,
        2,
        120,
        &[
            ("parallel", 0),
            ("start", 1),
            ("job", 1),
            ("busy", 1),
            ("files", 0),
        ],
    )
    .await?;
    exercise(&directory, config()?, 1, 6, EXPIRY).await
}

#[cfg(feature = "unkernel")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Node >=24.20 and npm ci in tools/qualification/unkernel"]
async fn cell_owns_a_bounded_disposable_linux_guest() -> Result<()> {
    exercise(&tempfile::tempdir()?, node_config()?, 1, 120, LIFECYCLE).await
}

#[cfg(feature = "unkernel")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires Node >=24.20 and npm ci in tools/qualification/unkernel"]
async fn expiry_releases_the_only_guest_slot_for_another_cell() -> Result<()> {
    exercise(&tempfile::tempdir()?, node_config()?, 1, 6, EXPIRY).await
}

#[cfg(feature = "unkernel")]
fn node_config() -> Result<Config> {
    let executable = std::process::Command::new("node")
        .args(["-p", "process.execPath"])
        .output()?;
    ensure!(executable.status.success());
    Config::new(
        "Counter",
        String::from_utf8(executable.stdout)?.trim(),
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../../tools/qualification/unkernel/node_modules/unkernel"),
        Ownership::LocalChecksAndExpiry,
    )
}

async fn exercise(
    directory: &tempfile::TempDir,
    config: Config,
    capacity: usize,
    lifetime: u64,
    steps: &[(&str, usize)],
) -> Result<()> {
    let provider = Arc::new(Unkernel::new(config.limits(
        capacity,
        96,
        Duration::from_secs(lifetime),
    )?));
    let (node, address) = native::start_configured(
        directory.path(),
        Arc::new(App(provider.clone())),
        |config, _, _| {
            config.runtime.handler_budget = Duration::from_secs(15);
            config.actor.core.operation_deadline_ms = Some(20_000);
        },
    )
    .await?;
    let result = async {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(25))
            .build()?;
        for &(path, count) in steps {
            let response = client.get(format!("{address}/{path}")).send().await?;
            let status = response.status();
            let body = response.text().await?;
            ensure!(
                status.is_success() && body == "true",
                "{path}: {status} {body}"
            );
            ensure!(provider.active_guests() == count, "{path} guest count");
        }
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let outcome = node.shutdown(ShutdownMode::Preserve).await?;
    result?;
    ensure!(
        matches!(outcome, NodeOutcome::Stopped(report) if report.cells_drained && report.application_work_drained && !report.drain_timed_out)
    );
    ensure!(provider.active_guests() == 0);
    Ok(())
}
