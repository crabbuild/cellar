// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Native per-cell containers on a real Docker Engine under one OCI runtime.
//! A finite external campaign: run it on a disposable Linux host through
//! `.github/workflows/container-runtime.yml`, once per runtime. It creates
//! containers, bridges and host fence rules and records every check in a JSON
//! report. `CELLULE_RUNTIME_QUALIFY_KNOWN` lists checks where the runtime is
//! known to differ from runc: the campaign fails when any other check fails,
//! or when a listed check passes.
#![allow(clippy::disallowed_methods)] // Finite external campaign owns and joins all work.

#[path = "support/html.rs"]
mod fixture;

use anyhow::{anyhow, bail, ensure, Context as _, Result};
use cellule::{
    application::{
        containers::*, http, Cell, Context, HandlerFuture, Invocation, Output, Registry,
    },
    asyncrt::ExecutionDomain,
    container::{ContainerSpec, EngineOptions},
    docker::Docker,
    engine_api::RuntimeFetch,
    generation::Generation,
    runtime::RuntimeManager,
};
use serde_json::{json, Value};
use std::{
    collections::{BTreeSet, HashMap},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

/// Bytes the host writes for the job; the NUL and 0xff catch text-mode loss.
const HOST_BYTES: &[u8] = b"cellule-in\x00\xff*";
/// A longer replacement, so a stale size shows as well as stale content.
const HOST_BYTES_2: &[u8] = b"cellule-in-2\x00\xfe*";
const JOB_TEXT: &str = "cellule-out";
const OUTPUT_LIMIT: usize = 1 << 20;
/// Terminal commands that read their size first, run one after another.
const TERMINAL_SAMPLES: usize = 20;
const INSTANCE_TYPE: &str = "compute-2";
const MEMORY_LIMIT: u64 = 4 * 1024 * 1024 * 1024;
const PROCESS_LIMIT: u64 = 1024;
const PROCESS_ATTEMPTS: u64 = 1100;
const PEER_PORT: u16 = 8081;
const MAIN_PORT: u16 = 8080;
const MAIN: &str = "Sandbox:main";
const PEER: &str = "Sandbox:peer";
/// A directory of the job image's own root filesystem.
const WORK_DIR: &str = "/root";

const PROBE: &str = r#"import errno, json, socket, time
results = []
for host, port in TARGETS:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(3)
    began = time.monotonic()
    try:
        sock.connect((host, port))
        outcome = "connected"
    except socket.timeout:
        outcome = "timeout"
    except OSError as error:
        outcome = errno.errorcode.get(error.errno, str(error.errno))
    finally:
        sock.close()
    results.append({"target": f"{host}:{port}", "outcome": outcome,
                    "ms": int((time.monotonic() - began) * 1000)})
print(json.dumps(results))"#;

const OUTBOUND: &str = r#"import json, socket, urllib.request
out = {}
try:
    out["resolved"] = socket.gethostbyname("example.com")
except OSError as error:
    out["resolve_error"] = str(error)
try:
    with socket.create_connection(("1.1.1.1", 443), timeout=5):
        out["tcp"] = "connected"
except OSError as error:
    out["tcp"] = str(error)
try:
    with urllib.request.urlopen("http://example.com/", timeout=10) as reply:
        out["http_status"] = reply.status
except Exception as error:
    out["http_error"] = str(error)
print(json.dumps(out))"#;

const PROCESSES: &str = r#"import subprocess
procs, failure = [], None
for _ in range(ATTEMPTS):
    try:
        procs.append(subprocess.Popen(["sleep", "300"]))
    except OSError as error:
        failure = f"{error.errno} {error.strerror}"
        break
print(f"started={len(procs)} failure={failure}", flush=True)
for proc in procs:
    proc.kill()
for proc in procs:
    proc.wait()"#;

const MEMORY: &str = r#"import sys
held, mib = [], 0
try:
    while mib < 6144:
        held.append(b"\x01" * (256 * 1024 * 1024))
        mib += 256
        print(f"mib={mib}", flush=True)
except MemoryError:
    print("memory-error", flush=True)
    sys.exit(3)
print("unbounded", flush=True)"#;

struct Config {
    socket: PathBuf,
    runtime: String,
    image: String,
    fence: String,
    report: PathBuf,
    /// Checks where this runtime is known to differ from runc.
    known: BTreeSet<String>,
}

impl Config {
    fn from_env() -> Result<Self> {
        let var = |name: &str| std::env::var(name).with_context(|| format!("set {name}"));
        let key = |name: &str| -> Result<String> {
            let value = var(name)?;
            ensure!(
                value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit()),
                "{name} must be the 64-hex key of a preloaded `cellule-image:<key>` tag"
            );
            Ok(value)
        };
        Ok(Self {
            socket: var("CELLULE_RUNTIME_QUALIFY_SOCKET")?.into(),
            runtime: var("CELLULE_RUNTIME_QUALIFY_RUNTIME")?,
            image: key("CELLULE_RUNTIME_QUALIFY_IMAGE")?,
            fence: key("CELLULE_RUNTIME_QUALIFY_FENCE")?,
            report: var("CELLULE_RUNTIME_QUALIFY_REPORT")?.into(),
            known: std::env::var("CELLULE_RUNTIME_QUALIFY_KNOWN")
                .unwrap_or_default()
                .split(',')
                .map(str::trim)
                .filter(|name| !name.is_empty())
                .map(str::to_owned)
                .collect(),
        })
    }

    fn expects_gvisor(&self) -> bool {
        self.runtime.starts_with("runsc")
    }
}

#[test]
#[ignore = "creates containers, bridges and host fence rules; run through container-runtime.yml"]
fn native_containers_hold_under_the_selected_runtime() -> Result<()> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let config = Config::from_env()?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?;
    let report = runtime.block_on(async {
        cellule::asyncrt::set_host_handle(tokio::runtime::Handle::current());
        qualify(&config).await
    });
    std::fs::write(&config.report, serde_json::to_vec_pretty(&report)?)
        .with_context(|| format!("write {}", config.report.display()))?;
    if let Some(error) = report["error"].as_str() {
        bail!("campaign stopped under {}: {error}", config.runtime);
    }
    let checks = report["checks"].as_array().cloned().unwrap_or_default();
    let mut unexpected = Vec::new();
    for check in &checks {
        let name = check["name"].as_str().unwrap_or_default();
        match (check["passed"] == true, config.known.contains(name)) {
            (false, false) => unexpected.push(format!("{name} failed")),
            (true, true) => unexpected.push(format!("{name} passed but is listed as known")),
            _ => {}
        }
    }
    for name in &config.known {
        if !checks.iter().any(|check| check["name"] == name.as_str()) {
            unexpected.push(format!("{name} is listed as known but did not run"));
        }
    }
    ensure!(
        unexpected.is_empty(),
        "under {}: {}",
        config.runtime,
        unexpected.join("; ")
    );
    Ok(())
}

/// Run every check, then shut the node down; the report keeps whatever ran.
async fn qualify(config: &Config) -> Value {
    let mut report = Report::default();
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let mut host = None;
    let directory = tempfile::Builder::new()
        .prefix("cellule-runtime-qualify-")
        .tempdir();
    let outcome = match &directory {
        Ok(directory) => campaign(config, &domain, directory.path(), &mut host, &mut report).await,
        Err(error) => Err(anyhow!("create the node directory: {error}")),
    };
    domain.shutdown().await;
    drop(host);
    drop(directory);
    json!({
        "runtime": config.runtime,
        "instance_type": INSTANCE_TYPE,
        "image_key": config.image,
        "facts": report.facts,
        "checks": report.checks,
        "known_differences": config.known,
        "error": outcome.err().map(|error| format!("{error:#}")),
    })
}

async fn campaign(
    config: &Config,
    domain: &ExecutionDomain,
    data_dir: &Path,
    host: &mut Option<RuntimeManager>,
    report: &mut Report,
) -> Result<()> {
    domain.services().configure_containers(EngineOptions {
        capacity: None,
        socket: config.socket.clone(),
        namespace: None,
        runtime: Some(config.runtime.clone()),
        dns: Vec::new(),
        network_helper: None,
    })?;
    let host: &RuntimeManager = host.insert(domain.run(start_host(config, data_dir)).await??);
    domain
        .run(async {
            match tokio::time::timeout(Duration::from_secs(900), exercise(config, host, report))
                .await
            {
                Ok(outcome) => outcome,
                Err(_) => Err(anyhow!("checks did not finish within 900 s")),
            }
        })
        .await?
}

async fn start_host(config: &Config, data_dir: &Path) -> Result<RuntimeManager> {
    let (send, mut gates) = mpsc::unbounded_channel::<cellule::host_channels::GateReq>();
    cellule::host_channels::set_gate_tx(send);
    cellule::asyncrt::spawn(async move {
        while let Some(gate) = gates.recv().await {
            let _ = gate.reply.send(Ok(()));
        }
    })
    .detach();
    let registry = Registry::new(|_, _| Box::pin(async { Err(anyhow!("stateless unused")) }))
        .cell("Sandbox", |_, _| Ok(Arc::new(Root)))?;
    let mut graph = fixture::graph("runtime-qualification", "", vec!["Sandbox".into()]);
    graph.primary.containers = vec![ContainerSpec {
        class_name: "Sandbox".into(),
        image: cellule::container::image_reference(&config.image),
        instance_type: Some(INSTANCE_TYPE.into()),
        max_instances: None,
        runtime: None,
        exposed_ports: Vec::new(),
    }];
    graph.primary.fence_image = Some(cellule::container::image_reference(&config.fence));
    let host = RuntimeManager::start(
        Generation::build_native(
            1,
            graph,
            fixture::generation_options(),
            HashMap::from([(
                "runtime-qualification".into(),
                Arc::new(registry) as Arc<dyn cellule::application::Application>,
            )]),
        )?,
        fixture::runtime_options(data_dir.join("cells")),
    )?;
    for scope in [MAIN, PEER] {
        open(&host, scope).await?;
    }
    Ok(host)
}

async fn open(runtime: &RuntimeManager, scope: &str) -> Result<()> {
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
    runtime.publish_cell(scope, 1)
}

#[derive(Default)]
struct Report {
    facts: serde_json::Map<String, Value>,
    checks: Vec<Value>,
}

impl Report {
    fn check(&mut self, name: &str, passed: bool, detail: Value) {
        eprintln!("{} {name}: {detail}", if passed { "PASS" } else { "FAIL" });
        self.checks
            .push(json!({"name": name, "passed": passed, "detail": detail}));
    }

    fn failed(&mut self, name: &str, error: anyhow::Error) {
        self.check(name, false, json!({"error": format!("{error:#}")}));
    }
}

struct Shell {
    code: i64,
    stdout: String,
    stderr: String,
}

impl Shell {
    fn detail(&self) -> Value {
        json!({"code": self.code, "stdout": self.stdout, "stderr": self.stderr})
    }
}

async fn call(
    host: &RuntimeManager,
    scope: &str,
    path: &str,
    query: &[(&str, &str)],
) -> Result<Value> {
    let mut url = url::Url::parse(&format!("http://cell{path}"))?;
    if !query.is_empty() {
        url.query_pairs_mut().extend_pairs(query);
    }
    let response = host
        .fetch_cell(
            scope.into(),
            None,
            RuntimeFetch {
                url: url.into(),
                method: "GET".into(),
                headers: Vec::new(),
                body: Vec::new().into(),
                request_id: Some(cellule::engine_api::next_request_id()),
                order: None,
                parent: None,
            },
            None,
        )
        .await?;
    ensure!(
        response.status == 200,
        "{path} answered {}",
        response.status
    );
    let value: Value = serde_json::from_slice(&response.body)?;
    if let Some(error) = value.get("error").and_then(Value::as_str) {
        bail!("{path}: {error}");
    }
    Ok(value)
}

async fn sh(host: &RuntimeManager, scope: &str, script: &str) -> Result<Shell> {
    let value = call(host, scope, "/sh", &[("c", script)]).await?;
    Ok(Shell {
        code: value["code"]
            .as_i64()
            .context("exec omitted its exit code")?,
        stdout: value["stdout"].as_str().unwrap_or_default().to_owned(),
        stderr: value["stderr"].as_str().unwrap_or_default().to_owned(),
    })
}

fn python(program: &str) -> String {
    format!("python3 - <<'PY'\n{program}\nPY\n")
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// The Engine names a container's hostname after its ID.
async fn container_id(host: &RuntimeManager, scope: &str) -> Result<String> {
    let id = sh(host, scope, "hostname").await?.stdout.trim().to_owned();
    ensure!(
        !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_hexdigit()),
        "unexpected container hostname {id:?}"
    );
    Ok(id)
}

async fn inspect_id(docker: &Docker, id: &str) -> Result<Value> {
    docker
        .expect(
            "GET",
            &format!("/containers/{id}/json"),
            None,
            "inspect a cell container",
        )
        .await?
        .json()
}

async fn inspect(host: &RuntimeManager, docker: &Docker, scope: &str) -> Result<Value> {
    inspect_id(docker, &container_id(host, scope).await?).await
}

/// The host cgroup holding the container's host process, where the runtime
/// applied the limits it was asked for.
async fn cgroup_of(docker: &Docker, id: &str) -> Result<PathBuf> {
    let pid = inspect_id(docker, id)
        .await?
        .pointer("/State/Pid")
        .and_then(Value::as_u64)
        .filter(|pid| *pid > 0)
        .context("container has no host process")?;
    let membership = std::fs::read_to_string(format!("/proc/{pid}/cgroup"))
        .with_context(|| format!("read the cgroup of process {pid}"))?;
    let path = membership
        .lines()
        .find_map(|line| line.strip_prefix("0::"))
        .context("process has no cgroup v2 membership")?;
    Ok(Path::new("/sys/fs/cgroup").join(path.trim_start_matches('/')))
}

fn cgroup_file(directory: &Path, name: &str) -> Value {
    match std::fs::read_to_string(directory.join(name)) {
        Ok(text) => json!(text.trim()),
        Err(error) => json!(format!("unreadable: {error}")),
    }
}

/// One `key value` counter from a cgroup events file.
fn cgroup_counter(directory: &Path, file: &str, key: &str) -> Option<u64> {
    std::fs::read_to_string(directory.join(file))
        .ok()?
        .lines()
        .find_map(|line| {
            let (name, value) = line.split_once(' ')?;
            if name == key {
                value.trim().parse().ok()
            } else {
                None
            }
        })
}

fn outcome(result: Result<Value>) -> Value {
    result.unwrap_or_else(|error| json!({"error": format!("{error:#}")}))
}

/// The host writes through the Engine's archive API; the job reads it back.
async fn host_to_job(host: &RuntimeManager, directory: &str) -> Result<(bool, Value)> {
    let path = format!("{directory}/cellule-in.bin");
    call(host, MAIN, "/write", &[("path", &path)]).await?;
    let read = format!("od -An -tx1 -v {path} | tr -d ' \\n'");
    let expected = hex(HOST_BYTES);
    let first = sh(host, MAIN, &read).await?;
    let visible = first.stdout == expected;
    let mut detail = json!({"path": path, "first_read": first.detail()});
    if !visible {
        let refresh =
            format!("touch {directory}/.cellule-refresh; ls -a {directory} >/dev/null; {read}");
        detail["after_directory_refresh"] =
            json!(sh(host, MAIN, &refresh).await?.stdout == expected);
    }
    Ok((visible, detail))
}

/// The job writes a file; the host reads and lists it through the archive API.
async fn job_to_host(host: &RuntimeManager, directory: &str) -> Result<(bool, Value)> {
    let path = format!("{directory}/cellule-out.txt");
    let written = sh(
        host,
        MAIN,
        &format!("printf %s {JOB_TEXT} > {path} && sync && cat {path}"),
    )
    .await?;
    ensure!(
        written.code == 0,
        "the job could not write {path}: {}",
        written.stderr
    );
    let read = call(host, MAIN, "/read", &[("path", &path)]).await;
    let passed = read
        .as_ref()
        .is_ok_and(|value| value["hex"] == hex(JOB_TEXT.as_bytes()));
    let listing = outcome(call(host, MAIN, "/list", &[("path", directory)]).await);
    Ok((
        passed,
        json!({"path": path, "read": outcome(read), "listing": listing}),
    ))
}

fn bridge(inspected: &Value) -> Result<(String, String)> {
    inspected
        .pointer("/NetworkSettings/Networks")
        .and_then(Value::as_object)
        .into_iter()
        .flat_map(|networks| networks.values())
        .find_map(|network| {
            let address = network["IPAddress"]
                .as_str()
                .filter(|value| !value.is_empty())?;
            let gateway = network["Gateway"]
                .as_str()
                .filter(|value| !value.is_empty())?;
            Some((address.to_owned(), gateway.to_owned()))
        })
        .context("container has no bridge address")
}

async fn reachable_from_host(address: &str, port: u16) -> String {
    match tokio::time::timeout(
        Duration::from_secs(3),
        tokio::net::TcpStream::connect((address, port)),
    )
    .await
    {
        Ok(Ok(_)) => "connected".into(),
        Ok(Err(error)) => error.to_string(),
        Err(_) => "timeout".into(),
    }
}

/// Fetch through Cellule's port forwarding until the server inside answers.
async fn fetch_ready(host: &RuntimeManager, scope: &str, port: u16, path: &str) -> Result<Value> {
    let port = port.to_string();
    let mut last = anyhow!("never attempted");
    for _ in 0..40 {
        match call(host, scope, "/http", &[("port", &port), ("path", path)]).await {
            Ok(value) => return Ok(value),
            Err(error) => last = error,
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    Err(last.context(format!("port {port} never answered")))
}

async fn exercise(config: &Config, host: &RuntimeManager, report: &mut Report) -> Result<()> {
    let docker = Docker::new(config.socket.clone());
    let began = Instant::now();
    call(host, MAIN, "/start", &[])
        .await
        .context("start the main container")?;
    // The first start also creates the node's bridges and fence rules.
    report
        .facts
        .insert("start_ms".into(), json!(began.elapsed().as_millis() as u64));
    let main_id = container_id(host, MAIN).await?;
    let cgroup = cgroup_of(&docker, &main_id).await;
    report.facts.insert(
        "cgroup".into(),
        match &cgroup {
            Ok(directory) => json!({
                "path": directory.display().to_string(),
                "pids.max": cgroup_file(directory, "pids.max"),
                "pids.current": cgroup_file(directory, "pids.current"),
                "memory.max": cgroup_file(directory, "memory.max"),
                "memory.swap.max": cgroup_file(directory, "memory.swap.max"),
                "cpu.max": cgroup_file(directory, "cpu.max"),
            }),
            Err(error) => json!({"error": format!("{error:#}")}),
        },
    );
    if let Ok(shell) = sh(host, MAIN, "grep -E '^[^ ]+ /(tmp)? ' /proc/mounts").await {
        report.facts.insert(
            "mounts".into(),
            json!(shell.stdout.lines().collect::<Vec<_>>()),
        );
    }
    let counter = |file: &str, key: &str| {
        cgroup
            .as_ref()
            .ok()
            .and_then(|directory| cgroup_counter(directory, file, key))
    };

    match inspect_id(&docker, &main_id).await {
        Ok(inspected) => {
            let config_view = &inspected["HostConfig"];
            let security: Vec<&str> = config_view["SecurityOpt"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(Value::as_str)
                .collect();
            let detail = json!({
                "Runtime": config_view["Runtime"],
                "CapDrop": config_view["CapDrop"],
                "SecurityOpt": config_view["SecurityOpt"],
                "PidsLimit": config_view["PidsLimit"],
                "Init": config_view["Init"],
                "Memory": config_view["Memory"],
                "MemorySwap": config_view["MemorySwap"],
                "NanoCpus": config_view["NanoCpus"],
                "Binds": config_view["Binds"],
            });
            let passed = config_view["Runtime"] == config.runtime.as_str()
                && config_view["CapDrop"]
                    .as_array()
                    .is_some_and(|drops| drops.iter().any(|drop| drop == "ALL"))
                && security
                    .iter()
                    .any(|option| option.starts_with("no-new-privileges"))
                && config_view["PidsLimit"] == PROCESS_LIMIT
                && config_view["Init"] == true
                && config_view["Memory"] == MEMORY_LIMIT
                && config_view["MemorySwap"] == MEMORY_LIMIT;
            report.check("create_request", passed, detail);
        }
        Err(error) => report.failed("create_request", error),
    }

    match sh(host, MAIN, "cat /proc/version").await {
        Ok(shell) => {
            // gVisor names its own kernel, such as `4.19.0-gvisor`.
            let gvisor = shell.stdout.to_ascii_lowercase().contains("gvisor");
            report.check(
                "kernel_identity",
                gvisor == config.expects_gvisor(),
                json!({"gvisor": gvisor, "expected_gvisor": config.expects_gvisor(), "stdout": shell.stdout}),
            );
        }
        Err(error) => report.failed("kernel_identity", error),
    }

    match sh(host, MAIN, "echo out; echo err >&2; exit 7").await {
        Ok(shell) => report.check(
            "exec_streams_and_exit",
            shell.code == 7 && shell.stdout == "out\n" && shell.stderr == "err\n",
            shell.detail(),
        ),
        Err(error) => report.failed("exec_streams_and_exit", error),
    }

    match call(host, MAIN, "/terminal", &[]).await {
        Ok(value) => {
            let stdout = value["stdout"].as_str().unwrap_or_default();
            report.check(
                "terminal_initial_size",
                stdout.contains("24 80"),
                json!({"requested": "24 80", "stdout": stdout}),
            );
            report.check("terminal_resize", stdout.contains("40 132"), value);
        }
        Err(error) => {
            report.failed("terminal_initial_size", anyhow!("{error:#}"));
            report.failed("terminal_resize", error);
        }
    }
    // A command that reads its size as its first action needs the size before
    // it starts, even where the size arrives after the start.
    match call(host, MAIN, "/terminal-first", &[]).await {
        Ok(outputs) => {
            let mut seen = serde_json::Map::new();
            for output in outputs.as_array().into_iter().flatten() {
                let key = output.as_str().unwrap_or_default().trim().to_owned();
                let count = seen.get(&key).and_then(Value::as_u64).unwrap_or(0);
                seen.insert(key, json!(count + 1));
            }
            let sized = seen.get("24 80").and_then(Value::as_u64).unwrap_or(0);
            report.check(
                "terminal_size_before_command",
                sized == TERMINAL_SAMPLES as u64,
                json!({"requested": "24 80", "samples": TERMINAL_SAMPLES, "seen": seen}),
            );
        }
        Err(error) => report.failed("terminal_size_before_command", error),
    }

    let privileges = "grep -E '^(CapEff|CapBnd|NoNewPrivs|Seccomp):' /proc/self/status; \
        id -u; if [ -e /var/run/docker.sock ] || [ -e /run/docker.sock ]; \
        then echo engine-socket=present; else echo engine-socket=absent; fi";
    match sh(host, MAIN, privileges).await {
        Ok(shell) => {
            let zero = |field: &str| {
                shell.stdout.lines().any(|line| {
                    line.strip_prefix(field)
                        .is_some_and(|value| value.trim().trim_start_matches('0').is_empty())
                })
            };
            report.check(
                "no_capabilities_or_engine_socket",
                zero("CapEff:") && zero("CapBnd:") && shell.stdout.contains("engine-socket=absent"),
                shell.detail(),
            );
        }
        Err(error) => report.failed("no_capabilities_or_engine_socket", error),
    }

    // Files through the Engine's archive API: in a directory of the image's
    // root filesystem, and in /tmp, which a runtime may mount inside the
    // sandbox instead (see the `mounts` fact).
    for (directory, suffix) in [(WORK_DIR, ""), ("/tmp", "_in_tmp")] {
        let name = format!("files_host_to_job{suffix}");
        match host_to_job(host, directory).await {
            Ok((passed, detail)) => report.check(&name, passed, detail),
            Err(error) => report.failed(&name, error),
        }
        let name = format!("files_job_to_host{suffix}");
        match job_to_host(host, directory).await {
            Ok((passed, detail)) => report.check(&name, passed, detail),
            Err(error) => report.failed(&name, error),
        }
    }

    // gVisor's FAQ warns that, by default, the sandbox may not see files
    // copied in: replace one the job has already read.
    let path = format!("{WORK_DIR}/cellule-in.bin");
    match async {
        call(host, MAIN, "/write", &[("path", &path), ("version", "2")]).await?;
        sh(host, MAIN, &format!("od -An -tx1 -v {path} | tr -d ' \\n'")).await
    }
    .await
    {
        Ok(read) => report.check(
            "files_host_overwrite_to_job",
            read.stdout == hex(HOST_BYTES_2),
            json!({"path": path, "expected": hex(HOST_BYTES_2), "read": read.detail()}),
        ),
        Err(error) => report.failed("files_host_overwrite_to_job", error),
    }

    let round_trip = format!("{WORK_DIR}/cellule-round-trip.bin");
    match async {
        call(host, MAIN, "/write", &[("path", &round_trip)]).await?;
        call(host, MAIN, "/read", &[("path", &round_trip)]).await
    }
    .await
    {
        Ok(value) => report.check(
            "files_host_round_trip",
            value["hex"] == hex(HOST_BYTES),
            value,
        ),
        Err(error) => report.failed("files_host_round_trip", error),
    }

    match sh(
        host,
        MAIN,
        &format!("cat /etc/resolv.conf; {}", python(OUTBOUND)),
    )
    .await
    {
        Ok(shell) => {
            let outbound: Value = shell
                .stdout
                .lines()
                .last()
                .and_then(|line| serde_json::from_str(line).ok())
                .unwrap_or(Value::Null);
            report.check(
                "dns_through_bound_resolver",
                shell.stdout.contains("nameserver 1.1.1.1") && outbound["resolved"].is_string(),
                shell.detail(),
            );
            report.check(
                "internet_when_enabled",
                outbound["tcp"] == "connected" && outbound["http_status"] == 200,
                outbound,
            );
        }
        Err(error) => {
            report.failed("dns_through_bound_resolver", anyhow!("{error:#}"));
            report.failed("internet_when_enabled", error);
        }
    }

    // A peer container serving on its bridge, and a host listener on the node.
    let listener = tokio::net::TcpListener::bind("0.0.0.0:0").await?;
    let node_port = listener.local_addr()?.port();
    let accepting = tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            drop(socket);
        }
    });
    let fence = fence_checks(host, &docker, node_port, report).await;
    accepting.abort();
    if let Err(error) = fence {
        report.failed("fence_setup", error);
    }

    let serve = format!(
        "nohup python3 -m http.server {MAIN_PORT} --bind 0.0.0.0 --directory {WORK_DIR} \
         >/tmp/http-{MAIN_PORT}.log 2>&1 &"
    );
    match async {
        sh(host, MAIN, &serve).await?;
        fetch_ready(host, MAIN, MAIN_PORT, "/cellule-out.txt").await
    }
    .await
    {
        Ok(value) => report.check(
            "port_forwarding",
            value["status"] == 200 && value["body"] == JOB_TEXT,
            value,
        ),
        Err(error) => report.failed("port_forwarding", error),
    }

    // The host cgroup's counters say which limit stopped the burst.
    let refused_before = counter("pids.events", "max");
    let memory_full_before = counter("memory.events", "max");
    match sh(
        host,
        MAIN,
        &python(&PROCESSES.replace("ATTEMPTS", &PROCESS_ATTEMPTS.to_string())),
    )
    .await
    {
        Ok(shell) => {
            let started = shell
                .stdout
                .split_whitespace()
                .find_map(|field| field.strip_prefix("started="))
                .and_then(|value| value.parse::<u64>().ok());
            let refused_after = counter("pids.events", "max");
            let refused = matches!(
                (refused_before, refused_after),
                (Some(before), Some(after)) if after > before
            );
            report.check(
                "process_cap",
                started.is_some_and(|started| started < PROCESS_LIMIT) && refused,
                json!({
                    "started": started,
                    "limit": PROCESS_LIMIT,
                    "attempts": PROCESS_ATTEMPTS,
                    "pids_events_max": [refused_before, refused_after],
                    "memory_events_max": [memory_full_before, counter("memory.events", "max")],
                    "pids_peak": cgroup.as_ref().ok().map(|directory| cgroup_file(directory, "pids.peak")),
                    "shell": shell.detail(),
                }),
            );
        }
        Err(error) => report.failed("process_cap", error),
    }

    // Last: exhausting memory may take the whole container with it.
    let kills_before = counter("memory.events", "oom_kill");
    let exhausted = sh(host, MAIN, &python(MEMORY)).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    let kills_after = counter("memory.events", "oom_kill");
    let killed = matches!(
        (kills_before, kills_after),
        (Some(before), Some(after)) if after > before
    );
    let state = outcome(inspect_id(&docker, &main_id).await.map(|inspected| {
        let state = &inspected["State"];
        json!({
            "Status": state["Status"],
            "OOMKilled": state["OOMKilled"],
            "ExitCode": state["ExitCode"],
            "Error": state["Error"],
        })
    }));
    // A kill that ends the container removes its cgroup with it; the
    // Engine's state then records the kill instead.
    let killed = killed || state["OOMKilled"] == true;
    match exhausted {
        Ok(shell) => report.check(
            "memory_ceiling",
            !shell.stdout.contains("unbounded")
                && (killed || shell.stdout.contains("memory-error")),
            json!({"shell": shell.detail(), "oom_kill": [kills_before, kills_after], "state_after": state}),
        ),
        Err(error) => report.check(
            "memory_ceiling",
            killed,
            json!({"exec_error": format!("{error:#}"), "oom_kill": [kills_before, kills_after], "state_after": state}),
        ),
    }
    match sh(host, MAIN, "echo alive").await {
        Ok(shell) => report.check(
            "container_survives_job_oom",
            shell.code == 0 && shell.stdout.trim() == "alive",
            shell.detail(),
        ),
        Err(error) => report.failed("container_survives_job_oom", error),
    }

    for scope in [MAIN, PEER] {
        let destroyed = call(host, scope, "/destroy", &[]).await;
        let name = format!("destroy_{}", scope.trim_start_matches("Sandbox:"));
        match destroyed {
            Ok(_) => report.check(&name, true, json!(true)),
            Err(error) => report.failed(&name, error),
        }
    }
    Ok(())
}

async fn fence_checks(
    host: &RuntimeManager,
    docker: &Docker,
    node_port: u16,
    report: &mut Report,
) -> Result<()> {
    let (_, gateway) = bridge(&inspect(host, docker, MAIN).await?)?;
    let began = Instant::now();
    call(host, PEER, "/start", &[])
        .await
        .context("start the peer container")?;
    report.facts.insert(
        "peer_start_ms".into(),
        json!(began.elapsed().as_millis() as u64),
    );
    let serve = format!(
        "nohup python3 -m http.server {PEER_PORT} --bind 0.0.0.0 --directory /tmp \
         >/tmp/http-{PEER_PORT}.log 2>&1 &"
    );
    sh(host, PEER, &serve).await?;
    let (peer, _) = bridge(&inspect(host, docker, PEER).await?)?;
    let served = fetch_ready(host, PEER, PEER_PORT, "/").await;
    report.check(
        "peer_serves_through_ports",
        served.as_ref().is_ok_and(|value| value["status"] == 200),
        match &served {
            Ok(value) => json!({"status": value["status"]}),
            Err(error) => json!({"error": format!("{error:#}")}),
        },
    );
    report.facts.insert(
        "host_controls".into(),
        json!({
            "node_listener_via_gateway": reachable_from_host(&gateway, node_port).await,
            "metadata_service": reachable_from_host("169.254.169.254", 80).await,
            "peer_from_host": reachable_from_host(&peer, PEER_PORT).await,
        }),
    );
    let targets = json!([
        ["169.254.169.254", 80],
        [gateway, node_port],
        [peer, PEER_PORT],
        ["10.0.0.1", 80],
        ["172.16.0.1", 80],
        ["192.168.0.1", 80],
        ["100.64.0.1", 80],
        ["1.1.1.1", 443],
    ]);
    let probe = python(&PROBE.replace("TARGETS", &targets.to_string()));
    let shell = sh(host, MAIN, &probe).await?;
    let results: Vec<Value> = serde_json::from_str(shell.stdout.trim())
        .with_context(|| format!("probe output: {}", shell.stdout))?;
    let outcome = |index: usize| results.get(index).cloned().unwrap_or(Value::Null);
    let blocked = |index: usize| {
        results
            .get(index)
            .is_some_and(|result| result["outcome"] != "connected")
    };
    report.check("fence_metadata_service", blocked(0), outcome(0));
    report.check("fence_node", blocked(1), outcome(1));
    report.check("fence_other_containers", blocked(2), outcome(2));
    report.check(
        "fence_private_ranges",
        (3..7).all(blocked),
        json!(results.get(3..7)),
    );
    report.check("public_address_reachable", !blocked(7), outcome(7));
    Ok(())
}

struct Root;

impl Cell for Root {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let url = url::Url::parse(&request.url)?;
            let query: HashMap<String, String> = url.query_pairs().into_owned().collect();
            let value = match route(&context, url.path(), &query).await {
                Ok(value) => value,
                Err(error) => json!({"error": format!("{error:#}")}),
            };
            Ok(Output::Http(
                http::Response::from_json(&value)?.into_http(&context)?,
            ))
        })
    }
}

fn param<'a>(query: &'a HashMap<String, String>, name: &str) -> Result<&'a str> {
    query
        .get(name)
        .map(String::as_str)
        .with_context(|| format!("missing {name}"))
}

async fn route(context: &Context, path: &str, query: &HashMap<String, String>) -> Result<Value> {
    let container = context.container()?;
    Ok(match path {
        "/start" => {
            let run = container
                .start(
                    context,
                    StartOptions {
                        entrypoint: Some(vec!["sleep".into(), "86400".into()]),
                        enable_internet: true,
                        ..Default::default()
                    },
                )
                .await?;
            json!({"run": run})
        }
        "/sh" => {
            let process = container
                .exec(
                    context,
                    ExecOptions {
                        cmd: vec!["sh".into(), "-c".into(), param(query, "c")?.into()],
                        ..Default::default()
                    },
                )
                .await?;
            process.close_stdin(context).await?;
            let output = process.output(context, OUTPUT_LIMIT).await?;
            json!({
                "code": output.exit_code,
                "stdout": String::from_utf8_lossy(&output.stdout),
                "stderr": String::from_utf8_lossy(&output.stderr),
            })
        }
        "/terminal" => {
            let process = container
                .exec(
                    context,
                    ExecOptions {
                        cmd: vec!["sh".into()],
                        pty: Some(TerminalSize::new(80, 24)?),
                        ..Default::default()
                    },
                )
                .await?;
            process.write(context, b"stty size\n").await?;
            tokio::time::sleep(Duration::from_millis(500)).await;
            process.resize(context, 132, 40).await?;
            tokio::time::sleep(Duration::from_millis(500)).await;
            process.write(context, b"stty size\nexit\n").await?;
            let output = process.output(context, OUTPUT_LIMIT).await?;
            json!({"code": output.exit_code, "stdout": String::from_utf8_lossy(&output.stdout)})
        }
        "/terminal-first" => {
            let mut outputs = Vec::new();
            for _ in 0..TERMINAL_SAMPLES {
                let output = container
                    .exec_output(
                        context,
                        ExecOptions {
                            cmd: vec!["stty".into(), "size".into()],
                            pty: Some(TerminalSize::new(80, 24)?),
                            ..Default::default()
                        },
                        OUTPUT_LIMIT,
                    )
                    .await?;
                outputs.push(String::from_utf8_lossy(&output.stdout).into_owned());
            }
            json!(outputs)
        }
        "/write" => {
            let path = FilePath::new(param(query, "path")?)?;
            let bytes = match query.get("version").map(String::as_str) {
                Some("2") => HOST_BYTES_2,
                _ => HOST_BYTES,
            };
            container
                .write_file(context, path, bytes.to_vec(), 0o644)
                .await?;
            json!(true)
        }
        "/read" => {
            let path = FilePath::new(param(query, "path")?)?;
            json!({"hex": hex(&container.read_file(context, path, 4096).await?)})
        }
        "/list" => {
            let path = FilePath::new(param(query, "path")?)?;
            let entries = container.list_files(context, path, 1 << 20, 4096).await?;
            json!(entries
                .into_iter()
                .map(|entry| entry.name)
                .collect::<Vec<_>>())
        }
        "/http" => {
            let port = param(query, "port")?.parse()?;
            let target = format!("http://container.test{}", param(query, "path")?);
            let mut response = container
                .port(context, port)?
                .fetch(context, http::OutboundRequest::get(target))
                .await?;
            if let Some(stream) = response.stream.take() {
                use futures_util::TryStreamExt;
                response
                    .body
                    .extend(stream.try_concat().await.map_err(anyhow::Error::msg)?);
            }
            json!({"status": response.status, "body": String::from_utf8_lossy(&response.body)})
        }
        "/running" => json!(container.running(context)?),
        "/destroy" => {
            container.destroy(context).await?;
            json!(true)
        }
        _ => bail!("unknown route {path}"),
    })
}
