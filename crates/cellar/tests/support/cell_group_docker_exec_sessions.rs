// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Interactive process sessions on shared groups through the real Docker
//! provider; see docs/design/multi-raft/primitives.md.
//! Normal SDK calls run on actual RF3 groups in both image modes and both
//! minima. RF3 shares one native process, so stopping the leader's node stands
//! in for SIGKILL. This is component evidence toward formal case 11 only. The
//! port suite in `ports` reuses this profile, observer and driver.
use super::{catalog_fault, configuration, docker_execution, managed_fixture, rustfs};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellar::raft::hosting::{LeadershipTransfer, RaftCellsOperator, RuntimeError};
use cellar::{
    engine_api::RpcData,
    sdk::{consensus::*, containers::*, *},
};
use cellar_container::{
    controller::{
        docker::{DockerBackend, DockerOptions},
        ControllerProvider, NativeContainerAdapter,
    },
    Limits,
};
use managed_fixture::{ArchiveSetup, FirstGroupSetup, Fixture, ManagedCluster, TIMEOUT};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};

#[path = "cell_group_docker_port_controller.rs"]
mod port_controller;
#[path = "cell_group_docker_ports.rs"]
pub(super) mod ports;

type Exercised<'a> = std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>>;
type SuiteCell = fn(Context, Arc<catalog_fault::Store>) -> Result<Arc<dyn Cell>>;

/// One RF3 suite on this profile: its deployment script, its cell and the
/// exercise that drives it through normal SDK calls.
struct Suite {
    script: &'static str,
    cell: Option<SuiteCell>,
    exercise: for<'a> fn(&'a mut ManagedCluster, &'a Profile, Durability) -> Exercised<'a>,
}

const NAMED: Suite = Suite {
    script: "named-container-sessions",
    cell: None,
    exercise: |cluster, profile, minimum| Box::pin(named_exercise(cluster, profile, minimum)),
};

const EXEC: Suite = Suite {
    script: "container-exec-sessions",
    cell: Some(|context, _| {
        Ok(Arc::new(Root {
            storage: Some(context.storage()?),
            container: Some(context.container()?),
            held: Mutex::new(None),
        }))
    }),
    exercise: |cluster, profile, minimum| Box::pin(exercise(cluster, profile, minimum)),
};
/// Invocation and so session-custody budget. The Docker profile admits it.
const CALLBACK_MS: u64 = 8000;
/// A held process that outlives invocation custody and leader terms.
const HEARTBEAT: &str = "while :; do printf x >> /workspace/heartbeat; sleep 0.05; done";

/// Receipted provider operations whose completed replies a suite may lose.
const RECORDED: &[&str] = &[
    "container.exec",
    "container.port.fetch",
    "container.port.connect_websocket",
];

/// One recorded operation the controller submitted, with its original receipt.
#[derive(Clone)]
struct Opening {
    name: String,
    claim: ExecutionClaim,
    operation: ExecutionOperation,
    payload: Vec<u8>,
    outcome: Option<ExecutionOutcome>,
}

/// Delegates unchanged, except that it records the `RECORDED` operations, can
/// lose one named operation's reply after its real effect. Generation
/// revocations are checked before the controller activates the successor.
struct Observed {
    backend: Arc<DockerBackend>,
    socket: PathBuf,
    openings: Mutex<Vec<Opening>>,
    sessions: AtomicUsize,
    leased_writes: Mutex<Vec<[u8; 16]>>,
    lose: Mutex<Option<&'static str>>,
    revocations: AtomicUsize,
    survivors: Mutex<Vec<String>>,
}

impl Observed {
    fn openings(&self) -> Vec<Opening> {
        self.openings.lock().unwrap().clone()
    }

    fn last(&self) -> Result<Opening> {
        self.last_of("container.exec")
    }

    fn last_of(&self, name: &str) -> Result<Opening> {
        self.openings()
            .into_iter()
            .rev()
            .find(|opening| opening.name == name)
            .with_context(|| format!("no {name} was submitted"))
    }

    fn count(&self, name: &str) -> usize {
        self.openings()
            .iter()
            .filter(|opening| opening.name == name)
            .count()
    }

    /// Exact Engine PIDs and commands in the claim's container, excluding
    /// the fixed scaffold and short-lived helper processes.
    async fn application_processes(&self, claim: &ExecutionClaim) -> Result<Vec<(String, String)>> {
        let Some(id) = &claim.checkpoint().record.resource_id else {
            return Ok(Vec::new());
        };
        application_processes(&self.socket, id).await
    }
}

async fn application_processes(
    socket: &std::path::Path,
    id: &str,
) -> Result<Vec<(String, String)>> {
    let reply = cellar::docker::Docker::new(socket.to_path_buf())
        .call_bounded("GET", &format!("/containers/{id}/top"), None, 1024 * 1024)
        .await?;
    if matches!(reply.status.as_u16(), 404 | 409) {
        return Ok(Vec::new());
    }
    ensure!(reply.status.is_success(), "Docker top refused");
    let top = reply.json()?;
    let titles = top["Titles"]
        .as_array()
        .context("Docker top lacks titles")?;
    let command = titles
        .iter()
        .position(|title| title == "CMD")
        .context("Docker top lacks CMD")?;
    let pid = titles
        .iter()
        .position(|title| title == "PID")
        .context("Docker top lacks PID")?;
    let mut processes: Vec<_> = top["Processes"]
        .as_array()
        .context("Docker top lacks processes")?
        .iter()
        .filter_map(|process| {
            let command = process[command].as_str()?;
            let pid = process[pid].as_str()?;
            (command.contains(HEARTBEAT) || command.contains("nc -lk -p 8080"))
                .then(|| (pid.to_owned(), command.to_owned()))
        })
        .collect();
    processes.sort_unstable();
    Ok(processes)
}

impl ExecutionControllerBackend for Observed {
    fn identity(&self) -> BackendIdentity {
        self.backend.identity()
    }

    fn revoke(
        self: Arc<Self>,
        previous: Option<ExecutionClaim>,
        successor: Option<ExecutionClaim>,
        unresolved: Vec<ExecutionPendingOperation>,
    ) -> HandlerFuture<()> {
        Box::pin(async move {
            let old_record = previous.as_ref().map(|claim| &claim.checkpoint().record);
            let new_record = successor.as_ref().map(|claim| &claim.checkpoint().record);
            self.backend
                .clone()
                .revoke(previous.clone(), successor.clone(), unresolved)
                .await?;
            // The controller has not yet activated the successor.
            if let Some(previous) = previous.as_ref().filter(|_| old_record != new_record) {
                let survivors = self.application_processes(previous).await?;
                self.survivors.lock().unwrap().extend(
                    survivors
                        .into_iter()
                        .map(|(pid, command)| format!("{pid} {command}")),
                );
            }
            self.revocations.fetch_add(1, Ordering::AcqRel);
            Ok(())
        })
    }

    fn revoke_history(
        self: Arc<Self>,
        old: CellHistory,
        new: CellHistory,
        previous: Option<ExecutionClaim>,
        unresolved: Vec<ExecutionPendingOperation>,
    ) -> HandlerFuture<()> {
        self.backend
            .clone()
            .revoke_history(old, new, previous, unresolved)
    }

    fn execute(
        self: Arc<Self>,
        claim: ExecutionClaim,
        operation: ExecutionOperation,
        payload: Vec<u8>,
    ) -> HandlerFuture<ExecutionOutcome> {
        Box::pin(async move {
            let request: Value = serde_json::from_slice(&payload)?;
            let name = request["operation"].as_str().unwrap_or_default().to_owned();
            let started = cellar::asyncrt::mono_ms();
            let outcome = self
                .backend
                .clone()
                .execute(claim.clone(), operation.clone(), payload.clone())
                .await;
            let elapsed = cellar::asyncrt::mono_ms().saturating_sub(started);
            if outcome.is_err() || elapsed >= 1000 {
                // The controller reports a backend failure, or a reply after
                // its own deadline, as an unknown operation. Keep the
                // backend's view of the call in the case log.
                eprintln!(
                    "Docker backend {name} {} after {elapsed} ms: {}",
                    hex::encode(operation.id),
                    match &outcome {
                        Ok(_) => "completed".to_owned(),
                        Err(error) => format!("failed: {error:#}"),
                    }
                );
            }
            if RECORDED.contains(&name.as_str()) {
                let lose = {
                    let mut lose = self.lose.lock().unwrap();
                    let matched = *lose == Some(name.as_str());
                    if matched {
                        *lose = None;
                    }
                    matched
                };
                self.openings.lock().unwrap().push(Opening {
                    name,
                    claim,
                    operation,
                    payload,
                    outcome: outcome.as_ref().ok().cloned(),
                });
                if lose && matches!(&outcome, Ok(ExecutionOutcome::Completed(_))) {
                    // The effect happened and its receipt is durable at the
                    // backend; only the reply into the controller is lost.
                    return std::future::pending().await;
                }
            }
            outcome
        })
    }

    fn reconcile(
        self: Arc<Self>,
        current: ExecutionClaim,
        original: ExecutionPendingOperation,
    ) -> HandlerFuture<Option<ExecutionOutcome>> {
        Box::pin(async move {
            let id = hex::encode(original.operation.id);
            let result = self.backend.clone().reconcile(current, original).await;
            if let Err(error) = &result {
                eprintln!("Docker backend reconcile {id} failed: {error:#}");
            }
            result
        })
    }

    fn session(
        self: Arc<Self>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        self.sessions.fetch_add(1, Ordering::AcqRel);
        self.backend.clone().session(claim, opening, payload)
    }

    fn leased_session(
        self: Arc<Self>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        token: [u8; 32],
        payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        if serde_json::from_slice::<Value>(&payload).is_ok_and(|message| {
            message["call"]["method"] == "control" && message["call"]["control"]["kind"] == "write"
        }) {
            self.leased_writes.lock().unwrap().push(opening);
        }
        self.backend
            .clone()
            .leased_session(claim, opening, token, payload)
    }
}

struct Profile {
    domain: Arc<ExecutionDomain>,
    backend: Arc<DockerBackend>,
    observed: Arc<Observed>,
    controller: Arc<ExecutionController>,
    policy: DockerOptions,
}

fn docker_policy(root: &std::path::Path) -> Result<DockerOptions> {
    let owner = hex::encode(&Sha256::digest(root.as_os_str().as_encoded_bytes())[..16]);
    Ok(DockerOptions {
        custody: None,
        directory: root.join("backend"),
        socket: PathBuf::from(std::env::var("CELLAR_DOCKER_BACKEND_SOCKET")?),
        image: std::env::var("CELLAR_DOCKER_BACKEND_IMAGE")?,
        binding: "DOCKER".into(),
        owner,
        memory_bytes: 128 * 1024 * 1024,
        nano_cpus: 250_000_000,
        pids: 64,
        max_resources: 8,
        max_operations: 256,
        max_inflight: 8,
        max_sessions: 4,
        max_body_bytes: 4096,
        max_operation_ms: CALLBACK_MS + 2000,
        outbound: None,
    })
}

impl Profile {
    async fn create() -> Result<Self> {
        let root = tempfile::tempdir()?.keep();
        eprintln!(
            "retained Docker exec-session backend and controller: {}",
            root.display()
        );
        let policy = docker_policy(&root)?;
        let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
        let backend = DockerBackend::create(
            domain.clone(),
            policy.clone(),
            Arc::new(docker_execution::NoDisasterAuthority),
        )
        .await?;
        let observed = Arc::new(Observed {
            backend: backend.clone(),
            socket: policy.socket.clone(),
            openings: Mutex::new(Vec::new()),
            sessions: AtomicUsize::new(0),
            leased_writes: Mutex::new(Vec::new()),
            lose: Mutex::new(None),
            revocations: AtomicUsize::new(0),
            survivors: Mutex::new(Vec::new()),
        });
        let controller = ExecutionController::create(
            domain.clone(),
            ExecutionControllerOptions {
                directory: root.join("controller"),
                controller_id: [0; 16],
                backend: backend.identity(),
                limits: ExecutionControllerLimits::default(),
            },
            observed.clone(),
            [223; 32],
        )
        .await;
        let controller = match controller {
            Ok(controller) => controller,
            Err(error) => {
                let stopped = backend.shutdown().await;
                domain.shutdown().await;
                return Err(match stopped {
                    Ok(()) => error,
                    Err(stopped) => {
                        error.context(format!("Docker backend shutdown also failed: {stopped:#}"))
                    }
                });
            }
        };
        Ok(Self {
            domain,
            backend,
            observed,
            controller,
            policy,
        })
    }

    async fn shutdown(self) -> Result<()> {
        let controller = self.controller.shutdown().await;
        let backend = self.backend.shutdown().await;
        self.domain.shutdown().await;
        controller.and(backend)
    }

    /// A trusted host's direct read through the controller or the backend.
    async fn read(&self, opening: &Opening, direct: bool) -> Result<Value> {
        let payload = serde_json::to_vec(&json!({"format":1,"call":{
            "method":"read","stream":"stdout","offset":0,"max_bytes":16,"wait_ms":0}}))?;
        let claim = opening.claim.clone();
        let id = opening.operation.id;
        let reply = if direct {
            self.domain
                .run(self.backend.clone().session(claim, id, payload))
                .await??
        } else {
            self.domain
                .run(async { self.controller.session(claim, id, payload).await })
                .await??
        };
        Ok(serde_json::from_slice(&reply)?)
    }

    async fn stale(&self, opening: &Opening, what: &str) -> Result<()> {
        for direct in [false, true] {
            let error = self
                .read(opening, direct)
                .await
                .err()
                .with_context(|| format!("{what}: a stale session call was admitted"))?;
            ensure!(
                error.downcast_ref::<ExecutionControllerFailure>()
                    == Some(&ExecutionControllerFailure::StaleClaim),
                "{what}: stale session call refused without StaleClaim: {error:#}"
            );
        }
        Ok(())
    }

    fn checked_revocations(&self) -> Result<()> {
        let survivors = self.observed.survivors.lock().unwrap().clone();
        ensure!(
            survivors.is_empty(),
            "application processes outlived generation revocation: {survivors:?}"
        );
        Ok(())
    }

    async fn checked_term_move(
        &self,
        previous: &Opening,
        expected: &[(String, String)],
    ) -> Result<()> {
        let actual = self.observed.application_processes(&previous.claim).await?;
        ensure!(
            !expected.is_empty() && actual == expected,
            "application processes changed across terms: {expected:?} -> {actual:?}"
        );
        Ok(())
    }
}

#[derive(Default)]
struct Root {
    storage: Option<Storage>,
    container: Option<Container>,
    held: Mutex<Option<Exec>>,
}

async fn drain(exec: &Exec, context: &Context) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    loop {
        let chunk = exec.read_stdout(context).await?;
        if chunk.is_empty() {
            return Ok(output);
        }
        output.extend(chunk);
    }
}

/// The held process's progress, without a byte budget for its growth.
async fn heartbeat(container: &Container, context: &Context) -> Result<u64> {
    Ok(container
        .stat_file(context, FilePath::new("/workspace/heartbeat")?)
        .await?
        .size)
}

fn shell(script: &str) -> ExecOptions {
    ExecOptions {
        cmd: vec!["/bin/sh".into(), "-c".into(), script.into()],
        ..Default::default()
    }
}

impl Root {
    fn container(&self) -> Result<&Container> {
        self.container.as_ref().context("container handle missing")
    }

    async fn interactive(&self, context: &Context) -> Result<()> {
        let container = self.container()?;
        // Stdin, separate output streams and a PID verified in the container.
        let exec = container
            .exec(context, shell("cat; printf err >&2"))
            .await?;
        let info = exec.info(context)?;
        ensure!(
            info.pid.is_some() && !info.is_pty,
            "unexpected exec info {info:?}"
        );
        exec.write(context, b"hello").await?;
        exec.close_stdin(context).await?;
        let output = exec.output(context, 64).await?;
        ensure!(
            output.exit_code == 0 && output.stdout == b"hello" && output.stderr == b"err",
            "interactive exec output {output:?}"
        );
        // A terminal session observes its resize.
        let terminal = container
            .exec(
                context,
                ExecOptions {
                    pty: Some(TerminalSize::new(80, 24)?),
                    ..shell("read line; stty size; printf 'got:%s' \"$line\"")
                },
            )
            .await?;
        ensure!(
            terminal.info(context)?.is_pty,
            "terminal session lacks a pty"
        );
        terminal.resize(context, 100, 30).await?;
        terminal.write(context, b"x\n").await?;
        let text = String::from_utf8_lossy(&drain(&terminal, context).await?).into_owned();
        ensure!(
            text.contains("30 100") && text.contains("got:x"),
            "terminal output {text:?}"
        );
        ensure!(terminal.wait(context).await? == 0);
        // Signals reach only the verified PID.
        let sleeper = container
            .exec(
                context,
                ExecOptions {
                    cmd: vec!["/bin/sleep".into(), "30".into()],
                    ..Default::default()
                },
            )
            .await?;
        sleeper.kill(context, 15).await?;
        let code = sleeper.wait(context).await?;
        ensure!(code != 0, "a signalled process exited cleanly");
        Ok(())
    }

    async fn hold(&self, context: &Context) -> Result<()> {
        let container = self.container()?;
        let exec = container.exec(context, shell(HEARTBEAT)).await?;
        let mut last = None;
        let ran = cellar::asyncrt::timeout(Duration::from_secs(3), async {
            loop {
                match heartbeat(container, context).await {
                    Ok(size) if size > 0 => return,
                    Ok(_) => {}
                    // Before its first write the file does not exist yet.
                    Err(error) => last = Some(format!("{error:#}")),
                }
                cellar::asyncrt::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        ensure!(ran.is_ok(), "held process never ran: {last:?}");
        *self.held.lock().unwrap() = Some(exec);
        Ok(())
    }

    /// A later invocation of the same cached activation must refuse the
    /// held handle before the provider sees any call.
    async fn stale(&self, context: &Context) -> Result<()> {
        let held = self
            .held
            .lock()
            .unwrap()
            .take()
            .context("no held session")?;
        ensure!(
            held.read_stdout(context).await.is_err()
                && held.write(context, b"late").await.is_err()
                && held.info(context).is_err(),
            "a later invocation used the opening invocation's session"
        );
        Ok(())
    }

    async fn moving(&self, context: &Context, expected: bool) -> Result<()> {
        let container = self.container()?;
        let before = heartbeat(container, context).await?;
        cellar::asyncrt::sleep(Duration::from_millis(400)).await;
        let after = heartbeat(container, context).await?;
        ensure!(
            (after > before) == expected,
            "held process expected running={expected}, heartbeat {before} -> {after}"
        );
        Ok(())
    }
}

impl Cell for Root {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc {
                args: RpcData::Json(args),
                ..
            } = invocation
            else {
                anyhow::bail!("container exec-session RPC required");
            };
            let operation: String = serde_json::from_str(&args)?;
            let storage = self.storage.as_ref().context("storage handle missing")?;
            storage.put_json("last", &json!(operation))?;
            match operation.as_str() {
                "Start" => {
                    self.container()?
                        .start(&context, StartOptions::default())
                        .await?;
                }
                "Interactive" => self.interactive(&context).await?,
                "Hold" => self.hold(&context).await?,
                "Stale" => self.stale(&context).await?,
                "Detached" => self.moving(&context, true).await?,
                "Lost" => {
                    self.container()?
                        .exec(&context, shell("printf o >> /workspace/opened"))
                        .await?;
                }
                "Opened" => {
                    let opened = self
                        .container()?
                        .read_file(&context, FilePath::new("/workspace/opened")?, 16)
                        .await?;
                    ensure!(opened == b"o", "the lost opening ran {opened:?}");
                }
                "Destroy" => self.container()?.destroy(&context).await?,
                _ => anyhow::bail!("unknown container exec-session operation"),
            }
            Ok(Output::Rpc(RpcData::Json(
                json!({"operation":operation}).to_string(),
            )))
        })
    }
}

async fn start(
    rooted: bool,
    minimum: Durability,
    adapter: Arc<NativeContainerAdapter>,
    provider: Option<Arc<ControllerProvider>>,
    suite: &Suite,
    real_rustfs: bool,
) -> Result<ManagedCluster> {
    let store = Arc::new(if real_rustfs {
        let suffix = if minimum == Durability::S3 {
            "s3"
        } else {
            "quorum"
        };
        catalog_fault::Store::around(rustfs::store(
            &format!("{}-{suffix}", suite.script),
            rooted,
        )?)
    } else {
        catalog_fault::Store::default()
    });
    let class = RaftClass::new("Counter", 1, [221; 32])?
        .initializer([222; 32], |_, _| Ok(()))?
        .json_cell_rpc("Run", [224; 32])?;
    let mut bindings = cellar_container::Bindings::default();
    let class = if let Some(provider) = provider {
        bindings.insert("DOCKER", provider)?;
        bindings.declare_shared(class)?
    } else {
        class.container_adapter(adapter)?
    };
    let class = if matches!(suite.script, "container-ports" | "container-port-archive") {
        class
            .cell_fetch([231; 32])?
            .durable_callbacks()?
            .cell_websockets()?
            .query("PortState", [232; 32], |query, _| {
                let opened = query.storage().get_json("port-open")?;
                let dialed = query.storage().get_json("port-dial")?;
                let message = query.storage().get_json("port-message")?;
                let ready = opened.is_some() && opened == dialed && message == Some(json!("hello"));
                Ok(serde_json::to_vec(&ready)?)
            })?
            .query("PortArchive", [233; 32], |query, _| {
                let received = query.storage().get_json("port-archive-received")?;
                let confirmed = query.storage().get_json("port-archive-confirmed")?;
                Ok(serde_json::to_vec(&(received, confirmed))?)
            })?
    } else {
        class
    };
    let cell = suite.cell;
    let callback_store = store.clone();
    let application = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
            class,
            move |context, _| {
                if let Some(cell) = cell {
                    cell(context, callback_store.clone())
                } else {
                    Ok(Arc::new(Named(bindings.clone())))
                }
            },
        )?,
    );
    let mut options = configuration::options(suite.script);
    options.do_classes = vec!["Counter".into()];
    application.validate_deployment(&configuration::deployment(options.clone()))?;
    let definition = application.resolve_raft_class("Counter")?;
    let mut fixture =
        Fixture::with_definition_policies(rooted, vec![(definition, minimum)], application, store)
            .await?;
    fixture.configuration = Some(options);
    fixture.max_input_bytes = 64 * 1024;
    fixture.sql_workers = 1;
    fixture.effects = Some(RaftEffectOptions {
        callback_timeout_ms: CALLBACK_MS,
        ..Default::default()
    });
    Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await
}

struct Calls {
    history: CellHistory,
    minimum: Durability,
    sequence: u64,
    /// Member IDs of `cluster.hosts`, which shift when a node stops.
    members: Vec<u64>,
}

impl Calls {
    async fn leader(&self, cluster: &ManagedCluster) -> Result<usize> {
        managed_fixture::movement::current_leader(&cluster.hosts, &self.members, cluster.history)
            .await
    }

    async fn call(&mut self, cluster: &ManagedCluster, operation: &str) -> Result<CommandReceipt> {
        self.sequence += 1;
        let leader = self.leader(cluster).await?;
        let cell = cluster.hosts[leader].cell(self.history.clone())?;
        let options = CommandOptions {
            durability: self.minimum,
            ..CommandOptions::new(
                CommandId::new(ClientId::new([225; 16])?, self.sequence)?,
                u64::try_from(cellar::asyncrt::wall_ms())? + 60_000,
            )
        };
        let receipt = cell
            .command(
                &cell.contract("Run")?,
                serde_json::to_vec(operation)?,
                options,
            )
            .await
            .with_context(|| format!("container exec session {operation}"))?;
        ensure!(
            receipt.durability >= self.minimum,
            "{operation} receipt lacks its minimum"
        );
        Ok(receipt)
    }
}

impl Calls {
    async fn transfer_leadership(&self, cluster: &ManagedCluster) -> Result<()> {
        let leader = self.leader(cluster).await?;
        let group = RaftCellsOperator::new(&cluster.hosts[leader]).group(cluster.history)?;
        let status = group.replication_status(TIMEOUT).await?;
        let next = (leader + 1) % cluster.hosts.len();
        let transfer = LeadershipTransfer {
            target: MemberId::new(self.members[next])?,
            expected_term: status.term,
            expected_revision: status.membership_revision,
        };
        cellar::asyncrt::timeout(TIMEOUT, async {
            // Refused before the handover while the target lacks the last entry.
            while let Err(error) = group.transfer_leadership(transfer, TIMEOUT).await {
                ensure!(error == RuntimeError::NotReady, error);
                cellar::asyncrt::sleep(Duration::from_millis(10)).await;
            }
            while self.leader(cluster).await? != next {
                cellar::asyncrt::sleep(Duration::from_millis(10)).await;
            }
            Ok::<_, anyhow::Error>(())
        })
        .await?
    }

    /// Stop the leader's node. Its process and every transport it owns end.
    async fn stop_leader(&mut self, cluster: &mut ManagedCluster) -> Result<()> {
        let leader = self.leader(cluster).await?;
        let node = cluster.nodes.remove(leader);
        let host = cluster.hosts.remove(leader);
        self.members.remove(leader);
        let outcome = node.shutdown(ShutdownMode::Preserve).await?;
        ensure!(
            matches!(outcome, NodeOutcome::Stopped(_)),
            "leader shutdown: {outcome:?}"
        );
        RaftCellsOperator::new(&host).close().await?;
        Ok(())
    }
}

async fn past(opening: &Opening) -> Result<()> {
    let wait = opening
        .operation
        .expires_unix_ms
        .saturating_sub(u64::try_from(cellar::asyncrt::wall_ms())?)
        + 500;
    cellar::asyncrt::sleep(Duration::from_millis(wait)).await;
    Ok(())
}

async fn exercise(
    cluster: &mut ManagedCluster,
    profile: &Profile,
    minimum: Durability,
) -> Result<()> {
    let history = CellHistory {
        cluster: cluster.history.cluster,
        namespace: cluster.history.namespace,
        cell: CellId::new("Counter:exec-sessions")?,
        incarnation: IncarnationId::new([226; 16])?,
    };
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    cluster.hosts[leader]
        .cell(history.clone())?
        .enroll(
            CellEnrollmentRequest {
                creation: ProposalId::new([227; 16])?,
                durability: minimum,
            },
            TIMEOUT,
        )
        .await?;
    let observed = &profile.observed;
    let mut calls = Calls {
        history,
        minimum,
        sequence: 0,
        members: (1..=cluster.hosts.len() as u64).collect(),
    };
    calls.call(cluster, "Start").await?;
    calls.call(cluster, "Interactive").await?;
    let first = observed.openings().first().cloned().context("no opening")?;
    ensure!(
        observed.openings().len() == 3,
        "Interactive opened another count of sessions"
    );

    // A same-ID retry and a backend receipt lookup return the original
    // session and start no second process.
    let receipt = profile
        .domain
        .run(async {
            profile
                .controller
                .execute(
                    first.claim.clone(),
                    first.operation.clone(),
                    first.payload.clone(),
                )
                .await
        })
        .await??;
    ensure!(
        Some(&receipt) == first.outcome.as_ref(),
        "a retry changed the opening receipt"
    );
    ensure!(
        observed.openings().len() == 3,
        "a controller retry reached the backend"
    );
    // The backend's own receipt answers a duplicate before any reservation
    // or Engine call, so it cannot start a second process.
    let duplicate = profile
        .domain
        .run(profile.backend.clone().execute(
            first.claim.clone(),
            first.operation.clone(),
            first.payload.clone(),
        ))
        .await??;
    ensure!(
        Some(&duplicate) == first.outcome.as_ref(),
        "a backend duplicate changed the receipt"
    );

    // The new term revokes the old session without stopping its process.
    calls.call(cluster, "Hold").await?;
    let held = observed.last()?;
    let live = profile.read(&held, false).await?;
    ensure!(
        live["result"]["result"] == "output",
        "the live session refused its own claim: {live}"
    );
    let sessions = observed.sessions.load(Ordering::Acquire);
    calls.call(cluster, "Stale").await?;
    ensure!(
        observed.sessions.load(Ordering::Acquire) == sessions,
        "a stale handle reached the provider"
    );
    let processes = observed.application_processes(&held.claim).await?;
    calls.transfer_leadership(cluster).await?;
    let revocations = observed.revocations.load(Ordering::Acquire);
    calls.call(cluster, "Detached").await?;
    ensure!(
        observed.revocations.load(Ordering::Acquire) > revocations,
        "the new leader's claim never revoked the old one"
    );
    profile.checked_term_move(&held, &processes).await?;
    profile.stale(&held, "after transfer").await?;
    // Reconnect through a new session under the new claim.
    calls.call(cluster, "Interactive").await?;
    let reconnected = observed.last()?;
    ensure!(
        reconnected.claim.sequence() > held.claim.sequence(),
        "the reconnected session reused the old claim"
    );

    // Custody ends at the opening's original deadline. The process then
    // outlives its streams as an ordinary detached container process.
    calls.call(cluster, "Hold").await?;
    let expiring = observed.last()?;
    past(&expiring).await?;
    profile
        .stale(&expiring, "after the opening deadline")
        .await?;
    calls.call(cluster, "Detached").await?;

    // Leader stop fences the next live session and preserves the same PIDs.
    calls.call(cluster, "Hold").await?;
    let killed = observed.last()?;
    let processes = observed.application_processes(&killed.claim).await?;
    calls.stop_leader(cluster).await?;
    let revocations = observed.revocations.load(Ordering::Acquire);
    calls.call(cluster, "Detached").await?;
    ensure!(
        observed.revocations.load(Ordering::Acquire) > revocations,
        "the new leader's claim never revoked the stopped leader's"
    );
    profile.checked_term_move(&killed, &processes).await?;
    profile.stale(&killed, "after leader stop").await?;
    profile.stale(&expiring, "after leader stop").await?;
    calls.call(cluster, "Interactive").await?;
    ensure!(
        observed.last()?.claim.sequence() > killed.claim.sequence(),
        "the reconnected session reused the stopped leader's claim"
    );

    // An unknown opening is reconciled from its original receipt and never
    // replayed: its process ran exactly once.
    *observed.lose.lock().unwrap() = Some("container.exec");
    let lost = calls
        .call(cluster, "Lost")
        .await
        .err()
        .context("the lost opening's reply cut was not reached")?;
    let ambiguous = lost
        .downcast_ref::<Arc<CellCommandError>>()
        .is_some_and(|error| error.ambiguous);
    ensure!(
        ambiguous,
        "a lost opening reply was not ambiguous: {lost:#}"
    );
    let original = observed.last()?;
    let openings = observed.openings().len();
    let pending = profile
        .domain
        .run(async { profile.controller.pending(original.claim.clone()).await })
        .await??;
    ensure!(
        pending
            .iter()
            .any(|pending| pending.operation == original.operation),
        "the lost opening was not left pending"
    );
    calls.call(cluster, "Opened").await?;
    ensure!(
        observed.openings().len() == openings,
        "reconciliation replayed the opening"
    );
    let current = profile
        .domain
        .run(async { profile.controller.pending(original.claim.clone()).await })
        .await?;
    ensure!(
        current.map_or(true, |pending| pending.is_empty()),
        "the lost opening stayed pending after reconciliation"
    );
    // Its session was never handed out and closes at its deadline.
    past(&original).await?;
    profile
        .stale(&original, "reconciled opening after its deadline")
        .await?;
    calls.call(cluster, "Opened").await?;

    ensure!(
        !observed
            .application_processes(&killed.claim)
            .await?
            .is_empty(),
        "the process was gone before testing destruction"
    );
    calls.call(cluster, "Destroy").await?;
    ensure!(
        docker_execution::physical_resources(&profile.domain, &profile.policy).await? == 0,
        "Docker resource survived"
    );
    profile.checked_revocations()?;
    eprintln!(
        "docker_exec_session_configuration {}",
        json!({"openings":observed.openings().len(),"revocations":observed.revocations.load(Ordering::Acquire),
            "session_calls":observed.sessions.load(Ordering::Acquire),"callback_ms":CALLBACK_MS})
    );
    Ok(())
}

struct Named(cellar_container::Bindings);

impl Cell for Named {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        let bindings = self.0.sessions();
        Box::pin(async move {
            use cellar_container::Operation::*;
            let Invocation::CellRpc {
                args: RpcData::Json(args),
                ..
            } = invocation
            else {
                anyhow::bail!("expected JSON command");
            };
            let session = bindings.get("DOCKER")?;
            let limits = Limits {
                max_body_bytes: 4096,
            };
            let call = |operation, input| session.execute(&context, operation, input, &limits);
            match serde_json::from_str::<String>(&args)?.as_str() {
                "Start" => {
                    call(Start, json!({"options": {}})).await?;
                }
                "Interactive" => {
                    let id = call(Exec, json!({"options": {"cmd": ["/bin/cat"]}}))
                        .await
                        .context("open exec")?;
                    call(WriteStdin, json!({"id": id, "data": "Y2VsbGFy"})).await?;
                    call(CloseStdin, json!({"id": id})).await?;
                    ensure!(call(ReadStdout, json!({"id": id})).await? == json!("Y2VsbGFy"));
                    ensure!(call(WaitExec, json!({"id": id})).await? == 0);
                    call(Release, json!({"id": id})).await?;
                }
                "Serve" => {
                    let output = call(ExecOutput, json!({"options": {"cmd": ["/bin/sh", "-c", ports::SERVE]}, "max_bytes": 256})).await?;
                    ensure!(output["exit_code"] == 0, "server startup failed: {output}");
                }
                "Ports" => {
                    call(WaitPort, json!({"port": 8080, "timeout_ms": 3000}))
                        .await
                        .context("wait for named port")?;
                    let response = call(Fetch, json!({"port": 8080, "request": {"url": "http://container/index", "method": "GET", "headers": [], "body": ""}})).await?;
                    ensure!(
                        response["status"] == 200 && response["body"] == "aGVsbG8=",
                        "invalid response: {response}"
                    );
                    let id = call(Connect, json!({"port": 8080}))
                        .await
                        .context("open TCP relay")?;
                    call(
                        WriteSocket,
                        json!({"id": id, "data": STANDARD.encode(b"GET /tcp HTTP/1.1\r\nHost: container\r\n\r\n")}),
                    )
                    .await?;
                    call(CloseWrite, json!({"id": id})).await?;
                    let mut response = Vec::new();
                    loop {
                        let bytes = call(ReadSocket, json!({"id": id})).await?;
                        let bytes =
                            STANDARD.decode(bytes.as_str().context("expected socket bytes")?)?;
                        if bytes.is_empty() {
                            break;
                        }
                        response.extend(bytes);
                    }
                    ensure!(
                        response.starts_with(b"HTTP/1.1 200 OK\r\n")
                            && response.ends_with(b"hello"),
                        "invalid socket reply: {response:?}"
                    );
                    call(CloseSocket, json!({"id": id})).await?;
                }
                "Destroy" => {
                    call(Destroy, json!({})).await?;
                }
                _ => anyhow::bail!("unknown named container command"),
            }
            Ok(Output::Rpc(RpcData::Json("true".into())))
        })
    }
}

async fn named_exercise(
    cluster: &mut ManagedCluster,
    profile: &Profile,
    minimum: Durability,
) -> Result<()> {
    let history = CellHistory {
        cluster: cluster.history.cluster,
        namespace: cluster.history.namespace,
        cell: CellId::new("Counter:named-sessions")?,
        incarnation: IncarnationId::new([226; 16])?,
    };
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    cluster.hosts[leader]
        .cell(history.clone())?
        .enroll(
            CellEnrollmentRequest {
                creation: ProposalId::new([227; 16])?,
                durability: minimum,
            },
            TIMEOUT,
        )
        .await?;
    let mut calls = Calls {
        history,
        minimum,
        sequence: 0,
        members: (1..=cluster.hosts.len() as u64).collect(),
    };
    for operation in ["Start", "Interactive", "Serve", "Ports", "Destroy"] {
        calls.call(cluster, operation).await?;
    }
    ensure!(profile.observed.count("container.exec") == 1);
    ensure!(profile.observed.count("container.port.fetch") == 1);
    ensure!(docker_execution::physical_resources(&profile.domain, &profile.policy).await? == 0);
    Ok(())
}

async fn run(rooted: bool, minimum: Durability, suite: &Suite, real_rustfs: bool) -> Result<()> {
    let profile = Profile::create().await?;
    let adapter = match ControllerProvider::new(profile.controller.clone()).and_then(|provider| {
        let provider = Arc::new(provider);
        let adapter = NativeContainerAdapter::new(
            provider.clone(),
            Limits {
                max_body_bytes: 4096,
            },
        )?;
        Ok((Arc::new(adapter), suite.cell.is_none().then_some(provider)))
    }) {
        Ok(config) => config,
        Err(error) => {
            profile.shutdown().await?;
            return Err(error);
        }
    };
    let mut cluster = match start(rooted, minimum, adapter.0, adapter.1, suite, real_rustfs).await {
        Ok(cluster) => cluster,
        Err(error) => {
            profile.shutdown().await?;
            return Err(error.context(format!("{} startup", suite.script)));
        }
    };
    let execution = cluster.fixtures[0].domain.clone();
    let result = execution
        .run((suite.exercise)(&mut cluster, &profile, minimum))
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    cluster.fixtures[0].store.group_archive_writes.release();
    let closed =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    execution.shutdown().await;
    let stopped = profile.shutdown().await;
    result.and(closed).and(stopped)
}

/// Both image modes and both durability minima, through normal SDK calls.
pub(super) async fn qualify(real_rustfs: bool) -> Result<()> {
    qualify_suite(&EXEC, "CG17_CONTAINER_EXEC_SESSION_PASS", real_rustfs).await
}

pub(super) async fn qualify_named() -> Result<()> {
    qualify_suite(&NAMED, "CG17_NAMED_CONTAINER_SESSION_PASS", true).await
}

async fn qualify_suite(suite: &Suite, marker: &str, real_rustfs: bool) -> Result<()> {
    let mut failures = Vec::new();
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            match Box::pin(run(rooted, minimum, suite, real_rustfs)).await {
                Ok(()) => eprintln!("{marker} extents={rooted} minimum={minimum:?}"),
                Err(error) => {
                    failures.push(format!("extents={rooted} minimum={minimum:?}: {error:#}"))
                }
            }
        }
    }
    ensure!(
        failures.is_empty(),
        "{} failed: {}",
        suite.script,
        failures.join("; ")
    );
    Ok(())
}
