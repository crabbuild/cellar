// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Shared-group egress interception refuses before any provider effect, as do
//! `exec` and ports through an adapter that declares no sessions; see
//! docs/design/multi-raft/primitives.md. Normal SDK calls
//! run on actual RF3 groups. The Docker profile adds the real provider, whose
//! backend and workspace observe that nothing entered. Sessions and ports of a
//! declaring adapter are covered by `cell_group_docker_exec_sessions.rs` and
//! `cell_group_docker_ports.rs`.
use super::{catalog_fault, configuration, docker_execution, managed_fixture};
use anyhow::{ensure, Context as _, Result};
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
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc, Mutex,
    },
};

const SCRIPT: &str = "container-sessions";
const SERVICE: &str = "container-session-target";
/// The metadata-only adapter fails each bounded call with this text, after
/// counting it, which proves the call reached adapter preparation.
const REACHED: &str = "bounded call reached the container adapter";

#[derive(Default)]
struct Track {
    /// Adapter preparations by request; entry observations are excluded.
    prepared: Mutex<BTreeMap<&'static str, usize>>,
    /// Kinds submitted to the physical backend, Docker profile only.
    submitted: Mutex<Vec<ExecutionOperationKind>>,
    invocations: AtomicUsize,
}

impl Track {
    fn prepared(&self) -> BTreeMap<&'static str, usize> {
        self.prepared.lock().unwrap().clone()
    }

    fn submitted(&self, selected: impl Fn(ExecutionOperationKind) -> bool) -> usize {
        self.submitted
            .lock()
            .unwrap()
            .iter()
            .filter(|kind| selected(**kind))
            .count()
    }

    fn mutations(&self) -> usize {
        self.submitted(|kind| {
            !matches!(
                kind,
                ExecutionOperationKind::Inspect | ExecutionOperationKind::Read
            )
        })
    }
}

fn request_name(request: &ContainerRequest) -> &'static str {
    match request {
        ContainerRequest::Observe => "observe",
        ContainerRequest::Start(_) => "start",
        ContainerRequest::Destroy => "destroy",
        ContainerRequest::Monitor => "monitor",
        ContainerRequest::Signal(_) => "signal",
        ContainerRequest::SetInactivityTimeout(_) => "inactivity",
        ContainerRequest::ExecOutput { .. } => "exec_output",
        ContainerRequest::ReadFile { .. } => "read_file",
        ContainerRequest::WriteFile { .. } => "write_file",
        ContainerRequest::StatFile(_) => "stat_file",
        ContainerRequest::ListFiles { .. } => "list_files",
        ContainerRequest::Exec(_) => "exec",
        ContainerRequest::WaitPort { .. } => "wait_port",
        ContainerRequest::FetchPort { .. } => "fetch_port",
        ContainerRequest::UpgradePort { .. } => "upgrade_port",
        ContainerRequest::ConnectPortWebSocket { .. } => "connect_port_websocket",
    }
}

/// Counts every preparation except entry observations. Without a provider it
/// fails each counted call; the Docker profile delegates to the real adapter.
/// It declares no sessions, so `exec` and `port` refuse even over that adapter.
struct Counted {
    inner: Option<NativeContainerAdapter>,
    track: Arc<Track>,
}

impl ContainerAdapter for Counted {
    fn identity(&self) -> BackendIdentity {
        match &self.inner {
            Some(inner) => inner.identity(),
            None => BackendIdentity {
                binding: "DOCKER".into(),
                provider: "session-refusal".into(),
                configuration_digest: "31".repeat(32),
            },
        }
    }

    fn max_body_bytes(&self) -> usize {
        self.inner
            .as_ref()
            .map_or(4096, |inner| inner.max_body_bytes())
    }

    fn prepare<'a>(
        &'a self,
        context: &'a Context,
        request: ContainerRequest,
        lifecycle: Option<&'a BindingLifecycleGuard>,
    ) -> Result<PreparedContainerCall<'a>> {
        let name = request_name(&request);
        if name != "observe" {
            *self.track.prepared.lock().unwrap().entry(name).or_default() += 1;
        }
        match &self.inner {
            Some(inner) => inner.prepare(context, request, lifecycle),
            None => anyhow::bail!("{REACHED}: {name}"),
        }
    }
}

/// Records each physical submission's kind before delegating unchanged.
struct Observed {
    backend: Arc<DockerBackend>,
    track: Arc<Track>,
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
        self.backend.clone().revoke(previous, successor, unresolved)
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
        self.track.submitted.lock().unwrap().push(operation.kind);
        self.backend.clone().execute(claim, operation, payload)
    }

    fn reconcile(
        self: Arc<Self>,
        current: ExecutionClaim,
        original: ExecutionPendingOperation,
    ) -> HandlerFuture<Option<ExecutionOutcome>> {
        self.backend.clone().reconcile(current, original)
    }
}

/// The real Docker provider behind its independent controller.
struct DockerProfile {
    domain: Arc<ExecutionDomain>,
    backend: Arc<DockerBackend>,
    controller: Arc<ExecutionController>,
    policy: DockerOptions,
}

impl DockerProfile {
    async fn create(track: Arc<Track>) -> Result<Self> {
        let socket = PathBuf::from(std::env::var("CELLAR_DOCKER_BACKEND_SOCKET")?);
        let image = std::env::var("CELLAR_DOCKER_BACKEND_IMAGE")?;
        let root = tempfile::tempdir()?.keep();
        eprintln!(
            "retained Docker session backend and controller: {}",
            root.display()
        );
        let owner = hex::encode(&Sha256::digest(root.as_os_str().as_encoded_bytes())[..16]);
        let policy = DockerOptions {
            custody: None,
            directory: root.join("backend"),
            socket,
            image,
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
            max_operation_ms: 5000,
            outbound: None,
        };
        let domain = Arc::new(ExecutionDomain::new(tokio::runtime::Handle::current()));
        let backend = DockerBackend::create(
            domain.clone(),
            policy.clone(),
            Arc::new(docker_execution::NoDisasterAuthority),
        )
        .await?;
        let controller = ExecutionController::create(
            domain.clone(),
            ExecutionControllerOptions {
                directory: root.join("controller"),
                controller_id: [0; 16],
                backend: backend.identity(),
                limits: ExecutionControllerLimits::default(),
            },
            Arc::new(Observed {
                backend: backend.clone(),
                track,
            }),
            [217; 32],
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
            controller,
            policy,
        })
    }

    fn adapter(&self) -> Result<NativeContainerAdapter> {
        NativeContainerAdapter::new(
            Arc::new(ControllerProvider::new(self.controller.clone())?),
            Limits {
                max_body_bytes: 4096,
            },
        )
    }

    async fn resources(&self) -> Result<usize> {
        docker_execution::physical_resources(&self.domain, &self.policy).await
    }

    async fn shutdown(self) -> Result<()> {
        let controller = self.controller.shutdown().await;
        let backend = self.backend.shutdown().await;
        self.domain.shutdown().await;
        controller.and(backend)
    }
}

struct Root {
    storage: Storage,
    container: Container,
    docker: bool,
    track: Arc<Track>,
}

/// Each refused API must return the typed capability failure, not an
/// ownership, parsing or provider error that could hide a partial effect.
fn refused(result: Result<()>, api: &str) -> Result<()> {
    let error = match result {
        Ok(()) => anyhow::bail!("{api} admitted a shared-group session"),
        Err(error) => error,
    };
    ensure!(
        error.downcast_ref::<CommandFailure>() == Some(&CommandFailure::UnsupportedCapability),
        "{api} refused without the typed capability failure: {error:#}"
    );
    Ok(())
}

impl Root {
    async fn refuse(&self, context: &Context) -> Result<()> {
        let running = self.container.running(context)?;
        ensure!(
            running == self.docker,
            "unexpected container running observation {running}"
        );
        self.storage.put_json("business", &json!(1))?;
        // The refused process would leave this marker if it ever ran.
        let exec = self.container.exec(
            context,
            ExecOptions {
                cmd: vec![
                    "/bin/sh".into(),
                    "-c".into(),
                    "printf entered >> /workspace/session".into(),
                ],
                ..Default::default()
            },
        );
        refused(exec.await.map(drop), "exec")?;
        refused(self.container.port(context, 8080).map(drop), "port")?;
        ensure!(
            !self.container.supports_outbound_http(context)?
                && !self.container.supports_outbound_https(context)?,
            "a shared group reported outbound interception"
        );
        let fetcher = context.service("TARGET")?;
        refused(
            self.container
                .intercept_outbound_http(context, "api.example.com:80", &fetcher)
                .await,
            "intercept_outbound_http",
        )?;
        refused(
            self.container
                .intercept_all_outbound_http(context, &fetcher)
                .await,
            "intercept_all_outbound_http",
        )?;
        refused(
            self.container
                .intercept_outbound_https(context, "*", &fetcher)
                .await,
            "intercept_outbound_https",
        )?;
        // The capability refusal precedes target parsing.
        refused(
            self.container
                .intercept_outbound_http(context, "not a target", &fetcher)
                .await,
            "invalid interception target",
        )?;
        ensure!(
            self.container.running(context)? == running,
            "a refused session changed the running observation"
        );
        self.storage.put_json("business", &json!(2))
    }

    async fn bounded(&self, context: &Context) -> Result<()> {
        if self.docker {
            let output = self
                .container
                .exec_output(
                    context,
                    ExecOptions {
                        cmd: vec![
                            "/bin/sh".into(),
                            "-c".into(),
                            "if [ -e /workspace/session ]; then printf entered; else printf absent; fi"
                                .into(),
                        ],
                        ..Default::default()
                    },
                    64,
                )
                .await?;
            ensure!(
                output.exit_code == 0 && output.stdout == b"absent",
                "a refused process entered the provider: {output:?}"
            );
            return Ok(());
        }
        let error = self
            .container
            .read_file(context, FilePath::new("/workspace/session")?, 16)
            .await
            .err()
            .context("the metadata adapter returned file bytes")?;
        ensure!(
            format!("{error:#}").contains(REACHED),
            "a bounded call did not reach the adapter: {error:#}"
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
                anyhow::bail!("container session RPC required");
            };
            let operation: String = serde_json::from_str(&args)?;
            self.track.invocations.fetch_add(1, Ordering::AcqRel);
            match operation.as_str() {
                "Start" => {
                    self.container
                        .start(&context, StartOptions::default())
                        .await?;
                }
                "Refuse" => self.refuse(&context).await?,
                "Bounded" => self.bounded(&context).await?,
                "Check" => ensure!(
                    self.storage.get_json("business")? == Some(json!(2)),
                    "writes around refused sessions were not committed"
                ),
                "Destroy" => self.container.destroy(&context).await?,
                _ => anyhow::bail!("unknown container session operation"),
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
    adapter: Arc<Counted>,
    track: Arc<Track>,
    docker: bool,
) -> Result<ManagedCluster> {
    let class = RaftClass::new("Counter", 1, [211; 32])?
        .initializer([212; 32], |_, _| Ok(()))?
        .json_cell_rpc("Run", [213; 32])?
        .container_adapter(adapter)?;
    let application = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
            class,
            move |context, _| {
                Ok(Arc::new(Root {
                    storage: context.storage()?,
                    container: context.container()?,
                    docker,
                    track: track.clone(),
                }))
            },
        )?,
    );
    let mut options = configuration::options(SCRIPT);
    options.do_classes = vec!["Counter".into()];
    let mut deployment = configuration::deployment(options.clone());
    deployment.services = vec![("TARGET".into(), SERVICE.into(), None)];
    application.validate_deployment(&deployment)?;
    let definition = application.resolve_raft_class("Counter")?;
    let mut fixture = Fixture::with_definition_policies(
        rooted,
        vec![(definition, minimum)],
        application,
        Arc::new(catalog_fault::Store::default()),
    )
    .await?;
    fixture.configuration = Some(options);
    fixture.services = deployment.services;
    fixture.max_input_bytes = 64 * 1024;
    fixture.sql_workers = 1;
    fixture.effects = Some(RaftEffectOptions {
        callback_timeout_ms: 5000,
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

fn options(sequence: u64, minimum: Durability) -> Result<CommandOptions> {
    Ok(CommandOptions {
        durability: minimum,
        ..CommandOptions::new(
            CommandId::new(ClientId::new([216; 16])?, sequence)?,
            u64::try_from(cellar::asyncrt::wall_ms())? + 60_000,
        )
    })
}

async fn call(
    cluster: &ManagedCluster,
    history: &CellHistory,
    options: CommandOptions,
    operation: &str,
) -> Result<CommandReceipt> {
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    let cell = cluster.hosts[leader].cell(history.clone())?;
    cell.command(
        &cell.contract("Run")?,
        serde_json::to_vec(operation)?,
        options,
    )
    .await
    .with_context(|| format!("container session {operation}"))
}

pub(super) async fn transfer_leadership(cluster: &ManagedCluster) -> Result<()> {
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    let group = RaftCellsOperator::new(&cluster.hosts[leader]).group(cluster.history)?;
    let status = group.replication_status(TIMEOUT).await?;
    let next = (leader + 1) % cluster.hosts.len();
    let transfer = LeadershipTransfer {
        target: MemberId::new(next as u64 + 1)?,
        expected_term: status.term,
        expected_revision: status.membership_revision,
    };
    cellar::asyncrt::timeout(TIMEOUT, async {
        // The leader refuses before it hands over while the target still lacks
        // the last entry, which the other two voters can commit without it.
        while let Err(error) = group.transfer_leadership(transfer, TIMEOUT).await {
            ensure!(error == RuntimeError::NotReady, error);
            cellar::asyncrt::sleep(std::time::Duration::from_millis(10)).await;
        }
        while managed_fixture::leader(&cluster.hosts, cluster.history).await? != next {
            cellar::asyncrt::sleep(std::time::Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

async fn exercise(
    cluster: &ManagedCluster,
    minimum: Durability,
    track: &Track,
    docker: Option<&DockerProfile>,
) -> Result<()> {
    let history = CellHistory {
        cluster: cluster.history.cluster,
        namespace: cluster.history.namespace,
        cell: CellId::new("Counter:sessions")?,
        incarnation: IncarnationId::new([218; 16])?,
    };
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    cluster.hosts[leader]
        .cell(history.clone())?
        .enroll(
            CellEnrollmentRequest {
                creation: ProposalId::new([219; 16])?,
                durability: minimum,
            },
            TIMEOUT,
        )
        .await?;
    let mut sequence = 0;
    let mut next = || {
        sequence += 1;
        options(sequence, minimum)
    };
    if let Some(docker) = docker {
        call(cluster, &history, next()?, "Start").await?;
        ensure!(docker.resources().await? == 1, "Docker resource missing");
    }
    for moved in [false, true] {
        if moved {
            // The successor refuses through its own activation and claim.
            transfer_leadership(cluster).await?;
        }
        let prepared = track.prepared();
        let mutations = track.mutations();
        let invocations = track.invocations.load(Ordering::Acquire);
        let request = next()?;
        let receipt = call(cluster, &history, request.clone(), "Refuse").await?;
        ensure!(
            receipt.durability >= minimum,
            "refusal receipt lacks its minimum"
        );
        ensure!(
            track.prepared() == prepared,
            "a refused session reached adapter preparation: {:?}",
            track.prepared()
        );
        ensure!(
            track.mutations() == mutations,
            "a refused session submitted a provider mutation"
        );
        // A same-ID retry returns the original receipt without the handler.
        let retried = call(cluster, &history, request, "Refuse").await?;
        ensure!(
            retried.id == receipt.id
                && retried.result == receipt.result
                && retried.version == receipt.version,
            "same-ID retry changed the refusal receipt"
        );
        ensure!(
            track.invocations.load(Ordering::Acquire) == invocations + 1,
            "same-ID retry ran the handler again"
        );
    }
    let prepared = track.prepared();
    let executed = track.submitted(|kind| kind == ExecutionOperationKind::Execute);
    call(cluster, &history, next()?, "Bounded").await?;
    let bounded = if docker.is_some() {
        "exec_output"
    } else {
        "read_file"
    };
    ensure!(
        track.prepared().get(bounded).copied().unwrap_or(0)
            == prepared.get(bounded).copied().unwrap_or(0) + 1,
        "bounded {bounded} did not reach the adapter exactly once"
    );
    if docker.is_some() {
        ensure!(
            track.submitted(|kind| kind == ExecutionOperationKind::Execute) == executed + 1,
            "bounded exec_output did not reach the physical backend exactly once"
        );
    }
    call(cluster, &history, next()?, "Check").await?;
    if let Some(docker) = docker {
        call(cluster, &history, next()?, "Destroy").await?;
        ensure!(docker.resources().await? == 0, "Docker resource survived");
    }
    Ok(())
}

async fn run(docker: bool, rooted: bool, minimum: Durability) -> Result<()> {
    let track = Arc::new(Track::default());
    let provider = if docker {
        Some(DockerProfile::create(track.clone()).await?)
    } else {
        None
    };
    let inner = match provider.as_ref().map(DockerProfile::adapter).transpose() {
        Ok(inner) => inner,
        Err(error) => {
            if let Some(provider) = provider {
                provider.shutdown().await?;
            }
            return Err(error);
        }
    };
    let adapter = Arc::new(Counted {
        inner,
        track: track.clone(),
    });
    let mut cluster = match start(rooted, minimum, adapter, track.clone(), docker).await {
        Ok(cluster) => cluster,
        Err(error) => {
            if let Some(provider) = provider {
                provider.shutdown().await?;
            }
            return Err(error.context("container session startup"));
        }
    };
    let execution = cluster.fixtures[0].domain.clone();
    let result = execution
        .run(exercise(&cluster, minimum, &track, provider.as_ref()))
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    let closed =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    execution.shutdown().await;
    let stopped = match provider {
        Some(provider) => provider.shutdown().await,
        None => Ok(()),
    };
    result.and(closed).and(stopped)
}

/// Both image modes and both durability minima, through normal SDK calls.
pub(super) async fn qualify(docker: bool) -> Result<()> {
    let mut failures = Vec::new();
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            match Box::pin(run(docker, rooted, minimum)).await {
                Ok(()) => eprintln!(
                    "CG17_CONTAINER_SESSION_REFUSAL_PASS extents={rooted} minimum={minimum:?} docker={docker}"
                ),
                Err(error) => {
                    failures.push(format!("extents={rooted} minimum={minimum:?}: {error:#}"))
                }
            }
        }
    }
    ensure!(
        failures.is_empty(),
        "container session refusal failed: {}",
        failures.join("; ")
    );
    Ok(())
}
