// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Production process startup, retained-history resume and refusal boundaries.
#![allow(clippy::disallowed_methods)]
#[path = "support/raft_daemon_archive.rs"]
mod archive;
#[path = "support/cell_group_archive_verifier.rs"]
mod archive_verifier;
#[path = "../../../examples/raft-counter/configuration.rs"]
#[allow(dead_code)]
mod configuration;
#[path = "../../../examples/raft-counter/counter.rs"]
#[allow(dead_code)]
mod counter;
#[path = "support/raft_daemon_diagnostics.rs"]
mod diagnostics;
#[path = "support/raft_daemon_docker.rs"]
mod docker;
#[path = "support/raft_daemon_managed.rs"]
mod managed;
#[path = "support/cell_group_disaster_public_node.rs"]
#[allow(dead_code)]
mod public_node;
#[path = "support/raft_daemon_recovery.rs"]
mod recovery;
#[path = "support/raft_retained_disk.rs"]
mod retained_disk;
use anyhow::{ensure, Context as _, Result};
use cellar::raft_hosting::{
    CatalogOptions, CellGroupBirthSpec, CellRange, InitialMember, LogOpenMode, NodeRaftConfig,
    NodeRaftListeners, RaftCellsConfig, RaftGroupAssignment, RaftGroupPlacement, RaftHostOptions,
    RaftNamespaceConfig, RaftNamespaceInitialization, RaftPeerNode, RaftRuntimeOptions, RaftTls,
    ReplicaLogOptions, RouteEpoch, RuntimeError, TransportOptions, VersionKeys, VersionSigningKey,
};
use cellar::sdk::{consensus::*, *};
use public_node::graph;
use serde_json::Value;
use std::{
    fs::File,
    path::{Path, PathBuf},
    process::{Child, Command, Stdio},
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

const SECRET: &str = "fixture-secret-raft-cli";

fn child(root: PathBuf, mode: String) -> Result<()> {
    if mode == "provision-primitives" {
        return managed::primitives::child(root, &mode);
    }
    if mode == "provision-cron" || mode.starts_with("cron-") {
        return managed::cron::child(root, &mode);
    }
    if mode == "provision-sql" {
        return Host::local(graph::graph("raft-cli", "", vec![]))
            .register("raft-cli", "test", || {
                let class = counter::definition()?;
                let api = counter::CounterApi::new(
                    SECRET.into(),
                    ClusterId::new([1; 16])?,
                    NamespaceId::new([2; 16])?,
                    &class,
                )?;
                counter::application(api, class)
            })?
            .run();
    }
    if mode.starts_with("cluster-") {
        return managed::child(root, &mode);
    }
    let class = counter::definition()?;
    let namespace = NamespaceId::new([2; 16])?;
    let api = counter::CounterApi::new(SECRET.into(), ClusterId::new([1; 16])?, namespace, &class)?;
    let serving = api.clone();
    let prepared_root = root.clone();
    let cluster = ClusterId::new([1; 16])?;
    let history = configuration::group(cluster, namespace)?;
    let local_member = MemberId::new(1)?;
    let bind_fail = mode == "bind-fail";
    let cancel_bind = mode == "cancel-bind";
    let verify_join = bind_fail || cancel_bind;
    let binding_root = root.clone();
    let verify_directory = root.join("disk/raft");
    let factories = AtomicUsize::new(0);
    let result = Host::local(graph::graph("raft-cli", "", vec![]))
        .register("raft-cli", "test", move || {
            // Exactly one application instance must serve HTTP and register Raft.
            ensure!(
                factories.fetch_add(1, Ordering::SeqCst) == 0,
                "Raft startup constructed a second application instance"
            );
            std::fs::write(root.join("factory-called"), b"1")?;
            counter::application(serving.clone(), counter::definition()?)
        })?
        .raft_cells_with_startup(
            if mode == "missing-app" {
                "absent"
            } else {
                "raft-cli"
            },
            move |node| async move {
                std::fs::write(
                    prepared_root.join("prepared"),
                    node.data_dir.as_os_str().as_encoded_bytes(),
                )?;
                if mode == "cancel-prepare" {
                    std::future::pending::<()>().await;
                }
                let control = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
                let data = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
                let query = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
                let id = NodeId::new([3; 16])?;
                let disk = DiskLineage::new([4; 16])?;
                let mut process = [0; 16];
                process[..4].copy_from_slice(&std::process::id().to_be_bytes());
                let process = ProcessGeneration::new(process)?;
                let peer = RaftPeerNode {
                    node: id,
                    disk,
                    process,
                    label: node.node,
                    server_name: "localhost".into(),
                    control_address: control.local_addr()?,
                    data_address: data.local_addr()?,
                    query_address: query.local_addr()?,
                };
                let mut peers = vec![peer];
                if mode == "missing-peer-auth" {
                    let mut remote = peers[0].clone();
                    remote.node = NodeId::new([42; 16])?;
                    remote.label = "unreachable-fixture-peer".into();
                    peers.push(remote);
                }
                let mut namespace = NamespaceConfig::new(
                    cluster,
                    namespace,
                    NamespaceMode::Raft,
                    if mode == "bad-schema" {
                        [99; 32]
                    } else {
                        class.schema_digest()
                    },
                );
                namespace.voters = VoterPolicy::SingleVoterDevelopment;
                let log_mode =
                    if mode == "create" || mode == "bad-schema" || bind_fail || cancel_bind {
                        LogOpenMode::Create
                    } else {
                        LogOpenMode::Resume
                    };
                let initialize = if log_mode == LogOpenMode::Create {
                    Some(RaftNamespaceInitialization {
                        operation: ProposalId::new([11; 16])?,
                        groups: vec![CellGroupBirthSpec {
                            history,
                            range: CellRange::all(),
                            epoch: RouteEpoch::new(1)?,
                            creation: ProposalId::new([12; 16])?,
                            voters: peers
                                .iter()
                                .enumerate()
                                .map(|(i, peer)| {
                                    Ok(InitialMember {
                                        node: peer.node,
                                        member: MemberId::new(i as u64 + 1)?,
                                    })
                                })
                                .collect::<Result<Vec<_>>>()?,
                            learners: vec![],
                        }],
                    })
                } else {
                    None
                };
                let mut shared = configuration::limits();
                shared.archive = None;
                let mut log =
                    ReplicaLogOptions::new(node.data_dir.join("raft"), id, disk, process, log_mode);
                log.max_groups = shared.controller.max_groups;
                Ok(NativeRaftCells {
                    config: RaftCellsConfig {
                        infrastructure: NodeRaftConfig {
                            log,
                            consensus: RaftRuntimeOptions {
                                tick_interval_ms: Some(25),
                                max_groups: shared.controller.max_groups,
                                ..Default::default()
                            },
                            transport: TransportOptions::default(),
                        },
                        catalog: CatalogOptions {
                            prefix: "raft-cli".into(),
                            ..Default::default()
                        },
                        namespaces: vec![RaftNamespaceConfig {
                            namespace,
                            class: "Counter".into(),
                            initialize,
                        }],
                        groups: vec![RaftGroupAssignment {
                            history,
                            placement: RaftGroupPlacement::Replica,
                        }],
                        peers,
                        query_origins: vec![],
                        command_origins: vec![],
                        host: RaftHostOptions {
                            max_groups: shared.controller.max_groups,
                            max_input_bytes: shared.dispatch.max_input_bytes,
                            ..Default::default()
                        },
                        shared,
                    },
                    listeners: NodeRaftListeners {
                        control,
                        data,
                        query,
                    },
                    tls: fixture_tls()?,
                    store: cellar::bucket::Bucket::open_dev(&prepared_root.join("catalog.sqlite"))?
                        .raft_store(),
                    versions: fixture_versions()?,
                })
            },
            move |service| async move {
                ready_counter(&service, history, local_member).await?;
                if cancel_bind {
                    std::fs::write(binding_root.join("binding"), b"entered")?;
                    std::future::pending::<()>().await;
                }
                if bind_fail {
                    anyhow::bail!("fixture binding failed");
                }
                *api.cells
                    .lock()
                    .map_err(|_| anyhow::anyhow!("binding poisoned"))? = Some(service);
                Ok(())
            },
        )?
        .run_until(std::future::pending());
    if verify_join {
        ensure!(
            result.is_err(),
            "failed or cancelled binding admitted a node"
        );
        // Stay in this process after the daemon returned. A surviving storage
        // worker/owner would still hold the engine lock and refuse this open.
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(async {
                let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
                let opened = domain
                    .run(async {
                        let log = cellar::raft_verification::ReplicaLog::open(
                            ReplicaLogOptions::new(
                                verify_directory,
                                NodeId::new([3; 16])?,
                                DiskLineage::new([4; 16])?,
                                ProcessGeneration::new([250; 16])?,
                                LogOpenMode::Resume,
                            ),
                            Arc::new(cellar_ltx::DirectFileSystem),
                        )
                        .await?;
                        log.close().await?;
                        Ok::<_, anyhow::Error>(())
                    })
                    .await?;
                domain.shutdown().await;
                opened
            })?;
        if bind_fail {
            cellar::note!("failed Raft binding physically joined before daemon returned");
        } else {
            cellar::note!("cancelled Raft binding physically joined before daemon returned");
        }
    }
    result
}

fn fixture_tls() -> Result<RaftTls> {
    Ok(RaftTls::new(
        vec![include_bytes!("../transport/tcp/fixtures/ca.der")
            .to_vec()
            .into()],
        vec![include_bytes!("../transport/tcp/fixtures/server.der")
            .to_vec()
            .into()],
        rustls::pki_types::PrivatePkcs8KeyDer::from(
            include_bytes!("../transport/tcp/fixtures/key.der").to_vec(),
        )
        .into(),
    )?)
}

fn fixture_versions() -> Result<VersionKeys> {
    Ok(VersionKeys::new(
        VersionSigningKey::new([29; 32], u64::MAX)?,
        vec![],
        Duration::from_secs(86400),
    )?)
}

async fn ready_counter(service: &RaftCells, history: GroupHistory, local: MemberId) -> Result<()> {
    let group = service.group(history)?;
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        let usage = service.resource_usage();
        ensure!(
            usage.host.controller.groups == 1,
            "daemon must host one shared group"
        );
        let remaining = deadline.saturating_duration_since(Instant::now());
        let status = group.status().await?;
        ensure!(
            !remaining.is_zero(),
            "replicated enrollment did not finish for member {local:?}: {status:?}, cells={:?}",
            usage.retained_manifest_cells
        );
        if usage.retained_manifest_cells == Some(2) {
            group.quorum_membership(remaining).await?;
            return Ok(());
        }
        if status.ready && status.leader == Some(local.get()) {
            for (index, name) in ["one", "two"].into_iter().enumerate() {
                let handle =
                    service.cell(counter::history(history.cluster, history.namespace, name)?)?;
                let request = CellEnrollmentRequest {
                    creation: ProposalId::new([31 + index as u8; 16])?,
                    durability: Durability::Quorum,
                };
                let remaining = deadline.saturating_duration_since(Instant::now());
                match handle.enroll(request, remaining).await {
                    Ok(_) => (),
                    Err(error)
                        if !error.ambiguous
                            && matches!(
                                error.cause.as_ref(),
                                CellDispatchError::Runtime(
                                    RuntimeError::NotLeader | RuntimeError::NotReady
                                )
                            ) =>
                    {
                        break
                    }
                    Err(error) => return Err(error.into()),
                }
            }
        }
        cellar::asyncrt::sleep(Duration::from_millis(20)).await;
    }
}

#[derive(Clone)]
struct ManagedIngress {
    native: String,
    internal: String,
    axum: String,
}

#[derive(Clone, Copy)]
enum Ingress {
    Native,
    Axum,
}

impl Ingress {
    const ALL: [Self; 2] = [Self::Native, Self::Axum];

    fn label(self) -> &'static str {
        match self {
            Self::Native => "native",
            Self::Axum => "axum",
        }
    }

    fn endpoint(self, address: &ManagedIngress) -> &str {
        match self {
            Self::Native => &address.native,
            Self::Axum => &address.axum,
        }
    }
}

struct Process {
    child: Child,
    voter: Option<docker::Voter>,
    primitive_boot: Option<String>,
    log: PathBuf,
    diagnostics: PathBuf,
}

impl Drop for Process {
    fn drop(&mut self) {
        if let Some(voter) = &self.voter {
            if voter.kill_if_running().is_err() {
                let _ = self.child.kill();
            }
        } else if self.child.try_wait().ok().flatten().is_none() {
            let _ = self.child.kill();
        }
        let _ = self.child.wait();
    }
}

impl Process {
    fn spawn(
        root: &Path,
        mode: &str,
        data_args: &[&std::ffi::OsStr],
        override_dir: bool,
    ) -> Result<Self> {
        let log = root.join(format!("{mode}-stdout.log"));
        let diagnostics = root.join(format!("{mode}-stderr.log"));
        // A new process generation keeps the configured physical node label.
        // The authenticated directory refreshes its new addresses and boot.
        let label = managed::retained_index(mode)
            .or_else(|| managed::cron::member(mode))
            .map_or_else(
                || format!("raft-cli-{mode}"),
                |index| format!("raft-cli-cluster-{index}"),
            );
        let mut cmd = Command::new(std::env::current_exe()?);
        cmd.env_clear()
            .env("CELLAR_RAFT_CLI_CHILD", mode)
            .env("CELLAR_RAFT_CLI_ROOT", root)
            .env("CELLAR_NODE", label)
            .env("CELLAR_TOKIO_THREADS", "3")
            .env("CELLAR_REBALANCE_INTERVAL_MS", "0")
            .env("CELLAR_PLACEMENT_WEIGHT", "1")
            .env("CELLAR_SHUTDOWN_TOTAL_MS", "6000")
            .env("CELLAR_SHUTDOWN_REPORT_JSON", "1")
            .env("RUST_LOG", "warn")
            .args([
                "--listen",
                "127.0.0.1:0",
                "--internal-listen",
                "127.0.0.1:0",
            ])
            .args(data_args);
        if mode.starts_with("cluster-") || mode.starts_with("cron-") {
            managed::configure_deployment(&mut cmd, root)?;
        }
        if mode.starts_with("cron-") {
            cmd.env(
                "CELLAR_RAFT_CRON_MINIMUM",
                std::env::var("CELLAR_RAFT_CRON_MINIMUM")?,
            );
        }
        let primitive_boot = if managed::primitives::enabled() {
            // PIDs belong to different namespaces in Docker. A fresh token
            // proves that a rendezvous marker belongs to this exact launch.
            let mut token = [0; 16];
            getrandom::fill(&mut token)
                .map_err(|error| anyhow::anyhow!("primitive launch identity: {error}"))?;
            let token = hex::encode(token);
            cmd.env(managed::primitives::ENABLED, "1").env(
                managed::primitives::MINIMUM,
                std::env::var(managed::primitives::MINIMUM)?,
            );
            cmd.env(managed::primitives::BOOT_TOKEN, &token);
            Some(token)
        } else {
            None
        };
        if let Some(cli) = std::env::var_os("CELLAR_RAFT_OPERATOR_CLI") {
            cmd.env("CELLAR_RAFT_OPERATOR_CLI", cli);
        }
        if override_dir {
            cmd.env("CELLAR_TEST_DATA_DIR", root.join("override"));
        }
        let stdout = File::create(&log)?;
        let stderr = File::create(&diagnostics)?;
        let (child, voter) = if mode.starts_with("cluster-") && docker::enabled() {
            let voter = docker::Voter::create(root, mode, &cmd)?;
            (voter.start(stdout, stderr)?, Some(voter))
        } else {
            (
                cmd.stdout(Stdio::from(stdout))
                    .stderr(Stdio::from(stderr))
                    .spawn()?,
                None,
            )
        };
        Ok(Self {
            child,
            voter,
            primitive_boot,
            log,
            diagnostics,
        })
    }

    fn pid(&self) -> Result<u64> {
        self.voter
            .as_ref()
            .map_or_else(|| Ok(u64::from(self.child.id())), docker::Voter::pid)
    }

    fn logs(&self) -> Result<String> {
        Ok(format!(
            "{}\n{}",
            std::fs::read_to_string(&self.log)?,
            std::fs::read_to_string(&self.diagnostics)?
        ))
    }

    async fn exited(&mut self, success: bool) -> Result<String> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            if let Some(status) = self.child.try_wait()? {
                let logs = self.logs()?;
                ensure!(
                    status.success() == success,
                    "unexpected exit {status}\n{logs}"
                );
                return Ok(logs);
            }
            ensure!(
                Instant::now() < deadline,
                "child did not exit\n{}",
                self.logs()?
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    async fn addresses(&mut self) -> Result<(String, String)> {
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let logs = self.logs()?;
            if let (Some(public), Some(internal)) = (
                listener_address(&logs, "cellar listening on "),
                listener_address(&logs, "cellar internal listening on "),
            ) {
                if let Some(voter) = &self.voter {
                    voter.running()?;
                }
                return Ok((public, internal));
            }
            ensure!(
                self.child.try_wait()?.is_none() && Instant::now() < deadline,
                "startup failed\n{logs}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    async fn managed_addresses(&mut self) -> Result<ManagedIngress> {
        let (native, internal) = self.addresses().await?;
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let logs = self.logs()?;
            if let Some(axum) = listener_address(&logs, "cellar axum listening on ") {
                return Ok(ManagedIngress {
                    native,
                    internal,
                    axum,
                });
            }
            ensure!(
                self.child.try_wait()?.is_none() && Instant::now() < deadline,
                "Axum startup failed\n{logs}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }
}

fn listener_address(logs: &str, prefix: &str) -> Option<String> {
    logs.lines().find_map(|line| {
        line.strip_prefix(prefix)
            .and_then(|value| value.split_whitespace().next())
            .map(|address| format!("http://{address}"))
    })
}

async fn qualify() -> Result<()> {
    for (name, args, override_dir, expected) in [
        ("missing-dir", vec![], false, "requires --data-dir"),
        (
            "relative-dir",
            vec!["--data-dir", "relative"],
            false,
            "absolute path",
        ),
        (
            "duplicate-dir",
            vec![
                "--data-dir",
                "/tmp/never-open-raft",
                "--data-dir",
                "/tmp/never-open-raft",
            ],
            false,
            "only once",
        ),
        (
            "override-dir",
            vec!["--data-dir", "/tmp/never-open-raft"],
            true,
            "refuses test/dev directory overrides",
        ),
    ] {
        let root = tempfile::tempdir()?;
        let args: Vec<_> = args.iter().map(std::ffi::OsStr::new).collect();
        let logs = Process::spawn(root.path(), name, &args, override_dir)?
            .exited(false)
            .await?;
        ensure!(
            logs.contains(expected) && !logs.contains("cellar listening on "),
            "wrong refusal for {name}\n{logs}"
        );
        ensure!(
            !root.path().join("prepared").exists(),
            "rejected CLI entered Raft preparation"
        );
    }
    for (mode, expected) in [
        ("missing-app", "absent from the active deployment"),
        ("bad-schema", "Raft registration: ContractMismatch"),
        (
            "missing-peer-auth",
            "requires a fleet bucket for shared peer authentication",
        ),
    ] {
        let root = tempfile::tempdir()?;
        let disk = root.path().join("disk");
        let logs = Process::spawn(
            root.path(),
            mode,
            &[std::ffi::OsStr::new("--data-dir"), disk.as_os_str()],
            false,
        )?
        .exited(false)
        .await?;
        ensure!(
            logs.contains(expected) && !logs.contains("cellar listening on "),
            "wrong refusal for {mode}\n{logs}"
        );
        ensure!(
            !disk.join("raft").exists(),
            "invalid registration opened the log"
        );
    }
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(7))
        .build()?;
    let root = tempfile::tempdir()?;
    let disk = root.path().join("disk");
    let args = [std::ffi::OsStr::new("--data-dir"), disk.as_os_str()];
    // Binding failure must join the engine so a fresh process can resume the
    // actual retained history. The callback cannot turn startup into admission.
    let logs = Process::spawn(root.path(), "bind-fail", &args, false)?
        .exited(false)
        .await?;
    ensure!(
        logs.contains("fixture binding failed")
            && logs.contains("physically joined before daemon returned")
            && !logs.contains("cellar listening on "),
        "{logs}"
    );
    for (mode, first_sequence, expected_one, expected_two) in [
        ("resume", 1, 3, 4),
        ("restart", 2, 6, 8),
        ("restart-after-refused-create", 3, 9, 12),
    ] {
        if mode == "restart-after-refused-create" {
            let refusal = Process::spawn(root.path(), "create", &args, false)?
                .exited(false)
                .await?;
            ensure!(
                !refusal.contains("cellar listening on "),
                "retained history admitted Create"
            );
        }
        let mut process = Process::spawn(root.path(), mode, &args, false)?;
        let (public, internal) = process.addresses().await?;
        for (index, name, delta, expected) in
            [(0, "one", 3, expected_one), (1, "two", 4, expected_two)]
        {
            let command = format!("{}:{first_sequence}", hex::encode([index + 50; 16]));
            let retry = (std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)?
                .as_millis()
                + 60_000)
                .to_string();
            // Retry only the same immutable request and preserve any ambiguity.
            let deadline = Instant::now() + Duration::from_secs(15);
            let receipt: Value = loop {
                let response = client
                    .post(format!("{public}/counters/{name}?delta={delta}"))
                    .bearer_auth(SECRET)
                    .header("x-command-id", &command)
                    .header("x-retry-until-ms", &retry)
                    .send()
                    .await?;
                let status = response.status();
                let body = response.text().await?;
                if status.is_success() {
                    break serde_json::from_str(&body)?;
                }
                ensure!(
                    status == 503 && Instant::now() < deadline,
                    "command failed {status}: {body}\n{}",
                    process.logs()?
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            ensure!(
                receipt["value"] == expected,
                "retained state lost: {receipt}"
            );
            let query: Value = client
                .get(format!("{public}/counters/{name}"))
                .bearer_auth(SECRET)
                .header("x-read-consistency", "linearizable")
                .send()
                .await?
                .error_for_status()?
                .json()
                .await?;
            ensure!(
                query["value"] == expected
                    && query["group"] == receipt["group"]
                    && query["incarnation"] == receipt["incarnation"],
                "wrong history: {query}"
            );
        }
        let reload = client.post(format!("{internal}/reload")).send().await?;
        ensure!(
            !reload.status().is_success(),
            "Raft definition was reloaded without rebinding"
        );
        client
            .post(format!("{internal}/shutdown"))
            .send()
            .await?
            .error_for_status()?;
        let logs = process.exited(true).await?;
        let report: Value = logs
            .lines()
            .find_map(|line| {
                serde_json::from_str::<Value>(line)
                    .ok()
                    .filter(|v| v["event"] == "daemon_node_stopped")
            })
            .context("joined CLI report absent")?;
        ensure!(
            report["raft"]["owners_closed"] == true
                && report["raft"]["startup_incomplete"] == false
                && report["raft"]["groups"] == 1
                && report["raft"]["retain_replica_disks"] == true,
            "wrong close proof: {report}"
        );
    }
    for (mode, marker) in [("cancel-prepare", "prepared"), ("cancel-bind", "binding")] {
        let root = tempfile::tempdir()?;
        let disk = root.path().join("disk");
        let mut process = Process::spawn(
            root.path(),
            mode,
            &[std::ffi::OsStr::new("--data-dir"), disk.as_os_str()],
            false,
        )?;
        let deadline = Instant::now() + Duration::from_secs(20);
        while !root.path().join(marker).exists() {
            ensure!(
                process.child.try_wait()?.is_none() && Instant::now() < deadline,
                "{mode} did not start\n{}",
                process.logs()?
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        ensure!(Command::new("/bin/kill")
            .args(["-TERM", &process.child.id().to_string()])
            .status()?
            .success());
        let logs = process.exited(false).await?;
        ensure!(
            logs.contains("startup interrupted by SIGTERM")
                && !logs.contains("cellar listening on "),
            "{logs}"
        );
        if mode == "cancel-bind" {
            ensure!(
                logs.contains("cancelled Raft binding physically joined before daemon returned"),
                "{logs}"
            );
        }
    }
    // Three separate production CLI processes use a shared catalog and peer
    // authentication key, one shared group with two independent cells and real TLS replication.
    let mut root = tempfile::tempdir()?;
    root.disable_cleanup(docker::enabled());
    // Initialize the local dev store before children race to open its schema.
    // The Linux RustFS campaign uses a separate S3 prefix for daemon leases.
    if std::env::var_os(managed::RUSTFS_ENDPOINT).is_none() {
        managed::open_deployment_store(root.path())?;
    }
    managed::initialize(root.path()).await?;
    let mut cluster = Vec::new();
    for i in 0u8..3 {
        let disk = docker::disk(root.path(), usize::from(i));
        let mut process = Process::spawn(
            root.path(),
            &format!("cluster-{i}"),
            &[std::ffi::OsStr::new("--data-dir"), disk.as_os_str()],
            false,
        )?;
        // Serialize the independent boot CAS operations by observing the
        // rooted engine. The operator checks each live standby over peer RPC.
        managed::wait_for_cold_boot(root.path(), i, &mut process).await?;
        if i < 2 {
            ensure!(
                !process.logs()?.contains("cellar listening on ")
                    && !process.logs()?.contains("cellar axum listening on "),
                "standby opened public ingress"
            );
        }
        cluster.push(process);
    }
    let mut addresses = Vec::new();
    for index in 0..cluster.len() {
        match cluster[index].managed_addresses().await {
            Ok(address) => addresses.push(address),
            Err(error) => {
                let logs = cluster
                    .iter()
                    .map(Process::logs)
                    .collect::<Result<Vec<_>>>()?;
                anyhow::bail!(
                    "three-daemon startup failed: {error:#}\n{}",
                    logs.join("\n--- peer ---\n")
                );
            }
        }
    }
    let ledger_backend = if std::env::var_os(managed::RUSTFS_ENDPOINT).is_some() {
        "rustfs_catalog_archives_and_node_leases"
    } else {
        "shared_dev_sqlite"
    };
    let mut ledger = recovery::Ledger::new(root.path(), ledger_backend)?;
    if std::env::var_os(managed::RUSTFS_ENDPOINT).is_some() {
        managed::verify_deployment_leases(root.path(), cluster.len()).await?;
        ledger.record(serde_json::json!({"phase":"rustfs_node_leases","voters":cluster.len()}))?;
    }
    let mut acknowledged = Vec::new();
    for (name, ingress) in [("one", Ingress::Native), ("two", Ingress::Axum)] {
        let command = format!("{}:1", hex::encode([90; 16]));
        let retry = (std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)?
            .as_millis()
            + 60_000)
            .to_string();
        let deadline = Instant::now() + Duration::from_secs(20);
        let (ingress_member, receipt) = loop {
            let mut committed = None;
            for (index, address) in addresses.iter().enumerate() {
                let public = ingress.endpoint(address);
                ledger.record(serde_json::json!({
                    "phase": "send", "cell": name, "command": command,
                    "retry_until": retry, "delta": 11, "member": index + 1,
                    "ingress": ingress.label(),
                }))?;
                let response = client
                    .post(format!("{public}/counters/{name}?delta=11"))
                    .bearer_auth(SECRET)
                    .header("x-command-id", &command)
                    .header("x-retry-until-ms", &retry)
                    .send()
                    .await?;
                let status = response.status();
                let body = response.text().await?;
                if status.is_success() {
                    committed = Some((index, serde_json::from_str::<Value>(&body)?));
                    break;
                }
                ensure!(status == 503, "unexpected command failure {status}: {body}");
            }
            if let Some(result) = committed {
                break result;
            }
            ensure!(
                Instant::now() < deadline,
                "three-voter CLI group did not elect"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        ensure!(receipt["value"] == 11, "wrong committed result: {receipt}");
        ledger.record(serde_json::json!({
            "phase": "acknowledged", "cell": name, "command": command,
            "retry_until": retry, "delta": 11, "receipt": receipt,
            "ingress": ingress.label(),
        }))?;
        for (index, address) in addresses
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != ingress_member)
        {
            for ingress in Ingress::ALL {
                let public = ingress.endpoint(address);
                let query: Value = client
                    .get(format!("{public}/counters/{name}"))
                    .bearer_auth(SECRET)
                    .header("x-read-consistency", "at-least")
                    .header(
                        "x-min-version",
                        receipt["version_token"]
                            .as_str()
                            .context("version token absent")?,
                    )
                    .send()
                    .await?
                    .error_for_status()?
                    .json()
                    .await?;
                ensure!(
                    query["value"] == 11
                        && query["served_by"] == index as u64 + 1
                        && query["group"] == receipt["group"],
                    "follower query failed: {query}"
                );
            }
        }
        acknowledged.push(recovery::Acknowledged {
            cell: name,
            ingress,
            ingress_member,
            command,
            retry_until: retry,
            receipt,
        });
    }
    ensure!(
        acknowledged[0].receipt["group"] == acknowledged[1].receipt["group"]
            && acknowledged[0].receipt["group_incarnation"]
                == acknowledged[1].receipt["group_incarnation"]
            && acknowledged[0].receipt["cell"] != acknowledged[1].receipt["cell"],
        "two independent cell histories must share the physical group"
    );
    managed::verify_park_wake(
        root.path(),
        &client,
        &addresses,
        &acknowledged[0].receipt,
        &mut ledger,
    )
    .await?;
    let archived = archive::verify(
        root.path(),
        &client,
        &addresses[acknowledged[0].ingress_member],
        &acknowledged[0].receipt,
        &mut ledger,
    )
    .await;
    if archived.is_err() {
        if let Err(error) = diagnostics::record_failure(
            &client,
            &addresses,
            &cluster,
            &mut ledger,
            "archive_failure_snapshot",
        )
        .await
        {
            eprintln!("archive failure observations unavailable: {error:#}");
        }
    }
    archived?;
    recovery::hard_kill_and_resume(
        root.path(),
        &client,
        &mut cluster,
        &mut addresses,
        &acknowledged,
        &mut ledger,
    )
    .await?;
    let maintained = managed::maintenance::qualify(
        root.path(),
        &client,
        &mut cluster,
        &mut addresses,
        &acknowledged[0],
        &mut ledger,
    )
    .await;
    if maintained.is_err() {
        if let Err(error) = diagnostics::record_failure(
            &client,
            &addresses,
            &cluster,
            &mut ledger,
            "maintenance_failure_snapshot",
        )
        .await
        {
            eprintln!("maintenance failure observations unavailable: {error:#}");
        }
    }
    maintained?;
    let mut members = [1, 2, 3];
    let repair = std::env::var_os(managed::repair::ENABLED).is_some();
    if repair {
        let (replacement, ingress) = Box::pin(managed::repair::qualify(
            root.path(),
            &client,
            &mut cluster,
            &addresses,
            &acknowledged[0].receipt,
            &mut ledger,
        ))
        .await?;
        cluster[0] = replacement;
        addresses[0] = ingress;
        members = managed::repair::REPAIRED;
    } else if std::env::var_os(managed::standby::ENABLED).is_some() {
        managed::standby::qualify(root.path(), &addresses[0], &mut ledger).await?;
    }
    let survivor = cluster.len() - 1;
    if !repair {
        recovery::verify_linearizable_before_loss(&client, &addresses[survivor], &mut ledger)
            .await?;
    }
    let receipt = &acknowledged[0].receipt;
    for (index, (process, address)) in cluster.iter_mut().zip(&addresses).enumerate() {
        if index == survivor {
            recovery::verify_quorum_loss(&client, address, index, &mut ledger).await?;
        }
        let drain_term = if repair && index == 0 {
            let (leader, term, _) =
                recovery::observe_members(&client, &addresses, &members, None, 1, receipt).await?;
            ensure!(leader == index, "replacement lost leadership before drain");
            Some(term)
        } else {
            None
        };
        client
            .post(format!("{}/shutdown", address.internal))
            .send()
            .await?
            .error_for_status()?;
        let logs = process.exited(true).await?;
        ensure!(
            logs.contains("\"owners_closed\":true"),
            "three-voter owner did not join\n{logs}"
        );
        if let Some(term) = drain_term {
            let report: Value = logs
                .lines()
                .filter_map(|line| serde_json::from_str::<Value>(line).ok())
                .find(|value| value["event"] == "daemon_node_stopped")
                .context("replacement drain report missing")?;
            let raft = &report["raft"];
            let handoff = &raft["handoff"];
            ensure!(
                report["mode"] == "handoff"
                    && raft["startup_incomplete"] == false
                    && raft["groups"] == 1
                    && raft["retain_replica_disks"] == true
                    && handoff["groups_examined"] == 1
                    && handoff["accepted"] == 1
                    && handoff["leadership_released"] == 1
                    && handoff["unavailable_groups"] == 0
                    && handoff["deadline_elapsed"] == false,
                "incomplete replacement drain: {report}"
            );
            let next_term = term.checked_add(1).context("Raft term overflow")?;
            let (successor, successor_term, voters) = recovery::observe_members(
                &client,
                &addresses,
                &members,
                Some(index),
                next_term,
                receipt,
            )
            .await?;
            ledger.record(serde_json::json!({
                "phase":"repair_drain_complete", "member":members[index], "term":term,
                "successor":members[successor], "successor_term":successor_term,
                "handoff":handoff, "voters":voters,
            }))?;
            recovery::verify_linearizable_before_loss(&client, &addresses[survivor], &mut ledger)
                .await?;
        }
        ledger.record(
            serde_json::json!({"phase":"voter_shutdown_joined", "member":members[index]}),
        )?;
    }
    cellar::note!("production Raft CLI qualification passed: directory and registration refusals, failed binding joins, two cells in one retained group, linearizable queries, process restart, semantic closure, startup cancellation, and three managed daemon processes with one shared group over TLS with native and Axum reads and writes");
    Ok(())
}

fn main() -> Result<()> {
    if let Ok(mode) = std::env::var("CELLAR_RAFT_CLI_CHILD") {
        return child(
            std::env::var_os("CELLAR_RAFT_CLI_ROOT")
                .context("child root missing")?
                .into(),
            mode,
        );
    }
    if std::env::var_os("CELLAR_RAFT_DAEMON_REPAIR_GATE").is_some() {
        tracing_subscriber::fmt()
            .with_env_filter("cellar_raft_repair=debug")
            .with_ansi(false)
            .try_init()
            .map_err(|error| anyhow::anyhow!("repair trace subscriber: {error}"))?;
    }
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(3)
        .enable_all()
        .build()?
        .block_on(async {
            if managed::primitives::enabled() {
                managed::primitives::qualify().await
            } else if std::env::var_os("CELLAR_RAFT_CRON_PROCESS_GATE").is_some() {
                managed::cron::qualify().await
            } else {
                qualify().await
            }
        })
}
