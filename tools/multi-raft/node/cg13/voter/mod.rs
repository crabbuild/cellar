// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! One voter slot hosting every group whose roster names it, behind an
//! authenticated `/control` endpoint. Generation 0 hosts source groups;
//! generation 1 hosts the replacements of every published recovery request.

use super::*;
use axum::{
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode},
    response::IntoResponse,
    routing::{get, post},
    Json, Router,
};
use cellar::peer_auth::PeerAuth;
use cellar_logic::consensus::ReplicaIdentity;
use raft::Storage as _;
use serde::Deserialize;
use std::sync::{atomic::Ordering, Mutex, RwLock};
use tokio::net::TcpListener;

mod split;

const PEER_PORT: u16 = 7100;
/// Longest command retry window the voters accept.
const RETRY_WINDOW_MS: u64 = 2 * 60 * 60 * 1000;
const CONTROL_PORT: u16 = 8080;

#[derive(Clone)]
struct Hosted {
    history: GroupHistory,
    /// The group's range and epoch. A split child carries it before any birth
    /// is materialized.
    route: BirthRoute,
    /// Materialized once selected; a split child gains it after publication.
    birth: Option<CellGroupBirth>,
    /// Recovery request index for a replacement; `None` for a source group.
    recovery: Option<usize>,
    images: CellGroupApplyImages,
}

struct Voter {
    domain: Arc<ExecutionDomain>,
    config: Arc<Config>,
    generation: usize,
    data: PathBuf,
    app: service::Application,
    directory: RangeDirectory,
    log: ReplicaLog,
    runtime: CellGroupRuntime,
    sql: CellGroupSqlPool,
    controller: CellGroupController,
    s3: CellGroupDispatcher,
    plain: CellGroupDispatcher,
    /// Short lock scopes only; never held across an await.
    groups: RwLock<Vec<Hosted>>,
    /// This voter's installed split partition, kept until its children attach.
    transfer: Mutex<Option<split::Transfer>>,
}

#[derive(Deserialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
enum Action {
    /// Per hosted group: leadership, applied, archived and reclaimed indexes.
    Status,
    /// Register the archive owner of every hosted group on this voter.
    Archive,
    /// The local archive journal head of one hosted group, once idle.
    Hold {
        group: String,
    },
    /// Activate and complete one hosted replacement on its leader.
    Activate {
        recovery: usize,
    },
    Enroll {
        cell: String,
    },
    Command {
        cell: String,
        client: String,
        sequence: u64,
        retry_until_ms: u64,
    },
    Query {
        cell: String,
        token: Option<String>,
        #[serde(default)]
        stale: bool,
    },
    /// Seal the split's parent on its leader.
    Seal {
        transition: String,
    },
    /// Verify the sealed parent and install this voter's children.
    Install {
        transition: String,
    },
    /// Start this voter's pending children once an install quorum exists.
    AttachChildren {
        transition: String,
    },
    /// Ask this voter to lead `group`.
    Campaign {
        group: String,
    },
    /// Record both children's committed barriers on the leader of both.
    ChildQuorums {
        transition: String,
    },
    /// Activate both published children on the leader of both.
    ActivateChildren {
        transition: String,
    },
    /// Retire the parent, verify child archives, settle and release its holds.
    RetireParent {
        transition: String,
    },
}

pub(super) async fn run(
    domain: Arc<ExecutionDomain>,
    config: Arc<Config>,
    step: &Step,
    data: &std::path::Path,
) -> Result<()> {
    let app = service::application(false)?;
    let schema = app.class.schema_digest();
    let directory = config.directory(schema).await?;
    let mode = if step.retained {
        LogOpenMode::Resume
    } else {
        LogOpenMode::Create
    };
    let log = ReplicaLog::open(
        config.log_options(step, data, mode)?,
        Arc::new(DirectFileSystem),
    )
    .await?;
    let authority = Arc::new(CellGroupPermanentFenceAuthority::new(config.fence_public)?);
    // Bootstrap every group this slot hosts before the runtime starts.
    let mut permits = vec![];
    if step.generation == 0 {
        for index in 0..config.groups() {
            if !config.slots(index).contains(&step.slot) {
                continue;
            }
            let request = directory.prepare_group_birth(config.spec(index)?)?;
            let birth = directory.materialize_group_birth(&request).await?;
            let permit = directory.bootstrap_group_member(&birth, &log).await?;
            permits.push((birth, None, permit));
        }
    } else {
        for (number, bytes) in config.recoveries.iter().enumerate() {
            let request = directory.decode_group_recovery(bytes)?;
            let route = request.replacement().route().clone();
            if !hosts(&config, &route, step.slot)? {
                continue;
            }
            let permit = directory
                .bootstrap_recovered_group_member(&request, &log, authority.clone())
                .await?;
            let birth = directory.materialize_selected_group(&route).await?;
            permits.push((birth, Some(number), permit));
        }
    }
    ensure!(!permits.is_empty(), "this slot hosts no group");
    let (runtime, events) = CellGroupRuntime::start(
        log.clone(),
        RaftRuntimeOptions {
            tick_interval_ms: Some(100),
            election_seed: Some([17 + step.slot as u8; 32]),
            ..Default::default()
        },
    )
    .await?;
    let mut appliers = vec![];
    let mut groups = vec![];
    for (birth, recovery, permit) in permits {
        let group = permit.group().clone();
        let base = data
            .join("state")
            .join(history_text(&birth.route().history));
        let rooted = config.rooted;
        let retained = step.retained;
        let (applier, root, images) = domain
            .blocking(move || -> Result<_> {
                let physical = physical::Physical::open(&base, rooted)?;
                let images = physical.images.clone();
                let (applier, root) = if retained {
                    physical.recover(group)?
                } else {
                    physical.initial(group)?
                };
                Ok((applier, root, images))
            })?
            .await??;
        runtime.attach(permit, root).await?;
        appliers.push(applier);
        groups.push(Hosted {
            history: birth.route().history,
            route: birth.route().clone(),
            birth: Some(birth),
            recovery,
            images,
        });
    }
    let slot = step.slot as u16;
    let bind: std::net::Ipv4Addr = config.peers[step.generation][step.slot].host.parse()?;
    let transport = RaftTransport::start_shared(
        runtime.clone(),
        Arc::new(PeerAuth::new([17; 32], format!("node-{}", slot + 1))?),
        tls()?,
        TcpListener::bind((bind, PEER_PORT + slot * 3)).await?,
        TcpListener::bind((bind, PEER_PORT + 1 + slot * 3)).await?,
        TcpListener::bind((bind, PEER_PORT + 2 + slot * 3)).await?,
        Default::default(),
    )
    .await?;
    transport.enable_group_checkpoints(physical::checkpoint_pool()?)?;
    for hosted in &groups {
        transport.install_physical_group(route(&config, step.generation, hosted, schema)?)?;
    }
    let sql = CellGroupSqlPool::start(
        &log,
        CellSqlLimits {
            workers: 2,
            queue_per_worker: 16,
            max_pending_cells: 64,
            group_pending_cells: 64,
            node_bytes: 256 * 1024 * 1024,
            group_bytes: 96 * 1024 * 1024,
        },
    )?;
    let controller = CellGroupController::start(
        runtime.clone(),
        events,
        transport,
        sql.clone(),
        appliers,
        CellGroupControllerLimits {
            max_groups: 8,
            max_parallel_apply: 2,
            retry_interval_ms: 5,
            max_commands: 32,
            max_command_bytes: 64 * 1024,
            max_callbacks: 8,
            checkpoints: Some(CellGroupCheckpointPolicy {
                interval_entries: config.checkpoint_entries,
                max_parallel: 1,
            }),
        },
    )
    .await?;
    let dispatcher = || {
        CellGroupDispatcher::new(
            &domain,
            directory.clone(),
            app.class.clone(),
            keys()?,
            CellDispatchLimits {
                max_cached_routes: 16,
                route_cache_bytes: 1024 * 1024,
                max_invocations: 64,
                retained_bytes: 8 * 1024 * 1024,
                max_input_bytes: 1024,
            },
        )
        .map_err(anyhow::Error::from)
    };
    let s3 = dispatcher()?.with_s3(&controller)?;
    let plain = dispatcher()?;
    let voter = Arc::new(Voter {
        domain: domain.clone(),
        config,
        generation: step.generation,
        data: data.into(),
        app,
        directory,
        log,
        runtime,
        sql,
        controller,
        s3,
        plain,
        groups: RwLock::new(groups),
        transfer: Mutex::new(None),
    });
    let router = Router::new()
        .route("/health", get(|| async { Json(json!({"live":true})) }))
        .route("/control", post(control))
        .layer(DefaultBodyLimit::max(64 * 1024))
        .with_state(voter.clone());
    let listener = TcpListener::bind(("0.0.0.0", CONTROL_PORT + slot)).await?;
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            if let Ok(mut signal) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            {
                signal.recv().await;
            }
        })
        .await?;
    voter.controller.close().await?;
    voter.log.close().await?;
    Ok(())
}

/// Whether `slot` is one of a replacement's voters in the new generation.
fn hosts(config: &Config, route: &BirthRoute, slot: usize) -> Result<bool> {
    Ok(index_of(config, &route.history)
        .map(|index| config.slots(index).contains(&slot))
        .unwrap_or(false))
}

/// The layout index of a source or replacement history.
fn index_of(config: &Config, history: &GroupHistory) -> Option<usize> {
    config.indexes().find(|&index| {
        source_history(index).ok().as_ref() == Some(history)
            || restored_history(index).ok().as_ref() == Some(history)
    })
}

fn route(
    config: &Config,
    generation: usize,
    hosted: &Hosted,
    schema: [u8; 32],
) -> Result<cellar::application::consensus::verification::GroupRoute<GroupHistory>> {
    let index = index_of(config, &hosted.history).context("unplanned hosted group")?;
    Ok(cellar::application::consensus::verification::GroupRoute {
        scope: hosted.history,
        schema_digest: schema,
        revision: 1,
        peers: config
            .slots(index)
            .iter()
            .map(|&slot| -> Result<_> {
                let peer = &config.peers[generation][slot];
                let (node, disk, process) = config.replica(generation, slot)?;
                let port = PEER_PORT + slot as u16 * 3;
                Ok(RaftPeer {
                    replica: ReplicaIdentity {
                        scope: hosted.history,
                        node,
                        member: member(generation, index, slot)?,
                        disk,
                        process,
                    },
                    label: format!("node-{}", slot + 1),
                    server_name: "localhost".into(),
                    control_address: format!("{}:{}", peer.host, port).parse()?,
                    data_address: format!("{}:{}", peer.host, port + 1).parse()?,
                    query_address: format!("{}:{}", peer.host, port + 2).parse()?,
                })
            })
            .collect::<Result<_>>()?,
    })
}

async fn control(
    State(voter): State<Arc<Voter>>,
    headers: HeaderMap,
    Json(action): Json<Action>,
) -> impl IntoResponse {
    if headers.get("authorization").and_then(|v| v.to_str().ok())
        != Some(format!("Bearer {}", voter.config.token).as_str())
    {
        return (
            StatusCode::UNAUTHORIZED,
            Json(json!({"error":"unauthorized"})),
        );
    }
    match voter.domain.run(voter.call(action)).await {
        Ok(Ok(value)) => (StatusCode::OK, Json(value)),
        Ok(Err(error)) => {
            // A definite command error did not commit; an ambiguous one may have.
            let ambiguous = error
                .downcast_ref::<CellCommandError>()
                .map(|error| error.ambiguous);
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"error":format!("{error:#}"), "ambiguous": ambiguous})),
            )
        }
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({"error":"domain closed"})),
        ),
    }
}

impl Voter {
    fn groups(&self) -> Result<Vec<Hosted>> {
        Ok(self
            .groups
            .read()
            .map_err(|_| anyhow::anyhow!("hosted groups poisoned"))?
            .clone())
    }

    /// The hosted group that routes `cell`. A published child's range lies
    /// inside its retired parent's, so the newest epoch wins.
    fn hosted(&self, cell: &str) -> Result<Hosted> {
        let key = cell_routing_key(namespace_id()?, &CellId::new(cell)?);
        self.groups()?
            .into_iter()
            .filter(|hosted| hosted.route.range.contains(&key))
            .max_by_key(|hosted| hosted.route.epoch.get())
            .context("cell is not routed to a group this voter hosts")
    }

    /// The cell's current history: replacements carry their group's incarnation.
    fn cell(&self, name: &str) -> Result<CellHistory> {
        let hosted = self.hosted(name)?;
        if hosted.recovery.is_some() {
            cell(name, hosted.history.incarnation)
        } else {
            source_cell(name)
        }
    }

    fn options(&self, name: &str) -> Result<CellSqlOptions> {
        let hosted = self.hosted(name)?;
        let directory = self
            .data
            .join("sql")
            .join(hex::encode(CellId::new(name)?.as_str().as_bytes()));
        // Every cell keeps the restored-cell receipt bound, and commands may
        // stay retryable for two hours, so each acknowledged load write's
        // receipt remains replayable after the restore rounds.
        physical::sql_options_with_retry_window(
            hosted.images.clone(),
            directory,
            self.app.class.schema_digest(),
            false,
            Some(RETRY_WINDOW_MS),
        )
    }

    fn group(&self, text: &str) -> Result<Hosted> {
        self.groups()?
            .into_iter()
            .find(|hosted| history_text(&hosted.history) == text)
            .context("group is not hosted here")
    }

    async fn call(&self, action: Action) -> Result<Value> {
        match action {
            Action::Status => self.status().await,
            Action::Archive => self.archive().await,
            Action::Hold { group } => self.hold(&group).await,
            Action::Activate { recovery } => self.activate(recovery).await,
            Action::Seal { transition } => self.seal(&transition).await,
            Action::Install { transition } => self.install(&transition).await,
            Action::AttachChildren { transition } => self.attach_children(&transition).await,
            Action::Campaign { group } => {
                self.runtime.campaign(self.group(&group)?.history).await?;
                Ok(json!({"campaigned": true}))
            }
            Action::ChildQuorums { transition } => self.child_quorums(&transition).await,
            Action::ActivateChildren { transition } => self.activate_children(&transition).await,
            Action::RetireParent { transition } => self.retire_parent(&transition).await,
            Action::Enroll { cell } => {
                let invocation = self
                    .s3
                    .enroll(
                        self.cell(&cell)?,
                        CellEnrollmentRequest {
                            creation: ProposalId::new(digest16(b"enroll", cell.as_bytes()))?,
                            durability: Durability::S3,
                        },
                        bounds(),
                        None,
                    )
                    .await?;
                let result = self
                    .controller
                    .enroll(invocation, self.options(&cell)?)?
                    .response()
                    .await?;
                ensure!(
                    result.durability() == Durability::S3,
                    "enrollment lacks S3 proof"
                );
                Ok(json!({"enrolled":true,"value":0}))
            }
            Action::Command {
                cell,
                client,
                sequence,
                retry_until_ms,
            } => {
                let client: [u8; 16] = hex::decode(&client)?
                    .try_into()
                    .map_err(|_| anyhow::anyhow!("client identity length"))?;
                let invocation = self
                    .s3
                    .command(
                        self.cell(&cell)?,
                        CellCommandRequest {
                            id: CommandId::new(ClientId::new(client)?, sequence)?,
                            contract: self.app.class.contract("Add").context("Add")?,
                            input: vec![1],
                            durability: Durability::S3,
                            retry_until_ms,
                        },
                        bounds(),
                        None,
                    )
                    .await?;
                // The local controller executes the command in the hosted group
                // that routes the cell. That group acknowledges it, including a
                // restored receipt whose original commit witness names its source.
                let served = self.hosted(&cell)?.history;
                let result = self
                    .controller
                    .command(invocation, self.options(&cell)?)?
                    .response()
                    .await?;
                let local = result
                    .local_receipt()
                    .context("command oracle requires a local receipt")?;
                let output: Value = serde_json::from_slice(result.result())?;
                Ok(json!({
                    "value": output["value"],
                    "version": local.version.sequence.get(),
                    "durability": if result.durability() == Durability::S3 { "s3" } else { "quorum" },
                    "minimum_s3": local.receipt.minimum_durability() == Durability::S3,
                    "history": history_text(&served),
                    "witness": history_text(&result.observation().witness.group),
                    "token": result.token().as_str(),
                }))
            }
            Action::Query { cell, token, stale } => {
                ensure!(
                    !stale || token.is_none(),
                    "stale inspection cannot carry an AtLeast token"
                );
                let consistency = match token {
                    Some(token) => {
                        CellQueryConsistency::AtLeast(CellVersionToken::from_encoded(&token)?)
                    }
                    None if stale => CellQueryConsistency::Stale,
                    None => CellQueryConsistency::Linearizable,
                };
                let mut invocation = self.plain.query(
                    self.cell(&cell)?,
                    CellQueryRequest {
                        invocation: ProposalId::new(rand::random::<[u8; 16]>())?,
                        contract: self.app.class.contract("Value").context("Value")?,
                        input: vec![],
                        consistency,
                    },
                    bounds(),
                    None,
                )?;
                invocation.begin().await?;
                let response = invocation
                    .execute(&self.runtime, &self.sql, self.options(&cell)?)
                    .await?;
                Ok(json!({
                    "value": serde_json::from_slice::<Value>(response.result())?,
                    "version": response.observation().version.sequence.get(),
                    "history": history_text(&response.replica().scope),
                    "token": response.token().as_str(),
                }))
            }
        }
    }

    async fn status(&self) -> Result<Value> {
        let mut groups = vec![];
        for hosted in self.groups()? {
            let status = self.runtime.status(hosted.history).await?;
            let log = self.log.cell_group(&hosted.history)?;
            // Local observation only: entries at or below it are no longer
            // retained here. It grants no authority and proves no coverage.
            let reclaimed = log.first_index()?.saturating_sub(1);
            let archive = self.controller.archive_status(hosted.history)?;
            let archived = archive
                .as_ref()
                .and_then(|status| status.published.as_ref())
                .map(|manifest| manifest.position().index.get());
            groups.push(json!({
                "history": history_text(&hosted.history),
                "leader": status.leader,
                "ready": status.ready,
                "term": status.term.get(),
                "applied": status.applied.index.get(),
                "committed": status.committed.get(),
                "reclaimed": reclaimed,
                "archived": archived,
                "archive_error": archive.as_ref().and_then(|status| status.error.as_ref()).map(|error| format!("{error:?}")),
                "recovery": hosted.recovery,
            }));
        }
        let performance = self.log.performance_snapshot();
        let metric = |name: &str| {
            performance
                .counters
                .iter()
                .find(|row| row.name == name)
                .map(|row| row.value)
                .with_context(|| format!("missing performance counter {name}"))
        };
        Ok(json!({
            "generation": self.generation,
            "groups": groups,
            "callbacks": self.app.commands.load(Ordering::Acquire) + self.app.initialized.load(Ordering::Acquire),
            "recovery_peer_received_bytes": metric("recovery_peer_received_bytes")?,
            "snapshot_seed_encoded_bytes": metric("snapshot_seed_encoded_bytes")?,
        }))
    }

    async fn archive(&self) -> Result<Value> {
        for hosted in self.groups()? {
            if self.controller.archive_status(hosted.history)?.is_some() {
                continue;
            }
            // A split child's birth is selected only once its split publishes.
            let birth = match hosted.birth {
                Some(birth) => birth,
                None => {
                    let birth = self
                        .directory
                        .materialize_selected_history(hosted.history)
                        .await?;
                    let mut groups = self
                        .groups
                        .write()
                        .map_err(|_| anyhow::anyhow!("hosted groups poisoned"))?;
                    if let Some(row) = groups.iter_mut().find(|row| row.history == hosted.history) {
                        row.birth = Some(birth.clone());
                    }
                    birth
                }
            };
            let base = self
                .data
                .join("archive-verifier")
                .join(history_text(&hosted.history));
            let rooted = self.config.rooted;
            let route = birth.route().clone();
            let store = self
                .domain
                .blocking(move || physical::Physical::open(&base, rooted)?.archive(route))?
                .await??;
            self.controller
                .archive(CellGroupArchiveRegistration {
                    publisher: CellGroupArchivePublisher::LocalReplica,
                    directory: self.directory.clone(),
                    birth,
                    io: CellGroupArchivePool::new(Default::default())?,
                    owners: CellGroupArchiveUploadPool::new(Default::default())?,
                    tails: CellGroupArchiveTailPool::new(Default::default())?,
                    checkpoints: physical::checkpoint_pool()?,
                    store,
                    scratch: physical::scratch(8)?,
                    scratch_directory: self.data.clone(),
                })?
                .response()
                .await?;
        }
        Ok(json!({"registered":true}))
    }

    /// The idle local archive journal head, which a recovery plan selects.
    async fn hold(&self, group: &str) -> Result<Value> {
        ensure!(self.generation == 0, "source holds only");
        let history = self.group(group)?.history;
        let (head, hold, applied) = self.local_hold(history).await?;
        Ok(
            json!({"hold": head, "archived": hold.marker().position().index.get(), "applied": applied.get()}),
        )
    }

    /// A hosted group's idle journal head, covering its applied cut.
    async fn local_hold(
        &self,
        history: GroupHistory,
    ) -> Result<(Value, CellGroupArchiveHold, LogIndex)> {
        let path = journal(&self.data, &history).join("state");
        let applied = self.runtime.status(history).await?.applied.index;
        let head = self
            .domain
            .blocking(move || -> Result<Value> {
                let value: Value = serde_json::from_slice(&std::fs::read(path)?)?;
                ensure!(
                    value["record"]["pending"] == "None" && value["record"]["retire"].is_null(),
                    "archive journal still advancing"
                );
                Ok(value["record"]["head"].clone())
            })?
            .await??;
        let hold: CellGroupArchiveHold = serde_json::from_value(head.clone())?;
        ensure!(
            hold.marker().position().index >= applied,
            "archive behind the applied cut"
        );
        Ok((head, hold, applied))
    }

    async fn activate(&self, number: usize) -> Result<Value> {
        ensure!(self.generation == 1, "replacement activation only");
        let bytes = self
            .config
            .recoveries
            .get(number)
            .context("unknown recovery request")?;
        let request = self.directory.decode_group_recovery(bytes)?;
        let authority = CellGroupPermanentFenceAuthority::new(self.config.fence_public)?;
        let permit = self
            .directory
            .prepare_group_recovery_activation(&request, &self.log, &authority)
            .await?;
        match self.runtime.activate_recovery(permit).await? {
            CellGroupRecoveryActivation::Accepted(position) => {
                Ok(json!({"activated":false,"accepted":position.position.index.get()}))
            }
            CellGroupRecoveryActivation::Applied(ack) => {
                self.directory
                    .complete_group_recovery(&request, &ack, &authority)
                    .await?;
                Ok(json!({"activated":true}))
            }
        }
    }
}

fn digest16(domain: &[u8], value: &[u8]) -> [u8; 16] {
    use sha2::Digest;
    let mut hash = sha2::Sha256::new();
    hash.update(domain);
    hash.update(value);
    let mut bytes = [0; 16];
    bytes.copy_from_slice(&hash.finalize()[..16]);
    bytes
}

fn tls() -> Result<RaftTls> {
    Ok(RaftTls::new(
        vec![
            include_bytes!("../../../../../crates/cellar/transport/tcp/fixtures/ca.der")
                .to_vec()
                .into(),
        ],
        vec![
            include_bytes!("../../../../../crates/cellar/transport/tcp/fixtures/server.der")
                .to_vec()
                .into(),
        ],
        rustls::pki_types::PrivatePkcs8KeyDer::from(
            include_bytes!("../../../../../crates/cellar/transport/tcp/fixtures/key.der").to_vec(),
        )
        .into(),
    )?)
}
