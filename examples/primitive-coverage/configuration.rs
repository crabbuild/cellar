// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The runner's deployment description: voter identities, endpoints, storage
//! and namespace policy. Secrets stay in private files the runner names here.
use anyhow::{ensure, Context as _, Result};
use cellule::bucket::{Bucket, StaticCredentials};
use cellule::raft::hosting::{
    CatalogOptions, CellGroupArchiveLimits, CellGroupArchiveTailLimits,
    CellGroupArchiveUploadLimits, CellGroupBirthSpec, CellGroupCheckpointLimits,
    CellGroupControllerLimits, CellGroupHostLimits, CellGroupNodeArchiveOptions,
    CellGroupNodeLimits, CellGroupPayloadLimits, CellGroupProvisionLimits, CellRange,
    CellSqlLimits, DirectoryLimits, FleetCatalog, InitialMember, LogOpenMode, ManifestLimits,
    RaftNamespaceRegistration, RaftPeerNode, RaftTls, RouteEpoch, VersionKeys, VersionSigningKey,
};
use cellule::sdk::{consensus::*, ExecutionDomain};
use serde::Deserialize;
use std::{
    net::{Ipv4Addr, SocketAddr},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

/// Path of this voter's configuration file.
pub const ENV: &str = "CELLULE_PRIMITIVE_COVERAGE";
pub const SCRIPT: &str = "primitive-coverage";
pub const VERSION: &str = "1";
/// The registered Raft class that serves the `sdk` path.
pub const PROBE: &str = "Probe";
pub const TIMEOUT: Duration = Duration::from_secs(5);
/// Bound for provisioning and first-group startup on loaded hosts.
pub const STARTUP: Duration = Duration::from_secs(60);
/// How long a managed voter waits for the operator's CLI to create the first
/// groups: every voter must start before capacity admission can observe it.
pub const PROVISIONING: Duration = Duration::from_secs(300);
/// The operator API's fleet name, as the CLI's `--fleet` names it.
pub const FLEET: &str = "primitive";
const CATALOG_PREFIX: &str = "raft/";
const COORDINATION_PREFIX: &str = "fleet/";
const FLEET_INCARNATION: [u8; 16] = [81; 16];
const PRINCIPAL: &str = "primitive-coverage-operator";

/// Namespaces are managed by the fleet catalog, or statically configured.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Mode {
    Managed,
    Unmanaged,
}

pub const INITIAL_VOTERS: usize = 3;

#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Target {
    #[default]
    Sql,
    Kv,
    Queue,
    /// EventStream resources and signed Raft effects, sourced by the probe.
    Events,
}

impl Target {
    pub fn namespace(self) -> Namespace {
        match self {
            Self::Sql => Namespace::Sql,
            Self::Kv => Namespace::Kv,
            Self::Queue => Namespace::Queue,
            Self::Events => Namespace::Events,
        }
    }

    pub fn namespaces(self) -> &'static [Namespace] {
        match self {
            Self::Sql => &[Namespace::Probe, Namespace::Sql],
            Self::Kv => &[Namespace::Probe, Namespace::Kv],
            Self::Queue => &[Namespace::Probe, Namespace::Queue, Namespace::DeadLetter],
            Self::Events => &[Namespace::Probe, Namespace::Events, Namespace::EventCatalog],
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Voter {
    pub node: String,
    pub disk: String,
    pub process: String,
    pub label: String,
    pub control: SocketAddr,
    pub data: SocketAddr,
    pub query: SocketAddr,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Store {
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
}

/// The fleet operator API one managed voter serves for the compiled CLI.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Admin {
    pub listen: SocketAddr,
    /// Private directory for the operator API's audit log.
    pub state: PathBuf,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tls {
    pub ca: PathBuf,
    pub certificate: PathBuf,
    pub key: PathBuf,
}

/// Which declared definition each events resource deploys. A redeploy after
/// retiring the initial resources selects their declared successors.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Selection {
    #[default]
    Initial,
    Successor,
}

/// One deployment of the probe and its selected binding namespaces. All
/// groups share the image form and durability minimum the runner selected.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub format: u64,
    pub slot: usize,
    pub mode: Mode,
    #[serde(default, alias = "binding")]
    pub target: Target,
    pub image: String,
    pub minimum: String,
    /// Enable the case 12 workload and restrict its socket to the runner's bridge address.
    #[serde(default)]
    pub case12_peer: Option<Ipv4Addr>,
    /// Opt-in to the separate-process dependent-call capacity diagnostic.
    #[serde(default)]
    pub binding_capacity: bool,
    /// Place the dependent capacity target in the fixture's second group.
    #[serde(default)]
    pub binding_capacity_forwarded: bool,
    /// Cells per group of the events target. Activation creates one stream
    /// and one catalog cell per declared resource at startup, so the voter
    /// declares exactly this many resources.
    #[serde(default)]
    pub occupancy: Option<usize>,
    /// The deployment the runner selected for the events target's resources.
    #[serde(default)]
    pub selection: Selection,
    /// An independently selected CellQueue worker with the same durable contract.
    #[serde(default)]
    pub queue_successor: bool,
    #[serde(default)]
    pub queue_archive: bool,
    #[serde(default)]
    pub queue_movement: bool,
    #[serde(default)]
    pub queue_disaster: Option<crate::queue_disaster::Deployment>,
    /// Private file holding the application bearer token.
    pub token: PathBuf,
    /// Private file holding the 32-byte version-signing key, hex encoded.
    pub version_key: PathBuf,
    pub tls: Tls,
    /// Private client manifest for the optional independent Docker controller.
    #[serde(default)]
    pub container_controller: Option<PathBuf>,
    /// Enable autonomous provider cleanup in the port recovery probe.
    #[serde(default)]
    pub container_port_supervision: bool,
    pub store: Store,
    /// Application-owned listener for canonical commands and observation.
    pub ingress: SocketAddr,
    /// Set on the one managed voter that serves the fleet operator API.
    #[serde(default)]
    pub admin: Option<Admin>,
    pub voters: Vec<Voter>,
}

pub const BINDING_IMAGE_BYTES: u64 = 128 * 1024;
pub const BINDING_RECEIPTS: usize = 12;
pub const BINDING_CLIENTS: usize = 3;
pub const FORWARDED_CAPACITY_CLASS: &str = "CapacityTarget";

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let bytes = std::fs::read(path).context("read the primitive coverage configuration")?;
        ensure!(bytes.len() <= 64 * 1024, "configuration too large");
        let config: Self = serde_json::from_slice(&bytes)?;
        ensure!(config.format == 1, "unsupported configuration format");
        let slots = config.voters.len();
        ensure!(
            config.slot < slots && ((INITIAL_VOTERS..=INITIAL_VOTERS + 1).contains(&slots)),
            "expected three voters and at most one standby"
        );
        ensure!(
            !config.container_port_supervision || config.container_controller.is_some(),
            "port supervision requires a controller manifest"
        );
        config.image_storage()?;
        config.durability()?;
        ensure!(
            !config.binding_capacity_forwarded || config.binding_capacity,
            "forwarded capacity requires the binding capacity diagnostic"
        );
        ensure!(
            if config.target == Target::Events {
                matches!(config.occupancy, Some(1 | 2))
            } else {
                config.occupancy.is_none()
            },
            "the events target, and only it, declares an occupancy of one or two"
        );
        ensure!(
            config.selection == Selection::Initial || config.target == Target::Events,
            "only the events target selects a successor deployment"
        );
        ensure!(
            !config.binding_capacity
                || (config.mode == Mode::Managed
                    && config.target == Target::Sql
                    && config.container_controller.is_none()
                    && slots == INITIAL_VOTERS),
            "binding capacity diagnostic requires three managed SQL voters"
        );
        for voter in &config.voters {
            id(&voter.node)?;
            id(&voter.disk)?;
            id(&voter.process)?;
            ensure!(!voter.label.is_empty(), "voter label required");
        }
        ensure!(
            !config.store.bucket.is_empty() && !config.store.prefix.is_empty(),
            "isolated bucket and prefix required"
        );
        Ok(config)
    }

    pub fn from_env() -> Result<Self> {
        let path = std::env::var_os(ENV).with_context(|| format!("set {ENV}"))?;
        Self::load(Path::new(&path))
    }

    pub fn holds_port_maintenance(&self) -> bool {
        self.container_port_supervision && self.slot == 0
    }

    pub fn restored(&self) -> bool {
        self.queue_disaster.as_ref().is_some_and(|d| d.replacement)
    }

    pub fn history(&self, n: Namespace) -> Result<GroupHistory> {
        if self.restored() {
            crate::queue_disaster::fresh(n)
        } else {
            n.group()
        }
    }

    pub fn is_standby(&self) -> bool {
        self.slot == INITIAL_VOTERS
    }

    pub fn image_storage(&self) -> Result<RaftImageStorage> {
        match self.image.as_str() {
            "materialized" => Ok(RaftImageStorage::Materialized),
            "extents" => Ok(RaftImageStorage::Extents),
            _ => anyhow::bail!("unknown image form {}", self.image),
        }
    }

    pub fn durability(&self) -> Result<Durability> {
        match self.minimum.as_str() {
            "quorum" => Ok(Durability::Quorum),
            "s3" => Ok(Durability::S3),
            _ => anyhow::bail!("unknown durability minimum {}", self.minimum),
        }
    }

    pub fn token(&self) -> Result<String> {
        let token = std::fs::read_to_string(&self.token)?.trim().to_owned();
        ensure!(
            token.len() >= 32 && !token.contains(char::is_whitespace),
            "bearer token too short"
        );
        Ok(token)
    }

    pub fn versions(&self) -> Result<VersionKeys> {
        let encoded = std::fs::read_to_string(&self.version_key)?;
        let mut key = [0; 32];
        hex::decode_to_slice(encoded.trim(), &mut key).context("version-signing key")?;
        Ok(VersionKeys::new(
            VersionSigningKey::new(key, u64::MAX)?,
            vec![],
            Duration::from_secs(86400),
        )?)
    }

    pub fn tls(&self) -> Result<RaftTls> {
        Ok(RaftTls::new(
            vec![std::fs::read(&self.tls.ca)?.into()],
            vec![std::fs::read(&self.tls.certificate)?.into()],
            rustls::pki_types::PrivatePkcs8KeyDer::from(std::fs::read(&self.tls.key)?).into(),
        )?)
    }

    /// The Raft catalog and fleet coordination store. Its `raft/` and `fleet/`
    /// prefixes sit beside the `node/` prefix the daemon's `--bucket` names.
    pub fn bucket(&self) -> Result<Bucket> {
        Bucket::open(
            &format!("s3://{}/{}", self.store.bucket, self.store.prefix),
            Some(&self.store.endpoint),
            "us-east-1",
            Some(StaticCredentials {
                access_key_id: std::env::var("AWS_ACCESS_KEY_ID")?,
                secret_access_key: std::env::var("AWS_SECRET_ACCESS_KEY")?,
                session_token: None,
            }),
            None,
        )
    }

    pub fn store(&self) -> Result<Arc<dyn object_store::ObjectStore>> {
        Ok(self.bucket()?.raft_store())
    }

    pub fn catalog(&self) -> CatalogOptions {
        CatalogOptions {
            prefix: CATALOG_PREFIX.into(),
            ..Default::default()
        }
    }

    pub fn fleet(&self, domain: &ExecutionDomain) -> Result<FleetCatalog> {
        Ok(FleetCatalog::new(
            domain,
            self.bucket()?,
            cluster()?,
            IncarnationId::new(FLEET_INCARNATION)?,
            COORDINATION_PREFIX,
        )?)
    }

    /// The management server's existing-root connection to this fleet. Each
    /// entry names its namespace's durability minimum, which opening checks.
    pub fn connection(
        &self,
        declarations: &[RaftNamespaceRegistration],
    ) -> Result<cellule::fleet::management::RaftFleetConnection> {
        use cellule::fleet::management::{
            RaftFleetConnection, RaftFleetNamespace, RaftFleetNamespaceScope,
        };
        Ok(RaftFleetConnection {
            cluster_id: hex::encode(cluster()?.bytes()),
            incarnation_id: hex::encode(FLEET_INCARNATION),
            coordination_prefix: COORDINATION_PREFIX.into(),
            namespaces: declarations
                .iter()
                .map(|declaration| RaftFleetNamespace {
                    namespace_id: hex::encode(declaration.namespace.namespace.bytes()),
                    schema_digest: hex::encode(declaration.namespace.schema_digest),
                    catalog_prefix: CATALOG_PREFIX.into(),
                    scope: RaftFleetNamespaceScope::Bucket,
                    managed: true,
                    image_storage: declaration.namespace.image_storage,
                    minimum_durability: declaration.namespace.minimum_durability,
                    group_directory: DirectoryLimits::default(),
                })
                .collect(),
        })
    }

    /// A namespace with the runner's image form and durability minimum.
    pub fn namespace(&self, namespace: NamespaceId, schema: [u8; 32]) -> Result<NamespaceConfig> {
        let mut config = NamespaceConfig::new(cluster()?, namespace, NamespaceMode::Raft, schema);
        config.voters = VoterPolicy::ThreeVoters;
        config.image_storage = self.image_storage()?;
        config.minimum_durability = self.durability()?;
        Ok(config)
    }

    pub fn peer(&self, index: usize) -> Result<RaftPeerNode> {
        let voter = &self.voters[index];
        Ok(RaftPeerNode {
            node: NodeId::new(id(&voter.node)?)?,
            disk: DiskLineage::new(id(&voter.disk)?)?,
            process: ProcessGeneration::new(id(&voter.process)?)?,
            label: voter.label.clone(),
            server_name: "localhost".into(),
            control_address: voter.control,
            data_address: voter.data,
            query_address: voter.query,
        })
    }

    pub fn node(&self, index: usize) -> Result<NodeId> {
        Ok(NodeId::new(id(&self.voters[index].node)?)?)
    }

    pub fn principal(&self) -> &'static str {
        PRINCIPAL
    }
}

pub fn id(value: &str) -> Result<[u8; 16]> {
    let mut bytes = [0; 16];
    hex::decode_to_slice(value, &mut bytes).context("16-byte hex identity")?;
    ensure!(bytes != [0; 16], "identity must be nonzero");
    Ok(bytes)
}

pub fn cluster() -> Result<ClusterId> {
    Ok(ClusterId::new([1; 16])?)
}

/// A first boot creates the voter's replica log; a retained restart, which
/// the runner gives a voter that exits before it serves, resumes it.
pub fn log_mode(data_dir: &Path) -> LogOpenMode {
    if data_dir.join("raft").exists() {
        LogOpenMode::Resume
    } else {
        LogOpenMode::Create
    }
}

/// Namespaces in the order the observation reports them.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Namespace {
    Probe,
    Sql,
    Kv,
    Queue,
    /// The Queue group when a packaged guest consumes it. The broker class is
    /// the guest deployment's own, so its schema differs from the native one.
    GuestQueue,
    DeadLetter,
    /// EventStream partitions of the events target's resources.
    Events,
    /// The EventStream catalog of each resource's application.
    EventCatalog,
}

impl Namespace {
    pub fn id(self) -> Result<NamespaceId> {
        Ok(NamespaceId::new(match self {
            Self::Probe => [2; 16],
            Self::Sql => [3; 16],
            Self::Kv => [14; 16],
            Self::Queue | Self::GuestQueue => [21; 16],
            Self::DeadLetter => [26; 16],
            Self::Events => [31; 16],
            Self::EventCatalog => [36; 16],
        })?)
    }

    pub fn class(self) -> &'static str {
        match self {
            Self::Probe => PROBE,
            Self::Sql => cellule::deploy::SQL_CLASS,
            Self::Kv => cellule::deploy::KV_CLASS,
            Self::Queue | Self::GuestQueue | Self::DeadLetter => cellule::deploy::QUEUE_CLASS,
            Self::Events => cellule::deploy::EVENT_STREAM_CLASS,
            Self::EventCatalog => cellule::deploy::EVENT_CATALOG_CLASS,
        }
    }

    pub fn definition(self, application: &dyn cellule::sdk::Application) -> Result<Arc<RaftClass>> {
        match self {
            Self::Queue | Self::DeadLetter => crate::queue::definition(self),
            _ => Ok(application.resolve_raft_class(self.class())?),
        }
    }

    pub fn name(self) -> &'static str {
        match self {
            Self::Probe => "probe",
            Self::Sql => "sql",
            Self::Kv => "kv",
            Self::Queue | Self::GuestQueue => "queue",
            Self::DeadLetter => "dlq",
            Self::Events => "events",
            Self::EventCatalog => "catalog",
        }
    }

    /// The namespace's single all-range group.
    pub fn group(self) -> Result<GroupHistory> {
        let (group, incarnation) = match self {
            Self::Probe => ([5; 16], [4; 16]),
            Self::Sql => ([6; 16], [7; 16]),
            Self::Kv => ([15; 16], [16; 16]),
            Self::Queue | Self::GuestQueue => ([22; 16], [23; 16]),
            Self::DeadLetter => ([27; 16], [28; 16]),
            Self::Events => ([32; 16], [33; 16]),
            Self::EventCatalog => ([37; 16], [38; 16]),
        };
        Ok(GroupHistory {
            cluster: cluster()?,
            namespace: self.id()?,
            group: GroupId::new(group)?,
            incarnation: IncarnationId::new(incarnation)?,
        })
    }

    pub fn birth(self, config: &Config) -> Result<CellGroupBirthSpec> {
        Ok(CellGroupBirthSpec {
            history: self.group()?,
            range: CellRange::all(),
            epoch: RouteEpoch::new(1)?,
            creation: ProposalId::new(match self {
                Self::Probe => [12; 16],
                Self::Sql => [13; 16],
                Self::Kv => [17; 16],
                Self::Queue | Self::GuestQueue => [24; 16],
                Self::DeadLetter => [29; 16],
                Self::Events => [34; 16],
                Self::EventCatalog => [39; 16],
            })?,
            voters: (0..INITIAL_VOTERS)
                .map(|index| {
                    Ok(InitialMember {
                        node: config.node(index)?,
                        member: MemberId::new(index as u64 + 1)?,
                    })
                })
                .collect::<Result<_>>()?,
            learners: vec![],
        })
    }
}

/// Bounds for the selected single-group namespaces.
/// EventStream sources and the effect lane run on the shared durable work
/// scheduler; the other targets leave it off.
pub fn effects(target: Target) -> Option<RaftEffectOptions> {
    (target == Target::Events).then(RaftEffectOptions::default)
}

pub fn limits(target: Target) -> CellGroupNodeLimits {
    let groups = target.namespaces().len();
    CellGroupNodeLimits {
        payloads: (target == Target::Kv).then_some(CellGroupPayloadLimits {
            max_operations: 2,
            max_retained_bytes: 600 * 1024 * 1024,
            max_payload_bytes: 64 * 1024 * 1024 + 4096,
            io_timeout: Duration::from_secs(10),
        }),
        namespaces: CellGroupHostLimits {
            max_namespaces: groups,
            namespace_bytes: 32 * 1024 * 1024,
        },
        controller: CellGroupControllerLimits {
            max_groups: groups,
            max_parallel_apply: 1,
            retry_interval_ms: 5,
            max_commands: 16,
            max_command_bytes: 1024 * 1024,
            max_callbacks: 4,
            checkpoints: None,
        },
        sql: CellSqlLimits {
            workers: 2,
            queue_per_worker: 4,
            max_pending_cells: 8,
            group_pending_cells: 8,
            node_bytes: 512 * 1024 * 1024,
            group_bytes: 256 * 1024 * 1024,
        },
        provisioning: CellGroupProvisionLimits {
            max_preparations: 2,
            max_preparation_bytes: 512 * 1024 * 1024,
            max_parallel_preparations: 1,
            max_waiters: 4,
            peer_revision: 1,
        },
        directory: DirectoryLimits {
            max_groups: 1,
            ..Default::default()
        },
        dispatch: CellDispatchLimits {
            max_cached_routes: 32,
            route_cache_bytes: 256 * 1024,
            max_invocations: 16,
            retained_bytes: 4 * 1024 * 1024,
            max_input_bytes: 64 * 1024,
        },
        manifest: ManifestLimits {
            max_cells: 64,
            max_depth: 16,
        },
        entries: Default::default(),
        manifest_pages: 1024,
        manifest_bytes: 16 * 1024 * 1024,
        retained_roots: 16,
        max_effect_rows: 100,
        checkpoints: Some(CellGroupCheckpointLimits {
            max_sources: groups,
            max_retained_bytes: 32 * 1024 * 1024,
            max_cells: 64,
            max_transfer_bytes: 256 * 1024 * 1024,
            max_chunk_bytes: 64 * 1024,
        }),
        archive: Some(CellGroupNodeArchiveOptions {
            io: CellGroupArchiveLimits::default(),
            uploads: CellGroupArchiveUploadLimits::default(),
            tails: CellGroupArchiveTailLimits::default(),
        }),
    }
}

pub fn worker_options(script: &str) -> cellule::engine_api::WorkerConfigOptions {
    cellule::engine_api::WorkerConfigOptions {
        src: String::new(),
        script_name: script.into(),
        do_classes: vec![],
        bindings: vec![],
        blob_bindings: vec![],
        sql_bindings: vec![],
        kv_bindings: vec![],
        queue_bindings: vec![],
        stream_bindings: vec![],
        queue_consumers: vec![],
        workflow_bindings: vec![],
        vars: vec![],
        node: script.into(),
        modules: vec![],
        compat: Default::default(),
    }
}
