// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One voter's description of the FleetCare cell-group fleet: voter
//! identities, endpoints, storage and namespace policy. Secrets stay in
//! private files that this configuration names.
use super::Namespace;
use anyhow::{ensure, Context as _, Result};
use cellule::bucket::{Bucket, StaticCredentials};
use cellule::raft::hosting::*;
use cellule::sdk::{consensus::*, ExecutionDomain};
use serde::Deserialize;
use std::{
    net::SocketAddr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

/// Path of this voter's configuration file.
pub const ENV: &str = "FLEETCARE_RAFT";
/// The operator API's fleet name, as the CLI's `--fleet` names it.
pub const FLEET: &str = "fleetcare";
pub const INITIAL_VOTERS: usize = 3;
pub const TIMEOUT: Duration = Duration::from_secs(5);
/// Bound for provisioning and first-group startup on loaded hosts.
pub const STARTUP: Duration = Duration::from_secs(60);
/// How long a voter waits for the operator to create the first groups: every
/// voter must start before capacity admission can observe it.
pub const PROVISIONING: Duration = Duration::from_secs(600);
/// Cells one group may hold: the widest manifest whose archive replay still
/// fits the fixed 512 MiB node bank at the default tail size. The smoke
/// profile fits one group per namespace; larger profiles need splits.
pub const CELLS_PER_GROUP: u32 = 1024;
/// Groups one node may host: every namespace's first group, plus the children
/// of console-driven topology transitions.
pub const MAX_GROUPS: usize = 3 * Namespace::ALL.len();
/// One SQL stage's admission charge: four default 16 MiB envelope payloads,
/// plus the command input and result buffers.
const SQL_STAGE_BYTES: usize = 65 * 1024 * 1024;
/// Entries between a group's automatic checkpoints, which reclaim its log.
/// `MAX_GROUPS` tails this long fit the default 32,768-entry node retention.
const CHECKPOINT_ENTRIES: u64 = 1024;
const CATALOG_PREFIX: &str = "raft/";
const COORDINATION_PREFIX: &str = "fleet/";
const FLEET_INCARNATION: [u8; 16] = [0x46; 16];
const CLUSTER: [u8; 16] = [0x43; 16];

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Voter {
    pub node: String,
    pub disk: String,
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

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Tls {
    pub ca: PathBuf,
    pub certificate: PathBuf,
    pub key: PathBuf,
}

/// The bundled management console and fleet operator API one voter serves.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Console {
    pub listen: SocketAddr,
    /// Private directory for the audit log.
    pub state: PathBuf,
    /// The built browser console.
    pub assets: PathBuf,
    /// Explicit browser origins, including any external URL behind a proxy.
    #[serde(default)]
    pub origins: Vec<String>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub format: u64,
    pub slot: usize,
    /// Private file holding the operator bearer token. It authorizes the
    /// voter's operations listener, the operator CLI and the console login.
    pub token: PathBuf,
    /// Private file holding the 32-byte version-signing key, hex encoded.
    pub version_key: PathBuf,
    pub tls: Tls,
    pub store: Store,
    /// Capacity attestation and replica observation for the runner.
    pub operations: SocketAddr,
    /// Optional smaller page budget for the RF3 reclamation lab.
    #[serde(default)]
    pub manifest_pages: Option<usize>,
    #[serde(default)]
    pub console: Option<Console>,
    pub voters: Vec<Voter>,
}

impl Config {
    pub fn load(path: &Path) -> Result<Self> {
        let bytes = std::fs::read(path).context("read the FleetCare Raft configuration")?;
        ensure!(bytes.len() <= 64 * 1024, "configuration too large");
        let config: Self = serde_json::from_slice(&bytes)?;
        ensure!(config.format == 1, "unsupported configuration format");
        ensure!(
            config
                .manifest_pages
                .is_none_or(|pages| (512..=262_144).contains(&pages)),
            "manifest_pages must be between 512 and 262144"
        );
        ensure!(
            config.voters.len() == INITIAL_VOTERS && config.slot < INITIAL_VOTERS,
            "expected three voters"
        );
        for voter in &config.voters {
            id(&voter.node)?;
            id(&voter.disk)?;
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

    pub fn token(&self) -> Result<String> {
        let token = std::fs::read_to_string(&self.token)?.trim().to_owned();
        ensure!(
            token.len() >= 32 && !token.contains(char::is_whitespace),
            "operator token too short"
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
        self.open_bucket(&self.store.prefix)
    }

    /// The daemon's `--bucket` scope: node leases and the peer secret that
    /// signed management calls to the voters require.
    pub fn node_bucket(&self) -> Result<Bucket> {
        self.open_bucket(&format!("{}/node", self.store.prefix))
    }

    fn open_bucket(&self, prefix: &str) -> Result<Bucket> {
        Bucket::open(
            &format!("s3://{}/{prefix}", self.store.bucket),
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

    /// The management server's existing-root connection to this fleet.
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
                    group_directory: directory(),
                })
                .collect(),
        })
    }

    /// A three-voter namespace whose writes acknowledge at quorum.
    pub fn namespace(&self, namespace: NamespaceId, schema: [u8; 32]) -> Result<NamespaceConfig> {
        let mut config = NamespaceConfig::new(cluster()?, namespace, NamespaceMode::Raft, schema);
        config.voters = VoterPolicy::ThreeVoters;
        config.image_storage = RaftImageStorage::Materialized;
        config.minimum_durability = Durability::Quorum;
        Ok(config)
    }

    pub fn peer(&self, index: usize, process: ProcessGeneration) -> Result<RaftPeerNode> {
        let voter = &self.voters[index];
        Ok(RaftPeerNode {
            node: self.node(index)?,
            disk: DiskLineage::new(id(&voter.disk)?)?,
            process,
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
}

pub fn id(value: &str) -> Result<[u8; 16]> {
    let mut bytes = [0; 16];
    hex::decode_to_slice(value, &mut bytes).context("16-byte hex identity")?;
    ensure!(bytes != [0; 16], "identity must be nonzero");
    Ok(bytes)
}

pub fn cluster() -> Result<ClusterId> {
    Ok(ClusterId::new(CLUSTER)?)
}

/// Each namespace's group directory: its first group plus split children.
pub fn directory() -> DirectoryLimits {
    DirectoryLimits {
        max_groups: 4,
        ..Default::default()
    }
}

/// A first boot creates the voter's replica log; a retained restart resumes it.
pub fn log_mode(data_dir: &Path) -> LogOpenMode {
    if data_dir.join("raft").exists() {
        LogOpenMode::Resume
    } else {
        LogOpenMode::Create
    }
}

/// Node-wide banks for every FleetCare namespace on a 4 GiB voter.
pub fn limits() -> Result<CellGroupNodeLimits> {
    let groups = MAX_GROUPS;
    Ok(CellGroupNodeLimits {
        payloads: Some(CellGroupPayloadLimits {
            max_operations: 2,
            // KV keeps several decoded copies of its largest wire payload.
            max_retained_bytes: 600 * 1024 * 1024,
            max_payload_bytes: 64 * 1024 * 1024 + 4096,
            io_timeout: Duration::from_secs(10),
        }),
        // Each namespace reserves its full dispatch, binding-proof, route-cache,
        // directory and event-enrollment envelopes from this shared budget at
        // startup: just over 32 MiB with the dispatch limits below.
        namespaces: CellGroupHostLimits {
            max_namespaces: Namespace::ALL.len(),
            namespace_bytes: Namespace::ALL.len() * 48 * 1024 * 1024,
        },
        // Dispatch sagas hold a workflow command while their binding chains
        // run, beside queue deliveries and outbox callbacks; too few slots
        // refuse the children their parents wait for.
        controller: CellGroupControllerLimits {
            max_groups: groups,
            max_parallel_apply: Namespace::ALL.len(),
            retry_interval_ms: 25,
            max_commands: 256,
            max_command_bytes: 32 * 1024 * 1024,
            max_callbacks: 16,
            // Every new command reserves a full envelope beside the retained
            // log; without checkpoints that debt only grows until no command
            // fits and the node refuses every write as overloaded.
            checkpoints: Some(CellGroupCheckpointPolicy {
                interval_entries: CHECKPOINT_ENTRIES,
                max_parallel: 1,
            }),
        },
        // A binding call holds its source's stage while the target admits
        // another, and callbacks stage beside ingress, so one group must admit
        // every stage of a few concurrent binding chains or admission refuses.
        sql: CellSqlLimits {
            workers: 2,
            queue_per_worker: 64,
            max_pending_cells: 256,
            group_pending_cells: 128,
            node_bytes: 24 * SQL_STAGE_BYTES,
            group_bytes: 12 * SQL_STAGE_BYTES,
        },
        provisioning: CellGroupProvisionLimits {
            max_preparations: 2,
            max_preparation_bytes: 512 * 1024 * 1024,
            max_parallel_preparations: 1,
            max_waiters: 8,
            peer_revision: 1,
        },
        directory: directory(),
        dispatch: CellDispatchLimits {
            max_cached_routes: 4096,
            route_cache_bytes: 4 * 1024 * 1024,
            max_invocations: 64,
            retained_bytes: 16 * 1024 * 1024,
            // Commands carry up to 65 KiB of JSON before framing.
            max_input_bytes: 256 * 1024,
        },
        manifest: ManifestLimits {
            max_cells: CELLS_PER_GROUP,
            max_depth: 16,
        },
        entries: Default::default(),
        // Live collection uses headroom below this hard per-group charge.
        manifest_pages: 262_144,
        manifest_bytes: 512 * 1024 * 1024,
        retained_roots: 16,
        max_effect_rows: 256,
        checkpoints: Some(CellGroupCheckpointLimits {
            max_sources: Namespace::ALL.len(),
            max_retained_bytes: 32 * 1024 * 1024,
            max_cells: CELLS_PER_GROUP,
            max_transfer_bytes: 256 * 1024 * 1024,
            max_chunk_bytes: 64 * 1024,
        }),
        archive: Some(CellGroupNodeArchiveOptions {
            io: CellGroupArchiveLimits::default(),
            uploads: CellGroupArchiveUploadLimits::default(),
            tails: tails()?,
        }),
    })
}

/// Wider groups reserve more manifest metadata, so replay archives smaller
/// tails rather than enlarging the fixed node bank.
fn tails() -> Result<CellGroupArchiveTailLimits> {
    use cellule::raft::verification::cell_groups::CellGroupArchiveTailPool;
    let mut limits = CellGroupArchiveTailLimits {
        max_cells: CELLS_PER_GROUP,
        ..Default::default()
    };
    while CellGroupArchiveTailPool::new(limits).is_err() {
        limits.max_tail_bytes /= 2;
        ensure!(
            limits.max_tail_bytes >= 128 * 1024,
            "archive replay cannot fit the fixed node bank"
        );
    }
    Ok(limits)
}
