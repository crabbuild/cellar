// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! CG-13 `rustfs_disaster` unmanaged deployment. Five voter slots each host
//! every group whose roster names the slot; one-shot operator processes run
//! directory, fence and recovery steps. Qualification infrastructure, not
//! production deployment policy.

use super::*;
use cellar_logic::cell_group::{CellBound, CellId, CellKey};
use object_store::{
    aws::{AmazonS3Builder, S3ConditionalPut},
    prefix::PrefixStore,
    ObjectStore,
};
use serde::Deserialize;

mod operator;
mod voter;

/// Node slots per generation; every group has three of them.
pub(super) const SLOTS: usize = 5;
const CLUSTER: [u8; 16] = [1; 16];
/// The frozen namespace whose routing order the profile's layout follows.
const NAMESPACE: [u8; 16] = [2; 16];
/// Source cells keep their enrollment incarnation until disaster recovery.
const SOURCE_CELLS: [u8; 16] = [8; 16];

/// A group's directory route: history, range and epoch.
pub(super) type BirthRoute = cellar::application::consensus::verification::cell_groups::GroupRoute;

#[derive(Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Peer {
    pub host: String,
    pub disk: [u8; 16],
    pub process: [u8; 16],
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Config {
    pub rooted: bool,
    pub endpoint: String,
    pub bucket: String,
    pub prefix: String,
    pub access: String,
    pub secret: String,
    pub token: String,
    /// Five slots per generation.
    pub peers: [Vec<Peer>; 2],
    pub fence_public: [u8; 32],
    /// Every planned cell in routing order. Source group `g` owns the `g`-th
    /// run of `occupancy` cells.
    pub cells: Vec<String>,
    pub occupancy: usize,
    /// Encoded recovery requests whose replacements the new generation hosts.
    pub recoveries: Vec<Vec<u8>>,
    /// Entries between automatic checkpoints, which let each group's log be
    /// reclaimed.
    pub checkpoint_entries: u64,
}

/// One process's role, staged beside the configuration.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Step {
    pub generation: usize,
    pub slot: usize,
    pub retained: bool,
    /// Operator input; voters take none.
    #[serde(default)]
    pub input: Value,
}

pub(super) struct Paths {
    pub config: PathBuf,
    pub step: PathBuf,
    pub data: PathBuf,
}

impl Paths {
    fn load() -> Result<Self> {
        let value =
            |name: &str, fallback: &str| std::env::var(name).unwrap_or_else(|_| fallback.into());
        let paths = Self {
            config: value("CELLAR_GROUP_CONFIG", "/config/config.json").into(),
            step: value("CELLAR_CG13_STEP", "/config/step.json").into(),
            data: value("CELLAR_GROUP_DATA", "/data").into(),
        };
        ensure!(
            paths.config.is_absolute() && paths.step.is_absolute() && paths.data.is_absolute(),
            "absolute private paths required"
        );
        Ok(paths)
    }
}

pub(super) async fn run(domain: Arc<ExecutionDomain>, action: &str) -> Result<()> {
    let paths = Paths::load()?;
    let config = Arc::new(Config::load(&paths.config)?);
    let step: Step = serde_json::from_slice(&read_bounded(&paths.step, 1024 * 1024)?)?;
    ensure!(
        step.generation < 2 && step.slot < SLOTS,
        "invalid disposable voter identity"
    );
    match action {
        "cg13-node" => voter::run(domain, config, &step, &paths.data).await,
        "cg13-operator" => operator::run(&domain, &config, &step, &paths.data).await,
        _ => anyhow::bail!("unknown CG-13 action"),
    }
}

fn read_bounded(path: &std::path::Path, limit: usize) -> Result<Vec<u8>> {
    let bytes = std::fs::read(path).with_context(|| format!("read {}", path.display()))?;
    ensure!(bytes.len() <= limit, "private input too large");
    Ok(bytes)
}

impl Config {
    fn load(path: &std::path::Path) -> Result<Self> {
        let config: Self = serde_json::from_slice(&read_bounded(path, 4 * 1024 * 1024)?)?;
        ensure!(
            config.endpoint == "http://rustfs:9000"
                || config.endpoint.starts_with("http://127.0.0.1:"),
            "isolated RustFS endpoint required"
        );
        ensure!(
            config.prefix.starts_with("cellar-cg13-") && config.token.len() == 64,
            "isolated run required"
        );
        for peers in &config.peers {
            ensure!(peers.len() == SLOTS, "five slots required");
            for peer in peers {
                let _: std::net::Ipv4Addr = peer.host.parse()?;
            }
        }
        ensure!(
            config.occupancy >= 2
                && !config.cells.is_empty()
                && config.cells.len().is_multiple_of(config.occupancy)
                && config.cells.len() / config.occupancy >= 2
                && config.checkpoint_entries > 0,
            "invalid frozen layout"
        );
        // The layout must be the order the directory actually routes.
        let keys = config
            .cells
            .iter()
            .map(|cell| Ok(cell_routing_key(namespace_id()?, &CellId::new(cell)?)))
            .collect::<Result<Vec<_>>>()?;
        ensure!(
            keys.windows(2).all(|pair| pair[0] < pair[1]),
            "cells are not in routing order"
        );
        Ok(config)
    }

    pub fn store(&self) -> Result<Arc<dyn ObjectStore>> {
        let store = AmazonS3Builder::new()
            .with_endpoint(&self.endpoint)
            .with_bucket_name(&self.bucket)
            .with_region("us-east-1")
            .with_access_key_id(&self.access)
            .with_secret_access_key(&self.secret)
            .with_allow_http(true)
            .with_conditional_put(S3ConditionalPut::ETagMatch)
            .build()?;
        Ok(Arc::new(PrefixStore::new(store, self.prefix.as_str())))
    }

    pub async fn directory(&self, schema: [u8; 32]) -> Result<RangeDirectory> {
        let catalog = Catalog::new(self.store()?, Default::default())?;
        let namespace = catalog.existing_namespace(namespace(schema)?).await?;
        Ok(RangeDirectory::new(namespace, Default::default())?)
    }

    pub fn groups(&self) -> usize {
        self.cells.len() / self.occupancy
    }

    /// The range of source group `index`, bounded by its neighbours' first cells.
    pub fn range(&self, index: usize) -> Result<CellRange> {
        ensure!(index < self.groups(), "unknown source group");
        let bound = |at: usize| -> Result<CellBound> {
            Ok(CellBound::Key(cell_routing_key(
                namespace_id()?,
                &CellId::new(&self.cells[at * self.occupancy])?,
            )))
        };
        let lower = if index == 0 {
            CellBound::NegativeInfinity
        } else {
            bound(index)?
        };
        let upper = if index + 1 == self.groups() {
            CellBound::PositiveInfinity
        } else {
            bound(index + 1)?
        };
        CellRange::new(lower, upper).map_err(|_| anyhow::anyhow!("invalid source range"))
    }

    /// Source group `g` occupies slots `g`, `g+1` and `g+2` (zero-based). The
    /// split children of group 0 (layout indexes after the sources) keep its slots.
    pub fn slots(&self, index: usize) -> [usize; 3] {
        let index = if index < self.groups() { index } else { 0 };
        [0, 1, 2].map(|offset| (index + offset) % SLOTS)
    }

    /// Layout indexes of every planned group: the sources, then group 0's split children.
    pub fn indexes(&self) -> std::ops::Range<usize> {
        0..self.groups() + 2
    }

    /// A split child of group 0 over `range`, with fresh members on the parent's slots.
    pub fn child(&self, index: usize, range: CellRange) -> Result<CellGroupBirthSpec> {
        ensure!(
            self.indexes().contains(&index) && index >= self.groups(),
            "unknown split child"
        );
        Ok(CellGroupBirthSpec {
            history: source_history(index)?,
            range,
            epoch: RouteEpoch::new(2)?,
            creation: ProposalId::new([0x50 + index as u8; 16])?,
            voters: self
                .slots(index)
                .iter()
                .map(|&slot| {
                    Ok(InitialMember {
                        member: member(0, index, slot)?,
                        node: node_id(0, slot)?,
                    })
                })
                .collect::<Result<_>>()?,
            learners: vec![],
        })
    }

    pub fn spec(&self, index: usize) -> Result<CellGroupBirthSpec> {
        Ok(CellGroupBirthSpec {
            history: source_history(index)?,
            range: self.range(index)?,
            epoch: RouteEpoch::new(1)?,
            creation: ProposalId::new([0x50 + index as u8; 16])?,
            voters: self
                .slots(index)
                .iter()
                .map(|&slot| {
                    Ok(InitialMember {
                        member: member(0, index, slot)?,
                        node: node_id(0, slot)?,
                    })
                })
                .collect::<Result<_>>()?,
            learners: vec![],
        })
    }

    /// The replacement for a restored source: same range, new identities.
    pub fn replacement(&self, source: &BirthRoute, index: usize) -> Result<CellGroupBirthSpec> {
        Ok(CellGroupBirthSpec {
            history: restored_history(index)?,
            range: source.range.clone(),
            epoch: RouteEpoch::new(source.epoch.get() + 1)?,
            creation: ProposalId::new([0x70 + index as u8; 16])?,
            voters: self
                .slots(index)
                .iter()
                .map(|&slot| {
                    Ok(InitialMember {
                        member: member(1, index, slot)?,
                        node: node_id(1, slot)?,
                    })
                })
                .collect::<Result<_>>()?,
            learners: vec![],
        })
    }

    pub fn replica(
        &self,
        generation: usize,
        slot: usize,
    ) -> Result<(NodeId, DiskLineage, ProcessGeneration)> {
        let peer = &self.peers[generation][slot];
        Ok((
            node_id(generation, slot)?,
            DiskLineage::new(peer.disk)?,
            ProcessGeneration::new(peer.process)?,
        ))
    }

    pub fn log_options(
        &self,
        step: &Step,
        data: &std::path::Path,
        mode: LogOpenMode,
    ) -> Result<ReplicaLogOptions> {
        let (node, disk, process) = self.replica(step.generation, step.slot)?;
        Ok(ReplicaLogOptions::new(
            data.join("log"),
            node,
            disk,
            process,
            mode,
        ))
    }
}

/// Every source group restores at most 64 cells; a split child half of that.
pub(super) fn recovery_pool() -> Result<CellGroupRecoveryPool> {
    Ok(CellGroupRecoveryPool::new(CellGroupRecoveryLimits {
        max_cells: 64,
        max_image_bytes: 4 * 1024 * 1024,
        max_restore_bytes: 128 * 1024 * 1024,
        ..Default::default()
    })?)
}

pub(super) fn namespace_id() -> Result<NamespaceId> {
    Ok(NamespaceId::new(NAMESPACE)?)
}

pub(super) fn namespace(schema: [u8; 32]) -> Result<NamespaceConfig> {
    Ok(NamespaceConfig::new(
        ClusterId::new(CLUSTER)?,
        namespace_id()?,
        NamespaceMode::Raft,
        schema,
    ))
}

fn history(group: [u8; 16], incarnation: [u8; 16]) -> Result<GroupHistory> {
    Ok(GroupHistory {
        cluster: ClusterId::new(CLUSTER)?,
        namespace: namespace_id()?,
        group: GroupId::new(group)?,
        incarnation: IncarnationId::new(incarnation)?,
    })
}

/// Source group `index`; the index occupies the first byte so ids stay distinct.
pub(super) fn source_history(index: usize) -> Result<GroupHistory> {
    history([0x30 + index as u8; 16], [0x40 + index as u8; 16])
}

/// The replacement of source `index` (a group or a split child).
pub(super) fn restored_history(index: usize) -> Result<GroupHistory> {
    history([0x60 + index as u8; 16], [0x68 + index as u8; 16])
}

pub(super) fn node_id(generation: usize, slot: usize) -> Result<NodeId> {
    ensure!(generation < 2 && slot < SLOTS, "invalid node identity");
    Ok(NodeId::new(
        [slot as u8 + if generation == 0 { 1 } else { 111 }; 16],
    )?)
}

/// Members never repeat across groups or generations.
pub(super) fn member(generation: usize, group: usize, slot: usize) -> Result<MemberId> {
    ensure!(
        generation < 2 && slot < SLOTS && group < 10,
        "invalid member identity"
    );
    Ok(MemberId::new(
        1 + slot as u64 + 10 * group as u64 + if generation == 0 { 0 } else { 100 },
    )?)
}

pub(super) fn cell(name: &str, incarnation: IncarnationId) -> Result<CellHistory> {
    Ok(CellHistory {
        cluster: ClusterId::new(CLUSTER)?,
        namespace: namespace_id()?,
        cell: CellId::new(name)?,
        incarnation,
    })
}

pub(super) fn source_cell(name: &str) -> Result<CellHistory> {
    cell(name, IncarnationId::new(SOURCE_CELLS)?)
}

/// The key a directory routes `cell` by: the SHA-256 of its routing preimage.
pub(super) fn cell_routing_key(namespace: NamespaceId, cell: &CellId) -> CellKey {
    use sha2::Digest;
    CellKey::from_digest(
        sha2::Sha256::digest(cell.routing_preimage(namespace)).into(),
        cell.clone(),
    )
}

/// Stable text form of a group history for evidence: `group:incarnation`.
pub(super) fn history_text(history: &GroupHistory) -> String {
    format!(
        "{}:{}",
        hex::encode(history.group.bytes()),
        hex::encode(history.incarnation.bytes())
    )
}

/// The node-local archive journal of one group, as the controller names it.
pub(super) fn journal(data: &std::path::Path, history: &GroupHistory) -> PathBuf {
    use sha2::Digest;
    let mut hash = sha2::Sha256::new();
    hash.update(b"cellar-node-group-archive-journal-1");
    for bytes in [
        history.cluster.bytes(),
        history.namespace.bytes(),
        history.group.bytes(),
        history.incarnation.bytes(),
    ] {
        hash.update(bytes);
    }
    data.join("log/cell-group-archive-journals")
        .join(hex::encode(hash.finalize()))
}
