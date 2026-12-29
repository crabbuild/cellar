// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Marker-1 local metadata, atomically stored with its Raft log changes.

use super::cache::{CachedGroup, CommittedImage, DurableApply};
use super::cell_groups::GroupManifest;
use super::json::JsonWriter;
use super::storage::{CellGroupBootstrap, GroupBootstrap, LogError};
use ::raft::prelude::{ConfState, HardState, Snapshot};
use cellule_logic::cell_group::GroupHistory;
use cellule_logic::consensus::{
    ClusterId, DiskLineage, EngineInstanceId, GroupId, GroupScope, IncarnationId, LogIndex,
    LogPosition, NamespaceId, NodeId, Term,
};
use protobuf::Message;
use serde::{Deserialize, Serialize};

pub(crate) const ROOT_KEY: &[u8] = b"cellule-root";
pub(crate) const GROUP_KEY: &[u8] = b"cellule-group";
pub(crate) const MAX_RECORD_BYTES: usize = 512 * 1024;

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct NodeRecord {
    pub format: u32,
    pub node: String,
    pub disk: String,
    pub storage_instance: [u8; 16],
}

impl NodeRecord {
    pub fn new(node: NodeId, disk: DiskLineage, instance: EngineInstanceId) -> Self {
        Self {
            format: 1,
            node: hex::encode(node.bytes()),
            disk: hex::encode(disk.bytes()),
            storage_instance: instance.bytes(),
        }
    }

    pub fn instance(&self, node: NodeId, disk: DiskLineage) -> Result<EngineInstanceId, LogError> {
        if self.format != 1
            || self.node != hex::encode(node.bytes())
            || self.disk != hex::encode(disk.bytes())
        {
            return Err(LogError::WrongIdentity);
        }
        EngineInstanceId::new(self.storage_instance).map_err(|_| LogError::WrongIdentity)
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct RootRecord {
    pub identity: NodeRecord,
    pub next_key: u64,
    pub sequence: u64,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct MappingRecord {
    pub format: u32,
    pub key: u64,
    domain: MappingDomain,
    history: PhysicalHistory,
    application: MappingApplication,
    pub member: u64,
    pub birth_digest: [u8; 32],
    pub initial_conf: Vec<u8>,
}

impl MappingRecord {
    pub fn new(key: u64, bootstrap: &GroupBootstrap, conf: &ConfState) -> Result<Self, LogError> {
        Ok(Self {
            format: 1,
            key,
            domain: MappingDomain::Group,
            history: PhysicalHistory::from(GroupHistory::from(&bootstrap.scope)),
            application: MappingApplication::SingleCell(bootstrap.scope.cell.clone()),
            member: bootstrap.member.get(),
            birth_digest: bootstrap.birth_digest,
            initial_conf: conf.write_to_bytes().map_err(corrupt)?,
        })
    }

    pub fn application_scope(&self) -> Result<GroupScope, LogError> {
        let cell = match &self.application {
            MappingApplication::SingleCell(cell) => cell.clone(),
            MappingApplication::CellGroup(_) | MappingApplication::SeededCellGroup { .. } => {
                return Err(LogError::WrongIdentity)
            }
        };
        let history = self.history()?;
        let scope = GroupScope {
            cluster: history.cluster,
            namespace: history.namespace,
            group: history.group,
            incarnation: history.incarnation,
            cell,
        };
        scope.validate().map_err(corrupt)?;
        Ok(scope)
    }

    pub fn new_cells(
        key: u64,
        bootstrap: &CellGroupBootstrap,
        conf: &ConfState,
    ) -> Result<Self, LogError> {
        let marker = GroupManifest::genesis(bootstrap.route.clone()).map_err(corrupt)?;
        Ok(Self {
            format: 1,
            key,
            domain: MappingDomain::Group,
            history: PhysicalHistory::from(bootstrap.route.history),
            application: MappingApplication::CellGroup(Box::new(marker)),
            member: bootstrap.member.get(),
            birth_digest: bootstrap.route.birth_digest,
            initial_conf: conf.write_to_bytes().map_err(corrupt)?,
        })
    }

    pub fn history(&self) -> Result<GroupHistory, LogError> {
        self.history.decode()
    }

    /// An imported genesis permanently binds the complete root and origin.
    pub(crate) fn new_imported_cells(
        key: u64,
        bootstrap: &CellGroupBootstrap,
        conf: &ConfState,
        genesis: &GroupManifest,
    ) -> Result<Self, LogError> {
        genesis.check().map_err(corrupt)?;
        if !(genesis.is_recovery_genesis() || genesis.is_transfer_genesis())
            || genesis.route() != &bootstrap.route
        {
            return Err(LogError::WrongIdentity);
        }
        let mut mapping = Self::new_cells(key, bootstrap, conf)?;
        mapping.application = MappingApplication::CellGroup(Box::new(genesis.clone()));
        Ok(mapping)
    }

    pub(crate) fn recovery_genesis(&self) -> Option<&GroupManifest> {
        match &self.application {
            MappingApplication::CellGroup(marker) if marker.recovery_request().is_some() => {
                Some(marker)
            }
            _ => None,
        }
    }

    pub(crate) fn seed_anchor(&self) -> Option<&GroupManifest> {
        match &self.application {
            MappingApplication::SeededCellGroup { anchor, .. } => Some(anchor),
            _ => None,
        }
    }

    // Descriptive value only. The engine invokes this after checking the exact
    // authenticated grant, and fences mapping, seed receipt and snapshot together.
    pub(crate) fn with_seed_anchor(&self, anchor: &GroupManifest) -> Result<Self, LogError> {
        if let Some(installed) = self.seed_anchor() {
            return if installed == anchor {
                Ok(self.clone())
            } else {
                Err(LogError::WrongIdentity)
            };
        }
        let MappingApplication::CellGroup(genesis) = &self.application else {
            return Err(LogError::WrongIdentity);
        };
        let expected = GroupManifest::genesis(genesis.route().clone()).map_err(corrupt)?;
        if genesis.as_ref() != &expected
            || anchor.route() != genesis.route()
            || anchor.position().index.get() <= 1
        {
            return Err(LogError::WrongIdentity);
        }
        anchor.check().map_err(corrupt)?;
        let mut next = self.clone();
        next.application = MappingApplication::SeededCellGroup {
            genesis: genesis.clone(),
            anchor: Box::new(anchor.clone()),
        };
        Ok(next)
    }

    pub fn is_cells(&self) -> bool {
        matches!(
            &self.application,
            MappingApplication::CellGroup(_) | MappingApplication::SeededCellGroup { .. }
        )
    }

    pub fn validate_cache(&self, cache: &CachedGroup) -> Result<(), LogError> {
        if self.format != 1 {
            return Err(corrupt("unsupported group marker"));
        }
        let history = self.history()?;
        if cache.local_park.as_ref().is_some_and(|park| {
            !park.matches_member(self.member)
                || (park.is_open() && !cache.conf_state.voters.contains(&self.member))
        }) {
            return Err(LogError::WrongIdentity);
        }
        if cache.recovery_genesis.as_deref() != self.recovery_genesis()
            || cache.seed_anchor.as_deref() != self.seed_anchor()
            || cache.group_seed.is_some() != self.seed_anchor().is_some()
        {
            return Err(LogError::WrongIdentity);
        }
        if let Some(marker) = &cache.group_manifest {
            if !marker.matches_group(&history, self.birth_digest) {
                return Err(LogError::WrongIdentity);
            }
        }
        match &self.application {
            MappingApplication::SingleCell(_) => {
                cache.membership.validate_scope(&self.application_scope()?)
            }
            MappingApplication::CellGroup(genesis)
            | MappingApplication::SeededCellGroup { genesis, .. } => {
                let expected = GroupManifest::genesis(genesis.route().clone()).map_err(corrupt)?;
                if !genesis.matches_group(&history, self.birth_digest)
                    || cache
                        .group_manifest
                        .as_ref()
                        .is_none_or(|root| root.route() != genesis.route())
                    || cache.applied.image.is_some()
                {
                    return Err(LogError::WrongIdentity);
                }
                cache.membership.validate_scope(&history)?;
                let current = cache
                    .group_manifest
                    .as_ref()
                    .ok_or(LogError::WrongIdentity)?;
                let origin = self.seed_anchor().unwrap_or(genesis);
                if !current.preserves_transfer(origin) || !current.preserves_recovery(origin) {
                    return Err(LogError::WrongIdentity);
                }
                if let Some(anchor) = self.seed_anchor() {
                    anchor.check().map_err(corrupt)?;
                    if genesis.as_ref() != &expected
                        || anchor.route() != genesis.route()
                        || anchor.position().index.get() <= 1
                        || cache.group_seed != Some(anchor.position().index.get())
                        || anchor.position().index > current.position().index
                        || anchor.position().term > current.position().term
                    {
                        return Err(LogError::WrongIdentity);
                    }
                }
                if genesis.recovery_request().is_some() {
                    if !genesis.is_recovery_genesis()
                        || !current.preserves_recovery(genesis)
                        || current.recovery_commitment().map_err(corrupt)?
                            != genesis.recovery_commitment().map_err(corrupt)?
                        || (current.recovery_activation().is_none()
                            && current.root() != genesis.root())
                    {
                        return Err(LogError::WrongIdentity);
                    }
                } else if !genesis.is_transfer_genesis() && genesis.as_ref() != &expected {
                    return Err(LogError::WrongIdentity);
                }
                Ok(())
            }
        }
    }

    /// Append the bytes that this record's `Serialize` gives. A group's
    /// record repeats its mapping.
    fn write_json(&self, json: &mut JsonWriter) -> serde_json::Result<()> {
        json.raw(r#"{"format":"#)
            .value(&self.format)?
            .raw(r#","key":"#)
            .value(&self.key)?
            .raw(r#","domain":"#)
            .value(&self.domain)?
            .raw(r#","history":{"cluster":"#)
            .bytes(&self.history.cluster)
            .raw(r#","namespace":"#)
            .bytes(&self.history.namespace)
            .raw(r#","group":"#)
            .bytes(&self.history.group)
            .raw(r#","incarnation":"#)
            .bytes(&self.history.incarnation)
            .raw(r#"},"application":"#);
        match &self.application {
            MappingApplication::SingleCell(_) => {
                json.value(&self.application)?;
            }
            MappingApplication::CellGroup(genesis) => {
                json.raw(r#"{"domain":"cell-group-1","state":"#);
                genesis.write_json(json)?;
                json.raw("}");
            }
            MappingApplication::SeededCellGroup { genesis, anchor } => {
                json.raw(r#"{"domain":"seeded-cell-group-1","state":{"genesis":"#);
                genesis.write_json(json)?;
                json.raw(r#","anchor":"#);
                anchor.write_json(json)?;
                json.raw("}}");
            }
        }
        json.raw(r#","member":"#)
            .value(&self.member)?
            .raw(r#","birth_digest":"#)
            .bytes(&self.birth_digest)
            .raw(r#","initial_conf":"#)
            .bytes(&self.initial_conf)
            .raw("}");
        Ok(())
    }

    pub fn catalog_key(&self) -> Result<Vec<u8>, LogError> {
        let scope = self.history.decode()?;
        let mut key = b"g:".to_vec();
        key.extend_from_slice(&scope.group.bytes());
        key.extend_from_slice(&scope.incarnation.bytes());
        Ok(key)
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "domain", content = "state", deny_unknown_fields)]
enum MappingApplication {
    #[serde(rename = "single-cell-1")]
    SingleCell(String),
    #[serde(rename = "cell-group-1")]
    CellGroup(Box<GroupManifest>),
    #[serde(rename = "seeded-cell-group-1")]
    SeededCellGroup {
        genesis: Box<GroupManifest>,
        anchor: Box<GroupManifest>,
    },
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
enum MappingDomain {
    #[serde(rename = "cellule-group-mapping-1")]
    Group,
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct PhysicalHistory {
    cluster: [u8; 16],
    namespace: [u8; 16],
    group: [u8; 16],
    incarnation: [u8; 16],
}

impl From<GroupHistory> for PhysicalHistory {
    fn from(history: GroupHistory) -> Self {
        Self {
            cluster: history.cluster.bytes(),
            namespace: history.namespace.bytes(),
            group: history.group.bytes(),
            incarnation: history.incarnation.bytes(),
        }
    }
}

impl PhysicalHistory {
    fn decode(&self) -> Result<GroupHistory, LogError> {
        Ok(GroupHistory {
            cluster: ClusterId::new(self.cluster).map_err(corrupt)?,
            namespace: NamespaceId::new(self.namespace).map_err(corrupt)?,
            group: GroupId::new(self.group).map_err(corrupt)?,
            incarnation: IncarnationId::new(self.incarnation).map_err(corrupt)?,
        })
    }
}

/// The stored shape of a group's state. [`encode_group`] gives the same bytes
/// as this type's `Serialize`, which only the tests use, to check exactly that.
#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
#[serde(deny_unknown_fields)]
pub(crate) struct GroupRecord {
    pub mapping: MappingRecord,
    pub hard_state: Vec<u8>,
    pub conf_state: Vec<u8>,
    pub membership: super::member_state::GroupMembership,
    pub snapshot: Vec<u8>,
    pub last_index: u64,
    pub applied_index: u64,
    pub applied_term: u64,
    pub application: ApplicationRecord,
}

// Explicit domains refuse the old bare-image record shape. This staged image
// variant is removed with legacy runtime consumers at the public hard cutover.
#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
#[serde(tag = "domain", content = "state", deny_unknown_fields)]
pub(crate) enum ApplicationRecord {
    #[serde(rename = "cellule-image-apply-1")]
    Image(Option<CommittedImage>),
    #[serde(rename = "cellule-group-apply-1")]
    Group(Box<GroupApplication>),
}

#[derive(Deserialize)]
#[cfg_attr(test, derive(Serialize))]
#[serde(deny_unknown_fields)]
pub(crate) struct GroupApplication {
    manifest: super::cell_groups::GroupManifest,
    // Required and local. A peer snapshot never changes this retention policy.
    archive_required: bool,
    // Required, local to this mapping/engine, and never snapshot payload.
    seed: LocalGroupSeed,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    local_park: Option<super::cell_groups::LocalParkRecord>,
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "state", rename_all = "snake_case", deny_unknown_fields)]
enum LocalGroupSeed {
    Absent,
    Installed { index: u64 },
}

impl LocalGroupSeed {
    fn new(index: Option<u64>) -> Self {
        index.map_or(Self::Absent, |index| Self::Installed { index })
    }

    fn index(&self) -> Option<u64> {
        match self {
            Self::Absent => None,
            Self::Installed { index } => Some(*index),
        }
    }
}

impl GroupRecord {
    #[cfg(test)]
    pub fn from_cache(mapping: MappingRecord, cache: &CachedGroup) -> Result<Self, LogError> {
        mapping.validate_cache(cache)?;
        Ok(Self {
            mapping,
            hard_state: cache.hard_state.write_to_bytes().map_err(corrupt)?,
            conf_state: cache.conf_state.write_to_bytes().map_err(corrupt)?,
            membership: cache.membership.clone(),
            snapshot: cache.snapshot.write_to_bytes().map_err(corrupt)?,
            last_index: cache.last_index(),
            applied_index: cache.applied.position.index.get(),
            applied_term: cache.applied.position.term.get(),
            application: match &cache.group_manifest {
                Some(marker) => ApplicationRecord::Group(Box::new(GroupApplication {
                    manifest: marker.clone(),
                    archive_required: cache.archive_required,
                    local_park: cache.local_park.clone(),
                    seed: LocalGroupSeed::new(cache.group_seed),
                })),
                None => ApplicationRecord::Image(cache.applied.image.clone()),
            },
        })
    }

    pub fn metadata_cache(&self) -> Result<CachedGroup, LogError> {
        if self.mapping.format != 1 {
            return Err(LogError::Corrupt("unsupported group marker".into()));
        }
        let (image, group_manifest, group_seed) = match &self.application {
            ApplicationRecord::Image(image) => (image.clone(), None, None),
            ApplicationRecord::Group(application) => {
                let marker = &application.manifest;
                let scope = self.mapping.history()?;
                if !marker.matches_group(&scope, self.mapping.birth_digest) {
                    return Err(LogError::WrongIdentity);
                }
                (None, Some(marker.clone()), application.seed.index())
            }
        };
        let snapshot = Snapshot::parse_from_bytes(&self.snapshot).map_err(corrupt)?;
        let checkpoint_manifest = group_manifest
            .as_ref()
            .map(|current| {
                super::cell_groups::checkpoint::persisted_marker(
                    &snapshot,
                    current,
                    &self.membership,
                )
            })
            .transpose()?
            .flatten();
        let cache = CachedGroup {
            archive_required: match &self.application {
                ApplicationRecord::Group(application) => application.archive_required,
                ApplicationRecord::Image(_) => false,
            },
            hard_state: HardState::parse_from_bytes(&self.hard_state).map_err(corrupt)?,
            conf_state: ConfState::parse_from_bytes(&self.conf_state).map_err(corrupt)?,
            membership: self.membership.clone(),
            snapshot,
            entries: Default::default(),
            group_manifest,
            recovery_genesis: self
                .mapping
                .recovery_genesis()
                .cloned()
                .map(std::sync::Arc::new),
            group_seed,
            seed_anchor: self.mapping.seed_anchor().cloned().map(std::sync::Arc::new),
            local_park: match &self.application {
                ApplicationRecord::Group(application) => application.local_park.clone(),
                ApplicationRecord::Image(_) => None,
            },
            manifest_pins: None,
            applied_root: None,
            checkpoint_manifest,
            applied: DurableApply {
                position: LogPosition {
                    index: LogIndex::new(self.applied_index),
                    term: Term::new(self.applied_term),
                },
                image,
            },
        };
        self.mapping.validate_cache(&cache)?;
        Ok(cache)
    }
}

pub(crate) fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, LogError> {
    bounded(serde_json::to_vec(value).map_err(corrupt)?)
}

/// Encode the [`GroupRecord`] of a cached state. Every log persist stores one
/// for each group it writes.
pub(crate) fn encode_group(
    mapping: &MappingRecord,
    cache: &CachedGroup,
) -> Result<Vec<u8>, LogError> {
    mapping.validate_cache(cache)?;
    let raft = RaftBytes {
        hard_state: cache.hard_state.write_to_bytes().map_err(corrupt)?,
        conf_state: cache.conf_state.write_to_bytes().map_err(corrupt)?,
        snapshot: cache.snapshot.write_to_bytes().map_err(corrupt)?,
    };
    // A stored byte takes up to four characters. The rest is mostly digests.
    let capacity = 4 * raft.snapshot.len() + 4 * 1024;
    let mut json = JsonWriter::new(Vec::with_capacity(capacity));
    write_group(&mut json, mapping, cache, &raft).map_err(corrupt)?;
    bounded(json.into_bytes())
}

struct RaftBytes {
    hard_state: Vec<u8>,
    conf_state: Vec<u8>,
    snapshot: Vec<u8>,
}

fn write_group(
    json: &mut JsonWriter,
    mapping: &MappingRecord,
    cache: &CachedGroup,
    raft: &RaftBytes,
) -> serde_json::Result<()> {
    json.raw(r#"{"mapping":"#);
    mapping.write_json(json)?;
    json.raw(r#","hard_state":"#)
        .bytes(&raft.hard_state)
        .raw(r#","conf_state":"#)
        .bytes(&raft.conf_state)
        .raw(r#","membership":"#)
        .value(&cache.membership)?
        .raw(r#","snapshot":"#)
        .bytes(&raft.snapshot)
        .raw(r#","last_index":"#)
        .value(&cache.last_index())?
        .raw(r#","applied_index":"#)
        .value(&cache.applied.position.index.get())?
        .raw(r#","applied_term":"#)
        .value(&cache.applied.position.term.get())?;
    match &cache.group_manifest {
        Some(marker) => {
            json.raw(r#","application":{"domain":"cellule-group-apply-1","state":{"manifest":"#);
            marker.write_json(json)?;
            json.raw(r#","archive_required":"#)
                .value(&cache.archive_required)?
                .raw(r#","seed":"#)
                .value(&LocalGroupSeed::new(cache.group_seed))?;
            if let Some(park) = &cache.local_park {
                json.raw(r#","local_park":"#).value(park)?;
            }
            json.raw("}}}");
        }
        None => {
            json.raw(r#","application":{"domain":"cellule-image-apply-1","state":"#)
                .value(&cache.applied.image)?
                .raw("}}");
        }
    }
    Ok(())
}

fn bounded(bytes: Vec<u8>) -> Result<Vec<u8>, LogError> {
    if bytes.len() > MAX_RECORD_BYTES {
        return Err(LogError::Overloaded);
    }
    Ok(bytes)
}

pub(crate) fn decode<T: for<'de> Deserialize<'de>>(bytes: &[u8]) -> Result<T, LogError> {
    if bytes.len() > MAX_RECORD_BYTES {
        return Err(LogError::Corrupt("oversized Raft metadata".into()));
    }
    serde_json::from_slice(bytes).map_err(corrupt)
}

pub(crate) fn corrupt(error: impl std::fmt::Display) -> LogError {
    LogError::Corrupt(error.to_string())
}

#[cfg(test)]
#[path = "records_seed_tests.rs"]
mod seed_tests;
