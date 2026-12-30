// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Durable storage views. Raft reads these bounded caches without disk I/O.

use super::cell_groups::{GroupManifest, ManifestPins, PreparedGroupManifest};
use super::entry_log::EntryLog;
use super::member_state::GroupMembership;
use super::storage::LogError;
use crate::raft::hosting::ImageCommitment;
use ::raft::prelude::{ConfState, Entry, EntryType, HardState, Snapshot};
use ::raft::{GetEntriesContext, RaftState, Storage, StorageError};
use cellule_logic::cell_group::GroupHistory;
use cellule_logic::consensus::{GroupScope, LogIndex, LogPosition, ReplicaIdentity, Term};
use protobuf::Message as _;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, PoisonError, RwLock, RwLockReadGuard, Weak};

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CommittedImage {
    pub name: String,
    pub commitment: ImageCommitment,
    pub length: u64,
    pub ltx_epoch: u64,
    pub txid: u64,
    pub checksum: u64,
    pub page_size: u32,
}

impl CommittedImage {
    pub(crate) fn validate(&self) -> Result<(), LogError> {
        if self.name.is_empty()
            || self.name.len() > 128
            || self.name == "."
            || self.name == ".."
            || !self
                .name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte))
            || self.length > cellule_ltx::stream_snapshot::MAX_IMAGE_BYTES
            || self.ltx_epoch == 0
            || !cellule_ltx::ltx::is_valid_page_size(self.page_size)
        {
            return Err(LogError::Invalid("invalid committed image marker".into()));
        }
        if let ImageCommitment::Extents(reference) = self.commitment {
            let encoded = 112 + 32 * self.length.div_ceil(cellule_ltx::internal::EXTENT_BYTES);
            if self.length == 0
                || self.txid == 0
                || !self.length.is_multiple_of(u64::from(self.page_size))
                || u64::from(reference.encoded_length()) != encoded
                || self.name != format!("{}.root", hex::encode(reference.root().bytes()))
            {
                return Err(LogError::Invalid("invalid extent image marker".into()));
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod applied_root_tests {
    use super::*;
    use cellule_logic::cell_group::{CellRange, GroupRoute, RouteEpoch};
    use cellule_logic::consensus::{ClusterId, GroupId, IncarnationId, NamespaceId};

    fn marker(index: u64) -> GroupManifest {
        let genesis = GroupManifest::genesis(GroupRoute {
            history: GroupHistory {
                cluster: ClusterId::new([1; 16]).unwrap(),
                namespace: NamespaceId::new([2; 16]).unwrap(),
                group: GroupId::new([3; 16]).unwrap(),
                incarnation: IncarnationId::new([4; 16]).unwrap(),
            },
            range: CellRange::all(),
            epoch: RouteEpoch::new(1).unwrap(),
            birth_digest: [5; 32],
            schema_digest: [6; 32],
        })
        .unwrap();
        let mut wire = serde_json::to_value(genesis).unwrap();
        wire["index"] = index.into();
        wire["term"] = 1.into();
        serde_json::from_value(wire).unwrap()
    }

    #[test]
    fn pending_append_is_private_and_read_once_across_sync() {
        let mut cache = genesis(ConfState {
            voters: vec![1, 2, 3],
            ..Default::default()
        });
        let entries = [2, 3, 4].map(|index| Entry {
            index,
            term: 1,
            ..Default::default()
        });
        cache.entries.append(&entries[..1]).unwrap();
        let durable = ConsensusStorage {
            appending: None,
            cache: Arc::new(RwLock::new(cache)),
            closed: Arc::new(AtomicBool::new(false)),
        };
        let mut leader = durable.clone();
        let mut pending = EntryLog::default();
        pending.append(&entries[1..]).unwrap();
        leader.appending = Some(pending);
        assert_eq!(durable.last_index().unwrap(), 2);
        assert!(durable.term(3).is_err());
        assert_eq!(leader.last_index().unwrap(), 4);
        assert_eq!(leader.term(3).unwrap(), 1);
        let read = |low, limit| {
            leader
                .entries(low, 5, limit, GetEntriesContext::empty(false))
                .unwrap()
        };
        assert_eq!(read(2, u64::MAX), entries);
        assert_eq!(read(3, 0), entries[1..2]);
        // The first write lands while its successor is still private.
        durable
            .cache
            .write()
            .unwrap()
            .entries
            .append(&entries[1..2])
            .unwrap();
        assert_eq!(durable.last_index().unwrap(), 3);
        assert!(durable.term(4).is_err());
        assert_eq!(leader.last_index().unwrap(), 4);
        assert_eq!(read(2, u64::MAX), entries);
        // Engine publication can precede delivery of the sync completion.
        durable
            .cache
            .write()
            .unwrap()
            .entries
            .append(&entries[2..])
            .unwrap();
        assert_eq!(read(2, u64::MAX), entries);
        assert_eq!(read(4, u64::MAX), entries[2..]);
        leader.appending = None;
        assert_eq!(leader.last_index().unwrap(), 4);
    }

    #[test]
    fn serving_view_follows_applied_root_until_durable_root_catches_up() {
        let mut cache = genesis(ConfState {
            voters: vec![1],
            ..Default::default()
        });
        cache.group_manifest = Some(marker(1));
        assert_eq!(cache.serving_manifest(), Some(&marker(1)));
        assert!(cache.serving_pins().is_none());
        assert_eq!(cache.serving_commit(), 1);

        cache.applied_root = Some(AppliedRoot {
            marker: marker(3),
            pins: ManifestPins::default(),
            replicated: None,
            commit: 4,
            settling: None,
        });
        assert_eq!(cache.serving_manifest(), Some(&marker(3)));
        assert!(cache.serving_pins().is_some());
        assert_eq!(cache.serving_commit(), 4);
        cache.hard_state.commit = 5;
        assert_eq!(cache.serving_commit(), 5);

        cache.applied.position.index = LogIndex::new(2);
        cache.retire_applied_root();
        assert_eq!(cache.serving_manifest(), Some(&marker(3)));

        cache.applied.position.index = LogIndex::new(3);
        cache.group_manifest = Some(marker(3));
        cache.retire_applied_root();
        assert!(cache.applied_root.is_none());
        assert_eq!(cache.serving_manifest(), Some(&marker(3)));
        assert!(cache.serving_pins().is_none());
        assert_eq!(cache.serving_commit(), 5);
    }

    #[test]
    fn a_later_applied_root_outlives_the_write_of_an_earlier_one() {
        let applied = |index, settling: Option<u64>| AppliedRoot {
            marker: marker(index),
            pins: ManifestPins::default(),
            replicated: None,
            commit: index,
            settling: settling.map(marker),
        };
        let mut cache = genesis(ConfState {
            voters: vec![1],
            ..Default::default()
        });
        cache.group_manifest = Some(marker(1));
        // The engine write of root 3 started before root 5 was applied.
        cache.applied_root = Some(applied(3, Some(3)));
        let mut next = cache.clone();
        next.applied.position.index = LogIndex::new(3);
        next.group_manifest = Some(marker(3));
        next.retire_applied_root();
        assert!(next.applied_root.is_none());

        next.keep_applied_root(Some(applied(5, Some(3))));
        assert_eq!(next.serving_manifest(), Some(&marker(5)));
        assert!(next
            .applied_root
            .as_ref()
            .is_some_and(|root| root.settling.is_none()));

        // A durable root at or past the served one replaces it.
        next.applied.position.index = LogIndex::new(5);
        next.group_manifest = Some(marker(5));
        next.keep_applied_root(Some(applied(5, None)));
        assert!(next.applied_root.is_none());
        assert_eq!(next.serving_manifest(), Some(&marker(5)));
    }

    #[test]
    fn a_change_to_anything_that_the_checkpoint_check_reads_repeats_it() {
        let conf = |voters| ConfState {
            voters,
            ..Default::default()
        };
        let mut cache = genesis(conf(vec![1]));
        cache.group_manifest = Some(marker(5));
        assert!(!cache.keeps_checkpoint(&cache), "there is no checkpoint");
        cache.checkpoint_manifest = Some(marker(3));
        cache.snapshot.data = vec![1, 2, 3].into();

        let keeps = |change: &dyn Fn(&mut CachedGroup)| {
            let mut next = cache.clone();
            change(&mut next);
            next.keeps_checkpoint(&cache)
        };
        assert!(keeps(&|next| next.hard_state.commit = 9));
        assert!(keeps(&|next| next.group_manifest = Some(marker(7))));
        assert!(!keeps(&|next| next.group_manifest = Some(marker(4))));
        assert!(!keeps(&|next| next.group_manifest = None));
        assert!(!keeps(&|next| next.checkpoint_manifest = Some(marker(4))));
        assert!(!keeps(&|next| next.checkpoint_manifest = None));
        assert!(!keeps(&|next| next.snapshot.data = vec![1, 2, 4].into()));
        assert!(!keeps(&|next| next.snapshot.mut_metadata().index += 1));
        assert!(!keeps(&|next| {
            next.membership = GroupMembership::initial(&conf(vec![1, 2]))
        }));
    }
}

#[cfg(test)]
mod image_limit_tests {
    use super::*;

    #[test]
    fn durable_marker_accepts_decimal_quota_but_not_a_page_beyond_it() {
        let mut image = CommittedImage {
            name: "verified.sqlite".into(),
            commitment: [9; 32].into(),
            length: 10_000_000_000 / 4096 * 4096,
            ltx_epoch: 1,
            txid: 1,
            checksum: 0,
            page_size: 4096,
        };
        assert!(image.validate().is_ok());
        image.length += 4096;
        assert!(image.validate().is_err());
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DurableApply {
    pub position: LogPosition,
    /// None denotes the canonical empty state before the schema command.
    pub image: Option<CommittedImage>,
}

#[derive(Clone, Debug)]
pub enum SnapshotChange {
    /// A verified local snapshot; retain entries beyond its included index.
    Checkpoint(Snapshot),
    /// A complete receiver-local cell-group closure. Its producer supplies no
    /// Raft authority; the consensus owner must bind this to its snapshot effect.
    CellGroup(super::cell_groups::PreparedCellGroupCheckpoint),
    /// A captured exact local applied cut; retains all later entries and state.
    CellGroupCheckpoint(super::cell_groups::PreparedLocalCellGroupCheckpoint),
    /// A verified incoming snapshot and its already durable state image.
    Install {
        snapshot: Snapshot,
        applied: DurableApply,
    },
}

#[derive(Clone)]
pub struct GroupWrite<S = GroupScope> {
    pub(crate) log_reservations:
        BTreeMap<u64, Arc<super::cell_groups::log_retention::LogReservation>>,
    pub(crate) require_archive:
        Option<Arc<super::cell_groups::archive_compaction::ArchiveActivation>>,
    pub(crate) checkpoint_admission:
        Option<Arc<super::cell_groups::archive_compaction::ArchiveCompactionAdmission>>,
    pub(crate) consensus_pin: Option<Arc<dyn Send + Sync>>,
    pub(crate) seed_grant: Option<Arc<super::transport::CellGroupSeedGrant>>,
    pub(crate) local_park: Option<super::cell_groups::LocalParkChange>,
    pub group: GroupLog<S>,
    pub entries: Vec<Entry>,
    pub hard_state: Option<HardState>,
    pub conf_state: Option<ConfState>,
    pub membership: Option<GroupMembership>,
    pub applied: Option<DurableApply>,
    pub group_manifest: Option<PreparedGroupManifest>,
    pub snapshot: Option<SnapshotChange>,
}

impl<S: Clone> GroupWrite<S> {
    pub fn new(group: &GroupLog<S>) -> Self {
        Self {
            log_reservations: BTreeMap::new(),
            require_archive: None,
            checkpoint_admission: None,
            consensus_pin: None,
            seed_grant: None,
            local_park: None,
            group: group.clone(),
            entries: Vec::new(),
            hard_state: None,
            conf_state: None,
            membership: None,
            applied: None,
            group_manifest: None,
            snapshot: None,
        }
    }

    pub(crate) fn prepared_group_manifest(&self) -> Option<&PreparedGroupManifest> {
        self.group_manifest
            .as_ref()
            .or_else(|| match &self.snapshot {
                Some(SnapshotChange::CellGroup(prepared)) => Some(prepared.root()),
                Some(SnapshotChange::CellGroupCheckpoint(prepared)) => Some(prepared.root()),
                _ => None,
            })
    }

    pub(crate) fn estimated_bytes(&self) -> Result<usize, LogError> {
        // Every persistence rewrites cached metadata, even for a tiny update.
        // This cost observation follows durable cache publication; it is not
        // serving authority. Framing and decimal index growth fit the per-item
        // allowance, with the root fence charged once by the request owner.
        let mut bytes = self
            .group
            .metadata_bytes
            .load(Ordering::Acquire)
            .max(1024)
            .checked_add(64)
            .ok_or(LogError::Overloaded)?;
        if let Some(hard) = &self.hard_state {
            bytes = bytes
                .checked_add(
                    (hard.compute_size() as usize)
                        .checked_mul(4)
                        .ok_or(LogError::Overloaded)?,
                )
                .ok_or(LogError::Overloaded)?;
        }
        for entry in &self.entries {
            bytes = bytes
                .checked_add(entry.compute_size() as usize + 128)
                .ok_or(LogError::Overloaded)?;
        }
        if let Some(snapshot) = &self.snapshot {
            let snapshot = match snapshot {
                SnapshotChange::Checkpoint(s) | SnapshotChange::Install { snapshot: s, .. } => s,
                SnapshotChange::CellGroup(prepared) => prepared.snapshot(),
                SnapshotChange::CellGroupCheckpoint(prepared) => prepared.snapshot(),
            };
            if snapshot.compute_size() > 64 * 1024 {
                return Err(LogError::Overloaded);
            }
            bytes = bytes
                .checked_add(
                    (snapshot.compute_size() as usize)
                        .checked_mul(4)
                        .ok_or(LogError::Overloaded)?,
                )
                .ok_or(LogError::Overloaded)?;
        }
        if let Some(conf) = &self.conf_state {
            if conf.compute_size() > 16 * 1024 {
                return Err(LogError::Overloaded);
            }
            bytes = bytes
                .checked_add(
                    (conf.compute_size() as usize)
                        .checked_mul(4)
                        .ok_or(LogError::Overloaded)?,
                )
                .ok_or(LogError::Overloaded)?;
        }
        // Protobuf byte vectors become JSON arrays in GroupRecord: one byte
        // can occupy four encoded bytes. Image values are already structured
        // JSON; validate their small bounds before measuring the new value.
        let installed = match &self.snapshot {
            Some(SnapshotChange::Install { applied, .. }) => Some(applied),
            _ => None,
        };
        for applied in self.applied.iter().chain(installed) {
            if let Some(image) = &applied.image {
                image.validate()?;
                bytes = bytes
                    .checked_add(super::records::encode(image)?.len())
                    .ok_or(LogError::Overloaded)?;
            }
        }
        if let Some(membership) = &self.membership {
            bytes = bytes
                .checked_add(membership.reserved_bytes())
                .ok_or(LogError::Overloaded)?;
        }
        if let Some(manifest) = self.prepared_group_manifest() {
            bytes = bytes
                .checked_add(16 * 1024 + manifest.reserved_bytes())
                .ok_or(LogError::Overloaded)?;
        }
        use super::cell_groups::LocalParkChange;
        if let Some(LocalParkChange::Certify(certificate) | LocalParkChange::Park(certificate)) =
            &self.local_park
        {
            bytes = bytes
                .checked_add(certificate.reserved_bytes())
                .ok_or(LogError::Overloaded)?;
        }
        Ok(bytes)
    }
}

/// Engine-owned storage handle. `GroupHistory` is the cell-group scope;
/// `GroupScope` remains only for the staged single-cell application adapter.
/// The engine rejects mixed application domains and never casts between them.
#[derive(Clone)]
pub struct GroupLog<S = GroupScope> {
    pub(crate) reclaimed: Arc<AtomicBool>,
    pub(crate) archive_compaction: Arc<super::cell_groups::archive_compaction::ArchiveCompaction>,
    pub(crate) consensus_claimed: Arc<AtomicBool>,
    pub(crate) leadership: Arc<Leadership>,
    pub(crate) leader_advice: Arc<super::leader_advice::SharedAdvice>,
    /// This replica applies ordinary mutations in memory and writes their
    /// images later, so a verified proposal needs no image of its own.
    pub(crate) defers_images: Arc<AtomicBool>,
    pub(crate) scratch_directory: std::path::PathBuf,
    pub(crate) snapshot_scratch: cellule_ltx::stream_snapshot::ScratchPool,
    pub(crate) filesystem: Arc<dyn cellule_ltx::FileSystem>,
    pub(crate) key: u64,
    pub(crate) birth_digest: [u8; 32],
    pub(crate) identity: ReplicaIdentity<S>,
    pub(crate) owner: Arc<()>,
    pub(crate) closed: Arc<AtomicBool>,
    pub(crate) cache: Arc<RwLock<CachedGroup>>,
    pub(crate) cache_revision: Arc<AtomicU64>,
    pub(crate) metadata_bytes: Arc<AtomicUsize>,
}

/// Where readers outside a group's owner find the fence of its leadership.
/// They take it only under this lock, and the owner counts and withdraws it
/// under the same lock, so its count of outstanding authorities stays exact.
#[derive(Default)]
pub(crate) struct Leadership {
    fence: RwLock<Weak<AtomicU64>>,
    /// Whether the owner's last turn left no committed entry unapplied.
    caught_up: AtomicBool,
}

impl Leadership {
    pub(crate) fn publish(&self, fence: &Arc<AtomicU64>) {
        let fence = Arc::downgrade(fence);
        *self.fence.write().unwrap_or_else(PoisonError::into_inner) = fence;
    }

    pub(crate) fn set_caught_up(&self, caught_up: bool) {
        self.caught_up.store(caught_up, Ordering::Release);
    }

    /// Stop handing out `fence` if no authority pins it, and say whether that
    /// was so. Readers find nothing until the owner publishes a fence again.
    pub(crate) fn withdraw(&self, fence: &Arc<AtomicU64>) -> bool {
        let mut published = self.fence.write().unwrap_or_else(PoisonError::into_inner);
        let unpinned = Arc::strong_count(fence) == 1;
        if unpinned {
            *published = Weak::new();
        }
        unpinned
    }

    /// The fence and its term, while this replica leads, may execute and has
    /// applied what it committed.
    pub(crate) fn current(&self) -> Option<(Arc<AtomicU64>, Term)> {
        if !self.caught_up.load(Ordering::Acquire) {
            return None;
        }
        let published = self.fence.read().unwrap_or_else(PoisonError::into_inner);
        let fence = published.upgrade()?;
        let term = fence.load(Ordering::Acquire);
        (term != 0).then(|| (fence, Term::new(term)))
    }
}

impl<S: std::fmt::Debug> std::fmt::Debug for GroupLog<S> {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("GroupLog")
            .field("key", &self.key)
            .field("identity", &self.identity)
            .finish()
    }
}

impl<S> GroupLog<S> {
    /// Only the physical engine close owner may detach derived cache pins.
    /// Independent readers retain their own pins until their physical work exits.
    fn release_closed_pins(&self) -> Result<(), LogError> {
        if !self.closed.load(Ordering::Acquire) {
            return Err(LogError::Invalid("live manifest-pin release".into()));
        }
        match self.cache.write() {
            Ok(mut cache) => {
                cache.manifest_pins.take();
                cache.applied_root.take();
                Ok(())
            }
            Err(error) => {
                let mut cache = error.into_inner();
                cache.manifest_pins.take();
                cache.applied_root.take();
                Err(LogError::Corrupt("closed group cache poisoned".into()))
            }
        }
    }

    /// Serve a successor of `base`, the current serving root, before its engine
    /// write. Every entry between them must be committed, cached and ordinary;
    /// a later flush persists this root or one after it, and replay from the
    /// durable root after a crash reproduces it exactly.
    pub(crate) fn publish_applied(
        &self,
        base: &GroupManifest,
        prepared: &PreparedGroupManifest,
        commit: u64,
        replicated: Option<&EntryLog>,
    ) -> Result<(), LogError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(LogError::Closed);
        }
        let mut cache = self
            .cache
            .write()
            .map_err(|_| LogError::Corrupt("group cache poisoned".into()))?;
        let marker = prepared.marker();
        let index = marker.position().index.get();
        let commit = commit.max(cache.hard_state.commit);
        let serving = cache
            .serving_manifest()
            .ok_or_else(|| LogError::Invalid("applied root lacks a durable root".into()))?;
        let first = serving.position().index.get() + 1;
        if !Arc::ptr_eq(&prepared.engine_owner, &self.owner)
            || base != serving
            || first > index
            || (first == index && prepared.base.as_ref() != Some(serving))
            || marker.route() != serving.route()
            || index > commit
            || index == u64::MAX
        {
            return Err(LogError::Invalid("applied root binding".into()));
        }
        // A leader can have one current-term, quorum-committed suffix in
        // Raft's private cache while the local write is in flight. The engine
        // may already have published the same entries before taking this lock.
        let replicated = replicated.filter(|_| cache.last_index() < index);
        let covered = match replicated {
            Some(log) => {
                cache.last_index() < first
                    && cache.hard_state.term == marker.position().term.get()
                    && log
                        .first()
                        .is_some_and(|entry| entry.index <= cache.last_index() + 1)
                    && log
                        .range(0, cache.last_index() + 1)
                        .all(|entry| cache.entries.get(&entry.index) == Some(entry))
                    && log.last().is_some_and(|entry| entry.index >= index)
                    && log.range(first, index + 1).all(|entry| {
                        entry.term == cache.hard_state.term
                            && entry.get_entry_type() == EntryType::EntryNormal
                    })
            }
            None => {
                cache.term(index) == Some(marker.position().term.get())
                    && cache.ordinary_entries(first..=index)
            }
        };
        if !covered {
            return Err(LogError::Invalid("applied root log coverage".into()));
        }
        let settling = cache
            .applied_root
            .take()
            .and_then(|previous| previous.settling);
        cache.applied_root = Some(AppliedRoot {
            marker: marker.clone(),
            pins: prepared.images.clone(),
            replicated: replicated.cloned(),
            commit,
            settling,
        });
        Ok(())
    }

    /// Let the engine write exactly this served root later, even after newer
    /// entries have moved the serving root past it.
    pub(crate) fn settle_applied(&self, root: &GroupManifest) -> Result<(), LogError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(LogError::Closed);
        }
        let mut cache = self
            .cache
            .write()
            .map_err(|_| LogError::Corrupt("group cache poisoned".into()))?;
        let applied = cache
            .applied_root
            .as_mut()
            .filter(|applied| applied.marker == *root)
            .ok_or_else(|| LogError::Invalid("settling root is not served".into()))?;
        applied.settling = Some(root.clone());
        Ok(())
    }

    pub(crate) fn log_retention(
        &self,
    ) -> Option<&Arc<super::cell_groups::log_retention::GroupLogRetention>> {
        self.archive_compaction.log_retention.as_ref()
    }

    pub fn identity(&self) -> &ReplicaIdentity<S> {
        &self.identity
    }

    pub fn numeric_key(&self) -> u64 {
        self.key
    }

    pub fn applied(&self) -> Result<DurableApply, LogError> {
        let cache = self.read()?;
        if cache.group_manifest.is_some() {
            return Err(LogError::Invalid(
                "cell-group root requires complete-manifest recovery".into(),
            ));
        }
        Ok(cache.applied.clone())
    }

    /// Immutable mapping metadata, shared by the engine cache. This observation
    /// grants neither complete physical recovery nor startup authority.
    pub(crate) fn recovery_genesis(&self) -> Result<Option<Arc<GroupManifest>>, LogError> {
        Ok(self.read()?.recovery_genesis.clone())
    }

    /// Engine-selected metadata only. Reverify every page/image before admission.
    pub fn group_manifest(&self) -> Result<Option<GroupManifest>, LogError> {
        Ok(self.read()?.group_manifest.clone())
    }

    /// Metadata only; startup must recover this older closure as well as the
    /// applied root before any collection or snapshot service can begin.
    pub fn checkpoint_manifest(&self) -> Result<Option<GroupManifest>, LogError> {
        Ok(self.read()?.checkpoint_manifest.clone())
    }

    /// Last synced bindings for this group history. This observation alone is
    /// neither a fresh-member seeding capability nor proof of live quorum.
    pub fn membership(&self) -> Result<GroupMembership, LogError> {
        Ok(self.read()?.membership.clone())
    }

    /// Invalidate derived accounting after synced cache publication. This is
    /// local to this cache instance, not a transferable durability proof.
    pub(crate) fn cache_revision(&self) -> Result<u64, LogError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(LogError::Closed);
        }
        if self.reclaimed.load(Ordering::Acquire) {
            return Err(LogError::NotFound);
        }
        if self.cache.is_poisoned() {
            self.closed.store(true, Ordering::Release);
            return Err(LogError::Corrupt("Raft cache lock poisoned".into()));
        }
        Ok(self.cache_revision.load(Ordering::Acquire))
    }

    pub(crate) fn read(&self) -> Result<RwLockReadGuard<'_, CachedGroup>, LogError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(LogError::Closed);
        }
        if self.reclaimed.load(Ordering::Acquire) {
            return Err(LogError::NotFound);
        }
        self.cache.read().map_err(|_| {
            self.closed.store(true, Ordering::Release);
            LogError::Corrupt("Raft cache lock poisoned".into())
        })
    }
}

/// One engine catalog, with explicit staged application domains. A caller must
/// select the right handle type; enumeration never silently skips another kind.
#[derive(Clone)]
pub(crate) enum StoredGroup {
    Cell(GroupLog),
    Cells(GroupLog<GroupHistory>),
}

impl StoredGroup {
    pub(crate) fn release_closed_pins(&self) -> Result<(), LogError> {
        match self {
            Self::Cell(group) => group.release_closed_pins(),
            Self::Cells(group) => group.release_closed_pins(),
        }
    }

    pub(crate) fn as_cell(&self) -> Result<&GroupLog, LogError> {
        match self {
            Self::Cell(group) => Ok(group),
            Self::Cells(_) => Err(LogError::WrongIdentity),
        }
    }

    pub(crate) fn as_cells(&self) -> Result<&GroupLog<GroupHistory>, LogError> {
        match self {
            Self::Cells(group) => Ok(group),
            Self::Cell(_) => Err(LogError::WrongIdentity),
        }
    }

    pub(crate) fn history(&self) -> GroupHistory {
        match self {
            Self::Cell(group) => GroupHistory::from(&group.identity.scope),
            Self::Cells(group) => group.identity.scope,
        }
    }

    pub(crate) fn is_cells(&self) -> bool {
        matches!(self, Self::Cells(_))
    }
}

fn raft_error(error: LogError) -> ::raft::Error {
    ::raft::Error::Store(StorageError::Other(Box::new(error)))
}

/// Mechanical Raft lookups may finish against the last durable cache while an
/// engine closes. This private view cannot establish an application proof.
#[derive(Clone)]
pub(crate) struct ConsensusStorage {
    /// RawNode alone can read this admitted append before its sync. It
    /// never changes the engine's persisted index or recovery view.
    pub(crate) appending: Option<EntryLog>,
    cache: Arc<RwLock<CachedGroup>>,
    closed: Arc<AtomicBool>,
}

impl ConsensusStorage {
    fn read(&self) -> Result<RwLockReadGuard<'_, CachedGroup>, LogError> {
        self.cache.read().map_err(|_| {
            self.closed.store(true, Ordering::Release);
            LogError::Corrupt("Raft cache lock poisoned".into())
        })
    }
}

impl<S> GroupLog<S> {
    pub(crate) fn consensus_storage(&self) -> ConsensusStorage {
        ConsensusStorage {
            appending: None,
            cache: self.cache.clone(),
            closed: self.closed.clone(),
        }
    }

    fn checked_storage(&self) -> ::raft::Result<ConsensusStorage> {
        drop(self.read().map_err(raft_error)?);
        Ok(self.consensus_storage())
    }
}

impl<S> Storage for GroupLog<S> {
    fn initial_state(&self) -> ::raft::Result<RaftState> {
        self.checked_storage()?.initial_state()
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        context: GetEntriesContext,
    ) -> ::raft::Result<Vec<Entry>> {
        self.checked_storage()?
            .entries(low, high, max_size, context)
    }

    fn term(&self, index: u64) -> ::raft::Result<u64> {
        self.checked_storage()?.term(index)
    }

    fn first_index(&self) -> ::raft::Result<u64> {
        self.checked_storage()?.first_index()
    }

    fn last_index(&self) -> ::raft::Result<u64> {
        self.checked_storage()?.last_index()
    }

    fn snapshot(&self, request_index: u64, to: u64) -> ::raft::Result<Snapshot> {
        self.checked_storage()?.snapshot(request_index, to)
    }
}

impl Storage for ConsensusStorage {
    fn initial_state(&self) -> ::raft::Result<RaftState> {
        let cache = self.read().map_err(raft_error)?;
        Ok(RaftState::new(
            cache.hard_state.clone(),
            cache.conf_state.clone(),
        ))
    }

    fn entries(
        &self,
        low: u64,
        high: u64,
        max_size: impl Into<Option<u64>>,
        _context: GetEntriesContext,
    ) -> ::raft::Result<Vec<Entry>> {
        let cache = self.read().map_err(raft_error)?;
        if low < cache.first_index() {
            return Err(StorageError::Compacted.into());
        }
        let suffix = self.appending.as_ref();
        let last = suffix
            .and_then(EntryLog::last)
            .map_or_else(|| cache.last_index(), |entry| entry.index);
        if low > high || high > last.saturating_add(1) {
            return Err(StorageError::Unavailable.into());
        }
        let maximum = max_size.into().unwrap_or(u64::MAX);
        let mut bytes = 0_u64;
        let mut entries = Vec::new();
        let split = suffix
            .and_then(EntryLog::first)
            .map_or(high, |entry| high.min(entry.index));
        for entry in cache
            .entries
            .range(low, split)
            .chain(suffix.into_iter().flat_map(|log| log.range(low, high)))
        {
            let next = bytes.saturating_add(entry.compute_size() as u64);
            if !entries.is_empty() && next > maximum {
                break;
            }
            entries.push(entry.clone());
            bytes = next;
        }
        Ok(entries)
    }

    fn term(&self, index: u64) -> ::raft::Result<u64> {
        let cache = self.read().map_err(raft_error)?;
        if index < cache.snapshot.get_metadata().index {
            return Err(StorageError::Compacted.into());
        }
        self.appending
            .as_ref()
            .and_then(|log| log.get(&index))
            .map(|entry| entry.term)
            .or_else(|| cache.term(index))
            .ok_or_else(|| StorageError::Unavailable.into())
    }

    fn first_index(&self) -> ::raft::Result<u64> {
        Ok(self.read().map_err(raft_error)?.first_index())
    }

    fn last_index(&self) -> ::raft::Result<u64> {
        let cache = self.read().map_err(raft_error)?;
        Ok(self
            .appending
            .as_ref()
            .and_then(EntryLog::last)
            .map_or_else(|| cache.last_index(), |entry| entry.index))
    }

    fn snapshot(&self, request_index: u64, _to: u64) -> ::raft::Result<Snapshot> {
        let cache = self.read().map_err(raft_error)?;
        if cache.snapshot.get_metadata().index < request_index {
            return Err(StorageError::SnapshotTemporarilyUnavailable.into());
        }
        Ok(cache.snapshot.clone())
    }
}

#[derive(Clone)]
pub(crate) struct CachedGroup {
    pub archive_required: bool,
    pub hard_state: HardState,
    pub conf_state: ConfState,
    pub membership: GroupMembership,
    pub snapshot: Snapshot,
    pub entries: EntryLog,
    pub applied: DurableApply,
    pub group_manifest: Option<GroupManifest>,
    /// Derived from the immutable mapping; never supplied by a write/snapshot.
    pub recovery_genesis: Option<Arc<GroupManifest>>,
    pub manifest_pins: Option<ManifestPins>,
    /// The owner's applied root while it is ahead of the durable one. Serving
    /// checks read it through the `serving_*` accessors; checkpoints, archive,
    /// compaction and recovery keep using the durable fields.
    pub applied_root: Option<AppliedRoot>,
    pub checkpoint_manifest: Option<GroupManifest>,
    /// Local receipt; never imported from another node's checkpoint.
    pub group_seed: Option<u64>,
    /// Immutable first-seed lineage, recovered from the atomic local mapping.
    /// Historical metadata only: no image pins, serving or archive authority.
    pub seed_anchor: Option<Arc<GroupManifest>>,
    pub(crate) local_park: Option<super::cell_groups::LocalParkRecord>,
}

/// A root applied from committed ordinary mutations but not yet persisted.
/// Replaying those entries from the durable root reproduces it exactly.
#[derive(Clone)]
pub(crate) struct AppliedRoot {
    /// Exact committed bytes for receipt reconciliation until local sync.
    replicated: Option<EntryLog>,
    pub marker: GroupManifest,
    pub pins: ManifestPins,
    /// The Raft commit index the owner had observed, at least the marker's.
    pub commit: u64,
    /// An earlier served root whose files are being written, so that the
    /// engine can still select it.
    pub settling: Option<GroupManifest>,
}

impl CachedGroup {
    /// The root that serves reads and receipts: the applied root when one is
    /// ahead, otherwise the durable root.
    pub(crate) fn serving_manifest(&self) -> Option<&GroupManifest> {
        self.applied_root
            .as_ref()
            .map(|root| &root.marker)
            .or(self.group_manifest.as_ref())
    }

    pub(crate) fn serving_pins(&self) -> Option<&ManifestPins> {
        self.applied_root
            .as_ref()
            .map(|root| &root.pins)
            .or(self.manifest_pins.as_ref())
    }

    /// Whether every one of these log entries is cached and ordinary.
    fn ordinary_entries(&self, indices: std::ops::RangeInclusive<u64>) -> bool {
        let mut next = *indices.start();
        let end = *indices.end();
        for entry in self.entries.range(next, end.saturating_add(1)) {
            if entry.index != next || entry.get_entry_type() != EntryType::EntryNormal {
                return false;
            }
            next += 1;
        }
        next == end + 1
    }

    /// Only for comparing a frozen writer with the selected committed mutation.
    pub(crate) fn serving_entry(&self, index: u64) -> Option<&Entry> {
        self.entries
            .get(&index)
            .or_else(|| self.applied_root.as_ref()?.replicated.as_ref()?.get(&index))
    }

    /// The commit index known to cover the serving root.
    pub(crate) fn serving_commit(&self) -> u64 {
        self.applied_root
            .as_ref()
            .map_or(self.hard_state.commit, |root| {
                root.commit.max(self.hard_state.commit)
            })
    }

    /// Drop an applied root that the durable root has caught up with.
    fn retire_applied_root(&mut self) {
        let durable = self.applied.position.index;
        if let Some(root) = self
            .applied_root
            .take_if(|root| root.marker.position().index <= durable)
        {
            drop(root);
        } else if let Some(root) = &mut self.applied_root {
            root.settling
                .take_if(|settling| settling.position().index <= durable);
        }
    }

    /// Keep the root served when this write's cache was published. It may be
    /// newer than the one this cache was prepared from.
    pub(crate) fn keep_applied_root(&mut self, live: Option<AppliedRoot>) {
        self.applied_root = live;
        self.retire_applied_root();
        let last = self.last_index();
        if let Some(root) = &mut self.applied_root {
            if root.marker.position().index.get() <= last {
                root.replicated = None;
            }
        }
    }

    /// Advance a verified image view across durable protocol-only entries. The
    /// complete marker must remain identical; an older or uncommitted position
    /// cannot relabel this image. The caller already owns its verified pin.
    pub(crate) fn coherent_image_position(
        &self,
        image: &CommittedImage,
        position: LogPosition,
    ) -> Option<LogPosition> {
        let applied = &self.applied;
        (applied.image.as_ref() == Some(image)
            && applied.position.index >= position.index
            && applied.position.term >= position.term
            && (applied.position.index != position.index || applied.position.term == position.term)
            && applied.position.index.get() <= self.hard_state.commit)
            .then_some(applied.position)
    }

    pub fn first_index(&self) -> u64 {
        self.snapshot.get_metadata().index + 1
    }

    pub fn last_index(&self) -> u64 {
        self.entries
            .last()
            .map_or(self.snapshot.get_metadata().index, |entry| entry.index)
    }

    pub fn term(&self, index: u64) -> Option<u64> {
        if index == self.snapshot.get_metadata().index {
            return Some(self.snapshot.get_metadata().term);
        }
        self.entries.get(&index).map(|entry| entry.term)
    }

    pub fn bytes(&self) -> usize {
        1024 + self.group_manifest.as_ref().map_or(0, |m| {
            16 * 1024
                + self.manifest_pins.as_ref().map_or(
                    ManifestPins::maximum_bytes(m.root().cells()),
                    ManifestPins::reserved_bytes,
                )
        }) + self.checkpoint_manifest.as_ref().map_or(0, |m| {
            16 * 1024 + ManifestPins::maximum_bytes(m.root().cells())
        }) + self.seed_anchor.as_ref().map_or(0, |_| 32 * 1024)
            + self.membership.reserved_bytes()
            + self
                .local_park
                .as_ref()
                .map_or(0, |park| park.reserved_bytes())
            + self.snapshot.compute_size() as usize
            + self.conf_state.compute_size() as usize
            + self.entries.bytes()
    }

    pub fn validate(&self, max_entries: usize) -> Result<(), LogError> {
        self.validate_after(None, max_entries)
    }

    /// Whether a check of this state's checkpoint against `previous` would read
    /// what the last one read. Such a state passed it, and its root only moves
    /// forward from there, so the header need not be decoded at every write.
    fn keeps_checkpoint(&self, previous: &Self) -> bool {
        self.checkpoint_manifest.is_some()
            && self.checkpoint_manifest == previous.checkpoint_manifest
            && self.snapshot == previous.snapshot
            && self.membership == previous.membership
            && self
                .group_manifest
                .as_ref()
                .zip(previous.group_manifest.as_ref())
                .is_some_and(|(next, old)| {
                    next.route() == old.route() && next.position().index >= old.position().index
                })
    }

    /// Validate a state that `previous`, itself a valid one, changed into.
    fn validate_after(&self, previous: Option<&Self>, max_entries: usize) -> Result<(), LogError> {
        self.validate_local_park()?;
        if self.archive_required && self.group_manifest.is_none() {
            return Err(LogError::Corrupt(
                "archive requirement without cell group".into(),
            ));
        }
        if self.group_seed.is_some_and(|index| {
            index <= 1 || index > self.applied.position.index.get() || self.group_manifest.is_none()
        }) {
            return Err(LogError::Corrupt("invalid local group seed receipt".into()));
        }
        if self.group_seed != self.seed_anchor.as_ref().map(|a| a.position().index.get()) {
            return Err(LogError::Corrupt(
                "group seed lacks immutable lineage anchor".into(),
            ));
        }
        if let Some(anchor) = &self.seed_anchor {
            anchor
                .check()
                .map_err(|e| LogError::Corrupt(e.to_string()))?;
            let current = self
                .group_manifest
                .as_ref()
                .ok_or_else(|| LogError::Corrupt("seed anchor without group root".into()))?;
            if anchor.route() != current.route()
                || anchor.position().index > current.position().index
                || anchor.position().term > current.position().term
                || self.snapshot.get_metadata().index < anchor.position().index.get()
                || !current.preserves_transfer(anchor)
                || !current.preserves_recovery(anchor)
            {
                return Err(LogError::Corrupt("seed lineage changed".into()));
            }
        }
        validate_conf(&self.conf_state)?;
        self.membership
            .validate(&self.conf_state, self.applied.position.index.get())
            .map_err(|error| LogError::Corrupt(error.to_string()))?;
        validate_conf(self.snapshot.get_metadata().get_conf_state())?;
        let metadata = self.snapshot.get_metadata();
        if metadata.index == 0
            || metadata.term == 0
            || metadata.index == u64::MAX
            || self.snapshot.compute_size() > 64 * 1024
            || self.entries.len() > max_entries
            || self.hard_state.term < metadata.term
            || self.hard_state.commit < metadata.index
            || self.hard_state.commit > self.last_index()
            || self.applied.position.index.get() < metadata.index
            || self.applied.position.index.get() > self.hard_state.commit
            || self.term(self.applied.position.index.get())
                != Some(self.applied.position.term.get())
        {
            return Err(LogError::Corrupt("incoherent Raft checkpoint".into()));
        }
        // The log itself is contiguous with rising terms. It must also start
        // right after the snapshot and end within the current term.
        if let Some((first, last)) = self.entries.first().zip(self.entries.last()) {
            if metadata.index.checked_add(1) != Some(first.index)
                || first.term < metadata.term
                || last.term > self.hard_state.term
            {
                return Err(LogError::Corrupt("noncontiguous Raft log".into()));
            }
        }
        if let Some(image) = &self.applied.image {
            image.validate()?;
        }
        if let Some(manifest) = &self.group_manifest {
            if !previous.is_some_and(|previous| self.keeps_checkpoint(previous))
                && super::cell_groups::checkpoint::persisted_marker(
                    &self.snapshot,
                    manifest,
                    &self.membership,
                )? != self.checkpoint_manifest
            {
                return Err(LogError::Corrupt("group checkpoint selection".into()));
            }
            manifest
                .check()
                .map_err(|e| LogError::Corrupt(e.to_string()))?;
            if self.applied.image.is_some()
                || manifest.position() != self.applied.position
                || manifest.membership_revision() != self.membership.revision().get()
                || self
                    .manifest_pins
                    .as_ref()
                    .is_some_and(|pins| pins.root() != manifest.root())
            {
                return Err(LogError::Corrupt("incoherent cell-group root".into()));
            }
        } else if self.manifest_pins.is_some() || self.checkpoint_manifest.is_some() {
            return Err(LogError::Corrupt("image pins without group root".into()));
        }
        Ok(())
    }

    pub fn changed<S>(
        &self,
        write: &GroupWrite<S>,
        max_entries: usize,
        history: GroupHistory,
    ) -> Result<Self, LogError> {
        let mut next = self.clone();
        if write.require_archive.is_some() {
            if self.group_manifest.is_none() {
                return Err(LogError::WrongIdentity);
            }
            next.archive_required = true;
        }
        if let Some(grant) = &write.seed_grant {
            grant.check(&write.group.owner, history, write.group.identity())?;
            let Some(SnapshotChange::CellGroup(prepared)) = &write.snapshot else {
                return Err(LogError::WrongIdentity);
            };
            if prepared.snapshot() != grant.snapshot() || !write.entries.is_empty() {
                return Err(LogError::WrongIdentity);
            }
            next.group_seed = Some(prepared.marker().position().index.get());
            if self.group_seed.is_none() {
                next.seed_anchor = Some(Arc::new(prepared.marker().clone()));
            }
        }
        let group_install = matches!(&write.snapshot, Some(SnapshotChange::CellGroup(_)));
        let group_checkpoint = matches!(
            &write.snapshot,
            Some(SnapshotChange::CellGroupCheckpoint(_))
        );
        if group_checkpoint && (!write.entries.is_empty() || write.hard_state.is_some()) {
            return Err(LogError::Invalid("mixed local checkpoint write".into()));
        }
        if (group_install || group_checkpoint)
            && (self.group_manifest.is_none()
                || write.group_manifest.is_some()
                || write.applied.is_some()
                || write.conf_state.is_some()
                || write.membership.is_some())
        {
            return Err(LogError::Invalid("mixed cell-group snapshot write".into()));
        }
        if (self.group_manifest.is_some() || write.group_manifest.is_some())
            && (write.applied.is_some()
                || (write.snapshot.is_some() && !group_install && !group_checkpoint))
        {
            return Err(LogError::Invalid(
                "mixed image/group apply or snapshot".into(),
            ));
        }
        if let Some(change) = &write.snapshot {
            let snapshot = match change {
                SnapshotChange::Checkpoint(s) | SnapshotChange::Install { snapshot: s, .. } => s,
                SnapshotChange::CellGroup(prepared) => prepared.snapshot(),
                SnapshotChange::CellGroupCheckpoint(prepared) => prepared.snapshot(),
            };
            let metadata = snapshot.get_metadata();
            if metadata.index < self.snapshot.get_metadata().index
                || metadata.index == u64::MAX
                || (metadata.index == self.snapshot.get_metadata().index
                    && snapshot != &self.snapshot)
            {
                return Err(LogError::Invalid("conflicting or stale snapshot".into()));
            }
            match change {
                SnapshotChange::CellGroup(prepared) => {
                    let root = prepared.root();
                    let marker = root.marker();
                    if !Arc::ptr_eq(&root.engine_owner, &write.group.owner)
                        || !marker.matches_group(&history, write.group.birth_digest)
                        || marker.route() != self.group_manifest.as_ref().unwrap().route()
                        || (root.base.as_ref() != self.group_manifest.as_ref()
                            && Some(marker) != self.group_manifest.as_ref())
                        || metadata.index < self.hard_state.commit
                        || marker.position().index.get() != metadata.index
                        || marker.position().term.get() != metadata.term
                        || (marker.position().index == self.applied.position.index
                            && Some(marker) != self.group_manifest.as_ref())
                    {
                        return Err(LogError::Invalid("cell-group snapshot binding/base".into()));
                    }
                    let previous = self.group_manifest.as_ref().unwrap();
                    if !marker.preserves_recovery(previous)
                        && !(previous.recovery_request().is_none()
                            && previous.root().cells() == 0
                            && previous.position().index.get() == 1
                            && write.seed_grant.is_some())
                    {
                        return Err(LogError::Invalid(
                            "snapshot recovery lineage changed".into(),
                        ));
                    }
                    // A fresh learner starts with an empty, unserved birth
                    // marker. Its first authenticated seed installs the live
                    // child's transfer provenance as part of the exact granted
                    // snapshot. No ordinary snapshot or established history may
                    // introduce, replace or discard that provenance.
                    let initial_child_seed = write.seed_grant.is_some()
                        && self.group_seed.is_none()
                        && self.entries.is_empty()
                        && self.hard_state.commit == 1
                        && self.applied.position.index.get() == 1
                        && previous.position().index.get() == 1
                        && previous.position().term.get() == 1
                        && previous.membership_revision() == 1
                        && previous.root().cells() == 0
                        && previous.recovery_request().is_none()
                        && previous.transfer_origin().is_none()
                        && marker.transfer_activation().is_some();
                    if !marker.preserves_transfer(previous) && !initial_child_seed {
                        return Err(LogError::Invalid("snapshot child transfer changed".into()));
                    }
                    if !marker.preserves_source_seal(previous) {
                        return Err(LogError::Invalid("snapshot source seal changed".into()));
                    }
                    if !marker.preserves_park_cut(previous) {
                        return Err(LogError::Invalid("snapshot park cut changed".into()));
                    }
                    prepared.membership().succeeds(&self.membership)?;
                    next.entries = EntryLog::default();
                    next.applied = DurableApply {
                        position: marker.position(),
                        image: None,
                    };
                    next.group_manifest = Some(marker.clone());
                    next.manifest_pins = Some(root.images.clone());
                    next.checkpoint_manifest = Some(marker.clone());
                    next.conf_state = metadata.get_conf_state().clone();
                    next.membership = prepared.membership().clone();
                }
                SnapshotChange::CellGroupCheckpoint(prepared) => {
                    let root = prepared.root();
                    // Checkpoint headers canonicalize Raft's unordered member
                    // lists. Compare all configuration fields in that form.
                    let configuration = super::manifest::encode_conf(&self.conf_state)
                        .map_err(|e| LogError::Invalid(e.to_string()))?;
                    let snapshot_configuration =
                        super::manifest::encode_conf(metadata.get_conf_state())
                            .map_err(|e| LogError::Invalid(e.to_string()))?;
                    // Public local captures still require exact equality. A
                    // controller-retained prefix was captured at that same
                    // boundary, and needs a lease for its own archived cut.
                    let valid_cut = if prepared.is_prefix() {
                        self.archive_required
                            && write.checkpoint_admission.is_some()
                            && metadata.index > self.snapshot.get_metadata().index
                            && metadata.index < self.applied.position.index.get()
                            && self.group_manifest.as_ref().is_some_and(|current| {
                                root.marker().is_checkpoint_prefix_of(current)
                            })
                    } else {
                        self.group_manifest.as_ref() == Some(root.marker())
                            && root.marker().position() == self.applied.position
                    };
                    if !valid_cut
                        || !Arc::ptr_eq(&root.engine_owner, &write.group.owner)
                        || !root
                            .marker()
                            .matches_group(&history, write.group.birth_digest)
                        || root.marker().position().index.get() != metadata.index
                        || root.marker().position().term.get() != metadata.term
                        || self.term(metadata.index) != Some(metadata.term)
                        || metadata.index > self.hard_state.commit
                        || snapshot_configuration != configuration
                        || prepared
                            .membership()
                            .map_err(|e| LogError::Invalid(e.to_string()))?
                            != self.membership
                    {
                        return Err(LogError::Invalid("local checkpoint binding/cut".into()));
                    }
                    next.entries.compact(metadata.index + 1)?;
                    next.checkpoint_manifest = Some(root.marker().clone());
                }
                SnapshotChange::Checkpoint(_) => {
                    if metadata.index > self.applied.position.index.get()
                        || self.term(metadata.index) != Some(metadata.term)
                    {
                        return Err(LogError::Invalid("unapplied local snapshot".into()));
                    }
                    next.entries.compact(metadata.index + 1)?;
                }
                SnapshotChange::Install { applied, .. } => {
                    if metadata.index < self.hard_state.commit
                        || applied.position.index.get() != metadata.index
                        || applied.position.term.get() != metadata.term
                        || applied.position.index < self.applied.position.index
                        || (self.applied.image.is_some() && applied.image.is_none())
                        || (applied.position.index == self.applied.position.index
                            && applied != &self.applied)
                    {
                        return Err(LogError::Invalid("invalid snapshot install marker".into()));
                    }
                    next.entries = EntryLog::default();
                    next.applied = applied.clone();
                    next.conf_state = metadata.get_conf_state().clone();
                }
            }
            next.snapshot = snapshot.clone();
        }
        let mut previous = None;
        for entry in &write.entries {
            if entry.index < next.first_index()
                || entry.index == u64::MAX
                || entry.term == 0
                || previous.is_some_and(|last: u64| last.checked_add(1) != Some(entry.index))
            {
                return Err(LogError::Invalid("invalid Raft append range".into()));
            }
            previous = Some(entry.index);
            if entry.index <= self.hard_state.commit
                && self.entries.get(&entry.index) != Some(entry)
            {
                return Err(LogError::Invalid(
                    "attempt to replace committed history".into(),
                ));
            }
        }
        if let Some(first) = write.entries.first() {
            if first.index > next.last_index() + 1 {
                return Err(LogError::Invalid("Raft append gap".into()));
            }
            // Even an identical committed prefix must not truncate committed
            // entries that the incoming shorter slice did not include.
            let replacement_end = write.entries.last().map_or(0, |entry| entry.index);
            if replacement_end < self.hard_state.commit {
                return Err(LogError::Invalid(
                    "append would truncate the committed suffix".into(),
                ));
            }
            next.entries
                .append(&write.entries)
                .map_err(|error| LogError::Invalid(error.to_string()))?;
        }
        if let Some(hard) = &write.hard_state {
            if hard.term < self.hard_state.term
                || hard.commit < self.hard_state.commit
                || (hard.term == self.hard_state.term
                    && self.hard_state.vote != 0
                    && hard.vote != self.hard_state.vote)
            {
                return Err(LogError::Invalid("term, vote or commit regression".into()));
            }
            next.hard_state = hard.clone();
        }
        if let Some(applied) = &write.applied {
            if applied.position.index < next.applied.position.index
                || (next.applied.image.is_some() && applied.image.is_none())
                || (applied.position.index == next.applied.position.index
                    && applied != &next.applied)
            {
                return Err(LogError::Invalid("apply marker regression".into()));
            }
            next.applied = applied.clone();
        }
        if let Some(prepared) = &write.group_manifest {
            let marker = prepared.marker();
            // A flush persists a published applied root across committed
            // ordinary entries whose roots the owner applied in sequence.
            let flush = self.applied_root.as_ref().is_some_and(|root| {
                root.marker == *marker || root.settling.as_ref() == Some(marker)
            });
            if flush {
                let last = marker.position().index.get();
                if last > next.hard_state.commit
                    || !next.ordinary_entries(self.applied.position.index.get() + 1..=last)
                    || next.entries.get(&last).map(|entry| entry.term)
                        != Some(marker.position().term.get())
                {
                    return Err(LogError::Invalid("applied root flush range".into()));
                }
            }
            if let Some(base) = &prepared.base {
                let fresh = self.group_manifest.is_none()
                    && base.root().cells() == 0
                    && base.position() == self.applied.position
                    && self.applied.position.index.get() == 1;
                if self.group_manifest.as_ref() != Some(marker)
                    && self.group_manifest.as_ref() != Some(base)
                    && !fresh
                    && !flush
                {
                    return Err(LogError::Invalid(
                        "cell-group preparation base changed".into(),
                    ));
                }
            }
            marker
                .check()
                .map_err(|e| LogError::Invalid(e.to_string()))?;
            if !Arc::ptr_eq(&prepared.engine_owner, &write.group.owner)
                || !marker.matches_group(&history, write.group.birth_digest)
                || marker.position().index < self.applied.position.index
                || (marker.position().index == self.applied.position.index
                    && self.group_manifest.as_ref() != Some(marker))
                || (marker.position().index > self.applied.position.index
                    && self.applied.position.index.get().checked_add(1)
                        != Some(marker.position().index.get())
                    && !flush)
                || self.applied.image.is_some()
            {
                return Err(LogError::Invalid(
                    "invalid cell-group apply binding or prefix".into(),
                ));
            }
            if let Some(previous) = &self.group_manifest {
                if !marker.preserves_recovery(previous) {
                    return Err(LogError::Invalid("applied recovery lineage changed".into()));
                }
                if !marker.preserves_transfer(previous) {
                    return Err(LogError::Invalid("applied child transfer changed".into()));
                }
                if !marker.preserves_source_seal(previous) {
                    return Err(LogError::Invalid("applied source seal changed".into()));
                }
                if !marker.preserves_park_cut(previous) {
                    return Err(LogError::Invalid("applied park cut changed".into()));
                }
                if marker.route() != previous.route() {
                    return Err(LogError::Invalid(
                        "group route changed outside topology protocol".into(),
                    ));
                }
            } else if self.applied.position.index.get() != 1
                || self.snapshot.get_metadata().index != 1
                || !self.snapshot.data.is_empty()
            {
                return Err(LogError::Invalid(
                    "cell-group state requires a fresh group".into(),
                ));
            }
            next.applied = DurableApply {
                position: marker.position(),
                image: None,
            };
            next.group_manifest = Some(marker.clone());
            next.manifest_pins = Some(prepared.images.clone());
        }
        if let (Some(previous), Some(conf)) = (&self.group_manifest, &write.conf_state) {
            let prepared = write.group_manifest.as_ref().ok_or_else(|| {
                LogError::Invalid("group configuration lacks complete root".into())
            })?;
            let marker = prepared.marker();
            let entry = self
                .entries
                .get(&marker.position().index.get())
                .filter(|entry| entry.index <= self.hard_state.commit)
                .ok_or_else(|| {
                    LogError::Invalid("group configuration lacks committed entry".into())
                })?;
            let expected = super::cell_groups::membership::transition(
                entry,
                previous.route(),
                &self.conf_state,
                &self.membership,
            )?;
            if *conf != expected.conf
                || write.membership.as_ref() != Some(&expected.membership)
                || marker.root() != previous.root()
                || marker.membership_revision() != entry.index
                || marker.position().term.get() != entry.term
            {
                return Err(LogError::Invalid(
                    "group configuration/root transition".into(),
                ));
            }
        }
        if let Some(conf) = &write.conf_state {
            if next.applied.position.index <= self.applied.position.index
                && conf != &self.conf_state
            {
                return Err(LogError::Invalid(
                    "configuration change lacks applied progress".into(),
                ));
            }
            next.conf_state = conf.clone();
        }
        if let Some(membership) = &write.membership {
            if write.conf_state.is_none()
                && !matches!(&write.snapshot, Some(SnapshotChange::Install { .. }))
            {
                return Err(LogError::Invalid(
                    "member binding lacks configuration or install".into(),
                ));
            }
            membership.succeeds(&self.membership)?;
            next.membership = membership.clone();
        }
        if (next.conf_state != self.conf_state && write.membership.is_none() && !group_install)
            || (write.conf_state.is_some()
                && (write.membership.is_none()
                    || next.membership.revision() != next.applied.position.index))
        {
            return Err(LogError::Invalid(
                "configuration lacks exact member binding marker".into(),
            ));
        }
        if next.applied.position.index > self.applied.position.index
            && write.conf_state.is_none()
            && next
                .entries
                .range(
                    self.applied.position.index.get() + 1,
                    next.applied.position.index.get().saturating_add(1),
                )
                .any(|entry| entry.get_entry_type() != EntryType::EntryNormal)
        {
            return Err(LogError::Invalid(
                "applied configuration lacks ConfState".into(),
            ));
        }
        next.update_local_park(
            self,
            write.local_park.as_ref(),
            write.group.identity().member,
            write.group.identity().node_identity(),
        )?;
        next.retire_applied_root();
        next.validate_after(Some(self), max_entries)
            .map_err(|error| LogError::Invalid(error.to_string()))?;
        Ok(next)
    }
}

pub(crate) fn validate_conf(conf: &ConfState) -> Result<(), LogError> {
    let lists = [
        &conf.voters,
        &conf.voters_outgoing,
        &conf.learners,
        &conf.learners_next,
    ];
    if conf.voters.is_empty() || lists.iter().map(|list| list.len()).sum::<usize>() > 128 {
        return Err(LogError::Corrupt("invalid Raft configuration size".into()));
    }
    for list in lists {
        let mut unique = std::collections::BTreeSet::new();
        if list
            .iter()
            .any(|&member| member == 0 || !unique.insert(member))
        {
            return Err(LogError::Corrupt("duplicate or zero Raft member".into()));
        }
    }
    if conf
        .learners
        .iter()
        .any(|id| conf.voters.contains(id) || conf.voters_outgoing.contains(id))
        || conf.learners_next.iter().any(|id| {
            !conf.voters_outgoing.contains(id)
                || conf.voters.contains(id)
                || conf.learners.contains(id)
        })
        || (conf.voters_outgoing.is_empty() && (conf.auto_leave || !conf.learners_next.is_empty()))
    {
        return Err(LogError::Corrupt("invalid joint Raft configuration".into()));
    }
    Ok(())
}

pub(crate) fn genesis(conf_state: ConfState) -> CachedGroup {
    let mut snapshot = Snapshot::default();
    snapshot.mut_metadata().index = 1;
    snapshot.mut_metadata().term = 1;
    snapshot.mut_metadata().set_conf_state(conf_state.clone());
    let hard_state = HardState {
        term: 1,
        commit: 1,
        ..Default::default()
    };
    CachedGroup {
        archive_required: false,
        hard_state,
        membership: GroupMembership::initial(&conf_state),
        conf_state,
        snapshot,
        entries: EntryLog::default(),
        group_manifest: None,
        recovery_genesis: None,
        manifest_pins: None,
        applied_root: None,
        checkpoint_manifest: None,
        group_seed: None,
        seed_anchor: None,
        local_park: None,
        applied: DurableApply {
            position: LogPosition {
                index: LogIndex::new(1),
                term: Term::new(1),
            },
            image: None,
        },
    }
}

impl GroupLog<GroupHistory> {
    /// Advisory logical entry debt and owned reservations; not physical file
    /// usage, archive coverage or permission to admit a mutation.
    pub fn log_retention_usage(
        &self,
    ) -> Result<super::cell_groups::CellGroupLogRetentionUsage, LogError> {
        self.log_retention().ok_or(LogError::WrongIdentity)?.usage()
    }
}
