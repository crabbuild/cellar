// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Namespace-owned archive identity. Recovery reads the expected identity from
//! immutable catalog metadata, never by trusting a mutable registry's identity.
use super::*;
use crate::raft::cell_groups::{
    CellGroupArchive, CellGroupArchiveCreation, CellGroupArchiveError, CellGroupArchiveExecution,
    CellGroupArchivePool, CellGroupArchiveRegistry, PreparedCellGroupArchiveCreation,
};
use serde::{Deserialize, Serialize};

#[derive(Debug)]
pub enum CellGroupArchiveBindingError {
    Catalog(CatalogError),
    Archive(CellGroupArchiveError),
}

impl std::fmt::Display for CellGroupArchiveBindingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "group archive binding: {self:?}")
    }
}

impl std::error::Error for CellGroupArchiveBindingError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(match self {
            Self::Catalog(error) => error,
            Self::Archive(error) => error,
        })
    }
}

impl From<CatalogError> for CellGroupArchiveBindingError {
    fn from(error: CatalogError) -> Self {
        Self::Catalog(error)
    }
}

impl From<CellGroupArchiveError> for CellGroupArchiveBindingError {
    fn from(error: CellGroupArchiveError) -> Self {
        Self::Archive(error)
    }
}

type Result<T> = std::result::Result<T, CellGroupArchiveBindingError>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    namespace: [u8; 32],
    creation: CellGroupArchiveCreation,
}

/// Persist `encode()` before commit. This one-use initializer first binds the
/// expected identity in the namespace catalog, then creates registry counters.
/// After a crash, open the existing binding; never allocate a replacement.
/// Incomplete initialization refuses admission and requires authority recovery.
pub struct PreparedCellGroupArchiveBinding {
    directory: RangeDirectory,
    birth: CellGroupBirth,
    bytes: Vec<u8>,
    creation: PreparedCellGroupArchiveCreation,
}

impl PreparedCellGroupArchiveBinding {
    pub fn encode(&self) -> &[u8] {
        &self.bytes
    }

    pub async fn commit(
        self,
        domain: &impl CellGroupArchiveExecution,
    ) -> Result<CellGroupArchiveRegistry> {
        domain
            .run(async {
                self.directory
                    .require_current_group_birth(&self.birth)
                    .await?;
                self.directory
                    .bounded(async {
                        let observed = self
                            .directory
                            .namespace
                            .inner
                            .create_and_observe_bounded(
                                &self.directory.archive_binding_key(self.birth.route()),
                                &self.bytes,
                                wire::LIMIT,
                            )
                            .await?;
                        if observed != self.bytes {
                            return Err(CatalogError::Conflict("group archive binding"));
                        }
                        Ok(())
                    })
                    .await?;
                self.directory
                    .require_current_group_birth(&self.birth)
                    .await?;
                let registry = self.creation.commit(domain).await?;
                self.directory
                    .require_current_group_birth(&self.birth)
                    .await?;
                Ok(registry)
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }
}

impl RangeDirectory {
    fn archive_binding_key(&self, route: &GroupRoute) -> Path {
        self.key(&format!(
            "archives/{}/{}/binding",
            hex::encode(route.history.group.bytes()),
            hex::encode(route.history.incarnation.bytes())
        ))
    }

    fn group_archive(
        &self,
        pool: &CellGroupArchivePool,
        route: &GroupRoute,
    ) -> Result<CellGroupArchive> {
        pool.bind_payload_namespace(&self.namespace)?;
        Ok(pool.for_group(
            self.namespace.inner.store.clone(),
            Path::from(format!(
                "{}cell-group-archives",
                self.namespace.data_prefix()
            )),
            route.history,
        )?)
    }

    /// Prepare a fresh namespace-owned archive for a selected immutable birth.
    /// Use one node-shared archive pool. No caller-selected backend or data key
    /// can substitute another group's archive. This grants no serving authority.
    pub async fn prepare_group_archive_binding(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchivePool,
        birth: &CellGroupBirth,
    ) -> Result<PreparedCellGroupArchiveBinding> {
        domain
            .run(async {
                self.require_current_group_birth(birth).await?;
                let archive = self.group_archive(pool, birth.route())?;
                let creation = archive
                    .prepare_registry_creation(domain, birth.route().clone())
                    .await?;
                let bytes = record::encode(
                    wire::GROUP_ARCHIVE,
                    &Binding {
                        namespace: self.namespace.root_digest(),
                        creation: creation.intent().clone(),
                    },
                    wire::LIMIT,
                )?;
                Ok(PreparedCellGroupArchiveBinding {
                    directory: self.clone(),
                    birth: birth.clone(),
                    bytes,
                    creation,
                })
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    // Called only while the exact managed recovery still fences this selected
    // replacement. Reopen an existing registry without reinitializing it.
    pub(super) async fn initialize_recovered_group_archive(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchivePool,
        birth: &CellGroupBirth,
    ) -> Result<()> {
        let archive = self.group_archive(pool, birth.route())?;
        let binding = match self.read_archive_binding(birth, None).await? {
            Some(binding) => binding,
            None => {
                let creation = archive
                    .prepare_registry_creation(domain, birth.route().clone())
                    .await?;
                let bytes = record::encode(
                    wire::GROUP_ARCHIVE,
                    &Binding {
                        namespace: self.namespace.root_digest(),
                        creation: creation.intent().clone(),
                    },
                    wire::LIMIT,
                )?;
                let key = self.archive_binding_key(birth.route());
                let observed = match self
                    .namespace
                    .inner
                    .create_and_observe_bounded(&key, &bytes, wire::LIMIT)
                    .await
                {
                    Ok(observed) => observed,
                    Err(error @ (CatalogError::Storage(_) | CatalogError::Unconfirmed)) => {
                        self.namespace
                            .inner
                            .read_versioned_bounded(&key, wire::LIMIT)
                            .await?
                            .ok_or(error)?
                            .0
                    }
                    Err(error) => return Err(error.into()),
                };
                self.decode_archive_binding(birth, &observed)?
            }
        };
        archive
            .initialize_recovery_registry(domain, &binding.creation)
            .await?;
        Ok(())
    }

    /// Reopen only the immutable expected identity. Missing binding, identity or
    /// counters fail closed, including after every voter disk has disappeared.
    /// This does not recreate metadata, fence old owners or authorize new voters.
    pub async fn open_group_archive(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchivePool,
        birth: &CellGroupBirth,
    ) -> Result<CellGroupArchiveRegistry> {
        self.open_selected_archive(domain, pool, birth, None).await
    }

    pub(crate) async fn has_group_archive_binding(&self, birth: &CellGroupBirth) -> Result<bool> {
        self.require_current_group_birth(birth).await?;
        Ok(self.read_archive_binding(birth, None).await?.is_some())
    }

    pub(crate) async fn verify_group_archive_binding(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchivePool,
        birth: &CellGroupBirth,
        intent: &[u8],
    ) -> Result<()> {
        self.open_selected_archive(domain, pool, birth, Some(intent))
            .await?;
        Ok(())
    }

    /// Observe an exact rooted intent during operator startup. Absence only
    /// delays admission. An invalid identity or binding refuses immediately.
    pub(crate) async fn observe_group_archive_binding(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchivePool,
        birth: &CellGroupBirth,
        intent: &[u8],
    ) -> Result<bool> {
        domain
            .run(async {
                self.require_current_group_birth(birth).await?;
                let Some(binding) = self.read_archive_binding(birth, Some(intent)).await? else {
                    return Ok(false);
                };
                match self
                    .group_archive(pool, birth.route())?
                    .open_registry(domain, &binding.creation)
                    .await
                {
                    Ok(_) => (),
                    Err(CellGroupArchiveError::MissingRegistry) => return Ok(false),
                    Err(error) => return Err(error.into()),
                }
                self.require_current_group_birth(birth).await?;
                Ok(true)
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    async fn open_selected_archive(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchivePool,
        birth: &CellGroupBirth,
        intent: Option<&[u8]>,
    ) -> Result<CellGroupArchiveRegistry> {
        domain
            .run(async {
                self.require_current_group_birth(birth).await?;
                let registry = self
                    .open_archive_binding(domain, pool, birth, intent)
                    .await?;
                self.require_current_group_birth(birth).await?;
                Ok(registry)
            })
            .await
            .map_err(|_| CellGroupArchiveError::Stopped)?
    }

    // The recovery owner checks the exact intent, selected source, immutable
    // birth and topology lock. Ordinary archive admission remains fenced.
    pub(super) async fn open_recovery_archive(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchivePool,
        birth: &CellGroupBirth,
    ) -> Result<CellGroupArchiveRegistry> {
        self.open_archive_binding(domain, pool, birth, None).await
    }

    /// Reopen a selected recovery source while ordinary startup is fenced.
    /// `owner` is the lock's owner operation: the interrupted transition, or
    /// the stable recovery operation.
    pub(crate) async fn open_managed_recovery_archive(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchivePool,
        route: &GroupRoute,
        owner: ProposalId,
        barrier: [u8; 32],
    ) -> Result<CellGroupArchiveRegistry> {
        let birth = self
            .bounded(async {
                let (view, _) = self.current().await?;
                let lock = view.head.recovery.as_ref().ok_or(CatalogError::Fenced)?;
                if view.digest != barrier
                    || !lock.owned_by(owner)
                    || !lock.blocks_startup(self, route)?
                {
                    return Err(CatalogError::Fenced);
                }
                self.selected_route_in(&view, route).await?;
                self.open_historical_birth(route).await
            })
            .await?;
        self.open_recovery_archive(domain, pool, &birth).await
    }

    pub(super) async fn open_retired_source_archive(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchivePool,
        route: &GroupRoute,
    ) -> Result<CellGroupArchiveRegistry> {
        let birth = self.bounded(self.open_historical_birth(route)).await?;
        self.open_archive_binding(domain, pool, &birth, None).await
    }

    async fn open_archive_binding(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchivePool,
        birth: &CellGroupBirth,
        intent: Option<&[u8]>,
    ) -> Result<CellGroupArchiveRegistry> {
        let binding = self
            .read_archive_binding(birth, intent)
            .await?
            .ok_or(CatalogError::Corrupt("missing group archive binding"))?;
        Ok(self
            .group_archive(pool, birth.route())?
            .open_registry(domain, &binding.creation)
            .await?)
    }

    async fn read_archive_binding(
        &self,
        birth: &CellGroupBirth,
        intent: Option<&[u8]>,
    ) -> Result<Option<Binding>> {
        let Some((bytes, _)) = self
            .bounded(
                self.namespace
                    .inner
                    .read_versioned_bounded(&self.archive_binding_key(birth.route()), wire::LIMIT),
            )
            .await?
        else {
            return Ok(None);
        };
        if intent.is_some_and(|intent| intent != bytes.as_slice()) {
            return Err(CatalogError::Conflict("group archive intent").into());
        }
        self.decode_archive_binding(birth, &bytes).map(Some)
    }

    fn decode_archive_binding(&self, birth: &CellGroupBirth, bytes: &[u8]) -> Result<Binding> {
        let binding: Binding = record::decode(wire::GROUP_ARCHIVE, bytes, wire::LIMIT)?;
        if binding.namespace != self.namespace.root_digest()
            || binding.creation.route() != birth.route()
        {
            return Err(CatalogError::Corrupt("group archive binding identity").into());
        }
        Ok(binding)
    }

    /// Cleanup may outlive the selected birth. Reopen only the exact immutable
    /// catalog binding recorded by this engine; no initialization or serving
    /// authority is supplied by an abandoned upload intent.
    pub(in crate::raft) async fn open_seed_cleanup_archive(
        &self,
        domain: &impl CellGroupArchiveExecution,
        pool: &CellGroupArchivePool,
        expected: &CellGroupArchiveCreation,
    ) -> Result<CellGroupArchiveRegistry> {
        let route = expected.route();
        let config = self.namespace_config();
        if route.history.cluster != config.cluster || route.history.namespace != config.namespace {
            return Err(CatalogError::Corrupt("seed cleanup namespace").into());
        }
        let bytes = self
            .bounded(async {
                self.namespace
                    .inner
                    .read_versioned_bounded(&self.archive_binding_key(route), wire::LIMIT)
                    .await?
                    .map(|(bytes, _)| bytes)
                    .ok_or(CatalogError::Corrupt("missing seed archive binding"))
            })
            .await?;
        let binding: Binding = record::decode(wire::GROUP_ARCHIVE, &bytes, wire::LIMIT)?;
        if binding.namespace != self.namespace.root_digest() || &binding.creation != expected {
            return Err(CatalogError::Corrupt("seed archive binding changed").into());
        }
        Ok(self
            .group_archive(pool, route)?
            .open_registry(domain, expected)
            .await?)
    }
}
