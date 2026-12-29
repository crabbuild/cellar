//! Append-only compiled namespace registry. A descriptor grants no group
//! authority; complete inventory is checked against exact physical catalogs.
use super::histories::{catalog_error, history_mutation, validate_request};
use super::*;
use crate::raft::catalog::{NamespaceCatalog, VoterPolicy};
use cellule_logic::consensus::NamespaceId;
use serde::Deserialize;

mod archive;
mod first_group;
mod inventory;
mod provisioning;
mod records;
pub use archive::RaftManagedArchiveProvisioning;
pub use first_group::{RaftManagedFirstGroup, RaftManagedFirstGroupRequest};
use records::{Declaration, Registry};

pub(super) const KEY: &str = "compiled-namespaces";
const REGISTRY_KIND: u8 = 51;
const DECLARATION_KIND: u8 = 52;
pub(super) const MAX_NAMESPACES: usize = 64;

pub(super) fn next_namespace_count(previous: u64, bytes: Option<&[u8]>) -> Result<u64> {
    let registry =
        Registry::decode(bytes.ok_or(FleetCatalogError::Invalid("namespace registry deletion"))?)?;
    let count = registry.count as u64;
    if previous.checked_add(1) != Some(count) {
        return Err(FleetCatalogError::Invalid(
            "namespace registry regression/replacement",
        ));
    }
    Ok(count)
}

/// A validated inventory at one fleet revision. This is not a capacity,
/// membership-health, archive or node-removal certificate. An admission must
/// still CAS that exact root and establish its operation-specific proofs.
#[derive(Clone, Debug)]
pub struct FleetInventory {
    pub(super) directory_digest: [u8; 32],
    revision: u64,
    namespaces: usize,
    histories: u64,
}

impl FleetInventory {
    pub fn revision(&self) -> u64 {
        self.revision
    }

    pub fn namespaces(&self) -> usize {
        self.namespaces
    }

    pub fn histories(&self) -> u64 {
        self.histories
    }
}

impl FleetCatalog {
    /// Permanently declare one exact namespace/class before managed host or
    /// history admission. Adding a namespace never removes earlier coverage
    /// obligations. Changing a class, schema, owner or data prefix conflicts.
    pub async fn declare_namespace(
        &self,
        snapshot: &FleetSnapshot,
        request: &FleetRequestIdentity,
        namespace: &NamespaceCatalog,
        class: &str,
        timeout: Duration,
    ) -> Result<FleetCommit> {
        self.check_snapshot(snapshot)?;
        validate_request(request)?;
        let declaration = Declaration::new(self, namespace, class)?;
        self.run(timeout, async {
            let mutation = self
                .prepare_namespace_declaration(snapshot, request, &declaration)
                .await?;
            self.commit_inner(snapshot, &mutation).await
        })
        .await
    }

    async fn prepare_namespace_declaration(
        &self,
        snapshot: &FleetSnapshot,
        request: &FleetRequestIdentity,
        declaration: &Declaration,
    ) -> Result<FleetMutation> {
        // A reopened adapter may reconcile the original immutable candidate
        // after later root changes, without reconstructing its former index.
        let prior = self
            .inner
            .read::<FleetMutation>(
                &format!("requests/{}", hex::encode(request.id)),
                REQUEST_KIND,
                REQUEST_LIMIT,
            )
            .await?;
        if let Some((candidate, _)) = prior {
            candidate.validate()?;
            if candidate.id != request.id
                || candidate.operation != request.operation
                || candidate.principal != request.principal
                || candidate.expected_revision != request.expected_revision
                || candidate.changes.len() != 1
                || candidate.changes[0].table != FleetTable::Policy
                || candidate.changes[0].key != KEY
            {
                return Err(FleetCatalogError::PayloadConflict);
            }
            let registry = Registry::decode(
                candidate.changes[0]
                    .value
                    .as_deref()
                    .ok_or(FleetCatalogError::PayloadConflict)?,
            )?;
            let bytes = self
                .inner
                .lookup(registry.index, &declaration.key())
                .await?
                .ok_or(FleetCatalogError::PayloadConflict)?;
            if decode::<Declaration>(DECLARATION_KIND, &bytes, 4096)? != *declaration {
                return Err(FleetCatalogError::PayloadConflict);
            }
            return Ok(candidate);
        }
        let mut registry = self.registry(snapshot).await?.unwrap_or(Registry {
            count: 0,
            index: None,
        });
        if self
            .inner
            .lookup(registry.index, &declaration.key())
            .await?
            .is_some()
        {
            return Err(FleetCatalogError::Conflict);
        }
        if registry.count >= MAX_NAMESPACES {
            return Err(FleetCatalogError::Limit);
        }
        registry.index = self
            .inner
            .update(
                registry.index,
                &declaration.key(),
                Some(encode(DECLARATION_KIND, declaration, 4096)?),
                0,
            )
            .await?;
        registry.count += 1;
        Ok(history_mutation(
            request,
            vec![FleetChange {
                table: FleetTable::Policy,
                key: KEY.into(),
                value: Some(encode(REGISTRY_KIND, &registry, 4096)?),
            }],
        ))
    }

    async fn registry(&self, snapshot: &FleetSnapshot) -> Result<Option<Registry>> {
        let registry = self
            .inner
            .lookup(snapshot.head.tables[FleetTable::Policy.slot()], KEY)
            .await?
            .map(|b| Registry::decode(&b))
            .transpose()?;
        if registry.as_ref().map_or(0, |r| r.count as u64) != snapshot.head.namespace_count {
            return Err(FleetCatalogError::Corrupt("lost namespace registry"));
        }
        Ok(registry)
    }

    pub(super) async fn namespace_views(
        &self,
        snapshot: &FleetSnapshot,
    ) -> Result<Vec<super::FleetNamespaceView>> {
        if self.registry(snapshot).await?.is_none() {
            return Ok(vec![]);
        }
        Ok(self
            .declarations(snapshot)
            .await?
            .into_iter()
            .map(|d| super::FleetNamespaceView {
                namespace: d.namespace,
                schema_digest: d.schema,
                class: d.class,
            })
            .collect())
    }

    async fn declarations(&self, snapshot: &FleetSnapshot) -> Result<Vec<Declaration>> {
        let registry = self
            .registry(snapshot)
            .await?
            .ok_or(FleetCatalogError::InventoryIncomplete)?;
        let page = self
            .inner
            .scan(registry.index, None, MAX_NAMESPACES + 1)
            .await?;
        if page.next.is_some() || page.entries.len() != registry.count {
            return Err(FleetCatalogError::Corrupt("namespace registry count"));
        }
        let mut entries = Vec::with_capacity(registry.count);
        for entry in page.entries {
            let declaration: Declaration = decode(DECLARATION_KIND, &entry.value, 4096)?;
            declaration.validate()?;
            if entry.key != declaration.key() {
                return Err(FleetCatalogError::Corrupt("namespace declaration key"));
            }
            entries.push(declaration);
        }
        Ok(entries)
    }

    pub(super) async fn require_namespace_declaration(
        &self,
        snapshot: &FleetSnapshot,
        namespace: &NamespaceCatalog,
        class: Option<&str>,
    ) -> Result<()> {
        self.namespace_declaration(snapshot, namespace, class)
            .await?;
        Ok(())
    }

    pub(super) async fn declared_class(
        &self,
        snapshot: &FleetSnapshot,
        namespace: &NamespaceCatalog,
    ) -> Result<String> {
        Ok(self
            .namespace_declaration(snapshot, namespace, None)
            .await?
            .class)
    }

    async fn namespace_declaration(
        &self,
        snapshot: &FleetSnapshot,
        namespace: &NamespaceCatalog,
        class: Option<&str>,
    ) -> Result<Declaration> {
        let registry = self
            .registry(snapshot)
            .await?
            .ok_or(FleetCatalogError::InventoryIncomplete)?;
        let bytes = self
            .inner
            .lookup(
                registry.index,
                &hex::encode(namespace.config().namespace.bytes()),
            )
            .await?
            .ok_or(FleetCatalogError::InventoryIncomplete)?;
        let declaration: Declaration = decode(DECLARATION_KIND, &bytes, 4096)?;
        declaration.check(self, namespace, class)?;
        Ok(declaration)
    }
}

impl FleetHostAuthorization {
    /// Verify this host and the prepared catalogs against one current root
    /// before the caller opens mutable engine state. A saved capability cannot
    /// reopen an already quarantined/finalized boot. This remains independent
    /// of inventory completion so import hosts can boot; the later engine-bound
    /// boot CAS must still recheck authority before publishing any endpoint.
    pub(crate) async fn check_declared_namespaces(
        &self,
        entries: &[crate::raft::host::NamespaceRegistration],
        timeout: Duration,
    ) -> Result<()> {
        self.catalog
            .run(timeout, async {
                let root = self.catalog.inner.current().await?;
                let current = self.catalog.host_from(&root, self.node()).await?;
                self.require_successor(&current)?;
                for entry in entries {
                    self.catalog
                        .require_namespace_declaration(
                            &root,
                            &entry.namespace,
                            Some(entry.class.name()),
                        )
                        .await?;
                }
                Ok(())
            })
            .await
    }
}
