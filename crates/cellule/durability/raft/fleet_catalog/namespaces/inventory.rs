// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bidirectional physical-group inventory. Selected ranges must be rooted in
//! the fleet, and all rooted reservations keep their node/debt references.
use super::*;
use crate::raft::cell_groups::{CellGroupBirthDisposition, CellGroupBirthRequest, RangeDirectory};
use std::collections::{BTreeMap, BTreeSet};

// Two policy keys per retained history fit one bounded radix read.
// Independent group objects are verified in smaller waves.
const HISTORY_PAGE: usize = 64;
const BIRTH_READS: usize = 16;

fn directory_digest(heads: &BTreeMap<[u8; 16], [u8; 32]>) -> [u8; 32] {
    let mut bytes = Vec::with_capacity(heads.len() * 48);
    for (namespace, digest) in heads {
        bytes.extend_from_slice(namespace);
        bytes.extend_from_slice(digest);
    }
    hash(&bytes)
}

impl FleetCatalog {
    /// Verify every declared namespace and every retained physical history at
    /// this fleet cut. Caller adapters select neither the coverage set nor its
    /// count. An inventory is not a current eligibility or release certificate.
    pub async fn check_inventory(
        &self,
        snapshot: &FleetSnapshot,
        directories: &[RangeDirectory],
        timeout: Duration,
    ) -> Result<FleetInventory> {
        self.check_snapshot(snapshot)?;
        if directories.len() > MAX_NAMESPACES {
            return Err(FleetCatalogError::Limit);
        }
        self.run(timeout, async {
            self.inner
                .domain
                .run(Box::pin(self.check_inventory_inner(snapshot, directories)))
                .await
                .map_err(|_| FleetCatalogError::Closed)?
        })
        .await
    }

    pub(in super::super) async fn check_inventory_inner(
        &self,
        snapshot: &FleetSnapshot,
        directories: &[RangeDirectory],
    ) -> Result<FleetInventory> {
        let declarations = self.declarations(snapshot).await?;
        let mut catalogs = BTreeMap::new();
        for directory in directories {
            if catalogs
                .insert(directory.namespace_config().namespace.bytes(), directory)
                .is_some()
            {
                return Err(FleetCatalogError::Invalid("duplicate inventory namespace"));
            }
        }
        if catalogs.len() != declarations.len() {
            return Err(FleetCatalogError::InventoryIncomplete);
        }
        let mut heads = BTreeMap::new();
        let owner = self.birth_owner()?;
        for declaration in &declarations {
            let directory = *catalogs
                .get(&declaration.namespace)
                .ok_or(FleetCatalogError::InventoryIncomplete)?;
            declaration.check(self, directory.namespace(), None)?;
            // Import must pin and certify the complete range directory before
            // it can acquire this owner. The predecessor cell-birth inventory
            // cannot certify a shared namespace.
            if self.managed_owner_for_birth(snapshot, directory).await? != owner {
                return Err(FleetCatalogError::InventoryIncomplete);
            }
            if directory.namespace_config().managed_fleet.is_none() {
                self.verify_imported_inventory(snapshot, directory).await?;
            }
            let view = directory.observe().await.map_err(catalog_error)?;
            heads.insert(declaration.namespace, view.digest());
            if u64::from(view.groups()) > HISTORY_LIMIT {
                return Err(FleetCatalogError::Limit);
            }
            let mut cursor = None;
            let mut count = 0u64;
            loop {
                let page = directory
                    .group_page(&view, cursor.as_ref(), HISTORY_PAGE)
                    .await
                    .map_err(catalog_error)?;
                count = count
                    .checked_add(page.routes.len() as u64)
                    .filter(|n| *n <= u64::from(view.groups()))
                    .ok_or(FleetCatalogError::Corrupt("directory inventory count"))?;
                let bindings = page
                    .routes
                    .iter()
                    .map(|route| self.binding(&route.history))
                    .collect::<Result<Vec<_>>>()?;
                let keys = bindings
                    .iter()
                    .map(|binding| {
                        binding
                            .key()
                            .map_err(|_| FleetCatalogError::Corrupt("inventory binding"))
                    })
                    .collect::<Result<Vec<_>>>()?;
                let rows = self
                    .pinned_histories(
                        snapshot,
                        &keys.iter().map(String::as_str).collect::<Vec<_>>(),
                    )
                    .await?;
                for ((route, binding), row) in page.routes.into_iter().zip(bindings).zip(rows) {
                    let history = row.history();
                    let expected = self.inventory_birth(directory, history)?;
                    if history.binding != binding
                        || expected.route() != &route
                        || !matches!(
                            history.state,
                            FleetHistoryState::Reserved | FleetHistoryState::Live
                        )
                    {
                        return Err(FleetCatalogError::Corrupt("uninventoried selected group"));
                    }
                }
                cursor = page.next;
                if cursor.is_none() {
                    break;
                }
            }
            if count != u64::from(view.groups()) {
                return Err(FleetCatalogError::Corrupt("missing selected group"));
            }
        }
        let nodes = self.node_records(snapshot).await?;
        let enrolled: BTreeSet<_> = nodes.iter().map(|n| n.node).collect();
        let mut cursor = None;
        let mut histories = 0u64;
        loop {
            let page = self
                .inner
                .scan(
                    snapshot.head.tables[FleetTable::Histories.slot()],
                    cursor.as_ref(),
                    HISTORY_PAGE,
                )
                .await?;
            // Bound historical lookups to the old owners named on this page.
            let mut retired = BTreeSet::new();
            let mut rows = Vec::with_capacity(page.entries.len());
            let mut keys = Vec::with_capacity(page.entries.len() * 2);
            for entry in page.entries {
                histories = histories
                    .checked_add(1)
                    .filter(|n| *n <= HISTORY_LIMIT)
                    .ok_or(FleetCatalogError::Limit)?;
                let history = FleetHistory::decode(&entry.value)?;
                let scope = history
                    .binding
                    .scope()
                    .map_err(|_| FleetCatalogError::Corrupt("inventory scope"))?;
                let declaration = declarations
                    .iter()
                    .find(|d| d.namespace == scope.namespace.bytes())
                    .ok_or(FleetCatalogError::InventoryIncomplete)?;
                let directory = catalogs[&declaration.namespace];
                if entry.key
                    != history
                        .binding
                        .key()
                        .map_err(|_| FleetCatalogError::Corrupt("inventory key"))?
                    || history.binding != self.binding(&scope)?
                    || history.namespace_root != declaration.root
                    || history.schema_digest != declaration.schema
                {
                    return Err(FleetCatalogError::Corrupt("inventory history declaration"));
                }
                for member in history.voters.iter().chain(&history.learners) {
                    if !enrolled.contains(&member.node) && retired.insert(member.node) {
                        self.retired_record(snapshot, member.node).await?;
                    }
                }
                keys.extend([history.name_key()?, history.group_key()?]);
                rows.push((directory, history, entry.key));
            }
            let identities = self
                .inner
                .lookup_many(
                    snapshot.head.tables[FleetTable::Policy.slot()],
                    &keys.iter().map(String::as_str).collect::<Vec<_>>(),
                )
                .await?;
            let (pairs, remainder) = identities.as_chunks::<2>();
            if !remainder.is_empty()
                || pairs.len() != rows.len()
                || rows.iter().zip(pairs).any(|((_, _, key), pair)| {
                    pair.iter()
                        .any(|value| value.as_deref() != Some(key.as_bytes()))
                })
            {
                return Err(FleetCatalogError::Corrupt("inventory history identity"));
            }
            for wave in rows.chunks(BIRTH_READS) {
                futures_util::future::try_join_all(wave.iter().map(|(directory, history, _)| {
                    Box::pin(self.check_inventory_birth(snapshot, directory, history, &nodes))
                }))
                .await?;
            }
            cursor = page.next;
            if cursor.is_none() {
                break;
            }
        }
        if histories != snapshot.head.history_count {
            return Err(FleetCatalogError::Corrupt("fleet inventory count"));
        }
        Ok(FleetInventory {
            revision: snapshot.revision(),
            namespaces: declarations.len(),
            directory_digest: directory_digest(&heads),
            histories,
        })
    }

    /// Re-read just the bounded namespace heads after physical work and
    /// before entering the conditional fleet commit. A matching count alone
    /// cannot establish that the selected routes are unchanged.
    pub(in super::super) async fn check_directory_heads(
        &self,
        directories: &[RangeDirectory],
        expected: [u8; 32],
    ) -> Result<()> {
        if directories.len() > MAX_NAMESPACES {
            return Err(FleetCatalogError::Limit);
        }
        self.inner
            .domain
            .run(async {
                let mut heads = BTreeMap::new();
                for directory in directories {
                    let namespace = directory.namespace_config().namespace.bytes();
                    let view = directory.observe().await.map_err(catalog_error)?;
                    if heads.insert(namespace, view.digest()).is_some() {
                        return Err(FleetCatalogError::Invalid("duplicate inventory namespace"));
                    }
                }
                if directory_digest(&heads) != expected {
                    return Err(FleetCatalogError::Conflict);
                }
                Ok(())
            })
            .await
            .map_err(|_| FleetCatalogError::Closed)?
    }

    async fn check_inventory_birth(
        &self,
        snapshot: &FleetSnapshot,
        directory: &RangeDirectory,
        history: &FleetHistory,
        nodes: &[super::super::nodes::NodeRecord],
    ) -> Result<()> {
        let scope = history
            .binding
            .scope()
            .map_err(|_| FleetCatalogError::Corrupt("inventory scope"))?;
        let request = self.inventory_birth(directory, history)?;
        let birth = directory
            .group_birth_disposition(&request)
            .await
            .map_err(catalog_error)?;
        match (&history.state, birth) {
            (FleetHistoryState::Reserved, None) if history.allows_managed_genesis() => (),
            (
                FleetHistoryState::Reserved | FleetHistoryState::Live,
                Some(CellGroupBirthDisposition::Live(birth)),
            ) if history.check_birth(directory, &birth) => (),
            (
                FleetHistoryState::Retired {
                    operation,
                    retirement,
                },
                disposition,
            ) => {
                let materialized = match disposition {
                    Some(CellGroupBirthDisposition::Live(birth))
                        if history.check_birth(directory, &birth) =>
                    {
                        true
                    }
                    None => false,
                    _ => return Err(FleetCatalogError::InventoryIncomplete),
                };
                self.require_retired_history(
                    snapshot,
                    directory,
                    request.route(),
                    *operation,
                    *retirement,
                    (nodes, materialized),
                )
                .await?;
            }
            (
                FleetHistoryState::Cancelled { operation },
                Some(CellGroupBirthDisposition::Cancelled {
                    history: actual,
                    operation: decision,
                }),
            ) if actual == scope && decision.bytes() == *operation => (),
            // Cancellation is a terminal directory decision, not a
            // caller-supplied enum value or an observation of absence.
            _ => return Err(FleetCatalogError::InventoryIncomplete),
        }

        Ok(())
    }

    fn inventory_birth(
        &self,
        directory: &RangeDirectory,
        history: &FleetHistory,
    ) -> Result<CellGroupBirthRequest> {
        let request = directory
            .prepare_fleet_group_birth(history.initial_placement()?, &self.birth_owner()?)
            .map_err(catalog_error)?;
        if request.route().birth_digest != history.birth_digest
            || directory.namespace().root_digest() != history.namespace_root
            || request.route().schema_digest != history.schema_digest
        {
            return Err(FleetCatalogError::Corrupt(
                "inventory immutable group birth",
            ));
        }
        Ok(request)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inventory_binds_each_namespace_to_its_exact_head() {
        let mut heads = BTreeMap::from([([2; 16], [4; 32]), ([1; 16], [3; 32])]);
        let original = directory_digest(&heads);
        let sorted = BTreeMap::from([([1; 16], [3; 32]), ([2; 16], [4; 32])]);
        assert_eq!(directory_digest(&sorted), original);
        heads.insert([1; 16], [5; 32]);
        assert_ne!(directory_digest(&heads), original);
        heads.insert([1; 16], [4; 32]);
        heads.insert([2; 16], [3; 32]);
        assert_ne!(directory_digest(&heads), original);
    }
}
