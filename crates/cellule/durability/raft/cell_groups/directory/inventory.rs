// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded physical-range enumeration at one immutable directory observation.
//! A complete traversal is metadata inventory, never serving or release proof.
use super::*;

#[cfg(test)]
#[path = "inventory_tests.rs"]
mod tests;

/// Continuation for one exact observed tree. It cannot be rebased onto a later
/// root; restart an independent inventory after a topology change.
#[derive(Clone, Debug)]
pub struct CellGroupDirectoryCursor {
    root: [u8; 32],
    owner: Arc<()>,
    // A validated in-order continuation, bounded by the AVL height.
    // Only this module creates cursors and the digest binds every frame.
    pending: Vec<(GroupRoute, Option<wire::Reference>)>,
}

pub struct CellGroupDirectoryPage {
    pub routes: Vec<GroupRoute>,
    pub next: Option<CellGroupDirectoryCursor>,
}

impl RangeDirectory {
    /// Resolve only the selected range and its immediate right neighbor. Both
    /// immutable tree paths are bounded; a stale anchor cannot select new work.
    pub(crate) async fn following_group(
        &self,
        view: &DirectoryView,
        anchor: &GroupRoute,
    ) -> Result<Option<GroupRoute>, CatalogError> {
        self.check_view(view)?;
        self.bounded(async {
            let selected = match anchor.range.lower() {
                CellBound::NegativeInfinity => self.successor(view, None).await?,
                CellBound::Key(key) => {
                    let root = view
                        .head
                        .tree
                        .as_ref()
                        .ok_or(CatalogError::Conflict("directory has no selected ranges"))?;
                    Some(self.lookup_tree(root, key.cell()).await?)
                }
                CellBound::PositiveInfinity => {
                    return Err(CatalogError::Conflict("invalid adjacent range anchor"));
                }
            };
            if selected.as_ref() != Some(anchor) {
                return Err(CatalogError::Conflict("stale adjacent range anchor"));
            }
            let next = self.successor(view, Some(anchor.range.lower())).await?;
            match &next {
                Some(next) if anchor.range.upper() != next.range.lower() => {
                    Err(CatalogError::Corrupt("adjacent range coverage"))
                }
                None if anchor.range.upper() != &CellBound::PositiveInfinity => {
                    Err(CatalogError::Corrupt("missing adjacent range"))
                }
                _ => Ok(next),
            }
        })
        .await
    }

    /// Enumerate physical groups without scanning cells or listing S3 objects.
    /// Each call retains at most `limit` routes and one tree path. The cursor
    /// binds the immutable view, including its namespace and topology revision.
    pub async fn group_page(
        &self,
        view: &DirectoryView,
        after: Option<&CellGroupDirectoryCursor>,
        limit: usize,
    ) -> Result<CellGroupDirectoryPage, CatalogError> {
        self.check_view(view)?;
        if !(1..=128).contains(&limit) {
            return Err(CatalogError::Limit);
        }
        if let Some(tree) = &view.head.tree {
            tree.require_complete(self)?;
        }
        if after.is_some_and(|cursor| {
            cursor.root != view.digest || !Arc::ptr_eq(&cursor.owner, &view.owner)
        }) {
            return Err(CatalogError::Conflict("directory inventory cursor"));
        }
        self.bounded(async {
            // Descend each page once, including across call boundaries.
            // Prepare the next route before returning a continuation so
            // an unreadable path cannot masquerade as end-of-inventory.
            let (mut pending, mut descend) = match after {
                Some(cursor) => (cursor.pending.clone(), None),
                None => (Vec::new(), view.head.tree.clone()),
            };
            let mut routes = Vec::with_capacity(limit);
            loop {
                while let Some(reference) = descend.take() {
                    if pending.len() >= 32 {
                        return Err(CatalogError::Limit);
                    }
                    if reference.groups > 1 && reference.groups as usize <= limit - routes.len() {
                        self.append_subtree(reference, &mut routes).await?;
                        break;
                    }
                    let page = self.page(&reference).await?;
                    pending.push((page.route.decode(self)?, page.right));
                    descend = page.left;
                }
                if pending.is_empty() {
                    return Ok(CellGroupDirectoryPage { routes, next: None });
                }
                if routes.len() == limit {
                    return Ok(CellGroupDirectoryPage {
                        routes,
                        next: Some(CellGroupDirectoryCursor {
                            root: view.digest,
                            owner: view.owner.clone(),
                            pending,
                        }),
                    });
                }
                let (route, right) = pending
                    .pop()
                    .ok_or(CatalogError::Corrupt("directory inventory path"))?;
                routes.push(route);
                descend = right;
            }
        })
        .await
    }

    /// Only expand subtrees that fit entirely in this page. Validated left
    /// subtree counts determine in-order positions independently of read order.
    async fn append_subtree(
        &self,
        tree: wire::Reference,
        routes: &mut Vec<GroupRoute>,
    ) -> Result<(), CatalogError> {
        const READS: usize = 16;
        let mut ordered = vec![None; tree.groups as usize];
        let mut pending = vec![(0usize, tree)];
        while !pending.is_empty() {
            let batch = pending.split_off(pending.len().saturating_sub(READS));
            let pages = futures_util::future::try_join_all(
                batch.iter().map(|(_, reference)| self.page(reference)),
            )
            .await?;
            for ((start, _), page) in batch.into_iter().zip(pages) {
                let index = start + page.left.as_ref().map_or(0, |left| left.groups as usize);
                let slot = ordered
                    .get_mut(index)
                    .filter(|slot| slot.is_none())
                    .ok_or(CatalogError::Corrupt("directory subtree position"))?;
                *slot = Some(page.route.decode(self)?);
                if let Some(left) = page.left {
                    pending.push((start, left));
                }
                if let Some(right) = page.right {
                    pending.push((index + 1, right));
                }
            }
        }
        for route in ordered {
            routes.push(route.ok_or(CatalogError::Corrupt("missing directory subtree route"))?);
        }
        Ok(())
    }

    async fn successor(
        &self,
        view: &DirectoryView,
        after: Option<&CellBound>,
    ) -> Result<Option<GroupRoute>, CatalogError> {
        let mut next = view.head.tree.clone();
        let mut candidate = None;
        for _ in 0..32 {
            let Some(reference) = next.take() else {
                return Ok(candidate);
            };
            let page = self.page(&reference).await?;
            let route = page.route.decode(self)?;
            if after.is_none_or(|lower| route.range.lower() > lower) {
                candidate = Some(route);
                next = page.left;
            } else {
                next = page.right;
            }
        }
        if next.is_none() {
            Ok(candidate)
        } else {
            Err(CatalogError::Limit)
        }
    }
}
