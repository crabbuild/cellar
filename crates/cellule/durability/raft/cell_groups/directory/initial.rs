// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Initial range maps: paged request records and a one-pass first selection.
//! A replacement never continues; its routes stay in one bounded record.

use super::{wire::*, *};
use futures_util::{StreamExt, TryStreamExt};

/// Object-store reads or page creations in flight while selecting a map.
const WINDOW: usize = 16;

impl RangeDirectory {
    /// The canonical request record, then each continuation page in chain
    /// order. Pages are built back to front so each names its successor.
    pub(super) fn encode_request(&self, mut request: Request) -> Result<Vec<u8>, CatalogError> {
        let mut pages = Vec::new();
        if request.children.len() > PAGE_ROUTES {
            if !request.parents.is_empty() {
                return Err(CatalogError::Limit);
            }
            let rest = request.children.split_off(PAGE_ROUTES);
            for routes in rest.chunks(PAGE_ROUTES).rev() {
                let page = RoutePage {
                    namespace: request.namespace,
                    operation: request.operation,
                    routes: routes.to_vec(),
                    next: request.next,
                };
                let bytes = record::encode(ROUTE_PAGE, &page, LIMIT)?;
                request.next = Some(record::digest(&bytes));
                pages.push(bytes);
            }
        }
        let mut bytes = record::encode(REQUEST, &request, LIMIT)?;
        for page in pages.iter().rev() {
            bytes.extend_from_slice(page);
        }
        Ok(bytes)
    }

    /// Decode one request record and its exact continuation chain. Returns
    /// every child in order with the request record's digest. Validation of
    /// the assembled request remains `check_request`'s.
    pub(super) fn decode_request(&self, bytes: &[u8]) -> Result<(Request, [u8; 32]), CatalogError> {
        let (head, mut rest) = record::split(bytes, LIMIT)?;
        let mut request: Request = record::decode(REQUEST, head, LIMIT)?;
        if request.children.len() > PAGE_ROUTES {
            return Err(CatalogError::Limit);
        }
        if request.next.is_some()
            && (!request.parents.is_empty() || request.children.len() != PAGE_ROUTES)
        {
            return Err(CatalogError::Corrupt("directory request continuation"));
        }
        let limit = usize::try_from(self.limits.max_groups).map_err(|_| CatalogError::Limit)?;
        let mut next = request.next;
        while let Some(id) = next {
            let (bytes, tail) = record::split(rest, LIMIT)?;
            if record::digest(bytes) != id {
                return Err(CatalogError::Corrupt("directory request page digest"));
            }
            let page: RoutePage = record::decode(ROUTE_PAGE, bytes, LIMIT)?;
            if page.namespace != request.namespace
                || page.operation != request.operation
                || page.routes.is_empty()
                || page.routes.len() > PAGE_ROUTES
                || (page.next.is_some() && page.routes.len() != PAGE_ROUTES)
            {
                return Err(CatalogError::Corrupt("directory request page"));
            }
            if request.children.len() + page.routes.len() > limit {
                return Err(CatalogError::Limit);
            }
            request.children.extend(page.routes);
            next = page.next;
            rest = tail;
        }
        if !rest.is_empty() {
            return Err(CatalogError::Corrupt("trailing directory request bytes"));
        }
        Ok((request, record::digest(head)))
    }

    /// Retain every record of the exact intent under `changes/`, continuation
    /// pages first. The journal commits only the request record's digest.
    pub(super) async fn retain_request(
        &self,
        mutation: &DirectoryMutation,
    ) -> Result<(), CatalogError> {
        let mut records = Vec::new();
        let mut rest = mutation.bytes.as_slice();
        while !rest.is_empty() {
            let (bytes, tail) = record::split(rest, LIMIT)?;
            records.push(bytes);
            rest = tail;
        }
        if records
            .first()
            .is_none_or(|bytes| record::digest(bytes) != mutation.digest)
        {
            return Err(CatalogError::Corrupt("directory request identity"));
        }
        for bytes in records.into_iter().rev() {
            self.immutable("changes", record::digest(bytes), bytes)
                .await?;
        }
        Ok(())
    }

    /// Select an initial map over a root without ranges. Every child's birth is
    /// verified before the range tree and group index are built in one pass.
    pub(super) async fn select_initial_map(
        &self,
        base: Option<&Head>,
        children: &[Route],
    ) -> Result<(Option<Reference>, Option<[u8; 32]>), CatalogError> {
        if base.is_some_and(|head| head.tree.is_some() || head.groups.is_some()) {
            return Err(CatalogError::Conflict("directory already has ranges"));
        }
        // A route can be lazy, but its exact cell-independent birth and global
        // group identity must be reserved before it can enter the directory.
        let routes = children
            .iter()
            .map(|child| child.decode(self))
            .collect::<Result<Vec<_>, _>>()?;
        self.require_ordinary_birth_reservations(&routes, WINDOW)
            .await?;
        let mut pages = Vec::with_capacity(children.len());
        let tree = self.layout(children, 0, &mut pages)?;
        let creates = pages
            .iter()
            .map(|(id, bytes)| self.immutable("ranges", *id, bytes))
            .collect::<Vec<_>>();
        futures_util::stream::iter(creates)
            .buffer_unordered(WINDOW)
            .try_collect::<()>()
            .await?;
        let groups = Index::new(self)
            .build(
                children
                    .iter()
                    .map(|child| (hex::encode(child.group), child.incarnation.to_vec())),
            )
            .await?;
        Ok((tree, groups))
    }

    /// Lay out ordered, contiguous routes as a balanced tree. Each page takes the
    /// median route, so sibling heights differ by at most one, as AVL requires.
    fn layout(
        &self,
        routes: &[Route],
        depth: u8,
        pages: &mut Vec<([u8; 32], Vec<u8>)>,
    ) -> Result<Option<Reference>, CatalogError> {
        if routes.is_empty() {
            return Ok(None);
        }
        if depth >= 32 {
            return Err(CatalogError::Limit);
        }
        let middle = routes.len() / 2;
        let page = Page {
            namespace: self.namespace.root_digest,
            route: routes[middle].clone(),
            left: self.layout(&routes[..middle], depth + 1, pages)?,
            right: self.layout(&routes[middle + 1..], depth + 1, pages)?,
        };
        let bytes = record::encode(PAGE, &page, LIMIT)?;
        let reference = page.reference(&bytes, self)?;
        pages.push((reference.digest, bytes));
        Ok(Some(reference))
    }
}

#[cfg(test)]
#[path = "initial_tests.rs"]
mod tests;
