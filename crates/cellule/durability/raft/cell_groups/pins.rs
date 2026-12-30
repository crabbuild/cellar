// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Persistent physical ownership follows the authenticated AVL topology. Cloning
//! a root is constant-time; changing a cell copies only its path and rotations.

use super::{
    page_store::{ManifestPagePin, MAX_BATCH_PAGES},
    page_wire::{self, Children, LeafHash, Page, PageRef},
    pending::PendingImage,
    CellImagePin, CellManifestLeaf, ManifestError, ManifestLimits, ManifestPageStore, ManifestRoot,
    ManifestTree,
};
use crate::application::consensus::cell_routing_key;
use cellule_logic::cell_group::{CellKey, GroupRoute, MAX_CELL_ID_BYTES};
use std::{
    cmp::Ordering,
    sync::{Arc, OnceLock},
};

#[derive(Clone, Default)]
pub(crate) struct ManifestPins(Option<Arc<PinnedPage>>);

/// One version of a cell. Every root that selects this version shares it.
struct PinnedCell {
    key: CellKey,
    leaf: CellManifestLeaf,
    /// Set once a change to this cell or one below it needed the page's digest.
    hash: OnceLock<LeafHash>,
}

impl PinnedCell {
    fn new(key: CellKey, leaf: CellManifestLeaf) -> Arc<Self> {
        Arc::new(Self {
            key,
            leaf,
            hash: OnceLock::new(),
        })
    }

    /// The leaf never changes, and neither does the route of the group that
    /// this version is a part of.
    fn hash(&self, route: &GroupRoute) -> Result<&LeafHash, ManifestError> {
        if let Some(hash) = self.hash.get() {
            return Ok(hash);
        }
        let hash = page_wire::hash_leaf(&self.leaf, route)?;
        Ok(self.hash.get_or_init(|| hash))
    }
}

struct PinnedPage {
    /// Unset while this page exists only in memory. A page is stored after its
    /// children and with its image sealed, so a stored page needs no descent.
    stored: OnceLock<ManifestPagePin>,
    reference: PageRef,
    cell: Arc<PinnedCell>,
    image: CellImagePin,
    left: ManifestPins,
    right: ManifestPins,
    bytes: usize,
    logical_bytes: u64,
    largest_image: u64,
}

impl PinnedPage {
    /// The memory of one page and its cell without the cell's names, with the
    /// two counters that each of their shared allocations carries.
    const BYTES: usize = std::mem::size_of::<Self>()
        + std::mem::size_of::<PinnedCell>()
        + 4 * std::mem::size_of::<usize>();
}

impl ManifestPins {
    /// Walk the immutable closure without cloning its cells or allocating a
    /// second inventory. Verified AVL height bounds the recursive stack to 32.
    pub(super) fn visit<E>(
        &self,
        visitor: &mut impl FnMut(
            PageRef,
            &CellManifestLeaf,
            &CellImagePin,
            Option<PageRef>,
            Option<PageRef>,
        ) -> Result<(), E>,
    ) -> Result<(), E> {
        if let Some(page) = &self.0 {
            page.left.visit(visitor)?;
            visitor(
                page.reference,
                &page.cell.leaf,
                &page.image.settled(),
                page.left.root().0,
                page.right.root().0,
            )?;
            page.right.visit(visitor)?;
        }
        Ok(())
    }

    pub(crate) fn len(&self) -> usize {
        self.0.as_ref().map_or(0, |p| p.reference.cells as usize)
    }

    pub(super) fn logical_bytes(&self) -> u64 {
        self.0.as_ref().map_or(0, |page| page.logical_bytes)
    }

    fn largest_image(&self) -> u64 {
        self.0.as_ref().map_or(0, |page| page.largest_image)
    }

    pub(super) fn key_at_rank(&self, rank: usize) -> Option<&CellKey> {
        self.cell_at_rank(rank).map(|(key, _)| key)
    }

    pub(super) fn cell_at_rank(&self, mut rank: usize) -> Option<(&CellKey, &CellManifestLeaf)> {
        let mut tree = self;
        while let Some(page) = tree.0.as_deref() {
            let left = page.left.len();
            match rank.cmp(&left) {
                Ordering::Less => tree = &page.left,
                Ordering::Equal => return Some((&page.cell.key, &page.cell.leaf)),
                Ordering::Greater => {
                    rank -= left + 1;
                    tree = &page.right;
                }
            }
        }
        None
    }

    pub(super) fn image_rank(&self, key: &CellKey) -> Option<(usize, u64)> {
        let mut tree = self;
        let mut preceding = 0;
        while let Some(page) = tree.0.as_deref() {
            let left = page.left.len();
            match key.cmp(&page.cell.key) {
                Ordering::Less => tree = &page.left,
                Ordering::Equal => return Some((preceding + left, page.cell.leaf.geometry.length)),
                Ordering::Greater => {
                    preceding += left + 1;
                    tree = &page.right;
                }
            }
        }
        None
    }

    /// Largest logical image, breaking ties in whole-cell key order.
    pub(super) fn largest_image_rank(&self) -> Option<(usize, u64)> {
        let mut tree = self;
        let mut preceding = 0;
        while let Some(page) = tree.0.as_deref() {
            if page.left.0.is_some() && page.left.largest_image() == page.largest_image {
                tree = &page.left;
                continue;
            }
            let left = page.left.len();
            if page.cell.leaf.geometry.length == page.largest_image {
                return Some((preceding + left, page.largest_image));
            }
            preceding += left + 1;
            tree = &page.right;
        }
        None
    }

    pub(crate) fn root(&self) -> ManifestRoot {
        ManifestRoot(self.0.as_ref().map(|p| p.reference))
    }

    pub(crate) fn maximum_bytes(cells: u32) -> usize {
        cells as usize * (PinnedPage::BYTES + 3 * MAX_CELL_ID_BYTES)
    }

    /// Conservatively charge shared subtrees to every owner. Include all three cell
    /// ID allocations and Arc control blocks, not just the image handle size.
    pub(crate) fn reserved_bytes(&self) -> usize {
        self.0.as_ref().map_or(0, |p| p.bytes)
    }

    pub(super) fn get(&self, key: &CellKey) -> Option<(&CellManifestLeaf, CellImagePin)> {
        self.find(key).map(|p| (&p.cell.leaf, p.image.settled()))
    }

    /// The complete verified mirror already owns every referenced page/image.
    /// Discovery uses immutable metadata only: no filesystem or SQLite work.
    pub(super) fn next_due(
        &self,
        now: u64,
        after: Option<&CellKey>,
    ) -> Option<(&CellManifestLeaf, CellImagePin)> {
        let page = self
            .find_due(now, after)
            .or_else(|| after.and_then(|_| self.find_due(now, None)))?;
        Some((&page.cell.leaf, page.image.settled()))
    }

    fn find_due(&self, now: u64, after: Option<&CellKey>) -> Option<&PinnedPage> {
        let page = self.0.as_deref()?;
        if !page
            .reference
            .next_due_unix_millis
            .is_some_and(|due| due <= now)
        {
            return None;
        }
        if after.is_none_or(|after| &page.cell.key > after) {
            if let Some(found) = page.left.find_due(now, after) {
                return Some(found);
            }
            if page
                .cell
                .leaf
                .effects
                .next_due_unix_millis()
                .is_some_and(|due| due <= now)
            {
                return Some(page);
            }
        }
        page.right.find_due(now, after)
    }

    fn find(&self, key: &CellKey) -> Option<&Arc<PinnedPage>> {
        let mut cursor = &self.0;
        while let Some(page) = cursor {
            match key.cmp(&page.cell.key) {
                Ordering::Less => cursor = &page.left.0,
                Ordering::Greater => cursor = &page.right.0,
                Ordering::Equal => return Some(page),
            }
        }
        None
    }

    fn node(
        reference: PageRef,
        cell: Arc<PinnedCell>,
        image: CellImagePin,
        left: Self,
        right: Self,
        stored: OnceLock<ManifestPagePin>,
    ) -> Self {
        let leaf = &cell.leaf;
        let bytes = PinnedPage::BYTES
            + cell.key.cell().as_str().len()
            + leaf.version.history.cell.as_str().len()
            + leaf.enrollment.cell().cell.as_str().len()
            + left.reserved_bytes()
            + right.reserved_bytes();
        // The verified manifest bounds every image and caps occupancy at a
        // million cells, so the logical sum fits in u64.
        let logical_bytes = left.logical_bytes() + leaf.geometry.length + right.logical_bytes();
        let largest_image = leaf
            .geometry
            .length
            .max(left.largest_image())
            .max(right.largest_image());
        Self(Some(Arc::new(PinnedPage {
            stored,
            reference,
            cell,
            image,
            left,
            right,
            bytes,
            logical_bytes,
            largest_image,
        })))
    }

    /// The caller first verifies the complete root's ordering and applied cut.
    /// Every read rechecks content addressing; the second walk cannot silently
    /// substitute different leaves after that verification.
    pub(super) fn complete(
        tree: &ManifestTree,
        store: &mut ManifestPageStore,
        root: ManifestRoot,
        image: &mut impl FnMut(&CellManifestLeaf) -> Result<CellImagePin, ManifestError>,
    ) -> Result<Self, ManifestError> {
        let Some(reference) = root.0 else {
            return Ok(Self::default());
        };
        let page = tree.read(store, reference)?;
        let left = Self::complete(tree, store, ManifestRoot(page.left), image)?;
        let pin = image(&page.leaf)?;
        pin.check(&page.leaf, tree.route.schema_digest)?;
        let right = Self::complete(tree, store, ManifestRoot(page.right), image)?;
        store.sync_page(reference.digest)?;
        let key = cell_routing_key(
            tree.route.history.namespace,
            &page.leaf.version.history.cell,
        );
        Ok(Self::node(
            reference,
            PinnedCell::new(key, page.leaf),
            pin,
            left,
            right,
            store.pin(reference.digest)?.into(),
        ))
    }

    /// Replace one cell's leaf in memory, copying only its path. A mutation
    /// never changes which cells exist, so this is the exact root that the
    /// tree's own compare-and-replace would store. The caller has checked the
    /// new leaf against the one it replaces. Every other leaf on the path is
    /// one this root already verified, so only its page's children are encoded.
    pub(super) fn replaced(
        &self,
        route: &GroupRoute,
        key: &CellKey,
        leaf: CellManifestLeaf,
        image: CellImagePin,
    ) -> Result<Self, ManifestError> {
        let page = self.0.as_deref().ok_or(ManifestError::Conflict)?;
        let (cell, image, left, right) = match key.cmp(&page.cell.key) {
            Ordering::Less => (
                page.cell.clone(),
                page.image.settled(),
                page.left.replaced(route, key, leaf, image)?,
                page.right.clone(),
            ),
            Ordering::Greater => (
                page.cell.clone(),
                page.image.settled(),
                page.left.clone(),
                page.right.replaced(route, key, leaf, image)?,
            ),
            Ordering::Equal => (
                PinnedCell::new(key.clone(), leaf),
                image,
                page.left.clone(),
                page.right.clone(),
            ),
        };
        // The store decodes with the limits its tree was opened with. These
        // only bound the shape, which a replacement does not change.
        let limits = ManifestLimits::default();
        let children = Children {
            left: left.root().0,
            right: right.root().0,
        };
        let reference = children.reference(&cell.leaf, cell.hash(route)?, limits)?;
        Ok(Self::node(
            reference,
            cell,
            image,
            left,
            right,
            OnceLock::new(),
        ))
    }

    /// Whether every page of this root is in its page store, with every image
    /// it selects sealed.
    pub(super) fn is_stored(&self) -> bool {
        self.0
            .as_ref()
            .is_none_or(|page| page.stored.get().is_some())
    }

    /// The images that `store` still needs sealed, one for each changed cell.
    pub(super) fn unsealed(&self, images: &mut Vec<Arc<PendingImage>>) {
        let Some(page) = self.0.as_deref().filter(|p| p.stored.get().is_none()) else {
            return;
        };
        page.left.unsealed(images);
        if let CellImagePin::Pending(image) = page.image.settled() {
            images.push(image);
        }
        page.right.unsealed(images);
    }

    /// Write every page that exists only in memory, children first. Later roots
    /// share these pages and find them stored. Follow the store's barrier rules
    /// exactly as for a tree update before selecting this root.
    pub(super) fn store(
        &self,
        route: &GroupRoute,
        store: &mut ManifestPageStore,
    ) -> Result<(), ManifestError> {
        let mut pages = Vec::new();
        self.unstored(&mut pages)?;
        for batch in pages.chunks(MAX_BATCH_PAGES) {
            store.with_directory_batch(|store| {
                for page in batch {
                    let wire = Page {
                        leaf: page.cell.leaf.clone(),
                        left: page.left.root().0,
                        right: page.right.root().0,
                    };
                    let (bytes, _) = page_wire::encode(&wire, route, ManifestLimits::default())?;
                    store.put(page.reference.digest, &bytes)?;
                }
                Ok(())
            })?;
            for page in batch {
                // A concurrent clone may have stored the same content already.
                let _ = page.stored.set(store.pin(page.reference.digest)?);
            }
        }
        Ok(())
    }

    fn unstored<'a>(&'a self, pages: &mut Vec<&'a PinnedPage>) -> Result<(), ManifestError> {
        let Some(page) = self.0.as_deref().filter(|p| p.stored.get().is_none()) else {
            return Ok(());
        };
        page.left.unstored(pages)?;
        page.right.unstored(pages)?;
        if matches!(page.image.settled(), CellImagePin::Pending(_)) {
            return Err(ManifestError::Invalid("unsealed image in a stored root"));
        }
        pages.push(page);
        Ok(())
    }

    /// Only accepts the root produced by the tree's compare-and-replace method.
    /// Search the old tree by the new page's key so AVL rotations also find and
    /// reuse unchanged subtrees. Disk reads/node allocations stay O(log cells);
    /// the bounded in-memory searches take O(log² cells) comparisons.
    pub(super) fn updated(
        &self,
        tree: &ManifestTree,
        store: &ManifestPageStore,
        root: ManifestRoot,
        changed: &CellManifestLeaf,
        image: &CellImagePin,
    ) -> Result<Self, ManifestError> {
        let Some(reference) = root.0 else {
            return Ok(Self::default());
        };
        let page = tree.read(store, reference)?;
        let key = cell_routing_key(
            tree.route.history.namespace,
            &page.leaf.version.history.cell,
        );
        let previous = self.find(&key);
        if let Some(old) = previous {
            if old.reference == reference {
                return Ok(Self(Some(old.clone())));
            }
        }
        let pin = if page.leaf == *changed {
            image.clone()
        } else {
            let old = previous
                .filter(|old| old.cell.leaf == page.leaf)
                .ok_or(ManifestError::Invalid("unexpected changed leaf"))?;
            old.image.settled()
        };
        let left = self.updated(tree, store, ManifestRoot(page.left), changed, image)?;
        let right = self.updated(tree, store, ManifestRoot(page.right), changed, image)?;
        Ok(Self::node(
            reference,
            PinnedCell::new(key, page.leaf),
            pin,
            left,
            right,
            store.pin(reference.digest)?.into(),
        ))
    }
}
