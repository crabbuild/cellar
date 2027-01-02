//! Bounded persistent hash-radix pages shared by coordination inventories.
//! Storage owners retain their own errors, key spaces, deadlines and CAS roots.
use super::catalog::CatalogError;
use super::catalog_wire as wire;
use bytes::Bytes;
use futures_util::future::BoxFuture;
use serde::{Deserialize, Serialize};

const PAGE_KIND: u8 = 41;

type Result<T, E> = std::result::Result<T, E>;

pub(crate) trait PageStore: Sync {
    type Error: From<CatalogError> + Send;

    fn page_limit(&self) -> usize;

    fn read_page(&self, id: [u8; 32]) -> BoxFuture<'_, Result<Bytes, Self::Error>>;

    fn create_page(&self, id: [u8; 32], bytes: Vec<u8>) -> BoxFuture<'_, Result<(), Self::Error>>;
}

pub(crate) struct Index<'a, S> {
    store: &'a S,
}

impl<'a, S> Index<'a, S> {
    pub(crate) fn new(store: &'a S) -> Self {
        Self { store }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexEntry {
    pub key: String,
    pub value: Vec<u8>,
}

#[derive(Clone, Debug)]
pub struct IndexCursor {
    pub(crate) index: Option<[u8; 32]>,
    hash: [u8; 32],
    key: String,
}

impl IndexEntry {
    pub(crate) fn hash_prefix(&self) -> u16 {
        let digest = hash(self.key.as_bytes());
        u16::from_be_bytes([digest[0], digest[1]])
    }
}

impl IndexCursor {
    /// Private seek bound, never serialized. The empty key sorts before
    /// every valid key with this exact hash.
    pub(crate) fn before_prefix(root: [u8; 32], prefix: u16) -> Self {
        let mut hash = [0; 32];
        hash[..2].copy_from_slice(&prefix.to_be_bytes());
        Self {
            index: Some(root),
            hash,
            key: String::new(),
        }
    }

    /// Portable read position. It grants no access, freshness or mutation
    /// authority; the receiving API must check the cursor's index binding.
    pub fn to_token(&self) -> Result<String, CatalogError> {
        let bytes = serde_json::to_vec(&CursorToken {
            format: 1,
            index: self.index,
            key: self.key.clone(),
        })
        .map_err(|_| CatalogError::Invalid("cursor encoding"))?;
        Ok(hex::encode(bytes))
    }

    /// Decode bounded canonical data. Index ownership is checked by the API
    /// performing the read, including after a concurrent index change.
    pub fn from_token(token: &str) -> Result<Self, CatalogError> {
        if token.is_empty() || token.len() > 2048 {
            return Err(CatalogError::Invalid("cursor size"));
        }
        let bytes = hex::decode(token).map_err(|_| CatalogError::Invalid("cursor encoding"))?;
        let value: CursorToken =
            serde_json::from_slice(&bytes).map_err(|_| CatalogError::Invalid("cursor record"))?;
        if value.format != 1 {
            return Err(CatalogError::Invalid("cursor format"));
        }
        let cursor = Self::after(value.index, value.key)?;
        if cursor.to_token()? != token {
            return Err(CatalogError::Invalid("noncanonical cursor"));
        }
        Ok(cursor)
    }

    /// Restore a rooted controller's exact continuation. A caller-supplied
    /// cursor is only a read position; owners must root progress themselves.
    pub(crate) fn after(index: Option<[u8; 32]>, key: String) -> Result<Self, CatalogError> {
        validate_key(&key)?;
        Ok(Self {
            index,
            hash: hash(key.as_bytes()),
            key,
        })
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CursorToken {
    format: u8,
    index: Option<[u8; 32]>,
    key: String,
}

pub struct IndexPage {
    pub entries: Vec<IndexEntry>,
    pub next: Option<IndexCursor>,
}

pub(crate) fn validate_key(key: &str) -> Result<(), CatalogError> {
    if key.is_empty() || key.len() > 256 || key.chars().any(char::is_control) {
        return Err(CatalogError::Invalid("index key"));
    }
    Ok(())
}

fn hash(bytes: &[u8]) -> [u8; 32] {
    wire::digest(bytes)
}

const DEPTH_LIMIT: usize = 16;
const LEAF_LIMIT: usize = 128;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Entry {
    key: String,
    value: Vec<u8>,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Child {
    digit: u8,
    page: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
enum Page {
    Leaf { depth: usize, entries: Vec<Entry> },
    Branch { depth: usize, children: Vec<Child> },
}

fn digit(hash: &[u8; 32], depth: usize) -> u8 {
    if depth.is_multiple_of(2) {
        hash[depth / 2] >> 4
    } else {
        hash[depth / 2] & 15
    }
}

fn ordering(left: &str, right: &str) -> std::cmp::Ordering {
    hash(left.as_bytes())
        .cmp(&hash(right.as_bytes()))
        .then_with(|| left.cmp(right))
}

impl<S: PageStore> Index<'_, S> {
    async fn load(
        &self,
        id: [u8; 32],
        depth: usize,
        path: &[u8; DEPTH_LIMIT],
    ) -> Result<Page, S::Error> {
        if depth > DEPTH_LIMIT {
            return Err(CatalogError::Limit.into());
        }
        let bytes = self.store.read_page(id).await?;
        if hash(&bytes) != id {
            return Err(CatalogError::Corrupt("index hash").into());
        }
        let page =
            wire::decode(PAGE_KIND, &bytes, self.store.page_limit()).map_err(S::Error::from)?;
        match &page {
            Page::Leaf {
                depth: actual,
                entries,
            } => {
                if *actual != depth || entries.is_empty() || entries.len() > LEAF_LIMIT {
                    return Err(CatalogError::Corrupt("leaf shape").into());
                }
                for entry in entries {
                    validate_key(&entry.key).map_err(S::Error::from)?;
                    if entry.value.len() > 4096 {
                        return Err(CatalogError::Limit.into());
                    }
                    let hash = hash(entry.key.as_bytes());
                    if (0..depth).any(|at| digit(&hash, at) != path[at]) {
                        return Err(CatalogError::Corrupt("index path").into());
                    }
                }
                if entries
                    .windows(2)
                    .any(|pair| !ordering(&pair[0].key, &pair[1].key).is_lt())
                {
                    return Err(CatalogError::Corrupt("leaf ordering").into());
                }
            }
            Page::Branch {
                depth: actual,
                children,
            } => {
                if *actual != depth
                    || depth >= DEPTH_LIMIT
                    || children.is_empty()
                    || children.len() > 16
                    || children.iter().any(|child| child.digit > 15)
                    || children
                        .windows(2)
                        .any(|pair| pair[0].digit >= pair[1].digit)
                {
                    return Err(CatalogError::Corrupt("branch shape").into());
                }
            }
        }
        Ok(page)
    }

    async fn save(&self, page: Page) -> Result<[u8; 32], S::Error> {
        let bytes =
            wire::encode(PAGE_KIND, &page, self.store.page_limit()).map_err(S::Error::from)?;
        let id = hash(&bytes);
        self.store.create_page(id, bytes).await?;
        Ok(id)
    }

    pub(crate) async fn lookup(
        &self,
        root: Option<[u8; 32]>,
        key: &str,
    ) -> Result<Option<Vec<u8>>, S::Error> {
        let mut at = root;
        let mut depth = 0;
        let hash = hash(key.as_bytes());
        let mut path = [0; DEPTH_LIMIT];
        while let Some(id) = at {
            match self.load(id, depth, &path).await? {
                Page::Leaf { entries, .. } => {
                    return Ok(entries
                        .into_iter()
                        .find(|entry| entry.key == key)
                        .map(|entry| entry.value));
                }
                Page::Branch { children, .. } => {
                    let next = digit(&hash, depth);
                    at = children
                        .into_iter()
                        .find(|child| child.digit == next)
                        .map(|child| child.page);
                    path[depth] = next;
                    depth += 1;
                }
            }
        }
        Ok(None)
    }

    /// Point reads at one immutable root. Visit each shared radix path once,
    /// keeping absent values in their original slots. A missing referenced
    /// object is an error for the whole page, never a negative lookup.
    pub(crate) async fn lookup_many(
        &self,
        root: Option<[u8; 32]>,
        keys: &[&str],
    ) -> Result<Vec<Option<Vec<u8>>>, S::Error> {
        const READS: usize = 16;
        if keys.len() > LEAF_LIMIT {
            return Err(CatalogError::Limit.into());
        }
        let mut slots = Vec::with_capacity(keys.len());
        for (slot, key) in keys.iter().enumerate() {
            validate_key(key)?;
            slots.push((hash(key.as_bytes()), slot));
        }
        let mut values = vec![None; keys.len()];
        let Some(root) = root.filter(|_| !slots.is_empty()) else {
            return Ok(values);
        };
        slots.sort_unstable();
        let mut pending = vec![(root, [0; DEPTH_LIMIT], slots.as_slice())];
        for depth in 0..=DEPTH_LIMIT {
            let level = std::mem::take(&mut pending);
            for window in level.chunks(READS) {
                let pages = futures_util::future::try_join_all(
                    window
                        .iter()
                        .map(|(id, path, _)| self.load(*id, depth, path)),
                )
                .await?;
                for ((_, path, wanted), page) in window.iter().zip(pages) {
                    match page {
                        Page::Leaf { entries, .. } => {
                            for &(_, slot) in *wanted {
                                if let Some(entry) =
                                    entries.iter().find(|entry| entry.key == keys[slot])
                                {
                                    values[slot] = Some(entry.value.clone());
                                }
                            }
                        }
                        Page::Branch { children, .. } => {
                            for group in
                                wanted.chunk_by(|a, b| digit(&a.0, depth) == digit(&b.0, depth))
                            {
                                let branch = digit(&group[0].0, depth);
                                if let Some(child) =
                                    children.iter().find(|child| child.digit == branch)
                                {
                                    let mut path = *path;
                                    path[depth] = branch;
                                    pending.push((child.page, path, group));
                                }
                            }
                        }
                    }
                }
            }
            if pending.is_empty() {
                return Ok(values);
            }
        }
        Err(CatalogError::Limit.into())
    }

    pub(crate) fn update<'a>(
        &'a self,
        root: Option<[u8; 32]>,
        key: &'a str,
        value: Option<Vec<u8>>,
        depth: usize,
    ) -> BoxFuture<'a, Result<Option<[u8; 32]>, S::Error>> {
        Box::pin(async move {
            let key_hash = hash(key.as_bytes());
            let mut path = [0; DEPTH_LIMIT];
            if depth > DEPTH_LIMIT {
                return Err(CatalogError::Limit.into());
            }
            for (at, slot) in path.iter_mut().enumerate().take(depth) {
                *slot = digit(&key_hash, at);
            }
            let page = match root {
                Some(id) => self.load(id, depth, &path).await?,
                None => Page::Leaf {
                    depth,
                    entries: vec![],
                },
            };
            match page {
                Page::Leaf { mut entries, .. } => {
                    entries.retain(|entry| entry.key != key);
                    if let Some(value) = value {
                        entries.push(Entry {
                            key: key.into(),
                            value,
                        });
                    }
                    entries.sort_by(|left, right| ordering(&left.key, &right.key));
                    self.leaf(entries, depth).await
                }
                Page::Branch { mut children, .. } => {
                    let next = digit(&key_hash, depth);
                    let old = children
                        .iter()
                        .find(|child| child.digit == next)
                        .map(|child| child.page);
                    let updated = self.update(old, key, value, depth + 1).await?;
                    children.retain(|child| child.digit != next);
                    if let Some(page) = updated {
                        children.push(Child { digit: next, page });
                    }
                    children.sort_by_key(|child| child.digit);
                    if children.is_empty() {
                        Ok(None)
                    } else {
                        Ok(Some(self.save(Page::Branch { depth, children }).await?))
                    }
                }
            }
        })
    }

    /// Build a new index over distinct keys without reading any page. With no
    /// deletions an index's shape depends only on its key set, so this equals
    /// inserting the same entries one at a time into an empty index.
    pub(crate) async fn build(
        &self,
        entries: impl IntoIterator<Item = (String, Vec<u8>)>,
    ) -> Result<Option<[u8; 32]>, S::Error> {
        let mut entries: Vec<Entry> = entries
            .into_iter()
            .map(|(key, value)| Entry { key, value })
            .collect();
        for entry in &entries {
            validate_key(&entry.key).map_err(S::Error::from)?;
            if entry.value.len() > 4096 {
                return Err(CatalogError::Limit.into());
            }
        }
        entries.sort_by(|left, right| ordering(&left.key, &right.key));
        if entries.windows(2).any(|pair| pair[0].key == pair[1].key) {
            return Err(CatalogError::Invalid("duplicate index key").into());
        }
        self.leaf(entries, 0).await
    }

    fn leaf(
        &self,
        entries: Vec<Entry>,
        depth: usize,
    ) -> BoxFuture<'_, Result<Option<[u8; 32]>, S::Error>> {
        Box::pin(async move {
            if entries.is_empty() {
                return Ok(None);
            }
            let page = Page::Leaf { depth, entries };
            match wire::encode(PAGE_KIND, &page, self.store.page_limit()) {
                Ok(_) if matches!(&page, Page::Leaf { entries, .. } if entries.len() <= LEAF_LIMIT) =>
                {
                    return Ok(Some(self.save(page).await?));
                }
                Err(CatalogError::Limit) | Ok(_) => {}
                Err(error) => return Err(error.into()),
            }
            if depth >= DEPTH_LIMIT {
                return Err(CatalogError::Limit.into());
            }
            let Page::Leaf { entries, .. } = page else {
                unreachable!()
            };
            let mut buckets: [Vec<Entry>; 16] = std::array::from_fn(|_| vec![]);
            for entry in entries {
                let slot = usize::from(digit(&hash(entry.key.as_bytes()), depth));
                buckets[slot].push(entry);
            }
            let mut children = vec![];
            for (digit, entries) in buckets.into_iter().enumerate() {
                if let Some(page) = self.leaf(entries, depth + 1).await? {
                    children.push(Child {
                        digit: digit as u8,
                        page,
                    });
                }
            }
            Ok(Some(self.save(Page::Branch { depth, children }).await?))
        })
    }

    /// Compare two roots of an index that permits inserts and replacements
    /// only. Reuse a previously verified subtree only at the same radix path.
    /// A split can turn one old leaf into many new pages. Compare its values
    /// by key so a split does not consume the change budget. None requests
    /// a full bounded scan, never a partial result.
    pub(crate) async fn append_delta(
        &self,
        previous: Option<[u8; 32]>,
        current: Option<[u8; 32]>,
        limit: usize,
    ) -> Result<Option<Vec<IndexEntry>>, S::Error> {
        let mut work = vec![(previous, current, 0usize, [0; DEPTH_LIMIT])];
        let mut before = std::collections::BTreeMap::new();
        let mut changed = Vec::new();
        while let Some((old, new, depth, path)) = work.pop() {
            if old == new {
                continue;
            }
            let id = new.ok_or(CatalogError::Corrupt("missing index subtree"))?;
            let mut children = [None; 16];
            if let Some(id) = old {
                match self.load(id, depth, &path).await? {
                    Page::Branch { children: old, .. } => {
                        for child in old {
                            children[child.digit as usize] = Some(child.page);
                        }
                    }
                    Page::Leaf { entries, .. } => {
                        if before.len() + entries.len() > LEAF_LIMIT {
                            return Ok(None);
                        }
                        for entry in entries {
                            before.insert(entry.key, hash(&entry.value));
                        }
                    }
                }
            }
            match self.load(id, depth, &path).await? {
                Page::Branch { children: new, .. } => {
                    for child in new {
                        let mut path = path;
                        path[depth] = child.digit;
                        let old = children[child.digit as usize].take();
                        if old != Some(child.page) {
                            work.push((old, Some(child.page), depth + 1, path));
                        }
                    }
                }
                Page::Leaf { entries, .. } => {
                    for entry in entries {
                        if before.remove(&entry.key) == Some(hash(&entry.value)) {
                            continue;
                        }
                        if changed.len() == limit {
                            return Ok(None);
                        }
                        changed.push(IndexEntry {
                            key: entry.key,
                            value: entry.value,
                        });
                    }
                }
            }
            if children.iter().any(Option::is_some) {
                return Err(CatalogError::Corrupt("removed index child").into());
            }
        }
        if !before.is_empty() {
            return Err(CatalogError::Corrupt("removed index entry").into());
        }
        Ok(Some(changed))
    }

    pub(crate) async fn scan(
        &self,
        root: Option<[u8; 32]>,
        after: Option<&IndexCursor>,
        limit: usize,
    ) -> Result<IndexPage, S::Error> {
        let mut stack = root
            .map(|id| vec![(id, 0, [0; DEPTH_LIMIT])])
            .unwrap_or_default();
        let mut entries = Vec::new();
        while let Some((id, depth, path)) = stack.pop() {
            match self.load(id, depth, &path).await? {
                Page::Leaf { entries: leaf, .. } => {
                    for entry in leaf {
                        let entry_hash = hash(entry.key.as_bytes());
                        if after.is_some_and(|cursor| {
                            (entry_hash, &entry.key) <= (cursor.hash, &cursor.key)
                        }) {
                            continue;
                        }
                        let cursor = IndexCursor {
                            index: root,
                            hash: entry_hash,
                            key: entry.key.clone(),
                        };
                        entries.push(IndexEntry {
                            key: entry.key,
                            value: entry.value,
                        });
                        if entries.len() == limit {
                            return Ok(IndexPage {
                                entries,
                                next: Some(cursor),
                            });
                        }
                    }
                }
                Page::Branch { children, .. } => {
                    for child in children.into_iter().rev() {
                        let mut path = path;
                        path[depth] = child.digit;
                        if after.is_some_and(|cursor| {
                            (0..=depth)
                                .map(|at| path[at])
                                .cmp((0..=depth).map(|at| digit(&cursor.hash, at)))
                                .is_lt()
                        }) {
                            continue;
                        }
                        stack.push((child.page, depth + 1, path));
                    }
                }
            }
        }
        Ok(IndexPage {
            entries,
            next: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{collections::HashMap, sync::Mutex};

    #[derive(Default)]
    struct Pages(
        Mutex<HashMap<[u8; 32], Bytes>>,
        std::sync::atomic::AtomicUsize,
    );

    impl PageStore for Pages {
        type Error = CatalogError;

        fn page_limit(&self) -> usize {
            64 * 1024
        }

        fn read_page(&self, id: [u8; 32]) -> BoxFuture<'_, Result<Bytes, CatalogError>> {
            self.1.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let page = self.0.lock().unwrap().get(&id).cloned();
            Box::pin(async move { page.ok_or(CatalogError::Corrupt("missing index page")) })
        }

        fn create_page(
            &self,
            id: [u8; 32],
            bytes: Vec<u8>,
        ) -> BoxFuture<'_, Result<(), CatalogError>> {
            self.0.lock().unwrap().insert(id, bytes.into());
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn batched_reads_share_paths_and_preserve_missing_and_repeated_slots() {
        use std::sync::atomic::Ordering;
        let store = Pages::default();
        let index = Index::new(&store);
        let root = index
            .build((0u32..8192).map(|n| (format!("group/{n}"), n.to_be_bytes().to_vec())))
            .await
            .unwrap();
        let names = (0..125)
            .rev()
            .map(|i| format!("group/{}", i * 63))
            .collect::<Vec<_>>();
        let mut keys = names.iter().map(String::as_str).collect::<Vec<_>>();
        keys.extend(["absent", "group/0", "group/0"]);
        let mut expected = Vec::new();
        for key in &keys {
            expected.push(index.lookup(root, key).await.unwrap());
        }
        let separate = store.1.swap(0, Ordering::Relaxed);
        let values = index.lookup_many(root, &keys).await.unwrap();
        let combined = store.1.swap(0, Ordering::Relaxed);
        assert_eq!(values, expected);
        assert!(
            combined * 2 < separate,
            "{combined} shared reads vs {separate} separate"
        );
        assert!(index.lookup_many(root, &[]).await.unwrap().is_empty());
        assert_eq!(
            index.lookup_many(None, &keys).await.unwrap(),
            vec![None; keys.len()]
        );
        assert!(index.lookup_many(root, &[""; 1]).await.is_err());
        assert!(index.lookup_many(root, &["key"; 129]).await.is_err());
        assert_eq!(store.1.load(Ordering::Relaxed), 0);
        let id = root.unwrap();
        let Page::Branch { children, .. } = index.load(id, 0, &[0; DEPTH_LIMIT]).await.unwrap()
        else {
            panic!("expected a split root");
        };
        let digit = digit(&hash(keys[0].as_bytes()), 0);
        let child = children.iter().find(|c| c.digit == digit).unwrap().page;
        let object = store.0.lock().unwrap().remove(&child).unwrap();
        assert!(index.lookup_many(root, &keys).await.is_err());
        store
            .0
            .lock()
            .unwrap()
            .insert(child, Bytes::from_static(b"bad page"));
        assert!(index.lookup_many(root, &keys).await.is_err());
        store.0.lock().unwrap().insert(child, object);
        assert_eq!(index.lookup_many(root, &keys).await.unwrap(), expected);
    }

    #[tokio::test]
    async fn discovery_delta_reads_only_changed_paths_and_rejects_deletion() {
        use std::sync::atomic::Ordering;
        let store = Pages::default();
        let index = Index::new(&store);
        let rows = (0..1000).map(|i| (format!("discovery/{i}"), vec![1; 1024]));
        let old = index.build(rows).await.unwrap();
        let new = index
            .update(old, "discovery/499", Some(vec![2; 1024]), 0)
            .await
            .unwrap();
        store.1.store(0, Ordering::Relaxed);
        let delta = index.append_delta(old, new, 64).await.unwrap().unwrap();
        let reads = store.1.load(Ordering::Relaxed);
        assert_eq!(
            delta,
            vec![IndexEntry {
                key: "discovery/499".into(),
                value: vec![2; 1024]
            }]
        );
        assert!(reads <= 10, "read {reads} pages for one leaf");
        assert_eq!(
            index.append_delta(new, new, 64).await.unwrap(),
            Some(vec![])
        );
        assert_eq!(reads, store.1.load(Ordering::Relaxed));
        let removed = index.update(new, "discovery/797", None, 0).await.unwrap();
        assert!(index.append_delta(old, removed, 64).await.is_err());
        assert!(index.append_delta(old, None, 64).await.is_err());
        assert!(index.append_delta(None, new, 64).await.unwrap().is_none());
        let base = index
            .build((0..128).map(|i| (format!("peer/{i}"), vec![1])))
            .await
            .unwrap();
        let split = index
            .update(base, "peer/128", Some(vec![2]), 0)
            .await
            .unwrap();
        assert_eq!(
            index.append_delta(base, split, 1).await.unwrap().unwrap(),
            vec![IndexEntry {
                key: "peer/128".into(),
                value: vec![2]
            }]
        );
        store
            .0
            .lock()
            .unwrap()
            .insert(new.unwrap(), Bytes::from_static(b"broken"));
        assert!(index.append_delta(old, new, 64).await.is_err());
    }

    #[tokio::test]
    async fn build_equals_inserting_one_entry_at_a_time() {
        // Leaf, one split and two-level shapes, crossing the 128-entry leaf bound.
        for count in [0_u32, 1, 128, 129, 600, 2500] {
            let store = Pages::default();
            let index = Index::new(&store);
            let entries: Vec<_> = (0..count)
                .map(|i| (format!("{i:032x}"), i.to_be_bytes().to_vec()))
                .collect();
            let mut root = None;
            for (key, value) in &entries {
                root = index
                    .update(root, key, Some(value.clone()), 0)
                    .await
                    .unwrap();
            }
            assert_eq!(index.build(entries.clone()).await.unwrap(), root, "{count}");
            for (key, value) in &entries {
                assert_eq!(index.lookup(root, key).await.unwrap().as_ref(), Some(value));
            }
        }
        let store = Pages::default();
        let index = Index::new(&store);
        let duplicate = vec![("a".to_string(), vec![1]), ("a".to_string(), vec![2])];
        assert!(matches!(
            index.build(duplicate).await,
            Err(CatalogError::Invalid("duplicate index key"))
        ));
        assert!(matches!(
            index.build([(String::new(), vec![1])]).await,
            Err(CatalogError::Invalid("index key"))
        ));
        assert!(matches!(
            index.build([("a".to_string(), vec![0; 4097])]).await,
            Err(CatalogError::Limit)
        ));
    }
}
