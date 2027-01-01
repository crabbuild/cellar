//! Fleet-owned storage adapter for the shared bounded coordination index.
use super::{
    DomainToken, FleetCatalogError, FleetCursor, FleetPage, FleetSnapshot, Head, Inner, Result,
    PAGE_LIMIT,
};
use crate::raft::coordination_index::{Index, PageStore};
use bytes::Bytes;
use futures_util::future::BoxFuture;
use parking_lot::Mutex;
use std::{collections::BTreeMap, future::Future, sync::Arc};
use tokio::sync::OnceCell;

type Pages = Arc<Mutex<BTreeMap<[u8; 32], Arc<OnceCell<Bytes>>>>>;

struct BoundPages {
    domain: DomainToken,
    head: Head,
    pages: Pages,
}

#[derive(Default)]
pub(super) struct ServicePages(Mutex<Option<BoundPages>>);

tokio::task_local! {
    // Scoped to the selected read future. A different client polled on the
    // same task, including a managed safety reader, cannot inherit this.
    static SERVICE_PAGES: (Arc<Inner>, Pages);
}

impl FleetSnapshot {
    /// Bind immutable page reuse to a freshly checked head. This grants no
    /// access to the mutable pin, head, heartbeat, or any storage operation.
    pub(super) async fn with_service_pages<T>(&self, read: impl Future<Output = T>) -> T {
        let pages = {
            let mut cache = self.owner.heartbeat_io.pages.0.lock();
            match cache.as_ref() {
                Some(old) if old.domain.same_owner(&self.owner.domain) && old.head == self.head => {
                    old.pages.clone()
                }
                Some(old) if old.head.revision >= self.head.revision => Pages::default(),
                _ => {
                    let pages = Pages::default();
                    *cache = Some(BoundPages {
                        domain: self.owner.domain.clone(),
                        head: self.head.clone(),
                        pages: pages.clone(),
                    });
                    pages
                }
            }
        };
        SERVICE_PAGES.scope((self.owner.clone(), pages), read).await
    }
}

fn service_slot(inner: &Inner, id: [u8; 32]) -> Option<Arc<OnceCell<Bytes>>> {
    SERVICE_PAGES
        .try_with(|(owner, pages)| {
            if !std::ptr::eq(inner, owner.as_ref()) {
                return None;
            }
            let mut pages = pages.lock();
            // At most 8 MiB of page bodies per retained head. Saturation takes
            // the ordinary direct path, never a different page or older root.
            if pages.len() >= 128 {
                return pages.get(&id).cloned();
            }
            Some(pages.entry(id).or_default().clone())
        })
        .ok()
        .flatten()
}

impl PageStore for Inner {
    type Error = FleetCatalogError;

    fn page_limit(&self) -> usize {
        PAGE_LIMIT
    }

    fn read_page(&self, id: [u8; 32]) -> BoxFuture<'_, Result<Bytes>> {
        Box::pin(async move {
            let read = || async {
                self.bucket
                    .get_bounded(
                        &self.key(&format!("objects/{}", hex::encode(id))),
                        PAGE_LIMIT,
                    )
                    .await
                    .map_err(FleetCatalogError::Storage)?
                    .map(|(bytes, _)| bytes)
                    .ok_or(FleetCatalogError::Corrupt("missing index page"))
            };
            let Some(slot) = service_slot(self, id) else {
                return read().await;
            };
            // Never retain failed reads or bad bytes. Index::load still
            // validates digest, format, path and depth for every caller.
            slot.get_or_try_init(|| async {
                let bytes = read().await?;
                if super::hash(&bytes) != id {
                    return Err(FleetCatalogError::Corrupt("index hash"));
                }
                Ok(bytes)
            })
            .await
            .cloned()
        })
    }

    fn create_page(&self, id: [u8; 32], bytes: Vec<u8>) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            self.create_exact(&format!("objects/{}", hex::encode(id)), &bytes, PAGE_LIMIT)
                .await
        })
    }
}

impl Inner {
    pub(super) async fn lookup(
        &self,
        root: Option<[u8; 32]>,
        key: &str,
    ) -> Result<Option<Vec<u8>>> {
        Index::new(self).lookup(root, key).await
    }

    pub(super) async fn lookup_many(
        &self,
        root: Option<[u8; 32]>,
        keys: &[&str],
    ) -> Result<Vec<Option<Vec<u8>>>> {
        Index::new(self).lookup_many(root, keys).await
    }

    pub(super) fn update<'a>(
        &'a self,
        root: Option<[u8; 32]>,
        key: &'a str,
        value: Option<Vec<u8>>,
        depth: usize,
    ) -> BoxFuture<'a, Result<Option<[u8; 32]>>> {
        Box::pin(async move { Index::new(self).update(root, key, value, depth).await })
    }

    pub(super) async fn scan(
        &self,
        root: Option<[u8; 32]>,
        after: Option<&FleetCursor>,
        limit: usize,
    ) -> Result<FleetPage> {
        Index::new(self).scan(root, after, limit).await
    }
}
