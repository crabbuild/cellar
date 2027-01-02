// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Combine concurrent checks inside one Fleet directory generation. Seal
//! membership before polling the first read. There is no result cache.
use super::*;
use futures_util::{
    future::{BoxFuture, Shared, WeakShared},
    FutureExt,
};
use parking_lot::Mutex;
use std::future::Future;

type Observation<T> = BoxFuture<'static, Result<T, Arc<anyhow::Error>>>;

struct Pending<K, T> {
    domain: asyncrt::DomainToken,
    key: Arc<K>,
    read: WeakShared<Observation<T>>,
    count: usize,
}

pub(super) struct Reads<K, T>(Arc<Mutex<Vec<Pending<K, T>>>>);

impl<K, T> Default for Reads<K, T> {
    fn default() -> Self {
        Self(Arc::default())
    }
}

impl<K: Eq + Send + Sync + 'static, T: Clone + Send + Sync + 'static> Reads<K, T> {
    fn enqueue(
        &self,
        domain: asyncrt::DomainToken,
        key: K,
        busy: bool,
        read: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Shared<Observation<T>> {
        let mut pending = self.0.lock();
        pending.retain(|p| p.read.upgrade().is_some());
        for entry in pending.iter_mut() {
            if entry.count < CONCURRENCY && entry.domain.same_owner(&domain) && *entry.key == key {
                if let Some(wait) = entry.read.upgrade() {
                    entry.count += 1;
                    return wait;
                }
            }
        }
        let read = read.map(|result| result.map_err(Arc::new));
        if pending.len() >= CONCURRENCY {
            return read.boxed().shared();
        }
        let key = Arc::new(key);
        let batch = key.clone();
        let queue = self.0.clone();
        let result = async move {
            // A lone call yields once. Only contenders spend a millisecond
            // gathering a wave, within their existing assignment deadlines.
            if busy {
                asyncrt::sleep(Duration::from_millis(1)).await;
            } else {
                tokio::task::yield_now().await;
            }
            queue.lock().retain(|p| !Arc::ptr_eq(&p.key, &batch));
            read.await
        }
        .boxed()
        .shared();
        if let Some(read) = result.downgrade() {
            pending.push(Pending {
                domain,
                key,
                read,
                count: 1,
            });
        }
        result
    }

    pub(super) async fn observe(
        &self,
        key: K,
        busy: bool,
        read: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<T> {
        let Some(domain) = asyncrt::services().domain_token() else {
            return read.await;
        };
        self.enqueue(domain, key, busy, read)
            .await
            .map_err(|error| {
                Arc::try_unwrap(error).unwrap_or_else(|shared| anyhow::anyhow!("{shared:#}"))
            })
    }
}

#[cfg(test)]
#[path = "group_tests.rs"]
mod tests;
