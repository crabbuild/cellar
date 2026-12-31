// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Combine concurrent observations before the first object request.
//! There is no completed-result cache. Each catalog family owns separate
//! queues for the two authority cuts and for each availability shard.
use super::{DomainToken, FleetCatalogError, Result};
use crate::bucket::CatalogPurpose;
use futures_util::{
    future::{BoxFuture, Shared, WeakShared},
    FutureExt,
};
use parking_lot::Mutex;
use std::{future::Future, num::NonZeroU64, sync::Arc};

#[derive(Clone, Copy, PartialEq)]
pub(super) struct Group {
    pub(super) phase: CatalogPurpose,
    pub(super) generation: u64,
}

type Read<T> = BoxFuture<'static, std::result::Result<T, Arc<FleetCatalogError>>>;

struct Pending<T> {
    owner: DomainToken,
    group: Group,
    policy: Option<NonZeroU64>,
    future: WeakShared<Read<T>>,
    waiters: usize,
    id: Arc<()>,
}

pub(super) struct Queue<T> {
    pending: Arc<Mutex<Vec<Pending<T>>>>,
    collect_ms: u64,
}

impl<T> Default for Queue<T> {
    fn default() -> Self {
        Self {
            pending: Arc::default(),
            collect_ms: 0,
        }
    }
}

impl<T: Clone + Send + Sync + 'static> Queue<T> {
    pub(super) fn collecting(collect_ms: u64) -> Self {
        Self {
            collect_ms,
            ..Self::default()
        }
    }

    pub(super) fn enqueue(
        &self,
        owner: &DomainToken,
        group: Group,
        policy: Option<NonZeroU64>,
        read: impl Future<Output = Result<T>> + Send + 'static,
    ) -> Result<Shared<Read<T>>> {
        let mut pending = self.pending.lock();
        pending.retain(|p| p.future.upgrade().is_some());
        for p in pending.iter_mut() {
            if p.group == group && p.policy == policy && p.owner.same_owner(owner) && p.waiters < 64
            {
                if let Some(future) = p.future.upgrade() {
                    p.waiters += 1;
                    return Ok(future);
                }
            }
        }
        let read = read.map(|result| result.map_err(Arc::new));
        // Saturation falls back to the caller's own fresh read. The request
        // is already subject to the normal per-caller turn and timeout.
        if pending.len() >= 8 {
            return Ok(read.boxed().shared());
        }
        let id = Arc::new(());
        let claimed = id.clone();
        let queue = self.pending.clone();
        let collect_ms = self.collect_ms;
        let future = async move {
            // Timers, authority checks and writer replies can wake on
            // different workers. Collect before I/O, inside each caller's
            // original budget. The final authority cut only yields.
            if collect_ms != 0 {
                crate::asyncrt::sleep(std::time::Duration::from_millis(collect_ms)).await;
            } else {
                tokio::task::yield_now().await;
            }
            queue.lock().retain(|p| !Arc::ptr_eq(&claimed, &p.id));
            read.await
        }
        .boxed()
        .shared();
        pending.push(Pending {
            owner: owner.clone(),
            group,
            policy,
            future: future.downgrade().ok_or(FleetCatalogError::Conflict)?,
            waiters: 1,
            id,
        });
        Ok(future)
    }
}

// Keep protocol refusals typed for every waiter. A backend error is not
// cloneable, so retain the original error chain for concurrent consumers.
pub(super) fn failure(error: Arc<FleetCatalogError>) -> FleetCatalogError {
    use FleetCatalogError::*;
    match Arc::try_unwrap(error) {
        Ok(e) => e,
        Err(shared) => match *shared {
            Corrupt(reason) => Corrupt(reason),
            Invalid(reason) => Invalid(reason),
            Refused(reason) => Refused(reason),
            MissingRoot => MissingRoot,
            Conflict => Conflict,
            Overloaded => Overloaded,
            Unconfirmed => Unconfirmed,
            Closed => Closed,
            Limit => Limit,
            _ => Storage(anyhow::Error::new(shared)),
        },
    }
}

#[cfg(test)]
#[path = "service_observations_tests.rs"]
mod tests;
