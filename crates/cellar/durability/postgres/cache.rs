// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A bounded, process-local cache shared across successive activations.
//! The request index is scoped to a pinned manifest. Neither the helper
//! nor a cache entry gets to name a remote key or choose its own digest.

use super::{asyncrt, journal::Journal, operations::Metrics};
use anyhow::{ensure, Context, Result};
use cellar_pglite::{
    archive::{Piece, PIECE_SIZE},
    paging::Plan,
    process::LoadPage,
};
use object_store::path::Path;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{atomic::Ordering, Arc, Mutex},
    time::Duration,
};

const MAX_CHUNKS: usize = 64 * 1024 * 1024 / PIECE_SIZE;

type Cached = (String, Piece, Arc<[u8]>);

#[derive(Default, Clone)]
pub(super) struct Cache(Arc<Mutex<VecDeque<Cached>>>);

impl Cache {
    fn find(&self, scope: &str, piece: &Piece) -> Option<Arc<[u8]>> {
        let mut entries = self.0.lock().unwrap();
        let index = entries
            .iter()
            .position(|(id, p, _)| id == scope && p == piece)?;
        let entry = entries.remove(index)?;
        let bytes = entry.2.clone();
        entries.push_front(entry);
        Some(bytes)
    }

    fn remember(&self, scope: String, piece: Piece, bytes: Arc<[u8]>) {
        let mut entries = self.0.lock().unwrap();
        if entries.len() >= MAX_CHUNKS {
            entries.pop_back();
        }
        entries.push_front((scope, piece, bytes));
    }

    pub fn loader(
        self,
        journal: &Journal,
        plan: &Plan,
        origins: &[u64],
        metrics: Arc<Metrics>,
    ) -> Result<LoadPage> {
        let mut allowed = BTreeMap::<u32, (Path, Piece)>::new();
        let (scope, store) = journal.paging_source();
        for (&index, range) in plan {
            let origin = *origins
                .get(index as usize)
                .context("missing PostgreSQL chunk origin")?;
            allowed.insert(
                index,
                (journal.path_at(&range.piece, origin)?, range.piece.clone()),
            );
        }
        metrics.deferred.store(plan.len() as u64, Ordering::Relaxed);
        Ok(Box::new(move |index| {
            let (key, piece) = allowed
                .get(&index)
                .context("unauthorized PostgreSQL page request")?;
            if let Some(bytes) = self.find(&scope, piece) {
                metrics.cache_hits.fetch_add(1, Ordering::Relaxed);
                return Ok(bytes);
            }
            let key = key.clone();
            let store = store.clone();
            // Session::call runs on the domain blocking pool. Object I/O
            // runs on the async executor with no cache mutex held.
            let bytes = asyncrt::block_on(async move {
                asyncrt::timeout(Duration::from_secs(10), async {
                    let object = store.get(&key).await?;
                    ensure!(
                        object.meta.size == PIECE_SIZE as u64,
                        "wrong PostgreSQL page size"
                    );
                    anyhow::Ok(object.bytes().await?)
                })
                .await
                .context("PostgreSQL page fetch timeout")?
            })?;
            piece.check(&bytes)?;
            let bytes = Arc::<[u8]>::from(bytes.as_ref());
            self.remember(scope.clone(), piece.clone(), bytes.clone());
            metrics.page_fetches.fetch_add(1, Ordering::Relaxed);
            Ok(bytes)
        }))
    }
}
