// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Each base starts a fresh object prefix. It can inherit only chunks
//! referenced by the immediately preceding verified base. This makes
//! unreachability permanent: an old sweep can run alongside later uploads
//! without a list/delete race, even for identical content.

use anyhow::{ensure, Result};
use cellar_pglite::archive::{Base, Inventory, Piece};
use futures_util::{stream::BoxStream, TryStreamExt};
use object_store::{path::Path, Error, ObjectStore};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeSet, sync::Arc};

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Delta {
    pub files: Inventory,
    pub pieces: Vec<Piece>,
    pub parent_label: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Snapshot {
    pub delta: Option<Delta>,
    pub base: Base,
    /// Archive generation of each base piece, in physical file order.
    pub origins: Vec<u64>,
}

impl Snapshot {
    pub fn validate(&self, generation: u64) -> Result<()> {
        self.base.validate()?;
        if let Some(delta) = &self.delta {
            delta.files.check_pieces(&delta.pieces)?;
            ensure!(
                delta.parent_label.len() <= 16 * 1024
                    && delta.parent_label.starts_with("START WAL LOCATION:")
                    && delta.parent_label.contains("BACKUP FROM: standby")
                    && self.base.label.contains("INCREMENTAL FROM LSN:"),
                "invalid PostgreSQL incremental backup labels"
            );
        }
        ensure!(
            self.origins.len() == self.base.pieces.len()
                && self.origins.iter().all(|n| (1..=generation).contains(n)),
            "invalid PostgreSQL chunk origins"
        );
        Ok(())
    }
}

pub(super) struct Sweep {
    pub store: Arc<dyn ObjectStore>,
    pub prefix: Path,
    pub before: u64,
    pub live: BTreeSet<Path>,
}

impl Sweep {
    fn obsolete(&self, path: &Path) -> bool {
        let Some(relative) = path
            .as_ref()
            .strip_prefix(self.prefix.as_ref())
            .and_then(|s| s.strip_prefix('/'))
        else {
            return false;
        };
        let Some((generation, hash)) = relative.split_once('/') else {
            return false;
        };
        generation
            .parse::<u64>()
            .is_ok_and(|n| n > 0 && n < self.before)
            && hash.len() == 64
            && hash.bytes().all(|c| c.is_ascii_hexdigit())
            && !self.live.contains(path)
    }

    pub fn start(self) -> Cursor {
        let objects = self.store.list(Some(&self.prefix));
        Cursor {
            sweep: self,
            objects,
        }
    }
}

pub(super) struct Cursor {
    sweep: Sweep,
    objects: BoxStream<'static, object_store::Result<object_store::ObjectMeta>>,
}

impl Cursor {
    /// Return to the scheduler between objects. Once a delete starts, always
    /// await its completion. Unvisited objects remain eligible next time.
    pub async fn step(&mut self) -> Result<Option<u64>> {
        let Some(object) = self.objects.try_next().await? else {
            return Ok(None);
        };
        if self.sweep.obsolete(&object.location) {
            match self.sweep.store.delete(&object.location).await {
                Ok(()) => return Ok(Some(object.size)),
                Err(Error::NotFound { .. }) => {}
                Err(e) => return Err(e.into()),
            }
        }
        Ok(Some(0))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use object_store::memory::InMemory;

    #[tokio::test]
    async fn delayed_collection_respects_shared_chunks_and_future_writes() -> Result<()> {
        let store = Arc::new(InMemory::new());
        let prefix = Path::from("test/postgres/data");
        let key = |generation: u64, digit: &str| {
            Path::from(format!("{prefix}/{generation}/{}", digit.repeat(64)))
        };
        let shared = key(1, "a");
        let stale = key(1, "b");
        let current = key(2, "c");
        let future = key(3, "b");
        let other = Path::from("other/postgres/data/1/foreign");
        let sweep = Sweep {
            store: store.clone(),
            prefix: prefix.clone(),
            before: 2,
            live: BTreeSet::from([shared.clone()]),
        };
        for obj in [&shared, &stale, &current, &future, &other] {
            store.put(obj, vec![1, 2, 3].into()).await?;
        }
        let mut cursor = sweep.start();
        let mut reclaimed = 0;
        while let Some(bytes) = cursor.step().await? {
            reclaimed += bytes;
        }
        assert_eq!(reclaimed, 3);
        for obj in [&shared, &current, &future, &other] {
            store.head(obj).await?;
        }
        assert!(matches!(
            store.head(&stale).await,
            Err(Error::NotFound { .. })
        ));
        Ok(())
    }
}
