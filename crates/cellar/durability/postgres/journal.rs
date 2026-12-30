// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A conditional head serializes base publication, activation fencing and
//! complete transaction groups. Small WAL records ride in the head to avoid
//! a second storage round trip. Older windows are content addressed.

use super::{
    collection::{Snapshot, Sweep},
    fleet::Record,
};
use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use cellar_pglite::{
    archive::{Piece, Wal, PIECE_SIZE},
    Position,
};
use object_store::{path::Path, Error, ObjectStore, PutMode, UpdateVersion};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

// Every CAS serializes and durably replaces the active window. Roll small
// windows sooner to bound repeated writes of previously proven WAL. This is
// a writer policy only. Recovery accepts older, larger windows unchanged.
const WINDOW_LIMIT: usize = 16 * 1024;
const MAX_HEAD: usize = 1024 * 1024;
pub(super) const INLINE_LIMIT: u64 = 8192;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Group {
    pub wal: Wal,
    #[serde(with = "inline")]
    pub inline: Vec<u8>,
}

mod inline {
    use base64::{engine::general_purpose::STANDARD, Engine};
    use serde::{Deserialize, Deserializer, Serializer};

    pub fn serialize<S: Serializer>(bytes: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&STANDARD.encode(bytes))
    }

    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        STANDARD
            .decode(String::deserialize(d)?)
            .map_err(serde::de::Error::custom)
    }
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Window {
    previous: Option<Piece>,
    groups: Vec<Group>,
}

#[derive(Serialize, Deserialize)]
enum Engine {
    #[serde(rename = "pglite")]
    Pglite,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Head {
    engine: Engine,
    format: u32,
    scope: String,
    epoch: u64,
    generation: u64,
    revision: u64,
    archive: u64,
    base: Option<Piece>,
    end: Option<Position>,
    window: Window,
}

pub(super) struct Journal {
    store: Arc<dyn ObjectStore>,
    root: String,
    key: Path,
    version: Option<UpdateVersion>,
    head: Head,
    published_bytes: usize,
    published: Option<Position>,
    pub(super) pending: Option<Record>,
}

impl Journal {
    pub(super) async fn load(
        store: Arc<dyn ObjectStore>,
        prefix: &str,
        cell: &str,
    ) -> Result<Self> {
        let key = crate::cell_runtime::sql_engine::key(prefix, cell);
        let object = store.get(&key).await?;
        ensure!(
            object.meta.size <= MAX_HEAD as u64,
            "oversized PostgreSQL head"
        );
        let version = UpdateVersion {
            e_tag: object.meta.e_tag.clone(),
            version: object.meta.version.clone(),
        };
        let body = object.bytes().await?;
        let head: Head = serde_json::from_slice(&body)?;
        ensure!(
            head.format == 1
                && head.scope == cell
                && head.revision > 0
                && (head.archive > 0) == head.base.is_some()
                && head.generation > 0
                && head.base.is_some()
                && head.end.is_some(),
            "invalid PostgreSQL archive for recovery"
        );
        Ok(Self {
            store,
            root: format!("{prefix}cells/{cell}/postgres/"),
            key,
            version: Some(version),
            published: head.end,
            published_bytes: body.len(),
            head,
            pending: None,
        })
    }

    pub(super) fn record(&self, group: &Group) -> Result<Record> {
        let previous = self.end().context("missing PostgreSQL predecessor")?;
        group.wal.validate(previous)?;
        Ok(Record {
            cell: self.head.scope.clone(),
            epoch: self.head.epoch,
            generation: self.head.generation,
            base: self
                .base()
                .context("missing PostgreSQL fleet base")?
                .clone(),
            previous,
            group: group.clone(),
        })
    }

    pub(super) async fn fold(&mut self, record: Record) -> Result<bool> {
        let current = self.end().context("missing PostgreSQL recovery boundary")?;
        let end = record.group.wal.end;
        ensure!(
            self.head.scope == record.cell
                && self.head.generation >= record.generation
                && self.head.epoch >= record.epoch,
            "foreign PostgreSQL fleet record"
        );
        if current.ticket >= end.ticket {
            ensure!(
                current.flushed >= end.flushed,
                "incompatible PostgreSQL fleet prefix"
            );
            if current.ticket == end.ticket && self.base() == Some(&record.base) {
                let latest = self
                    .tail()
                    .last()
                    .context("missing PostgreSQL fleet commit")?;
                ensure!(
                    current == end
                        && latest.wal.pieces == record.group.wal.pieces
                        && latest.wal.start == record.previous.flushed,
                    "divergent PostgreSQL fleet commit"
                );
            }
            return Ok(false);
        }
        ensure!(
            self.head.generation == record.generation
                && self.head.epoch == record.epoch
                && self.base() == Some(&record.base)
                && current == record.previous,
            "gap or stale generation in PostgreSQL fleet recovery"
        );
        self.append(record.group).await?;
        Ok(true)
    }

    pub async fn claim(
        store: Arc<dyn ObjectStore>,
        prefix: &str,
        cell: &str,
        epoch: u64,
        fresh: bool,
    ) -> Result<Self> {
        let root = format!("{prefix}cells/{cell}/postgres/");
        let path = crate::cell_runtime::sql_engine::key(prefix, cell);
        let (mut head, version) = match store.get(&path).await {
            Ok(obj) => {
                ensure!(
                    obj.meta.size <= MAX_HEAD as u64,
                    "oversized PostgreSQL manifest"
                );
                let version = UpdateVersion {
                    e_tag: obj.meta.e_tag.clone(),
                    version: obj.meta.version.clone(),
                };
                let head: Head = serde_json::from_slice(&obj.bytes().await?)
                    .context("invalid PostgreSQL head or conflicting SQL database engine")?;
                ensure!(
                    head.format == 1
                        && head.scope == cell
                        && head.epoch <= epoch
                        && head.generation > 0
                        && head.revision > 0
                        && (head.archive > 0) == head.base.is_some()
                        && head.base.is_some() == head.end.is_some(),
                    "incompatible or stale PostgreSQL activation"
                );
                if head.base.is_none() {
                    ensure!(
                        head.window.previous.is_none() && head.window.groups.is_empty(),
                        "missing PostgreSQL base"
                    );
                }
                (head, Some(version))
            }
            Err(Error::NotFound { .. }) => {
                // Legacy SQLite owners have no marker. Never infer an
                // empty PostgreSQL history on recovery or takeover.
                ensure!(fresh, "PGlite requires a fresh SQL database identity");
                for suffix in ["ltx", "postgres"] {
                    let old = Path::from(format!("{prefix}cells/{cell}/{suffix}"));
                    let listing = store.list_with_delimiter(Some(&old)).await?;
                    ensure!(
                        listing.common_prefixes.is_empty() && listing.objects.is_empty(),
                        "SQL database already has physical history"
                    );
                }
                (
                    Head {
                        engine: Engine::Pglite,
                        format: 1,
                        scope: cell.to_owned(),
                        epoch,
                        generation: 0,
                        revision: 0,
                        archive: 0,
                        base: None,
                        end: None,
                        window: Window::default(),
                    },
                    None,
                )
            }
            Err(e) => return Err(e.into()),
        };
        head.epoch = epoch;
        head.generation = head
            .generation
            .checked_add(1)
            .context("PostgreSQL activation counter exhausted")?;
        let mut journal = Self {
            store,
            root,
            key: path,
            version,
            head,
            published_bytes: 0,
            published: None,
            pending: None,
        };
        journal.publish().await?;
        Ok(journal)
    }

    async fn publish(&mut self) -> Result<()> {
        // Even a fence with identical data must change an ETag-based store's
        // version. A timed-out predecessor may still be trying its old CAS.
        self.head.revision = self
            .head
            .revision
            .checked_add(1)
            .context("PostgreSQL revision exhausted")?;
        let body = serde_json::to_vec(&self.head)?;
        ensure!(
            body.len() <= MAX_HEAD,
            "PostgreSQL manifest exceeds size limit"
        );
        self.published_bytes = body.len();
        let mode = match self.version.take() {
            Some(version) => {
                ensure!(
                    version.e_tag.is_some() || version.version.is_some(),
                    "missing PostgreSQL manifest version"
                );
                PutMode::Update(version)
            }
            None => PutMode::Create,
        };
        let put = self
            .store
            .put_opts(&self.key, body.into(), mode.into())
            .await
            .context("PGlite manifest publication failed, fence activation")?;
        ensure!(
            put.e_tag.is_some() || put.version.is_some(),
            "store did not return a PGlite manifest version"
        );
        self.version = Some(put.into());
        self.published = self.head.end;
        Ok(())
    }

    /// Reconcile a missing response without campaigning for ownership. A
    /// new claimant, even in the same epoch, has a different generation.
    /// Only an exact match may invalidate outstanding conditional writes.
    pub async fn resume(&mut self) -> Result<()> {
        let prior = self
            .published
            .context("cannot resume without a published base")?;
        let object = self.store.get(&self.key).await?;
        ensure!(
            object.meta.size <= MAX_HEAD as u64,
            "oversized PostgreSQL head"
        );
        let version = UpdateVersion {
            e_tag: object.meta.e_tag.clone(),
            version: object.meta.version.clone(),
        };
        let head: Head = serde_json::from_slice(&object.bytes().await?)?;
        ensure!(
            head.format == 1
                && head.scope == self.head.scope
                && head.epoch == self.head.epoch
                && head.generation == self.head.generation
                && head.revision > 0
                && (head.archive > 0) == head.base.is_some()
                && head.base.is_some()
                && head
                    .end
                    .is_some_and(|end| end.ticket >= prior.ticket && end.flushed >= prior.flushed),
            "lost PostgreSQL generation or proven history"
        );
        self.head = head;
        self.version = Some(version);
        self.publish().await?;
        // A follower may already have acknowledged this group even when
        // the archive timed out. Never reuse its ticket on another branch.
        if let Some(record) = self.pending.clone() {
            self.fold(record).await?;
            self.pending = None;
        }
        Ok(())
    }

    /// Stage immutable data in the next generation. This writer has no
    /// CAS version and cannot update the existing head. The active journal
    /// remains authoritative until the owner drains and verifies the suffix.
    pub fn staging(&self) -> Result<Self> {
        let mut staged = Self {
            store: self.store.clone(),
            root: self.root.clone(),
            key: self.key.clone(),
            head: Head {
                engine: Engine::Pglite,
                format: 1,
                scope: self.head.scope.clone(),
                epoch: self.head.epoch,
                generation: self.head.generation,
                revision: self.head.revision,
                archive: self.head.archive,
                base: None,
                end: None,
                window: Window::default(),
            },
            version: None,
            published: None,
            published_bytes: 0,
            pending: None,
        };
        staged.begin_snapshot()?;
        Ok(staged)
    }

    pub fn begin_snapshot(&mut self) -> Result<u64> {
        self.head.archive = self
            .head
            .archive
            .checked_add(1)
            .context("PostgreSQL archive exhausted")?;
        Ok(self.head.archive)
    }

    pub fn archive(&self) -> u64 {
        self.head.archive
    }

    pub fn sweep(&self, snapshot: &Snapshot) -> Result<Sweep> {
        ensure!(
            self.published == self.head.end
                && self.version.is_some()
                && self.head.window.previous.is_none()
                && self.head.window.groups.is_empty()
                && self.end() == Some(snapshot.base.wal.end),
            "unpublished PostgreSQL snapshot"
        );
        let reference = Piece::of(&serde_json::to_vec(snapshot)?)?;
        ensure!(
            self.base() == Some(&reference),
            "wrong PostgreSQL collection root"
        );
        let mut live = std::collections::BTreeSet::new();
        for (piece, origin) in snapshot.base.pieces.iter().zip(&snapshot.origins) {
            live.insert(self.path_at(piece, *origin)?);
        }
        Ok(Sweep {
            store: self.store.clone(),
            prefix: Path::from(format!("{}data", self.root)),
            before: self.head.archive,
            live,
        })
    }

    pub fn paging_source(&self) -> (String, Arc<dyn ObjectStore>) {
        (self.root.clone(), self.store.clone())
    }

    pub(super) fn path_at(&self, piece: &Piece, archive: u64) -> Result<Path> {
        piece.validate()?;
        ensure!(
            (1..=self.head.archive).contains(&archive),
            "invalid PostgreSQL archive number"
        );
        Ok(Path::from(format!(
            "{}data/{archive}/{}",
            self.root, piece.sha256
        )))
    }

    fn path(&self, piece: &Piece) -> Result<Path> {
        self.path_at(piece, self.head.archive)
    }

    pub async fn get(&self, piece: &Piece) -> Result<Bytes> {
        let bytes = self.download(piece).await?;
        piece.check(&bytes)?;
        Ok(bytes)
    }

    /// The physical restore writer verifies the digest on a blocking worker
    /// before consuming the bytes. Metadata readers must use get instead.
    pub(super) async fn download(&self, piece: &Piece) -> Result<Bytes> {
        self.download_at(piece, self.head.archive).await
    }

    pub(super) async fn download_at(&self, piece: &Piece, archive: u64) -> Result<Bytes> {
        let obj = self.store.get(&self.path_at(piece, archive)?).await?;
        ensure!(
            obj.meta.size == piece.bytes as u64,
            "invalid PostgreSQL archive length"
        );
        Ok(obj.bytes().await?)
    }

    pub async fn put(&self, bytes: Vec<u8>) -> Result<Piece> {
        let piece = Piece::of(&bytes)?;
        self.put_checked(&piece, bytes).await?;
        Ok(piece)
    }

    pub async fn put_checked(&self, piece: &Piece, bytes: Vec<u8>) -> Result<()> {
        match self
            .store
            .put_opts(&self.path(piece)?, bytes.into(), PutMode::Create.into())
            .await
        {
            Ok(_) => {}
            Err(Error::AlreadyExists { .. } | Error::Precondition { .. }) => {
                self.get(piece).await?;
            }
            Err(e) => return Err(e.into()),
        }
        Ok(())
    }

    pub fn base(&self) -> Option<&Piece> {
        self.head.base.as_ref()
    }

    pub fn end(&self) -> Option<Position> {
        self.head.end
    }

    pub async fn replace(&mut self, base: Piece, position: Position) -> Result<()> {
        if let Some(prior) = self.head.end {
            ensure!(
                prior.ticket == position.ticket && position.flushed >= prior.flushed,
                "replacement PostgreSQL base misses proven commits"
            );
        }
        self.head.base = Some(base);
        self.head.end = Some(position);
        self.head.window = Window::default();
        self.publish().await
    }

    pub async fn append(&mut self, mut group: Group) -> Result<()> {
        let previous = self.end().context("missing PostgreSQL base")?;
        group.wal.validate(previous)?;
        if !group.inline.is_empty() {
            ensure!(group.wal.pieces.len() == 1, "invalid inline WAL group");
            group.wal.pieces[0].check(&group.inline)?;
        }
        // Both objects are immutable. Stage them together on a rollover,
        // then wait for both results before constructing the conditional head.
        let spill = self.published_bytes >= WINDOW_LIMIT && !self.head.window.groups.is_empty();
        let window = async {
            if spill {
                let bytes = serde_json::to_vec(&self.head.window)?;
                return anyhow::Ok(Some(self.put(bytes).await?));
            }
            Ok(None)
        };
        let payload = async {
            if group.inline.len() as u64 > INLINE_LIMIT {
                self.put_checked(&group.wal.pieces[0], std::mem::take(&mut group.inline))
                    .await?;
            }
            anyhow::Ok(())
        };
        let (previous, stored) = futures_util::future::join(window, payload).await;
        stored?;
        if let Some(piece) = previous? {
            self.head.window = Window {
                previous: Some(piece),
                groups: Vec::new(),
            };
        }
        self.head.end = Some(group.wal.end);
        self.head.window.groups.push(group);
        self.publish().await
    }

    /// Only retain window references while locating the oldest group.
    /// A long history must not force all of its WAL into memory at once.
    pub async fn history(&self) -> Result<Vec<Piece>> {
        let mut refs = Vec::new();
        let mut cursor = self.head.window.previous.clone();
        let mut newer = self.head.window.groups.first().map(|g| g.wal.start);
        while let Some(piece) = cursor {
            ensure!(piece.bytes as usize <= PIECE_SIZE, "oversized WAL window");
            let window: Window = serde_json::from_slice(&self.get(&piece).await?)?;
            let first = window
                .groups
                .first()
                .context("empty PostgreSQL history window")?;
            ensure!(
                newer.is_some_and(|end| first.wal.start < end),
                "cyclic PostgreSQL history"
            );
            newer = Some(first.wal.start);
            refs.push(piece);
            cursor = window.previous;
        }
        refs.reverse();
        Ok(refs)
    }

    pub async fn groups(&self, piece: &Piece) -> Result<Vec<Group>> {
        Ok(serde_json::from_slice::<Window>(&self.get(piece).await?)?.groups)
    }

    pub fn tail(&self) -> &[Group] {
        &self.head.window.groups
    }
}

#[cfg(test)]
#[path = "journal_tests.rs"]
mod tests;
