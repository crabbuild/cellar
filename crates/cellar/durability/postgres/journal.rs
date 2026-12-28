// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A conditional head serializes base publication, activation fencing and
//! complete transaction groups. Small WAL records ride in the head to avoid
//! a second storage round trip. Older windows are content addressed.

use anyhow::{ensure, Context, Result};
use bytes::Bytes;
use cellar_pglite::{
    archive::{Piece, Wal, PIECE_SIZE},
    Position,
};
use object_store::{path::Path, Error, ObjectStore, PutMode, UpdateVersion};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

const WINDOW_LIMIT: usize = 64 * 1024;
const MAX_HEAD: usize = 1024 * 1024;
pub(super) const INLINE_LIMIT: u64 = 8192;

#[derive(Debug, Serialize, Deserialize)]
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
}

impl Journal {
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
        };
        journal.publish().await?;
        Ok(journal)
    }

    async fn publish(&mut self) -> Result<()> {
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
        Ok(())
    }

    fn path(&self, piece: &Piece) -> Result<Path> {
        piece.validate()?;
        Ok(Path::from(format!("{}data/{}", self.root, piece.sha256)))
    }

    pub async fn get(&self, piece: &Piece) -> Result<Bytes> {
        let bytes = self.download(piece).await?;
        piece.check(&bytes)?;
        Ok(bytes)
    }

    /// The physical restore writer verifies the digest on a blocking worker
    /// before consuming the bytes. Metadata readers must use get instead.
    pub(super) async fn download(&self, piece: &Piece) -> Result<Bytes> {
        let obj = self.store.get(&self.path(piece)?).await?;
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

    pub async fn append(&mut self, group: Group) -> Result<()> {
        let previous = self.end().context("missing PostgreSQL base")?;
        group.wal.validate(previous)?;
        // Use the prior publication length to avoid serializing the entire
        // active window twice for every transaction.
        if self.published_bytes >= WINDOW_LIMIT && !self.head.window.groups.is_empty() {
            let window = serde_json::to_vec(&self.head.window)?;
            self.head.window = Window {
                previous: Some(self.put(window).await?),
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
