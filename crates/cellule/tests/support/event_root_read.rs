// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Hold actual root responses after reading their exact bytes and tokens.
//! An after-claim cut also holds concurrent responses so another read cannot
//! complete recovery before the controller applies its metadata fault.
//! This gate supplies no replacement metadata or durability verdict.

use anyhow::{Context as _, Result};
use bytes::Bytes;
use cellule::node_log::{FollowerStore, TailRange, TailReq};
use futures_util::{stream::BoxStream, StreamExt as _};
use object_store::{path::Path, *};
use std::sync::{
    atomic::{AtomicBool, AtomicUsize, Ordering},
    Arc, Mutex,
};
use tokio::sync::Semaphore;

/// A follower's row: sequence, cell, cell epoch, transaction and frame bytes.
type Row = (u64, String, u64, u64, Vec<u8>);

#[derive(Debug)]
pub(super) struct RootReadCut {
    store: Arc<dyn ObjectStore>,
    key: String,
    skip: AtomicUsize,
    claimant: Option<String>,
    hold_all: bool,
    captured: AtomicBool,
    bytes: Mutex<Option<Bytes>>,
    pub entered: Semaphore,
    pub release: Semaphore,
}

impl RootReadCut {
    pub fn new(store: Arc<dyn ObjectStore>, key: String) -> Arc<Self> {
        Self::after_reads(store, key, 0)
    }

    pub fn after_reads(store: Arc<dyn ObjectStore>, key: String, skip: usize) -> Arc<Self> {
        Self::configured(store, key, skip, None, false)
    }

    pub fn after_claim(store: Arc<dyn ObjectStore>, key: String, claimant: String) -> Arc<Self> {
        Self::configured(store, key, 0, Some(claimant), true)
    }

    /// Hold every actual response until one controller permit releases them.
    pub fn all_reads(store: Arc<dyn ObjectStore>, key: String) -> Arc<Self> {
        Self::configured(store, key, 0, None, true)
    }

    fn configured(
        store: Arc<dyn ObjectStore>,
        key: String,
        skip: usize,
        claimant: Option<String>,
        hold_all: bool,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            key,
            skip: AtomicUsize::new(skip),
            claimant,
            hold_all,
            captured: AtomicBool::new(false),
            bytes: Mutex::new(None),
            entered: Semaphore::new(0),
            release: Semaphore::new(0),
        })
    }

    pub fn snapshot(&self) -> Result<serde_json::Value> {
        let bytes = self
            .bytes
            .lock()
            .unwrap()
            .clone()
            .context("root read was not captured")?;
        Ok(serde_json::from_slice(&bytes)?)
    }
}

impl std::fmt::Display for RootReadCut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("root read cut")
    }
}

#[async_trait::async_trait]
impl ObjectStore for RootReadCut {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.store.put_opts(path, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.store.put_multipart_opts(path, opts).await
    }

    async fn get_opts(&self, path: &Path, opts: GetOptions) -> object_store::Result<GetResult> {
        let result = self.store.get_opts(path, opts).await?;
        if path.as_ref() != self.key {
            return Ok(result);
        }
        if self
            .skip
            .fetch_update(Ordering::AcqRel, Ordering::Acquire, |left| {
                left.checked_sub(1)
            })
            .is_ok()
            || !self.hold_all && self.captured.load(Ordering::Acquire)
        {
            return Ok(result);
        }
        let meta = result.meta.clone();
        let range = result.range.clone();
        let attributes = result.attributes.clone();
        let bytes = result.bytes().await?;
        let selected = self.claimant.as_ref().is_none_or(|claimant| {
            serde_json::from_slice::<serde_json::Value>(&bytes)
                .ok()
                .is_some_and(|root| {
                    root["log"]["state"] == "recovering"
                        && root["log"]["claimant"] == claimant.as_str()
                })
        });
        let first = selected && !self.captured.swap(true, Ordering::AcqRel);
        if first {
            *self.bytes.lock().unwrap() = Some(bytes.clone());
            self.entered.add_permits(1);
        }
        if first || self.hold_all && self.captured.load(Ordering::Acquire) {
            let permit =
                self.release
                    .acquire()
                    .await
                    .map_err(|error| object_store::Error::Generic {
                        store: "root-read-cut",
                        source: Box::new(error),
                    })?;
            if !self.hold_all {
                permit.forget();
            }
            // For a shared read cut, returning this permit releases every
            // concurrent response through the same controller barrier.
        }
        Ok(GetResult {
            payload: GetResultPayload::Stream(
                futures_util::stream::once(async move { Ok(bytes) }).boxed(),
            ),
            meta,
            range,
            attributes,
        })
    }

    async fn delete(&self, path: &Path) -> object_store::Result<()> {
        self.store.delete(path).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.store.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.store.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.store.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.store.copy_if_not_exists(from, to).await
    }
}

pub(super) fn follower_proof(
    root: &std::path::Path,
    lease: &serde_json::Value,
) -> Result<Vec<(String, Vec<u8>)>> {
    let lineage = lease["lineage"].as_str().context("proof lineage missing")?;
    let generation = lease["generation"]
        .as_str()
        .context("proof generation missing")?;
    anyhow::ensure!(
        lineage.len() == 32
            && generation.len() == 64
            && lineage
                .bytes()
                .chain(generation.bytes())
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    );
    let mut rows = Vec::new();
    let mut total = 0usize;
    for member in lease["log"]["ensemble"]
        .as_array()
        .context("proof ensemble missing")?
    {
        let member = member.as_str().context("non-string follower")?;
        let label = match member {
            "refusal-source" => "source",
            "refusal-witness" => "witness",
            _ => anyhow::bail!("unexpected proof member"),
        };
        let leaf = root
            .join(label)
            .join("peerlog/refusal-destination")
            .join(lineage)
            .join(generation);
        let entries = match std::fs::read_dir(&leaf) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        for entry in entries {
            let entry = entry?;
            anyhow::ensure!(
                rows.len() < 100 && entry.file_type()?.is_file(),
                "unexpected or excessive follower files"
            );
            let bytes = usize::try_from(entry.metadata()?.len())?;
            total = total
                .checked_add(bytes)
                .context("follower proof size overflow")?;
            anyhow::ensure!(
                total <= 32 << 20,
                "fixture proof inventory exceeded its bound"
            );
            rows.push((
                format!(
                    "{label}/{}",
                    entry
                        .file_name()
                        .to_str()
                        .context("invalid proof filename")?
                ),
                std::fs::read(entry.path())?,
            ));
        }
    }
    rows.sort_by(|a, b| a.0.cmp(&b.0));
    anyhow::ensure!(
        rows.iter().any(|(name, _)| name.ends_with(".batch")),
        "no retained committed follower batch"
    );
    Ok(rows)
}

/// What a recovery would read from each follower in `proof`: its range and rows.
///
/// A seal moves acknowledged rows from the journal into a batch file, so file
/// names alone cannot show whether a row was kept. This opens a private copy,
/// because opening a follower's log folds its journal.
pub(super) async fn follower_rows(
    proof: &[(String, Vec<u8>)],
    lease: &serde_json::Value,
) -> Result<Vec<(String, TailRange, Vec<Row>)>> {
    let part = |key: &str| lease[key].as_str().context("proof session missing");
    let leader = format!(
        "refusal-destination/{}/{}",
        part("lineage")?,
        part("generation")?
    );
    let copy = tempfile::tempdir()?;
    let mut members = std::collections::BTreeSet::new();
    for (name, bytes) in proof {
        let (label, file) = name.split_once('/').context("invalid proof name")?;
        let leaf = copy.path().join(label).join("peerlog").join(&leader);
        std::fs::create_dir_all(&leaf)?;
        std::fs::write(leaf.join(file), bytes)?;
        members.insert(label);
    }
    let mut found = Vec::new();
    for label in members {
        let node = format!("refusal-{label}");
        let store = FollowerStore::new(&copy.path().join(label), None, &node);
        let leader = leader.clone();
        let tail = store.tail(&TailReq { leader }).await?;
        anyhow::ensure!(
            tail.range.complete && !tail.entries.is_empty(),
            "{node} cannot prove its retained rows: {:?}",
            tail.range
        );
        let rows = tail.entries.into_iter();
        let rows = rows.map(|row| (row.seq, row.cell, row.cell_epoch, row.txid, row.bytes));
        found.push((label.to_owned(), tail.range, rows.collect()));
    }
    Ok(found)
}

// Fault-adapter contract only; these bytes are not a Cellule durability witness.
#[tokio::test]
async fn claimed_root_cut_holds_concurrent_original_responses() -> Result<()> {
    let store: Arc<dyn ObjectStore> = Arc::new(object_store::memory::InMemory::new());
    let key = "nodes/dead.json";
    let path = Path::from(key);
    let bytes = Bytes::from_static(br#"{"log":{"state":"recovering","claimant":"next"}}"#);
    let written = store
        .put_opts(&path, bytes.clone().into(), Default::default())
        .await?;
    let cut = RootReadCut::after_claim(store.clone(), key.into(), "next".into());
    let first = tokio::spawn({
        let cut = cut.clone();
        let path = path.clone();
        async move { cut.get_opts(&path, Default::default()).await }
    });
    tokio::time::timeout(std::time::Duration::from_secs(1), cut.entered.acquire())
        .await??
        .forget();
    let (started, entered) = tokio::sync::oneshot::channel();
    let mut second = tokio::spawn({
        let cut = cut.clone();
        let path = path.clone();
        async move {
            let _ = started.send(());
            cut.get_opts(&path, Default::default()).await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(1), entered).await??;
    let early = tokio::time::timeout(std::time::Duration::from_millis(50), &mut second).await;
    let escaped = early.is_ok();
    store.delete(&path).await?;
    cut.release.add_permits(1);
    let first = tokio::time::timeout(std::time::Duration::from_secs(1), first).await???;
    let second = match early {
        Ok(result) => result??,
        Err(_) => tokio::time::timeout(std::time::Duration::from_secs(1), second).await???,
    };
    assert_eq!(first.meta.e_tag, written.e_tag);
    assert_eq!(second.meta.e_tag, written.e_tag);
    assert_eq!(first.bytes().await?, bytes);
    assert_eq!(second.bytes().await?, bytes);
    assert!(matches!(
        cut.get_opts(&path, Default::default()).await,
        Err(object_store::Error::NotFound { .. })
    ));
    anyhow::ensure!(
        !escaped,
        "concurrent root response escaped the held recovery phase"
    );
    Ok(())
}
