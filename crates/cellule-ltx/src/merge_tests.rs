// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Merges on the real object store client, over a bucket that a test can cut
//! short, refuse or hold back.

use super::*;
use crate::client::object_store::{ObjectStoreClient, ObjectStoreConfig, MULTIPART_THRESHOLD};
use crate::ltx::{decode_file_pages, encode_file_v0_5_2, Header, VERSION};
use futures_util::stream::BoxStream;
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, UploadPart,
};
use std::future::poll_fn;
use std::sync::{Arc, LazyLock, Mutex};
use std::task::Poll;

const PAGE: u32 = 4096;

/// What happened to the uploads and reads of a [`Bucket`].
#[derive(Debug, Default)]
struct Log {
    /// The bytes of each part, in the order of the upload.
    parts: Vec<usize>,
    completed: usize,
    aborted: usize,
    /// The bytes of each read, in the order in which they ended.
    reads: Vec<u64>,
    /// Reads that never end.
    held: usize,
}

#[derive(Debug, Default)]
struct Bucket {
    objects: Arc<InMemory>,
    log: Arc<Mutex<Log>>,
    /// The part of an upload that the bucket refuses, counted from one.
    refused_part: Option<usize>,
    /// Reads of a file from this offset on never end.
    held_from: Option<u64>,
    /// Each read needs a blocking thread, as with the local development store.
    reads_block: bool,
}

impl std::fmt::Display for Bucket {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("test bucket")
    }
}

#[derive(Debug)]
struct Upload {
    upload: Box<dyn MultipartUpload>,
    log: Arc<Mutex<Log>>,
    refused_part: Option<usize>,
}

#[async_trait::async_trait]
impl MultipartUpload for Upload {
    fn put_part(&mut self, data: PutPayload) -> UploadPart {
        let mut log = self.log.lock().unwrap();
        log.parts.push(data.content_length());
        if self.refused_part == Some(log.parts.len()) {
            return Box::pin(async {
                Err(object_store::Error::Generic {
                    store: "test",
                    source: "the bucket refused a part".into(),
                })
            });
        }
        self.upload.put_part(data)
    }

    async fn complete(&mut self) -> object_store::Result<PutResult> {
        self.log.lock().unwrap().completed += 1;
        self.upload.complete().await
    }

    async fn abort(&mut self) -> object_store::Result<()> {
        self.log.lock().unwrap().aborted += 1;
        self.upload.abort().await
    }
}

#[async_trait::async_trait]
impl ObjectStore for Bucket {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.objects.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        Ok(Box::new(Upload {
            upload: self.objects.put_multipart_opts(path, options).await?,
            log: self.log.clone(),
            refused_part: self.refused_part,
        }))
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> object_store::Result<GetResult> {
        if self.reads_block {
            LtxHost::default().run_blocking(|| ()).await.unwrap();
        }
        let result = self.objects.get_opts(path, options).await?;
        if self
            .held_from
            .is_some_and(|from| result.range.start >= from)
        {
            self.log.lock().unwrap().held += 1;
            std::future::pending::<()>().await;
        }
        let len = result.range.end - result.range.start;
        self.log.lock().unwrap().reads.push(len);
        Ok(result)
    }

    async fn delete(&self, path: &Path) -> object_store::Result<()> {
        self.objects.delete(path).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.objects.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> object_store::Result<ListResult> {
        self.objects.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.objects.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> object_store::Result<()> {
        self.objects.copy_if_not_exists(from, to).await
    }
}

/// The history of one cell in a bucket.
struct Cell {
    bucket: Arc<Bucket>,
    /// For the merges.
    client: ObjectStoreClient,
    /// For the test, past what the bucket logs and refuses.
    direct: ObjectStoreClient,
    sources: Vec<FileInfo>,
}

impl Cell {
    fn new(bucket: Bucket) -> Self {
        let bucket = Arc::new(bucket);
        let config = ObjectStoreConfig::default;
        Self {
            client: ObjectStoreClient::with_store(config(), bucket.clone()),
            direct: ObjectStoreClient::with_store(config(), bucket.objects.clone()),
            bucket,
            sources: Vec::new(),
        }
    }

    /// Adds a file that changes `pages` of a database of `commit` pages.
    async fn add(&mut self, txids: (u64, u64), commit: u32, pages: impl Iterator<Item = u32>) {
        let (min_txid, max_txid) = (TXID(txids.0), TXID(txids.1));
        let header = Header {
            version: VERSION,
            flags: HEADER_FLAG_NO_CHECKSUM,
            page_size: PAGE,
            commit,
            min_txid,
            max_txid,
            ..Default::default()
        };
        let pages: Vec<_> = pages.map(|pgno| (pgno, page(pgno, max_txid.0))).collect();
        let bytes = encode_file_v0_5_2(&header, &pages, 0).unwrap();
        let file = self.direct.write_ltx_file(1, min_txid, max_txid, &bytes);
        self.sources.push(file.await.unwrap());
    }

    /// An image of 18 MiB and two smaller files. The last shrinks the database.
    async fn with_large_history(bucket: Bucket) -> Self {
        let mut cell = Self::new(bucket);
        cell.add((1, 10), 4_500, 1..=4_500).await;
        cell.add((11, 20), 4_500, (3..=4_500).step_by(5)).await;
        cell.add((21, 21), 4_490, 1..=2).await;
        cell
    }

    /// Merges all sources from transaction 5 on into a file of level 2.
    async fn merge(&self, stopped: impl Future<Output = ()>) -> Result<FileInfo> {
        let sources = self.sources.iter().cloned();
        FileMerge {
            sources: sources.map(|file| (&self.client, file)).collect(),
            level: 2,
            min_txid: TXID(5),
        }
        .run(&self.client, &LtxHost::default(), stopped)
        .await
    }

    /// Merges, and expects an error that says `cause` and leaves nothing.
    async fn fail(&self, cause: &str, stopped: impl Future<Output = ()>) {
        let error = self.merge(stopped).await.unwrap_err().to_string();
        assert!(error.contains(cause), "{error}");
        assert!(self.direct.ltx_files(2, TXID(0)).await.unwrap().is_empty());
        let log = self.bucket.log.lock().unwrap();
        assert_eq!(log.completed, 0);
    }

    fn aborted(&self) -> usize {
        self.bucket.log.lock().unwrap().aborted
    }
}

/// A page as one transaction left it. It does not compress, so a file is about
/// as large as its pages.
fn page(pgno: u32, txid: u64) -> Vec<u8> {
    static NOISE: LazyLock<Vec<u8>> = LazyLock::new(|| {
        let mut state = 1_u64;
        let noise = std::iter::repeat_with(|| {
            state = state
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            (state >> 56) as u8
        });
        noise.take(PAGE as usize).collect()
    });
    let mut page = NOISE.clone();
    page[..4].copy_from_slice(&pgno.to_be_bytes());
    page[4..12].copy_from_slice(&txid.to_be_bytes());
    page
}

async fn never() {
    std::future::pending().await
}

#[tokio::test]
async fn a_merged_file_holds_the_newest_page_of_every_source() {
    let cell = Cell::with_large_history(Bucket::default()).await;
    let merged = cell.merge(never()).await.unwrap();

    let listed = cell.direct.ltx_files(2, TXID(0)).await.unwrap();
    let name = |file: &FileInfo| (file.level, file.min_txid, file.max_txid, file.size);
    assert_eq!(listed.iter().map(name).collect::<Vec<_>>(), [name(&merged)]);
    assert_eq!((merged.min_txid, merged.max_txid), (TXID(5), TXID(21)));

    let bytes = cell.direct.open_ltx_file(2, TXID(5), TXID(21)).await;
    let bytes = bytes.unwrap();
    let header = Header::parse(&bytes).unwrap();
    assert_eq!((header.min_txid, header.max_txid), (TXID(5), TXID(21)));
    assert_eq!(header.commit, 4_490);
    let newest = (1..=4_490).map(|pgno| {
        let txid = match pgno {
            1..=2 => 21,
            _ if pgno % 5 == 3 => 20,
            _ => 10,
        };
        (pgno, page(pgno, txid))
    });
    // The decoder also checks the file's page index and its checksum.
    let pages = decode_file_pages(&bytes).unwrap();
    assert!(newest.eq(pages), "the merged file holds other pages");

    // Neither a source nor the output was ever in memory as a whole. Some
    // stores accept only parts of one size, the last excepted.
    let log = cell.bucket.log.lock().unwrap();
    assert!(log.reads.iter().all(|read| *read <= MAX_RANGE_BYTES));
    let (last, parts) = log.parts.split_last().unwrap();
    assert!(parts.len() > 2);
    assert!(parts.iter().all(|part| *part == parts[0]));
    assert!(parts[0] >= MULTIPART_THRESHOLD && *last <= parts[0]);
    assert_eq!((log.completed, log.aborted), (1, 0));
}

#[tokio::test]
async fn a_small_file_needs_one_request() {
    let mut cell = Cell::new(Bucket::default());
    cell.add((1, 10), 9, 1..=9).await;
    cell.add((11, 11), 9, 4..=4).await;
    let merged = cell.merge(never()).await.unwrap();

    let bytes = cell.direct.open_ltx_file(2, TXID(5), TXID(11)).await;
    let bytes = bytes.unwrap();
    assert_eq!(merged.size, bytes.len() as i64);
    assert_eq!(decode_file_pages(&bytes).unwrap()[3].1, page(4, 11));
    let log = cell.bucket.log.lock().unwrap();
    assert_eq!((log.reads.len(), log.parts.len()), (2, 0));
}

#[tokio::test]
async fn a_source_that_cannot_be_read_publishes_nothing() {
    // The merge notices this one at the end, long after the upload began.
    let mut cell = Cell::with_large_history(Bucket::default()).await;
    cell.sources[0].size += 1;
    cell.fail("shorter than listed", never()).await;
    assert_eq!(cell.aborted(), 1);

    let cell = Cell::with_large_history(Bucket::default()).await;
    let gone = &cell.sources[1..2];
    cell.direct.delete_ltx_files(gone).await.unwrap();
    cell.fail("not found", never()).await;
}

#[tokio::test]
async fn sources_that_do_not_fit_together_publish_nothing() {
    let mut cell = Cell::new(Bucket::default());
    cell.add((1, 10), 9, 1..=9).await;
    cell.add((11, 20), 9, 2..=3).await;
    cell.add((21, 21), 9, 4..=4).await;

    let second = cell.sources.remove(1);
    cell.fail("corrupted", never()).await;

    // The content of another file, under the name of the second.
    let other = cell.direct.open_ltx_file(1, TXID(21), TXID(21)).await;
    let other = other.unwrap();
    let written = cell
        .direct
        .write_ltx_file(1, second.min_txid, second.max_txid, &other)
        .await;
    cell.sources.insert(1, written.unwrap());
    cell.fail("corrupted", never()).await;
}

#[tokio::test]
async fn a_refused_part_aborts_the_upload() {
    let bucket = Bucket {
        refused_part: Some(2),
        ..Default::default()
    };
    let cell = Cell::with_large_history(bucket).await;
    cell.fail("the bucket refused a part", never()).await;
    assert_eq!(cell.aborted(), 1);
}

#[tokio::test]
async fn a_stopped_merge_aborts_its_upload() {
    let bucket = Bucket {
        held_from: Some(12 << 20),
        ..Default::default()
    };
    let cell = Cell::with_large_history(bucket).await;
    let log = cell.bucket.log.clone();
    // The upload has begun, and the merge waits for a read that never ends.
    let stuck = poll_fn(|_| {
        let log = log.lock().unwrap();
        match log.held > 0 && !log.parts.is_empty() {
            true => Poll::Ready(()),
            false => Poll::Pending,
        }
    });
    cell.fail("the merge was stopped", stuck).await;
    assert_eq!(cell.aborted(), 1);
}

#[tokio::test]
async fn a_merge_that_has_read_everything_can_still_be_stopped() {
    // One file is small enough for a single request, and one needs parts.
    for pages in [9, 2_000] {
        let mut cell = Cell::new(Bucket::default());
        cell.add((1, 10), pages, 1..=pages).await;
        cell.add((11, 11), pages, 4..=4).await;
        let log = cell.bucket.log.clone();
        let all_read = poll_fn(|_| match log.lock().unwrap().reads.len() {
            2 => Poll::Ready(()),
            _ => Poll::Pending,
        });
        cell.fail("the merge was stopped", all_read).await;
    }
}

#[test]
fn a_merge_needs_no_blocking_thread_while_it_waits() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .max_blocking_threads(1)
        .enable_time()
        .build()
        .unwrap();
    runtime.block_on(async {
        let bucket = Bucket {
            reads_block: true,
            ..Default::default()
        };
        let cell = Cell::with_large_history(bucket).await;
        // Without a limit, a merge that needs a second thread waits for ever.
        #[allow(clippy::disallowed_methods)] // No execution domain is here.
        let limit = tokio::time::sleep(std::time::Duration::from_secs(60));
        cell.merge(limit).await.unwrap();
    });
}
