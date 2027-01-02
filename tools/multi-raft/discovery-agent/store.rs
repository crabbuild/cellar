// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Local adapter attempts, including background work. Do not extrapolate
//! provider charges from these counts. Only the application directory can
//! be made unavailable, leaving node lease renewal independent of the drill.
use cellule::bucket::{Bucket, StaticCredentials};
use futures_util::stream::BoxStream;
use object_store::{path::Path, *};
use std::sync::{
    atomic::{AtomicBool, AtomicU64, Ordering::Relaxed},
    Arc,
};

pub(super) fn open(root: &std::path::Path) -> anyhow::Result<Bucket> {
    let Some(port) = std::env::var_os("DISCOVERY_LOCAL_PORT") else {
        return Bucket::open_dev(&root.join("fleet.sqlite"));
    };
    let port: std::num::NonZeroU16 = port.to_string_lossy().parse()?;
    let bucket = std::env::var("DISCOVERY_LOCAL_BUCKET")?;
    anyhow::ensure!(
        bucket.starts_with("discovery-local-")
            && bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'-'),
        "expected disposable bucket"
    );
    Bucket::open(
        &format!("s3://{bucket}"),
        Some(&format!("http://127.0.0.1:{port}")),
        "us-east-1",
        Some(StaticCredentials {
            access_key_id: std::env::var("DISCOVERY_LOCAL_ACCESS")?,
            secret_access_key: std::env::var("DISCOVERY_LOCAL_SECRET")?,
            session_token: None,
        }),
        None,
    )
}

#[derive(Debug, Default)]
pub(super) struct Meter {
    unavailable: AtomicBool,
    reads: AtomicU64,
    heads: AtomicU64,
    writes: AtomicU64,
    directory_reads: AtomicU64,
    directory_misses: AtomicU64,
    lease_reads: AtomicU64,
    rejected: AtomicU64,
    read_bytes: AtomicU64,
    write_bytes: AtomicU64,
}

impl Meter {
    pub(super) fn install(bucket: &mut Bucket) -> Arc<Self> {
        let meter = Arc::new(Self::default());
        for inner in [&mut bucket.store, &mut bucket.cas_store] {
            *inner = Arc::new(Store {
                inner: inner.clone(),
                meter: meter.clone(),
            });
        }
        meter
    }

    pub(super) fn outage(&self, blocked: bool) {
        self.unavailable.store(blocked, Relaxed);
    }

    pub(super) fn snapshot(&self) -> serde_json::Value {
        serde_json::json!({
            "directory_reads": self.directory_reads.load(Relaxed),
            "directory_misses": self.directory_misses.load(Relaxed),
            "lease_reads": self.lease_reads.load(Relaxed),
            "read_range_bytes":self.read_bytes.load(Relaxed),
            "put_payload_bytes":self.write_bytes.load(Relaxed),
            "get":self.reads.load(Relaxed), "head":self.heads.load(Relaxed),
            "put":self.writes.load(Relaxed), "blocked":self.rejected.load(Relaxed)
        })
    }
}

#[derive(Debug)]
struct Store {
    inner: Arc<dyn ObjectStore>,
    meter: Arc<Meter>,
}

impl std::fmt::Display for Store {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("local discovery qualification")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Store {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        options: PutOptions,
    ) -> Result<PutResult> {
        self.meter.writes.fetch_add(1, Relaxed);
        self.meter
            .write_bytes
            .fetch_add(payload.content_length() as u64, Relaxed);
        self.inner.put_opts(path, payload, options).await
    }

    async fn get_opts(&self, path: &Path, options: GetOptions) -> Result<GetResult> {
        let counter = if options.head {
            &self.meter.heads
        } else {
            &self.meter.reads
        };
        counter.fetch_add(1, Relaxed);
        let directory = path.as_ref().starts_with("fleet/services-v1/");
        if directory {
            self.meter.directory_reads.fetch_add(1, Relaxed);
            if self.meter.unavailable.load(Relaxed) {
                self.meter.rejected.fetch_add(1, Relaxed);
                return Err(Error::Generic {
                    store: "qualification",
                    source: "service directory unavailable".into(),
                });
            }
        } else if path.as_ref().starts_with("nodes/") {
            self.meter.lease_reads.fetch_add(1, Relaxed);
        }
        let head = options.head;
        let result = self.inner.get_opts(path, options).await;
        if directory && matches!(result, Err(Error::NotFound { .. })) {
            self.meter.directory_misses.fetch_add(1, Relaxed);
        }
        let result = result?;
        if !head {
            self.meter
                .read_bytes
                .fetch_add(result.range.end - result.range.start, Relaxed);
        }
        Ok(result)
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        options: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(path, options).await
    }

    async fn delete(&self, path: &Path) -> Result<()> {
        self.inner.delete(path).await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
        self.inner.copy_if_not_exists(from, to).await
    }
}
