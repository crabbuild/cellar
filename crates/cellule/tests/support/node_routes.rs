// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A node learns from the owner itself how long its lease runs. So a route in
//! use needs nothing from the bucket, and still ends when the owner does.
use super::*;
use anyhow::Result;
use futures_util::stream::BoxStream;
use object_store::{path::Path as ObjectPath, *};
use reqwest::Method;
use std::sync::atomic::{AtomicBool, Ordering};

const OWNER: &str = "routes-owner";

/// One node's way to the bucket. Once closed, it cannot see who owns a cell and
/// how long that node's lease runs.
#[derive(Debug)]
struct Blindfold {
    store: Arc<dyn ObjectStore>,
    closed: AtomicBool,
}

impl std::fmt::Display for Blindfold {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("blindfold")
    }
}

#[async_trait::async_trait]
impl ObjectStore for Blindfold {
    async fn get_opts(
        &self,
        path: &ObjectPath,
        options: GetOptions,
    ) -> object_store::Result<GetResult> {
        let name = path.as_ref();
        let hidden = name.ends_with(&format!("nodes/{OWNER}.json")) || name.ends_with("/own.json");
        if hidden && self.closed.load(Ordering::SeqCst) {
            return Err(object_store::Error::Generic {
                store: "blindfold",
                source: format!("{name} is hidden").into(),
            });
        }
        self.store.get_opts(path, options).await
    }

    async fn put_opts(
        &self,
        path: &ObjectPath,
        payload: PutPayload,
        options: PutOptions,
    ) -> object_store::Result<PutResult> {
        self.store.put_opts(path, payload, options).await
    }

    async fn put_multipart_opts(
        &self,
        path: &ObjectPath,
        options: PutMultipartOptions,
    ) -> object_store::Result<Box<dyn MultipartUpload>> {
        self.store.put_multipart_opts(path, options).await
    }

    async fn delete(&self, path: &ObjectPath) -> object_store::Result<()> {
        self.store.delete(path).await
    }

    fn list(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> BoxStream<'static, object_store::Result<ObjectMeta>> {
        self.store.list(prefix)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&ObjectPath>,
    ) -> object_store::Result<ListResult> {
        self.store.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &ObjectPath, to: &ObjectPath) -> object_store::Result<()> {
        self.store.copy(from, to).await
    }

    async fn copy_if_not_exists(
        &self,
        from: &ObjectPath,
        to: &ObjectPath,
    ) -> object_store::Result<()> {
        self.store.copy_if_not_exists(from, to).await
    }
}

async fn a_route_in_use(directory: &Path) -> Result<()> {
    const LEASE: Duration = Duration::from_secs(5);
    let core = Executor::new("routes-core")?;
    let bucket = Bucket::open_dev(&directory.join("fleet.sqlite"))?;
    let blindfold = Arc::new(Blindfold {
        store: bucket.cas_store.clone(),
        closed: AtomicBool::new(false),
    });
    let mut behind = bucket.clone();
    behind.store = blindfold.clone();
    behind.cas_store = blindfold.clone();
    let start = |name: &'static str, bucket: Bucket| {
        let directory = directory.join(name);
        let core = &core;
        async move {
            let (mut config, mut services) =
                inputs(name, &directory, core, Some(bucket), 0).await?;
            config.actor.lease_ttl_ms = LEASE.as_millis() as u64;
            config.startup.recovery_retry_backoff = LEASE;
            config.actor.core.max_cached_routes = 16;
            config.maintenance.fleet_sample_period = Duration::from_secs(60);
            services
                .fleet
                .as_mut()
                .context("fleet inputs")?
                .fleet_durability = false;
            let node = Node::start(config, services, graph(), applications(name, None)?).await?;
            ready(&node).await?;
            Ok::<_, anyhow::Error>(node)
        }
    };
    let client = client()?;
    let owner = start(OWNER, bucket).await?;
    let written = call(&client, &owner, Method::POST, "/").await?;
    ensure!(written == format!("{OWNER}:1"));
    let caller = start("routes-caller", behind).await?;
    let read = || call(&client, &caller, Method::GET, "/");
    ensure!(read().await? == written);

    blindfold.closed.store(true, Ordering::SeqCst);
    let started = std::time::Instant::now();
    // Longer than any copy of the lease that the caller has read before.
    while started.elapsed() < LEASE * 3 / 2 {
        let answer = read()
            .await
            .with_context(|| format!("{:?} without the bucket", started.elapsed()))?;
        ensure!(answer == written);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    blindfold.closed.store(false, Ordering::SeqCst);

    ensure!(matches!(owner.cancel().await?, NodeOutcome::Cancelled));
    let died = std::time::Instant::now();
    loop {
        match read().await {
            Ok(answer) => {
                ensure!(answer == "routes-caller:1", "{answer} after a takeover");
                break;
            }
            Err(error) if died.elapsed() > Duration::from_secs(20) => {
                return Err(error.context("the route outlived its owner"))
            }
            Err(_) => tokio::time::sleep(Duration::from_millis(100)).await,
        }
    }
    stopped(caller).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_route_in_use_needs_no_bucket_and_ends_with_its_owner() -> Result<()> {
    let directory = tempfile::tempdir()?;
    let domain = ExecutionDomain::new(tokio::runtime::Handle::current());
    let result = domain.run(a_route_in_use(directory.path())).await;
    domain.shutdown().await;
    result?
}
