// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Object-store requests of a settled idle fleet node, by operation, outcome
//! and key shape. Idle requests are what a deployment pays for while it
//! serves nothing. Run it on demand; it idles for minutes:
//!
//! ```sh
//! IDLE_SETTLE_S=60 IDLE_WINDOW_S=120 cargo test -p cellar-main \
//!   --test idle_object_requests -- --ignored --nocapture
//! ```
//!
//! The node uses production defaults: a 10 s lease, the default node-log,
//! replication and maintenance policy, and one cell written three times.
#![allow(clippy::disallowed_methods)]
#[allow(dead_code)]
#[path = "support/html.rs"]
mod fixture;
use anyhow::Result;
use cellar::bucket::Bucket;
use cellar::engine_api::HttpResponse;
use cellar::fleet::hosting::SignedPeerTransport;
use cellar::sdk::*;
use futures_util::{stream::BoxStream, TryStreamExt as _};
use object_store::{list::*, path::Path, *};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};

#[derive(Debug)]
struct Counted {
    store: Arc<dyn ObjectStore>,
    counts: Mutex<BTreeMap<String, u64>>,
}

impl std::fmt::Display for Counted {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("counted")
    }
}

fn shape(key: &str) -> String {
    let mut out = String::new();
    let mut digits = false;
    for c in key.chars() {
        if c.is_ascii_digit() || (digits && c.is_ascii_hexdigit()) {
            if !digits {
                out.push('#');
                digits = true;
            }
        } else {
            digits = false;
            out.push(c);
        }
    }
    out
}

impl Counted {
    fn note(&self, op: &str, key: &str, outcome: &str) {
        *self
            .counts
            .lock()
            .unwrap()
            .entry(format!("{op:6} {outcome:4} {}", shape(key)))
            .or_default() += 1;
    }

    fn take(&self) -> BTreeMap<String, u64> {
        std::mem::take(&mut self.counts.lock().unwrap())
    }
}

fn outcome<T>(result: &object_store::Result<T>) -> &'static str {
    match result {
        Ok(_) => "ok",
        Err(object_store::Error::NotFound { .. }) => "404",
        Err(object_store::Error::Precondition { .. }) => "412",
        Err(object_store::Error::NotModified { .. }) => "304",
        Err(object_store::Error::AlreadyExists { .. }) => "409",
        Err(_) => "err",
    }
}

#[async_trait::async_trait]
impl ObjectStore for Counted {
    async fn put_opts(
        &self,
        path: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult, object_store::Error> {
        let r = self.store.put_opts(path, payload, opts).await;
        self.note("PUT", path.as_ref(), outcome(&r));
        r
    }

    async fn put_multipart_opts(
        &self,
        path: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>, object_store::Error> {
        self.note("MPUT", path.as_ref(), "-");
        self.store.put_multipart_opts(path, opts).await
    }

    async fn get_opts(
        &self,
        path: &Path,
        opts: GetOptions,
    ) -> Result<GetResult, object_store::Error> {
        let op = if opts.head { "HEAD" } else { "GET" };
        let r = self.store.get_opts(path, opts).await;
        self.note(op, path.as_ref(), outcome(&r));
        r
    }

    async fn head(&self, path: &Path) -> Result<ObjectMeta, object_store::Error> {
        let r = self.store.head(path).await;
        self.note("HEAD", path.as_ref(), outcome(&r));
        r
    }

    async fn delete(&self, path: &Path) -> Result<(), object_store::Error> {
        let r = self.store.delete(path).await;
        self.note("DELETE", path.as_ref(), outcome(&r));
        r
    }

    fn list(
        &self,
        prefix: Option<&Path>,
    ) -> BoxStream<'static, Result<ObjectMeta, object_store::Error>> {
        self.note("LIST", prefix.map(|p| p.as_ref()).unwrap_or(""), "-");
        self.store.list(prefix)
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta, object_store::Error>> {
        self.note("LIST", prefix.map(|p| p.as_ref()).unwrap_or(""), "off");
        self.store.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(
        &self,
        prefix: Option<&Path>,
    ) -> Result<ListResult, object_store::Error> {
        self.note("LISTD", prefix.map(|p| p.as_ref()).unwrap_or(""), "-");
        self.store.list_with_delimiter(prefix).await
    }

    async fn copy(&self, from: &Path, to: &Path) -> Result<(), object_store::Error> {
        self.note("COPY", to.as_ref(), "-");
        self.store.copy(from, to).await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<(), object_store::Error> {
        self.note("COPYNX", to.as_ref(), "-");
        self.store.copy_if_not_exists(from, to).await
    }
}

#[async_trait::async_trait]
impl PaginatedListStore for Counted {
    async fn list_paginated(
        &self,
        prefix: Option<&str>,
        options: PaginatedListOptions,
    ) -> Result<PaginatedListResult, object_store::Error> {
        self.note("LISTP", prefix.unwrap_or(""), "-");
        let prefix = prefix.unwrap_or_default();
        let after = options.page_token.as_deref().or(options.offset.as_deref());
        let mut rows = self.store.list(None).try_collect::<Vec<_>>().await?;
        rows.sort_by(|a, b| a.location.cmp(&b.location));
        let mut entries: Vec<(String, Option<Path>, Option<ObjectMeta>)> = Vec::new();
        for meta in rows {
            let key = meta.location.to_string();
            let Some(remainder) = key.strip_prefix(prefix) else {
                continue;
            };
            if after.is_some_and(|after| key.as_str() <= after) {
                continue;
            }
            let common = options.delimiter.as_deref().and_then(|delimiter| {
                remainder.find(delimiter).map(|index| {
                    Path::from(format!("{prefix}{}{}", &remainder[..index], delimiter))
                })
            });
            if let Some(common) = common {
                if let Some((last, Some(previous), _)) = entries.last_mut() {
                    if *previous == common {
                        *last = key;
                        continue;
                    }
                }
                entries.push((key, Some(common), None));
            } else {
                entries.push((key, None, Some(meta)));
            }
        }
        let limit = options.max_keys.unwrap_or(usize::MAX);
        let truncated = entries.len() > limit;
        entries.truncate(limit);
        let page_token = truncated
            .then(|| entries.last().map(|entry| entry.0.clone()))
            .flatten();
        let mut result = ListResult {
            common_prefixes: Vec::new(),
            objects: Vec::new(),
        };
        for (_, common, object) in entries {
            if let Some(common) = common {
                result.common_prefixes.push(common);
            }
            if let Some(object) = object {
                result.objects.push(object);
            }
        }
        Ok(PaginatedListResult { result, page_token })
    }
}

struct Account;

impl Cell for Account {
    fn invoke(self: Arc<Self>, context: Context, event: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(request) = event else {
                return Ok(Output::Done);
            };
            let storage = context.storage()?;
            let mut count = storage
                .get_json("count")?
                .and_then(|v| v.as_u64())
                .unwrap_or(0);
            if request.method == "POST" {
                count += 1;
                storage.put_json("count", &serde_json::json!(count))?;
            }
            Ok(Output::Http(HttpResponse {
                status: 200,
                body: count.to_string().into_bytes(),
                headers: Vec::new(),
                stream: None,
                websocket: None,
                write_position: None,
                observed_position: None,
            }))
        })
    }
}

fn applications() -> Result<CompiledApplications> {
    CompiledApplications::default().register("embedded-node", "test", move || {
        Ok(Arc::new(
            Registry::new(|context, event| {
                Box::pin(async move {
                    let Invocation::Fetch(request) = event else {
                        return Ok(Output::Done);
                    };
                    let cell = context.namespace("ACCOUNTS")?.get_by_name("repo");
                    Ok(Output::Http(cell.fetch(&context, request).await?))
                })
            })
            .cell("Account", move |_, _| Ok(Arc::new(Account)))?,
        ))
    })
}

fn report(label: &str, counts: BTreeMap<String, u64>, seconds: f64) {
    let total: u64 = counts.values().sum();
    let mut rows: Vec<_> = counts.into_iter().collect();
    rows.sort_by_key(|row| std::cmp::Reverse(row.1));
    eprintln!(
        "=== {label}: {total} requests in {seconds:.0}s = {:.2}/s",
        total as f64 / seconds
    );
    for (key, count) in rows {
        eprintln!("{:8.3}/s {count:6} {key}", count as f64 / seconds);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "an idle measurement that runs for minutes; see the module docs"]
async fn idle_node_object_requests() -> Result<()> {
    let directory = tempfile::tempdir()?;

    struct Core(Option<tokio::runtime::Runtime>);

    impl Drop for Core {
        fn drop(&mut self) {
            self.0.take().unwrap().shutdown_background();
        }
    }
    let core = Core(Some(
        tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?,
    ));
    let base = Bucket::open_dev(&directory.path().join("fleet.sqlite"))?;
    let counted = Arc::new(Counted {
        store: base.store.clone(),
        counts: Default::default(),
    });
    let bucket = Bucket::from_clients(
        counted.clone(),
        counted.clone(),
        counted.clone(),
        base.backend,
        base.name.clone(),
        base.prefix.clone(),
    )?;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let internal_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let probe_signer = Arc::new(PeerProbeSigner::generate());
    let peer_auth = Arc::new(PeerAuth::new([11; 32], "idle")?);
    let peer_http = reqwest::Client::new();
    let fleet = NodeFleet {
        lease_bucket: bucket.clone(),
        replica_storage: ReplicaStorage::new(
            bucket.store.clone(),
            ReplicaStorageOptions {
                prefix: bucket.prefix.clone(),
                ..Default::default()
            },
        )?,
        bucket,
        replication: ReplicationOptions::default(),
        log_transport: Arc::new(SignedPeerTransport::from_clients(
            peer_http.clone(),
            peer_http.clone(),
            peer_auth.clone(),
        )),
        log: LogOptions::default(),
        fleet_durability: true,
    };
    let actor = ActorOptions {
        core: ActorPolicy {
            max_resident: 64,
            max_cached_routes: 2048,
            max_activations: 8,
            max_evictions: 4,
            max_releases: 4,
            max_outbound_websockets: 8,
            ownership_on_evict: OwnershipOnEvict::Sticky,
            require_node_lease: true,
            peer_protocol: cellar::peer_auth::PROTOCOL_VERSION,
            operation_deadline_ms: Some(30_000),
            owner_log_recovery_backoff_ms: 1_000,
            owner_log_recovery_attempts: 3,
            alarm_resident_ms: 3_600_000,
            idle_evict_ms: None,
            pressure: Default::default(),
        },
        lease_ttl_ms: 10_000,
        placement_weight: 1,
        generation: probe_signer.public_key_hex(),
        resume_generation: None,
    };
    let config = NodeConfig::new(
        ActorIdentity {
            node: "idle".into(),
            advertise: internal_listener.local_addr()?.to_string(),
            region: "test".into(),
        },
        actor,
        directory.path().join("node"),
    );
    let services = NodeServices {
        wall_clock: None,
        http_client: None,
        host_executor: tokio::runtime::Handle::current(),
        core_executor: core.0.as_ref().unwrap().handle().clone(),
        listener,
        internal_listener,
        peer_http,
        peer_auth,
        probe_signer,
        fleet: Some(fleet),
        containers: None,
        metrics: None,
    };
    let mut graph = fixture::graph("embedded-node", "", vec!["Account".into()]);
    graph.primary.options.bindings = vec![("ACCOUNTS".into(), "Account".into())];
    let node = Node::start(config, services, graph, applications()?)
        .await
        .inspect_err(|e| eprintln!("start: {e:#}"))?;
    while !node.is_ready().await? {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    report("startup", counted.take(), 1.0);
    let client = reqwest::Client::new();
    for _ in 0..3 {
        let r = client
            .post(format!("http://{}/", node.info().public_address))
            .send()
            .await?;
        eprintln!("POST {} {}", r.status(), r.text().await?);
    }
    let settle: u64 = std::env::var("IDLE_SETTLE_S")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(60);
    let window: u64 = std::env::var("IDLE_WINDOW_S")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(120);
    tokio::time::sleep(Duration::from_secs(settle)).await;
    report("write+settle", counted.take(), settle as f64);
    tokio::time::sleep(Duration::from_secs(window)).await;
    report("idle", counted.take(), window as f64);
    node.shutdown(ShutdownMode::Preserve).await?;
    Ok(())
}
