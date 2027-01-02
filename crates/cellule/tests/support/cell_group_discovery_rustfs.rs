// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Count HTTP requests at the S3 client boundary for the entire mixed fleet.
//! The managed fixture, service publishers and ordinary lease workers all
//! use this one meter. No application probes run in the idle interval.
use super::super::{process_fleet::Workers, rustfs::StoreConfig, RaftDiscoveryMode, SeededCells};
use super::{asyncrt, mono_ms, sleep, ApplicationProbe, AssignmentLoad, Monitor};
use anyhow::{ensure, Context, Result};
use cellule::bucket::{Bucket, StorageBackend};
use cellule::sdk::consensus::*;
use object_store::{
    aws::{AmazonS3, AmazonS3Builder, S3ConditionalPut},
    client::{
        HttpClient, HttpConnector, HttpError, HttpRequest, HttpResponse, HttpService,
        ReqwestConnector,
    },
    path::Path,
    prefix::PrefixStore,
    ClientOptions, ObjectStore, RetryConfig,
};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::json;
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

const SECONDS: usize = 30;

type Backing = (Arc<dyn ObjectStore>, Arc<dyn ObjectStore>, (Bucket, Bucket));

#[derive(Default, Debug, Serialize, Deserialize)]
struct Counts {
    attempts: BTreeMap<String, BTreeMap<String, usize>>,
    read_detail: BTreeMap<String, BTreeMap<String, usize>>,
    statuses: BTreeMap<u16, usize>,
    pending: usize,
    cancelled: usize,
    #[serde(skip)]
    renewed: BTreeSet<String>,
}

type Sample = Arc<Mutex<Counts>>;

// All processes run on one kernel. Only the storage children journal
// submission times. Parent cutoffs exclude the control pipe round trips.
fn stamp() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("system clock")
        .as_nanos() as u64
}

#[derive(Debug)]
enum Active {
    Local(Sample),
    Journal(Vec<(u64, Sample)>),
}

#[derive(Clone, Debug, Default)]
pub(in super::super) struct Meter(Arc<Mutex<Option<Active>>>);

#[derive(Serialize, Deserialize)]
pub(in super::super) struct StorageSample {
    pid: u32,
    trust: u64,
    leases: BTreeSet<String>,
    counts: Counts,
}

impl Counts {
    fn add(&mut self, other: Counts) {
        for (target, source) in [
            (&mut self.attempts, other.attempts),
            (&mut self.read_detail, other.read_detail),
        ] {
            for (family, verbs) in source {
                let entry = target.entry(family).or_default();
                for (verb, n) in verbs {
                    *entry.entry(verb).or_default() += n;
                }
            }
        }
        for (status, n) in other.statuses {
            *self.statuses.entry(status).or_default() += n;
        }
        self.renewed.extend(other.renewed);
        self.pending += other.pending;
        self.cancelled += other.cancelled;
    }
}

impl Meter {
    pub(in super::super) fn arm(&self) -> Result<()> {
        let mut active = self.0.lock();
        ensure!(active.is_none());
        *active = Some(Active::Journal(Vec::new()));
        Ok(())
    }

    pub(in super::super) async fn collect(
        &self,
        start: u64,
        end: u64,
        trust: u64,
    ) -> Result<StorageSample> {
        let Some(Active::Journal(events)) = self.0.lock().take() else {
            anyhow::bail!("missing worker journal")
        };
        let mut counts = Counts::default();
        let deadline = mono_ms() + 6000;
        for (time, sample) in events {
            if !(start..end).contains(&time) {
                continue;
            }
            while Arc::strong_count(&sample) > 1 && mono_ms() < deadline {
                sleep(Duration::from_millis(5)).await;
            }
            counts.add(
                Arc::into_inner(sample)
                    .context("worker HTTP still running")?
                    .into_inner(),
            );
        }
        ensure!(counts.pending == 0);
        Ok(StorageSample {
            pid: std::process::id(),
            trust,
            leases: std::mem::take(&mut counts.renewed),
            counts,
        })
    }
}

#[derive(Debug)]
struct Client {
    meter: Meter,
    inner: HttpClient,
}

impl HttpConnector for Meter {
    fn connect(&self, options: &ClientOptions) -> object_store::Result<HttpClient> {
        Ok(HttpClient::new(Client {
            meter: self.clone(),
            inner: ReqwestConnector::default().connect(options)?,
        }))
    }
}

fn family(key: &str) -> &'static str {
    if key.contains("/ordinary/nodes/") {
        "lease"
    } else if key.contains("/ordinary/") {
        "ordinary"
    } else if key.contains("/fleet/availability-batches/") {
        "heartbeat"
    } else if key.contains("/fleet/service-read-grants/") {
        "service_grant"
    } else if key.ends_with("/fleet/head") {
        "fleet_head"
    } else if key.contains("/fleet/") {
        "fleet_metadata"
    } else if key.contains("/cell-group-archives/") || key.contains("/archives/") {
        "archive"
    } else if key.contains("/raft/") && key.contains("/nodes/") {
        "node_directory"
    } else if key.contains("/cell-groups/") {
        "group_directory"
    } else {
        "other_raft"
    }
}

pub(in super::super) fn production_archive() -> Result<bool> {
    match std::env::var("CELLULE_BENCH_PRODUCTION_ARCHIVE") {
        Ok(value) => Ok(value.parse()?),
        Err(std::env::VarError::NotPresent) => Ok(false),
        Err(error) => Err(error.into()),
    }
}

// Fixed labels only. Never record a key, a bucket, or a query string.
fn read_detail(key: &str) -> &'static str {
    if key.ends_with("/ownership/registry") {
        "registry"
    } else if key.ends_with("/ownership/identity") {
        "identity"
    } else if key.ends_with("/head") {
        "head"
    } else if key.ends_with("/pin") {
        "pin"
    } else {
        ["roots", "tails", "indexes", "entries", "chunks", "pages"]
            .into_iter()
            .find(|kind| key.split('/').any(|part| part == *kind))
            .unwrap_or("other")
    }
}

fn method(req: &HttpRequest) -> &'static str {
    match req.method().as_str() {
        "GET"
            if req.uri().query().is_some_and(|q| {
                q.split('&')
                    .any(|x| x.starts_with("list-type=") || x == "versions")
            }) =>
        {
            "LIST"
        }
        "GET" => "GET",
        "HEAD" => "HEAD",
        "PUT" => "PUT",
        "DELETE" => "DELETE",
        "POST" => "POST",
        _ => "OTHER",
    }
}

// Charge at submission, even for failed or cancelled attempts. A response
// completing across a window boundary belongs to the original sample.
struct Pending(Option<Sample>);

impl Drop for Pending {
    fn drop(&mut self) {
        if let Some(counts) = self.0.take() {
            let mut c = counts.lock();
            c.pending -= 1;
            c.cancelled += 1;
        }
    }
}

#[async_trait::async_trait]
impl HttpService for Client {
    async fn call(&self, req: HttpRequest) -> Result<HttpResponse, HttpError> {
        let sample = match self.meter.0.lock().as_mut() {
            Some(Active::Local(sample)) => Some(sample.clone()),
            Some(Active::Journal(events)) => {
                let sample = Sample::default();
                events.push((stamp(), sample.clone()));
                Some(sample)
            }
            None => None,
        };
        let Some(counts) = sample else {
            return self.inner.execute(req).await;
        };
        let key = req.uri().path();
        let family = family(key);
        let verb = method(&req);
        let lease = (family == "lease" && verb == "PUT")
            .then(|| hex::encode(Sha256::digest(key.as_bytes())));
        {
            let mut c = counts.lock();
            c.pending += 1;
            if matches!(family, "archive" | "group_directory")
                && matches!(verb, "GET" | "HEAD" | "LIST")
            {
                *c.read_detail
                    .entry(family.into())
                    .or_default()
                    .entry(read_detail(key).into())
                    .or_default() += 1;
            }
            *c.attempts
                .entry(family.into())
                .or_default()
                .entry(verb.into())
                .or_default() += 1;
        }
        let mut pending = Pending(Some(counts.clone()));
        let result = self.inner.execute(req).await;
        let status = result.as_ref().map_or(0, |r| r.status().as_u16());
        let mut c = counts.lock();
        pending.0 = None;
        c.pending -= 1;
        *c.statuses.entry(status).or_default() += 1;
        if let Some(key) = lease.filter(|_| (200..300).contains(&status)) {
            c.renewed.insert(key);
        }
        result
    }
}

pub(in super::super) struct Window {
    name: &'static str,
    start: u64,
    pub(in super::super) since: u64,
    meter: Meter,
}

impl Window {
    pub(in super::super) async fn finish(self, workload: serde_json::Value) -> Result<()> {
        self.complete(workload, None).await
    }

    pub(in super::super) async fn complete(
        self,
        mut workload: serde_json::Value,
        workers: Option<&Workers>,
    ) -> Result<()> {
        workload["archive_interval_ms"] = json!(if production_archive()? {
            cellule::raft::hosting::CellGroupArchiveLimits::default().background_interval_ms
        } else {
            100
        });
        let Some(Active::Local(sample)) = self.meter.0.lock().take() else {
            anyhow::bail!("missing S3 sample")
        };
        let end = stamp();
        let elapsed_ms = mono_ms() - self.start;
        let deadline = mono_ms() + 6000;
        // Wait for every charged attempt to finish recording, never include
        // requests submitted after the cutoff in this window's denominator.
        while Arc::strong_count(&sample) != 1 && mono_ms() < deadline {
            sleep(Duration::from_millis(5)).await;
        }
        let mut c = Arc::into_inner(sample)
            .context("pending HTTP")?
            .into_inner();
        let coordinator = workers.map(|_| json!(&c));
        let mut storage = Vec::new();
        if let Some(workers) = workers {
            ensure!(
                (end - self.since).abs_diff(elapsed_ms * 1_000_000) < 10_000_000,
                "wall clock stepped"
            );
            let mut trust = 0;
            let mut pids = BTreeSet::new();
            for sample in workers.collect(self.since, end).await? {
                ensure!(pids.insert(sample.pid) && sample.pid != std::process::id());
                if self.name != "repair" {
                    ensure!(sample.trust > 0 && sample.leases.len() == 1);
                }
                trust += sample.trust;
                storage.push(json!({"pid":sample.pid,"trust_reads":sample.trust,"leases":sample.leases.len(),"http":sample.counts}));
                c.renewed.extend(sample.leases);
                c.add(sample.counts);
            }
            ensure!(pids.len() == 4);
            if self.name != "repair" {
                workload["managed_trust_reads"] = json!(trust);
            }
        }
        let renewed = c.renewed.len();
        eprintln!(
            "verified fleet S3 {}",
            json!({
                "window":self.name,"elapsed_ms":elapsed_ms,"http":c, "storage":storage, "coordinator_http":coordinator,
                "leases_renewed":renewed,"workload":workload,
            })
        );
        ensure!(c.pending == 0);
        ensure!(c
            .statuses
            .keys()
            .all(|&s| s > 0 && s < 500 && s != 403 && s != 401));
        if self.name != "repair" {
            ensure!(
                renewed == 4,
                "expected lease renewal by all four storage hosts"
            );
            for (path, verb) in [("heartbeat", "PUT"), ("fleet_head", "GET")] {
                ensure!(
                    c.attempts.get(path).is_some_and(|v| v.contains_key(verb)),
                    "missing {path} {verb}"
                );
            }
        }
        Ok(())
    }
}

impl Meter {
    pub(in super::super) fn open(&self) -> Result<Backing> {
        let cfg = StoreConfig::load("full-fleet", false)?;
        let client = |name: &str| -> Result<Arc<AmazonS3>> {
            Ok(Arc::new(
                AmazonS3Builder::new()
                    .with_bucket_name(name)
                    .with_endpoint(&cfg.endpoint)
                    .with_access_key_id(&cfg.access)
                    .with_secret_access_key(&cfg.secret)
                    .with_region("us-east-1")
                    .with_allow_http(true)
                    .with_conditional_put(S3ConditionalPut::ETagMatch)
                    .with_retry(RetryConfig {
                        max_retries: 0,
                        ..Default::default()
                    })
                    .with_http_connector(self.clone())
                    .build()?,
            ))
        };
        let bucket = || -> Result<Bucket> {
            let ordinary = client(&cfg.bucket)?;
            Bucket::from_clients(
                ordinary.clone(),
                client(&cfg.bucket)?,
                ordinary,
                StorageBackend::S3,
                cfg.bucket.clone(),
                format!("{}/ordinary/", cfg.prefix),
            )
        };
        let managed: Arc<dyn ObjectStore> = client(&cfg.bucket)?;
        // Only heartbeat proofs need historical versions. Keep the hot
        // mutable catalog head on a normal conditional-write bucket.
        let name = std::env::var("CELLULE_BENCH_VERSIONED_BUCKET")?;
        ensure!(!name.is_empty());
        let history: Arc<dyn ObjectStore> = client(&name)?;
        Ok((
            Arc::new(PrefixStore::new(managed, Path::parse(&cfg.prefix)?)),
            Arc::new(PrefixStore::new(history, Path::parse(&cfg.prefix)?)),
            (bucket()?, bucket()?),
        ))
    }

    pub(in super::super) fn begin(&self, name: &'static str) -> Window {
        eprintln!("all-paths start {name}");
        let mut current = self.0.lock();
        assert!(current.is_none());
        *current = Some(Active::Local(Arc::default()));
        Window {
            meter: self.clone(),
            name,
            start: mono_ms(),
            since: stamp(),
        }
    }

    pub(in super::super) async fn run(
        &self,
        load: &AssignmentLoad,
        monitors: &[Monitor],
        revision: u64,
        storage: Storage<'_>,
    ) -> Result<()> {
        let workers = match storage {
            Storage::Local(_, seeds) => {
                ensure!(seeds.len() == 2 && monitors.len() == 1000);
                None
            }
            Storage::Independent(workers) => {
                ensure!(monitors.len() == 996);
                Some(workers)
            }
        };
        ensure!(load.targets.len() == 996);
        let rate = match std::env::var("CELLULE_BENCH_ASSIGNMENTS_PER_SEC") {
            Ok(value) => value.parse::<usize>()?,
            Err(std::env::VarError::NotPresent) => 100,
            Err(error) => return Err(error.into()),
        };
        ensure!((1..=1000).contains(&rate));
        for name in ["idle", "hot", "uniform"] {
            sleep(Duration::from_secs(5)).await;
            check(monitors, revision)?;
            if let Some(workers) = workers {
                workers.arm(revision).await?;
            }
            let before = load.catalog.object_traffic().activity;
            let window = self.begin(name);
            let mut workload = if name == "idle" {
                sleep(Duration::from_secs(SECONDS as u64)).await;
                json!({"assignments":0, "quorum_writes":0})
            } else {
                let (calls, writes) = futures_util::join!(
                    assignments(load, name == "hot", rate, window.start),
                    async {
                        match storage {
                            Storage::Local(host, seeds) => {
                                commands(host, seeds, name == "hot", window.start).await
                            }
                            Storage::Independent(workers) => workers.commands(name == "hot").await,
                        }
                    }
                );
                if calls.is_err() || writes.is_err() {
                    if let Some(Active::Local(sample)) = self.0.lock().take() {
                        eprintln!(
                            "incomplete fleet S3 {name} {}",
                            serde_json::to_string(&*sample.lock())?
                        );
                    }
                }
                let mut work = calls.with_context(|| format!("{name} assignments"))?;
                work["quorum_writes"] = json!(writes?);
                work
            };
            let after = load.catalog.object_traffic().activity;
            let reads = |c: cellule::bucket::ObjectTraffic| c.gets + c.heads + c.lists;
            let trust = reads(after.managed_trust) - reads(before.managed_trust);
            let phases = [
                reads(after.client_resolve) - reads(before.client_resolve),
                reads(after.client_confirm) - reads(before.client_confirm),
                reads(after.server_admit) - reads(before.server_admit),
            ];
            workload["assignment_reads"] = json!(phases.iter().sum::<u64>());
            workload["assignment_phase_reads"] = json!({
                "resolve": phases[0], "confirm": phases[1], "admit": phases[2],
            });
            workload["managed_trust_reads"] = json!(trust);
            window.complete(workload, workers).await?;
            ensure!(workers.is_some() || trust > 0, "no independent trust polls");
            check(monitors, revision)?;
        }
        Ok(())
    }
}

#[derive(Clone, Copy)]
pub(in super::super) enum Storage<'a> {
    Local(&'a RaftCells, &'a [SeededCells]),
    Independent(&'a Workers),
}

pub(in super::super) fn check(monitors: &[Monitor], revision: u64) -> Result<()> {
    for owner in monitors {
        let page = owner.page(None, 1)?.context("missing owner")?;
        ensure!(
            page.fresh
                && page.mode == RaftDiscoveryMode::Active
                && page.phase == "active"
                && page.observed_revision >= revision,
            "inactive or stale owner"
        );
    }
    Ok(())
}

async fn assignments(
    load: &AssignmentLoad,
    hot: bool,
    rate: usize,
    start: u64,
) -> Result<serde_json::Value> {
    // At 1,000/s schedule 20 callers together every 20 ms. The busy
    // endpoint still admits only 32 dials. Charge all queueing to the
    // original scheduled time, including a late caller's previous turn.
    let callers = rate.min(100);
    let burst = if hot { (rate / 50).max(1) } else { 1 };
    let capacity = Arc::new(tokio::sync::Semaphore::new(if hot { 28 } else { callers }));
    let mut tasks = Vec::new();
    for caller in 0..callers {
        let targets = load.targets.clone();
        let capacity = capacity.clone();
        let work = async move {
            let mut times = Vec::new();
            for i in (caller..rate * SECONDS).step_by(callers) {
                let due = start + (i / burst * burst * 1000 / rate) as u64;
                asyncrt::sleep_until(due).await;
                let _permit = capacity.acquire().await?;
                let (resolver, addr, peer) = &targets[if hot { 0 } else { i % targets.len() }];
                ApplicationProbe::assign(resolver, *addr, *peer)
                    .await
                    .with_context(|| format!("caller {caller} assignment {i}"))?;
                times.push(mono_ms().saturating_sub(due));
            }
            Ok::<_, anyhow::Error>(times)
        };
        match load.domain.spawn_on(&load.remote, work) {
            Ok(task) => tasks.push(task),
            Err(e) => {
                futures_util::future::join_all(tasks).await;
                return Err(e.into());
            }
        }
    }
    let participants = tasks.len();
    let mut results = Vec::new();
    for result in futures_util::future::join_all(tasks).await {
        let times = result??;
        ensure!(!times.is_empty());
        results.extend(times);
    }
    ensure!(results.len() == rate * SECONDS);
    results.sort_unstable();
    Ok(json!({
        "assignments":results.len(), "target_per_sec":rate,
        "callers":participants, "burst":burst,
        "p99_ms":results[(results.len() * 99).div_ceil(100) - 1],
    }))
}

pub(in super::super) async fn commands(
    host: &RaftCells,
    seeds: &[SeededCells],
    hot: bool,
    start: u64,
) -> Result<usize> {
    let mut total = 0;
    // Each even-length window restores the initial value before the existing
    // receipt and post-repair image checks. Use independent client IDs.
    for i in 0..SECONDS {
        asyncrt::sleep_until(start + i as u64 * 1000).await;
        for seed in seeds {
            let cell = host.cell(seed.cells[0].clone())?;
            let client =
                ClientId::new([u8::try_from(30 + i + if hot { 0 } else { SECONDS })?; 16])?;
            let id = CommandId::new(client, 1)?;
            let until = u64::try_from(asyncrt::wall_ms())? + 60_000;
            let delta = if i.is_multiple_of(2) { 1i64 } else { -1i64 };
            let receipt = cell
                .command(
                    &cell.contract("Add")?,
                    delta.to_be_bytes().to_vec(),
                    CommandOptions::new(id, until),
                )
                .await?;
            ensure!(
                receipt.id == id
                    && receipt.durability == Durability::Quorum
                    && receipt.result == (if delta == 1 { 8i64 } else { 7i64 }).to_be_bytes()
            );
            total += 1;
        }
    }
    asyncrt::sleep_until(start + SECONDS as u64 * 1000).await;
    Ok(total)
}
