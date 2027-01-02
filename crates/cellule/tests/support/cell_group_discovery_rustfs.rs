// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Count HTTP requests at the S3 client boundary for the entire mixed fleet.
//! The managed fixture, service publishers and ordinary lease workers all
//! use this one meter. No application probes run in the idle interval.
use super::super::{rejoin::Stage, rustfs::StoreConfig, RaftDiscoveryMode, SeededCells, Trial};
use super::{asyncrt, mono_ms, sleep, ApplicationProbe, AssignmentLoad, Monitor};
use anyhow::{ensure, Context, Result};
use cellule::bucket::{Bucket, StorageBackend};
use cellule::sdk::consensus::*;
use http_body_util::BodyExt;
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
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};

const SECONDS: usize = 30;

type Backing = (Arc<dyn ObjectStore>, Arc<dyn ObjectStore>, (Bucket, Bucket));

#[derive(Default, Debug, serde::Serialize)]
struct Counts {
    attempts: BTreeMap<&'static str, BTreeMap<&'static str, usize>>,
    read_detail: BTreeMap<&'static str, BTreeMap<&'static str, usize>>,
    statuses: BTreeMap<u16, usize>,
    #[serde(skip)]
    throttle: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    injected_slow_down: Option<usize>,
    pending: usize,
    cancelled: usize,
    lease_tombstones: usize,
    #[serde(skip)]
    invalid_leases: usize,
    #[serde(skip)]
    renewed: BTreeSet<String>,
}

#[derive(serde::Deserialize)]
struct Lease {
    expires_ms: u64,
}

impl Counts {
    // Fleet retirement CAS-writes an expired node's own key. Charge every
    // PUT, but a zero-expiry tombstone never proves a live host renewed.
    fn record_lease(&mut self, key: String, lease: Option<Lease>) {
        match lease {
            Some(Lease { expires_ms: 0 }) => self.lease_tombstones += 1,
            Some(_) => {
                self.renewed.insert(key);
            }
            None => self.invalid_leases += 1,
        }
    }
}

#[test]
fn retirement_cannot_supply_a_missing_lease_renewal() {
    let mut counts = Counts::default();
    for (key, body) in [
        ("live", r#"{"expires_ms":42,"node":"live"}"#),
        ("live", r#"{"expires_ms":43}"#),
        ("dead", r#"{"expires_ms":0}"#),
        ("unknown", "{}"),
    ] {
        counts.record_lease(key.to_owned(), serde_json::from_str(body).ok());
    }
    assert_eq!(counts.renewed, BTreeSet::from(["live".to_owned()]));
    assert_eq!(counts.lease_tombstones, 1);
    assert_eq!(counts.invalid_leases, 1);
}

type Sample = Arc<Mutex<Counts>>;

#[derive(Clone, Debug, Default)]
pub(in super::super) struct Meter(Arc<Mutex<Option<Sample>>>);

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
        let sample = self.meter.0.lock().clone();
        let Some(counts) = sample else {
            return self.inner.execute(req).await;
        };
        let key = req.uri().path();
        let family = family(key);
        let verb = method(&req);
        let lease =
            (family == "lease" && verb == "PUT").then(|| (key.to_owned(), req.body().clone()));
        let inject = {
            let mut c = counts.lock();
            c.pending += 1;
            if matches!(family, "archive" | "group_directory")
                && matches!(verb, "GET" | "HEAD" | "LIST")
            {
                *c.read_detail
                    .entry(family)
                    .or_default()
                    .entry(read_detail(key))
                    .or_default() += 1;
            }
            *c.attempts
                .entry(family)
                .or_default()
                .entry(verb)
                .or_default() += 1;
            let inject = c.throttle
                && family == "fleet_head"
                && verb == "GET"
                && cellule::bucket::CatalogPurpose::is_managed_trust();
            if inject {
                *c.injected_slow_down.get_or_insert(0) += 1;
            }
            inject
        };
        let mut pending = Pending(Some(counts.clone()));
        let result = if inject {
            let body =
                b"<Error><Code>SlowDown</Code><Message>Reduce request rate</Message></Error>";
            let mut response = HttpResponse::new(body.to_vec().into());
            *response.status_mut() = axum::http::StatusCode::SERVICE_UNAVAILABLE;
            Ok(response)
        } else {
            self.inner.execute(req).await
        };
        let status = result.as_ref().map_or(0, |r| r.status().as_u16());
        let publication = match lease.filter(|_| (200..300).contains(&status)) {
            Some((key, body)) => {
                let record = body
                    .collect()
                    .await
                    .ok()
                    .and_then(|data| serde_json::from_slice(&data.to_bytes()).ok());
                Some((key, record))
            }
            None => None,
        };
        let mut c = counts.lock();
        pending.0 = None;
        c.pending -= 1;
        *c.statuses.entry(status).or_default() += 1;
        if let Some((key, record)) = publication {
            c.record_lease(key, record);
        }
        result
    }
}

pub(in super::super) struct Window {
    name: &'static str,
    start: u64,
    meter: Meter,
}

// Only the independent managed trust reads fail. Leases, heartbeat CAS,
// application authorization and archive writes keep reaching RustFS.
pub(in super::super) struct Throttle(Sample);

impl Drop for Throttle {
    fn drop(&mut self) {
        self.0.lock().throttle = false;
    }
}

impl Window {
    pub(in super::super) fn throttle_trust(&self) -> Result<Throttle> {
        ensure!(self.name == "repair");
        let sample = self.meter.0.lock().clone().context("missing S3 sample")?;
        {
            let mut counts = sample.lock();
            ensure!(!counts.throttle && counts.injected_slow_down.is_none());
            counts.throttle = true;
        }
        Ok(Throttle(sample))
    }

    pub(in super::super) async fn finish(self, mut workload: serde_json::Value) -> Result<()> {
        workload["archive_interval_ms"] = json!(if production_archive()? {
            cellule::raft::hosting::CellGroupArchiveLimits::default().background_interval_ms
        } else {
            100
        });
        let sample = self.meter.0.lock().take().context("missing S3 sample")?;
        let elapsed_ms = mono_ms() - self.start;
        let deadline = mono_ms() + 6000;
        // Wait for every charged attempt to finish recording, never include
        // requests submitted after the cutoff in this window's denominator.
        while Arc::strong_count(&sample) != 1 && mono_ms() < deadline {
            sleep(Duration::from_millis(5)).await;
        }
        let c = sample.lock();
        ensure!(c.invalid_leases == 0, "unclassified successful lease PUT");
        let renewed = c.renewed.len();
        eprintln!(
            "verified fleet S3 {}",
            json!({
                "window":self.name,"elapsed_ms":elapsed_ms,"http":&*c,
                "leases_renewed":renewed,"workload":workload,
            })
        );
        ensure!(c.pending == 0 && Arc::strong_count(&sample) == 1);
        ensure!(!c.throttle);
        let injected = c.injected_slow_down.unwrap_or(0);
        if workload.get("interruption").is_some() {
            ensure!(self.name == "repair" && injected >= 3);
        } else {
            ensure!(injected == 0);
        }
        ensure!(c.statuses.get(&503).copied().unwrap_or(0) == injected);
        ensure!(c
            .statuses
            .keys()
            .all(|&s| { s == 503 || ((200..500).contains(&s) && !matches!(s, 401 | 403 | 429)) }));
        if self.name != "repair" {
            let expected = if self.name == "rejoin" { 3 } else { 4 };
            ensure!(
                renewed == expected,
                "expected {expected} live lease keys, saw {renewed} and {} tombstones",
                c.lease_tombstones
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
        *current = Some(Arc::default());
        Window {
            meter: self.clone(),
            name,
            start: mono_ms(),
        }
    }

    pub(in super::super) fn rejoin(
        &self,
        load: AssignmentLoad,
        committed: Vec<Committed>,
        interrupted: bool,
    ) -> Recovery {
        Recovery {
            load,
            committed,
            interrupted,
            window: self.begin("rejoin"),
        }
    }

    pub(in super::super) async fn run(
        &self,
        load: &AssignmentLoad,
        monitors: &[Monitor],
        revision: u64,
        host: &RaftCells,
        seeds: &[SeededCells],
        trial: Trial,
    ) -> Result<Vec<Committed>> {
        let suspended = trial == Trial::Targeted;
        ensure!(load.targets.len() == 996 && monitors.len() == 1000 && seeds.len() == 2);
        let rate = match std::env::var("CELLULE_BENCH_ASSIGNMENTS_PER_SEC") {
            Ok(value) => value.parse::<usize>()?,
            Err(std::env::VarError::NotPresent) => 100,
            Err(error) => return Err(error.into()),
        };
        ensure!((1..=1000).contains(&rate));
        if let Some(readers) = &load.readers {
            ensure!(
                readers.count() <= rate.min(100),
                "more readers than callers"
            );
        }
        let mut committed = Vec::new();
        for name in ["idle", "hot", "uniform"] {
            sleep(Duration::from_secs(5)).await;
            check(monitors, revision, suspended)?;
            let before = load.catalog.object_traffic().activity;
            let reader_before = load.readers.as_ref().map(|r| r.reads()).transpose()?;
            let window = self.begin(name);
            let mut workload = if name == "idle" {
                sleep(Duration::from_secs(SECONDS as u64)).await;
                json!({"assignments":0, "quorum_writes":0})
            } else {
                let (calls, writes) = futures_util::join!(
                    assignments(load, name == "hot", rate, window.start),
                    commands(
                        host,
                        seeds,
                        name == "hot",
                        window.start,
                        trial != Trial::Active
                    )
                );
                if calls.is_err() || writes.is_err() {
                    if let Some(sample) = self.0.lock().take() {
                        eprintln!(
                            "incomplete fleet S3 {name} {}",
                            serde_json::to_string(&*sample.lock())?
                        );
                    }
                }
                let mut work = calls.with_context(|| format!("{name} assignments"))?;
                let writes = writes?;
                work["quorum_writes"] = json!(writes.len());
                committed.extend(writes);
                work
            };
            let after = load.catalog.object_traffic().activity;
            let reads = |c: cellule::bucket::ObjectTraffic| c.gets + c.heads + c.lists;
            let trust = reads(after.managed_trust) - reads(before.managed_trust);
            let mut phases = [
                reads(after.client_resolve) - reads(before.client_resolve),
                reads(after.client_confirm) - reads(before.client_confirm),
                reads(after.server_admit) - reads(before.server_admit),
            ];
            if let (Some(readers), Some(previous)) = (&load.readers, reader_before) {
                ensure!(
                    phases[0] == 0 && phases[1] == 0,
                    "caller used the provider's catalog"
                );
                let mut deltas = Vec::new();
                let current = readers.reads()?;
                let active = name != "idle";
                let relayed = current.relay.is_some();
                ensure!(relayed == previous.relay.is_some());
                for (last, first) in current.clients.into_iter().zip(previous.clients) {
                    let resolve = last[0]
                        .checked_sub(first[0])
                        .context("resolve read regression")?;
                    let confirm = last[1]
                        .checked_sub(first[1])
                        .context("confirm read regression")?;
                    ensure!(
                        (resolve + confirm > 0) == (active && !relayed),
                        "inactive reader, idle traffic or unexpected direct read"
                    );
                    phases[0] += resolve;
                    phases[1] += confirm;
                    deltas.push([resolve, confirm]);
                }
                workload["reader_phase_reads"] = json!(deltas);
                if let (Some((after, clients)), Some((before, prior))) =
                    (current.relay, previous.relay)
                {
                    let resolve = after[0]
                        .checked_sub(before[0])
                        .context("relay resolve regression")?;
                    let confirm = after[1]
                        .checked_sub(before[1])
                        .context("relay confirm regression")?;
                    ensure!((resolve + confirm > 0) == active);
                    phases[0] += resolve;
                    phases[1] += confirm;
                    let requests: Vec<_> = clients
                        .into_iter()
                        .zip(prior)
                        .map(|(new, old)| {
                            let mut row = [0u64; 6];
                            for i in 0..row.len() {
                                row[i] = new[i]
                                    .checked_sub(old[i])
                                    .context("relay counter regression")?;
                            }
                            ensure!(
                                (row[0] > 0) == active
                                    && (row[1] > 0) == active
                                    && row[4..] == [0, 0]
                            );
                            Ok(row)
                        })
                        .collect::<Result<_>>()?;
                    workload["relay_phase_reads"] = json!([resolve, confirm]);
                    workload["relay_requests"] = json!(requests);
                }
            }
            workload["assignment_reads"] = json!(phases.iter().sum::<u64>());
            workload["assignment_phase_reads"] = json!({
                "resolve": phases[0], "confirm": phases[1], "admit": phases[2],
            });
            workload["managed_trust_reads"] = json!(trust);
            window.finish(workload).await?;
            ensure!(trust > 0, "no independent trust polls");
            check(monitors, revision, suspended)?;
        }
        ensure!(committed.len() == 2 * SECONDS * seeds.len());
        Ok(committed)
    }
}

pub(in super::super) struct Committed {
    receipt: CommandReceipt,
    until: u64,
    delta: i64,
}

pub(in super::super) struct Recovery {
    load: AssignmentLoad,
    committed: Vec<Committed>,
    interrupted: bool,
    window: Window,
}

impl Recovery {
    // Each load window commits one command per second to the first cell
    // of each group. Opposite deltas restore its value but advance its version.
    pub(in super::super) fn load_writes(&self, cell: usize) -> u64 {
        if cell == 0 {
            2 * SECONDS as u64
        } else {
            0
        }
    }

    // A duplicate returns its stored result alongside the *current* observation.
    // The entire sweep must leave the replacement's latest witness unchanged.
    pub(in super::super) async fn replay_load(
        &self,
        host: &RaftCells,
        latest: &CommandReceipt,
        group: usize,
    ) -> Result<()> {
        let history = &latest.version.history;
        let cell = host.cell(history.clone())?;
        let mut count = 0;
        for write in self
            .committed
            .iter()
            .filter(|w| w.receipt.version.history == *history)
        {
            let original = &write.receipt;
            let replay = cell
                .command(
                    &cell.contract("Add")?,
                    write.delta.to_be_bytes().to_vec(),
                    CommandOptions::new(original.id, write.until),
                )
                .await?;
            ensure!(
                replay.id == original.id
                    && replay.result == original.result
                    && replay.durability == Durability::Quorum
                    && replay.version.covers(&original.version) == Ok(true)
                    && replay.version == latest.version
                    && replay.witness == latest.witness,
                "load replay changed the repaired observation for group {group} command {count}"
            );
            count += 1;
        }
        ensure!(count == 2 * SECONDS);
        eprintln!(
            "rejoin Suspended: verified {count} pre-loss receipts on voter 4 for group {group}"
        );
        Ok(())
    }

    pub(in super::super) async fn verify_services(&self, stage: Stage) -> Result<()> {
        let verified = self
            .load
            .verify_processes()
            .await
            .with_context(|| format!("{stage:?} service assignment"))?;
        eprintln!("rejoin {stage:?}: verified {verified} original service process echoes");
        Ok(())
    }

    pub(in super::super) async fn finish(self) -> Result<()> {
        let mut work = json!({
            "assignments": 3 * self.load.targets.len(),
            "load_replays": self.committed.len(),
            "quorum_writes": 12, "exact_replays": 12, "linearizable_reads": 12,
        });
        if self.interrupted {
            work["repair_replays"] = json!(super::super::interruption::WRITES);
        }
        self.window.finish(work).await
    }
}

impl AssignmentLoad {
    pub(in super::super) async fn verify_processes(&self) -> Result<usize> {
        let targets = &self.targets;
        ensure!(targets.len() == 996);
        if let Some(readers) = &self.readers {
            return Box::pin(readers.verify_round(targets)).await;
        }
        // Establish new authenticated connections to every original process.
        // Bound concurrent dials and drain each batch even if a call fails.
        for batch in targets.chunks(16) {
            let calls = batch.iter().map(|(resolver, address, peer)| {
                ApplicationProbe::assign(resolver, *address, *peer)
            });
            for result in futures_util::future::join_all(calls).await {
                result?;
            }
        }
        Ok(targets.len())
    }
}

fn check(monitors: &[Monitor], revision: u64, suspended: bool) -> Result<()> {
    for owner in monitors {
        if suspended {
            super::super::suspended(owner, revision)?;
            ensure!(
                owner.loopback_load_ready(revision, true),
                "stale suspended owner"
            );
            continue;
        }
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
    let queued = load.readers.as_ref().map(|r| r.queued_dials());
    let mut tasks = Vec::new();
    for caller in 0..callers {
        let targets = load.targets.clone();
        let readers = load.readers.clone();
        let capacity = capacity.clone();
        let work = async move {
            let mut times = Vec::new();
            for i in (caller..rate * SECONDS).step_by(callers) {
                let due = start + (i / burst * burst * 1000 / rate) as u64;
                asyncrt::sleep_until(due).await;
                let _permit = capacity.acquire().await?;
                let index = if let Some(readers) = &readers {
                    readers
                        .assign(caller % readers.count(), hot, &targets)
                        .await
                } else {
                    let index = if hot { 0 } else { i % targets.len() };
                    let (resolver, addr, peer) = &targets[index];
                    ApplicationProbe::assign(resolver, *addr, *peer)
                        .await
                        .map(|_| index)
                }
                .with_context(|| format!("caller {caller} assignment {i}"))?;
                times.push((mono_ms().saturating_sub(due), index));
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
    let mut hits = load
        .readers
        .as_ref()
        .map(|r| vec![vec![0u32; load.targets.len()]; r.count()]);
    for (caller, result) in futures_util::future::join_all(tasks)
        .await
        .into_iter()
        .enumerate()
    {
        let times = result??;
        ensure!(!times.is_empty());
        for (elapsed, index) in times {
            results.push(elapsed);
            if let Some(rows) = &mut hits {
                let reader = caller % rows.len();
                rows[reader][index] += 1;
            }
        }
    }
    ensure!(results.len() == rate * SECONDS);
    results.sort_unstable();
    let mut row = json!({
        "assignments":results.len(), "target_per_sec":rate,
        "callers":participants, "burst":burst,
        "p99_ms":results[(results.len() * 99).div_ceil(100) - 1],
    });
    if let (Some(hits), Some(readers), Some(before)) = (hits, &load.readers, queued) {
        for counts in &hits {
            if hot {
                ensure!(counts[0] > 0 && counts[1..].iter().all(|n| *n == 0));
            } else {
                ensure!(
                    counts.iter().max().unwrap() - counts.iter().min().unwrap() <= 1,
                    "uneven named rotation within a reader"
                );
            }
        }
        row["reader_hits"] = json!(hits);
        let waits: Vec<_> = readers
            .queued_dials()
            .into_iter()
            .zip(before)
            .map(|(a, b)| a - b)
            .collect();
        row["reader_queued_dials"] = json!(waits);
        row["resolution"] = json!(if hot { "exact" } else { "named" });
    }
    Ok(row)
}

async fn commands(
    host: &RaftCells,
    seeds: &[SeededCells],
    hot: bool,
    start: u64,
    rejoining: bool,
) -> Result<Vec<Committed>> {
    let mut committed = Vec::new();
    // Each even-length window restores the initial value before the existing
    // receipt and post-repair image checks. Use independent client IDs.
    for i in 0..SECONDS {
        asyncrt::sleep_until(start + i as u64 * 1000).await;
        for seed in seeds {
            let cell = host.cell(seed.cells[0].clone())?;
            let client =
                ClientId::new([u8::try_from(30 + i + if hot { 0 } else { SECONDS })?; 16])?;
            let id = CommandId::new(client, 1)?;
            // Keep the original request valid through both load windows and repair.
            let until =
                u64::try_from(asyncrt::wall_ms())? + if rejoining { 300_000 } else { 60_000 };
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
                    && receipt.version.history == seed.cells[0]
                    && receipt.version.sequence.get()
                        == seed.receipts[0].version.sequence.get()
                            + (i + 1 + if hot { 0 } else { SECONDS }) as u64
                    && receipt.result == (if delta == 1 { 8i64 } else { 7i64 }).to_be_bytes()
            );
            committed.push(Committed {
                receipt,
                until,
                delta,
            });
        }
    }
    asyncrt::sleep_until(start + SECONDS as u64 * 1000).await;
    Ok(committed)
}
