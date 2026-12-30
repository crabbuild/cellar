// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Cross-deployment ownership, callback lifetimes and bounded public load.
use super::*;
use cellule::raft::hosting::RaftCellsOperator;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::AtomicUsize;

#[path = "cell_group_queue_drain.rs"]
mod drain;

#[path = "cell_group_queue_operator_read.rs"]
mod operator_read;
pub use operator_read::qualify as qualify_operator_read_boundaries;

#[path = "cell_group_queue_stateless_sequence.rs"]
mod stateless_sequence;
pub use stateless_sequence::qualify as qualify_stateless_sequence;

#[path = "cell_group_queue_paused_purge.rs"]
mod paused_purge;
pub use paused_purge::qualify as qualify_paused_purge;

const FAST: &str = "quorum-fast";

#[path = "cell_group_queue_transfers.rs"]
mod transfers;
pub use transfers::{
    qualify as qualify_transfer_identity, qualify_bounded_redrive, qualify_receipt_expiry,
};

/// Timed healthy traffic, separate from the unchanged fault/load qualification.
pub async fn qualify_perf() -> Result<()> {
    use crate::primitives_perf::{emit, request, window, Settings};
    let settings = Settings::load()?;
    let backend = rustfs::StoreConfig::load("perf-queue", settings.rooted)?;
    let store = Arc::new(catalog_fault::Store::around(backend.open(None)?));
    let s = Scenario::start(
        settings.rooted,
        store,
        false,
        5000,
        None,
        8,
        Durability::Quorum.into(),
    )
    .await?;
    let domain = s.cluster.fixtures[0].domain.clone();
    let outcome = domain.run(async {
        let client = reqwest::Client::builder().no_proxy().timeout(TIMEOUT + Duration::from_secs(1)).build()?;
        let base = format!("http://{}",s.cluster.nodes[0].info().public_address);
        let payload = "x".repeat(256);
        let mut failed = false;
        for (repeat,concurrency) in settings.matrix() {
            for (phase,seconds) in [("warmup",2),("enqueue",settings.seconds)] {
                let prefix = format!("perf-{repeat}-{concurrency}-{phase}-");
                let started = cellule::asyncrt::mono_ms();
                let mut result = window(seconds,concurrency,|worker,sequence| {
                    let client = &client; let base = &base; let prefix = &prefix; let payload = &payload;
                    async move {
                        let values: Vec<_> = (0..8).map(|item|format!("{prefix}{worker}-{sequence}-{item}-{payload}")).collect();
                        let endpoint = if worker % 2 == 0 { "queue" } else { "fast" };
                        ensure!(request(client,&format!("{base}/{endpoint}"),json!(values)).await? == json!(true));
                        Ok(())
                    }
                }).await;
                let expected: BTreeSet<_> = result.successes.iter().enumerate().flat_map(|(worker,count)| {
                    let prefix = &prefix; let payload = &payload;
                    (1..=*count).flat_map(move |sequence|(0..8).map(move |item|format!("{prefix}{worker}-{sequence}-{item}-{payload}")))
                }).collect();
                let verification = async {
                    s.empty(QUEUE).await?;
                    s.empty(FAST).await?;
                    let completed = s.signals.completed.lock().unwrap();
                    let actual: BTreeSet<_> = completed.iter().filter(|body|body.starts_with(&prefix)).cloned().collect();
                    ensure!(actual == expected,"Queue acknowledgements and consumer completions differ: expected={} actual={}",expected.len(),actual.len());
                    let delivered = s.signals.deliveries.lock().unwrap();
                    let ids: BTreeSet<_> = delivered.iter().filter(|(body,_,_)|body.starts_with(&prefix)).map(|(_,_,id)|id).collect();
                    ensure!(ids.len() == expected.len(),"Queue message identity count differs");
                    ensure!(result.errors == 0,"enqueue request errors");
                    Ok(())
                }.await;
                let drained = (cellule::asyncrt::mono_ms() - started) as f64 / 1000.0;
                result.report["batchMessages"] = json!(8);
                result.report["acknowledgedMessages"] = json!(expected.len());
                result.report["enqueueMessagesPerSecond"] = json!(expected.len() as f64 / result.report["elapsedSeconds"].as_f64().context("measured elapsed seconds")?);
                result.report["enqueueAndDrainSeconds"] = json!(drained);
                result.report["verifiedMessagesPerSecondIncludingDrain"] = if verification.is_ok() {json!(expected.len() as f64 / drained)}else{json!(null)};
                let resources = json!(s.cluster.hosts.iter().map(|host|json!({"usage":RaftCellsOperator::new(host).resource_usage(),"performance":RaftCellsOperator::new(host).performance()})).collect::<Vec<_>>());
                emit("queue",&settings,repeat,phase,&result,&verification,resources);
                if verification.is_err() { failed = true; break; }
            }
        }
        ensure!(!failed,"one or more Queue measured windows failed");
        Ok::<_,anyhow::Error>(())
    }).await;
    let retain = !matches!(&outcome, Ok(Ok(())));
    s.close(retain).await?;
    outcome??;
    Ok(())
}

struct Minimums {
    queue: Durability,
    dead: Durability,
}

impl From<Durability> for Minimums {
    fn from(dead: Durability) -> Self {
        Self {
            queue: Durability::Quorum,
            dead,
        }
    }
}

#[derive(Default)]
struct Signals {
    deliveries: Mutex<Vec<(String, u16, String)>>,
    completed: Mutex<BTreeSet<String>>,
    held: Mutex<BTreeMap<String, queue::Event>>,
    changed: Notify,
    release: Notify,
}

impl Signals {
    async fn wait(
        &self,
        body: &str,
        attempt: u16,
        completed: bool,
        budget: Duration,
    ) -> Result<()> {
        cellule::asyncrt::timeout(budget, async {
            loop {
                let wake = self.changed.notified();
                let entered = self
                    .deliveries
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|(b, n, _)| b == body && *n == attempt);
                if entered && (!completed || self.completed.lock().unwrap().contains(body)) {
                    break;
                }
                wake.await;
            }
        })
        .await
        .with_context(|| format!("Queue {body} attempt {attempt} completed={completed}"))?;
        Ok(())
    }
}

struct ReleaseBatch(Arc<Signals>);

impl Drop for ReleaseBatch {
    fn drop(&mut self) {
        self.0.release.notify_one();
    }
}

struct BlockArchive(Arc<catalog_fault::Store>);

impl Drop for BlockArchive {
    fn drop(&mut self) {
        self.0
            .deny_group_archive_writes
            .store(false, Ordering::Release);
    }
}

fn counter() -> Result<RaftClass> {
    Ok(RaftClass::new("Counter", 1, [41; 32])?
        .initializer([42; 32], |_, _| Ok(()))?
        .json_cell_rpc("Send", [43; 32])?
        .json_cell_rpc("Metrics", [44; 32])?
        .query("MetricsReads", [45; 32], |query, _| {
            Ok(serde_json::to_vec(
                &query
                    .storage()
                    .get_json("metrics-reads")?
                    .unwrap_or(json!(0)),
            )?)
        })?)
}

fn binding(environment: &str, queue: &str) -> cellule::engine_api::QueueBinding {
    cellule::engine_api::QueueBinding {
        environment: environment.into(),
        queue: queue.into(),
        delivery_delay: 0,
    }
}

struct Deployments {
    application: Arc<dyn Application>,
    options: cellule::engine_api::WorkerConfigOptions,
    definitions: Vec<(Arc<RaftClass>, Durability)>,
    cohosted: Vec<(
        cellule::engine_api::WorkerConfigOptions,
        Arc<dyn Application>,
    )>,
}

fn applications(signals: Arc<Signals>, minimums: Minimums) -> Result<Deployments> {
    let producer = Arc::new(
        Registry::new(|context, invocation| {
            Box::pin(async move {
                let Invocation::Fetch(request) = invocation else {
                    anyhow::bail!("producer received a consumer callback")
                };
                ensure!(context.var("role") == Some("producer"));
                let queue = if request.url.contains("/fast") {
                    "FAST"
                } else {
                    "Q"
                };
                if request.url.contains("/metrics") {
                    let result = context.queue(queue)?.metrics(&context).await;
                    return Ok(Output::Http(cellule::engine_api::HttpResponse {
                        status: if result.is_ok() { 200 } else { 503 },
                        headers: vec![],
                        body: result
                            .map(|metrics| {
                                json!({"count":metrics.backlog_count,"bytes":metrics.backlog_bytes})
                                    .to_string()
                                    .into_bytes()
                            })
                            .unwrap_or_else(|error| format!("{error:#}").into_bytes()),
                        stream: None,
                        websocket: None,
                        write_position: None,
                        observed_position: None,
                    }));
                }
                let bytes = context
                    .take_body(request.body)?
                    .try_concat()
                    .await
                    .map_err(anyhow::Error::msg)?;
                if request.url.ends_with("/transfer") {
                    let args = cellule_native::clone::StructuredValue::from_json(
                        serde_json::from_slice(&bytes)?,
                    )?;
                    let reply = context
                        .rpc_cell(
                            cellule::engine_api::queue_cell_scope(DEAD),
                            Some(DEAD.into()),
                            "__queueDlqAcceptBatch".into(),
                            cellule::sdk::encode_rpc(&args)?,
                        )
                        .await;
                    let (status, body) = match reply {
                        Err(error) => (503, format!("{error:#}").into_bytes()),
                        Ok(reply) => match cellule::sdk::decode_rpc_result(&reply)
                            .and_then(|value| value.to_json())
                        {
                            Ok(value) => (200, value.to_string().into_bytes()),
                            Err(error) => (409, format!("{error:#}").into_bytes()),
                        },
                    };
                    return Ok(Output::Http(cellule::engine_api::HttpResponse {
                        status,
                        headers: vec![],
                        body,
                        stream: None,
                        websocket: None,
                        write_position: None,
                        observed_position: None,
                    }));
                }
                let values: Vec<String> = serde_json::from_slice(&bytes)?;
                let entries: Vec<_> = values
                    .into_iter()
                    .map(|text| queue::BatchEntry {
                        body: Body::Text(text),
                        delay_seconds: None,
                    })
                    .collect();
                let result = context
                    .queue(queue)?
                    .send_batch(&context, entries, SendOptions::default())
                    .await;
                Ok(Output::Http(cellule::engine_api::HttpResponse {
                    status: if result.is_ok() { 200 } else { 503 },
                    headers: vec![],
                    body: result
                        .map(|_| b"true".to_vec())
                        .unwrap_or_else(|error| format!("{error:#}").into_bytes()),
                    stream: None,
                    websocket: None,
                    write_position: None,
                    observed_position: None,
                }))
            })
        })
        .raft_cell(counter()?, |_, _| Ok(Arc::new(Caller)))?,
    );
    let mut producer_options = configuration::options(SCRIPT);
    producer_options.do_classes = vec!["Counter".into()];
    producer_options.queue_bindings = vec![
        binding("Q", QUEUE),
        binding("FAST", FAST),
        binding("DLQ", DEAD),
    ];
    producer_options.vars = vec![("role".into(), "producer".into())];
    producer.validate_configuration(&producer_options)?;

    let consumer = Arc::new(
        Registry::new(move |context, invocation| {
            let signals = signals.clone();
            Box::pin(async move {
                ensure!(context.var("role") == Some("consumer"));
                ensure!(context.identity().is_none() && context.storage().is_err());
                let Invocation::Queue(batch) = invocation else {
                    anyhow::bail!("consumer callback required")
                };
                queue::dispatch(batch, move |event| async move {
                    let mut partial = false;
                    for message in event.messages() {
                        let Body::Text(text) = &message.body else {
                            anyhow::bail!("text body")
                        };
                        signals.deliveries.lock().unwrap().push((
                            text.clone(),
                            message.attempts,
                            message.id.clone(),
                        ));
                        signals.changed.notify_waiters();
                        if text == "batch-proof" {
                            signals.release.notified().await;
                        }
                        if text == "late" && message.attempts == 1 {
                            signals
                                .held
                                .lock()
                                .unwrap()
                                .insert(text.clone(), event.clone());
                            return std::future::pending::<Result<()>>().await;
                        }
                        if text == "purge" || (text == "late" && message.attempts == 2) {
                            signals
                                .held
                                .lock()
                                .unwrap()
                                .insert(text.clone(), event.clone());
                            signals.release.notified().await;
                        }
                        if text == "long" {
                            cellule::asyncrt::sleep(Duration::from_secs(65)).await;
                        }
                        partial |= text == "retry" && message.attempts == 1;
                        if text == "deadfault"
                            || text == "purge"
                            || (text == "retry" && message.attempts == 1)
                        {
                            message.retry(Some(1))?;
                        } else {
                            message.ack()?;
                            signals.completed.lock().unwrap().insert(text.clone());
                        }
                        signals.changed.notify_waiters();
                    }
                    if partial {
                        ensure!(
                            event.messages().len() == 2
                                && event.messages().iter().any(|message| {
                                    matches!(&message.body, Body::Text(text) if text == "good")
                                }),
                            "partial acknowledgment did not start with both batch members"
                        );
                        signals.release.notified().await;
                    }
                    Ok(())
                })
                .await
            })
        })
        .raft_cell(counter()?, |_, _| Ok(Arc::new(Caller)))?,
    );
    let mut consumer_options = configuration::options("queue-consumer-deployment");
    consumer_options.do_classes = Vec::new();
    consumer_options.vars = vec![("role".into(), "consumer".into())];
    consumer_options.queue_consumers = [QUEUE, FAST]
        .into_iter()
        .map(|name| cellule::protocol::QueueConsumerConfig {
            queue: name.into(),
            max_batch_size: 8,
            max_batch_timeout: 0,
            max_retries: 1,
            dead_letter_queue: Some(DEAD.into()),
            max_concurrency: Some(2),
            retry_delay: Some(1),
        })
        .collect();
    consumer.validate_configuration(&consumer_options)?;

    let storage = Arc::new(
        Registry::new(|_, _| {
            Box::pin(async { anyhow::bail!("storage-only Queue cannot invoke a consumer") })
        })
        .raft_cell(counter()?, |_, _| Ok(Arc::new(Caller)))?,
    );
    let mut storage_options = configuration::options("queue-dead-letter-storage");
    storage_options.do_classes = Vec::new();
    storage_options.queue_bindings = vec![binding("DLQ", DEAD)];
    storage.validate_configuration(&storage_options)?;
    let definitions = vec![
        (producer.resolve_raft_class("Counter")?, Durability::Quorum),
        (
            consumer.resolve_raft_class(cellule::deploy::QUEUE_CLASS)?,
            minimums.queue,
        ),
        (
            storage.resolve_raft_class(cellule::deploy::QUEUE_CLASS)?,
            minimums.dead,
        ),
    ];
    let application = Arc::new(RaftApplications::new(
        producer.clone(),
        [
            consumer.clone() as Arc<dyn Application>,
            storage.clone() as Arc<dyn Application>,
        ],
    )?);
    Ok(Deployments {
        application,
        options: producer_options,
        definitions,
        cohosted: vec![(consumer_options, consumer), (storage_options, storage)],
    })
}

struct Scenario {
    cluster: ManagedCluster,
    signals: Arc<Signals>,
    http: Option<Arc<managed_fixture::http::Owner>>,
    queue: GroupHistory,
    dead: GroupHistory,
}

impl Scenario {
    async fn start(
        rooted: bool,
        store: Arc<catalog_fault::Store>,
        external: bool,
        callback_ms: u64,
        retention_ms: Option<i64>,
        ordinary_slots: usize,
        minimums: Minimums,
    ) -> Result<Self> {
        Self::prepare(
            rooted,
            store,
            external,
            callback_ms,
            retention_ms,
            ordinary_slots,
            (minimums, true),
        )
        .await
    }

    async fn prepare(
        rooted: bool,
        store: Arc<catalog_fault::Store>,
        external: bool,
        callback_ms: u64,
        retention_ms: Option<i64>,
        ordinary_slots: usize,
        (minimums, warm): (Minimums, bool),
    ) -> Result<Self> {
        let signals = Arc::new(Signals::default());
        let Deployments {
            application,
            options,
            definitions,
            cohosted,
        } = applications(signals.clone(), minimums)?;
        let mut fixture =
            Fixture::with_definition_policies(rooted, definitions, application, store.clone())
                .await
                .context("provision the Queue fixture catalog and namespace declarations")?;
        fixture.configuration = Some(options);
        fixture.cohosted = cohosted;
        fixture.effects = Some(RaftEffectOptions {
            callback_timeout_ms: callback_ms,
            ..Default::default()
        });
        fixture.sql_workers = 1;
        if ordinary_slots != 2 {
            fixture.ordinary_admission = Some((ordinary_slots, 128 * 1024));
        }
        fixture.image_bytes = 128 * 1024 * 1024;
        fixture.max_input_bytes = 16 * 1024;
        // Three namespaces share the 16 MiB host bank with the private
        // binding proof and target routing reservations.
        fixture.directory_cache_bytes = Some(2 << 20);
        fixture.cell_limits.queue.retention_ms = retention_ms;
        let http = external.then(|| Arc::new(managed_fixture::http::Owner::default()));
        fixture.external_http = http.clone();
        let domain = fixture.domain.clone();
        let started = Box::pin(ManagedCluster::start_with_applications(
            fixture,
            &[],
            ArchiveSetup::Initialized,
            false,
            None,
            FirstGroupSetup::Normal,
        ))
        .await
        .context("start the managed Queue fleet and its first group");
        let cluster = match started {
            Ok(c) => c,
            Err(mut error) => {
                if let Some(http) = http {
                    if let Err(cleanup) = http.close().await {
                        error = error.context(format!("Queue startup HTTP cleanup: {cleanup:#}"));
                    }
                }
                domain.shutdown().await;
                if let Err(retention) =
                    managed_fixture::memory::retain(&store.inner, "queue-startup").await
                {
                    error = error.context(format!("Queue startup memory retention: {retention:#}"));
                }
                return Err(error);
            }
        };
        let initialized = domain
            .run(async {
                let queue = install_group(&cluster, 0, 181)
                    .await
                    .context("install the source Queue group")?;
                let dead = install_group(&cluster, 1, 185)
                    .await
                    .context("install the dead-letter Queue group")?;
                ready(&cluster, &[cluster.history, queue, dead]).await?;
                if !warm {
                    return Ok((queue, dead));
                }
                admin(&cluster, QUEUE, json!({"op":"info"}))
                    .await
                    .context("warm consumer Queue")?;
                admin(&cluster, FAST, json!({"op":"info"}))
                    .await
                    .context("warm fast Queue")?;
                archive_ready(&cluster, &[cluster.history, queue, dead]).await?;
                let warmed = admin(&cluster, DEAD, json!({"op":"info"})).await;
                if warmed.is_err() {
                    snapshot(&cluster, &[queue, dead]).await;
                }
                warmed.context("warm DLQ at its declared minimum")?;
                Ok::<_, anyhow::Error>((queue, dead))
            })
            .await;
        match initialized {
            Ok(Ok((queue, dead))) => Ok(Self {
                cluster,
                signals,
                http,
                queue,
                dead,
            }),
            result => {
                for root in cluster.roots {
                    eprintln!(
                        "retained failed Queue setup disk: {}",
                        root.keep().display()
                    );
                }
                let mut errors = Vec::new();
                for node in cluster.nodes {
                    if let Err(error) = node.shutdown(cellule::sdk::ShutdownMode::Preserve).await {
                        errors.push(error.to_string());
                    }
                }
                for host in cluster.hosts {
                    if let Err(error) = RaftCellsOperator::new(&host).close().await {
                        errors.push(error.to_string());
                    }
                }
                if let Some(http) = http {
                    if let Err(error) = http.close().await {
                        errors.push(error.to_string());
                    }
                }
                domain.shutdown().await;
                if let Err(error) =
                    managed_fixture::memory::retain(&store.inner, "queue-setup").await
                {
                    errors.push(format!("Queue setup memory retention: {error:#}"));
                }
                if !errors.is_empty() {
                    eprintln!("Queue failed-setup cleanup: {errors:?}");
                }
                result??;
                unreachable!()
            }
        }
    }

    async fn close(self, retain: bool) -> Result<()> {
        let store = self.cluster.fixtures[0].store.clone();
        let domain = self.cluster.fixtures[0].domain.clone();
        let nodes = self.cluster.nodes.len();
        let hosts = self.cluster.hosts.len();
        let http = self.http.is_some();
        let mut errors = Vec::new();
        for (index, node) in self.cluster.nodes.into_iter().enumerate() {
            if let Err(e) = node.shutdown(cellule::sdk::ShutdownMode::Preserve).await {
                eprintln!(
                    "QUEUE_CLEANUP_ERROR {}",
                    json!({"stage":"node","index":index,"error":format!("{e:#?}")})
                );
                errors.push(e.to_string());
            }
        }
        for (index, host) in self.cluster.hosts.into_iter().enumerate() {
            if let Err(e) = RaftCellsOperator::new(&host).close().await {
                eprintln!(
                    "QUEUE_CLEANUP_ERROR {}",
                    json!({"stage":"host","index":index,"error":format!("{e:#?}")})
                );
                errors.push(e.to_string());
            }
        }
        if let Some(http) = self.http {
            if let Err(e) = http.close().await {
                eprintln!(
                    "QUEUE_CLEANUP_ERROR {}",
                    json!({"stage":"http","error":format!("{e:#?}")})
                );
                errors.push(e.to_string());
            }
        }
        // Successful fault controls can also own ambiguous producer histories.
        for root in self.cluster.roots {
            eprintln!(
                "retained Queue qualification disk: {}",
                root.keep().display()
            );
        }
        // Join transient domain-owned readers and I/O before taking the
        // concrete synthetic snapshot, including successful fault controls.
        domain.shutdown().await;
        let phase = if retain || !errors.is_empty() {
            "queue-failed"
        } else {
            "queue-complete"
        };
        let failures = errors.len();
        let result = (|| {
            ensure!(
                errors.is_empty(),
                "Queue qualification joined cleanup: {errors:?}"
            );
            Ok(())
        })();
        let result = managed_fixture::memory::preserve_result(&store.inner, phase, result).await;
        // A producer failure can be returned before this cleanup result. Keep
        // both outcomes, including export errors, in the private fixture log.
        if let Err(error) = &result {
            eprintln!(
                "QUEUE_CLEANUP_ERROR {}",
                json!({"stage":"result","error":format!("{error:#?}")})
            );
        }
        eprintln!(
            "QUEUE_CLEANUP {}",
            json!({"nodeShutdownAttempts":nodes,"hostCloseAttempts":hosts,"httpCloseAttempted":http,"domainJoined":true,"cleanupErrors":failures,"returnedOk":result.is_ok()})
        );
        result
    }

    async fn empty(&self, queue: &str) -> Result<()> {
        let mut observation = drain::Observation::new();
        let mut last = None;
        let result = cellule::asyncrt::timeout(Duration::from_secs(30), async {
            loop {
                let value = observation
                    .info(&self.cluster, queue)
                    .await
                    .with_context(|| format!("empty {queue}"))?;
                let rows = observation.peek(&self.cluster, queue).await?;
                let empty = value["backlogCount"] == 0.0
                    && rows["messages"].as_array().is_some_and(Vec::is_empty);
                last = Some((value, rows));
                if empty {
                    return Ok::<_, anyhow::Error>(());
                }
                cellule::asyncrt::sleep(Duration::from_millis(30)).await;
            }
        })
        .await;
        observation.finish(self, queue, &last, matches!(&result, Ok(Ok(()))));
        result
            .with_context(|| format!("Queue {queue} empty wait; last strong reads: {last:?}"))??;
        Ok(())
    }
}

async fn send(cluster: &ManagedCluster, queue: &str, values: &[String]) -> Result<u128> {
    let result: Result<u128> = async {
        let start = cellule::asyncrt::mono_ms();
        let response = reqwest::Client::builder()
            .no_proxy()
            .timeout(TIMEOUT + Duration::from_secs(1))
            .build()?
            .post(format!(
                "http://{}/{}",
                cluster.nodes[0].info().public_address,
                if queue == FAST { "fast" } else { "queue" }
            ))
            .json(values)
            .send()
            .await?;
        let status = response.status();
        let body = response.text().await?;
        ensure!(status == 200, "Queue public producer {status}: {body}");
        Ok(u128::from(cellule::asyncrt::mono_ms() - start))
    }
    .await;
    if let Err(error) = &result {
        // Preserve every returned identity and offered batch, including errors
        // that the aggregate join would otherwise drop after its first failure.
        eprintln!(
            "QUEUE_PRODUCER_FAILURE {}",
            json!({"queue":queue,"values":values,"error":format!("{error:#}")})
        );
    }
    result
}

async fn ready(cluster: &ManagedCluster, groups: &[GroupHistory]) -> Result<()> {
    cellule::asyncrt::timeout(TIMEOUT, async {
        loop {
            let mut caught_up = true;
            for group in groups {
                let leader = managed_fixture::leader(&cluster.hosts, *group).await?;
                let term = RaftCellsOperator::new(&cluster.hosts[leader])
                    .group(*group)?
                    .status()
                    .await?
                    .term;
                for host in &cluster.hosts {
                    let status = RaftCellsOperator::new(host).group(*group)?.status().await?;
                    caught_up &= status.leader == Some(leader as u64 + 1)
                        && status.applied.term == term
                        && status.applied.index == status.committed;
                }
            }
            if caught_up {
                return Ok::<_, anyhow::Error>(());
            }
            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("fresh quorum readiness")??;
    Ok(())
}

// Observe the pre-workload archive cut; this is not a command/response proof.
// S3-minimum enrollment and every operator call still use their original budget.
async fn archive_ready(cluster: &ManagedCluster, groups: &[GroupHistory]) -> Result<()> {
    let mut cuts = Vec::new();
    for group in groups {
        let leader = managed_fixture::leader(&cluster.hosts, *group).await?;
        let handle = RaftCellsOperator::new(&cluster.hosts[leader]).group(*group)?;
        let cut = handle.status().await?.applied.index;
        cuts.push((handle, cut));
    }
    let result = cellule::asyncrt::timeout(TIMEOUT, async {
        loop {
            let mut ready = true;
            for (handle, cut) in &cuts {
                ready &= handle
                    .archive_status()?
                    .and_then(|s| s.published)
                    .is_some_and(|m| m.position().index >= *cut);
            }
            if ready {
                return Ok::<_, anyhow::Error>(());
            }
            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    if !matches!(result, Ok(Ok(()))) {
        snapshot(cluster, groups).await;
    }
    result.context("initial Queue group archive readiness")??;
    Ok(())
}

async fn snapshot(cluster: &ManagedCluster, groups: &[GroupHistory]) {
    for (node, host) in cluster.hosts.iter().enumerate() {
        eprintln!(
            "QUEUE_FAILURE {}",
            json!({"node":node,"resources":RaftCellsOperator::new(host).resource_usage(),"performance":RaftCellsOperator::new(host).performance()})
        );
        for group in groups {
            if let Ok(handle) = RaftCellsOperator::new(host).group(*group) {
                let status = cellule::asyncrt::timeout(TIMEOUT, handle.status()).await;
                eprintln!("QUEUE_FAILURE node={node} history={group:?} status={status:?}");
                if let Ok(Some(archive)) = handle.archive_status() {
                    eprintln!("QUEUE_FAILURE node={node} archive attempts={} published={:?} stopped={} error={:?}",archive.attempts,archive.published.as_ref().map(|m|m.position()),archive.stopped,archive.error);
                }
            }
        }
    }
}

async fn move_leader(cluster: &ManagedCluster, group: GroupHistory, target: usize) -> Result<()> {
    cellule::asyncrt::timeout(TIMEOUT, async {
        loop {
            let current = managed_fixture::leader(&cluster.hosts, group).await?;
            if current == target {
                return Ok::<_, anyhow::Error>(());
            }
            let handle = RaftCellsOperator::new(&cluster.hosts[current]).group(group)?;
            let status = handle.replication_status(TIMEOUT).await?;
            match handle
                .transfer_leadership(
                    LeadershipTransfer {
                        target: MemberId::new(target as u64 + 1)?,
                        expected_term: status.term,
                        expected_revision: status.membership_revision,
                    },
                    TIMEOUT,
                )
                .await
            {
                Ok(()) | Err(RuntimeError::NotReady) => (),
                Err(error) => return Err(error.into()),
            }
            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    Ok(())
}

async fn partial_batch_across_leadership(s: &Scenario) -> Result<()> {
    let release = ReleaseBatch(s.signals.clone());
    send(&s.cluster, QUEUE, &["good".into(), "retry".into()]).await?;
    s.signals.wait("good", 1, true, TIMEOUT).await?;
    s.signals.wait("retry", 1, false, TIMEOUT).await?;
    // The consumer is held with its two decisions in memory. Pause new
    // claims, then let the current callback settle both outcomes.
    let paused = admin(&s.cluster, QUEUE, json!({"op":"pause"})).await?;
    ensure!(paused["paused"] == true, "Queue did not pause: {paused}");
    drop(release);
    let retry_id = {
        let deliveries = s.signals.deliveries.lock().unwrap();
        deliveries
            .iter()
            .find(|(body, attempt, _)| body == "retry" && *attempt == 1)
            .context("first delivery of the retried batch member")?
            .2
            .clone()
    };
    cellule::asyncrt::timeout(TIMEOUT, async {
        loop {
            let peek = admin(&s.cluster, QUEUE, json!({"op":"peek","limit":10})).await?;
            if peek["messages"].as_array().is_some_and(|rows| {
                rows.len() == 1
                    && rows[0]["id"] == retry_id
                    && rows[0]["attempts"] == 1
                    && rows[0]["lease"]["active"] == false
            }) {
                return Ok::<_, anyhow::Error>(());
            }
            cellule::asyncrt::sleep(Duration::from_millis(30)).await;
        }
    })
    .await
    .context("partial settlement did not become durable before leader transfer")??;
    let leader = managed_fixture::leader(&s.cluster.hosts, s.queue).await?;
    move_leader(&s.cluster, s.queue, (leader + 1) % 3).await?;
    admin(&s.cluster, QUEUE, json!({"op":"resume"})).await?;
    s.signals
        .wait("retry", 2, true, Duration::from_secs(20))
        .await?;
    s.empty(QUEUE).await?;
    let deliveries = s.signals.deliveries.lock().unwrap();
    ensure!(
        deliveries.len() == 3
            && deliveries
                .iter()
                .filter(|(body, _, _)| body == "good")
                .count()
                == 1
            && deliveries
                .iter()
                .any(|(body, attempt, id)| { body == "retry" && *attempt == 2 && id == &retry_id }),
        "Queue replay did not deliver exactly the outstanding batch member: {deliveries:?}"
    );
    Ok(())
}

pub async fn qualify_faults(real: bool, external: bool) -> Result<()> {
    for rooted in [false, true] {
        let backend = real
            .then(|| {
                rustfs::StoreConfig::load(
                    if external {
                        "queue-faults-axum"
                    } else {
                        "queue-faults"
                    },
                    rooted,
                )
            })
            .transpose()?;
        let store = match &backend {
            Some(b) => Arc::new(catalog_fault::Store::around(b.open(None)?)),
            None => Arc::new(catalog_fault::Store::default()),
        };
        let mut s = Scenario::start(
            rooted,
            store,
            external,
            5000,
            None,
            2,
            Durability::S3.into(),
        )
        .await?;
        let domain = s.cluster.fixtures[0].domain.clone();
        let outcome = domain
            .run(async {
                eprintln!("QUEUE_FAULT partial");
                partial_batch_across_leadership(&s).await?;

                eprintln!("QUEUE_FAULT late generation");
                send(&s.cluster, QUEUE, &["late".into()]).await?;
                s.signals.wait("late", 1, false, TIMEOUT).await?;
                let obsolete = s
                    .signals
                    .held
                    .lock()
                    .unwrap()
                    .get("late")
                    .context("held generation")?
                    .clone();
                let leader = managed_fixture::leader(&s.cluster.hosts, s.queue).await?;
                move_leader(&s.cluster, s.queue, (leader + 1) % 3).await?;
                s.signals
                    .wait("late", 2, false, Duration::from_secs(25))
                    .await?;
                ensure!(
                    obsolete.ack_all().is_err(),
                    "obsolete consumer could settle a later generation"
                );
                s.signals.release.notify_waiters();
                s.signals.wait("late", 2, true, TIMEOUT).await?;
                s.empty(QUEUE).await?;

                eprintln!("QUEUE_FAULT active purge");
                send(&s.cluster, QUEUE, &["purge".into()]).await?;
                s.signals.wait("purge", 1, false, TIMEOUT).await?;
                let purged = admin(&s.cluster, QUEUE, json!({"op":"purge"})).await?;
                ensure!(purged["leased"] == 1, "active purge: {purged}");
                s.signals.release.notify_waiters();
                s.empty(QUEUE).await?;
                ensure!(s.signals.held.lock().unwrap()["purge"].ack_all().is_err());

                // A different Raft group accepts the DLQ mutation with an S3 minimum.
                // Refuse archive PUTs, observe target quorum apply, and retire the
                // original source host before its target completion can be returned.
                eprintln!("QUEUE_FAULT DLQ reply loss");
                let source = managed_fixture::leader(&s.cluster.hosts, s.queue).await?;
                move_leader(&s.cluster, s.dead, (source + 1) % 3).await?;
                ready(&s.cluster, &[s.queue, s.dead]).await?;
                archive_ready(&s.cluster, &[s.dead]).await?;
                let destination = managed_fixture::leader(&s.cluster.hosts, s.dead).await?;
                ensure!(
                    destination != source
                        && managed_fixture::leader(&s.cluster.hosts, s.queue).await? == source,
                    "DLQ fault requires stable, different source and destination leaders"
                );
                let before = RaftCellsOperator::new(&s.cluster.hosts[destination])
                    .group(s.dead)?
                    .status()
                    .await?
                    .applied
                    .index;
                let store = s.cluster.fixtures[0].store.clone();
                let denied = store.denied_group_archive_writes.load(Ordering::Acquire);
                store
                    .deny_group_archive_writes
                    .store(true, Ordering::Release);
                send(&s.cluster, QUEUE, &["deadfault".into()]).await?;
                s.signals
                    .wait("deadfault", 2, false, Duration::from_secs(20))
                    .await?;
                cellule::asyncrt::timeout(TIMEOUT, async {
                    loop {
                        let status = RaftCellsOperator::new(&s.cluster.hosts[destination])
                            .group(s.dead)?
                            .status()
                            .await?;
                        if status.applied.index > before
                            && store.denied_group_archive_writes.load(Ordering::Acquire) > denied
                        {
                            break Ok::<_, anyhow::Error>(());
                        }
                        cellule::asyncrt::sleep(Duration::from_millis(20)).await;
                    }
                })
                .await??;
                let id = s
                    .signals
                    .deliveries
                    .lock()
                    .unwrap()
                    .iter()
                    .find(|(b, _, _)| b == "deadfault")
                    .context("original message")?
                    .2
                    .clone();
                let closed = RaftCellsOperator::new(&s.cluster.hosts[source])
                    .close()
                    .await;
                store
                    .deny_group_archive_writes
                    .store(false, Ordering::Release);
                closed?;
                restart(&mut s.cluster).await?;
                ready(&s.cluster, &[s.cluster.history, s.queue, s.dead]).await?;
                archive_ready(&s.cluster, &[s.cluster.history, s.queue, s.dead]).await?;
                s.empty(QUEUE).await?;
                let dead = admin(&s.cluster, DEAD, json!({"op":"peek","limit":100})).await?;
                let messages = dead["messages"].as_array().context("DLQ rows")?;
                ensure!(
                    messages.len() == 1 && messages[0]["id"] == id,
                    "DLQ lost-reply duplicate/loss: {dead}"
                );
                ensure!(messages[0]["deadLetterSource"] == QUEUE);
                Ok::<_, anyhow::Error>(())
            })
            .await;
        let retain = !matches!(&outcome, Ok(Ok(())));
        let cleanup = s.close(retain).await;
        outcome??;
        cleanup?;
        // Retention has its own explicit host policy; source command receipts
        // outlive expired Queue bodies and cannot recreate them on replay.
        let store = match &backend {
            Some(_) => Arc::new(catalog_fault::Store::around(
                rustfs::StoreConfig::load(
                    if external {
                        "queue-retention-axum"
                    } else {
                        "queue-retention"
                    },
                    rooted,
                )?
                .open(None)?,
            )),
            None => Arc::new(catalog_fault::Store::default()),
        };
        let s = Scenario::start(
            rooted,
            store,
            external,
            5000,
            Some(500),
            2,
            Durability::Quorum.into(),
        )
        .await?;
        let domain = s.cluster.fixtures[0].domain.clone();
        let outcome = domain
            .run(async {
                admin(&s.cluster, QUEUE, json!({"op":"pause"})).await?;
                let group = s.cluster.history;
                let leader = managed_fixture::leader(&s.cluster.hosts, group).await?;
                let source = s.cluster.hosts[leader].cell(CellHistory {
                    cluster: group.cluster,
                    namespace: group.namespace,
                    cell: identity("retention")?,
                    incarnation: IncarnationId::new([111; 16])?,
                })?;
                source
                    .enroll(
                        CellEnrollmentRequest {
                            creation: ProposalId::new([112; 16])?,
                            durability: Durability::Quorum,
                        },
                        TIMEOUT,
                    )
                    .await?;
                let body = serde_json::to_vec(&json!({"body":"expired","delay":2}))?;
                let original = options(1)?;
                let contract = source.contract("Send")?;
                let accepted = source
                    .command(&contract, body.clone(), original.clone())
                    .await?;
                cellule::asyncrt::sleep(Duration::from_millis(800)).await;
                let replay = source.command(&contract, body, original).await?;
                ensure!(accepted.result == replay.result);
                admin(&s.cluster, QUEUE, json!({"op":"resume"})).await?;
                s.empty(QUEUE).await?;
                cellule::asyncrt::sleep(Duration::from_secs(2)).await;
                ensure!(
                    s.signals.deliveries.lock().unwrap().is_empty(),
                    "expired enqueue replay recreated a message"
                );
                Ok::<_, anyhow::Error>(())
            })
            .await;
        let retain = !matches!(&outcome, Ok(Ok(())));
        let cleanup = s.close(retain).await;
        outcome??;
        cleanup?;
    }
    Ok(())
}

pub async fn qualify_batch_proof(real: bool) -> Result<()> {
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            let label = if minimum == Durability::S3 {
                "queue-batch-proof-s3"
            } else {
                "queue-batch-proof-quorum"
            };
            let backend = real
                .then(|| rustfs::StoreConfig::load(label, rooted))
                .transpose()?;
            let store = match &backend {
                Some(backend) => Arc::new(catalog_fault::Store::around(backend.open(None)?)),
                None => Arc::new(catalog_fault::Store::default()),
            };
            let s = Scenario::start(
                rooted,
                store,
                false,
                5000,
                None,
                2,
                Minimums {
                    queue: minimum,
                    dead: Durability::Quorum,
                },
            )
            .await?;
            let domain = s.cluster.fixtures[0].domain.clone();
            let outcome = domain
                .run(async {
                    admin(&s.cluster, QUEUE, json!({"op":"pause"})).await?;
                    send(&s.cluster, QUEUE, &["batch-proof".into()]).await?;
                    let leader = managed_fixture::leader(&s.cluster.hosts, s.queue).await?;
                    let group = RaftCellsOperator::new(&s.cluster.hosts[leader]).group(s.queue)?;
                    let before = group.status().await?;
                    let release = ReleaseBatch(s.signals.clone());
                    let store = s.cluster.fixtures[0].store.clone();
                    let denied = store.denied_group_archive_writes.load(Ordering::Acquire);
                    let blocked = (minimum == Durability::S3).then(|| {
                        store
                            .deny_group_archive_writes
                            .store(true, Ordering::Release);
                        BlockArchive(store.clone())
                    });
                    let mut resume = Box::pin(admin(&s.cluster, QUEUE, json!({"op":"resume"})));
                    if blocked.is_some() {
                        let cut = before
                            .applied
                            .index
                            .get()
                            .checked_add(2)
                            .context("Queue batch proof index overflow")?;
                        let awaiting_archive = async {
                            loop {
                                ensure!(
                                    s.signals.deliveries.lock().unwrap().is_empty(),
                                    "S3 Queue consumer entered while archive writes were refused"
                                );
                                if group.status().await?.applied.index.get() >= cut
                                    && store.denied_group_archive_writes.load(Ordering::Acquire)
                                        > denied
                                {
                                    return Ok::<_, anyhow::Error>(());
                                }
                                cellule::asyncrt::sleep(Duration::from_millis(10)).await;
                            }
                        };
                        cellule::asyncrt::timeout(TIMEOUT, async {
                            cellule::asyncrt::select_biased! { "S3 Queue lease must wait for archive coverage";
                                result = &mut resume => {
                                    result?;
                                    anyhow::bail!("S3 Queue resume acknowledged while archive writes were refused")
                                },
                                result = awaiting_archive => result,
                            }
                        })
                        .await??;
                        cellule::asyncrt::select_biased! { "consumer must stay outside an unarchived lease";
                            result = s.signals.wait("batch-proof", 1, false, TIMEOUT) => {
                                result?;
                                anyhow::bail!("S3 Queue consumer entered before its lease's archive coverage")
                            },
                            _ = cellule::asyncrt::sleep(Duration::from_millis(150)) => (),
                        }
                    }
                    drop(blocked);
                    resume.await?;
                    s.signals.wait("batch-proof", 1, false, TIMEOUT).await?;
                    let entered = group.status().await?;
                    ensure!(
                        before.term == entered.term && before.leader == entered.leader,
                        "Queue batch proof changed leadership"
                    );
                    let commits = entered
                        .applied
                        .index
                        .get()
                        .checked_sub(before.applied.index.get())
                        .context("Queue batch proof moved the applied prefix backwards")?;
                    // Resume is one mutation; the claim and batch lease must
                    // share the next checkpoint before application entry.
                    ensure!(
                        commits == 2,
                        "Queue consumer entry required {commits} commits after pause; expected resume plus one claim/lease proof"
                    );
                    if minimum == Durability::S3 {
                        let mut published = false;
                        for host in &s.cluster.hosts {
                            published |= RaftCellsOperator::new(host)
                                .group(s.queue)?
                                .archive_status()?
                                .and_then(|status| status.published)
                                .is_some_and(|cut| cut.position().index >= entered.applied.index);
                        }
                        ensure!(
                            published,
                            "S3 Queue consumer entered before its lease's archive publication"
                        );
                    }
                    // Inspect committed broker state while the consumer is
                    // held. A proven claim alone cannot substitute for a lease.
                    let peek = admin(&s.cluster, QUEUE, json!({"op":"peek","limit":10})).await?;
                    let rows = peek["messages"].as_array().context("Queue lease rows")?;
                    let delivered = s.signals.deliveries.lock().unwrap()[0].2.clone();
                    ensure!(
                        rows.len() == 1
                            && rows[0]["id"] == delivered
                            && rows[0]["state"] == "leased"
                            && rows[0]["lease"]["active"] == true
                            && rows[0]["lease"]["generation"].as_u64().is_some_and(|n| n > 0),
                        "Queue consumer lacks its committed batch lease: {peek}"
                    );
                    drop(release);
                    s.signals.wait("batch-proof", 1, true, TIMEOUT).await?;
                    s.empty(QUEUE).await?;
                    Ok::<_, anyhow::Error>(())
                })
                .await;
            let retain = !matches!(&outcome, Ok(Ok(())));
            let cleanup = s.close(retain).await;
            outcome??;
            cleanup?;
            eprintln!("Queue batch proof RustFS={real} extents={rooted} minimum={minimum:?}: PASS");
        }
    }
    Ok(())
}

pub async fn qualify_long(real: bool) -> Result<()> {
    for rooted in [false, true] {
        let backend = real
            .then(|| rustfs::StoreConfig::load("queue-long", rooted))
            .transpose()?;
        let store = match &backend {
            Some(b) => Arc::new(catalog_fault::Store::around(b.open(None)?)),
            None => Arc::new(catalog_fault::Store::default()),
        };
        let s = Scenario::start(
            rooted,
            store,
            false,
            90_000,
            None,
            2,
            Durability::Quorum.into(),
        )
        .await?;
        let domain = s.cluster.fixtures[0].domain.clone();
        let outcome = domain
            .run(async {
                let start = cellule::asyncrt::mono_ms();
                send(&s.cluster, QUEUE, &["long".into()]).await?;
                s.signals.wait("long", 1, false, TIMEOUT).await?;
                send(&s.cluster, FAST, &["fast".into()]).await?;
                s.signals.wait("fast", 1, true, TIMEOUT).await?;
                ensure!(
                    !s.signals.completed.lock().unwrap().contains("long"),
                    "long callback did not remain in flight"
                );
                s.signals
                    .wait("long", 1, true, Duration::from_secs(80))
                    .await?;
                ensure!(cellule::asyncrt::mono_ms() - start >= 65_000);
                s.empty(QUEUE).await?;
                s.empty(FAST).await?;
                Ok::<_, anyhow::Error>(())
            })
            .await;
        let retain = !matches!(&outcome, Ok(Ok(())));
        let cleanup = s.close(retain).await;
        outcome??;
        cleanup?;
    }
    Ok(())
}

pub async fn qualify_load(real: bool, per_queue_in_flight: usize) -> Result<()> {
    ensure!((1..=2).contains(&per_queue_in_flight));
    for rooted in [false, true] {
        qualify_load_mode(real, per_queue_in_flight, rooted).await?;
    }
    Ok(())
}

/// Signed observation of an initialized, idle Queue must not compete with
/// consumer mutations for a new replicated entry. The storage-only DLQ has no
/// consumer or timer work that could independently advance this group.
pub async fn qualify_operator_reads() -> Result<()> {
    for rooted in [false, true] {
        let s = Scenario::start(
            rooted,
            Arc::new(catalog_fault::Store::default()),
            false,
            5000,
            None,
            8,
            Durability::Quorum.into(),
        )
        .await?;
        let domain = s.cluster.fixtures[0].domain.clone();
        let checked = domain
            .run(async {
                ready(&s.cluster, &[s.dead]).await?;
                let leader = managed_fixture::leader(&s.cluster.hosts, s.dead).await?;
                let handle = RaftCellsOperator::new(&s.cluster.hosts[leader]).group(s.dead)?;
                let before = handle.status().await?;
                let info = admin(&s.cluster, DEAD, json!({"op":"info"})).await?;
                ensure!(
                    info["backlogCount"] == 0.0 && info["stored"] == 0.0 && info["paused"] == false
                );
                let peek = admin(&s.cluster, DEAD, json!({"op":"peek","limit":10})).await?;
                ensure!(peek["messages"].as_array().is_some_and(Vec::is_empty));
                let after = handle.status().await?;
                ensure!(
                    before.term == after.term && before.leader == after.leader,
                    "operator read work control changed leadership"
                );
                eprintln!(
                    "Queue operator read work: rooted={rooted} before={} after={}",
                    before.committed.get(),
                    after.committed.get()
                );
                ensure!(
                    after.committed == before.committed,
                    "Queue info/peek appended mutations: before={} after={}",
                    before.committed.get(),
                    after.committed.get()
                );
                let paused = admin(&s.cluster, DEAD, json!({"op":"pause"})).await?;
                ensure!(paused["paused"] == true);
                let written = handle.status().await?;
                ensure!(
                    written.committed > after.committed,
                    "Queue pause did not remain a mutation"
                );
                let info = admin(&s.cluster, DEAD, json!({"op":"info"})).await?;
                ensure!(info["paused"] == true);
                ensure!(
                    handle.status().await?.committed == written.committed,
                    "Queue info appended after observing pause"
                );
                let resumed = admin(&s.cluster, DEAD, json!({"op":"resume"})).await?;
                ensure!(resumed["paused"] == false);
                ensure!(
                    handle.status().await?.committed > written.committed,
                    "Queue resume did not remain a mutation"
                );
                Ok::<_, anyhow::Error>(())
            })
            .await;
        let retain = !matches!(&checked, Ok(Ok(())));
        let cleanup = s.close(retain).await;
        domain.shutdown().await;
        checked??;
        cleanup?;
    }
    Ok(())
}

/// New due work behind an owned callback must not repeatedly reopen its image.
pub async fn qualify_owned_callback_scans() -> Result<()> {
    let mut errors = Vec::new();
    for rooted in [false, true] {
        if let Err(error) = owned_callback_scan_mode(rooted).await {
            errors.push(format!("extents={rooted}: {error:#}"));
        }
    }
    ensure!(errors.is_empty(), "owned callback discovery: {errors:?}");
    Ok(())
}

async fn owned_callback_scan_mode(rooted: bool) -> Result<()> {
    let s = Scenario::start(
        rooted,
        Arc::new(catalog_fault::Store::default()),
        false,
        5000,
        None,
        8,
        Durability::Quorum.into(),
    )
    .await?;
    let domain = s.cluster.fixtures[0].domain.clone();
    let outcome = domain
        .run(async {
            let release = ReleaseBatch(s.signals.clone());
            send(&s.cluster, QUEUE, &["batch-proof".into()]).await?;
            s.signals.wait("batch-proof", 1, false, TIMEOUT).await?;
            // This installs a new, due generation while the first consumer is
            // still held. Its durable backlog must survive the earlier finish.
            send(&s.cluster, QUEUE, &["owned-scan-next".into()]).await?;
            ready(&s.cluster, &[s.queue]).await?;
            let leader = managed_fixture::leader(&s.cluster.hosts, s.queue).await?;
            let host = &s.cluster.hosts[leader];
            let before = RaftCellsOperator::new(host).group(s.queue)?.status().await?;
            ensure!(RaftCellsOperator::new(host).resource_usage().host.controller.callbacks.items == 1);
            let deliveries = s.signals.deliveries.lock().unwrap().clone();
            ensure!(
                deliveries.len() == 1 && deliveries[0].0 == "batch-proof" && deliveries[0].1 == 1
            );
            let queries = || -> Result<u64> {
                RaftCellsOperator::new(host).performance()
                    .operations
                    .iter()
                    .find(|sample| sample.name == "sql_query")
                    .map(|sample| sample.started)
                    .context("SQL query observations")
            };
            let query_before = queries()?;
            let turns = RaftCellsOperator::new(host).resource_usage().host.controller.effect_turns;
            cellule::asyncrt::timeout(TIMEOUT, async {
                while RaftCellsOperator::new(host).resource_usage().host.controller.effect_turns < turns + 3 {
                    cellule::asyncrt::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .context("three completed discovery turns behind held consumer")?;
            ensure!(
                RaftCellsOperator::new(host).resource_usage().host.controller.callbacks.items == 1
                    && !s.signals.completed.lock().unwrap().contains("batch-proof")
                    && *s.signals.deliveries.lock().unwrap() == deliveries,
                "consumer did not remain held throughout discovery"
            );
            let after = RaftCellsOperator::new(host).group(s.queue)?.status().await?;
            ensure!(before.term == after.term && before.leader == after.leader);
            let query_after = queries()?;
            eprintln!(
                "QUEUE_OWNED_SCAN {}",
                json!({"extents":rooted,"queriesBefore":query_before,"queriesAfter":query_after,
                    "completedDiscoveryTurns":RaftCellsOperator::new(host).resource_usage().host.controller.effect_turns-turns})
            );
            ensure!(
                query_after == query_before,
                "owned callback repeated discovery SQL: {query_before} -> {query_after}"
            );
            drop(release);
            s.signals.wait("batch-proof", 1, true, TIMEOUT).await?;
            s.signals.wait("owned-scan-next", 1, true, TIMEOUT).await?;
            s.empty(QUEUE).await?;
            ensure!(s.signals.completed.lock().unwrap().len() == 2);
            Ok::<_, anyhow::Error>(())
        })
        .await;
    let retain = !matches!(&outcome, Ok(Ok(())));
    let cleanup = s.close(retain).await;
    domain.shutdown().await;
    outcome??;
    cleanup?;
    Ok(())
}

/// Run the same load oracle independently so a first-image failure cannot hide
/// qualification of the other image. The combined entry point still requires both.
pub async fn qualify_load_mode(real: bool, per_queue_in_flight: usize, rooted: bool) -> Result<()> {
    ensure!((1..=2).contains(&per_queue_in_flight));
    let backend = real
        .then(|| rustfs::StoreConfig::load("queue-load", rooted))
        .transpose()?;
    let store = match &backend {
        Some(b) => Arc::new(catalog_fault::Store::around(b.open(None)?)),
        None => Arc::new(catalog_fault::Store::default()),
    };
    let s = Scenario::start(
        rooted,
        store,
        false,
        5000,
        None,
        8,
        Durability::Quorum.into(),
    )
    .await?;
    let domain = s.cluster.fixtures[0].domain.clone();
    let outcome=domain.run(async {
        let store=s.cluster.fixtures[0].store.clone();
        let denied=store.denied_group_archive_writes.load(Ordering::Acquire);
        store.deny_group_archive_writes.store(true,Ordering::Release);
        let outage=async {
            for (n,queue) in [QUEUE,FAST].into_iter().enumerate() {
                let bodies=(0..8).map(|item|format!("outage-{n}-{item}")).collect::<Vec<_>>();
                send(&s.cluster,queue,&bodies).await?;
            }
            cellule::asyncrt::timeout(TIMEOUT,async {
                while store.denied_group_archive_writes.load(Ordering::Acquire)==denied {
                    cellule::asyncrt::sleep(Duration::from_millis(10)).await;
                }
            }).await.context("archive outage did not reach the real store adapter")?;
            Ok::<_,anyhow::Error>(())
        }.await;
        store.deny_group_archive_writes.store(false,Ordering::Release);
        outage?;
        s.empty(QUEUE).await?;s.empty(FAST).await?;
        let start=cellule::asyncrt::mono_ms();
        let credits=[tokio::sync::Semaphore::new(per_queue_in_flight),tokio::sync::Semaphore::new(per_queue_in_flight)];
        let active=AtomicUsize::new(0);
        let peak=AtomicUsize::new(0);
        let producers=(0..4).map(|client| { let cluster=&s.cluster; let credits=&credits; let active=&active; let peak=&peak; async move {
            let mut latency=Vec::new();
            for batch in 0..16 {
                let bodies=(0..8).map(|item|format!("load-{client}-{batch}-{item}")).collect::<Vec<_>>();
                let _credit=credits[client%2].acquire().await?;
                let entered=active.fetch_add(1,Ordering::AcqRel)+1;
                peak.fetch_max(entered,Ordering::AcqRel);
                let sent=send(cluster,if client%2==0 {QUEUE}else{FAST},&bodies).await;
                active.fetch_sub(1,Ordering::AcqRel);
                latency.push(sent?);
            }Ok::<_,anyhow::Error>(latency)
        }});
        let results=futures_util::future::join_all(producers).await;
        if results.iter().any(Result::is_err) {
            eprintln!("QUEUE_LOAD_FAILURE {}",json!({"realRustFS":real,"extents":rooted,"inFlightRequests":2*per_queue_in_flight,"perQueueInFlight":per_queue_in_flight,"peakInFlightRequests":peak.load(Ordering::Acquire),"activeCalls":active.load(Ordering::Acquire),"failedProducers":results.iter().filter(|r|r.is_err()).count(),"ordinarySlots":8,"ordinaryBytes":131072,"callbackSlots":2}));
            snapshot(&s.cluster,&[s.queue,s.dead]).await;
        }
        let mut latencies=Vec::new();for result in results {latencies.extend(result?);}
        ensure!(active.load(Ordering::Acquire)==0);
        let peak=peak.load(Ordering::Acquire);
        ensure!(peak==2*per_queue_in_flight,"offered Queue concurrency did not reach the selected envelope: {peak}");
        s.empty(QUEUE).await?;s.empty(FAST).await?;

        let completed=s.signals.completed.lock().unwrap();ensure!(completed.len()==528,"acknowledged load lost messages: {}",completed.len());
        let delivered=s.signals.deliveries.lock().unwrap();
        let unique=delivered.iter().map(|(_,_,id)|id).collect::<BTreeSet<_>>();ensure!(unique.len()==528);
        latencies.sort_unstable();
        eprintln!("QUEUE_LOAD {}",json!({"realRustFS":real,"extents":rooted,"producers":4,"inFlightRequests":2*per_queue_in_flight,"perQueueInFlight":per_queue_in_flight,"peakInFlightRequests":peak,"ordinarySlots":8,"ordinaryBytes":131072,"callbackSlots":2,"queues":2,"batchMessages":8,"steadyMessages":512,"archiveOutageMessages":16,"delivered":delivered.len(),"uniqueMessageIds":unique.len(),"elapsedMs":cellule::asyncrt::mono_ms()-start,"enqueueBatchP50Ms":latencies[latencies.len()/2],"enqueueBatchP99Ms":latencies[(latencies.len()*99/100).min(latencies.len()-1)]}));
        Ok::<_,anyhow::Error>(())
    }).await;
    let retain = !matches!(&outcome, Ok(Ok(())));
    if retain {
        let deliveries = s.signals.deliveries.lock().unwrap().clone();
        let completed = s.signals.completed.lock().unwrap().clone();
        // These are pre-close consumer observations, not durable settlement or
        // business acknowledgement proofs. Keep the original drain assertions.
        eprintln!(
            "QUEUE_LOAD_FAILURE_OBSERVATIONS {}",
            json!({"deliveries":deliveries,"consumerReportedCompletions":completed})
        );
    }
    let cleanup = s.close(retain).await;
    outcome??;
    cleanup?;
    Ok(())
}

/// Cold operator inspection enrolls the resource, then reads that exact state;
/// it must not consume a business/ingress command just to inspect an empty Queue.
pub async fn qualify_cold_metadata(real: bool) -> Result<()> {
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            let store = Arc::new(if real {
                catalog_fault::Store::around(rustfs::store(
                    if minimum == Durability::S3 {
                        "queue-cold-inspection-s3"
                    } else {
                        "queue-cold-inspection-quorum"
                    },
                    rooted,
                )?)
            } else {
                catalog_fault::Store::default()
            });
            let s = Scenario::prepare(
                rooted,
                store,
                false,
                5000,
                None,
                8,
                (
                    Minimums {
                        queue: minimum,
                        dead: Durability::Quorum,
                    },
                    false,
                ),
            )
            .await?;
            let domain = s.cluster.fixtures[0].domain.clone();
            let outcome = domain
                .run(async {
                    for (name, body) in [
                        (QUEUE, json!({"op":"info"})),
                        (FAST, json!({"op":"peek","limit":100})),
                    ] {
                        let id = CellId::new(cellule::engine_api::queue_cell_scope(name))?;
                        ensure!(
                            s.cluster.hosts[0]
                                .resolve_cell_history(
                                    s.queue.cluster,
                                    s.queue.namespace,
                                    id.clone(),
                                    QueryOptions::default(),
                                )
                                .await?
                                .is_none(),
                            "cold Queue already existed"
                        );
                        let reply = admin(&s.cluster, name, body).await?;
                        if name == QUEUE {
                            ensure!(reply["stored"] == 0.0 && reply["paused"] == false);
                        } else {
                            ensure!(reply["messages"].as_array().is_some_and(Vec::is_empty));
                        }
                        let history = s.cluster.hosts[0]
                            .resolve_cell_history(
                                s.queue.cluster,
                                s.queue.namespace,
                                id,
                                QueryOptions::default(),
                            )
                            .await?
                            .context("cold inspection enrolled its Queue")?;
                        let cell = s.cluster.hosts[0].cell(history)?;
                        let inspect = cell.contract("__sqlIngressSequence")?;
                        let observed = cell
                            .query(
                                ProposalId::new([238; 16])?,
                                &inspect,
                                0u64.to_be_bytes().to_vec(),
                                QueryOptions::default(),
                            )
                            .await?;
                        let mut empty = 1u64.to_be_bytes().to_vec();
                        empty.push(0);
                        ensure!(
                            observed.result == empty && observed.version.sequence.get() == 1,
                            "cold Queue inspection consumed an ingress command instead of reading enrollment"
                        );
                        let info = admin(&s.cluster, name, json!({"op":"info"})).await?;
                        ensure!(info["stored"] == 0.0);
                        let after = cell
                            .query(
                                ProposalId::new([239; 16])?,
                                &inspect,
                                0u64.to_be_bytes().to_vec(),
                                QueryOptions::default(),
                            )
                            .await?;
                        ensure!(
                            observed.result == after.result && observed.version == after.version,
                            "repeated cold Queue inspection changed the enrollment state"
                        );
                    }
                    Ok::<_, anyhow::Error>(())
                })
                .await;
            let cleanup = s.close(!matches!(&outcome, Ok(Ok(())))).await;
            outcome??;
            cleanup?;
            eprintln!(
                "QUEUE_COLD_METADATA realRustFS={real} extents={rooted} minimum={minimum:?}: PASS"
            );
        }
    }
    Ok(())
}

async fn public_metrics(cluster: &ManagedCluster) -> Result<serde_json::Value> {
    let response = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT + Duration::from_secs(1))
        .build()?
        .post(format!(
            "http://{}/metrics",
            cluster.nodes[0].info().public_address
        ))
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status == 200, "Queue public metrics {status}: {body}");
    Ok(serde_json::from_str(&body)?)
}

fn empty_metrics(value: serde_json::Value) -> bool {
    value["count"] == 0.0 && value["bytes"] == 0.0
}

pub async fn qualify_sdk_metadata(real: bool, external: bool) -> Result<()> {
    for rooted in [false, true] {
        for source_minimum in [Durability::Quorum, Durability::S3] {
            for target_minimum in [Durability::Quorum, Durability::S3] {
                let store = Arc::new(if real {
                    let purpose = format!(
                        "queue-sdk-metrics-{source_minimum:?}-{target_minimum:?}-axum-{external}"
                    );
                    catalog_fault::Store::around(rustfs::store(&purpose, rooted)?)
                } else {
                    catalog_fault::Store::default()
                });
                let mut s = Scenario::prepare(
                    rooted,
                    store.clone(),
                    external,
                    5000,
                    None,
                    8,
                    (
                        Minimums {
                            queue: target_minimum,
                            dead: Durability::Quorum,
                        },
                        false,
                    ),
                )
                .await?;
                let domain = s.cluster.fixtures[0].domain.clone();
                let outcome = domain.run(async {
                    let id = CellId::new(cellule::engine_api::queue_cell_scope(QUEUE))?;
                    ensure!(s.cluster.hosts[0].resolve_cell_history(
                        s.queue.cluster, s.queue.namespace, id.clone(), QueryOptions::default(),
                    ).await?.is_none());
                    ensure!(empty_metrics(public_metrics(&s.cluster).await?));
                    let history = s.cluster.hosts[0].resolve_cell_history(
                        s.queue.cluster, s.queue.namespace, id, QueryOptions::default(),
                    ).await?.context("cold SDK metrics enrolled its Queue")?;
                    let cell = s.cluster.hosts[0].cell(history)?;
                    let inspect = cell.contract("__sqlIngressSequence")?;
                    let invocation = ProposalId::new([232;16])?;
                    let query = || cell.query(
                        invocation, &inspect,
                        0u64.to_be_bytes().to_vec(), QueryOptions::default(),
                    );
                    let before = query().await?;
                    let mut unused = 1u64.to_be_bytes().to_vec(); unused.push(0);
                    ensure!(before.version.sequence.get() == 1 && before.result == unused,
                        "SDK Queue metrics consumed a command instead of reading enrollment");

                    let group = s.cluster.history;
                    let source = s.cluster.hosts[0].cell(CellHistory {
                        cluster:group.cluster, namespace:group.namespace,
                        cell:identity("metrics-source")?, incarnation:IncarnationId::new([233;16])?,
                    })?;
                    source.enroll(CellEnrollmentRequest {
                        creation:ProposalId::new([234;16])?, durability:source_minimum,
                    },TIMEOUT).await?;
                    let mut request = options(1)?; request.durability=source_minimum;
                    let input=serde_json::to_vec(&json!({"queue":"Q","record":true}))?;
                    let contract=source.contract("Metrics")?;
                    let receipt=source.command(&contract,input.clone(),request.clone()).await?;
                    ensure!(empty_metrics(serde_json::from_slice(&receipt.result)?));
                    ensure!(receipt.durability >= source_minimum);
                    let replay=source.command(&contract,input,request).await?;
                    ensure!(replay.result == receipt.result && replay.version == receipt.version);
                    let recorded=source.query(ProposalId::new([235;16])?,&source.contract("MetricsReads")?,vec![],QueryOptions::default()).await?;
                    ensure!(recorded.result == b"1", "metrics source writes or exact replay changed");
                    ensure!(empty_metrics(public_metrics(&s.cluster).await?));
                    let after=query().await?;
                    ensure!(before.version == after.version && before.result == after.result,
                        "stateful/stateless SDK Queue metrics changed its target version or allocator");

                    // Exercise lazy genesis from the source-proof I/O driver,
                    // independently of the stateless cold-read oracle above.
                    drop((receipt, replay, recorded));
                    let fast_id = CellId::new(cellule::engine_api::queue_cell_scope(FAST))?;
                    ensure!(s.cluster.hosts[0].resolve_cell_history(
                        s.queue.cluster, s.queue.namespace, fast_id.clone(), QueryOptions::default(),
                    ).await?.is_none());
                    let mut second = options(2)?; second.durability = source_minimum;
                    let cold = source.command(&contract,
                        serde_json::to_vec(&json!({"queue":"FAST","record":true}))?, second,
                    ).await?;
                    ensure!(empty_metrics(serde_json::from_slice(&cold.result)?));
                    ensure!(cold.durability >= source_minimum);
                    let fast_history = s.cluster.hosts[0].resolve_cell_history(
                        s.queue.cluster, s.queue.namespace, fast_id, QueryOptions::default(),
                    ).await?.context("source metrics enrolled its exact Queue")?;
                    let fast = s.cluster.hosts[0].cell(fast_history)?;
                    let fast_state = fast.query(ProposalId::new([236;16])?,
                        &fast.contract("__sqlIngressSequence")?, 0u64.to_be_bytes().to_vec(), QueryOptions::default(),
                    ).await?;
                    ensure!(fast_state.version.sequence.get() == 1 && fast_state.result == unused,
                        "source-proven cold metrics dispatched a target business command");
                    let recorded = source.query(ProposalId::new([237;16])?,
                        &source.contract("MetricsReads")?, vec![], QueryOptions::default(),
                    ).await?;
                    ensure!(recorded.result == b"2");
                    ensure!(s.signals.deliveries.lock().unwrap().is_empty());

                    if target_minimum == Durability::S3 {
                        let denied=store.denied_group_archive_writes.load(Ordering::Acquire);
                        store.deny_group_archive_writes.store(true,Ordering::Release);
                        let blocked=BlockArchive(store.clone());
                        let (pause,refusal)=tokio::join!(admin(&s.cluster,QUEUE,json!({"op":"pause"})),async {
                            cellule::asyncrt::timeout(TIMEOUT,async {
                                loop {
                                    let selected=query().await?;
                                    if selected.version.sequence > after.version.sequence
                                        && store.denied_group_archive_writes.load(Ordering::Acquire)>denied {break Ok::<_,anyhow::Error>(());}
                                    cellule::asyncrt::sleep(Duration::from_millis(20)).await;
                                }
                            }).await.context("SDK metrics did not observe denied archive publication")??;
                            ensure!(public_metrics(&s.cluster).await.is_err(),"SDK metrics exposed unarchived selected state");
                            Ok::<_,anyhow::Error>(())
                        });
                        drop(blocked); refusal?;
                        ensure!(pause.is_err(),"S3 pause acknowledged during archive denial");
                        ensure!(empty_metrics(public_metrics(&s.cluster).await?));
                    }
                    for node in s.cluster.nodes.split_off(1) {node.shutdown(cellule::sdk::ShutdownMode::Preserve).await?;}
                    ensure!(public_metrics(&s.cluster).await.is_err(),"SDK Queue metrics served without fresh quorum");
                    Ok::<_,anyhow::Error>(())
                }).await;
                let cleanup = s.close(!matches!(&outcome, Ok(Ok(())))).await;
                outcome??;
                cleanup?;
                eprintln!("QUEUE_SDK_METRICS realRustFS={real} extents={rooted} Axum={external} source={source_minimum:?} target={target_minimum:?}: PASS");
            }
        }
    }
    Ok(())
}

pub async fn qualify_metadata_reads(real: bool) -> Result<()> {
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            let store = Arc::new(if real {
                catalog_fault::Store::around(rustfs::store(
                    if minimum == Durability::S3 {
                        "queue-inspection-s3"
                    } else {
                        "queue-inspection-quorum"
                    },
                    rooted,
                )?)
            } else {
                catalog_fault::Store::default()
            });
            let mut s = Scenario::start(
                rooted,
                store,
                false,
                5000,
                None,
                8,
                Minimums {
                    queue: minimum,
                    dead: Durability::Quorum,
                },
            )
            .await?;
            let domain = s.cluster.fixtures[0].domain.clone();
            let outcome = domain
                .run(async {
                    let history = s.cluster.hosts[0]
                        .resolve_cell_history(
                            s.queue.cluster,
                            s.queue.namespace,
                            CellId::new(cellule::engine_api::queue_cell_scope(QUEUE))?,
                            QueryOptions::default(),
                        )
                        .await?
                        .context("onboarded Queue history")?;
                    let cell = s.cluster.hosts[0].cell(history)?;
                    ensure!(
                        cell.contract("__sys_raft_queue_query").is_err(),
                        "Queue operator query became a public contract"
                    );
                    let inspect = cell.contract("__sqlIngressSequence")?;
                    let before = cell
                        .query(
                            ProposalId::new([246; 16])?,
                            &inspect,
                            0u64.to_be_bytes().to_vec(),
                            QueryOptions::default(),
                        )
                        .await?;
                    let info = admin(&s.cluster, QUEUE, json!({"op":"info"})).await?;
                    ensure!(info["backlogCount"] == 0.0 && info["paused"] == false);
                    let peek = admin(&s.cluster, QUEUE, json!({"op":"peek","limit":100})).await?;
                    ensure!(peek["messages"].as_array().is_some_and(Vec::is_empty));
                    let after = cell
                        .query(
                            ProposalId::new([247; 16])?,
                            &inspect,
                            0u64.to_be_bytes().to_vec(),
                            QueryOptions::default(),
                        )
                        .await?;
                    ensure!(
                        before.result == after.result && before.version == after.version,
                        "Queue info/peek mutated its ingress allocator or committed cell version"
                    );
                    admin(&s.cluster, QUEUE, json!({"op":"pause"})).await?;
                    let paused = cell
                        .query(
                            ProposalId::new([248; 16])?,
                            &inspect,
                            0u64.to_be_bytes().to_vec(),
                            QueryOptions::default(),
                        )
                        .await?;
                    ensure!(
                        paused.version.sequence > after.version.sequence,
                        "Queue pause lost its mutation receipt"
                    );
                    let info = admin(&s.cluster, QUEUE, json!({"op":"info"})).await?;
                    ensure!(info["paused"] == true);
                    let observed = cell
                        .query(
                            ProposalId::new([249; 16])?,
                            &inspect,
                            0u64.to_be_bytes().to_vec(),
                            QueryOptions::default(),
                        )
                        .await?;
                    ensure!(
                        observed.result == paused.result && observed.version == paused.version,
                        "paused Queue inspection committed another mutation"
                    );
                    for node in s.cluster.nodes.split_off(1) {
                        node.shutdown(cellule::sdk::ShutdownMode::Preserve).await?;
                    }
                    ensure!(
                        admin_on(&s.cluster, 0, QUEUE, json!({"op":"info"}))
                            .await
                            .is_err(),
                        "Queue info served without a fresh quorum"
                    );
                    ensure!(
                        admin_on(&s.cluster, 0, QUEUE, json!({"op":"peek","limit":1}))
                            .await
                            .is_err(),
                        "Queue peek served without a fresh quorum"
                    );
                    Ok::<_, anyhow::Error>(())
                })
                .await;
            let retain = !matches!(&outcome, Ok(Ok(())));
            let cleanup = s.close(retain).await;
            outcome??;
            cleanup?;
            eprintln!(
                "QUEUE_METADATA_READS realRustFS={real} extents={rooted} minimum={minimum:?}: PASS"
            );
        }
    }
    Ok(())
}

/// The enrollment image alone supports inspection; newer unarchived state
/// cannot be returned by the authenticated S3 operator path.
pub async fn qualify_metadata_s3(real: bool) -> Result<()> {
    for rooted in [false, true] {
        let store = Arc::new(if real {
            catalog_fault::Store::around(rustfs::store("queue-inspection-proof", rooted)?)
        } else {
            catalog_fault::Store::default()
        });
        let s = Scenario::prepare(
            rooted,
            store.clone(),
            false,
            5000,
            None,
            8,
            (
                Minimums {
                    queue: Durability::S3,
                    dead: Durability::Quorum,
                },
                false,
            ),
        )
        .await?;
        let domain = s.cluster.fixtures[0].domain.clone();
        let outcome = domain
            .run(async {
                let fresh = QUEUE;
                let cell = s.cluster.hosts[0].cell(CellHistory {
                    cluster: s.queue.cluster,
                    namespace: s.queue.namespace,
                    cell: CellId::new(cellule::engine_api::queue_cell_scope(fresh))?,
                    incarnation: IncarnationId::new([250; 16])?,
                })?;
                cell.enroll(
                    CellEnrollmentRequest {
                        creation: ProposalId::new([251; 16])?,
                        durability: Durability::S3,
                    },
                    TIMEOUT,
                )
                .await?;
                let inspect = cell.contract("__sqlIngressSequence")?;
                let invocation = ProposalId::new([252; 16])?;
                let query = || {
                    cell.query(
                        invocation,
                        &inspect,
                        0u64.to_be_bytes().to_vec(),
                        QueryOptions::default(),
                    )
                };
                let before = query().await?;
                ensure!(admin(&s.cluster, fresh, json!({"op":"info"})).await?["stored"] == 0.0);
                ensure!(
                    admin(&s.cluster, fresh, json!({"op":"peek"})).await?["messages"]
                        .as_array()
                        .is_some_and(Vec::is_empty)
                );
                let after = query().await?;
                ensure!(
                    before.version == after.version && before.result == after.result,
                    "inspection after bare enrollment must not create a command"
                );

                let denied = store.denied_group_archive_writes.load(Ordering::Acquire);
                store
                    .deny_group_archive_writes
                    .store(true, Ordering::Release);
                let blocked = BlockArchive(store.clone());
                let (pause, refusal) =
                    tokio::join!(admin(&s.cluster, fresh, json!({"op":"pause"})), async {
                        // A newer committed cell version plus an actual denied
                        // publication proves this selected state is not archived.
                        // It does not prove whether the pause itself committed.
                        cellule::asyncrt::timeout(TIMEOUT, async {
                            loop {
                                let selected = query().await?;
                                if selected.version.sequence > after.version.sequence
                                    && store.denied_group_archive_writes.load(Ordering::Acquire)
                                        > denied
                                {
                                    break Ok::<_, anyhow::Error>(());
                                }
                                cellule::asyncrt::sleep(Duration::from_millis(20)).await;
                            }
                        })
                        .await
                        .context("unarchived Queue version was not observed")??;
                        for body in [json!({"op":"info"}), json!({"op":"peek"})] {
                            ensure!(
                                admin(&s.cluster, fresh, body).await.is_err(),
                                "S3 Queue inspection returned an unarchived version"
                            );
                        }
                        Ok::<_, anyhow::Error>(())
                    });
                drop(blocked);
                refusal?;
                ensure!(
                    pause.is_err(),
                    "S3 pause acknowledged during archive denial"
                );
                admin(&s.cluster, fresh, json!({"op":"info"})).await?;
                admin(&s.cluster, fresh, json!({"op":"peek"})).await?;
                Ok::<_, anyhow::Error>(())
            })
            .await;
        let cleanup = s.close(!matches!(&outcome, Ok(Ok(())))).await;
        outcome??;
        cleanup?;
        eprintln!("QUEUE_METADATA_S3 realRustFS={real} extents={rooted}: PASS");
    }
    Ok(())
}

pub async fn qualify_extent_load(real: bool) -> Result<()> {
    qualify_load_images(real, &[true]).await
}

async fn qualify_load_images(real: bool, images: &[bool]) -> Result<()> {
    for &rooted in images {
        let backend = real
            .then(|| rustfs::StoreConfig::load("queue-load", rooted))
            .transpose()?;
        let store = match &backend {
            Some(b) => Arc::new(catalog_fault::Store::around(b.open(None)?)),
            None => Arc::new(catalog_fault::Store::default()),
        };
        let s = Scenario::start(
            rooted,
            store,
            false,
            5000,
            None,
            8,
            Durability::Quorum.into(),
        )
        .await?;
        let domain = s.cluster.fixtures[0].domain.clone();
        let outcome=domain.run(async {
            let store=s.cluster.fixtures[0].store.clone();
            let denied=store.denied_group_archive_writes.load(Ordering::Acquire);
            store.deny_group_archive_writes.store(true,Ordering::Release);
            let outage=async {
                for (n,queue) in [QUEUE,FAST].into_iter().enumerate() {
                    let bodies=(0..8).map(|item|format!("outage-{n}-{item}")).collect::<Vec<_>>();
                    send(&s.cluster,queue,&bodies).await?;
                }
                cellule::asyncrt::timeout(TIMEOUT,async {
                    while store.denied_group_archive_writes.load(Ordering::Acquire)==denied {
                        cellule::asyncrt::sleep(Duration::from_millis(10)).await;
                    }
                }).await.context("archive outage did not reach the real store adapter")?;
                Ok::<_,anyhow::Error>(())
            }.await;
            store.deny_group_archive_writes.store(false,Ordering::Release);
            outage?;
            s.empty(QUEUE).await.context("post-outage primary Queue drain")?;
            s.empty(FAST).await.context("post-outage fast Queue drain")?;
            let start=cellule::asyncrt::mono_ms();
            let credits=[tokio::sync::Semaphore::new(1),tokio::sync::Semaphore::new(1)];
            let producers=(0..4).map(|client| { let cluster=&s.cluster; let credits=&credits; async move {
                let mut latency=Vec::new();
                for batch in 0..16 {
                    let bodies=(0..8).map(|item|format!("load-{client}-{batch}-{item}")).collect::<Vec<_>>();
                    let _credit=credits[client%2].acquire().await?;
                    latency.push(send(cluster,if client%2==0 {QUEUE}else{FAST},&bodies).await?);
                }Ok::<_,anyhow::Error>(latency)
            }});
            let results=futures_util::future::join_all(producers).await;
            if results.iter().any(Result::is_err) { snapshot(&s.cluster,&[s.queue,s.dead]).await; }
            let mut latencies=Vec::new();for result in results {latencies.extend(result?);}
            s.empty(QUEUE).await.context("steady-load primary Queue drain")?;
            s.empty(FAST).await.context("steady-load fast Queue drain")?;

            let completed=s.signals.completed.lock().unwrap();ensure!(completed.len()==528,"acknowledged load lost messages: {}",completed.len());
            let delivered=s.signals.deliveries.lock().unwrap();
            let unique=delivered.iter().map(|(_,_,id)|id).collect::<BTreeSet<_>>();ensure!(unique.len()==528);
            latencies.sort_unstable();
            eprintln!("QUEUE_LOAD {}",json!({"realRustFS":real,"extents":rooted,"producers":4,"inFlightRequests":2,"perQueueInFlight":1,"ordinarySlots":8,"ordinaryBytes":131072,"callbackSlots":2,"queues":2,"batchMessages":8,"steadyMessages":512,"archiveOutageMessages":16,"delivered":delivered.len(),"uniqueMessageIds":unique.len(),"elapsedMs":cellule::asyncrt::mono_ms()-start,"enqueueBatchP50Ms":latencies[latencies.len()/2],"enqueueBatchP99Ms":latencies[(latencies.len()*99/100).min(latencies.len()-1)]}));
            Ok::<_,anyhow::Error>(())
        }).await;
        if !matches!(&outcome, Ok(Ok(()))) {
            if let Err(error) = domain.run(snapshot(&s.cluster, &[s.queue, s.dead])).await {
                eprintln!("Queue failure snapshot unavailable: {error}");
            }
        }
        let retain = !matches!(&outcome, Ok(Ok(())));
        let cleanup = s.close(retain).await;
        outcome??;
        cleanup?;
    }
    Ok(())
}
