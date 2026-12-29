// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Conditional edits cannot borrow another logical cell's revision, including
//! when both valid histories deliberately share an incarnation and counter.
use super::*;
use cellule::raft::hosting::RaftCellsOperator;
use std::sync::atomic::AtomicI64;

const OTHER: &str = "shared/other-cache";
const KEY: &str = "revision-scope";
pub(super) const CLOCK_KEY: &str = "clock-ttl";
pub(super) const CLOCK_TTL_SECONDS: u32 = 60;

type Clocks = [Arc<AtomicI64>; 3];

// Distinct wall-clock millisecond residues identify the sampling voter without
// freezing its clock across renewals, elections or calls.
const CLOCK_PERIOD_MS: i64 = 10;

// Case 30's backward step after a committed expiry: a read window of 2.5 s
// within the measured 5.5 s lease budget, which assumes case 30's production
// 10 s node lease. A voter stepped back by its lease TTL or more cannot renew,
// so under the fixture's 1 s lease every voter fences within 1 s of the step.
const REWIND_WINDOW_MS: i64 = 2_500;
const MAX_REWIND_MS: i64 = 5_500;
const NODE_LEASE_TTL_MS: u64 = 10_000;

// The lagging voter trails the others within the 500 ms issuer-lead allowance.
const LAG_MS: i64 = 300;

fn controlled_clocks(fixture: &mut Fixture) -> Result<Clocks> {
    fixture.node_lease_ttl_ms = Some(NODE_LEASE_TTL_MS);
    let overrides: Clocks = std::array::from_fn(|_| Arc::new(AtomicI64::new(0)));
    let wall = cellule::asyncrt::wall_ms();
    // This is the test observer's monotonic clock. Calling wall_ms in the
    // source closure would recursively consult that same installed source.
    #[allow(clippy::disallowed_methods)]
    let started = std::time::Instant::now();
    for (index, offset) in overrides.iter().enumerate() {
        let offset = offset.clone();
        let residue = i64::try_from(index)?;
        fixture.wall_clocks.insert(
            NodeId::new([4 + u8::try_from(index)?; 16])?,
            Arc::new(move || {
                let elapsed = i64::try_from(started.elapsed().as_millis()).unwrap_or(i64::MAX);
                let now = wall
                    .saturating_add(elapsed)
                    .saturating_add(offset.load(Ordering::Acquire));
                now - now.rem_euclid(CLOCK_PERIOD_MS) + residue
            }),
        );
    }
    Ok(overrides)
}

pub(super) async fn seed(
    context: &Context,
    namespace: &cellule::sdk::kv::Namespace,
    value: u8,
) -> Result<()> {
    namespace
        .put_bytes(context, KEY, vec![value], PutOptions::default())
        .await
}

pub(super) async fn read(
    context: &Context,
    namespace: &cellule::sdk::kv::Namespace,
) -> Result<serde_json::Value> {
    let Some(ReadValue::Bytes(value)) = namespace.get(context, KEY, ReadType::Bytes).await? else {
        anyhow::bail!("absent revision test value");
    };
    Ok(json!(value))
}

/// Whether get and list each still return the clock drill's key.
pub(super) async fn clock_read(
    context: &Context,
    namespace: &cellule::sdk::kv::Namespace,
) -> Result<serde_json::Value> {
    let get = namespace
        .get(context, CLOCK_KEY, ReadType::Text)
        .await?
        .is_some();
    let page = namespace
        .list(
            context,
            ListOptions {
                prefix: CLOCK_KEY.into(),
                ..Default::default()
            },
        )
        .await?;
    let list = page.keys.iter().any(|key| key.name == CLOCK_KEY);
    Ok(json!({"get": get, "list": list}))
}

async fn assert_public_bytes(
    cluster: &ManagedCluster,
    first_voter: usize,
    primary: &[u8],
    other: &[u8],
) -> Result<()> {
    let (primary_reply, other_reply) = tokio::join!(
        public(cluster, first_voter, "RevisionReadPrimary"),
        public(cluster, (first_voter + 1) % 3, "RevisionReadOther"),
    );
    for (namespace, reply, bytes) in [
        (NAMESPACE, primary_reply, primary),
        (OTHER, other_reply, other),
    ] {
        let (status, body) =
            reply.with_context(|| format!("read {namespace} from public ingress"))?;
        let expected = json!(bytes);
        ensure!(
            status == 200 && serde_json::from_str::<serde_json::Value>(&body)? == expected,
            "public KV {namespace}: {status} {body}, expected {expected}"
        );
    }
    Ok(())
}

fn edit(revision: serde_json::Value, value: &str) -> serde_json::Value {
    json!({"op":"edit","key":KEY,"condition":{"revision":revision},
        "value":value,"tag":"bytes","metadata":"null",
        "expiration_mode":{"mode":"never"}})
}

async fn get(cluster: &ManagedCluster, namespace: &str) -> Result<serde_json::Value> {
    request(cluster, namespace, json!({"op":"get","key":KEY})).await
}

async fn request(
    cluster: &ManagedCluster,
    namespace: &str,
    body: serde_json::Value,
) -> Result<serde_json::Value> {
    let op = body["op"].as_str().unwrap_or("invalid").to_owned();
    let started = cellule::asyncrt::mono_ms();
    let result = admin_at(cluster, namespace, body).await;
    eprintln!(
        "KV revision operation namespace={namespace} op={op} elapsed_ms={} success={}",
        cellule::asyncrt::mono_ms() - started,
        result.is_ok()
    );
    result.with_context(|| format!("KV revision {namespace} {op}"))
}

async fn foreign_refuses(
    cluster: &ManagedCluster,
    from: &serde_json::Value,
    to: &serde_json::Value,
) -> Result<()> {
    let outcome = request(cluster, OTHER, edit(from["revision"].clone(), "cG9pc29u")).await?;
    let observed = get(cluster, OTHER).await?;
    ensure!(
        outcome["conflict"] == true && observed == *to,
        "foreign KV revision satisfied another cell's condition: outcome={outcome}, before={to}, after={observed}"
    );
    Ok(())
}

async fn transfer(
    cluster: &ManagedCluster,
    group: GroupHistory,
    from: usize,
    to: usize,
) -> Result<()> {
    let old = RaftCellsOperator::new(&cluster.hosts[from]).group(group)?;
    let status = old.replication_status(TIMEOUT).await?;
    old.transfer_leadership(
        LeadershipTransfer {
            target: MemberId::new(to as u64 + 1)?,
            expected_term: status.term,
            expected_revision: status.membership_revision,
        },
        TIMEOUT,
    )
    .await?;
    cellule::asyncrt::timeout(TIMEOUT, async {
        while managed_fixture::leader(&cluster.hosts, group).await? != to {
            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
        }
        Ok::<_, anyhow::Error>(())
    })
    .await?
}

async fn public_clock_read(cluster: &ManagedCluster, ingress: usize) -> Result<serde_json::Value> {
    let (status, body) = public(cluster, ingress, "ClockRead").await?;
    ensure!(status == 200, "stateless KV clock read: {status}: {body}");
    Ok(serde_json::from_str(&body)?)
}

async fn stateful_clock_read(
    cluster: &ManagedCluster,
    source: &mut StatefulSource,
) -> Result<serde_json::Value> {
    Ok(serde_json::from_slice(
        &source.call(cluster, "ClockRead").await?,
    )?)
}

/// Get and list on both source paths agree that the clock key is `visible`.
async fn expect_clock_reads(
    cluster: &ManagedCluster,
    ingress: usize,
    source: &mut StatefulSource,
    visible: bool,
    failure: &str,
) -> Result<()> {
    let expected = json!({"get": visible, "list": visible});
    let stateless = public_clock_read(cluster, ingress).await?;
    let stateful = stateful_clock_read(cluster, source).await?;
    ensure!(
        stateless == expected && stateful == expected,
        "{failure}: stateless={stateless} stateful={stateful}"
    );
    Ok(())
}

async fn exercise_clock(
    cluster: &ManagedCluster,
    group: GroupHistory,
    leader: usize,
    clocks: &Clocks,
    source: &mut StatefulSource,
) -> Result<()> {
    let caller = (leader + 1) % clocks.len();
    // Keep the remote write within the signed version's 500 ms issuer-lead allowance.
    clocks[leader].store(100, Ordering::Release);
    clocks[caller].store(-100, Ordering::Release);

    let before_put = cellule::asyncrt::wall_ms();
    public_ok(cluster, caller, "ClockTtl").await?;
    let after_put = cellule::asyncrt::wall_ms();
    let read = || request(cluster, NAMESPACE, json!({"op":"get","key":CLOCK_KEY}));
    let retained = read().await?;
    let expires = retained["expiration"]
        .as_i64()
        .context("stored KV expiry")?;
    let sample = expires - i64::from(CLOCK_TTL_SECONDS) * 1000;
    ensure!(
        retained["found"] == true
            && sample.rem_euclid(CLOCK_PERIOD_MS) == i64::try_from(leader)?
            && (before_put + 100 - CLOCK_PERIOD_MS..=after_put + 100 + CLOCK_PERIOD_MS)
                .contains(&sample),
        "KV TTL did not use the receiving voter's UTC sample: {retained}"
    );

    transfer(cluster, group, leader, caller).await?;
    ensure!(
        read().await? == retained,
        "the successor with an earlier wall clock changed the value or its TTL/revision"
    );
    // Both source paths see the value before expiry; the stateful call also
    // warms its target locator before any measured read.
    expect_clock_reads(
        cluster,
        leader,
        source,
        true,
        "a source path missed the retained KV value before expiry",
    )
    .await?;
    let info = || request(cluster, NAMESPACE, json!({"op":"info"}));
    ensure!(info().await?["stored"] == 1);
    let successor = RaftCellsOperator::new(&cluster.hosts[caller]).group(group)?;
    let before = successor.observe(TIMEOUT).await?.status.applied.index.get();
    // Keep the jump inside the node's lease window. The system wall clock
    // is still before expiry when the successor's clock crosses it.
    let wait_ms = u64::try_from(expires - cellule::asyncrt::wall_ms() - 100)?;
    cellule::asyncrt::sleep(Duration::from_millis(wait_ms)).await;
    let now = cellule::asyncrt::wall_ms();
    ensure!(
        now < expires && now + 200 - CLOCK_PERIOD_MS > expires,
        "missed the KV expiry fault window"
    );
    clocks[caller].store(200, Ordering::Release);
    // Until this progress fence, only inspect Raft. Expiry must run without a
    // subsequent KV request and reclaim the row rather than just hide it.
    cellule::asyncrt::timeout(TIMEOUT, async {
        loop {
            if successor.observe(TIMEOUT).await?.status.applied.index.get() > before {
                return Ok::<_, anyhow::Error>(());
            }
            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("KV did not publish expiry work after advancing the leader clock")??;
    // The leader, its clock past expiry, observes absence on both source paths.
    expect_clock_reads(
        cluster,
        leader,
        source,
        false,
        "the leader past expiry returned the KV value",
    )
    .await?;
    clocks[caller].store(-100, Ordering::Release);
    ensure!(
        info().await?["stored"] == 0,
        "KV expiry left a retained row"
    );
    ensure!(
        read().await?["found"] == false,
        "the backward wall-clock jump resurrected an expired value"
    );

    // As case 30 does after its committed witness, rewind every voter behind
    // the expiry. The old leader observes absence, then a former follower
    // lagging the others takes leadership and serves both source paths.
    let lagging = (caller + 1) % clocks.len();
    let step = (cellule::asyncrt::wall_ms() - expires + REWIND_WINDOW_MS).clamp(0, MAX_REWIND_MS);
    for (index, clock) in clocks.iter().enumerate() {
        let lag = if index == lagging { LAG_MS } else { 0 };
        clock.store(-step - lag, Ordering::Release);
    }
    expect_clock_reads(
        cluster,
        leader,
        source,
        false,
        "the rewound old leader returned the expired KV value",
    )
    .await?;
    transfer(cluster, group, caller, lagging).await?;
    let stateless = public_clock_read(cluster, caller).await?;
    // The stateless read proved the new term; the source read must add nothing.
    let successor = RaftCellsOperator::new(&cluster.hosts[lagging]).group(group)?;
    let committed = successor.status().await?.committed;
    let stateful = stateful_clock_read(cluster, source).await?;
    let journaled = successor.status().await?.committed != committed;
    let wall = cellule::asyncrt::wall_ms();
    let absent = json!({"get": false, "list": false});
    ensure!(
        stateless == absent && stateful == absent,
        "the lagging leader resurrected the expired KV value: stateless={stateless} stateful={stateful}"
    );
    ensure!(
        !journaled,
        "the stateful read under the lagging leader entered its command"
    );
    ensure!(
        wall - step < expires,
        "the lagging leader's reads missed the rewind window: wall={wall} step={step} expiry={expires}"
    );
    Ok(())
}

pub(super) async fn qualify(real_rustfs: bool) -> Result<()> {
    qualify_mode(real_rustfs, false).await
}

pub(super) async fn qualify_clock() -> Result<()> {
    qualify_mode(false, true).await
}

async fn qualify_mode(real_rustfs: bool, clock_drill: bool) -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("warn,cellule::raft::binding=debug,cellule::raft::checkpoint=debug,cellule::raft::sql_ingress=debug,cellule::raft::version_clock=debug")
        .with_test_writer()
        .try_init();
    let drill = if clock_drill {
        "clock"
    } else {
        "revision scope"
    };
    let mut failures = Vec::new();
    for rooted in [false, true] {
        for minimum in [Durability::Quorum, Durability::S3] {
            let store = if real_rustfs {
                Arc::new(catalog_fault::Store::around(rustfs::store(
                    &format!("kv-revision-scope-{minimum:?}"),
                    rooted,
                )?))
            } else {
                Arc::new(catalog_fault::Store::default())
            };
            match Box::pin(run(rooted, minimum, store, clock_drill)).await {
                Ok(()) => eprintln!(
                    "KV {drill} RustFS={real_rustfs} extents={rooted} minimum={minimum:?}: PASS"
                ),
                Err(error) => {
                    eprintln!("KV {drill} RustFS={real_rustfs} extents={rooted} minimum={minimum:?}: FAILED: {error:#}");
                    failures.push(format!("extents={rooted} minimum={minimum:?}: {error:#}"));
                }
            }
        }
    }
    ensure!(
        failures.is_empty(),
        "KV {drill} qualification: {}",
        failures.join("; ")
    );
    Ok(())
}

async fn run(
    rooted: bool,
    minimum: Durability,
    store: Arc<catalog_fault::Store>,
    clock_drill: bool,
) -> Result<()> {
    let (application, declared) = application(Arc::new(AtomicUsize::new(0)))?;
    let mut fixture = Fixture::with_definition_policies(
        rooted,
        vec![
            (
                application.resolve_raft_class("Counter")?,
                Durability::Quorum,
            ),
            (
                application.resolve_raft_class(cellule::deploy::KV_CLASS)?,
                minimum,
            ),
        ],
        application,
        store,
    )
    .await?;
    fixture.configuration = Some(declared);
    fixture.sql_workers = 1;
    fixture.max_input_bytes = 16 * 1024;
    fixture.max_client_identities = 4;
    fixture.payloads = Some(PAYLOAD_LIMITS);
    let clocks = clock_drill
        .then(|| controlled_clocks(&mut fixture))
        .transpose()?;
    let domain = fixture.domain.clone();
    let started = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await;
    let mut cluster = match started {
        Ok(cluster) => cluster,
        Err(error) => {
            domain.shutdown().await;
            return Err(error);
        }
    };
    let work = domain
        .run(async {
            let group = named_service::activate(&cluster, "kv-revision-archive")
                .await
                .context("activate KV revision group")?;
            let leader = managed_fixture::leader(&cluster.hosts, group).await?;
            let incarnation = IncarnationId::new([93; 16])?;
            for (namespace, tag) in [(NAMESPACE, 94), (OTHER, 95)] {
                let history = CellHistory {
                    cluster: group.cluster,
                    namespace: group.namespace,
                    cell: CellId::new(cellule::engine_api::kv_cell_scope(namespace, 0))?,
                    incarnation,
                };
                let enrolled = cluster.hosts[leader]
                    .cell(history)?
                    .enroll(
                        CellEnrollmentRequest {
                            creation: ProposalId::new([tag; 16])?,
                            durability: minimum,
                        },
                        TIMEOUT,
                    )
                    .await
                    .with_context(|| format!("enroll KV revision {namespace}"))?;
                ensure!(enrolled.durability() >= minimum);
            }
            if let Some(clocks) = clocks {
                let mut source = StatefulSource::enroll(&cluster, "clock-source", 0x64).await?;
                let result = exercise_clock(&cluster, group, leader, &clocks, &mut source).await;
                for clock in &clocks {
                    clock.store(0, Ordering::Release);
                }
                return result;
            }
            let ingress = (leader + 1) % 3;
            public_ok(&cluster, ingress, "RevisionSeedPrimary").await?;
            public_ok(&cluster, ingress, "RevisionSeedOther").await?;
            let a = get(&cluster, NAMESPACE).await?;
            let b = get(&cluster, OTHER).await?;
            ensure!(
                a["value"] == json!([b'A']) && b["value"] == json!([b'B']),
                "operator inspection did not observe the two public writes: {a}, {b}"
            );
            for value in [&a, &b] {
                ensure!(
                    value["revision"]
                        .as_str()
                        .context("revision")?
                        .rsplit_once(':')
                        .context("qualified revision")?
                        .1
                        == "1"
                );
            }
            foreign_refuses(&cluster, &a, &b).await?;
            assert_public_bytes(&cluster, ingress, b"A", b"B")
                .await
                .context("public KV after the foreign condition")?;
            for (namespace, original, updated) in
                [(NAMESPACE, &a, "cHJpbWFyeQ=="), (OTHER, &b, "c2Vjb25kYXJ5")]
            {
                ensure!(
                    request(
                        &cluster,
                        namespace,
                        edit(original["revision"].clone(), updated)
                    )
                    .await?["ok"]
                        == true
                );
                ensure!(
                    request(
                        &cluster,
                        namespace,
                        edit(original["revision"].clone(), "c3RhbGU=")
                    )
                    .await?["conflict"]
                        == true
                );
            }
            assert_public_bytes(&cluster, ingress, b"primary", b"secondary")
                .await
                .context("public KV after valid and stale conditions")?;
            let a = get(&cluster, NAMESPACE).await?;
            let b = get(&cluster, OTHER).await?;
            let current = RaftCellsOperator::new(&cluster.hosts[leader])
                .group(group)?
                .replication_status(TIMEOUT)
                .await?;
            let next = (leader + 1) % 3;
            RaftCellsOperator::new(&cluster.hosts[leader])
                .group(group)?
                .transfer_leadership(
                    LeadershipTransfer {
                        target: MemberId::new(next as u64 + 1)?,
                        expected_term: current.term,
                        expected_revision: current.membership_revision,
                    },
                    TIMEOUT,
                )
                .await?;
            cellule::asyncrt::timeout(TIMEOUT, async {
                loop {
                    if managed_fixture::leader(&cluster.hosts, group).await? == next {
                        break;
                    }
                    cellule::asyncrt::sleep(Duration::from_millis(10)).await;
                }
                Ok::<_, anyhow::Error>(())
            })
            .await??;
            ensure!(
                get(&cluster, NAMESPACE).await? == a && get(&cluster, OTHER).await? == b,
                "leadership change invalidated logical KV revisions"
            );
            assert_public_bytes(&cluster, (next + 1) % 3, b"primary", b"secondary")
                .await
                .context("public KV after leadership transfer")?;
            named_service::restart(&mut cluster)
                .await
                .context("KV revision retained restart")?;
            let resumed = managed_fixture::leader(&cluster.hosts, group).await?;
            assert_public_bytes(&cluster, (resumed + 1) % 3, b"primary", b"secondary")
                .await
                .context("both public KV namespaces after retained restart")?;
            ensure!(
                get(&cluster, NAMESPACE).await? == a && get(&cluster, OTHER).await? == b,
                "retained restart changed logical KV revisions"
            );
            foreign_refuses(&cluster, &a, &b).await?;
            ensure!(
                request(&cluster, OTHER, edit(b["revision"].clone(), "cmVzdGFydGVk")).await?["ok"]
                    == true
            );
            super::identified_put::exercise(&cluster, group, incarnation).await?;
            assert_public_bytes(&cluster, (resumed + 1) % 3, b"primary", b"restarted")
                .await
                .context("public KV after retained restart and conditional edit")?;
            Ok::<_, anyhow::Error>(())
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    let joined = managed_fixture::close_group_nodes_with_groups(
        std::mem::take(&mut cluster.nodes),
        &cluster.hosts,
        2,
    )
    .await;
    domain.shutdown().await;
    if work.is_err() || joined.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!("retained KV revision disk: {}", root.keep().display());
        }
    }
    work.and(joined)
}
