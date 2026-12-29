// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Public KV visibility at the exact expiry of a committed relative TTL.
use super::*;
use cellule::sdk::kv::{ListOptions, Namespace};
use std::{sync::Mutex, time::Instant};

const PREFIX: &str = "expiry-probe/";
const KEY: &str = "expiry-probe/entry";
const CONTROL: &str = "expiry-probe/keep";
const TTL_MS: i64 = 10;

struct ClockSample {
    wall_ms: i64,
    running_from: Option<Instant>,
}

impl ClockSample {
    fn now(&self) -> i64 {
        self.wall_ms
            + self
                .running_from
                .map_or(0, |tick| tick.elapsed().as_millis() as i64)
    }
}

pub(super) async fn seed_control(
    context: &Context,
    primary: &Namespace,
    other: &Namespace,
) -> Result<()> {
    primary
        .put_text(context, CONTROL, "keep", PutOptions::default())
        .await?;
    other
        .put_text(context, KEY, "independent", PutOptions::default())
        .await
}

pub(super) async fn write(context: &Context, namespace: &Namespace) -> Result<()> {
    namespace
        .put_text(
            context,
            KEY,
            "expiring",
            PutOptions {
                expiration_ttl: Some(TTL_MS as f64 / 1000.0),
                metadata: Some(json!({"kind": "expiring"})),
                ..Default::default()
            },
        )
        .await
}

fn text(value: Option<ReadValue>) -> Result<Option<String>> {
    match value {
        Some(ReadValue::Text(value)) => Ok(Some(value)),
        None => Ok(None),
        _ => anyhow::bail!("expected a text KV value"),
    }
}

pub(super) async fn read(context: &Context, namespace: &Namespace) -> Result<serde_json::Value> {
    let point = namespace
        .get_with_metadata(context, KEY, ReadType::Text)
        .await?;
    let bulk = namespace
        .get_many(context, &[KEY.into(), CONTROL.into()], ReadType::Text)
        .await?
        .into_iter()
        .map(|(key, value)| Ok(json!([key, text(value)?])))
        .collect::<Result<Vec<_>>>()?;
    let listed = namespace
        .list(
            context,
            ListOptions {
                prefix: PREFIX.into(),
                ..Default::default()
            },
        )
        .await?;
    ensure!(listed.list_complete && listed.cursor.is_none());
    let listed: Vec<_> = listed
        .keys
        .into_iter()
        .map(|key| json!({"key": key.name, "expiration": key.expiration, "metadata": key.metadata}))
        .collect();
    Ok(
        json!({"point": text(point.value)?, "metadata": point.metadata, "bulk": bulk, "list": listed}),
    )
}

async fn assert_read(
    cluster: &ManagedCluster,
    voter: usize,
    operation: &str,
    expected: serde_json::Value,
) -> Result<()> {
    let (status, body) = public(cluster, voter, operation).await?;
    ensure!(
        status == 200 && serde_json::from_str::<serde_json::Value>(&body)? == expected,
        "{operation} on voter {voter}: {status} {body}, expected {expected}"
    );
    Ok(())
}

pub(super) async fn qualify() -> Result<()> {
    let (application, declared) = application(Arc::new(AtomicUsize::new(0)))?;
    let mut fixture = Fixture::with_namespaces(
        false,
        &["Counter", cellule::deploy::KV_CLASS],
        application,
        Arc::new(catalog_fault::Store::default()),
    )
    .await?;
    fixture.configuration = Some(declared);
    fixture.max_input_bytes = 16 * 1024;
    fixture.payloads = Some(PAYLOAD_LIMITS);
    // Keep the simulated jump small relative to leases while exercising the
    // same public TTL validation and storage path.
    fixture.cell_limits.kv.min_expiration_ttl_ms = TTL_MS;
    let domain = fixture.domain.clone();
    let start = domain
        .run(async {
            ClockSample {
                wall_ms: cellule::asyncrt::wall_ms(),
                running_from: Some(cellule::asyncrt::instant()),
            }
        })
        .await?;
    let clock = Arc::new(Mutex::new(start));
    let sample = clock.clone();
    fixture.wall_clock = Some(Arc::new(move || sample.lock().unwrap().now()));
    let mut cluster = match ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    )
    .await
    {
        Ok(cluster) => cluster,
        Err(error) => {
            domain.shutdown().await;
            return Err(error);
        }
    };
    let work = domain
        .run(async {
            let group = named_service::activate(&cluster, "kv-ttl-archive").await?;
            let leader = managed_fixture::leader(&cluster.hosts, group).await?;
            let ingress = (leader + 1) % 3;
            let other = (leader + 2) % 3;
            public_ok(&cluster, ingress, "TtlSeedControl").await?;

            let before = {
                let mut clock = clock.lock().unwrap();
                clock.wall_ms = clock.now();
                clock.running_from = None;
                clock.wall_ms
            };
            public_ok(&cluster, ingress, "TtlWrite").await?;
            let observed = admin(&cluster, json!({"op": "get", "key": KEY})).await?;
            let expires = observed["expiration"].as_i64().context("committed TTL")?;
            ensure!(
                observed["found"] == true && expires == before + TTL_MS,
                "relative TTL did not commit against the owned clock: {observed}"
            );

            let metadata = json!({"kind": "expiring"});
            let control_row = json!({"key": CONTROL, "expiration": null, "metadata": null});
            let independent = json!({
                "point": "independent", "metadata": null,
                "bulk": [[KEY, "independent"], [CONTROL, null]],
                "list": [{"key": KEY, "expiration": null, "metadata": null}],
            });
            let visible = json!({
                "point": "expiring", "metadata": metadata,
                "bulk": [[KEY, "expiring"], [CONTROL, "keep"]],
                "list": [
                    {"key": KEY, "expiration": expires.div_euclid(1000), "metadata": metadata},
                    control_row,
                ],
            });
            clock.lock().unwrap().wall_ms = expires - 1;
            assert_read(&cluster, other, "TtlRead", visible).await?;
            assert_read(&cluster, ingress, "TtlReadOther", independent.clone()).await?;

            clock.lock().unwrap().wall_ms = expires;
            assert_read(
                &cluster,
                other,
                "TtlRead",
                json!({
                    "point": null, "metadata": null,
                    "bulk": [[KEY, null], [CONTROL, "keep"]],
                    "list": [control_row],
                }),
            )
            .await?;
            assert_read(&cluster, ingress, "TtlReadOther", independent).await
        })
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    // Resume ticking from the last sample without jumping over node leases.
    let resumed = domain
        .run(async {
            clock
                .lock()
                .unwrap()
                .running_from
                .get_or_insert_with(cellule::asyncrt::instant);
        })
        .await
        .map_err(anyhow::Error::from);
    let joined = managed_fixture::close_group_nodes_with_groups(
        std::mem::take(&mut cluster.nodes),
        &cluster.hosts,
        2,
    )
    .await;
    domain.shutdown().await;
    work.and(resumed).and(joined)
}
