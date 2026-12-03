// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Required consumers bound the committed broker's retention frontier.

use super::*;
use serde_json::Value;
use std::collections::BTreeMap;

const AGE_MS: i64 = 500;
const PAGE: &str = "RetentionPage";

pub(super) async fn read_page(
    stream: &Stream<Order>,
    context: &Context,
    args: &Value,
) -> Result<Value> {
    let cursor = args["cursor"]
        .as_str()
        .map(events::Cursor::decode)
        .transpose()?;
    let options = events::ReadOptions {
        max_records: usize::try_from(args["limit"].as_u64().unwrap_or(2))?,
        ..Default::default()
    };
    match stream.read(context, cursor.as_ref(), options).await {
        Ok(page) => Ok(json!({
            "earliest":page.earliest, "end":page.end, "next":page.next.encode()?,
            "records":page.records.iter().map(|record|
                json!({"offset":record.offset,"bytes":hex::encode(record.encoded()),"event":&record.event})
            ).collect::<Vec<_>>(),
        })),
        Err(error) => match error.downcast_ref::<events::DeliveryError>() {
            Some(failure) if failure.code == events::ErrorCode::CursorExpired => {
                Ok(json!({"error":failure.code.as_str(),"data":failure.data}))
            }
            _ => Err(error),
        },
    }
}

async fn invoke(
    cluster: &ManagedCluster,
    history: &CellHistory,
    sequence: &mut BTreeMap<String, u64>,
    method: &str,
    input: Value,
) -> Result<Value> {
    let receipt = call(cluster, history, sequence, method, input).await?;
    Ok(serde_json::from_slice(&receipt.result)?)
}

async fn activate(cluster: &ManagedCluster) -> Result<()> {
    for (index, node) in cluster.nodes.iter().enumerate() {
        node.activate_event_resources()
            .await
            .with_context(|| format!("retention stream activation node={index}"))?;
    }
    Ok(())
}

async fn exercise(cluster: &mut ManagedCluster) -> Result<()> {
    named_service::activate_at(cluster, "retention-stream-archive", 0).await?;
    named_service::activate_at(cluster, "retention-catalog-archive", 1).await?;
    activate(cluster).await?;
    let source = CellHistory {
        cluster: cluster.history.cluster,
        namespace: cluster.history.namespace,
        cell: CellId::new("Counter:retention-source")?,
        incarnation: IncarnationId::new([232; 16])?,
    };
    let consumer = CellHistory {
        cell: CellId::new("Counter:retention-consumer")?,
        incarnation: IncarnationId::new([233; 16])?,
        ..source.clone()
    };
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    for (history, tag) in [(&source, 234), (&consumer, 235)] {
        cluster.hosts[leader]
            .cell(history.clone())?
            .enroll(
                CellEnrollmentRequest {
                    creation: ProposalId::new([tag; 16])?,
                    durability: Durability::Quorum,
                },
                TIMEOUT,
            )
            .await?;
    }
    let mut sequence = BTreeMap::new();
    let mut publications = Vec::new();
    for (count, text) in ["protected-first", "protected-second"]
        .into_iter()
        .enumerate()
    {
        let input = json!(text);
        let (receipt, options) =
            call_options(cluster, &source, &mut sequence, "PublishS3", input.clone()).await?;
        ensure!(
            receipt.durability == Durability::S3
                && serde_json::from_slice::<usize>(&receipt.result)? == count + 1
        );
        publications.push((input, receipt, options));
    }
    let snapshot = cellar::asyncrt::timeout(Duration::from_secs(20), async {
        loop {
            let pending = invoke(cluster, &source, &mut sequence, "Inspect", Value::Null).await?;
            if pending["pending_rows"] == "0" {
                let page = invoke(cluster, &consumer, &mut sequence, PAGE, Value::Null).await?;
                ensure!(
                    page["records"]
                        .as_array()
                        .is_some_and(|records| records.len() == 2),
                    "source settled before both records became visible: {page}"
                );
                return Ok::<_, anyhow::Error>(page);
            }
            cellar::asyncrt::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("retention source outbox settlement")??;
    ensure!(snapshot["earliest"] == 1 && snapshot["end"] == 3);
    let first_record = &snapshot["records"][0];
    let second_record = &snapshot["records"][1];
    ensure!(
        first_record["offset"] == 1
            && second_record["offset"] == 2
            && first_record["event"]["lane"] == second_record["event"]["lane"]
            && first_record["event"]["sequence"] == "1"
            && second_record["event"]["sequence"] == "2"
    );
    let first_page = invoke(cluster, &consumer, &mut sequence, PAGE, json!({"limit":1})).await?;
    ensure!(first_page["records"] == json!([first_record]));
    let continuation = first_page["next"].as_str().context("reader continuation")?;
    let mut stale = events::Cursor::decode(continuation)?;
    ensure!(stale.next == 2);
    stale.next = 1;
    let stale = json!({"cursor":stale.encode()?});

    let first_fetch =
        json!({"fetch":"11111111111111111111111111111111","ack":false,"max_records":1});
    let first = invoke(
        cluster,
        &consumer,
        &mut sequence,
        "Consume",
        first_fetch.clone(),
    )
    .await?;
    ensure!(first["encoded"] == json!([first_record["bytes"]]) && first["effects"] == 1);
    // Both records have aged beyond the declared limit. The active required
    // consumer and its lease still protect the entire unacknowledged prefix.
    cellar::asyncrt::sleep(Duration::from_millis(u64::try_from(AGE_MS)? + 100)).await;
    let protected = invoke(cluster, &consumer, &mut sequence, PAGE, stale.clone()).await?;
    ensure!(
        protected == snapshot,
        "retention collected an unacknowledged record: {protected}"
    );
    let held = invoke(cluster, &consumer, &mut sequence, "Consume", first_fetch).await?;
    ensure!(
        held == first,
        "held lease replay changed bytes, receipt or inbox effects"
    );

    let first_receipt = first["receipt"].clone();
    ensure!(
        invoke(
            cluster,
            &consumer,
            &mut sequence,
            "Ack",
            first_receipt.clone()
        )
        .await?
            == "Acknowledged"
    );
    let expired = invoke(cluster, &consumer, &mut sequence, PAGE, stale.clone()).await?;
    ensure!(
        expired == json!({"error":"CursorExpired","data":{"earliest":"2"}}),
        "stale cursor did not report the committed retention frontier: {expired}"
    );
    let resumed = invoke(
        cluster,
        &consumer,
        &mut sequence,
        PAGE,
        json!({"cursor":continuation}),
    )
    .await?;
    ensure!(
        resumed["earliest"] == 2
            && resumed["end"] == 3
            && resumed["records"] == json!([second_record]),
        "the acknowledged prefix was not the only reclaimed history: {resumed}"
    );
    ensure!(
        invoke(
            cluster,
            &consumer,
            &mut sequence,
            "Ack",
            first_receipt.clone()
        )
        .await?
            == "AlreadyAcknowledged"
    );

    let second = invoke(
        cluster,
        &consumer,
        &mut sequence,
        "Consume",
        json!({"fetch":"22222222222222222222222222222222","ack":false,"max_records":1}),
    )
    .await?;
    ensure!(second["encoded"] == json!([second_record["bytes"]]) && second["effects"] == 2);
    let second_receipt = second["receipt"].clone();
    ensure!(
        invoke(
            cluster,
            &consumer,
            &mut sequence,
            "Ack",
            second_receipt.clone()
        )
        .await?
            == "Acknowledged"
    );
    named_service::restart(cluster).await?;
    activate(cluster).await?;

    let empty = invoke(cluster, &consumer, &mut sequence, PAGE, Value::Null).await?;
    ensure!(
        empty["earliest"] == 3 && empty["end"] == 3 && empty["records"] == json!([]),
        "retained restart restored pruned broker rows: {empty}"
    );
    let expired = invoke(cluster, &consumer, &mut sequence, PAGE, stale).await?;
    ensure!(expired == json!({"error":"CursorExpired","data":{"earliest":"3"}}));
    for (receipt, expected) in [
        (first_receipt, "Obsolete"),
        (second_receipt, "AlreadyAcknowledged"),
    ] {
        ensure!(invoke(cluster, &consumer, &mut sequence, "Ack", receipt).await? == expected);
    }
    let status = invoke(cluster, &consumer, &mut sequence, "Status", Value::Null).await?;
    let status: events::SubscriptionStatus = serde_json::from_value(status)?;
    ensure!(status.checkpoint == 2 && status.lease.is_none());
    ensure!(invoke(cluster, &consumer, &mut sequence, "Effects", Value::Null).await? == 2);
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    let source = cluster.hosts[leader].cell(source)?;
    for (input, original, options) in publications {
        let repeated = source
            .command(
                &source.contract("PublishS3")?,
                serde_json::to_vec(&input)?,
                options,
            )
            .await?;
        ensure!(
            repeated.id == original.id
                && repeated.result == original.result
                && repeated.durability == Durability::S3
        );
    }
    let pending = invoke(
        cluster,
        source.history(),
        &mut sequence,
        "Inspect",
        Value::Null,
    )
    .await?;
    ensure!(
        pending["pending_rows"] == "0",
        "replayed source receipt opened another delivery"
    );
    Ok(())
}

async fn run(real: bool, rooted: bool) -> Result<()> {
    let store = Arc::new(if real {
        catalog_fault::Store::around(rustfs::store("event-stream-retention", rooted)?)
    } else {
        catalog_fault::Store::default()
    });
    let mut definition = definition();
    definition.max_age_ms = AGE_MS;
    let (app, configuration) = application_for_selector(false, None, Some(definition))?;
    app.validate_configuration(&configuration)?;
    let definitions = [
        ("Counter", Durability::Quorum),
        (cellar::deploy::EVENT_STREAM_CLASS, Durability::S3),
        (cellar::deploy::EVENT_CATALOG_CLASS, Durability::S3),
    ]
    .into_iter()
    .map(|(name, minimum)| Ok((app.resolve_raft_class(name)?, minimum)))
    .collect::<Result<_>>()?;
    let mut fixture = Fixture::with_definition_policies(rooted, definitions, app, store).await?;
    fixture.configuration = Some(configuration);
    fixture.sql_workers = 1;
    fixture.max_input_bytes = 16 * 1024;
    fixture.effects = Some(RaftEffectOptions {
        callback_timeout_ms: 5000,
        ..Default::default()
    });
    let domain = fixture.domain.clone();
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await?;
    let checked = domain
        .run(Box::pin(exercise(&mut cluster)))
        .await
        .map_err(anyhow::Error::from)
        .and_then(std::convert::identity);
    let joined = managed_fixture::close_group_nodes_with_groups(
        std::mem::take(&mut cluster.nodes),
        &cluster.hosts,
        3,
    )
    .await;
    if checked.is_err() || joined.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!(
                "retained EventStream retention disk: {}",
                root.keep().display()
            );
        }
    }
    domain.shutdown().await;
    checked.and(joined)
}

pub async fn qualify(real: bool) -> Result<()> {
    for rooted in [false, true] {
        Box::pin(run(real, rooted))
            .await
            .with_context(|| format!("EventStream retention RustFS={real} extents={rooted}"))?;
    }
    Ok(())
}
