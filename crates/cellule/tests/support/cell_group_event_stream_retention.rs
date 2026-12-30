// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Required consumers bound the committed broker's retention frontier.

use super::*;
use cellule::raft::hosting::RaftCellsOperator;
use serde_json::Value;
use std::collections::BTreeMap;

#[path = "cell_group_event_stream_retirement.rs"]
mod retirement;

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
            Some(failure)
                if matches!(
                    failure.code,
                    events::ErrorCode::DestinationDeleted | events::ErrorCode::InvalidCursor
                ) =>
            {
                Ok(json!({"error":failure.code.as_str()}))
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

async fn configure(
    cluster: &ManagedCluster,
    consumer: &CellHistory,
    sequence: &mut BTreeMap<String, u64>,
    definition: &events::Definition,
    operation: &str,
) -> Result<()> {
    let submitted = invoke(
        cluster,
        consumer,
        sequence,
        "RetentionConfigure",
        json!({"definition":definition,"operation":operation}),
    )
    .await;
    let (mut status, ambiguous) = match submitted {
        Ok(status) => (status, None),
        Err(error)
            if error
                .downcast_ref::<Arc<CellCommandError>>()
                .is_some_and(|error| error.ambiguous) =>
        {
            (Value::Null, Some(error))
        }
        Err(error) => return Err(error),
    };
    let mut observed_intent = ambiguous.is_none();
    let reconciled = cellule::asyncrt::timeout(Duration::from_secs(20), async {
        if status.is_null() {
            // The catalog may already own the original operation even when the
            // parent receipt cannot supply a result. Use observations only.
            status = invoke(cluster, consumer, sequence, "Configuration", Value::Null).await?;
        }
        loop {
            ensure!(
                status["resource"] == definition.resource.id,
                "configuration status belongs to a different resource: {status}"
            );
            if status["operation"] == operation {
                observed_intent = true;
                if status["state"] == "active" {
                    ensure!(
                        status["last_error"].is_null(),
                        "active configuration reports failure: {status}"
                    );
                    return Ok::<_, anyhow::Error>(());
                }
                ensure!(
                    status["state"] == "updating",
                    "unexpected configuration state: {status}"
                );
            } else {
                ensure!(
                    !observed_intent,
                    "configuration changed its original operation: {status}"
                );
            }
            // The catalog records failed attempts on the pending intent while
            // maintenance retains responsibility for the same operation.
            cellule::asyncrt::sleep(Duration::from_millis(50)).await;
            status = invoke(cluster, consumer, sequence, "Configuration", Value::Null).await?;
        }
    })
    .await;
    reconciled.with_context(|| {
        if let Some(error) = ambiguous {
            format!("original configuration operation was not confirmed: {status}; {error:#}")
        } else {
            format!("catalog and broker configuration did not agree: {status}")
        }
    })?
}

async fn recreate_subscription(
    cluster: &ManagedCluster,
    source: &CellHistory,
    consumer: &CellHistory,
    sequence: &mut BTreeMap<String, u64>,
    original: events::SubscriptionStatus,
    receipt: Value,
    cursors: (&str, Value),
) -> Result<(i64, Value)> {
    let (continuation, stale) = cursors;
    let mut replacement = retention_definition();
    replacement.revision += 1;
    // The broker requires at least one live required subscription. The
    // keeper starts at the retained tail and never reopens a pruned offset.
    replacement
        .subscriptions
        .push(events::SubscriptionDefinition {
            name: "retention-keeper".into(),
            start: events::Start::Latest,
            required: true,
        });
    configure(
        cluster,
        consumer,
        sequence,
        &replacement,
        "33333333333333333333333333333333",
    )
    .await?;
    let deletion = json!(events::Change {
        operation: "44444444444444444444444444444444".into(),
        expected: original.identity.clone(),
        action: events::ChangeAction::Delete { force: false },
        reason: "recreate the drained required subscription".into(),
    });
    let deleted = invoke(cluster, consumer, sequence, "Change", deletion.clone()).await?;
    let tombstone: events::LifecycleReceipt = serde_json::from_value(deleted.clone())?;
    ensure!(
        tombstone.state == "deleted"
            && tombstone.previous == original.identity
            && tombstone.current.generation != original.identity.generation
            && tombstone.checkpoint == 2
            && tombstone.skipped.is_none(),
        "deleting a drained subscription changed its history: {deleted}"
    );
    ensure!(
        invoke(cluster, consumer, sequence, "Change", deletion.clone()).await? == deleted,
        "exact deletion replay changed the receipt"
    );
    ensure!(
        invoke(cluster, consumer, sequence, "Ack", receipt.clone()).await? == "SubscriptionReset",
        "a retired subscription accepted its original Ack"
    );

    replacement.revision += 1;
    configure(
        cluster,
        consumer,
        sequence,
        &replacement,
        "55555555555555555555555555555555",
    )
    .await?;
    let current: events::SubscriptionStatus =
        serde_json::from_value(invoke(cluster, consumer, sequence, "Status", Value::Null).await?)?;
    ensure!(
        current.identity.name == original.identity.name
            && current.identity.resource == original.identity.resource
            && current.identity.id != original.identity.id
            && current.identity.generation != original.identity.generation
            && current.identity.generation != tombstone.current.generation
            && current.state == "active"
            && current.required
            && current.checkpoint == 2
            && current.earliest == 3
            && current.end == 3
            && current.lease.is_none(),
        "the new subscription did not start at the retained floor: {current:?}"
    );
    ensure!(
        invoke(cluster, consumer, sequence, PAGE, stale).await?
            == json!({"error":"CursorExpired","data":{"earliest":"3"}}),
        "subscription recreation reopened an already pruned cursor"
    );

    ensure!(
        invoke(
            cluster,
            source,
            sequence,
            "PublishS3",
            json!("after-recreation"),
        )
        .await?
            == 3
    );
    let event = cellule::asyncrt::timeout(Duration::from_secs(20), async {
        loop {
            let settlement = invoke(cluster, source, sequence, "Inspect", Value::Null).await?;
            if settlement["pending_rows"] == "0" {
                let page = invoke(
                    cluster,
                    consumer,
                    sequence,
                    PAGE,
                    json!({"cursor":continuation}),
                )
                .await?;
                ensure!(
                    page["earliest"] == 3
                        && page["end"] == 4
                        && page["records"]
                            .as_array()
                            .is_some_and(|records| records.len() == 1)
                        && page["records"][0]["offset"] == 3
                        && page["records"][0]["event"]["sequence"] == "3",
                    "a pre-deletion reader did not continue at the retained tail: {page}"
                );
                return Ok::<_, anyhow::Error>(page["records"][0]["bytes"].clone());
            }
            cellule::asyncrt::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("new event settled after subscription recreation")??;
    let delivery = invoke(
        cluster,
        consumer,
        sequence,
        "Consume",
        json!({"fetch":"66666666666666666666666666666666","ack":false,"max_records":1}),
    )
    .await?;
    ensure!(delivery["encoded"] == json!([event]) && delivery["effects"] == 3);
    ensure!(
        invoke(cluster, consumer, sequence, "Change", deletion).await? == deleted,
        "replaying the deletion targeted the recreated subscription"
    );
    ensure!(
        invoke(cluster, consumer, sequence, "Ack", receipt).await? == "SubscriptionReset",
        "the deleted subscription's receipt crossed into the new lease"
    );
    let live: events::SubscriptionStatus =
        serde_json::from_value(invoke(cluster, consumer, sequence, "Status", Value::Null).await?)?;
    ensure!(
        live.identity == current.identity
            && live.checkpoint == 2
            && live
                .lease
                .is_some_and(|lease| lease.first == 3 && lease.last == 3),
        "stale Ack changed the new subscription's checkpoint or lease"
    );
    ensure!(
        invoke(
            cluster,
            consumer,
            sequence,
            "Ack",
            delivery["receipt"].clone()
        )
        .await?
            == "Acknowledged"
    );
    let settled: events::SubscriptionStatus =
        serde_json::from_value(invoke(cluster, consumer, sequence, "Status", Value::Null).await?)?;
    ensure!(
        settled.identity == current.identity
            && settled.checkpoint == 3
            && settled.lease.is_none()
            && invoke(cluster, consumer, sequence, "Effects", Value::Null).await? == 3
    );
    Ok((replacement.revision, delivery["receipt"].clone()))
}

async fn move_service(cluster: &ManagedCluster, group: GroupHistory) -> Result<()> {
    let old = managed_fixture::leader(&cluster.hosts, group).await?;
    transfer_service(cluster, group, (old + 1) % cluster.hosts.len()).await
}

/// Lead `group` from the node that leads `with`.
async fn colocate_service(
    cluster: &ManagedCluster,
    group: GroupHistory,
    with: GroupHistory,
) -> Result<()> {
    let node = managed_fixture::leader(&cluster.hosts, with).await?;
    if managed_fixture::leader(&cluster.hosts, group).await? != node {
        transfer_service(cluster, group, node).await?;
    }
    ensure!(
        managed_fixture::leader(&cluster.hosts, with).await? == node,
        "the colocated service's peer changed leaders"
    );
    Ok(())
}

async fn transfer_service(
    cluster: &ManagedCluster,
    group: GroupHistory,
    successor: usize,
) -> Result<()> {
    let old = managed_fixture::leader(&cluster.hosts, group).await?;
    let member = MemberId::new(u64::try_from(successor)? + 1)?;
    let source = RaftCellsOperator::new(&cluster.hosts[old]).group(group)?;
    let target = RaftCellsOperator::new(&cluster.hosts[successor]).group(group)?;
    let previous = source.replication_status(TIMEOUT).await?;
    let transfer = LeadershipTransfer {
        target: member,
        expected_term: previous.term,
        expected_revision: previous.membership_revision,
    };
    let deadline = cellule::asyncrt::mono_ms().saturating_add(u64::try_from(TIMEOUT.as_millis())?);
    let remaining = || -> Result<Duration> {
        Ok(Duration::from_millis(
            deadline
                .checked_sub(cellule::asyncrt::mono_ms())
                .filter(|ms| *ms != 0)
                .context("EventStream service leader transfer admission deadline")?,
        ))
    };
    loop {
        match source.transfer_leadership(transfer, remaining()?).await {
            Ok(()) => break,
            // The owner refuses before any handoff starts while it applies,
            // repairs membership or waits for the target to catch up. Keep
            // the same fences and budget; never retry an unknown outcome.
            Err(RuntimeError::NotReady) => {
                cellule::asyncrt::sleep(Duration::from_millis(20).min(remaining()?)).await;
            }
            Err(error) => {
                return Err(
                    anyhow::Error::from(error).context("transfer the EventStream service leader")
                );
            }
        }
    }
    let membership = cellule::asyncrt::timeout(TIMEOUT, async {
        loop {
            let current = target.status().await?;
            if current.ready
                && current.leader == Some(member.get())
                && source.status().await?.leader == current.leader
            {
                return target
                    .quorum_membership(TIMEOUT)
                    .await
                    .map_err(anyhow::Error::from);
            }
            cellule::asyncrt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("the successor must serve the same EventStream RF3 group")??;
    ensure!(
        membership.configuration().voters == [1, 2, 3]
            && target.replication_status(TIMEOUT).await?.term > previous.term,
        "service leader transfer lost RF3 membership or kept the previous term"
    );
    Ok(())
}

async fn restart_after_committed_ack(
    cluster: &mut ManagedCluster,
    consumer: &CellHistory,
    cut: &ack_recovery::AckCut,
    fetch: &str,
    receipt: &Value,
) -> Result<()> {
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    let cell = cluster.hosts[leader].cell(consumer.clone())?;
    let contract = cell.contract("HoldAck")?;
    let input = serde_json::to_vec(&json!({"fetch":fetch,"ack":true,"max_records":1}))?;
    let original = ack_recovery::options(1, Durability::Quorum)?;
    let initial = cluster
        .hosts
        .iter()
        .map(|cells| RaftCellsOperator::new(cells).performance())
        .collect::<Vec<_>>();
    let parent = cut
        .hold(
            cell.command(&contract, input.clone(), original.clone())
                .boxed(),
        )
        .await?;
    ensure!(
        cut.receipt.lock().unwrap().as_deref() == receipt.as_str(),
        "committed Ack changed the original leased receipt"
    );
    let (joined, result) =
        futures_util::future::join(Box::pin(named_service::restart_reporting(cluster)), parent)
            .await;
    let closed = joined.context("restart after the committed retention Ack")?;
    let error = result
        .err()
        .context("held Ack parent returned business output")?;
    ensure!(error.command == original.id && error.ambiguous);
    ack_recovery::wait_for_settlement(cluster, &initial, Some(&closed)).await?;
    let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    let recovered = cluster.hosts[leader].cell(consumer.clone())?;
    binding_recovery::interrupted(&recovered, &recovered.contract("HoldAck")?, input, original)
        .await?;
    ensure!(
        cut.calls.load(Ordering::Acquire) == 1,
        "recovery replayed the consumer callback"
    );
    Ok(())
}

async fn exercise(cluster: &mut ManagedCluster, cut: &Arc<ack_recovery::AckCut>) -> Result<()> {
    let broker = named_service::activate_at(cluster, "retention-stream-archive", 0).await?;
    ensure!(broker != cluster.history);
    let catalog = named_service::activate_at(cluster, "retention-catalog-archive", 1).await?;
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
    let snapshot = cellule::asyncrt::timeout(Duration::from_secs(20), async {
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
            cellule::asyncrt::sleep(Duration::from_millis(50)).await;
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
    cellule::asyncrt::sleep(Duration::from_millis(u64::try_from(AGE_MS)? + 100)).await;
    let protected = invoke(cluster, &consumer, &mut sequence, PAGE, stale.clone()).await?;
    ensure!(
        protected == snapshot,
        "retention collected an unacknowledged record: {protected}"
    );
    move_service(cluster, broker).await?;
    let protected_after_transfer =
        invoke(cluster, &consumer, &mut sequence, PAGE, stale.clone()).await?;
    ensure!(
        protected_after_transfer == snapshot,
        "the new broker lost the protected, unacknowledged prefix"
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

    let second_fetch = "22222222222222222222222222222222";
    let second = invoke(
        cluster,
        &consumer,
        &mut sequence,
        "Consume",
        json!({"fetch":second_fetch,"ack":false,"max_records":1}),
    )
    .await?;
    ensure!(second["encoded"] == json!([second_record["bytes"]]) && second["effects"] == 2);
    let second_receipt = second["receipt"].clone();
    restart_after_committed_ack(cluster, &consumer, cut, second_fetch, &second_receipt).await?;
    activate(cluster).await?;

    let empty = invoke(cluster, &consumer, &mut sequence, PAGE, Value::Null).await?;
    ensure!(
        empty["earliest"] == 3 && empty["end"] == 3 && empty["records"] == json!([]),
        "retained restart restored pruned broker rows: {empty}"
    );
    let expired = invoke(cluster, &consumer, &mut sequence, PAGE, stale.clone()).await?;
    ensure!(expired == json!({"error":"CursorExpired","data":{"earliest":"3"}}));
    for (receipt, expected) in [
        (first_receipt, "Obsolete"),
        (second_receipt.clone(), "AlreadyAcknowledged"),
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
    let continuation = snapshot["next"].as_str().context("retained tail cursor")?;
    let (revision, last_ack) = recreate_subscription(
        cluster,
        source.history(),
        &consumer,
        &mut sequence,
        status,
        second_receipt,
        (continuation, stale),
    )
    .await?;
    seal_source(
        cluster,
        source.history(),
        &mut sequence,
        "99999999999999999999999999999999",
    )
    .await?;
    // The consumer's command and the catalog's ingress child then hold both of
    // that node's ordinary slots when ingress submits its broker command. A
    // remote broker reserves that child first, so the submission meets the full
    // source-node lane. Retirement must still answer within the consumer's
    // deadline.
    colocate_service(cluster, catalog, cluster.history).await?;
    let consumer_node = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
    if managed_fixture::leader(&cluster.hosts, broker).await? == consumer_node {
        move_service(cluster, broker).await?;
    }
    ensure!(
        managed_fixture::leader(&cluster.hosts, catalog).await? == consumer_node
            && managed_fixture::leader(&cluster.hosts, broker).await? != consumer_node,
        "retirement placement changed before the forced call"
    );
    retirement::qualify(
        cluster,
        (broker, catalog),
        &consumer,
        &mut sequence,
        revision,
        (continuation, last_ack.clone()),
    )
    .await?;
    recreate_stream(
        cluster,
        cut,
        &consumer,
        &mut sequence,
        continuation,
        last_ack,
    )
    .await
}

async fn recreate_stream(
    cluster: &mut ManagedCluster,
    cut: &Arc<ack_recovery::AckCut>,
    consumer: &CellHistory,
    sequence: &mut BTreeMap<String, u64>,
    old_cursor: &str,
    old_ack: Value,
) -> Result<()> {
    let successor = successor_definition();
    let (app, configuration) = application_for_selector(
        true,
        Some(cut.clone()),
        Some(retention_definition()),
        Some(successor.clone()),
    )?;
    app.validate_configuration(&configuration)?;
    for fixture in &mut cluster.fixtures {
        fixture.application = app.clone();
        fixture.event_streams = vec![successor.clone()];
    }
    named_service::restart(cluster)
        .await
        .context("retained restart with the selected successor")?;
    // Activation verifies that the catalog accepted the compiled successor
    // revision and digest. The public status confirms which resource was bound.
    activate(cluster).await?;
    let status = invoke(cluster, consumer, sequence, "Configuration", Value::Null).await?;
    ensure!(
        status["resource"] == successor.resource.id
            && status["state"] == "active"
            && status["last_error"].is_null(),
        "the named binding did not adopt the new resource: {status}"
    );
    let empty = invoke(cluster, consumer, sequence, PAGE, Value::Null).await?;
    ensure!(
        empty["earliest"] == 1 && empty["end"] == 1 && empty["records"] == json!([]),
        "the successor inherited retired broker data: {empty}"
    );
    ensure!(
        invoke(
            cluster,
            consumer,
            sequence,
            PAGE,
            json!({"cursor":old_cursor})
        )
        .await?
            == json!({"error":"InvalidCursor"})
    );
    ensure!(invoke(cluster, consumer, sequence, "Ack", old_ack).await? == "StaleReceipt");
    ensure!(invoke(cluster, consumer, sequence, "Effects", Value::Null).await? == 3);
    let message = "published to the successor";
    ensure!(invoke(cluster, consumer, sequence, "PublishS3", json!(message)).await? == 1);
    let page = cellule::asyncrt::timeout(Duration::from_secs(20), async {
        loop {
            let pending = invoke(cluster, consumer, sequence, "Inspect", Value::Null).await?;
            if pending["pending_rows"] == "0" {
                return invoke(cluster, consumer, sequence, PAGE, Value::Null).await;
            }
            cellule::asyncrt::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("successor publication settling")??;
    ensure!(
        page["earliest"] == 1
            && page["end"] == 2
            && page["records"][0]["event"]["payload"]["value"] == message,
        "the successor did not start its own publication history: {page}"
    );
    Ok(())
}

fn retention_definition() -> events::Definition {
    let mut definition = definition();
    definition.max_age_ms = AGE_MS;
    definition
}

fn successor_definition() -> events::Definition {
    let mut definition = retention_definition();
    definition.resource.id = "02020202020202020202020202020202".into();
    definition
}

async fn run(real: bool, rooted: bool) -> Result<()> {
    let store = Arc::new(if real {
        catalog_fault::Store::around(rustfs::store("event-stream-retention", rooted)?)
    } else {
        catalog_fault::Store::default()
    });
    let cut = Arc::new(ack_recovery::AckCut::default());
    let (app, configuration) = application_for_selector(
        true,
        Some(cut.clone()),
        Some(retention_definition()),
        Some(successor_definition()),
    )?;
    app.validate_configuration(&configuration)?;
    let definitions = [
        ("Counter", Durability::Quorum),
        (cellule::deploy::EVENT_STREAM_CLASS, Durability::S3),
        (cellule::deploy::EVENT_CATALOG_CLASS, Durability::S3),
    ]
    .into_iter()
    .map(|(name, minimum)| Ok((app.resolve_raft_class(name)?, minimum)))
    .collect::<Result<_>>()?;
    let mut fixture = Fixture::with_definition_policies(rooted, definitions, app, store).await?;
    fixture.configuration = Some(configuration);
    fixture.sql_workers = 1;
    fixture.max_input_bytes = 16 * 1024;
    fixture.directory_cache_bytes = Some(2 << 20);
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
        .run(Box::pin(exercise(&mut cluster, &cut)))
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
    ack_recovery::install_trace();
    for rooted in [false, true] {
        Box::pin(run(real, rooted))
            .await
            .with_context(|| format!("EventStream retention RustFS={real} extents={rooted}"))?;
    }
    Ok(())
}
