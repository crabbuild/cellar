// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Terminal resource retirement preserves its exact receipt across owners.

use super::*;

pub(super) async fn qualify(
    cluster: &ManagedCluster,
    (broker, catalog): (GroupHistory, GroupHistory),
    consumer: &CellHistory,
    sequence: &mut BTreeMap<String, u64>,
    revision: i64,
    (cursor, ack): (&str, Value),
) -> Result<()> {
    let read = json!({"cursor":cursor});
    let retained = invoke(cluster, consumer, sequence, PAGE, read.clone()).await?;
    ensure!(
        retained["earliest"] == 3 && retained["end"] == 4 && retained["records"][0]["offset"] == 3,
        "the required keeper did not retain the third event: {retained}"
    );
    let coordinated = events::Retirement {
        operation: "77777777777777777777777777777777".into(),
        revision,
        reason: "coordinated retirement before the keeper drains".into(),
        mode: events::RetirementMode::Coordinated {
            procedure: "inspect the admitted producer and keeper".into(),
        },
    };
    ensure!(
        invoke(cluster, consumer, sequence, "Retire", json!(&coordinated)).await?
            == json!({"error":"PendingDelivery"})
    );
    ensure!(
        invoke(
            cluster,
            consumer,
            sequence,
            "RetirementStatus",
            json!(coordinated.operation)
        )
        .await?
            == json!({"error":"OperationUnknown"})
    );
    ensure!(invoke(cluster, consumer, sequence, PAGE, read.clone()).await? == retained);

    let forced = events::Retirement {
        operation: "88888888888888888888888888888888".into(),
        revision,
        reason: "exercise terminal retirement with one retained event".into(),
        mode: events::RetirementMode::Force {
            data_loss_acknowledgment: "discard the verified retained offset".into(),
        },
    };
    let started = invoke(cluster, consumer, sequence, "Retire", json!(&forced)).await?;
    ensure!(
        started["operation"] == forced.operation
            && started["resource"] == binding().resource.id
            && matches!(started["state"].as_str(), Some("retiring" | "deleted")),
        "retirement did not retain the original operation: {started}"
    );
    move_service(cluster, broker).await?;
    let operation = json!(&forced.operation);
    let terminal = cellule::asyncrt::timeout(Duration::from_secs(20), async {
        loop {
            let status = invoke(
                cluster,
                consumer,
                sequence,
                "RetirementStatus",
                operation.clone(),
            )
            .await?;
            ensure!(
                status["operation"] == forced.operation
                    && status["resource"] == started["resource"],
                "retirement retained the wrong operation: {status}"
            );
            if status["state"] == "deleted" {
                ensure!(status["last_error"].is_null(), "{status}");
                return Ok::<_, anyhow::Error>(status);
            }
            ensure!(status["state"] == "retiring", "{status}");
            cellule::asyncrt::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .context("retained broker cleanup did not reach terminal retirement")??;
    let status: events::RetirementStatus = serde_json::from_value(terminal.clone())?;
    ensure!(status
        .affected
        .is_some_and(|range| range.first == 3 && range.last == 3));

    move_service(cluster, catalog).await?;
    ensure!(invoke(cluster, consumer, sequence, "RetirementStatus", operation).await? == terminal);
    ensure!(invoke(cluster, consumer, sequence, "Retire", json!(&forced)).await? == terminal);
    let mut changed = forced;
    changed.reason.push_str(" with different input");
    ensure!(
        invoke(cluster, consumer, sequence, "Retire", json!(changed)).await?
            == json!({"error":"ConfigConflict"})
    );
    let mut reopen = retention_definition();
    reopen.revision = revision + 1;
    ensure!(
        invoke(
            cluster,
            consumer,
            sequence,
            "RetentionConfigure",
            json!({"definition":reopen,"operation":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}),
        )
        .await?
            == json!({"error":"DestinationDeleted"})
    );
    ensure!(
        invoke(cluster, consumer, sequence, PAGE, read).await?
            == json!({"error":"DestinationDeleted"})
    );
    ensure!(invoke(cluster, consumer, sequence, "Ack", ack).await? == "DestinationDeleted");
    ensure!(invoke(cluster, consumer, sequence, "Effects", Value::Null).await? == 3);
    Ok(())
}
