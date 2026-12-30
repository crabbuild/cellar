// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Durable transfer identity through real delivery, purge and retained restart.

use super::*;
use base64::Engine as _;
use cellule::raft::hosting::RaftCellsOperator;

async fn submit(cluster: &ManagedCluster, transfers: serde_json::Value) -> Result<(u16, String)> {
    let response = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT + Duration::from_secs(1))
        .build()?
        .post(format!(
            "http://{}/transfer",
            cluster.nodes[0].info().public_address
        ))
        .json(&json!([{ "transfers": transfers }]))
        .send()
        .await?;
    Ok((response.status().as_u16(), response.text().await?))
}

async fn accepted(
    cluster: &ManagedCluster,
    transfers: serde_json::Value,
    count: u64,
) -> Result<()> {
    let (status, body) = submit(cluster, transfers).await?;
    ensure!(status == 200, "Queue transfer refused: {status} {body}");
    let metrics: serde_json::Value = serde_json::from_str(&body)?;
    ensure!(
        metrics["backlogCount"].as_f64() == Some(count as f64),
        "transfer metrics: {metrics}"
    );
    Ok(())
}

async fn exercise(s: &mut Scenario) -> Result<()> {
    // Reach the transfer receipt through the ordinary producer and consumer;
    // the consumer retries until its configured dead-letter limit is reached.
    send(&s.cluster, QUEUE, &["deadfault".into()]).await?;
    s.empty(QUEUE).await?;
    let dead = admin(&s.cluster, DEAD, json!({"op":"peek"})).await?;
    let rows = dead["messages"].as_array().context("DLQ inspection rows")?;
    ensure!(
        rows.len() == 1,
        "ordinary delivery did not reach DLQ: {dead}"
    );
    let row = &rows[0];
    let bytes = base64::engine::general_purpose::STANDARD
        .decode(row["bodyBase64"].as_str().context("DLQ bytes")?)?;
    ensure!(bytes == b"deadfault");
    let transfer = json!({
        "transferId": row["provenance"]["transferId"].as_str().context("original transfer")?,
        "deadLetterSource": row["deadLetterSource"],
        "entry": {"id": row["id"], "body": bytes, "contentType": row["contentType"], "size": bytes.len()}
    });
    admin(&s.cluster, DEAD, json!({"op":"purge"})).await?;
    s.empty(DEAD).await?;
    archive_ready(&s.cluster, &[s.cluster.history, s.queue, s.dead]).await?;
    restart(&mut s.cluster).await?;
    ready(&s.cluster, &[s.cluster.history, s.queue, s.dead]).await?;
    // The message row is gone. Only its durable receipt can authorize replay.
    accepted(&s.cluster, json!([transfer.clone()]), 0).await?;
    for (field, value) in [
        ("body", json!([101, 101, 97, 100, 102, 97, 117, 108, 116])),
        ("contentType", json!("bytes")),
        ("id", json!("changed-message")),
    ] {
        let mut collision = transfer.clone();
        collision["entry"][field] = value;
        let (status, body) = submit(&s.cluster, json!([collision])).await?;
        ensure!(
            status == 409 && body.contains("collided"),
            "changed {field} did not return a settled conflict: {status} {body}"
        );
        s.empty(DEAD).await?;
    }
    let mut collision = transfer.clone();
    collision["deadLetterSource"] = json!("another-queue");
    let (status, body) = submit(&s.cluster, json!([collision.clone()])).await?;
    ensure!(
        status == 409 && body.contains("collided"),
        "changed provenance did not return a settled conflict: {body}"
    );

    let mut invalid = transfer.clone();
    invalid["entry"]["size"] = json!(2.5);
    let (status, body) = submit(&s.cluster, json!([invalid])).await?;
    ensure!(
        status == 409 && body.contains("size does not match"),
        "invalid size was not a settled refusal: {status} {body}"
    );
    s.empty(DEAD).await?;

    // A collision later in one batch must roll back both a preceding message
    // and its receipt, allowing that preceding transfer to be submitted again.
    let fresh = json!({"transferId":"fresh-transfer", "deadLetterSource":null,
        "entry":{"id":"fresh-message","body":[1,2,3],"contentType":"bytes","size":3}});
    let mut changed = fresh.clone();
    changed["entry"]["body"] = json!([1, 2, 4]);
    let (status, body) = submit(&s.cluster, json!([fresh.clone(), changed])).await?;
    ensure!(
        status == 409 && body.contains("collided"),
        "in-batch conflict was not settled: {status} {body}"
    );
    s.empty(DEAD).await?;
    let (status, body) = submit(&s.cluster, json!([fresh.clone(), collision])).await?;
    ensure!(
        status == 409 && body.contains("collided"),
        "mixed batch did not refuse: {body}"
    );
    s.empty(DEAD).await?;
    accepted(&s.cluster, json!([fresh.clone(), fresh.clone()]), 1).await?;
    admin(&s.cluster, DEAD, json!({"op":"purge"})).await?;
    accepted(&s.cluster, json!([fresh]), 0).await?;
    accepted(&s.cluster, json!([transfer]), 0).await?;
    Ok(())
}

const RECEIPT_RETENTION_MS: i64 = 20_000;

async fn exercise_receipt_expiry(s: &Scenario) -> Result<()> {
    let transfer = json!({
        "transferId":"horizon-transfer",
        "deadLetterSource":null,
        "entry":{"id":"horizon-message","body":[1,2,3],"contentType":"bytes","size":3}
    });
    let batch = json!([transfer.clone()]);
    let earliest_expiry = cellule::asyncrt::wall_ms() + RECEIPT_RETENTION_MS;
    accepted(&s.cluster, batch.clone(), 1).await?;
    let latest_expiry = cellule::asyncrt::wall_ms() + RECEIPT_RETENTION_MS;
    admin(&s.cluster, DEAD, json!({"op":"purge"})).await?;
    accepted(&s.cluster, batch.clone(), 0).await?;

    let mut changed = transfer;
    changed["entry"]["body"] = json!([1, 2, 4]);
    let (status, response) = submit(&s.cluster, json!([changed])).await?;
    ensure!(
        status == 409 && response.contains("collided"),
        "a changed transfer retained its original identity: {status} {response}"
    );
    s.empty(DEAD).await?;

    // In an empty destination the scheduler can sweep and complete in a
    // single commit. Observe that advance without issuing any Queue calls.
    let leader = managed_fixture::leader(&s.cluster.hosts, s.dead).await?;
    let group = RaftCellsOperator::new(&s.cluster.hosts[leader]).group(s.dead)?;
    let before = group.status().await?;
    ensure!(
        cellule::asyncrt::wall_ms() < earliest_expiry,
        "the pre-expiry controls missed the original receipt horizon"
    );
    let until_expiry = latest_expiry.saturating_sub(cellule::asyncrt::wall_ms());
    cellule::asyncrt::sleep(Duration::from_millis(u64::try_from(until_expiry.max(0))?)).await;
    cellule::asyncrt::timeout(TIMEOUT, async {
        loop {
            let after = group.status().await?;
            ensure!(
                after.term == before.term && after.leader == before.leader,
                "DLQ leadership changed during the idle receipt observation"
            );
            if after.ready && after.applied.index > before.applied.index {
                return Ok::<_, anyhow::Error>(());
            }
            cellule::asyncrt::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .context("destination receipt maintenance deadline")??;

    // Expired deduplication has ended. The same ID may publish a new message
    // exactly once while the newly written receipt stays live.
    accepted(&s.cluster, batch.clone(), 1).await?;
    accepted(&s.cluster, batch, 1).await?;
    let dead = admin(&s.cluster, DEAD, json!({"op":"peek"})).await?;
    let rows = dead["messages"]
        .as_array()
        .context("post-expiry DLQ rows")?;
    ensure!(
        rows.len() == 1
            && rows[0]["id"] == "horizon-message"
            && rows[0]["provenance"]["transferId"] == "horizon-transfer"
            && rows[0]["bodyBase64"] == "AQID",
        "retired transfer replay did not commit exactly the original payload: {dead}"
    );
    Ok(())
}

async fn exercise_bounded_redrive(s: &Scenario) -> Result<()> {
    admin(&s.cluster, QUEUE, json!({"op":"pause"})).await?;
    let bodies = (0..10_u8)
        .map(|index| (format!("message-{index}"), vec![index; 1700]))
        .collect::<Vec<_>>();
    // Each message fits the fixture's 16 KiB binding request, including the
    // probe's numeric-array encoding. The combined bodies alone exceed it.
    for (count, (id, body)) in bodies.iter().enumerate() {
        let batch = json!([{
            "transferId": format!("seed-{id}"),
            "deadLetterSource": QUEUE,
            "entry": {"id":id, "body":body, "contentType":"bytes", "size":body.len()},
        }]);
        accepted(&s.cluster, batch, count as u64 + 1).await?;
    }
    let result = admin(
        &s.cluster,
        DEAD,
        json!({"op":"redrive","limit":bodies.len()}),
    )
    .await?;
    ensure!(
        result["redriven"].as_u64() == Some(bodies.len() as u64),
        "redrive result: {result}"
    );
    s.empty(DEAD).await?;
    let restored = admin(&s.cluster, QUEUE, json!({"op":"peek","limit":bodies.len()})).await?;
    let rows = restored["messages"]
        .as_array()
        .context("redriven Queue rows")?;
    ensure!(rows.len() == bodies.len());
    let mut transfers = BTreeSet::new();
    for (id, expected) in &bodies {
        let row = rows
            .iter()
            .find(|row| row["id"].as_str() == Some(id.as_str()))
            .context("redriven identity")?;
        let payload = base64::engine::general_purpose::STANDARD
            .decode(row["bodyBase64"].as_str().context("redriven payload")?)?;
        ensure!(&payload == expected, "redrive changed {id} bytes");
        let transfer = row["provenance"]["transferId"]
            .as_str()
            .context("redrive transfer ID")?;
        ensure!(transfer != format!("seed-{id}") && transfers.insert(transfer));
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum TransferCase {
    Identity,
    Expiry,
    BoundedRedrive,
}

pub async fn qualify_receipt_expiry(real: bool, external: bool) -> Result<()> {
    qualify_scenario(real, external, TransferCase::Expiry).await
}

pub async fn qualify(real: bool, external: bool) -> Result<()> {
    qualify_scenario(real, external, TransferCase::Identity).await
}

pub async fn qualify_bounded_redrive(real: bool) -> Result<()> {
    qualify_scenario(real, false, TransferCase::BoundedRedrive).await
}

async fn qualify_scenario(real: bool, external: bool, case: TransferCase) -> Result<()> {
    let (prefix, label) = match (case, external) {
        (TransferCase::Expiry, true) => ("queue-transfer-horizon-axum", "HORIZON"),
        (TransferCase::Expiry, false) => ("queue-transfer-horizon-native", "HORIZON"),
        (TransferCase::Identity, true) => ("queue-transfer-axum", "IDENTITY"),
        (TransferCase::Identity, false) => ("queue-transfer-native", "IDENTITY"),
        (TransferCase::BoundedRedrive, _) => ("queue-bounded-redrive", "BOUNDED_REDRIVE"),
    };
    let expiry = matches!(case, TransferCase::Expiry);
    for rooted in [false, true] {
        let store = Arc::new(if real {
            catalog_fault::Store::around(rustfs::store(prefix, rooted)?)
        } else {
            catalog_fault::Store::default()
        });
        let mut s = Scenario::start(
            rooted,
            store,
            external,
            if expiry {
                5000
            } else {
                // The production callback budget exceeds the child route's
                // limit. Ordinary broker-to-DLQ dispatch must still settle.
                RaftEffectOptions::default().callback_timeout_ms
            },
            expiry.then_some(RECEIPT_RETENTION_MS),
            if matches!(case, TransferCase::BoundedRedrive) {
                4
            } else {
                2
            },
            Durability::Quorum.into(),
        )
        .await?;
        let domain = s.cluster.fixtures[0].domain.clone();
        let result = domain
            .run(async {
                match case {
                    TransferCase::Identity => exercise(&mut s).await,
                    TransferCase::Expiry => exercise_receipt_expiry(&s).await,
                    TransferCase::BoundedRedrive => exercise_bounded_redrive(&s).await,
                }
            })
            .await;
        let retain = !matches!(&result, Ok(Ok(())));
        let cleanup = s.close(retain).await;
        if let Err(error) = &cleanup {
            eprintln!("{prefix} cleanup: {error:#}");
        }
        result??;
        cleanup?;
        eprintln!(
            "QUEUE_TRANSFER_{label} realRustFS={real} extents={rooted} axum={external}: PASS"
        );
    }
    Ok(())
}
