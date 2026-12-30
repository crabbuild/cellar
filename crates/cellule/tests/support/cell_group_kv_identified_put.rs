// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A stateless KV write keeps its original identity across a lost reply.
use super::*;
use cellule::raft::hosting::RaftCellsOperator;
use cellule::sdk::kv::PutIdentity;
use futures_util::TryStreamExt as _;
use serde::{Deserialize, Serialize};

const KEY: &str = "identified-write";

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Request {
    cluster: [u8; 16],
    namespace: [u8; 16],
    incarnation: [u8; 16],
    retry_until_ms: u64,
    text: String,
}

pub(super) async fn history(context: &Context) -> Result<serde_json::Value> {
    let history = context
        .kv("KV")?
        .raft_history(context)
        .await?
        .context("enrolled KV")?;
    Ok(json!({
        "cluster": history.cluster.bytes(),
        "namespace": history.namespace.bytes(),
        "incarnation": history.incarnation.bytes(),
    }))
}

pub(super) async fn request(
    context: &Context,
    body: cellule::engine_api::RequestBody,
) -> Result<serde_json::Value> {
    let bytes = context
        .take_body(body)?
        .try_concat()
        .await
        .map_err(anyhow::Error::msg)?;
    let request: Request = serde_json::from_slice(&bytes)?;
    let history = CellHistory {
        cluster: ClusterId::new(request.cluster)?,
        namespace: NamespaceId::new(request.namespace)?,
        cell: CellId::new(cellule::engine_api::kv_cell_scope(NAMESPACE, 0))?,
        incarnation: IncarnationId::new(request.incarnation)?,
    };
    let identity = PutIdentity::new(history, [113; 12], 1, request.retry_until_ms)?;
    context
        .kv("KV")?
        .put_text_with_identity(
            context,
            KEY,
            &request.text,
            PutOptions {
                expiration_ttl: Some(600.0),
                metadata: Some(json!({"once":true})),
                ..Default::default()
            },
            identity,
        )
        .await?;
    Ok(json!(true))
}

pub(super) async fn exercise(
    cluster: &ManagedCluster,
    group: GroupHistory,
    incarnation: IncarnationId,
) -> Result<()> {
    let leader = managed_fixture::leader(&cluster.hosts, group).await?;
    let (_, observed) = public(cluster, (leader + 1) % 3, "IdentifiedHistory").await?;
    ensure!(
        serde_json::from_str::<serde_json::Value>(&observed)?
            == json!({
                "cluster": group.cluster.bytes(), "namespace": group.namespace.bytes(), "incarnation": incarnation.bytes()
            })
    );
    let original = Request {
        cluster: group.cluster.bytes(),
        namespace: group.namespace.bytes(),
        incarnation: incarnation.bytes(),
        retry_until_ms: u64::try_from(cellule::asyncrt::wall_ms())? + 120_000,
        text: "one durable write".into(),
    };
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT + Duration::from_secs(2))
        .build()?;
    let send = |address, request: &Request| {
        client
            .post(format!("http://{address}/IdentifiedPut"))
            .json(request)
            .send()
    };
    let relay =
        crate::primitive_relay::Relay::start(cluster.nodes[leader].info().public_address).await?;
    relay.arm();
    ensure!(
        send(relay.address(), &original).await.is_err(),
        "relay delivered the lost response"
    );
    relay.settled(1)?;
    let first = admin(cluster, json!({"op":"get","key":KEY})).await?;
    ensure!(
        first["found"] == true
            && first["value"] == json!(original.text.as_bytes())
            && first["revision"].is_string()
            && first["expiration"].is_i64(),
        "lost reply did not leave the original value, revision and expiry: {first}"
    );

    let status = RaftCellsOperator::new(&cluster.hosts[leader])
        .group(group)?
        .replication_status(TIMEOUT)
        .await?;
    let next = (leader + 1) % 3;
    RaftCellsOperator::new(&cluster.hosts[leader])
        .group(group)?
        .transfer_leadership(
            LeadershipTransfer {
                target: MemberId::new(next as u64 + 1)?,
                expected_term: status.term,
                expected_revision: status.membership_revision,
            },
            TIMEOUT,
        )
        .await?;
    cellule::asyncrt::timeout(TIMEOUT, async {
        loop {
            if managed_fixture::leader(&cluster.hosts, group).await? == next {
                return Ok::<_, anyhow::Error>(());
            }
            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
        }
    })
    .await??;
    let endpoint = cluster.nodes[next].info().public_address;
    let response = send(endpoint, &original).await?;
    ensure!(
        response.status() == 200,
        "identified replay: {}",
        response.text().await?
    );
    for (changed, failure) in [
        (
            Request {
                text: "changed input".into(),
                ..original.clone()
            },
            "CommandConflict",
        ),
        (
            Request {
                retry_until_ms: original.retry_until_ms + 1,
                ..original.clone()
            },
            "CommandConflict",
        ),
        (
            Request {
                incarnation: [114; 16],
                ..original
            },
            "WrongIncarnation",
        ),
    ] {
        let response = send(endpoint, &changed).await?;
        let status = response.status();
        let body = response.text().await?;
        ensure!(
            status == 503
                && body.contains(failure)
                && (failure != "CommandConflict" || body.contains("ambiguous=false")),
            "expected {failure}, received {status}: {body}"
        );
    }
    ensure!(
        admin(cluster, json!({"op":"get","key":KEY})).await? == first,
        "replay changed revision, TTL or value"
    );
    Ok(())
}
