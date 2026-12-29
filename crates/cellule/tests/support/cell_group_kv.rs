// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Ordinary KV APIs, large immutable values and operator edits on managed RF3.
use super::*;
use cellule::raft::hosting::{CellGroupPayloadLimits, RaftCellsOperator};
use cellule::sdk::kv::{ListOptions, PutOptions, ReadType, ReadValue};

#[path = "cell_group_kv_cli.rs"]
mod cli;
#[path = "cell_group_kv_identified_put.rs"]
mod identified_put;
#[path = "cell_group_operator_ingress.rs"]
mod ingress;
#[path = "cell_group_kv_payload_archive.rs"]
mod payload_archive;
#[path = "cell_group_kv_payload_fault.rs"]
mod payload_fault;
#[path = "cell_group_kv_revisions.rs"]
mod revisions;
#[path = "cell_group_kv_stream.rs"]
mod streams;
#[path = "cell_group_kv_ttl.rs"]
mod ttl;

pub(super) async fn revision_scope(real_rustfs: bool) -> Result<()> {
    revisions::qualify(real_rustfs).await
}

pub(super) async fn ttl_clock_scope() -> Result<()> {
    revisions::qualify_clock().await
}

pub(super) async fn ttl_boundary() -> Result<()> {
    ttl::qualify().await
}

#[path = "cell_group_kv_inline_read.rs"]
mod inline_read;

const SCRIPT: &str = "kv-binding-service";
const NAMESPACE: &str = "shared/cache";
const PAYLOAD_LIMITS: CellGroupPayloadLimits = CellGroupPayloadLimits {
    max_operations: 2,
    max_retained_bytes: 600 * 1024 * 1024,
    max_payload_bytes: 64 * 1024 * 1024 + 4096,
    io_timeout: Duration::from_secs(10),
};

/// Restore injected outages before managed shutdown, including early errors.
struct StoreFault<'a> {
    flag: &'a std::sync::atomic::AtomicBool,
    previous: bool,
}

impl<'a> StoreFault<'a> {
    fn enable(flag: &'a std::sync::atomic::AtomicBool) -> Self {
        Self {
            flag,
            previous: flag.swap(true, Ordering::AcqRel),
        }
    }
}

impl Drop for StoreFault<'_> {
    fn drop(&mut self) {
        self.flag.store(self.previous, Ordering::Release);
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Coverage {
    Api,
    Chained,
    Preparation,
    Streaming,
    InlineRead,
    InlineReadBoundaries,
    PayloadRecovery,
    PayloadArchive(Durability),
    StreamDeadline,
    IngressDeadline,
}

impl Coverage {
    fn focused(self) -> bool {
        matches!(
            self,
            Self::Preparation
                | Self::Streaming
                | Self::InlineRead
                | Self::InlineReadBoundaries
                | Self::PayloadRecovery
                | Self::PayloadArchive(_)
                | Self::StreamDeadline
                | Self::IngressDeadline
        )
    }
}

fn preparations(cluster: &ManagedCluster, name: &str) -> Result<u64> {
    cluster.hosts.iter().try_fold(0_u64, |sum, host| {
        let snapshot = RaftCellsOperator::new(host).performance();
        ensure!(snapshot.available && !snapshot.saturated);
        let value = snapshot
            .counters
            .iter()
            .find(|counter| counter.name == name)
            .context("KV preparation performance counter")?
            .value;
        sum.checked_add(value)
            .context("KV preparation counter overflow")
    })
}

fn local_preparations(cluster: &ManagedCluster) -> Result<u64> {
    preparations(cluster, "cell_kv_local_payload_preparations")
}

struct Caller(Arc<AtomicUsize>, Storage);

async fn operation(context: &Context, method: &str) -> Result<serde_json::Value> {
    let namespace = context.kv("KV")?;
    match method {
        "ClockTtl" => {
            namespace
                .put_text(
                    context,
                    revisions::CLOCK_KEY,
                    "clock-value",
                    PutOptions {
                        expiration_ttl: Some(revisions::CLOCK_TTL_SECONDS as f64),
                        ..Default::default()
                    },
                )
                .await?;
        }
        "Contract" => kv_contract::basic(context, &namespace).await?,
        "Large" => kv_contract::large(context, &namespace).await?,
        "PublicLarge" => kv_contract::large(context, &context.kv("SIDE")?).await?,
        "ReplaceLarge" => {
            namespace
                .put_text(
                    context,
                    "large",
                    payload_archive::REPLACEMENT,
                    Default::default(),
                )
                .await?;
        }
        "ReadReplacement" => {
            let current = namespace.get(context, "large", ReadType::Text).await?;
            ensure!(
                matches!(current, Some(ReadValue::Text(value)) if value == payload_archive::REPLACEMENT)
            );
        }
        "StreamDeadline" => {
            streams::deadline(context).await?;
            streams::publication_deadline(context).await?;
        }
        "ReadLarge" | "ReadSideLarge" => {
            let binding = if method == "ReadLarge" {
                namespace
            } else {
                context.kv("SIDE")?
            };
            let Some(ReadValue::Bytes(value)) =
                binding.get(context, "large", ReadType::Bytes).await?
            else {
                anyhow::bail!("large KV value absent")
            };
            ensure!(value.len() == cellule_logic::kv::MAX_VALUE_BYTES);
            ensure!(value
                .iter()
                .enumerate()
                .all(|(index, byte)| *byte == (index % 251) as u8));
        }
        "Boundary" => {
            let value = vec![127; cellule_logic::kv::MAX_INLINE_VALUE_BYTES];
            namespace
                .put_bytes(
                    context,
                    "inline-boundary",
                    value.clone(),
                    PutOptions::default(),
                )
                .await?;
            let Some(ReadValue::Bytes(actual)) = namespace
                .get(context, "inline-boundary", ReadType::Bytes)
                .await?
            else {
                anyhow::bail!("inline boundary value absent")
            };
            ensure!(actual == value);
        }
        "ReadCliLarge" => {
            let Some(ReadValue::Bytes(value)) =
                namespace.get(context, "cli-large", ReadType::Bytes).await?
            else {
                anyhow::bail!("CLI value absent")
            };
            ensure!(value.len() == cellule_logic::kv::MAX_VALUE_BYTES);
            ensure!(value
                .iter()
                .enumerate()
                .all(|(index, byte)| *byte == ((index % 251) as u8 ^ 5)));
        }
        "Aggregate" => {
            let metadata = context
                .rpc_cell(
                    cellule::engine_api::kv_cell_scope(NAMESPACE, 0),
                    Some(format!("{NAMESPACE}/0")),
                    "__kvGet".into(),
                    cellule::application::encode_rpc(
                        &cellule::sdk::clone::StructuredValue::from_json(
                            json!([{"keys":["large"],"externalValues":true}]),
                        )?,
                    )?,
                )
                .await?;
            let metadata = cellule::application::decode_rpc_result(&metadata)?.to_json()?;
            let reference = metadata[0]["externalValue"]
                .as_str()
                .context("large value reference")?;
            for key in ["aggregate/a", "aggregate/b"] {
                let reply = context.rpc_cell(cellule::engine_api::kv_cell_scope(NAMESPACE, 0), Some(format!("{NAMESPACE}/0")), "__kvPut".into(),
                    cellule::application::encode_rpc(&cellule::sdk::clone::StructuredValue::from_json(json!([{"entries":[{"key":key,"externalValue":reference,"value":null,"tag":"bytes","metadata":null,"expiresAt":null}]}]))?)?).await?;
                cellule::application::decode_rpc_result(&reply)?;
            }
            let error = namespace
                .get_many(
                    context,
                    &["large".into(), "aggregate/a".into(), "aggregate/b".into()],
                    ReadType::Bytes,
                )
                .await
                .err()
                .context("compact references bypassed aggregate capacity")?;
            ensure!(
                error.to_string().contains("aggregate"),
                "bulk capacity refusal: {error:#}"
            );
        }
        "Unconfirmed" => {
            use sha2::Digest as _;
            let prepared = context.rpc_cell(cellule::engine_api::kv_cell_scope(NAMESPACE, 0), Some(format!("{NAMESPACE}/0")),
                "__kvPrepareWire".into(), cellule::application::encode_rpc(&cellule::sdk::clone::StructuredValue::from_json(
                    json!([{"digest":hex::encode(sha2::Sha256::digest(b"never-uploaded")),"length":14}]))?)?).await?;
            let encoded = cellule::application::decode_rpc_result(&prepared)?.to_json()?;
            let prepared: serde_json::Value =
                serde_json::from_str(encoded.as_str().context("prepared payload reference")?)?;
            for mode in ["pending", "asserted", "wrong-owner"] {
                let mut reference = prepared.clone();
                if mode != "pending" {
                    reference["published"] = json!(true);
                }
                if mode == "wrong-owner" {
                    reference["cell"] =
                        json!(cellule::engine_api::kv_cell_scope("shared/other-cache", 0));
                }
                let result = context.rpc_cell(cellule::engine_api::kv_cell_scope(NAMESPACE, 0), Some(format!("{NAMESPACE}/0")), "__kvPut".into(),
                    cellule::application::encode_rpc(&cellule::sdk::clone::StructuredValue::from_json(json!([{"entries":[{"key":"unconfirmed","externalValue":reference.to_string(),"value":null,"tag":"bytes","metadata":null,"expiresAt":null}]}]))?)?).await?;
                ensure!(
                    cellule::application::decode_rpc_result(&result).is_err(),
                    "caller supplied publication flag authorized a row: {mode}"
                );
                ensure!(namespace
                    .get(context, "unconfirmed", ReadType::Bytes)
                    .await?
                    .is_none());
            }
        }
        "Write" => {
            namespace
                .put_text(context, "warm", "quorum", PutOptions::default())
                .await?
        }
        "Read" => {
            ensure!(
                matches!(namespace.get(context, "warm", ReadType::Text).await?, Some(ReadValue::Text(value)) if value == "quorum")
            );
        }
        "List" => {
            let page = namespace
                .list(
                    context,
                    ListOptions {
                        prefix: "warm".into(),
                        ..Default::default()
                    },
                )
                .await?;
            ensure!(
                page.list_complete
                    && page.cursor.is_none()
                    && page.keys.len() == 1
                    && page.keys[0].name == "warm",
                "unexpected warm list: {page:?}"
            );
        }
        "SeedListPages" => {
            for key in ["page/α", "page/β", "page0"] {
                namespace
                    .put_text(
                        context,
                        key,
                        "value",
                        PutOptions {
                            metadata: Some(json!({"key": key})),
                            ..Default::default()
                        },
                    )
                    .await?;
            }
        }
        "ListPages" => {
            let mut options = ListOptions {
                prefix: "page/".into(),
                limit: Some(1),
                cursor: None,
            };
            for (key, complete) in [("page/α", false), ("page/β", true)] {
                let page = namespace.list(context, options.clone()).await?;
                ensure!(
                    page.list_complete == complete
                        && page.cursor.is_none() == complete
                        && page.keys.len() == 1
                        && page.keys[0].name == key
                        && page.keys[0].metadata == Some(json!({"key": key}))
                        && page.keys[0].expiration.is_none(),
                    "unexpected list page: {page:?}"
                );
                options.cursor = page.cursor;
            }
        }
        "ReadMetadata" => {
            let read = namespace
                .get_with_metadata(context, "page/α", ReadType::Text)
                .await?;
            ensure!(
                matches!(&read.value, Some(ReadValue::Text(value)) if value == "value")
                    && read.metadata == Some(json!({"key": "page/α"})),
                "unexpected KV value or metadata: {:?}",
                read.metadata
            );
        }
        "WriteRead" => {
            for value in ["one", "two"] {
                namespace
                    .put_text(context, "read-your-writes", value, PutOptions::default())
                    .await?;
                ensure!(
                    matches!(namespace.get(context, "read-your-writes", ReadType::Text).await?, Some(ReadValue::Text(read)) if read == value),
                    "a read missed its own callback's write of {value}"
                );
            }
        }
        "ReadBoundary" => {
            let Some(ReadValue::Bytes(actual)) = namespace
                .get(context, "inline-boundary", ReadType::Bytes)
                .await?
            else {
                anyhow::bail!("inline boundary value absent")
            };
            ensure!(actual == vec![127; cellule_logic::kv::MAX_INLINE_VALUE_BYTES]);
        }
        "ReadColdSide" => {
            ensure!(context
                .kv("SIDE")?
                .get(context, "cold", ReadType::Text)
                .await?
                .is_none());
        }
        "ClockRead" => return revisions::clock_read(context, &namespace).await,
        "RevisionSeedPrimary" => revisions::seed(context, &namespace, b'A').await?,
        "RevisionSeedOther" => revisions::seed(context, &context.kv("SIDE")?, b'B').await?,
        "RevisionReadPrimary" => return revisions::read(context, &namespace).await,
        "RevisionReadOther" => return revisions::read(context, &context.kv("SIDE")?).await,
        "TtlSeedControl" => ttl::seed_control(context, &namespace, &context.kv("SIDE")?).await?,
        "TtlWrite" => ttl::write(context, &namespace).await?,
        "TtlRead" => return ttl::read(context, &namespace).await,
        "TtlReadOther" => return ttl::read(context, &context.kv("SIDE")?).await,
        "Delete" => {
            namespace
                .delete_many(context, &["A/one".into(), "missing".into()])
                .await?;
            ensure!(namespace
                .get(context, "A/one", ReadType::Text)
                .await?
                .is_none());
        }
        "Isolation" => {
            let side = context.kv("SIDE")?;
            ensure!(side.get(context, "warm", ReadType::Text).await?.is_none());
            side.put_text(context, "warm", "other namespace", PutOptions::default())
                .await?;
            ensure!(
                matches!(namespace.get(context, "warm", ReadType::Text).await?, Some(ReadValue::Text(value)) if value == "quorum")
            );
        }
        "Refused" => {
            ensure!(context.kv("MISSING").is_err());
            for (method, args) in [
                ("__kvOperator", json!([{"op":"delete","keys":["warm"]}])),
                (
                    "__kvExternalInput",
                    json!([{"method":"__kvOperator","input":"forbidden"}]),
                ),
                (
                    "__kvExternalInput",
                    json!([{"method":"__kvPrepareWire","input":"forbidden"}]),
                ),
            ] {
                let result = context
                    .rpc_cell(
                        cellule::engine_api::kv_cell_scope(NAMESPACE, 0),
                        Some(format!("{NAMESPACE}/0")),
                        method.into(),
                        RpcData::Json(args.to_string()),
                    )
                    .await;
                let refused = match result {
                    Err(_) => true,
                    Ok(reply) => cellule::application::decode_rpc_result(&reply).is_err(),
                };
                ensure!(refused, "public KV tunneled private method {method}");
            }
            ensure!(context
                .rpc_cell(
                    cellule::engine_api::kv_cell_scope("undeclared", 0),
                    Some("undeclared/0".into()),
                    "__kvMetrics".into(),
                    RpcData::Json("[{\"now\":0}]".into())
                )
                .await
                .is_err());
        }
        _ => anyhow::bail!("unknown KV test operation {method}"),
    }
    Ok(json!(true))
}

impl Cell for Caller {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::CellRpc { method, args } = invocation else {
                anyhow::bail!("RPC required")
            };
            self.0.fetch_add(1, Ordering::AcqRel);
            let result = if method == "ContractPart" {
                let RpcData::Json(args) = args else {
                    anyhow::bail!("contract phase JSON required")
                };
                let part: String = serde_json::from_str(&args)?;
                kv_contract::phase(&context, &context.kv("KV")?, &part).await?;
                json!(true)
            } else if method == "ProofGuard" {
                self.1.put_json("proof-guard", &json!(true))?;
                operation(&context, "Boundary").await?
            } else {
                operation(&context, &method).await?
            };
            Ok(Output::Rpc(RpcData::Json(result.to_string())))
        })
    }
}

fn application(
    calls: Arc<AtomicUsize>,
) -> Result<(Arc<Registry>, cellule::engine_api::WorkerConfigOptions)> {
    let mut class = RaftClass::new("Counter", 1, [31; 32])?.initializer([32; 32], |_, _| Ok(()))?;
    for (index, method) in [
        "Contract",
        "Large",
        "ReadLarge",
        "Boundary",
        "Write",
        "Read",
        "Delete",
        "Isolation",
        "Refused",
        "ContractPart",
        "Unconfirmed",
        "Aggregate",
        "ProofGuard",
        "PublicLarge",
        "List",
        "ListPages",
        "ReadMetadata",
        "WriteRead",
        "ReadBoundary",
        "ReadColdSide",
        "ClockRead",
    ]
    .into_iter()
    .enumerate()
    {
        class = class.json_cell_rpc(method, [u8::try_from(index + 33)?; 32])?;
    }
    let application = Arc::new(
        Registry::new(|context, invocation| {
            Box::pin(async move {
                let Invocation::Fetch(request) = invocation else {
                    anyhow::bail!("HTTP required")
                };
                ensure!(context.identity().is_none());
                let method = request.url.rsplit('/').next().context("HTTP operation")?;
                let result = match method {
                    "IdentifiedPut" => identified_put::request(&context, request.body).await,
                    "IdentifiedHistory" => identified_put::history(&context).await,
                    _ => operation(&context, method).await,
                };
                let (status, body) = match result {
                    Ok(value) => (200, value.to_string().into_bytes()),
                    Err(error) => (503, format!("{error:#}").into_bytes()),
                };
                Ok(Output::Http(cellule::engine_api::HttpResponse {
                    status,
                    headers: vec![],
                    body,
                    stream: None,
                    websocket: None,
                    write_position: None,
                    observed_position: None,
                }))
            })
        })
        .raft_cell(class, move |context, _| {
            Ok(Arc::new(Caller(calls.clone(), context.storage()?)))
        })?,
    );
    let mut declared = configuration::options(SCRIPT);
    declared.do_classes = vec!["Counter".into(), cellule::deploy::KV_CLASS.into()];
    declared.kv_bindings = vec![
        ("KV".into(), NAMESPACE.into()),
        ("SIDE".into(), "shared/other-cache".into()),
    ];
    application.validate_deployment(&configuration::deployment(declared.clone()))?;
    Ok((application, declared))
}

async fn public(cluster: &ManagedCluster, node: usize, method: &str) -> Result<(u16, String)> {
    let start = cellule::asyncrt::mono_ms();
    let response = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(60))
        .build()?
        .post(format!(
            "http://{}/{method}",
            cluster.nodes[node].info().public_address
        ))
        .send()
        .await?;
    let status = response.status().as_u16();
    let body = response.text().await?;
    eprintln!(
        "public KV {method} node={node}: elapsed_ms={} status={status}",
        cellule::asyncrt::mono_ms() - start
    );
    Ok((status, body))
}

async fn public_ok(cluster: &ManagedCluster, node: usize, method: &str) -> Result<()> {
    let (status, body) = public(cluster, node, method).await?;
    ensure!(
        status == 200 && body == "true",
        "public KV {method}: {status}: {body}"
    );
    Ok(())
}

/// A stateful Counter cell: its SDK KV calls take the stateful binding paths.
struct StatefulSource {
    history: CellHistory,
    sequence: u64,
}

impl StatefulSource {
    async fn enroll(cluster: &ManagedCluster, name: &str, tag: u8) -> Result<Self> {
        let group = cluster.history;
        let namespace = cellule_native::cell_id::Namespace::new(
            "Counter",
            format!("cells:v1:{}:{SCRIPT}:Counter", SCRIPT.len()),
        );
        let history = CellHistory {
            cluster: group.cluster,
            namespace: group.namespace,
            cell: CellId::new(namespace.id_from_name(name).scope())?,
            incarnation: IncarnationId::new([tag; 16])?,
        };
        let leader = managed_fixture::leader(&cluster.hosts, group).await?;
        cluster.hosts[leader]
            .cell(history.clone())?
            .enroll(
                CellEnrollmentRequest {
                    creation: ProposalId::new([tag; 16])?,
                    durability: Durability::Quorum,
                },
                TIMEOUT,
            )
            .await
            .with_context(|| format!("enroll stateful KV source {name}"))?;
        Ok(Self {
            history,
            sequence: 0,
        })
    }

    /// Sends the next command under the cell's sequence contract. A reply, or a
    /// definite `Interrupted` of this command, uses up its number. Any other
    /// definite refusal did not commit, so the next command reuses the number.
    /// An ambiguous outcome may have committed, and only the identical command
    /// may resend its number, so the fixture stops there.
    async fn call(&mut self, cluster: &ManagedCluster, method: &str) -> Result<Vec<u8>> {
        let sequence = self.sequence + 1;
        let leader = managed_fixture::leader(&cluster.hosts, cluster.history).await?;
        let source = cluster.hosts[leader].cell(self.history.clone())?;
        let start = cellule::asyncrt::mono_ms();
        let reply = source
            .command(
                &source.contract(method)?,
                b"null".to_vec(),
                bindings::options(sequence, Durability::Quorum)?,
            )
            .await;
        eprintln!(
            "stateful KV {method}: elapsed_ms={} success={}",
            cellule::asyncrt::mono_ms() - start,
            reply.is_ok()
        );
        let error = match reply {
            Ok(reply) => {
                self.sequence = sequence;
                return Ok(reply.result);
            }
            Err(error) => error,
        };
        ensure!(
            !error.ambiguous,
            "stateful KV {method}: ambiguous outcome at sequence {sequence}: {error}"
        );
        // Only an interruption of this command commits its number, as in
        // `CellCommandError::proves_interruption`.
        if matches!(
            error.cause.refusal(),
            Some(CommandFailure::Interrupted { command, .. }) if *command == error.command
        ) {
            self.sequence = sequence;
        }
        Err(error).with_context(|| format!("stateful KV {method}"))
    }

    async fn ok(&mut self, cluster: &ManagedCluster, method: &str) -> Result<()> {
        let result = self.call(cluster, method).await?;
        ensure!(
            result == b"true",
            "stateful KV {method}: {}",
            String::from_utf8_lossy(&result)
        );
        Ok(())
    }
}

async fn admin(cluster: &ManagedCluster, body: serde_json::Value) -> Result<serde_json::Value> {
    admin_at(cluster, NAMESPACE, body).await
}

async fn admin_at(
    cluster: &ManagedCluster,
    namespace: &str,
    body: serde_json::Value,
) -> Result<serde_json::Value> {
    let info = cluster.nodes[0].info();
    let path = format!(
        "/runtime/{}?name={}",
        cellule::engine_api::kv_cell_scope(namespace, 0),
        url::form_urlencoded::byte_serialize(format!("{namespace}/0").as_bytes())
            .collect::<String>()
    );
    let payload = serde_json::to_vec(&body)?;
    let request = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT + Duration::from_secs(1))
        .build()?
        .post(format!("http://{}{path}", info.internal_address))
        .body(payload.clone());
    let auth = cellule::peer_auth::PeerAuth::new([11; 32], "kv-operator-fixture")?;
    let response = auth
        .sign(request, "POST", &path, &payload, &info.node)?
        .send()
        .await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status == 200, "KV operator: {status}: {body}");
    serde_json::from_str::<serde_json::Value>(&body)?["result"]
        .as_object()
        .cloned()
        .map(serde_json::Value::Object)
        .context("KV operator result")
}

async fn operator_contract(cluster: &ManagedCluster) -> Result<serde_json::Value> {
    let original = admin(cluster, json!({"op":"get","key":"warm"})).await?;
    let token = original["revision"].as_str().context("KV revision token")?;
    ensure!(
        token.starts_with("cg1:") && token.split(':').nth(1).map(str::len) == Some(64),
        "history-qualified revision: {original}"
    );
    let edit = |revision| json!({"op":"edit","key":"warm","condition":{"revision":revision},"value":"cXVvcnVt","tag":"bytes","metadata":"null","expiration_mode":{"mode":"never"}});
    ensure!(admin(cluster, edit(json!(token))).await?["ok"] == true);
    ensure!(admin(cluster, edit(json!(token))).await?["conflict"] == true);
    let current = admin(cluster, json!({"op":"get","key":"warm"})).await?;
    let (_, sequence) = current["revision"]
        .as_str()
        .context("current revision")?
        .rsplit_once(':')
        .context("revision sequence")?;
    let foreign = format!("cg1:{}:{sequence}", "01".repeat(32));
    ensure!(
        admin(cluster, edit(json!(foreign))).await?["conflict"] == true,
        "another logical history reused the same counter"
    );
    // Existing operator expiration has no minimum public TTL. Leave the cell
    // alone until due; storage metrics distinguish physical removal from reads
    // merely filtering an expired row.
    ensure!(admin(cluster, json!({"op":"edit","key":"autonomous-expiry","condition":{"revision":null},"value":"eA==","tag":"bytes","metadata":"null","expiration_mode":{"mode":"at","timestamp_ms":cellule::ownership_store::now_ms()+1500}})).await?["ok"] == true);
    let before = admin(cluster, json!({"op":"info"})).await?;
    cellule::asyncrt::sleep(Duration::from_millis(2100)).await;
    let after = admin(cluster, json!({"op":"info"})).await?;
    ensure!(
        after["stored"]
            .as_u64()
            .zip(before["stored"].as_u64())
            .is_some_and(|(after, before)| after + 1 == before),
        "KV alarm did not reclaim expired row: before={before} after={after}"
    );
    Ok(current["revision"].clone())
}

pub async fn qualify(real_rustfs: bool, external: bool) -> Result<()> {
    qualify_case(real_rustfs, external, Coverage::Api).await
}

pub async fn qualify_chained(real_rustfs: bool) -> Result<()> {
    qualify_case(real_rustfs, false, Coverage::Chained).await
}

pub async fn qualify_preparation() -> Result<()> {
    qualify_case(false, false, Coverage::Preparation).await
}

pub async fn qualify_cli_publication() -> Result<()> {
    qualify_case(true, false, Coverage::Preparation).await
}

pub async fn qualify_streaming() -> Result<()> {
    qualify_case(false, false, Coverage::Streaming).await
}

pub async fn qualify_inline_reads() -> Result<()> {
    qualify_case(false, true, Coverage::InlineRead).await
}

pub async fn qualify_inline_read_boundaries() -> Result<()> {
    qualify_case(false, true, Coverage::InlineReadBoundaries).await
}

pub async fn qualify_payload_recovery(real_rustfs: bool) -> Result<()> {
    qualify_case(real_rustfs, false, Coverage::PayloadRecovery).await
}

pub async fn qualify_payload_archive(real_rustfs: bool) -> Result<()> {
    let quorum = qualify_case(
        real_rustfs,
        false,
        Coverage::PayloadArchive(Durability::Quorum),
    )
    .await;
    let s3 = qualify_case(real_rustfs, false, Coverage::PayloadArchive(Durability::S3)).await;
    match (quorum, s3) {
        (Err(error), Err(s3)) => Err(error.context(format!("S3 older payload archive: {s3:#}"))),
        (quorum, s3) => quorum.and(s3),
    }
}

pub async fn qualify_stream_deadline(real_rustfs: bool) -> Result<()> {
    qualify_case(real_rustfs, false, Coverage::StreamDeadline).await
}

pub async fn qualify_ingress_deadline(real_rustfs: bool) -> Result<()> {
    qualify_case(real_rustfs, false, Coverage::IngressDeadline).await
}

fn payload_recovery_usage(cluster: &ManagedCluster, stage: &str) -> Result<()> {
    for (node, host) in cluster.hosts.iter().enumerate() {
        let usage = RaftCellsOperator::new(host)
            .resource_usage()
            .host
            .payloads
            .context("installed KV pool")?;
        eprintln!("KV payload recovery stage={stage} node={node} usage={usage:?}");
    }
    Ok(())
}

async fn qualify_case(real_rustfs: bool, external: bool, coverage: Coverage) -> Result<()> {
    if matches!(
        coverage,
        Coverage::PayloadRecovery | Coverage::PayloadArchive(_)
    ) {
        if let Ok(filter) = tracing_subscriber::EnvFilter::try_from_default_env() {
            let _ = tracing_subscriber::fmt()
                .with_env_filter(filter)
                .with_test_writer()
                .try_init();
        }
    }
    let mut failures = Vec::new();
    let kind = match coverage {
        Coverage::Preparation => "preparation",
        Coverage::PayloadRecovery => "payload refusal and read recovery",
        Coverage::PayloadArchive(Durability::Quorum) => "older payload archive minimum=Quorum",
        Coverage::PayloadArchive(Durability::S3) => "older payload archive minimum=S3",
        Coverage::StreamDeadline => "stream deadline",
        Coverage::IngressDeadline => "ingress deadline",
        _ => "binding",
    };
    for rooted in [false, true] {
        let result = async {
            let backend = real_rustfs
                .then(|| {
                    let scenario = match coverage {
                        Coverage::StreamDeadline => "kv-stream-deadline",
                        Coverage::PayloadRecovery => "kv-payload-recovery",
                        Coverage::PayloadArchive(Durability::Quorum) => {
                            "kv-payload-older-cut-quorum"
                        }
                        Coverage::PayloadArchive(Durability::S3) => "kv-payload-older-cut-s3",
                        _ if external => "kv-bindings-axum",
                        _ => "kv-bindings",
                    };
                    rustfs::StoreConfig::load(scenario, rooted)
                })
                .transpose()?;
            let store = if let Some(backend) = &backend {
                Arc::new(catalog_fault::Store::around(backend.open(None)?))
            } else {
                Arc::new(catalog_fault::Store::default())
            };
            if coverage == Coverage::Streaming {
                store
                    .cell_payload_chunk_bytes
                    .store(16 * 1024, Ordering::Release);
            }
            if coverage == Coverage::StreamDeadline {
                store.cell_payload_chunk_bytes.store(512, Ordering::Release);
            }
            let result = Box::pin(run(
                rooted,
                store.clone(),
                backend.as_ref(),
                external,
                coverage,
            ))
            .await;
            managed_fixture::memory::preserve_result(&store.inner, "kv-bindings", result).await
        }
        .await;
        match result {
            Ok(()) => {
                eprintln!("KV {kind} RustFS={real_rustfs} extents={rooted} Axum={external}: PASS")
            }
            Err(error) => {
                eprintln!("KV {kind} RustFS={real_rustfs} extents={rooted} Axum={external}: FAILED: {error:#}");
                failures.push(format!("extents={rooted}: {error:#}"));
            }
        }
    }
    ensure!(
        failures.is_empty(),
        "KV binding qualification: {}",
        failures.join("; ")
    );
    Ok(())
}

async fn run(
    rooted: bool,
    store: Arc<catalog_fault::Store>,
    backend: Option<&rustfs::StoreConfig>,
    external: bool,
    coverage: Coverage,
) -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let (application, declared) = application(calls.clone())?;
    let kv_minimum = match coverage {
        Coverage::InlineReadBoundaries => Some(Durability::S3),
        Coverage::PayloadArchive(minimum) => Some(minimum),
        _ => None,
    };
    let mut fixture = if let Some(minimum) = kv_minimum {
        Fixture::with_definition_policies(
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
        .await?
    } else {
        Fixture::with_namespaces(
            rooted,
            &["Counter", cellule::deploy::KV_CLASS],
            application,
            store,
        )
        .await?
    };
    fixture.configuration = Some(declared);
    let http = external.then(|| Arc::new(managed_fixture::http::Owner::default()));
    fixture.external_http = http.clone();
    fixture.sql_workers = 1;
    fixture.max_input_bytes = 16 * 1024;
    // The KV cell holds both lanes of the refused calls until recovery, the
    // unconfirmed call's lane, the fixed ingress stream and its own
    // maintenance client.
    fixture.max_client_identities = 5;
    fixture.payloads = Some(PAYLOAD_LIMITS);
    let domain = fixture.domain.clone();
    let started = async {
        let mut roots = Vec::new();
        for _ in 0..3 {
            let mut root = tempfile::Builder::new()
                .prefix("cellule-kv-bindings-")
                .tempdir()?;
            root.disable_cleanup(true);
            eprintln!("retained KV binding disk: {}", root.path().display());
            roots.push(root);
        }
        Box::pin(ManagedCluster::start_with_roots(fixture, roots)).await
    }
    .await;
    let mut cluster = match started {
        Ok(cluster) => cluster,
        Err(error) => {
            let closed = match http {
                Some(http) => http.close().await,
                None => Ok(()),
            };
            domain.shutdown().await;
            if let Err(close) = closed {
                return Err(error.context(format!("joining KV startup HTTP: {close:#}")));
            }
            return Err(error);
        }
    };
    let work = domain
        .run(async {
            let kv_group = named_service::activate(&cluster, "kv-archive").await?;
            let group = cluster.history;
            let leader = managed_fixture::leader(&cluster.hosts, group).await?;
            let kv_leader = managed_fixture::leader(&cluster.hosts, kv_group).await?;
            let target = (leader + 1) % 3;
            if kv_leader != target {
                let handle = RaftCellsOperator::new(&cluster.hosts[kv_leader]).group(kv_group)?;
                let status = handle.replication_status(TIMEOUT).await?;
                handle
                    .transfer_leadership(
                        LeadershipTransfer {
                            target: MemberId::new(target as u64 + 1)?,
                            expected_term: status.term,
                            expected_revision: status.membership_revision,
                        },
                        TIMEOUT,
                    )
                    .await?;
            }
            cellule::asyncrt::timeout(TIMEOUT, async {
                while managed_fixture::leader(&cluster.hosts, kv_group).await? != target {
                    cellule::asyncrt::sleep(Duration::from_millis(10)).await;
                }
                Ok::<_, anyhow::Error>(())
            })
            .await??;
            if !coverage.focused() {
            public_ok(&cluster, 0, "Contract").await?;
            public_ok(&cluster, 2, "Write").await?;
            public_ok(&cluster, 1, "Refused").await?;
            public_ok(&cluster, 0, "Unconfirmed").await?;
            public_ok(&cluster, 0, "Boundary").await?;
            if let Some(backend) = backend {
                cli::run(&cluster, backend).await?;
            }
            } else {
                public_ok(&cluster, leader, "Write").await?;
                if coverage == Coverage::PayloadRecovery {
                    // An unfulfilled wire preparation must not obstruct later
                    // reads after the payload provider has returned.
                    public_ok(&cluster, 0, "Unconfirmed").await?;
                }
            }
            if coverage == Coverage::StreamDeadline {
                public_ok(&cluster, 0, "StreamDeadline").await?;
                ensure!(cluster.fixtures[0].store.cell_payload_get_calls.load(Ordering::Acquire) > 0,
                    "stream deadline did not reach the payload reader");
                ensure!(cluster.fixtures[0].store.cell_payload_put_calls.load(Ordering::Acquire) == 1,
                    "stream deadline did not publish exactly one immutable candidate");
                return Ok(());
            }
            if coverage == Coverage::IngressDeadline {
                return ingress::qualify(&cluster).await;
            }
            if coverage == Coverage::InlineRead {
                return inline_read::qualify(&mut cluster, kv_group).await;
            }
            if coverage == Coverage::InlineReadBoundaries {
                return inline_read::qualify_boundaries(&mut cluster, kv_group).await;
            }
            let token = operator_contract(&cluster).await?;
            let namespace = cellule_native::cell_id::Namespace::new(
                "Counter",
                format!("cells:v1:{}:{SCRIPT}:Counter", SCRIPT.len()),
            );
            let history = CellHistory {
                cluster: group.cluster,
                namespace: group.namespace,
                cell: CellId::new(namespace.id_from_name("source").scope())?,
                incarnation: IncarnationId::new([51; 16])?,
            };
            let source = cluster.hosts[leader].cell(history.clone())?;
            source
                .enroll(
                    CellEnrollmentRequest {
                        creation: ProposalId::new([52; 16])?,
                        durability: Durability::Quorum,
                    },
                    TIMEOUT,
                )
                .await?;
            let mut sequence = 1;
            if coverage == Coverage::Api {
                for part in kv_contract::PARTS {
                    let mut options = bindings::options(sequence, Durability::Quorum)?;
                    options.timeout = Duration::from_secs(20);
                    let start = cellule::asyncrt::mono_ms();
                    let reply = source
                        .command(
                            &source.contract("ContractPart")?,
                            serde_json::to_vec(part)?,
                            options,
                        )
                        .await;
                    let reply = reply.with_context(|| format!("source KV contract phase {part}"))?;
                    eprintln!(
                        "source KV contract phase {part}: elapsed_ms={}",
                        cellule::asyncrt::mono_ms() - start
                    );
                    ensure!(reply.result == b"true");
                    sequence += 1;
                }
            }
            for method in [
                "Contract",
                "Boundary",
                "Large",
                "Aggregate",
                "Isolation",
                "Refused",
                "Unconfirmed",
                "Delete",
            ] {
                if (method == "Contract" && coverage != Coverage::Chained)
                    || (coverage.focused() && method != "Large") {
                    continue;
                }
                let mut options = bindings::options(sequence, Durability::Quorum)?;
                // Keep the predeclared compound-operation budget. Ordinary
                // read/write/replay calls below retain their five-second budget.
                options.timeout = Duration::from_secs(20);
                let puts_before = cluster.fixtures[0].store.cell_payload_put_calls.load(Ordering::Acquire);
                let bytes_before = cluster.fixtures[0].store.cell_payload_put_bytes.load(Ordering::Acquire);
                let preparations_before = local_preparations(&cluster)?;
                let start = cellule::asyncrt::mono_ms();
                let reply = source
                    .command(&source.contract(method)?, b"null".to_vec(), options)
                    .await
                    .with_context(|| format!("source KV {method}"))?;
                eprintln!(
                    "source KV {method}: elapsed_ms={}",
                    cellule::asyncrt::mono_ms() - start
                );
                ensure!(reply.result == b"true");
                if method == "Large" {
                    let puts = cluster.fixtures[0].store.cell_payload_put_calls.load(Ordering::Acquire)-puts_before;
                    let bytes = cluster.fixtures[0].store.cell_payload_put_bytes.load(Ordering::Acquire)-bytes_before;
                    ensure!(puts == 1 && bytes == cellule_logic::kv::MAX_VALUE_BYTES,
                        "large SDK put/get duplicated payload publication: calls={puts} bytes={bytes}");
                    eprintln!("large KV immutable publication: calls={puts} bytes={bytes}");
                    ensure!(local_preparations(&cluster)? == preparations_before + 1,
                        "warm SDK value still required a preparation command");
                }
                sequence += 1;
            }
            if matches!(coverage, Coverage::PayloadArchive(_)) {
                // A publisher can stop after observing corrupt or missing
                // bytes. Use a fresh fleet for the positive old-cut replay.
                let original = payload_fault::locate(&cluster).await?;
                // Seed the independent allocation through the SDK's compound
                // operation, so the replay starts with both payloads proven.
                let mut options = bindings::options(sequence, Durability::Quorum)?;
                options.timeout = Duration::from_secs(20);
                let duplicate = source
                    .command(&source.contract("PublicLarge")?, b"null".to_vec(), options)
                    .await
                    .context("seed the secondary namespace for older-cut replay")?;
                ensure!(duplicate.result == b"true");
                return Box::pin(payload_archive::qualify(&cluster, kv_group, &original)).await;
            }
            let original_payload = if coverage == Coverage::PayloadRecovery {
                Some(payload_fault::locate(&cluster).await?)
            } else {
                None
            };
            if let Some(backend) = backend.filter(|_| coverage != Coverage::PayloadRecovery) {
                let before = local_preparations(&cluster)?;
                let _observation = StoreFault::enable(&cluster.fixtures[0].store.observe_cell_payloads);
                cli::large(&cluster, backend).await?;
                ensure!(local_preparations(&cluster)? == before + 1,
                    "warm operator value still required a preparation command");
                public_ok(&cluster, 2, "ReadCliLarge").await?;
            }
            if coverage != Coverage::Streaming {
            // A locator from applied metadata cannot authorize external I/O.
            // The warm path must still wait for this source's new S3 proof.
            let proof_source = cluster.hosts[leader].cell(CellHistory {
                cluster: group.cluster,
                namespace: group.namespace,
                cell: CellId::new(namespace.id_from_name("payload-proof-source").scope())?,
                incarnation: IncarnationId::new([53; 16])?,
            })?;
            proof_source.enroll(CellEnrollmentRequest {
                creation: ProposalId::new([54; 16])?, durability: Durability::Quorum,
            }, TIMEOUT).await?;
            let preparation_before = local_preparations(&cluster)?;
            let puts_before = cluster.fixtures[0].store.cell_payload_put_calls.load(Ordering::Acquire);
            let denied_before = cluster.fixtures[0].store.denied_group_archive_writes.load(Ordering::Acquire);
            let proof_outage = StoreFault::enable(&cluster.fixtures[0].store.deny_group_archive_writes);
            let refused = proof_source.command(&proof_source.contract("ProofGuard")?,
                b"null".to_vec(), bindings::options(1, Durability::S3)?).await;
            let published = cluster.fixtures[0].store.cell_payload_put_calls.load(Ordering::Acquire);
            let denied = cluster.fixtures[0].store.denied_group_archive_writes.load(Ordering::Acquire);
            let preparations_after = local_preparations(&cluster);
            drop(proof_outage);
            ensure!(refused.is_err(), "unproved S3 source published a KV value");
            ensure!(preparations_after? == preparation_before + 1, "S3 guard did not reach warm preparation");
            ensure!(denied > denied_before, "S3 guard did not reach the actual archive adapter");
            ensure!(published == puts_before, "warm locator bypassed source publication proof");
            let cold_before = preparations(&cluster, "cell_kv_resolved_payload_preparations")?;
            let local_before = local_preparations(&cluster)?;
            public_ok(&cluster, 0, "PublicLarge").await?;
            let cold = preparations(&cluster, "cell_kv_resolved_payload_preparations")? - cold_before;
            let local = local_preparations(&cluster)? - local_before;
            ensure!(cold + local == 1, "public large value did not use one pending preparation");
            // Full conformance enrolled SIDE during Isolation; the focused
            // window deliberately leaves it cold and requires enrollment.
            if coverage == Coverage::Preparation {
                ensure!(cold == 1, "cold ingress bypassed its enrollment path");
            }
            ensure!(cluster.fixtures[0].store.cell_payload_put_calls.load(Ordering::Acquire) == puts_before + 1,
                "expired source upload started after restoring its archive provider");
            }
            if coverage.focused() && coverage != Coverage::PayloadRecovery {
                return Ok(());
            }
            let duplicate_options = bindings::options(sequence, Durability::Quorum)?;
            let duplicate = source
                .command(
                    &source.contract("Read")?,
                    b"null".to_vec(),
                    duplicate_options.clone(),
                )
                .await?;
            sequence += 1;
            named_service::restart(&mut cluster).await?;
            managed_fixture::leader(&cluster.hosts, kv_group).await?;
            let leader = managed_fixture::leader(&cluster.hosts, group).await?;
            let source = cluster.hosts[leader].cell(history)?;
            let before = calls.load(Ordering::Acquire);
            let replay = source
                .command(
                    &source.contract("Read")?,
                    b"null".to_vec(),
                    duplicate_options,
                )
                .await?;
            ensure!(
                replay.result == duplicate.result && calls.load(Ordering::Acquire) == before,
                "retained replay executed the parent again"
            );
            ensure!(admin(&cluster, json!({"op":"get","key":"warm"})).await?["revision"] == token);
            public_ok(&cluster, 2, "ReadLarge").await?;
            if coverage == Coverage::PayloadRecovery {
                payload_recovery_usage(&cluster, "before-outage")?;
            }
            let denied_payload = cluster.fixtures[0].store.denied_cell_payload_reads.load(Ordering::Acquire);
            let payload_outage = StoreFault::enable(&cluster.fixtures[0].store.deny_cell_payload_reads);
            let (status, body) = public(&cluster, 0, "ReadLarge").await?;
            drop(payload_outage);
            ensure!(status == 503 && body.contains("payload"), "unavailable external value became a miss/success: {status}: {body}");
            ensure!(cluster.fixtures[0].store.denied_cell_payload_reads.load(Ordering::Acquire) > denied_payload);
            if coverage == Coverage::PayloadRecovery {
                payload_recovery_usage(&cluster, "after-denial")?;
            }
            public_ok(&cluster, 2, "ReadLarge").await?;
            if let Some(original_payload) = original_payload {
                payload_fault::qualify(&cluster, &original_payload).await?;
                payload_recovery_usage(&cluster, "restored")?;
                return Ok(());
            }
            public_ok(&cluster, 1, "Read").await?;
            let denied = cluster.fixtures[0]
                .store
                .denied_group_archive_writes
                .load(Ordering::Acquire);
            let archive_fault = StoreFault::enable(&cluster.fixtures[0].store.deny_group_archive_writes);
            source
                .command(
                    &source.contract("Write")?,
                    b"null".to_vec(),
                    bindings::options(sequence, Durability::Quorum)?,
                )
                .await?;
            sequence += 1;
            public_ok(&cluster, 0, "Read").await?;
            let archive_outage = cellule::asyncrt::timeout(TIMEOUT, async {
                while cluster.fixtures[0]
                    .store
                    .denied_group_archive_writes
                    .load(Ordering::Acquire)
                    == denied
                {
                    cellule::asyncrt::sleep(Duration::from_millis(20)).await;
                }
            })
            .await;
            if archive_outage.is_err() {
                eprintln!("KV_ARCHIVE_OUTAGE_COUNTS {}", json!({
                    "before": denied,
                    "after": cluster.fixtures[0].store.denied_group_archive_writes.load(Ordering::Acquire),
                }));
                managed_fixture::diagnostics::record(&cluster, "kv-source-archive-outage").await;
                managed_fixture::diagnostics::record_parts(
                    &cluster.hosts,
                    &cluster.fixtures,
                    kv_group,
                    "kv-target-archive-outage",
                )
                .await;
            }
            archive_outage.context("archive outage did not reach the actual PUT adapter")?;
            drop(archive_fault);
            let stopped = cluster.nodes.split_off(1);
            managed_fixture::close_group_nodes_with_groups(stopped, &cluster.hosts[1..], 2).await?;
            cluster.hosts.truncate(1);
            for method in ["Write", "Read"] {
                let (status, body) = public(&cluster, 0, method).await?;
                ensure!(
                    status == 503,
                    "KV without quorum: {method}: {status}: {body}"
                );
            }
            let source = cluster.hosts[0].cell(source.history().clone())?;
            ensure!(source
                .command(
                    &source.contract("Write")?,
                    b"null".to_vec(),
                    bindings::options(sequence, Durability::Quorum)?
                )
                .await
                .is_err());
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
    let http_joined = match http {
        Some(http) => http.close().await,
        None => Ok(()),
    };
    domain.shutdown().await;
    // Foreground transfers and archive verification share the same bank. Only
    // joined host/domain shutdown establishes quiescence, including reader cleanup.
    let payloads_joined = (|| -> Result<()> {
        for host in &cluster.hosts {
            let usage = RaftCellsOperator::new(host)
                .resource_usage()
                .host
                .payloads
                .context("installed KV pool")?;
            ensure!(
                usage.operations == 0 && usage.retained_bytes == 0,
                "joined KV host leaked payload admission: {usage:?}"
            );
        }
        Ok(())
    })();
    for (owner, result) in [
        ("nodes-and-hosts", &joined),
        ("payloads", &payloads_joined),
        ("http", &http_joined),
    ] {
        if let Err(error) = result {
            eprintln!("KV_CLEANUP_FAILURE owner={owner}: {error:#}");
        }
    }
    work?;
    joined?;
    payloads_joined?;
    http_joined
}
