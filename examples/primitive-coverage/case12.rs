// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Native CG-17 case 12 workloads. The returned values are checked by the
//! runner against its own expectations.

use crate::configuration::Config;
use anyhow::{bail, ensure, Context as _, Result};
use cellar::bucket::Bucket;
use cellar::engine_api::RpcData;
use cellar::protocol::{asset_blob_key, AssetConfig, AssetEntry, AssetIndex, AssetManifestRef};
use cellar::sdk::{
    cache::MatchOptions,
    clone::StructuredValue,
    consensus::RaftClass,
    facets::{AbortError, Startup},
    html_rewriter::{ElementHandlers, HtmlRewriter},
    http::{Headers, Response},
    loader::WorkerCode,
    rpc::Lease,
    sockets::SocketOptions,
    streams::FixedLengthStream,
    AssetCache, AssetCacheOptions, AssetResolver, Cell, Context, HandlerFuture, Invocation, Output,
    Registry, Request,
};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{
    net::{Ipv4Addr, SocketAddrV4},
    sync::Arc,
};

#[path = "case12_codecs.rs"]
mod codecs;

pub const AUXILIARY: &str = "case12-auxiliary";
pub const FACET_STATE: &str = "case12-facet-state";
pub const CODECS: &str = "case12-codecs";
pub const ASSETS: &str = "CASE12_ASSETS";
pub const LOADER: &str = "CASE12_LOADER";
const FACET: &str = "Case12Facet";
const ASSET_PREFIX: &str = "primitive-case12";
const INDEX: &str = "assets.json";
const ASSET: &[u8] = b"shared fixture";
const SOCKET_PAYLOAD: &[u8] = b"case12 socket";

fn asset_manifest() -> Result<(String, Vec<u8>, AssetManifestRef)> {
    let file_sha = hex::encode(Sha256::digest(ASSET));
    let key = asset_blob_key(&file_sha).context("asset digest")?;
    let mut index = AssetIndex {
        schema_version: 1,
        config: AssetConfig {
            binding: Some(ASSETS.into()),
            ..Default::default()
        },
        ..Default::default()
    };
    index.entries.insert(
        "/fixture.txt".into(),
        AssetEntry {
            sha256: file_sha,
            bytes: ASSET.len() as u64,
            content_type: Some("text/plain".into()),
        },
    );
    let bytes = serde_json::to_vec(&index)?;
    let manifest = AssetManifestRef {
        index: INDEX.into(),
        sha256: hex::encode(Sha256::digest(&bytes)),
        file_count: 1,
        total_bytes: ASSET.len() as u64,
    };
    Ok((key, bytes, manifest))
}

pub async fn publish_assets(bucket: &Bucket) -> Result<()> {
    let (key, bytes, _) = asset_manifest()?;
    bucket.put(&key, ASSET.to_vec()).await?;
    bucket.put(&format!("{ASSET_PREFIX}/{INDEX}"), bytes).await
}

pub async fn load_assets(config: &Config) -> Result<AssetResolver> {
    let (_, _, manifest) = asset_manifest()?;
    let root = config.token.parent().context("voter disk")?;
    let cache = AssetCache::new(AssetCacheOptions::new(root.join("case12-assets")))?;
    AssetResolver::load(
        &config.bucket()?,
        ASSET_PREFIX,
        &manifest,
        false,
        None,
        &cache,
    )
    .await
}

pub fn register(class: RaftClass) -> Result<RaftClass, cellar::sdk::RegistrationError> {
    class
        .json_cell_rpc(AUXILIARY, Sha256::digest(AUXILIARY).into())?
        .json_cell_rpc(CODECS, Sha256::digest(CODECS).into())?
        .query(FACET_STATE, Sha256::digest(FACET_STATE).into(), |query, _| {
            let count = query.read_facet_database(&["lifecycle"], |child| {
                child.query_row("SELECT coalesce((SELECT n FROM alarm_firings WHERE id=1),0)", [], |row| row.get::<_, u64>(0))
            })?;
            Ok(serde_json::to_vec(&count)?)
        })?
        .facet_class(FACET, Sha256::digest(FACET).into(), |context, _| {
            context.storage()?.sql(
                "CREATE TABLE IF NOT EXISTS counter (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)",
                &[],
            )?;
            context.storage()?.sql("CREATE TABLE IF NOT EXISTS alarm_firings (id INTEGER PRIMARY KEY, n INTEGER NOT NULL)", &[])?;
            Ok(Arc::new(FacetCell))
        })
}

fn rpc(value: &Value) -> RpcData {
    RpcData::Json(value.to_string())
}

fn json_rpc(data: RpcData) -> Result<Value> {
    let RpcData::Json(data) = data else {
        bail!("expected JSON RPC result");
    };
    Ok(serde_json::from_str(&data)?)
}

struct FacetCell;

impl Cell for FacetCell {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let facet = context.facet().context("missing facet activation")?;
            ensure!(facet.depth == 1 && facet.id.to_json()? == "case12");
            let storage = context.storage()?;
            if let Invocation::Alarm { scheduled_ms } = invocation {
                ensure!(storage.get_alarm()?.is_none());
                let props = facet.props.to_json()?;
                ensure!(props["alarm_fixture"] == "from-factory");
                let count = storage
                    .get_json("alarm-count")?
                    .and_then(|v| v.as_u64())
                    .unwrap_or(0)
                    + 1;
                storage.put_json("alarm-count", &json!(count))?;
                storage.sql(
                    "INSERT INTO alarm_firings VALUES(1, 1) ON CONFLICT(id) DO UPDATE SET n=n+1",
                    &[],
                )?;
                storage.put_json("alarm-prop", &props["alarm_fixture"])?;
                if count == 1 {
                    storage.set_alarm(scheduled_ms + 100)?;
                }
                return Ok(Output::Done);
            }
            if let Invocation::Fetch(request) = invocation {
                ensure!(request.body.bytes() == b"request");
                storage.put_json("stream", &json!("entered"))?;
                let pipe = FixedLengthStream::new(5.0)?;
                let writer = pipe.writable.get_writer()?;
                let producer = context.clone();
                context.wait_until_byte_stream(&pipe.readable, async move {
                    producer
                        .write_stream_chunk(&writer, b"reply".to_vec())
                        .await?;
                    if request.url.ends_with("/failure") {
                        bail!("facet producer failed");
                    }
                    producer.storage()?.put_json("stream", &json!("complete"))?;
                    producer.finish_stream(&writer).await
                })?;
                let response = Response::from_byte_stream(200, &pipe.readable, &Headers::new())?;
                return Ok(Output::Http(response.into_http(&context)?));
            }
            let Invocation::CellRpc { method, args } = invocation else {
                bail!("expected facet RPC");
            };
            if method == "lease" {
                let RpcData::Leased { value, lease } = args else {
                    bail!("expected leased RPC input")
                };
                ensure!(!lease.is_closed() && json_rpc(*value)? == "input");
                return Ok(Output::Rpc(
                    rpc(&json!("leased")).with_lease(Lease::for_context(&context)?)?,
                ));
            }
            if method == "stream-status" {
                return Ok(Output::Rpc(rpc(&storage
                    .get_json("stream")?
                    .unwrap_or(Value::Null))));
            }
            match method.as_str() {
                "alarm-arm" => {
                    let due = json_rpc(args)?.as_i64().context("alarm deadline")?;
                    storage.set_alarm(due)?;
                    ensure!(storage.get_alarm()? == Some(due));
                    let rollback = storage.tx(|tx| {
                        tx.set_alarm(due + 100_000)?;
                        bail!("roll back replacement")
                    });
                    ensure!(matches!(rollback, Err::<(), _>(_)));
                    ensure!(storage.get_alarm()? == Some(due));
                    return Ok(Output::Rpc(rpc(&json!(due))));
                }
                "alarm-status" => {
                    return Ok(Output::Rpc(rpc(&json!({
                        "due": storage.get_alarm()?, "count": storage.get_json("alarm-count")?,
                        "prop": storage.get_json("alarm-prop")?,
                    }))))
                }
                "checkpoint-fail" => {
                    storage.put_json("checkpoint-marker", &json!("proven"))?;
                    storage.sync().await?;
                    storage.put_json("checkpoint-marker", &json!("discarded"))?;
                    bail!("roll back only the unproven child tail");
                }
                "checkpoint-status" => {
                    return Ok(Output::Rpc(rpc(&storage
                        .get_json("checkpoint-marker")?
                        .unwrap_or(Value::Null))))
                }
                "checkpoint-dirty" => {
                    storage.put_json("checkpoint-marker", &json!("private"))?;
                    ensure!(storage.sync().await.is_err());
                    bail!("roll back private child with dirty parent");
                }
                _ => (),
            }
            if method == "increment" {
                storage.sql(
                    "INSERT INTO counter VALUES(1, 1) ON CONFLICT(id) DO UPDATE SET n = n + 1",
                    &[],
                )?;
            } else {
                ensure!(method == "read", "unknown facet operation");
            }
            let (_, rows, _) = storage.sql("SELECT n FROM counter WHERE id = 1", &[])?;
            let count = rows
                .first()
                .and_then(|row| row.first())
                .and_then(Value::as_u64);
            Ok(Output::Rpc(rpc(&json!(count.unwrap_or(0)))))
        })
    }
}

async fn facet_session(context: &Context) -> Result<Value> {
    let child = facet_handle(context)?;
    let input = Lease::new();
    let output = child
        .rpc(
            context,
            "lease",
            rpc(&json!("input")).with_lease(input.clone())?,
        )
        .await?;
    let RpcData::Leased { value, lease } = output else {
        bail!("expected leased RPC output")
    };
    ensure!(json_rpc(*value)? == "leased" && !lease.is_closed() && !input.is_closed());
    context
        .facets()?
        .abort(context, "counter", StructuredValue::undefined())
        .await?;
    ensure!(lease.is_closed() && input.is_closed());
    let child = facet_handle(context)?;
    for route in ["/success", "/failure"] {
        let pipe = FixedLengthStream::new(7.0)?;
        let writer = pipe.writable.get_writer()?;
        let producer = context.clone();
        context.wait_until_byte_stream(&pipe.readable, async move {
            producer
                .write_stream_chunk(&writer, b"request".to_vec())
                .await?;
            producer.finish_stream(&writer).await
        })?;
        let request = Request::with_byte_stream(
            context,
            &format!("https://facet.invalid{route}"),
            "POST",
            &Headers::new(),
            &pipe.readable,
        )?;
        let response = child.fetch(context, request).await;
        if route == "/success" {
            ensure!(response?.body == b"reply");
        } else {
            ensure!(response.is_err(), "failed child stream committed");
        }
    }
    let child = facet_handle(context)?;
    let status = json_rpc(
        child
            .rpc(context, "stream-status", rpc(&Value::Null))
            .await?,
    )?;
    ensure!(
        status == "complete",
        "failed stream changed durable child: {status}"
    );
    Ok(json!(true))
}

fn facet_handle(context: &Context) -> Result<cellar::sdk::facets::Facet> {
    facet_handle_named(context, "counter", false)
}

fn facet_handle_named(
    context: &Context,
    name: &str,
    alarm: bool,
) -> Result<cellar::sdk::facets::Facet> {
    context.facets()?.get(context, name, move |context| {
        Box::pin(async move {
            let mut class = context.exported_cell_class(FACET)?;
            if alarm {
                class = class.with_props(&StructuredValue::from_json(
                    json!({"alarm_fixture": "from-factory"}),
                )?)?;
            }
            Ok(Startup {
                class,
                id: Some(StructuredValue::from_json(json!("case12"))?),
            })
        })
    })
}

async fn facet_lifecycle(context: &Context, operation: &str, input: &Value) -> Result<Value> {
    let child = facet_handle_named(context, "lifecycle", true)?;
    let storage = context.storage()?;
    match operation {
        "checkpoint-fail" | "checkpoint-dirty" => {
            if operation == "checkpoint-dirty" {
                storage.put_json("facet-parent-marker", &json!("private"))?;
            }
            let error = child
                .rpc(context, operation, rpc(&Value::Null))
                .await
                .err()
                .context("expected child to fail")?;
            ensure!(
                error
                    .to_string()
                    .contains(if operation == "checkpoint-fail" {
                        "roll back only the unproven child tail"
                    } else {
                        "roll back private child with dirty parent"
                    }),
                "unexpected child failure: {error:#}"
            );
            bail!("roll back enclosing parent");
        }
        "checkpoint-status" => Ok(json!({
            "child": json_rpc(child.rpc(context, operation, rpc(&Value::Null)).await?)?,
            "parent": storage.get_json("facet-parent-marker")?,
        })),
        "alarm-delete" => {
            context.facets()?.delete(context, "lifecycle").await?;
            Ok(json!(true))
        }
        _ => json_rpc(child.rpc(context, operation, rpc(&input["due"])).await?),
    }
}

async fn facet(context: &Context, operation: &str) -> Result<Value> {
    let facets = context.facets()?;
    let original = facet_handle(context)?;
    if operation == "facet-read" {
        return json_rpc(original.rpc(context, "read", rpc(&Value::Null)).await?);
    }
    let count = json_rpc(
        original
            .rpc(context, "increment", rpc(&Value::Null))
            .await?,
    )?;
    facets
        .abort(context, "counter", StructuredValue::undefined())
        .await?;
    let stale = original
        .rpc(context, "read", rpc(&Value::Null))
        .await
        .err()
        .context("aborted facet remained callable")?;
    ensure!(
        stale.is::<AbortError>(),
        "unexpected stale facet failure: {stale:#}"
    );
    let reopened = facet_handle(context)?;
    let retained = json_rpc(reopened.rpc(context, "read", rpc(&Value::Null)).await?)?;
    ensure!(count == retained, "facet abort lost its database");
    Ok(json!({"count": count, "stale": "AbortError", "reopened": retained}))
}

async fn cache(context: &Context, key: &str) -> Result<Value> {
    let key = format!("https://case12.invalid/{key}");
    let cache = context.caches().open("case12")?;
    let options = MatchOptions::default();
    ensure!(cache
        .match_request(context, key.as_str(), options)
        .await?
        .is_none());
    let mut response = Response::new(200, b"cache bytes".to_vec(), vec![]);
    cache.put(context, key.as_str(), &mut response).await?;
    ensure!(response.body_used());
    // Cellar's Cache adapter discards successful puts.
    let miss = cache
        .match_request(context, key.as_str(), options)
        .await?
        .is_none();
    let deleted = cache.delete(context, key.as_str(), options).await?;
    Ok(json!({"body_used": response.body_used(), "miss": miss, "deleted": deleted}))
}

async fn rewrite(context: &Context) -> Result<Value> {
    let rewrite = HtmlRewriter::new().on(
        "a",
        ElementHandlers::new().element(|_, element| {
            Box::pin(async move {
                ensure!(element.get_attribute("href")?.as_deref() == Some("old"));
                element.set_attribute("href", "new")
            })
        }),
    );
    let response = Response::new(
        200,
        b"<a href=\"old\">link</a>".to_vec(),
        vec![("content-type".into(), "text/html".into())],
    );
    let mut output = rewrite.transform(context, response)?;
    Ok(json!(String::from_utf8(output.bytes(context).await?)?))
}

async fn stream(context: &Context) -> Result<Value> {
    let pipe = FixedLengthStream::new(6.0)?;
    let writer = pipe.writable.get_writer()?;
    let producer = context.clone();
    context.wait_until_byte_stream(&pipe.readable, async move {
        producer
            .write_stream_chunk(&writer, b"abc".to_vec())
            .await?;
        producer
            .write_stream_chunk(&writer, b"def".to_vec())
            .await?;
        producer.finish_stream(&writer).await
    })?;
    let mut response = Response::from_byte_stream(200, &pipe.readable, &Headers::new())?;
    Ok(json!(String::from_utf8(response.bytes(context).await?)?))
}

async fn loader(context: &Context) -> Result<Value> {
    ensure!(context.loader("UNDECLARED").is_err());
    let worker = context.loader(LOADER)?.get(context, "case12", |_| {
        Box::pin(async {
            let child = Registry::new(|context, invocation| {
                Box::pin(async move {
                    ensure!(matches!(invocation, Invocation::Fetch(_)));
                    let environment = context
                        .loaded_environment()?
                        .context("loaded environment")?;
                    let body = serde_json::to_vec(&environment.to_json()?)?;
                    Ok(Output::Http(
                        Response::new(200, body, vec![]).into_http(&context)?,
                    ))
                })
            });
            let mut code = WorkerCode::new(Arc::new(child));
            code.environment = Some(StructuredValue::from_json(json!({"loaded": true}))?);
            Ok(code)
        })
    })?;
    let entry = worker.entrypoint("case12");
    let request = || Request {
        url: "https://case12.invalid/loader".into(),
        method: "GET".into(),
        headers: vec![],
        body: Vec::new().into(),
        entrypoint: None,
    };
    let result = entry.fetch(context, request()).await?;
    ensure!(result.status == 200 && result.stream.is_none());
    worker.dispose(context)?;
    ensure!(
        entry.fetch(context, request()).await.is_err(),
        "disposed load still served"
    );
    Ok(serde_json::from_slice(&result.body)?)
}

async fn assets(context: &Context) -> Result<Value> {
    ensure!(context.assets("UNDECLARED").is_err());
    let fetcher = context.assets(ASSETS)?;
    let response = fetcher
        .fetch_url(context, "https://case12.invalid/fixture.txt")
        .await?;
    ensure!(response.stream.is_none(), "expected buffered asset");
    Ok(json!({"status": response.status, "body": String::from_utf8(response.body)?}))
}

async fn socket(context: &Context, peer: Ipv4Addr, input: &Value) -> Result<Value> {
    let port = input["port"]
        .as_u64()
        .and_then(|port| u16::try_from(port).ok())
        .filter(|port| *port != 0)
        .context("socket probe port")?;
    let address = SocketAddrV4::new(peer, port).to_string();
    let socket = context.connect(address.as_str(), SocketOptions::default())?;
    ensure!(socket.opened().await?.remote_address.is_some());
    let writer = socket.writable.get_writer()?;
    writer.write(context, SOCKET_PAYLOAD.to_vec()).await?;
    writer.release_lock();
    let reader = socket.readable.get_reader()?;
    let mut result = Vec::new();
    while result.len() < SOCKET_PAYLOAD.len() {
        let chunk = reader.read(context).await?;
        ensure!(!chunk.is_empty() && chunk.len() <= SOCKET_PAYLOAD.len() - result.len());
        result.extend(chunk);
    }
    reader.release_lock();
    socket.close(context).await?;
    socket.closed().await?;
    Ok(json!(String::from_utf8(result)?))
}

async fn public_auxiliary(context: &Context, input: &Value) -> Result<Value> {
    let key = input["key"].as_str().context("cache key")?;
    ensure!(!key.is_empty() && key.len() <= 80 && key.bytes().all(|b| b.is_ascii_alphanumeric()));
    Ok(
        json!({"cache": cache(context, key).await?, "html": rewrite(context).await?, "stream": stream(context).await?}),
    )
}

pub async fn stateless(context: &Context, body: &[u8]) -> Result<Value> {
    ensure!(
        context.identity().is_none(),
        "public ingress must be stateless"
    );
    public_auxiliary(context, &serde_json::from_slice(body)?).await
}

pub async fn invoke(
    context: &Context,
    method: &str,
    input: &str,
    peer: Ipv4Addr,
) -> Result<Output> {
    let input = serde_json::from_str::<Value>(input)?;
    let result = if method == CODECS {
        codecs::exercise(input["text"].as_str().context("codec text")?)?
    } else {
        match input["step"].as_str() {
            Some("public") => public_auxiliary(context, &input).await?,
            Some("assets") => assets(context).await?,
            Some("loader") => loader(context).await?,
            Some("socket") => socket(context, peer, &input).await?,
            Some(operation @ ("facet-write" | "facet-read")) => facet(context, operation).await?,
            Some("facet-session") => facet_session(context).await?,
            Some(
                operation @ ("alarm-arm" | "alarm-status" | "alarm-delete" | "checkpoint-fail"
                | "checkpoint-dirty" | "checkpoint-status"),
            ) => facet_lifecycle(context, operation, &input).await?,
            _ => bail!("unknown auxiliary operation"),
        }
    };
    Ok(Output::Rpc(rpc(&result)))
}
