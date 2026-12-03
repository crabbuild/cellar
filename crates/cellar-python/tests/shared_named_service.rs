// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

#![allow(clippy::disallowed_methods)]
#![recursion_limit = "256"]

use anyhow::{ensure, Context as _, Result};
use cellar::{
    engine_api::{HttpResponse, RequestBody},
    native::web::{AbortController, AbortReason, AbortSignal},
    sdk::{consensus::*, http::Response, *},
};
use cellar_python::{EventKind, Options, PythonRuntime, Source};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

#[path = "../../cellar-javascript/tests/support/native.rs"]
mod native;
#[path = "../../cellar/tests/support/cell_group_rustfs.rs"]
#[allow(dead_code)]
mod rustfs;
#[path = "support/shared_cases.rs"]
mod shared_cases;
#[path = "../../cellar-javascript/tests/support/shared_cluster.rs"]
#[allow(dead_code)]
mod shared_cluster;

use shared_cluster::{Cluster, Deployment, Ingress, TIMEOUT};

const DEV: &str = "python_shared_named_service_cancels_after_checkpoint";
const RUSTFS: &str = "rustfs_python_shared_named_service_cancels_after_checkpoint";
const CASES: [(&str, bool); 2] = [(DEV, false), (RUSTFS, true)];
const CLASS: &str = "ServiceCaller";
const GROUP_BINDING: &str = "CALLERS";
const SERVICE: &str = "python-named-service";
const SERVICE_BINDING: &str = "TARGET";
const BODY: &[u8] = &[0, 255, 128, 42];

fn request(method: &str, path: &str, body: &'static [u8]) -> Request {
    Request {
        method: method.into(),
        url: format!("http://service.test{path}"),
        headers: vec![("x-service".into(), "ordinary".into())],
        body: RequestBody::Bytes(body.into()),
        entrypoint: None,
    }
}

fn json_reply(context: &Context, value: Value) -> Result<Output> {
    Ok(Output::Http(
        Response::new(
            200,
            serde_json::to_vec(&value)?,
            vec![("content-type".into(), "application/json".into())],
        )
        .into_http(context)?,
    ))
}

struct ServiceCaller {
    storage: Storage,
    signal: AbortSignal,
    reason: AbortReason,
}

impl Cell for ServiceCaller {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            let Invocation::Fetch(incoming) = invocation else {
                anyhow::bail!("shared caller expects Fetch");
            };
            let value = if incoming.url.ends_with("/hold") {
                self.storage.put_json("checkpoint", &json!("held"))?;
                let error = context
                    .service(SERVICE_BINDING)?
                    .fetch_with_signal(&context, request("POST", "/hold", b""), self.signal.clone())
                    .await
                    .err()
                    .context("held service returned a response")?;
                ensure!(
                    error
                        .downcast_ref::<AbortReason>()
                        .is_some_and(|reason| reason.ptr_eq(&self.reason)),
                    "named service lost the caller's abort reason: {error:#}"
                );
                self.storage.put_json("abort", &json!("caller"))?;
                json!({"cancelled": true})
            } else if incoming.url.ends_with("/state") {
                json!({
                    "checkpoint": self.storage.get_json("checkpoint")?,
                    "abort": self.storage.get_json("abort")?,
                    "recovered": self.storage.get_json("recovered")?,
                })
            } else {
                ensure!(incoming.url.ends_with("/recover"));
                let reply = context
                    .service(SERVICE_BINDING)?
                    .fetch(&context, request("PATCH", "/recover", BODY))
                    .await?;
                ensure!(reply.status == 201 && reply.body == BODY);
                ensure!(reply.stream.is_none() && reply.websocket.is_none());
                ensure!(reply.headers == [("x-provider".into(), "cpython".into())]);
                self.storage.put_json("recovered", &json!(true))?;
                return Ok(Output::Http(reply));
            };
            json_reply(&context, value)
        })
    }
}

fn caller(signal: AbortSignal, reason: AbortReason) -> Result<Arc<dyn Application>> {
    let class = RaftClass::new(CLASS, 1, [80; 32])?
        .initializer([81; 32], |_, _| Ok(()))?
        .cell_fetch([82; 32])?;
    Ok(Arc::new(
        Registry::new(|context, invocation| {
            Box::pin(async move {
                let Invocation::Fetch(incoming) = invocation else {
                    anyhow::bail!("public ingress expects Fetch");
                };
                let reply: HttpResponse = if incoming.url.ends_with("/provider") {
                    context
                        .service(SERVICE_BINDING)?
                        .fetch(&context, request("GET", "/state", b""))
                        .await?
                } else {
                    // Axum can supply a request body stream even for an empty
                    // POST. Buffer it in this ingress turn before routing.
                    let method = incoming.method.clone();
                    let url = incoming.url.clone();
                    let headers = incoming.headers.clone();
                    let body = incoming.into_body_reader(&context)?.bytes(&context).await?;
                    context
                        .namespace(GROUP_BINDING)?
                        .get_by_name("source")
                        .fetch(
                            &context,
                            Request {
                                method,
                                url,
                                headers,
                                body: RequestBody::Bytes(body.into()),
                                entrypoint: None,
                            },
                        )
                        .await?
                };
                Ok(Output::Http(reply))
            })
        })
        .raft_cell(class, move |context, _| {
            Ok(Arc::new(ServiceCaller {
                storage: context.storage()?,
                signal: signal.clone(),
                reason: reason.clone(),
            }))
        })?,
    ))
}

async fn read(client: &reqwest::Client, url: &str) -> Result<Value> {
    let response = client.get(url).send().await?;
    let status = response.status();
    let body = response.text().await?;
    ensure!(status == 200, "{url} returned {status}: {body}");
    Ok(serde_json::from_str(&body)?)
}

async fn provider_state(
    client: &reqwest::Client,
    url: &str,
    first: Value,
    expected: Value,
) -> Result<()> {
    loop {
        let state = read(client, url).await?;
        if state == expected {
            return Ok(());
        }
        ensure!(state == first, "unexpected guest service state: {state}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn exercise(cluster: &Cluster, abort: AbortController, reason: AbortReason) -> Result<()> {
    let leader = cluster.leader().await?;
    let ingress = &cluster.urls[(leader + 1) % 3];
    let observer = &cluster.urls[(leader + 2) % 3];
    let provider = format!("{observer}/provider");
    let state = format!("{observer}/source/state");
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(TIMEOUT)
        .build()?;
    let initial = json!({"entered": 0, "cancelled": 0, "exited": 0, "recovered": 0});
    let held = json!({"entered": 1, "cancelled": 0, "exited": 0, "recovered": 0});
    let cancelled = json!({"entered": 1, "cancelled": 1, "exited": 1, "recovered": 0});
    ensure!(read(&client, &provider).await? == initial);
    ensure!(
        read(&client, &state).await?
            == json!({
                "checkpoint": null, "abort": null, "recovered": null,
            })
    );

    let pending = client.post(format!("{ingress}/source/hold")).send();
    tokio::pin!(pending);
    tokio::select! {
        biased;
        early = &mut pending => {
            let early = early?;
            anyhow::bail!("service answered before abort: {}: {}", early.status(), early.text().await?);
        },
        ready = async {
            provider_state(&client, &provider, initial, held.clone()).await?;
            let checkpoint = read(&client, &state).await?;
            ensure!(checkpoint == json!({
                "checkpoint": "held", "abort": null, "recovered": null,
            }), "source checkpoint is not independently readable while the service is held: {checkpoint}");
            Ok::<_, anyhow::Error>(())
        } => ready?,
    }
    abort.abort(Some(reason))?;
    let reply = pending.await?;
    let status = reply.status();
    let body = reply.text().await?;
    ensure!(status == 200, "caller returned {status}: {body}");
    ensure!(serde_json::from_str::<Value>(&body)? == json!({"cancelled": true}));
    provider_state(&client, &provider, held, cancelled).await?;
    ensure!(
        read(&client, &state).await?
            == json!({
                "checkpoint": "held", "abort": "caller", "recovered": null,
            })
    );

    let recovery = client
        .patch(format!("{observer}/source/recover"))
        .send()
        .await?;
    ensure!(recovery.status() == 201);
    ensure!(
        recovery
            .headers()
            .get("x-provider")
            .context("service response header")?
            == "cpython"
    );
    ensure!(recovery.bytes().await?.as_ref() == BODY);
    ensure!(
        read(&client, &state).await?
            == json!({
                "checkpoint": "held", "abort": "caller", "recovered": true,
            })
    );
    ensure!(
        read(&client, &provider).await?
            == json!({
                "entered": 1, "cancelled": 1, "exited": 1, "recovered": 1,
            })
    );
    Ok(())
}

async fn run(provider: Arc<dyn Application>, real_rustfs: bool) -> Result<()> {
    let store = real_rustfs
        .then(|| rustfs::store("python-named-service-cancel", false))
        .transpose()?;
    let abort = AbortController::new();
    let reason = AbortReason::error("named service caller stopped");
    let cluster = shared_cluster::start_configured(
        caller(abort.signal(), reason.clone())?,
        Deployment {
            class: CLASS,
            binding: GROUP_BINDING,
            vars: vec![],
            image: RaftImageStorage::Materialized,
            minimum: Durability::Quorum,
            ingress: Ingress::Axum,
            store,
        },
        &[],
        |prepared| {
            prepared
                .graph
                .primary
                .services
                .push((SERVICE_BINDING.into(), SERVICE.into(), None));
            prepared
                .graph
                .cohosted
                .push(native::fixture::graph(SERVICE, "", vec![]).primary);
            let provider = provider.clone();
            prepared.applications = std::mem::take(&mut prepared.applications).register(
                SERVICE,
                "test",
                move || Ok(provider.clone()),
            )?;
            Ok(())
        },
    )
    .await?;
    let outcome = tokio::time::timeout(TIMEOUT, exercise(&cluster, abort, reason))
        .await
        .context("named service cancellation deadline")
        .and_then(|outcome| outcome);
    let closed = cluster.close().await;
    outcome?;
    closed
}

fn qualify(case: &str) -> Result<()> {
    let real_rustfs = case == RUSTFS;
    let source = Source::new(
        include_str!("shared_named_service.py"),
        "shared_named_service.py",
    )
    .events([EventKind::Fetch]);
    // SAFETY: the fixture starts CPython once on its main thread.
    let report = unsafe {
        PythonRuntime::run(Options::default(), source, move |provider, _| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(8)
                .enable_all()
                .build()?
                .block_on(run(provider, real_rustfs))
        })
    }?;
    ensure!(
        report.complete(),
        "Python named service fixture did not join"
    );
    Ok(())
}

fn main() -> Result<()> {
    shared_cases::run_named(&CASES, qualify)
}
