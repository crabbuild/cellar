// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Ordinary Rust callers exercise declared services provided by portable guests.

use anyhow::{ensure, Context as _, Result};
use cellule::{
    engine_api::{HttpResponse, RequestBody},
    native::web::{AbortController, AbortReason, AbortSignal},
    sdk::{consensus::*, http::Response, *},
};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

use super::{
    native,
    shared_cluster::{self, Cluster, Deployment, Ingress, TIMEOUT},
};
use tokio::{io::AsyncReadExt, net::TcpListener, sync::oneshot};

#[derive(Clone, Copy)]
#[allow(dead_code)] // Each adapter's test selects its own guest runtime.
pub enum Guest {
    Python,
    JavaScript,
}

impl Guest {
    fn marker(self) -> &'static str {
        match self {
            Self::Python => "cpython",
            Self::JavaScript => "javascript",
        }
    }
}

const CLASS: &str = "ServiceCaller";
const GROUP_BINDING: &str = "CALLERS";
const SERVICE: &str = "portable-named-service";
const ORIGIN_VAR: &str = "NAMED_SERVICE_ORIGIN";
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
    provider: Guest,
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
                ensure!(reply.headers == [("x-provider".into(), self.provider.marker().into())]);
                self.storage.put_json("recovered", &json!(true))?;
                return Ok(Output::Http(reply));
            };
            json_reply(&context, value)
        })
    }
}

fn caller(
    signal: AbortSignal,
    reason: AbortReason,
    provider: Guest,
) -> Result<Arc<dyn Application>> {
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
                provider,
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

struct Connection {
    entered: oneshot::Receiver<()>,
    closed: oneshot::Receiver<()>,
}

async fn hold_origin(
    listener: TcpListener,
    entered: oneshot::Sender<()>,
    closed: oneshot::Sender<()>,
) -> Result<()> {
    let (mut stream, _) = listener.accept().await?;
    let mut header = Vec::new();
    while !header.ends_with(b"\r\n\r\n") {
        ensure!(
            header.len() < 4096,
            "held origin request headers exceed fixture bound"
        );
        header.push(stream.read_u8().await?);
    }
    ensure!(
        header.starts_with(b"GET /held HTTP/1.1\r\n"),
        "unexpected held origin request"
    );
    entered
        .send(())
        .map_err(|_| anyhow::anyhow!("origin entry was not observed"))?;
    // The server sends no response. The guest dropping its pending fetch
    // must close the real transport, and must do so before recovery.
    let mut byte = [0];
    ensure!(
        stream.read(&mut byte).await? == 0,
        "held origin unexpectedly received a body"
    );
    closed
        .send(())
        .map_err(|_| anyhow::anyhow!("origin closure was not observed"))?;
    Ok(())
}

async fn exercise(
    cluster: &Cluster,
    abort: AbortController,
    reason: AbortReason,
    guest: Guest,
    mut connection: Option<Connection>,
) -> Result<()> {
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
    cellule::asyncrt::select_biased! {
        "reject a service reply that is ready before the abort";
        early = &mut pending => {
            let early = early?;
            anyhow::bail!("service answered before abort: {}: {}", early.status(), early.text().await?);
        },
        ready = async {
            if let Some(connection) = &mut connection {
                (&mut connection.entered).await.context("held guest did not reach the origin")?;
            }
            provider_state(&client, &provider, initial, held.clone()).await?;
            let checkpoint = read(&client, &state).await?;
            ensure!(checkpoint == json!({
                "checkpoint": "held", "abort": null, "recovered": null,
            }), "source checkpoint is not independently readable while the service is held: {checkpoint}");
            Ok::<_, anyhow::Error>(())
        } => ready?,
    }
    if let Some(connection) = &mut connection {
        ensure!(
            matches!(
                connection.closed.try_recv(),
                Err(oneshot::error::TryRecvError::Empty)
            ),
            "held origin connection closed before the caller aborted"
        );
    }
    abort.abort(Some(reason))?;
    let reply = pending.await?;
    let status = reply.status();
    let body = reply.text().await?;
    ensure!(status == 200, "caller returned {status}: {body}");
    ensure!(serde_json::from_str::<Value>(&body)? == json!({"cancelled": true}));
    if let Some(connection) = connection {
        connection
            .closed
            .await
            .context("held guest left its origin connection open")?;
    }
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
            == guest.marker()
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

pub async fn run(
    provider: Arc<dyn Application>,
    guest: Guest,
    ingress: Ingress,
    store: Option<Arc<dyn object_store::ObjectStore>>,
) -> Result<()> {
    let origin = match guest {
        Guest::Python => None,
        Guest::JavaScript => Some(TcpListener::bind("127.0.0.1:0").await?),
    };
    let origin_url = origin
        .as_ref()
        .map(|origin| {
            origin
                .local_addr()
                .map(|address| format!("http://{address}/held"))
        })
        .transpose()?;
    let abort = AbortController::new();
    let reason = AbortReason::error("named service caller stopped");
    let cluster = shared_cluster::start_configured(
        caller(abort.signal(), reason.clone(), guest)?,
        Deployment {
            class: CLASS,
            binding: GROUP_BINDING,
            vars: vec![],
            image: RaftImageStorage::Materialized,
            minimum: Durability::Quorum,
            ingress,
            store,
        },
        &[],
        |prepared| {
            prepared
                .graph
                .primary
                .services
                .push((SERVICE_BINDING.into(), SERVICE.into(), None));
            let mut deployment = native::fixture::graph(SERVICE, "", vec![]).primary;
            if let Some(url) = &origin_url {
                deployment
                    .options
                    .vars
                    .push((ORIGIN_VAR.into(), url.clone()));
            }
            prepared.graph.cohosted.push(deployment);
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
    let outcome = tokio::time::timeout(TIMEOUT, async {
        if let Some(origin) = origin {
            let (entered_tx, entered) = oneshot::channel();
            let (closed_tx, closed) = oneshot::channel();
            let connection = Connection { entered, closed };
            tokio::try_join!(
                hold_origin(origin, entered_tx, closed_tx),
                exercise(&cluster, abort, reason, guest, Some(connection)),
            )?;
            Ok(())
        } else {
            exercise(&cluster, abort, reason, guest, None).await
        }
    })
    .await
    .context("named service cancellation deadline")
    .and_then(|outcome| outcome);
    let closed = cluster.close().await;
    outcome?;
    closed
}
