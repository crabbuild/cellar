// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Invocation-owned streaming and socket capabilities shared by language adapters.
use crate::{
    failure::Validation,
    values::{self, field},
    Limits,
};
use anyhow::{bail, ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellule::engine_api::HttpResponse;
use cellule::sdk::{
    streams::{ByteReadable, ByteWriter, IdentityTransformStream},
    websocket::{Message, SocketEvent, Upgrade, WebSocket},
    Context, Invocation, InvocationAuthority, Output,
};
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::{
    collections::HashMap,
    future::Future,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, OnceLock,
    },
};
use tokio::sync::{oneshot, watch};

type Head = oneshot::Sender<Result<Output>>;

/// Capabilities are local to one invocation. Socket IDs cross as decimal strings;
/// every use still passes the native activation/turn checks.
#[derive(Default)]
pub struct Session {
    request_body: crate::request_body::Reader,
    authority: OnceLock<InvocationAuthority>,
    head: Mutex<Option<Head>>,
    pipe: Option<OnceLock<(ByteReadable, ByteWriter)>>,
    streaming: Mutex<bool>,
    body_started: AtomicBool,
    body_finished: AtomicBool,
    sockets: Mutex<HashMap<u64, WebSocket>>,
    upgrades: Mutex<HashMap<u64, Upgrade>>,
    responses: Mutex<ResponseSlots>,
    sequence: std::sync::atomic::AtomicU64,
}

#[derive(Default)]
struct ResponseSlots {
    pending: usize,
    live: HashMap<String, ResponseSlot>,
}

struct ResponseSlot {
    response: Option<HttpResponse>,
    cancelled: watch::Sender<()>,
    sse: bool,
}

/// Holds response admission while a backend call is in flight.
#[must_use]
pub(crate) struct ResponseReservation<'a> {
    session: &'a Session,
    pending: bool,
}

impl ResponseReservation<'_> {
    pub(crate) fn publish(
        self,
        context: &Context,
        response: HttpResponse,
        limits: &Limits,
    ) -> Result<Value> {
        self.session.check(context)?;
        self.retain(response, limits.max_body_bytes, false)
    }

    fn retain(mut self, mut response: HttpResponse, byte_limit: usize, sse: bool) -> Result<Value> {
        values::headers(&response.headers)?;
        if let Some(source) = response.stream.take() {
            response.stream = Some(crate::chunk_stream::bounded(source, byte_limit)?);
        }
        let mut slots = self.session.responses.lock().unwrap();
        let retained = slots.live.values().fold(0usize, |total, slot| {
            total.saturating_add(slot.response.as_ref().map_or(0, |value| value.body.len()))
        });
        ensure!(
            retained.saturating_add(response.body.len()) <= byte_limit,
            "response prefixes exceed body limit"
        );
        let id = self
            .session
            .sequence
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
            .to_string();
        let metadata = json!({"forward":id,"status":response.status,"headers":response.headers,"body":STANDARD.encode(&response.body),"stream":response.stream.is_some(),"websocket":!sse && response.websocket.is_some()});
        // Publish the live slot and retire the pending charge under the same lock.
        slots.live.insert(
            id,
            ResponseSlot {
                response: Some(response),
                cancelled: watch::channel(()).0,
                sse,
            },
        );
        slots.pending -= 1;
        self.pending = false;
        Ok(metadata)
    }
}

impl Drop for ResponseReservation<'_> {
    fn drop(&mut self) {
        if self.pending {
            self.session.responses.lock().unwrap().pending -= 1;
        }
    }
}

/// A pending read keeps its slot charged while polling the body outside the lock.
struct ResponseRead<'a> {
    session: &'a Session,
    id: &'a str,
    response: Option<HttpResponse>,
}

impl ResponseRead<'_> {
    fn restore(mut self) -> Result<()> {
        // The caller may have cancelled the capability after the pull returned.
        // Only an existing slot can receive the stream back.
        let mut responses = self.session.responses.lock().unwrap();
        let slot = responses
            .live
            .get_mut(self.id)
            .context("response reader cancelled")?;
        slot.response = self.response.take();
        Ok(())
    }
}

impl Drop for ResponseRead<'_> {
    fn drop(&mut self) {
        if self.response.is_some() {
            // A dropped or failed read cannot resume its stream. Release both
            // the body and its admission, even if the caller never cancels it.
            let retired = self.session.responses.lock().unwrap().live.remove(self.id);
            drop(retired);
        }
    }
}

/// Retain the language driver after an early response head. The native event
/// driver polls it with the same authority as the original handler. Dropping the
/// HTTP body cancels even a producer waiting on language-side I/O.
pub async fn serve<F, Fut>(context: &Context, make: F) -> Result<Output>
where
    F: FnOnce(Arc<Session>) -> Fut + Send + 'static,
    Fut: Future<Output = Result<Output>> + Send + 'static,
{
    serve_with_lifetime(context, make, false).await
}

/// Retain a Workers-compatible producer through native background work even if
/// its request or response consumer disconnects. Response writes still observe
/// their own backpressure/cancellation; independent background jobs may finish.
pub async fn serve_retained<F, Fut>(context: &Context, make: F) -> Result<Output>
where
    F: FnOnce(Arc<Session>) -> Fut + Send + 'static,
    Fut: Future<Output = Result<Output>> + Send + 'static,
{
    serve_with_lifetime(context, make, true).await
}

async fn serve_with_lifetime<F, Fut>(context: &Context, make: F, retained: bool) -> Result<Output>
where
    F: FnOnce(Arc<Session>) -> Fut + Send + 'static,
    Fut: Future<Output = Result<Output>> + Send + 'static,
{
    let (head, mut receive) = oneshot::channel();
    let owned = Arc::new(Session {
        head: Mutex::new(Some(head)),
        pipe: Some(OnceLock::new()),
        ..Default::default()
    });
    let session = owned.clone();
    let producer_context = context.clone();
    let mut driver = Box::pin(async move {
        struct Producer<'a>(&'a Session, bool);

        impl Drop for Producer<'_> {
            fn drop(&mut self) {
                if self.1 {
                    return;
                }
                if let Some((readable, _)) = self.0.pipe() {
                    readable.error(cellule::sdk::web::AbortReason::error(
                        "guest response producer failed or stopped",
                    ));
                }
            }
        }
        let mut producer = Producer(&owned, false);
        let result = make(owned.clone()).await;
        let head = owned.head.lock().unwrap().take();
        if let Some(head) = head {
            let _ = head.send(result);
        } else {
            result?;
        }
        if let Some((_, writer)) = owned
            .pipe()
            .filter(|_| !owned.body_finished.load(Ordering::Acquire))
        {
            if owned.body_started.load(Ordering::Acquire) {
                producer_context.finish_stream(writer).await?;
            } else {
                writer.close().await?;
            }
        }
        producer.1 = true;
        Ok(())
    });

    if retained {
        context.wait_until(driver)?;
        return receive.await.context("guest response producer stopped")?;
    }
    // Before the response head, poll SDK operations through the actual handler
    // future. Wrappers that pause/cancel that future must retain control. Only
    // a streaming response or upgrade transfers the remaining driver to the
    // native invocation's owned background work.
    let (result, completed) = cellule::asyncrt::select_biased! { "publish an early response before continuing its producer";
        head = &mut receive => (head.context("guest response producer stopped")?, false),
        result = &mut driver => {
            result?;
            (receive.await.context("guest response producer stopped")?, true)
        },
    };
    if !completed {
        // The consumer cannot disconnect before we hand off the head. Only
        // an early response needs a cancellation watcher and producer guard.
        // Upgrades also use this guard for joined work on a shared group.
        let (readable, writer) = session.open_pipe()?;
        let closed = writer.closed();
        context.wait_until_byte_stream(readable, async move {
            cellule::asyncrt::select_biased! { "disconnect revokes streaming invocation authority";
                _ = async {
                    // Producer EOF is distinct from consumer cancellation.
                    if closed.await.is_ok() {
                        std::future::pending::<()>().await;
                    }
                } => bail!("guest response consumer closed"),
                result = driver => result,
            }
        })?;
    }
    result
}

impl Session {
    fn pipe(&self) -> Option<&(ByteReadable, ByteWriter)> {
        self.pipe.as_ref()?.get()
    }

    fn open_pipe(&self) -> Result<&(ByteReadable, ByteWriter)> {
        let slot = self.pipe.as_ref().context("streaming requires fetch")?;
        if let Some(pipe) = slot.get() {
            return Ok(pipe);
        }
        let stream = IdentityTransformStream::new();
        let writer = stream.writable.get_writer()?;
        Ok(slot.get_or_init(|| (stream.readable, writer)))
    }

    /// Admit one native incoming body without consuming it. Per-read bounds,
    /// invocation checks and cancellation apply before every source pull.
    pub fn request(&self, context: &Context, request: cellule::sdk::Request) -> Result<Value> {
        self.check(context)?;
        values::headers(&request.headers)?;
        self.request_body
            .install(context.take_body(request.body)?)?;
        Ok(
            json!({"url":request.url,"method":request.method,"headers":request.headers,"body":"","body_stream":true}),
        )
    }

    fn check(&self, context: &Context) -> Result<()> {
        let candidate = context.invocation_authority()?;
        self.authority.get_or_init(|| candidate).check(context)
    }

    pub(crate) fn reserve_response(
        &self,
        context: &Context,
        limits: &Limits,
    ) -> Result<ResponseReservation<'_>> {
        self.check(context)?;
        self.reserve_response_slot(limits.max_batch_operations)
    }

    fn reserve_response_slot(&self, limit: usize) -> Result<ResponseReservation<'_>> {
        let mut slots = self.responses.lock().unwrap();
        ensure!(
            slots.live.len().saturating_add(slots.pending) < limit,
            Validation
        );
        slots.pending += 1;
        Ok(ResponseReservation {
            session: self,
            pending: true,
        })
    }

    fn start_response_read<'a>(
        &'a self,
        id: &'a str,
    ) -> Result<(ResponseRead<'a>, watch::Receiver<()>)> {
        let mut responses = self.responses.lock().unwrap();
        let slot = responses
            .live
            .get_mut(id)
            .context("unknown response capability")?;
        ensure!(!slot.sse, Validation);
        let mut response = slot
            .response
            .take()
            .context("response read already pending")?;
        // The initial prefix was already returned to the language reader.
        // Free it before another response can reuse its byte allowance.
        response.body = Vec::new();
        Ok((
            ResponseRead {
                session: self,
                id,
                response: Some(response),
            },
            slot.cancelled.subscribe(),
        ))
    }

    fn take_response(&self, id: &str, forward: bool) -> Result<(HttpResponse, bool)> {
        let mut responses = self.responses.lock().unwrap();
        let slot = responses
            .live
            .get(id)
            .context("unknown response capability")?;
        ensure!(forward || !slot.sse, Validation);
        let slot = responses.live.remove(id).unwrap();
        Ok((
            slot.response.context("response read already pending")?,
            slot.sse,
        ))
    }

    /// Publish a completed response while the original driver drains background
    /// work. A disconnected consumer does not revoke unrelated native jobs.
    pub fn publish(&self, output: Result<Output>) -> Result<()> {
        if let Some(head) = self.head.lock().unwrap().take() {
            let _ = head.send(output);
        } else {
            ensure!(
                matches!(output, Ok(Output::Done) | Err(_)),
                "response already published"
            );
            if output.is_err() {
                if let Some((readable, _)) = self.pipe() {
                    // Fail the body immediately while independent retained
                    // work drains under the original invocation authority.
                    readable.error(cellule::sdk::web::AbortReason::error(
                        "guest response producer failed",
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn streaming(&self) -> bool {
        *self.streaming.lock().unwrap()
    }

    pub fn output(&self, context: &Context, value: &Value) -> Result<Option<Output>> {
        self.check(context)?;
        if let Some(id) = value.get("forward").and_then(Value::as_str) {
            ensure!(!self.streaming(), "response already started");
            let headers: Option<Vec<(String, String)>> = value
                .get("headers")
                .map(|headers| serde_json::from_value(headers.clone()))
                .transpose()?;
            if let Some(headers) = &headers {
                values::headers(headers)?;
            }
            let (mut response, sse) = self.take_response(id, true)?;
            if let Some(headers) = headers {
                ensure!(!sse || headers == response.headers, Validation);
                response.headers = headers;
            }
            return Ok(Some(Output::Http(response)));
        }
        if self.streaming() {
            ensure!(
                value["streamed"] == true,
                "streaming handler returned another response"
            );
            return Ok(Some(Output::Done));
        }
        if let Some(id) = value.get("websocket") {
            let id = id.as_str().context("invalid socket capability")?.parse()?;
            let upgrade = self
                .upgrades
                .lock()
                .unwrap()
                .remove(&id)
                .context("unknown upgrade")?;
            let headers: Vec<(String, String)> = serde_json::from_value(value["headers"].clone())?;
            values::headers(&headers)?;
            return Ok(Some(Output::Http(upgrade.into_response(context, headers)?)));
        }
        Ok(None)
    }

    fn socket(&self, context: &Context, value: &Value) -> Result<WebSocket> {
        let id = field(value, "id")?.parse().context("invalid socket ID")?;
        if let Some(socket) = self.sockets.lock().unwrap().get(&id) {
            return Ok(socket.clone());
        }
        context.websocket(id)
    }

    pub async fn execute(
        &self,
        context: &Context,
        name: &str,
        value: Value,
        limits: &Limits,
    ) -> Result<Value> {
        self.check(context)?;
        values::check_depth(&value).context(Validation)?;
        let result = self.execute_inner(context, name, value, limits).await;
        self.check(context)?;
        result
    }

    async fn execute_inner(
        &self,
        context: &Context,
        name: &str,
        value: Value,
        limits: &Limits,
    ) -> Result<Value> {
        match name {
            "request.body.read" | "request.body.cancel" => {
                ensure!(
                    value.as_object().is_some_and(serde_json::Map::is_empty),
                    Validation
                );
                if name == "request.body.cancel" {
                    self.request_body.cancel()?;
                    return Ok(Value::Null);
                }
                let bytes = self.request_body.read(limits.max_body_bytes).await?;
                Ok(
                    json!({"done":bytes.is_none(),"body":STANDARD.encode(bytes.unwrap_or_default())}),
                )
            }
            "cell.fetch_stream" | "http.fetch_stream" => {
                let reservation = self.reserve_response(context, limits)?;
                let request =
                    values::input(&value["request"], limits.max_body_bytes).context(Validation)?;
                let response = if name == "cell.fetch_stream" {
                    context
                        .namespace(field(&value, "binding")?)?
                        .get_by_name(field(&value, "name")?)
                        .fetch(context, request)
                        .await?
                } else {
                    context
                        .fetch(cellule::sdk::http::OutboundRequest {
                            url: request.url,
                            method: request.method,
                            headers: request.headers,
                            body: Some(request.body),
                            redirect: cellule::sdk::http::Redirect::Follow,
                        })
                        .await?
                };
                reservation.publish(context, response, limits)
            }
            "response.read" => {
                let id = field(&value, "id")?;
                let (mut reading, mut cancelled) = self.start_response_read(id)?;
                let bytes = cellule::asyncrt::select_biased! { "response cancellation wins a pending read";
                    _ = cancelled.changed() => bail!("response reader cancelled"),
                    result = async {
                        match reading.response.as_mut().and_then(|value| value.stream.as_mut()) {
                            Some(stream) => stream.next().await.transpose().map_err(anyhow::Error::msg),
                            None => Ok(None),
                        }
                    } => result?,
                };
                if let Some(bytes) = &bytes {
                    ensure!(
                        bytes.len() <= limits.max_body_bytes,
                        "stream chunk exceeds body limit"
                    );
                }
                reading.restore()?;
                Ok(
                    json!({"done":bytes.is_none(),"body":STANDARD.encode(bytes.unwrap_or_default())}),
                )
            }
            "response.cancel" => {
                let id = field(&value, "id")?;
                let cancelled = {
                    let mut responses = self.responses.lock().unwrap();
                    ensure!(
                        !responses.live.get(id).is_some_and(|slot| slot.sse),
                        Validation
                    );
                    responses.live.remove(id)
                };
                drop(cancelled);
                Ok(Value::Null)
            }
            "response.upgrade" => {
                if let Some(id) = value["forward"].as_str() {
                    ensure!(
                        !self
                            .responses
                            .lock()
                            .unwrap()
                            .live
                            .get(id)
                            .is_some_and(|slot| slot.sse),
                        Validation
                    );
                }
                let Output::Http(response) =
                    self.output(context, &value)?.context("upgrade required")?
                else {
                    bail!("upgrade required")
                };
                self.open_pipe()?;
                self.head
                    .lock()
                    .unwrap()
                    .take()
                    .context("response already sent")?
                    .send(Ok(Output::Http(response)))
                    .map_err(|_| anyhow::anyhow!("response consumer closed"))?;
                *self.streaming.lock().unwrap() = true;
                Ok(Value::Null)
            }
            "response.finish" => {
                ensure!(
                    self.body_started.load(Ordering::Acquire),
                    "response body has not started"
                );
                if !self.body_finished.load(Ordering::Acquire) {
                    context
                        .finish_stream(&self.pipe().context("response body has not started")?.1)
                        .await?;
                    self.body_finished.store(true, Ordering::Release);
                }
                Ok(Value::Null)
            }
            "response.closed" => {
                ensure!(
                    self.body_started.load(Ordering::Acquire),
                    "response body has not started"
                );
                let writer = &self.pipe().context("streaming requires fetch")?.1;
                // Both a clean close and a consumer cancellation end production.
                let _ = writer.closed().await;
                Ok(Value::Null)
            }
            "response.start" => {
                ensure!(!self.streaming(), "response already started");
                // Validate headers/status before publishing the head.
                let mut response =
                    values::output_body(context, &value, Vec::new(), limits.max_body_bytes)
                        .context(Validation)?;
                let (readable, _) = self.open_pipe()?;
                response.stream = Some(cellule::sdk::streams::http_byte_stream(readable)?);
                self.body_started.store(true, Ordering::Release);
                let head = self
                    .head
                    .lock()
                    .unwrap()
                    .take()
                    .context("response already sent")?;
                *self.streaming.lock().unwrap() = true;
                head.send(Ok(Output::Http(response)))
                    .map_err(|_| anyhow::anyhow!("response consumer closed"))?;
                Ok(Value::Null)
            }
            "response.write" => {
                ensure!(self.streaming(), "response has not started");
                let bytes = STANDARD
                    .decode(field(&value, "body")?)
                    .context(Validation)?;
                ensure!(
                    bytes.len() <= limits.max_body_bytes,
                    "stream chunk exceeds body limit"
                );
                context
                    .write_stream_chunk(
                        &self.pipe().context("response body has not started")?.1,
                        bytes,
                    )
                    .await?;
                Ok(Value::Null)
            }
            "websocket.from_response" => {
                ensure!(
                    self.sockets.lock().unwrap().len() < limits.max_batch_operations,
                    Validation
                );
                let response_id = field(&value, "response")?;
                let (mut response, _) = self.take_response(response_id, false)?;
                let socket = context.accept_websocket(&mut response).await?;
                let id = socket.id();
                self.sockets.lock().unwrap().insert(id, socket);
                Ok(json!({"id":id.to_string()}))
            }
            "websocket.pair" => {
                ensure!(
                    self.sockets.lock().unwrap().len() < limits.max_batch_operations,
                    Validation
                );
                let pair = context.websocket_pair()?;
                let id = pair.server.id();
                self.upgrades.lock().unwrap().insert(id, pair.client);
                self.sockets.lock().unwrap().insert(id, pair.server);
                Ok(json!({"id":id.to_string()}))
            }
            "websocket.connect" => {
                ensure!(
                    self.sockets.lock().unwrap().len() < limits.max_batch_operations,
                    Validation
                );
                let protocols =
                    serde_json::from_value(value["protocols"].clone()).context(Validation)?;
                let socket = context
                    .connect_websocket(field(&value, "url")?, protocols)
                    .await?;
                let id = socket.id();
                self.sockets.lock().unwrap().insert(id, socket);
                Ok(json!({"id":id.to_string()}))
            }
            "sse.open" => {
                ensure!(self.pipe.is_some() && !self.streaming(), Validation);
                let tags = serde_json::from_value(value["tags"].clone()).context(Validation)?;
                let reservation = self.reserve_response(context, limits)?;
                let (session, response) = context.open_sse(tags)?;
                let response = reservation.retain(response, limits.max_body_bytes, true)?;
                Ok(json!({"id": session.id().to_string(), "response": response}))
            }
            "sse.send" | "sse.close" => {
                let id = field(&value, "id")?.parse().context(Validation)?;
                let session = context.sse_session(id)?;
                if name == "sse.send" {
                    let data = field(&value, "data")?;
                    ensure!(data.len() <= limits.max_body_bytes, Validation);
                    session.send(context, data)?;
                } else {
                    session.close(context)?;
                }
                Ok(Value::Null)
            }
            "websocket.list" | "sse.list" => {
                let tag = value
                    .get("tag")
                    .filter(|v| !v.is_null())
                    .map(|v| v.as_str().context("invalid tag"))
                    .transpose()?;
                let ids = if name == "sse.list" {
                    context
                        .sse_sessions(tag)?
                        .iter()
                        .map(|s| s.id().to_string())
                        .collect::<Vec<_>>()
                } else {
                    context
                        .websockets(tag)?
                        .iter()
                        .map(|s| s.id().to_string())
                        .collect::<Vec<_>>()
                };
                Ok(json!(ids))
            }
            "websocket.auto_response.get" => Ok(json!(context.websocket_auto_response()?)),
            "websocket.auto_response" => {
                let pair = serde_json::from_value(value["pair"].clone()).context(Validation)?;
                context.set_websocket_auto_response(pair)?;
                Ok(Value::Null)
            }
            _ => {
                let socket = self.socket(context, &value)?;
                match name {
                    "websocket.accept" => {
                        ensure!(
                            value.get("polled").is_none_or(Value::is_boolean),
                            Validation
                        );
                        if value["polled"] == true {
                            ensure!(value["hibernating"] != true, Validation);
                            socket.accept_polled(context)?;
                        } else if value["hibernating"] == true {
                            socket.accept_hibernating(
                                context,
                                serde_json::from_value(value["tags"].clone())
                                    .context(Validation)?,
                            )?;
                        } else {
                            socket.accept(context)?;
                        }
                    }
                    "websocket.send" => {
                        if let Some(text) = value.get("text") {
                            let text = text.as_str().context("text must be a string")?;
                            ensure!(
                                text.len() <= limits.max_body_bytes,
                                "socket frame exceeds body limit"
                            );
                            socket.send_text(context, text)?;
                        } else {
                            let bytes = STANDARD
                                .decode(field(&value, "body")?)
                                .context(Validation)?;
                            ensure!(
                                bytes.len() <= limits.max_body_bytes,
                                "socket frame exceeds body limit"
                            );
                            socket.send_binary(context, bytes)?;
                        }
                    }
                    "websocket.close" => socket.close(
                        context,
                        serde_json::from_value(value["code"].clone()).context(Validation)?,
                        field(&value, "reason")?,
                    )?,
                    "websocket.closed" => {
                        return socket_event(socket.closed(context).await?, limits.max_body_bytes)
                    }
                    "websocket.next" => {
                        return socket_event(socket.next(context).await?, limits.max_body_bytes)
                    }
                    "websocket.attachment.set" => socket.serialize_attachment(
                        context,
                        &cellule::sdk::clone::StructuredValue::from_json(value["value"].clone())?,
                    )?,
                    "websocket.attachment.get" => {
                        return Ok(socket
                            .deserialize_attachment(context)?
                            .map(|v| v.to_json())
                            .transpose()?
                            .unwrap_or(Value::Null))
                    }
                    "websocket.tags" => return Ok(json!(socket.tags(context)?)),
                    "websocket.auto_response_timestamp" => {
                        return Ok(json!(socket.auto_response_timestamp(context)?))
                    }
                    "websocket.info" => {
                        return Ok(
                            json!({"protocol":socket.protocol(),"url":socket.url(),"state":format!("{:?}",socket.ready_state())}),
                        )
                    }
                    _ => bail!("unsupported transport operation"),
                }
                Ok(Value::Null)
            }
        }
    }
}

pub fn invocation(event: Invocation, limit: usize) -> Result<(&'static str, Value)> {
    Ok(match event {
        Invocation::WebSocketOpen { id, protocol } => (
            "websocket_open",
            json!({"id":id.to_string(),"protocol":protocol}),
        ),
        Invocation::WebSocketMessage { id, data } => (
            "websocket_message",
            match data {
                Message::Text(text) => {
                    frame_limit(text.len(), limit)?;
                    json!({"id":id.to_string(),"text":text})
                }
                Message::Binary(body) => {
                    frame_limit(body.len(), limit)?;
                    json!({"id":id.to_string(),"body":STANDARD.encode(body)})
                }
            },
        ),
        Invocation::WebSocketClose {
            id,
            code,
            reason,
            was_clean,
        } => (
            "websocket_close",
            json!({"id":id.to_string(),"code":code,"reason":reason,"was_clean":was_clean}),
        ),
        _ => bail!("unsupported guest invocation"),
    })
}

fn socket_event(event: SocketEvent, limit: usize) -> Result<Value> {
    Ok(match event {
        SocketEvent::Open(protocol) => json!({"type":"open","protocol":protocol}),
        SocketEvent::Text(text) => {
            frame_limit(text.len(), limit)?;
            json!({"type":"message","text":text})
        }
        SocketEvent::Binary(bytes) => {
            frame_limit(bytes.len(), limit)?;
            json!({"type":"message","body":STANDARD.encode(bytes)})
        }
        SocketEvent::Close(code, reason, was_clean) => {
            json!({"type":"close","code":code,"reason":reason,"was_clean":was_clean})
        }
    })
}

fn frame_limit(bytes: usize, limit: usize) -> Result<()> {
    ensure!(bytes <= limit, "incoming socket frame exceeds body limit");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn response() -> HttpResponse {
        HttpResponse {
            status: 200,
            body: vec![1, 2, 3],
            stream: None,
            headers: Vec::new(),
            websocket: None,
            write_position: None,
            observed_position: None,
        }
    }

    fn response_session() -> Result<(Session, String)> {
        let session = Session::default();
        let metadata = session
            .reserve_response_slot(1)?
            .retain(response(), 3, false)?;
        Ok((session, field(&metadata, "forward")?.into()))
    }

    #[test]
    fn only_streaming_fetches_need_a_response_pipe() -> Result<()> {
        assert!(Session::default().open_pipe().is_err());
        let (head, mut response) = oneshot::channel();
        let buffered = Session {
            head: Mutex::new(Some(head)),
            pipe: Some(OnceLock::new()),
            ..Default::default()
        };
        buffered.publish(Ok(Output::Done))?;
        assert!(matches!(response.try_recv()?, Ok(Output::Done)));
        assert!(buffered.pipe().is_none());

        let streaming = Session {
            pipe: Some(OnceLock::new()),
            ..Default::default()
        };
        let first = streaming.open_pipe()?;
        assert!(std::ptr::eq(first, streaming.open_pipe()?));
        Ok(())
    }

    #[test]
    fn pending_response_fetch_reserves_capacity_until_settled() -> Result<()> {
        let session = Session::default();
        let first = session.reserve_response_slot(1)?;
        assert!(session.reserve_response_slot(1).is_err());
        drop(first);

        let oversized = session.reserve_response_slot(1)?;
        assert!(oversized.retain(response(), 2, false).is_err());

        let accepted = session.reserve_response_slot(1)?;
        let metadata = accepted.retain(response(), 3, false)?;
        assert!(session.reserve_response_slot(1).is_err());
        let (forwarded, _) = session.take_response(field(&metadata, "forward")?, true)?;
        assert_eq!(forwarded.body, [1, 2, 3]);
        assert!(session.reserve_response_slot(1).is_ok());
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_response_read_cannot_restore_a_capability() -> Result<()> {
        let (session, id) = response_session()?;
        let (reading, mut cancelled) = session.start_response_read(&id)?;
        assert_eq!(session.responses.lock().unwrap().live.len(), 1);
        assert!(session.start_response_read(&id).is_err());

        let slot = session.responses.lock().unwrap().live.remove(&id);
        drop(slot);
        assert!(cancelled.changed().await.is_err());
        assert!(reading.restore().is_err());
        assert!(session.take_response(&id, true).is_err());
        assert!(session.responses.lock().unwrap().live.is_empty());
        Ok(())
    }

    #[test]
    fn dropped_response_read_releases_admission() -> Result<()> {
        let (session, id) = response_session()?;
        let (reading, _) = session.start_response_read(&id)?;
        reading.restore()?;
        let (reading, cancelled) = session.start_response_read(&id)?;
        assert_eq!(reading.response.as_ref().unwrap().body.capacity(), 0);
        drop(reading);
        assert!(cancelled.has_changed().is_err());
        assert!(session.responses.lock().unwrap().live.is_empty());
        Ok(())
    }

    #[test]
    fn inbound_frames_use_raw_byte_limits_before_language_encoding() {
        for limit in [0, 1, 2, 3] {
            let binary = || Invocation::WebSocketMessage {
                id: u64::MAX,
                data: Message::Binary(vec![255; 2]),
            };
            let text = || Invocation::WebSocketMessage {
                id: u64::MAX,
                data: Message::Text("é".into()),
            };
            assert_eq!(invocation(binary(), limit).is_ok(), limit >= 2);
            assert_eq!(invocation(text(), limit).is_ok(), limit >= 2);
            assert_eq!(
                socket_event(SocketEvent::Binary(vec![255; 2]), limit).is_ok(),
                limit >= 2
            );
            assert_eq!(
                socket_event(SocketEvent::Text("é".into()), limit).is_ok(),
                limit >= 2
            );
        }
        assert_eq!(
            invocation(
                Invocation::WebSocketMessage {
                    id: u64::MAX,
                    data: Message::Text("é".into())
                },
                2
            )
            .unwrap()
            .1["id"],
            u64::MAX.to_string()
        );
    }
}
