// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One bounded Worker operation per mutually authenticated assignment.
//! The lease signers bind the exact publication to this TLS connection.
use super::*;
use crate::engine_api::{HttpChunkStream, HttpResponse, RequestBody, ServiceFetch};
use crate::WorkerRpcOperation;
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use sha2::{Digest, Sha256};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::TcpStream,
    sync::oneshot,
};
use tokio_rustls::{TlsAcceptor, TlsConnector};

const FRAME: usize = MAX_BODY;
const HELLO: usize = 8192;
const EXPORTER: &[u8] = b"EXPORTER-cellule-fleet-worker-1";

/// Unknown means request bytes may have reached the handler. The binding
/// never automatically replays an operation after that point.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FleetBindingError {
    Unavailable,
    Overloaded,
    Invalid,
    Unknown,
}

impl std::fmt::Display for FleetBindingError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Unavailable => "Fleet service unavailable before dispatch",
            Self::Overloaded => "Fleet service admission limit reached",
            Self::Invalid => "unsupported or oversized Fleet service operation",
            Self::Unknown => "Fleet service operation outcome unknown",
        })
    }
}

impl std::error::Error for FleetBindingError {}

use FleetBindingError as Error;

#[derive(Serialize, Deserialize)]
enum Call {
    Fetch {
        url: String,
        method: String,
        headers: Vec<(String, String)>,
        body: Option<Vec<u8>>,
    },
    Get {
        path: Vec<String>,
    },
    Rpc {
        path: Vec<String>,
        args: Vec<u8>,
    },
}

#[derive(Serialize, Deserialize)]
enum Reply {
    Http {
        status: u16,
        headers: Vec<(String, String)>,
        body: Option<Vec<u8>>,
    },
    Rpc(Vec<u8>),
}

fn encode(value: &impl Serialize, limit: usize) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(1024);

    struct Bounded<'a>(&'a mut Vec<u8>, usize);

    impl std::io::Write for Bounded<'_> {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            if buf.len() > self.1 - self.0.len() {
                return Err(std::io::ErrorKind::InvalidData.into());
            }
            self.0.extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    serde_json::to_writer(Bounded(&mut bytes, limit), value).map_err(|_| Error::Invalid)?;
    Ok(bytes)
}

async fn send(stream: &mut (impl AsyncWrite + Unpin), body: &[u8]) -> Result<()> {
    stream.write_u32(u32::try_from(body.len())?).await?;
    stream.write_all(body).await?;
    stream.flush().await?;
    Ok(())
}

async fn recv<T: DeserializeOwned>(
    stream: &mut (impl AsyncRead + Unpin),
    limit: usize,
) -> Result<T> {
    let size = stream.read_u32().await? as usize;
    ensure!((1..=limit).contains(&size), Error::Invalid);
    let mut bytes = vec![0; size];
    stream.read_exact(&mut bytes).await?;
    Ok(serde_json::from_slice(&bytes)?)
}

fn peer(session: &rustls::CommonState) -> Result<Pin> {
    ensure!(
        session.alpn_protocol() == Some(ALPN),
        "invalid service protocol"
    );
    let leaf = session
        .peer_certificates()
        .and_then(|certs| certs.first())
        .context("missing service identity")?;
    Ok(Sha256::digest(leaf.as_ref()).into())
}

pub(super) async fn preflight(
    client: &Arc<rustls::ClientConfig>,
    server: &Arc<rustls::ServerConfig>,
    name: &str,
    leaf: Pin,
) -> Result<()> {
    let (a, b) = tokio::io::duplex(65536);
    let connector = TlsConnector::from(client.clone());
    let acceptor = TlsAcceptor::from(server.clone());
    let name = rustls::pki_types::ServerName::try_from(name.to_owned())?;
    let (client, server) = tokio::try_join!(connector.connect(name, a), acceptor.accept(b))?;
    ensure!(
        peer(client.get_ref().1)? == leaf && peer(server.get_ref().1)? == leaf,
        "Fleet TLS preflight failed"
    );
    Ok(())
}

type Permits = (
    crate::discovery::routing::Assignment,
    tokio::sync::OwnedSemaphorePermit,
    tokio::sync::OwnedSemaphorePermit,
);

pub(crate) struct Assignment {
    pub(crate) stream: tokio_rustls::client::TlsStream<TcpStream>,
    permits: Permits,
}

#[derive(PartialEq, Eq)]
enum Phase {
    AfterChallenge,
    BeforeProof,
    BeforeDispatch,
}

type Leases = (authority::Deadline, authority::Deadline);

#[derive(Default)]
pub(super) struct Verification(group::Reads<(Phase, Row, Process), Leases>);

impl Directory {
    // Verify exactly the same signed publication and processes in a single
    // phase. Each connection authenticates its own TLS channel and repeats
    // its local admission checks after waiting for the shared observation.
    async fn verify_pair(
        &self,
        phase: Phase,
        row: &Row,
        caller: &Process,
        busy: bool,
    ) -> Result<Leases> {
        let bucket = self.bucket.clone();
        let key = (phase, row.clone(), caller.clone());
        let (target, source) = (row.clone(), caller.clone());
        let (provider, consumer) = self
            .verification
            .0
            .observe(key, busy, async move {
                let provider = target.confirm(&bucket).await?;
                let consumer = source.verify(&bucket).await?;
                Ok((provider, consumer))
            })
            .await?;
        ensure!(row.endpoint.unexpired(), "expired Fleet workload");
        provider.check()?;
        consumer.check()?;
        Ok((provider, consumer))
    }

    fn busy(&self) -> bool {
        self.calls.available_permits() + 1 < self.limit
    }

    async fn connect(
        &self,
        import: &Import,
        row: &Row,
    ) -> Result<tokio_rustls::client::TlsStream<TcpStream>> {
        row.authenticate()?;
        let end = &row.endpoint;
        let before = import
            .before_dial(&self.bucket, &end.process, self.busy())
            .await?;
        let name = rustls::pki_types::ServerName::try_from(end.name.clone())?;
        let socket = TcpStream::connect(end.address).await?;
        socket.set_nodelay(true)?;
        let mut stream = TlsConnector::from(self.client.clone())
            .connect(name, socket)
            .await?;
        ensure!(
            peer(stream.get_ref().1)? == end.leaf,
            "wrong Fleet service leaf"
        );
        let channel = stream
            .get_ref()
            .1
            .export_keying_material([0; 32], EXPORTER, None)?;
        let proof = authority::sign(&("caller", channel, row, &self.local))?;
        send(
            &mut stream,
            &encode(&(row, &self.local, hex::encode(proof)), HELLO)?,
        )
        .await?;
        let mut answer = [0; 64];
        stream.read_exact(&mut answer).await?;
        end.process
            .authenticate(&("provider", channel, row, &self.local), &answer)?;
        self.verify_pair(Phase::AfterChallenge, row, &self.local, self.busy())
            .await?;
        before.check()?;
        self.check()?;
        Ok(stream)
    }

    pub(crate) async fn assignment(&self, target: &str) -> Result<Assignment> {
        self.check()?;
        let import = self.imports.get(target).ok_or(Error::Unavailable)?;
        use crate::discovery::routing::Refusal;
        let acquire = |calls: &Arc<Semaphore>| {
            calls.clone().try_acquire_owned().map_err(|_| {
                import.router.reject();
                Error::Overloaded
            })
        };
        let global = acquire(&self.calls)?;
        let dependency = acquire(&import.calls)?;
        let start = import.turn.fetch_add(1, Ordering::Relaxed);
        let mut attempts = 0;
        let mut budget = 24;
        let mut busy = false;
        let mut sample = Vec::new();
        let affinity = import.router.affinity();
        let empty = if affinity {
            0
        } else {
            import.empty_roots.load(Ordering::Relaxed)
        };
        for (offset, shard) in authority::root_order(start, empty).into_iter().enumerate() {
            if let Ok(page) = import.page(&self.bucket, shard, &mut budget).await {
                sample.extend(page);
            }
            // With locality enabled compare across the bounded sample of
            // shards. Otherwise try likely occupied roots first.
            if affinity && offset + 1 < authority::SHARDS && budget > 0 {
                continue;
            }
            sample.sort_by_cached_key(|row| {
                import
                    .router
                    .rank(&row.endpoint.process.node, row.routing_key())
            });
            for row in sample.drain(..) {
                let mut assignment =
                    match import.router.admit(row.routing_key(), asyncrt::mono_ms()) {
                        Ok(assignment) => assignment,
                        Err(Refusal::Busy) => {
                            busy = true;
                            continue;
                        }
                        Err(Refusal::Open) => continue,
                    };
                attempts += 1;
                if let Ok(Ok(stream)) =
                    asyncrt::timeout(Duration::from_secs(1), self.connect(import, &row)).await
                {
                    assignment.verified();
                    return Ok(Assignment {
                        stream,
                        permits: (assignment, global, dependency),
                    });
                }
                assignment.failed(asyncrt::mono_ms());
                ensure!(attempts < 8, Error::Unavailable);
            }
            if budget == 0 {
                break;
            }
        }
        Err(if busy {
            Error::Overloaded
        } else {
            Error::Unavailable
        }
        .into())
    }

    async fn exchange(
        &self,
        target: &str,
        request: Call,
        source: Option<HttpChunkStream>,
        mut cancel: Option<oneshot::Receiver<()>>,
    ) -> Result<(Reply, Option<HttpChunkStream>)> {
        let bytes = encode(&request, FRAME)?;
        let mut submitted = false;
        let transfer = async {
            let Assignment {
                mut stream,
                permits,
            } = self.assignment(target).await?;
            submitted = true;
            send(&mut stream, &bytes).await?;
            let (mut reader, writer) = tokio::io::split(stream);
            let mut upload = body::upload(writer, source);
            let reply = asyncrt::select! {
                result=recv::<Reply>(&mut reader, FRAME) => result?,
                result=&mut upload => {result?; anyhow::bail!("unexpected upload completion")},
            };
            let stream = matches!(&reply, Reply::Http { body: None, .. })
                .then(|| body::read(reader, upload, permits));
            Ok::<_, anyhow::Error>((reply, stream))
        };
        let cancelled = async {
            if let Some(rx) = cancel.as_mut() {
                let _ = rx.await;
            } else {
                std::future::pending::<()>().await
            }
        };
        let result = asyncrt::select_biased! { "do not dispatch on an already cancelled service binding";
            _=cancelled=>None,
            result=asyncrt::timeout(LIMIT,transfer)=>result.ok(),
        };
        match result {
            Some(Ok(reply)) => Ok(reply),
            Some(Err(error)) if !submitted && error.is::<Error>() => Err(error),
            _ if submitted => Err(Error::Unknown.into()),
            _ => Err(Error::Unavailable.into()),
        }
    }

    pub(crate) async fn fetch(&self, call: ServiceFetch) -> Result<HttpResponse> {
        ensure!(
            call.generation == self.generation && call.entrypoint.is_none(),
            Error::Invalid
        );
        let (body, source) = match call.body {
            RequestBody::Bytes(bytes) if bytes.len() <= body::CHUNK => (Some(bytes.to_vec()), None),
            RequestBody::Bytes(bytes) => (None, Some(body::once(bytes.into()))),
            RequestBody::Stream(id) => (
                None,
                Some(crate::http_streams::take_body_stream(id).map_err(anyhow::Error::msg)?),
            ),
        };
        let request = Call::Fetch {
            url: call.url,
            method: call.method,
            headers: call.headers,
            body,
        };
        let (
            Reply::Http {
                status,
                headers,
                body,
            },
            stream,
        ) = self
            .exchange(&call.script, request, source, call.cancel)
            .await?
        else {
            return Err(Error::Unknown.into());
        };
        Ok(HttpResponse {
            status,
            body: body.unwrap_or_default(),
            headers,
            stream,
            websocket: None,
            write_position: None,
            observed_position: None,
        })
    }

    pub(crate) async fn rpc(
        &self,
        target: &str,
        operation: WorkerRpcOperation,
        cancel: Option<oneshot::Receiver<()>>,
    ) -> Result<Vec<u8>> {
        let request = match operation {
            WorkerRpcOperation::Get { path } => Call::Get { path },
            WorkerRpcOperation::Call { path, args } => Call::Rpc { path, args },
        };
        let (Reply::Rpc(bytes), None) = self.exchange(target, request, None, cancel).await? else {
            return Err(Error::Unknown.into());
        };
        Ok(bytes)
    }

    pub(super) async fn accept(
        &self,
        app: &AppHandle,
        services: Arc<rpc::ServiceDirectory>,
        socket: TcpStream,
    ) -> Result<()> {
        socket.set_nodelay(true)?;
        let mut stream = TlsAcceptor::from(self.server.clone())
            .accept(socket)
            .await?;
        let leaf = peer(stream.get_ref().1)?;
        let channel = stream
            .get_ref()
            .1
            .export_keying_material([0; 32], EXPORTER, None)?;
        let (row, caller, signature): (Row, Process, String) = recv(&mut stream, HELLO).await?;
        let instance = self
            .instances
            .get(&row.endpoint.instance)
            .context("unknown instance")?;
        instance
            .export
            .callers
            .verify_caller(stream.get_ref().1, leaf)?;
        let check = || -> Result<()> {
            self.check()?;
            ensure!(
                app.ready()
                    && self
                        .policy
                        .as_ref()
                        .is_none_or(|p| p.ready.has_changed().is_ok() && *p.ready.borrow())
                    && instance.active.load(Ordering::Acquire)
                    && instance.published.read().as_ref() == Some(&row),
                "Fleet service admission refused"
            );
            ensure!(
                app.runtime
                    .as_ref()
                    .is_some_and(|runtime| runtime.generation().id() == self.generation),
                "superseded service generation"
            );
            Ok(())
        };
        check()?;
        caller.authenticate(
            &("caller", channel, &row, &caller),
            &hex::decode(signature)?,
        )?;
        let _slot = instance.slots.try_acquire()?;
        let busy = || instance.slots.available_permits() + 1 < self.limit;
        let (provider, consumer) = self
            .verify_pair(Phase::BeforeProof, &row, &caller, busy())
            .await?;
        let proof = authority::sign(&("provider", channel, &row, &caller))?;
        provider.check()?;
        consumer.check()?;
        check()?;
        stream.write_all(&proof).await?;
        stream.flush().await?;
        let call = match &instance.export.handler {
            Handler::Worker(script) => Some((
                script,
                asyncrt::timeout(LIMIT, recv::<Call>(&mut stream, FRAME)).await??,
            )),
            Handler::Protobuf(_) => None,
        };
        let admission = async {
            self.verify_pair(Phase::BeforeDispatch, &row, &caller, busy())
                .await?;
            provider.check()?;
            consumer.check()?;
            check()
        };
        let _admission = app.admit().context("Fleet node draining")?;
        let Some((script, call)) = call else {
            let Handler::Protobuf(dispatch) = &instance.export.handler else {
                anyhow::bail!("missing RPC handler")
            };
            return dispatch(stream, services, Box::pin(admission)).await;
        };
        admission.await?;
        let (reader, mut writer) = tokio::io::split(stream);
        let (incoming, mut monitor) =
            body::incoming(reader, matches!(&call, Call::Fetch { body: None, .. }));
        let runtime = app.runtime.as_ref().context("no Fleet service runtime")?;
        let (reply, source) = match call {
            Call::Fetch {
                url,
                method,
                headers,
                body,
            } => {
                let body = match body {
                    Some(bytes) => RequestBody::Bytes(bytes.into()),
                    None => {
                        let incoming = incoming.context("missing upload")?;
                        RequestBody::Stream(
                            crate::http_streams::register_body_stream(incoming)
                                .map_err(anyhow::Error::msg)?,
                        )
                    }
                };
                let mut guard = crate::http_streams::RequestBodyGuard::of(&body);
                let run = runtime.fetch_service(ServiceFetch {
                    generation: self.generation,
                    script: script.clone(),
                    entrypoint: None,
                    url,
                    method,
                    headers,
                    body,
                    cancel: None,
                });
                let result = connected(&mut monitor, run).await?;
                guard.disarm();
                ensure!(
                    result.websocket.is_none()
                        && result.write_position.is_none()
                        && result.observed_position.is_none(),
                    "unsupported Fleet service response"
                );
                let (body, source) = match result.stream {
                    Some(source) => {
                        ensure!(result.body.is_empty(), "ambiguous Fleet body");
                        (None, Some(source))
                    }
                    None if result.body.len() > body::CHUNK => {
                        (None, Some(body::once(result.body)))
                    }
                    None => (Some(result.body), None),
                };
                (
                    Reply::Http {
                        status: result.status,
                        headers: result.headers,
                        body,
                    },
                    source,
                )
            }
            operation => {
                let operation = match operation {
                    Call::Get { path } => WorkerRpcOperation::Get { path },
                    Call::Rpc { path, args } => WorkerRpcOperation::Call { path, args },
                    _ => anyhow::bail!("unexpected Fleet operation"),
                };
                let result = connected(
                    &mut monitor,
                    runtime.rpc_service(
                        self.generation,
                        script,
                        "default".into(),
                        Vec::new(),
                        operation,
                    ),
                )
                .await?;
                (Reply::Rpc(result), None)
            }
        };
        send(&mut writer, &encode(&reply, FRAME)?).await?;
        if let Some(source) = source {
            connected(&mut monitor, body::write(&mut writer, source)).await?;
        }
        Ok(())
    }
}

async fn connected<T>(
    monitor: &mut body::Upload,
    run: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    asyncrt::select_biased! { "a disconnected service caller cancels unfinished work";
        failure=monitor=>{failure?;anyhow::bail!("Fleet service disconnected")},
        result=run=>result,
    }
}
