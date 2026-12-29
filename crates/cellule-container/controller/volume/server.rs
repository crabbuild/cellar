// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Serves the Docker plugin and private control sockets. Connections are
//! bounded; shutdown stops accepting, lets in-flight requests finish and joins
//! every connection before returning.
use super::{control, plugin, tree, VolumeCustody};
use anyhow::{ensure, Context as _, Result};
use bytes::Bytes;
use cellule::asyncrt::TaskHandle;
use futures_util::future::Either;
use http_body_util::{BodyExt as _, Full, Limited};
use hyper::{
    body::Incoming, header::CONTENT_TYPE, server::conn::http1, service::service_fn, Method,
    Request, Response, StatusCode,
};
use hyper_util::rt::TokioIo;
use nix::sys::stat::{fchmodat, FchmodatFlags, Mode};
use std::{
    convert::Infallible,
    path::{Path, PathBuf},
    pin::pin,
    sync::Arc,
};
use tokio::{
    net::UnixListener,
    sync::{watch, Semaphore},
};

const MAX_CONNECTIONS: u32 = 64;
const MAX_PLUGIN_REQUEST_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy)]
enum Endpoint {
    Plugin,
    Control,
}

/// A running authority endpoint pair.
pub struct CustodyServer {
    stop: watch::Sender<bool>,
    listeners: Vec<TaskHandle<()>>,
    connections: Arc<Semaphore>,
    sockets: Vec<PathBuf>,
}

impl CustodyServer {
    /// Serve Docker's plugin protocol at `plugin` and the controller's
    /// protocol at `control`. Each socket's directory must be private to the
    /// authority's user; both sockets are created with mode 0600.
    pub async fn start(
        custody: Arc<VolumeCustody>,
        plugin: PathBuf,
        control: PathBuf,
    ) -> Result<Self> {
        let domain = custody.domain.clone();
        let sockets = vec![plugin.clone(), control.clone()];
        let (plugin, control) = domain
            .run(async move { Ok::<_, anyhow::Error>((bind(&plugin)?, bind(&control)?)) })
            .await??;
        let (stop, stopped) = watch::channel(false);
        let connections = Arc::new(Semaphore::new(MAX_CONNECTIONS as usize));
        let mut listeners = Vec::new();
        for (listener, endpoint) in [(plugin, Endpoint::Plugin), (control, Endpoint::Control)] {
            listeners.push(domain.spawn(accept(
                custody.clone(),
                listener,
                endpoint,
                stopped.clone(),
                connections.clone(),
            ))?);
        }
        Ok(Self {
            stop,
            listeners,
            connections,
            sockets,
        })
    }

    pub fn sockets(&self) -> &[PathBuf] {
        &self.sockets
    }

    /// Stop accepting, finish in-flight requests and join every connection.
    pub async fn shutdown(self) {
        let _ = self.stop.send(true);
        for listener in self.listeners {
            let _ = listener.await;
        }
        let _ = self.connections.acquire_many(MAX_CONNECTIONS).await;
    }
}

/// Bind a socket in a private directory. A stale socket that no process
/// answers is replaced; a live one refuses.
fn bind(path: &Path) -> Result<UnixListener> {
    ensure!(path.is_absolute(), "custody socket paths must be absolute");
    let parent = path.parent().context("custody socket has no directory")?;
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .context("invalid custody socket name")?;
    let directory = tree::open_directory(parent)?;
    tree::check_private(&directory)?;
    if tree::socket_exists(&directory, name)? {
        ensure!(
            std::os::unix::net::UnixStream::connect(path).is_err(),
            "custody socket {} is served by another process",
            path.display()
        );
        tree::remove_socket(&directory, name)?;
    }
    let listener = UnixListener::bind(path)
        .with_context(|| format!("bind custody socket {}", path.display()))?;
    fchmodat(
        &directory,
        name,
        Mode::from_bits_truncate(0o600),
        FchmodatFlags::FollowSymlink,
    )
    .context("restrict custody socket permissions")?;
    Ok(listener)
}

async fn accept(
    custody: Arc<VolumeCustody>,
    listener: UnixListener,
    endpoint: Endpoint,
    mut stopped: watch::Receiver<bool>,
    connections: Arc<Semaphore>,
) {
    loop {
        if *stopped.borrow() {
            return;
        }
        let accepted = {
            let accept = pin!(listener.accept());
            let stop = pin!(stopped.changed());
            match futures_util::future::select(accept, stop).await {
                Either::Left((accepted, _)) => accepted,
                Either::Right(_) => return,
            }
        };
        let Ok((stream, _)) = accepted else {
            continue;
        };
        // Excess connections close at once rather than queueing unbounded.
        let Ok(permit) = connections.clone().try_acquire_owned() else {
            continue;
        };
        let custody = custody.clone();
        let stopped = stopped.clone();
        let spawned = custody.domain.clone().spawn(async move {
            serve(custody, stream, endpoint, stopped).await;
            drop(permit);
        });
        if let Ok(task) = spawned {
            task.detach();
        }
    }
}

async fn serve(
    custody: Arc<VolumeCustody>,
    stream: tokio::net::UnixStream,
    endpoint: Endpoint,
    mut stopped: watch::Receiver<bool>,
) {
    let service = service_fn(move |request| respond(custody.clone(), endpoint, request));
    let connection = http1::Builder::new().serve_connection(TokioIo::new(stream), service);
    let mut connection = pin!(connection);
    let finished = {
        let stop = pin!(stopped.changed());
        matches!(
            futures_util::future::select(connection.as_mut(), stop).await,
            Either::Left(_)
        )
    };
    if !finished {
        connection.as_mut().graceful_shutdown();
        let _ = connection.await;
    }
}

async fn respond(
    custody: Arc<VolumeCustody>,
    endpoint: Endpoint,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let reply = |status: StatusCode, content: &'static str, body: Vec<u8>| {
        let mut response = Response::new(Full::new(Bytes::from(body)));
        *response.status_mut() = status;
        if let Ok(value) = content.parse() {
            response.headers_mut().insert(CONTENT_TYPE, value);
        }
        Ok(response)
    };
    if request.method() != Method::POST {
        return reply(StatusCode::METHOD_NOT_ALLOWED, "text/plain", Vec::new());
    }
    let path = request.uri().path().to_owned();
    let authority = request
        .headers()
        .get(control::AUTHORITY_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let limit = match endpoint {
        Endpoint::Plugin => MAX_PLUGIN_REQUEST_BYTES,
        Endpoint::Control => control::MAX_REQUEST_BYTES,
    };
    let Ok(body) = Limited::new(request.into_body(), limit).collect().await else {
        return reply(StatusCode::PAYLOAD_TOO_LARGE, "text/plain", Vec::new());
    };
    let body = body.to_bytes();
    match endpoint {
        Endpoint::Plugin => {
            let value = plugin::handle(&custody, &path, &body).await;
            reply(
                StatusCode::OK,
                plugin::CONTENT_TYPE,
                serde_json::to_vec(&value).unwrap_or_default(),
            )
        }
        Endpoint::Control => reply(
            StatusCode::OK,
            "application/json",
            control::handle(&custody, &path, authority.as_deref(), &body).await,
        ),
    }
}
