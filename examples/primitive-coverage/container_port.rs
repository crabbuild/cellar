// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

use anyhow::{ensure, Context as _, Result};
use cellar::sdk::{
    containers::{
        BindingJournal, BindingObservation, Container, ExecOptions, FilePath, StartOptions,
    },
    http::{Headers, OutboundRequest},
    sockets::SocketOptions,
    websocket::{Message, SocketEvent, UpgradeResponse},
    Context, ExecutionDomain, Invocation, Output,
};
use cellar_container::{
    controller::{
        remote::{ClientTls, RemoteController},
        ControllerProvider, NativeContainerAdapter,
    },
    Limits,
};
use cellar_primitive_coverage::controller_manifest::{
    transport_options, ControllerEndpoint, BINDING, MAX_ENDPOINT_BYTES, PROVIDER, TLS_NAME,
};
use rustls::{
    pki_types::{CertificateDer, PrivatePkcs8KeyDer},
    RootCertStore,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{fs::File, io::Read as _, path::Path, sync::Arc, time::Duration};

pub(crate) const OPERATION: &str = "container-port";
const PORT: u16 = 8080;
const HITS: &str = "/workspace/container-port-hits";
const UPGRADE_HITS: &str = "/workspace/container-port-upgrades";
const PROTOCOL: &str = "cellar.test";
pub(crate) const SOCKET_STATE: &str = "container-port-socket-state";

pub(crate) fn adapter(
    domain: Arc<ExecutionDomain>,
    path: &Path,
) -> Result<Arc<NativeContainerAdapter>> {
    let mut bytes = Vec::new();
    File::open(path)
        .context("open container controller manifest")?
        .take(MAX_ENDPOINT_BYTES + 1)
        .read_to_end(&mut bytes)?;
    ensure!(
        bytes.len() as u64 <= MAX_ENDPOINT_BYTES,
        "container controller manifest is too large"
    );
    let endpoint: ControllerEndpoint = serde_json::from_slice(&bytes)?;
    ensure!(
        endpoint.identity.binding == BINDING
            && endpoint.identity.provider == PROVIDER
            && !endpoint.address.ip().is_unspecified(),
        "container controller manifest does not name the Docker fixture"
    );
    let mut server_roots = RootCertStore::empty();
    server_roots.add(CertificateDer::from(endpoint.ca))?;
    let tls = ClientTls {
        certificates: vec![CertificateDer::from(endpoint.client_certificate)],
        key: PrivatePkcs8KeyDer::from(endpoint.client_key).into(),
        server_roots,
        server_name: TLS_NAME.try_into()?,
        server_certificate_sha256: endpoint.server_pin,
    };
    let options = transport_options(endpoint.address);
    let controller = match &endpoint.outbound {
        Some(policy) => RemoteController::new_with_docker_outbound(
            domain,
            options,
            endpoint.identity,
            endpoint.limits,
            tls,
            policy,
        ),
        None => RemoteController::new(domain, options, endpoint.identity, endpoint.limits, tls),
    }?;
    let provider = ControllerProvider::from_endpoint(controller)?;
    Ok(Arc::new(NativeContainerAdapter::new(
        Arc::new(provider),
        Limits {
            max_body_bytes: 4096,
        },
    )?))
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Action {
    Start,
    Fetch,
    Decline,
    Upgrade,
    Send(String),
    SocketEndpoint,
    InvocationRelays,
    HoldInvocationRelays,
    Outbound(crate::container_outbound::Action),
    Destroy,
}

// The immutable BusyBox scaffold runs its fixed idle command. The normal exec
// API starts a listener whose generation and request count survive a term move.
const SERVE: &str = r#"set -e
cat >/workspace/container-port-http <<'EOF_SERVER'
set -e
cr=$(printf '\r')
read -r method target version
key=''
while IFS= read -r line && [ "$line" != "$cr" ]; do
  case "$line" in sec-websocket-key:*) key=${line#*: }; key=${key%"$cr"};; esac
done
case "$target" in
/decline)
  printf 'HTTP/1.1 302 Found\r\nLocation: /\r\nContent-Length: 0\r\nConnection: close\r\n\r\n' ;;
/invocation-tcp)
  printf 0
  cat >/dev/null ;;
/socket)
  [ -n "$key" ]
  accept=$(printf '%s258EAFA5-E914-47DA-95CA-C5AB0DC85B11' "$key" | sha1sum | cut -d ' ' -f 1 | xxd -r -p | base64)
  printf x >> /workspace/container-port-upgrades
  printf 'HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: %s\r\nSec-WebSocket-Protocol: cellar.test\r\n\r\n' "$accept"
  printf '\201\0010'
  for value in 1 2 3; do
    set -- $(dd bs=1 count=7 2>/dev/null | od -An -tu1 -v)
    [ "$#" = 7 ] && [ "$1" = 129 ] && [ "$2" = 129 ] && [ "$(($3 ^ $7))" = "$((48 + value))" ] || exit 1
    printf '\201\001%s' "$value"
  done
  cat >/dev/null ;;
/)
  printf x >> /workspace/container-port-hits
  printf 'HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello' ;;
*) exit 1 ;;
esac
EOF_SERVER
: > /workspace/container-port-hits
: > /workspace/container-port-upgrades
setsid nc -lk -p 8080 -e /bin/sh /workspace/container-port-http </dev/null >/dev/null 2>&1 &
"#;

#[derive(Deserialize, Serialize)]
struct SocketState {
    id: u64,
    opened: bool,
    frames: Vec<String>,
    closes: Vec<Close>,
}

#[derive(Deserialize, Serialize)]
struct Close {
    code: u16,
    reason: String,
    was_clean: bool,
}

fn socket_state(context: &Context) -> Result<SocketState> {
    let state = context
        .storage()?
        .get_json(SOCKET_STATE)?
        .context("port socket state")?;
    Ok(serde_json::from_value(state)?)
}

pub(crate) fn websocket_event(context: &Context, invocation: Invocation) -> Result<Output> {
    let mut state = socket_state(context)?;
    match invocation {
        Invocation::WebSocketOpen { id, protocol } => {
            ensure!(id == state.id && !state.opened && protocol == PROTOCOL);
            ensure!(context.websocket(id)?.protocol() == PROTOCOL);
            state.opened = true;
        }
        Invocation::WebSocketMessage {
            id,
            data: Message::Text(text),
        } => {
            ensure!(id == state.id && state.opened && state.closes.is_empty());
            ensure!(text.len() == 1 && state.frames.len() < 8);
            state.frames.push(text);
        }
        Invocation::WebSocketClose {
            id,
            code,
            reason,
            was_clean,
        } => {
            ensure!(id == state.id && state.opened && state.closes.len() < 2);
            state.closes.push(Close {
                code,
                reason,
                was_clean,
            });
        }
        _ => anyhow::bail!("port probe requires a command or its WebSocket callback"),
    }
    context
        .storage()?
        .put_json(SOCKET_STATE, &serde_json::to_value(state)?)?;
    Ok(Output::Done)
}

async fn endpoint(context: &Context, container: &Container, path: &str) -> Result<Value> {
    let record = BindingJournal::open(context, BINDING)?
        .load(context)?
        .context("container binding checkpoint")?
        .record;
    ensure!(record.observation == BindingObservation::Confirmed);
    let hits = container
        .read_file(context, FilePath::new(path)?, 1024)
        .await?;
    ensure!(
        hits.iter().all(|byte| *byte == b'x'),
        "invalid container request count"
    );
    Ok(json!({
        "generation": record.generation,
        "resource": record.resource_id.context("container resource missing")?,
        "hits": hits.len(),
    }))
}

async fn invocation_relays(context: &Context, container: &Container, hold: bool) -> Result<Value> {
    let port = container.port(context, PORT)?;
    let tcp = port.connect(context, SocketOptions::default())?;
    tcp.opened().await?;
    let writer = tcp.writable.get_writer()?;
    writer
        .write(
            context,
            b"GET /invocation-tcp HTTP/1.1\r\nHost: container\r\n\r\n".to_vec(),
        )
        .await?;
    writer.release_lock();
    let reader = tcp.readable.get_reader()?;
    ensure!(reader.read(context).await? == b"0", "unexpected TCP reply");
    reader.release_lock();

    let headers = Headers::new();
    headers.set("sec-websocket-protocol", PROTOCOL)?;
    let UpgradeResponse::Upgraded(websocket) = port
        .connect_websocket(context, "ws://container/socket", headers)
        .await?
    else {
        anyhow::bail!("invocation WebSocket upgrade declined");
    };
    ensure!(websocket.protocol() == PROTOCOL);
    ensure!(matches!(
        websocket.next(context).await?,
        SocketEvent::Text(frame) if frame == "0"
    ));
    if hold {
        // Wait with both transports open and no response until the driver
        // transfers leadership. The server cannot send a second frame unasked.
        let _ = websocket.next(context).await?;
        anyhow::bail!("invocation WebSocket ended before returning a receipt");
    }
    websocket.send_text(context, "1")?;
    ensure!(matches!(
        websocket.next(context).await?,
        SocketEvent::Text(frame) if frame == "1"
    ));
    tcp.close(context).await?;
    Ok(json!({"tcp":"0","websocket":"1"}))
}

pub(crate) async fn execute(context: &Context, input: &str) -> Result<Value> {
    let container = context.container()?;
    match serde_json::from_str(input)? {
        Action::Start => {
            container.start(context, StartOptions::default()).await?;
            let output = container
                .exec_output(
                    context,
                    ExecOptions {
                        cmd: vec!["/bin/sh".into(), "-c".into(), SERVE.into()],
                        ..Default::default()
                    },
                    256,
                )
                .await?;
            ensure!(
                output.exit_code == 0,
                "container port listener did not start"
            );
            container
                .port(context, PORT)?
                .wait_ready(context, Duration::from_secs(3))
                .await?;
            Ok(json!({"started":true}))
        }
        Action::Fetch => {
            let response = container
                .port(context, PORT)?
                .fetch(context, OutboundRequest::get("http://container/"))
                .await?;
            ensure!(
                response.status == 200 && response.body == b"hello",
                "unexpected container port response"
            );
            endpoint(context, &container, HITS).await
        }
        Action::Decline => {
            let response = container
                .port(context, PORT)?
                .upgrade_websocket(context, "ws://container/decline", Headers::new())
                .await?;
            let UpgradeResponse::Declined(response) = response else {
                anyhow::bail!("the server accepted the declined-port probe");
            };
            ensure!(response.status == 302);
            Ok(json!({"status":response.status}))
        }
        Action::Upgrade => {
            if let Some(previous) = context.storage()?.get_json(SOCKET_STATE)? {
                let previous: SocketState = serde_json::from_value(previous)?;
                ensure!(!previous.closes.is_empty(), "port socket is still open");
            }
            let headers = Headers::new();
            headers.set("sec-websocket-protocol", PROTOCOL)?;
            let response = container
                .port(context, PORT)?
                .upgrade_websocket(context, "ws://container/socket", headers)
                .await?;
            let UpgradeResponse::Upgraded(socket) = response else {
                anyhow::bail!("the port socket upgrade declined");
            };
            ensure!(socket.protocol() == PROTOCOL);
            let id = socket.id();
            let state = SocketState {
                id,
                opened: false,
                frames: Vec::new(),
                closes: Vec::new(),
            };
            context
                .storage()?
                .put_json(SOCKET_STATE, &serde_json::to_value(state)?)?;
            Ok(json!({"id":id}))
        }
        Action::Send(frame) => {
            ensure!(matches!(frame.as_str(), "1" | "2" | "3"));
            let state = socket_state(context)?;
            ensure!(state.opened && state.closes.is_empty());
            context.websocket(state.id)?.send_text(context, frame)?;
            Ok(json!({"id":state.id}))
        }
        Action::SocketEndpoint => endpoint(context, &container, UPGRADE_HITS).await,
        action @ (Action::InvocationRelays | Action::HoldInvocationRelays) => {
            invocation_relays(
                context,
                &container,
                matches!(action, Action::HoldInvocationRelays),
            )
            .await
        }
        Action::Outbound(action) => {
            crate::container_outbound::execute(context, &container, action).await
        }
        Action::Destroy => {
            container.destroy(context).await?;
            Ok(json!({"destroyed":true}))
        }
    }
}
