// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{
    clone::StructuredValue,
    containers::{
        BackendIdentity, BindingCheckpoint, BindingIntent, BindingJournal, BindingObservation,
        Container, DeleteSafety, ExecOptions, ExecutionFenceAuthority, ExecutionGrant,
        FencedMaintenanceBackend, FilePath, MaintenanceAction, MaintenancePolicy,
        MaintenancePreparation, StartOptions, Supervision,
    },
    http::{Headers, OutboundRequest},
    sockets::SocketOptions,
    websocket::{Message, SocketEvent, UpgradeResponse, WebSocket},
    Context, ExecutionDomain, HandlerFuture, Invocation, Output,
};
use cellule_container::{
    controller::{
        remote::{ClientTls, RemoteController},
        ControllerProvider, NativeContainerAdapter,
    },
    Limits,
};
use cellule_primitive_coverage::controller_manifest::{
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
const PROTOCOL: &str = "cellule.test";
const SOCKET_TAG: &str = "container-port";
pub(crate) const SOCKET_STATE: &str = "container-port-socket-state";

#[derive(Clone)]
pub(crate) struct Fixture {
    pub adapter: Arc<NativeContainerAdapter>,
    pub supervision: Option<Supervision>,
}

/// The designated voter retains the same fenced registration but cannot run
/// maintenance. Refuse during preparation, before the scheduler activates a
/// controller claim or sends an operation.
struct HeldMaintenance(Arc<ControllerProvider>);

impl FencedMaintenanceBackend for HeldMaintenance {
    fn identity(&self) -> BackendIdentity {
        FencedMaintenanceBackend::identity(self.0.as_ref())
    }

    fn authority(&self) -> Arc<dyn ExecutionFenceAuthority> {
        FencedMaintenanceBackend::authority(self.0.as_ref())
    }

    fn delete_safety(&self) -> DeleteSafety {
        FencedMaintenanceBackend::delete_safety(self.0.as_ref())
    }

    fn prepare(
        &self,
        _: &BindingCheckpoint,
        _: MaintenanceAction,
    ) -> Result<MaintenancePreparation> {
        Err(cellule::sdk::consensus::CommandFailure::Unavailable.into())
    }

    fn maintain(
        self: Arc<Self>,
        _: Context,
        _: BindingCheckpoint,
        _: MaintenanceAction,
        _: ExecutionGrant,
    ) -> HandlerFuture<()> {
        Box::pin(async { Err(cellule::sdk::consensus::CommandFailure::Unavailable.into()) })
    }
}

pub(crate) fn fixture(
    domain: Arc<ExecutionDomain>,
    path: &Path,
    supervised: bool,
    holds_maintenance: bool,
) -> Result<Fixture> {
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
    let provider = Arc::new(ControllerProvider::from_endpoint(controller)?);
    let adapter = Arc::new(NativeContainerAdapter::new(
        provider.clone(),
        Limits {
            max_body_bytes: 4096,
        },
    )?);
    let supervision = if supervised {
        let backend: Arc<dyn FencedMaintenanceBackend> = if holds_maintenance {
            Arc::new(HeldMaintenance(provider))
        } else {
            provider
        };
        let mut supervision = Supervision::default();
        supervision.register_fenced(
            backend,
            MaintenancePolicy {
                // Exercise more than one successor attempt inside the probe's
                // existing observation window. Slot 0 still refuses all attempts.
                inspect_interval_ms: 2_000,
                maximum_lifetime_ms: 86_400_000,
                attempt_timeout_ms: 15_000,
                idle_timeout_ms: None,
            },
        )?;
        Some(supervision)
    } else {
        None
    };
    Ok(Fixture {
        adapter,
        supervision,
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Action {
    Start,
    Fetch,
    Decline,
    Upgrade,
    UpgradePeerClose,
    UpgradeCellClose,
    Close,
    Send(String),
    SocketEndpoint,
    InvocationRelays,
    HoldInvocationRelays,
    Outbound(crate::container_outbound::Action),
    StageDelete,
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
/socket|/leased-socket|/peer-close|/cell-close)
  [ -n "$key" ]
  accept=$(printf '%s258EAFA5-E914-47DA-95CA-C5AB0DC85B11' "$key" | sha1sum | cut -d ' ' -f 1 | xxd -r -p | base64)
  printf x >> /workspace/container-port-upgrades
  printf 'HTTP/1.1 101 Switching Protocols\r\nConnection: Upgrade\r\nUpgrade: websocket\r\nSec-WebSocket-Accept: %s\r\nSec-WebSocket-Protocol: cellule.test\r\n\r\n' "$accept"
  printf '\201\0010'
  if [ "$target" = /peer-close ] || [ "$target" = /cell-close ]; then
    if [ "$target" = /peer-close ]; then
      printf '\210\006\003\350peer'
    fi
    set -- $(dd bs=1 count=12 2>/dev/null | od -An -tu1 -v)
    [ "$#" = 12 ] && [ "$1" = 136 ] && [ "$2" = 134 ] || exit 1
    [ "$(($3 ^ $7))" = 3 ] && [ "$(($4 ^ $8))" = 232 ] || exit 1
    if [ "$target" = /peer-close ]; then
      [ "$(($5 ^ $9))" = 112 ] && [ "$(($6 ^ ${10}))" = 101 ] || exit 1
      [ "$(($3 ^ ${11}))" = 101 ] && [ "$(($4 ^ ${12}))" = 114 ] || exit 1
      printf 'peer\n' >> /workspace/container-port-close-witness
    else
      [ "$(($5 ^ $9))" = 99 ] && [ "$(($6 ^ ${10}))" = 101 ] || exit 1
      [ "$(($3 ^ ${11}))" = 108 ] && [ "$(($4 ^ ${12}))" = 108 ] || exit 1
      printf 'cell\n' >> /workspace/container-port-close-witness
    fi
    exit 0
  fi
  for value in 1 2 3; do
    set -- $(dd bs=1 count=7 2>/dev/null | od -An -tu1 -v)
    [ "$#" = 7 ] && [ "$1" = 129 ] && [ "$2" = 129 ] && [ "$(($3 ^ $7))" = "$((48 + value))" ] || exit 1
    if [ "$target" = /leased-socket ] && [ "$value" = 2 ]; then
      printf '\201\004ping'
      set -- $(dd bs=1 count=10 2>/dev/null | od -An -tu1 -v)
      [ "$#" = 10 ] && [ "$1" = 129 ] && [ "$2" = 132 ] || exit 1
      [ "$(($3 ^ $7))" = 112 ] && [ "$(($4 ^ $8))" = 111 ] || exit 1
      [ "$(($5 ^ $9))" = 110 ] && [ "$(($6 ^ ${10}))" = 103 ] || exit 1
    fi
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
: > /workspace/container-port-close-witness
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

fn leased_socket(context: &Context, state: &SocketState) -> Result<WebSocket> {
    let socket = context.websocket(state.id)?;
    ensure!(socket.protocol() == PROTOCOL);
    ensure!(socket.tags(context)? == [SOCKET_TAG]);
    ensure!(
        context
            .websockets(Some(SOCKET_TAG))?
            .iter()
            .map(WebSocket::id)
            .eq([state.id]),
        "the durable port tag did not select exactly the original socket"
    );
    let attachment = socket
        .deserialize_attachment(context)?
        .context("leased port attachment")?
        .to_json()?;
    ensure!(
        attachment == json!(state.frames.len()),
        "the restored port attachment differs from the committed frame count"
    );
    Ok(socket)
}

pub(crate) fn websocket_event(context: &Context, invocation: Invocation) -> Result<Output> {
    let mut state = socket_state(context)?;
    match invocation {
        Invocation::WebSocketOpen { id, protocol } => {
            ensure!(id == state.id && !state.opened && protocol == PROTOCOL);
            leased_socket(context, &state)?;
            state.opened = true;
        }
        Invocation::WebSocketMessage {
            id,
            data: Message::Text(text),
        } => {
            ensure!(id == state.id && state.opened && state.closes.is_empty());
            ensure!(text.len() == 1 && state.frames.len() < 8);
            let socket = leased_socket(context, &state)?;
            if text == "2" {
                ensure!(
                    socket.auto_response_timestamp(context)?.is_some(),
                    "the port owner did not report its automatic reply time"
                );
            }
            state.frames.push(text);
            socket.serialize_attachment(
                context,
                &StructuredValue::from_json(json!(state.frames.len()))?,
            )?;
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

pub(crate) async fn execute(context: &Context, input: &str, supervised: bool) -> Result<Value> {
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
        action @ (Action::Upgrade | Action::UpgradePeerClose | Action::UpgradeCellClose) => {
            if let Some(previous) = context.storage()?.get_json(SOCKET_STATE)? {
                let previous: SocketState = serde_json::from_value(previous)?;
                ensure!(!previous.closes.is_empty(), "port socket is still open");
            }
            let headers = Headers::new();
            headers.set("sec-websocket-protocol", PROTOCOL)?;
            let url = match action {
                Action::UpgradePeerClose => "ws://container/peer-close",
                Action::UpgradeCellClose => "ws://container/cell-close",
                _ => "ws://container/leased-socket",
            };
            let response = container
                .port(context, PORT)?
                .upgrade_websocket_with_tags(context, url, headers, vec![SOCKET_TAG.into()])
                .await?;
            let UpgradeResponse::Upgraded(socket) = response else {
                anyhow::bail!("the port socket upgrade declined");
            };
            ensure!(socket.protocol() == PROTOCOL);
            socket.serialize_attachment(context, &StructuredValue::from_json(json!(0))?)?;
            context.set_websocket_auto_response(Some(("ping".into(), "pong".into())))?;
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
        Action::Close => {
            let state = socket_state(context)?;
            ensure!(state.opened && state.closes.is_empty());
            leased_socket(context, &state)?.close(context, 1000, "cell")?;
            Ok(json!({"id":state.id}))
        }
        Action::Send(frame) => {
            ensure!(matches!(frame.as_str(), "1" | "2" | "3"));
            let state = socket_state(context)?;
            ensure!(state.opened && state.closes.is_empty());
            leased_socket(context, &state)?.send_text(context, frame)?;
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
        Action::StageDelete => {
            ensure!(
                supervised,
                "staging a delete requires the supervised recovery fixture"
            );
            let journal = BindingJournal::open(context, BINDING)?;
            let _lifecycle = journal.lock_lifecycle(context).await?;
            let current = journal
                .load(context)?
                .context("container binding checkpoint")?;
            let mut record = current.record;
            ensure!(
                record.intent == BindingIntent::Running
                    && record.observation == BindingObservation::Confirmed,
                "the original container must be confirmed running"
            );
            record.intent = BindingIntent::Deleted;
            record.observation = BindingObservation::Pending;
            // The normal command receipt proves the desired state and schedules
            // maintenance. This action makes no provider Delete call.
            let pending = journal.prepare_exchange(context, Some(current.revision), record)?;
            Ok(json!({
                "resource": pending.record.resource_id.context("container resource missing")?,
                "generation": pending.record.generation,
                "revision": pending.revision,
                "intent": pending.record.intent,
                "observation": pending.record.observation,
            }))
        }
        Action::Destroy => {
            container.destroy(context).await?;
            Ok(json!({"destroyed":true}))
        }
    }
}
