// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Cell-owned containers. Retained handles require the current executing Context.
pub(crate) mod backend;
mod lifecycle;
mod native;
mod outbound;
mod port;
mod session;
mod telemetry;
pub use telemetry::LinuxRuntimeLoad;
mod values;
pub use crate::application::container_bindings::{
    BindingCheckpoint, BindingIntent, BindingJournal, BindingLifecycleGuard, BindingObservation,
    BindingRecord, MAX_BINDINGS, MAX_BINDING_BYTES,
};
pub use crate::application::container_controller::{
    ExecutionController, ExecutionControllerBackend, ExecutionControllerFailure,
    ExecutionControllerLimits, ExecutionControllerOptions, ExecutionOperation,
    ExecutionOperationKind, ExecutionOutcome, ExecutionPendingOperation,
};
pub use crate::application::container_execution::{
    ExecutionClaim, ExecutionFenceAuthority, ExecutionGrant,
};
pub use crate::application::container_supervision::{
    supervise, BackendIdentity, DeleteSafety, FencedMaintenanceBackend, MaintenanceAction,
    MaintenanceBackend, MaintenancePolicy, MaintenancePreparation, RetentionExpired, Supervision,
};
pub use crate::application::sandbox_catalog::{
    SandboxAllocation, SandboxAllocationPage, SandboxAllocationState, SandboxCatalog,
    SandboxExecutor, SandboxFailure, SandboxFailureKind, SandboxParent, SandboxParentState,
    SandboxReservation, MAX_SANDBOX_MESSAGE_BYTES,
};
use crate::application::{http, sockets, websocket, Context, HandlerFuture, InvocationAuthority};
pub use crate::container::{FileKind, FileMetadata, FilePath, TerminalSize, MAX_FILE_ENTRIES};
use crate::{application::consensus::CommandFailure, host_gates};
use anyhow::{anyhow, Result};
pub use backend::{
    AttachContainerPort, ContainerAdapter, ContainerFuture, ContainerPortRelay,
    ContainerPortStream, ContainerReply, ContainerRequest, ContainerSession,
    ContainerSessionRequest, PreparedContainerCall,
};
pub(crate) use lifecycle::{
    BackgroundAdmission, ForegroundProbe, InspectionAdmission, LifecycleHold, LifecycleLocks,
};
pub use outbound::{
    ContainerOutboundIngress, ContainerOutboundProtocol, ContainerOutboundRegistration,
};
use std::{sync::Arc, time::Duration};
pub use values::{ExecInfo, ExecOptions, ExecOutput, StartOptions};

/// Exact event authority; the provider must additionally fence accepted execution.
pub struct ProviderAuthority {
    authority: Arc<InvocationAuthority>,
}

impl Context {
    pub fn container_provider_authority(&self) -> Result<ProviderAuthority> {
        let authority = self.invocation_authority()?;
        anyhow::ensure!(
            self.identity().is_some(),
            "stateless handlers have no container"
        );
        anyhow::ensure!(
            self.facet().is_none(),
            "containers must be controlled by their root cell"
        );
        if let Some(storage) = &self.raft_storage {
            anyhow::ensure!(
                storage
                    .resources
                    .provider_bindings
                    .get()
                    .is_some_and(|bindings| !bindings.is_empty())
                    || storage
                        .resources
                        .sandbox_catalog
                        .load(std::sync::atomic::Ordering::Acquire),
                CommandFailure::UnsupportedCapability
            );
        }
        Ok(ProviderAuthority {
            authority: Arc::new(authority),
        })
    }

    /// Obtain the host-selected container without contacting its provider.
    pub fn container(&self) -> Result<Container> {
        if let Some(storage) = &self.raft_storage {
            let binding = storage
                .resources
                .container_adapter
                .get()
                .ok_or(CommandFailure::UnsupportedCapability)?;
            return Ok(Container(Owner::Shared(backend::Handle::new(
                self,
                binding.clone(),
            )?)));
        }
        Ok(Container(Owner::Native(native::Container::open(self)?)))
    }

    /// Resolve a host-selected named adapter against the current shared
    /// class's provider declaration. Used by the language provider bridge.
    #[doc(hidden)]
    pub fn named_container(&self, adapter: Arc<dyn ContainerAdapter>) -> Result<Container> {
        let binding = backend::Binding::new(adapter)?;
        Ok(Container(Owner::Shared(backend::Handle::named(
            self, binding,
        )?)))
    }

    /// Check the full provider declaration before a named bridge operation.
    #[doc(hidden)]
    pub fn check_named_container_binding(&self, identity: &BackendIdentity) -> Result<()> {
        self.check_binding_turn()?;
        if let Some(storage) = &self.raft_storage {
            anyhow::ensure!(
                storage
                    .resources
                    .provider_bindings
                    .get()
                    .and_then(|bindings| bindings.get(&identity.binding))
                    .is_some_and(|declaration| declaration.provider == identity.provider
                        && declaration.configuration_digest == identity.configuration_digest),
                CommandFailure::UnsupportedCapability
            );
        }
        Ok(())
    }
}

impl ProviderAuthority {
    pub fn check(&self, context: &Context) -> Result<()> {
        self.authority.check(context)
    }

    /// Prove the exact original invocation's required quorum/S3 minimum.
    pub fn before_effect(&self, context: &Context) -> HandlerFuture<()> {
        if let Err(error) = self.check(context) {
            return Box::pin(async move { Err(error) });
        }
        if context.raft_storage.is_some() {
            let flush = match context.storage() {
                Ok(storage) => storage.confirm_checkpoint(),
                Err(error) => return Box::pin(async move { Err(error) }),
            };
            let authority = self.authority.clone();
            let context = context.clone();
            return Box::pin(async move {
                flush.await?;
                authority.check(&context)
            });
        }
        let gate = host_gates::egress_gate_request(&context.io, cellule_logic::Channel::Container);
        let context = context.clone();
        Box::pin(async move {
            host_gates::await_egress_gate(gate)
                .await
                .map_err(anyhow::Error::msg)?;
            context.check_turn()
        })
    }
}

#[derive(Clone)]
enum Owner {
    Native(native::Container),
    Shared(backend::Handle),
}

/// Activation-bound handle; every operation takes its current executing Context.
#[derive(Clone)]
pub struct Container(Owner);

/// No shared-group provider owns a port connection or egress session yet, and
/// an adapter without `supports_sessions` owns no process or port session; see
/// `docs/design/multi-raft/primitives.md`. Callers run
/// the handle's ownership check first. The typed refusal then precedes every
/// source proof, lifecycle admission, adapter preparation, route capture and
/// provider I/O. It never consults a Fleet engine or a local network.
fn unowned_session<T: Send + 'static>() -> HandlerFuture<T> {
    Box::pin(async { Err(CommandFailure::UnsupportedCapability.into()) })
}

fn mapped<T: Send + 'static>(
    future: HandlerFuture<ContainerReply>,
    decode: fn(ContainerReply) -> Result<T>,
) -> HandlerFuture<T> {
    Box::pin(async move { decode(future.await?) })
}

fn done(reply: ContainerReply) -> Result<()> {
    match reply {
        ContainerReply::Done => Ok(()),
        _ => Err(anyhow!("invalid container adapter result")),
    }
}

impl Container {
    /// Latest admitted observation in this invocation; Start/Destroy update it.
    /// An uncertain lifecycle operation invalidates the snapshot.
    pub fn running(&self, context: &Context) -> Result<bool> {
        match &self.0 {
            Owner::Native(native) => native.running(context),
            Owner::Shared(shared) => shared.running(context),
        }
    }

    /// Wait for admitted startup and return its run or provider generation.
    pub fn start(&self, context: &Context, options: StartOptions) -> HandlerFuture<u64> {
        match &self.0 {
            Owner::Native(native) => native.start(context, options),
            Owner::Shared(shared) => mapped(
                shared.call(context, ContainerRequest::Start(options)),
                |reply| match reply {
                    ContainerReply::Started(run) => Ok(run),
                    _ => Err(anyhow!("invalid container Start result")),
                },
            ),
        }
    }

    pub fn destroy(&self, context: &Context) -> HandlerFuture<()> {
        match &self.0 {
            Owner::Native(native) => native.destroy(context),
            Owner::Shared(shared) => mapped(shared.call(context, ContainerRequest::Destroy), done),
        }
    }

    /// Wait for the current run to exit. Cancellation stops waiting.
    pub fn monitor(&self, context: &Context) -> HandlerFuture<i64> {
        match &self.0 {
            Owner::Native(native) => native.monitor(context),
            Owner::Shared(shared) => mapped(
                shared.call(context, ContainerRequest::Monitor),
                |reply| match reply {
                    ContainerReply::Exited(code) => Ok(code),
                    _ => Err(anyhow!("invalid container monitor result")),
                },
            ),
        }
    }

    pub fn signal(&self, context: &Context, signal: u32) -> HandlerFuture<()> {
        match &self.0 {
            Owner::Native(native) => native.signal(context, signal),
            Owner::Shared(shared) => {
                mapped(shared.call(context, ContainerRequest::Signal(signal)), done)
            }
        }
    }

    pub fn set_inactivity_timeout(
        &self,
        context: &Context,
        timeout: Duration,
    ) -> HandlerFuture<()> {
        match &self.0 {
            Owner::Native(native) => native.set_inactivity_timeout(context, timeout),
            Owner::Shared(shared) => mapped(
                shared.call(context, ContainerRequest::SetInactivityTimeout(timeout)),
                done,
            ),
        }
    }

    /// A lost or cancelled file mutation remains uncertain.
    pub fn write_file(
        &self,
        context: &Context,
        path: FilePath,
        data: Vec<u8>,
        mode: u32,
    ) -> HandlerFuture<()> {
        match &self.0 {
            Owner::Native(native) => native.write_file(context, path, data, mode),
            Owner::Shared(shared) => mapped(
                shared.call(context, ContainerRequest::WriteFile { path, data, mode }),
                done,
            ),
        }
    }

    /// Read bounded regular-file bytes without extracting them onto the host.
    pub fn read_file(
        &self,
        context: &Context,
        path: FilePath,
        max_bytes: usize,
    ) -> HandlerFuture<Vec<u8>> {
        match &self.0 {
            Owner::Native(native) => native.read_file(context, path, max_bytes),
            Owner::Shared(shared) => mapped(
                shared.call(context, ContainerRequest::ReadFile { path, max_bytes }),
                |reply| match reply {
                    ContainerReply::Bytes(bytes) => Ok(bytes),
                    _ => Err(anyhow!("invalid container file result")),
                },
            ),
        }
    }

    /// Obtain portable metadata under current ownership and the source gate.
    pub fn stat_file(&self, context: &Context, path: FilePath) -> HandlerFuture<FileMetadata> {
        match &self.0 {
            Owner::Native(native) => native.stat_file(context, path),
            Owner::Shared(shared) => mapped(
                shared.call(context, ContainerRequest::StatFile(path)),
                |reply| match reply {
                    ContainerReply::Metadata(metadata) => Ok(metadata),
                    _ => Err(anyhow!("invalid container metadata result")),
                },
            ),
        }
    }

    /// List bounded direct children, sorted by name; partial listings refuse.
    pub fn list_files(
        &self,
        context: &Context,
        path: FilePath,
        max_bytes: usize,
        max_entries: usize,
    ) -> HandlerFuture<Vec<FileMetadata>> {
        match &self.0 {
            Owner::Native(native) => native.list_files(context, path, max_bytes, max_entries),
            Owner::Shared(shared) => mapped(
                shared.call(
                    context,
                    ContainerRequest::ListFiles {
                        path,
                        max_bytes,
                        max_entries,
                    },
                ),
                |reply| match reply {
                    ContainerReply::Entries(entries) => Ok(entries),
                    _ => Err(anyhow!("invalid container directory result")),
                },
            ),
        }
    }

    /// Start an interactive process owned by this activation and run.
    /// On shared groups the provider owns the process streams and only this
    /// invocation can use the returned handle. Opening is one provider
    /// mutation whose lost reply is reconciled, never replayed. The session
    /// ends at the invocation's deadline or a new owner's claim; nothing
    /// reconnects. Adapters without sessions refuse with `UnsupportedCapability`
    /// before any effect.
    pub fn exec(&self, context: &Context, options: ExecOptions) -> HandlerFuture<Exec> {
        match &self.0 {
            Owner::Native(native) => {
                let future = native.exec(context, options);
                Box::pin(async move { Ok(Exec(Process::Native(future.await?))) })
            }
            Owner::Shared(shared) => {
                if let Err(error) = shared.check(context) {
                    return Box::pin(async move { Err(error) });
                }
                if !shared.supports_sessions() {
                    return unowned_session();
                }
                let opening = shared.call(context, ContainerRequest::Exec(options));
                let container = shared.clone();
                let context = context.clone();
                Box::pin(async move {
                    match opening.await? {
                        ContainerReply::Session(session) => Ok(Exec(Process::Shared(Box::new(
                            session::Exec::new(&context, container, session)?,
                        )))),
                        _ => Err(anyhow!("invalid container exec result")),
                    }
                })
            }
        }
    }

    /// Execute one bounded command and join its output under this invocation.
    /// Shared-group adapters retain the original operation identity and fence;
    /// an ambiguous response never causes the command to run again.
    pub fn exec_output(
        &self,
        context: &Context,
        options: ExecOptions,
        max_bytes: usize,
    ) -> HandlerFuture<ExecOutput> {
        match &self.0 {
            Owner::Native(native) => {
                let future = native.exec(context, options);
                let context = context.clone();
                Box::pin(async move { future.await?.output(&context, max_bytes).await })
            }
            Owner::Shared(shared) => mapped(
                shared.call(context, ContainerRequest::ExecOutput { options, max_bytes }),
                |reply| match reply {
                    ContainerReply::Execution(output) => Ok(output),
                    _ => Err(anyhow!("invalid container execution result")),
                },
            ),
        }
    }

    /// Obtain a capability for one container port. On shared groups the
    /// provider reaches the port through a fenced relay inside the container:
    /// `wait_ready` is one observation, `fetch` one receipted mutation and
    /// `upgrade_websocket` opens a leased session with a supporting adapter.
    /// Invocation-scoped connections require separate adapter support.
    pub fn port(&self, context: &Context, port: u16) -> Result<Port> {
        match &self.0 {
            Owner::Native(native) => Ok(Port(PortOwner::Native(native.port(context, port)?))),
            Owner::Shared(shared) => {
                shared.check(context)?;
                if !shared.supports_sessions() {
                    return Err(CommandFailure::UnsupportedCapability.into());
                }
                Ok(Port(PortOwner::Shared(port::Port::new(
                    context,
                    shared.clone(),
                    port,
                )?)))
            }
        }
    }

    /// Whether the selected container adapter can own an HTTP interceptor.
    pub fn supports_outbound_http(&self, context: &Context) -> Result<bool> {
        match &self.0 {
            Owner::Native(native) => native.supports_outbound_http(context),
            Owner::Shared(shared) => {
                shared.supports_outbound(context, ContainerOutboundProtocol::Http)
            }
        }
    }

    /// Whether the selected container adapter can own an HTTPS interceptor.
    pub fn supports_outbound_https(&self, context: &Context) -> Result<bool> {
        match &self.0 {
            Owner::Native(native) => native.supports_outbound_https(context),
            Owner::Shared(shared) => {
                shared.supports_outbound(context, ContainerOutboundProtocol::Https)
            }
        }
    }

    /// Route container HTTP to `target` through a declared service or export.
    pub fn intercept_outbound_http(
        &self,
        context: &Context,
        target: &str,
        fetcher: &crate::application::service::Fetcher,
    ) -> HandlerFuture<()> {
        match &self.0 {
            Owner::Native(native) => native.intercept_outbound_http(context, target, fetcher),
            Owner::Shared(shared) => shared.install_outbound(
                context,
                ContainerOutboundProtocol::Http,
                || cellule_egress::HttpTarget::parse(target),
                fetcher,
            ),
        }
    }

    pub fn intercept_all_outbound_http(
        &self,
        context: &Context,
        fetcher: &crate::application::service::Fetcher,
    ) -> HandlerFuture<()> {
        match &self.0 {
            Owner::Native(native) => native.intercept_all_outbound_http(context, fetcher),
            Owner::Shared(shared) => shared.install_outbound(
                context,
                ContainerOutboundProtocol::Http,
                || Ok(cellule_egress::HttpTarget::all()),
                fetcher,
            ),
        }
    }

    pub fn intercept_outbound_https(
        &self,
        context: &Context,
        target: &str,
        fetcher: &crate::application::service::Fetcher,
    ) -> HandlerFuture<()> {
        match &self.0 {
            Owner::Native(native) => native.intercept_outbound_https(context, target, fetcher),
            Owner::Shared(shared) => shared.install_outbound(
                context,
                ContainerOutboundProtocol::Https,
                || cellule_egress::HttpTarget::https(target),
                fetcher,
            ),
        }
    }
}

/// Port capability. A native port addresses the engine directly. A
/// shared-group port is reached through the provider's fenced relay.
#[derive(Clone)]
pub struct Port(PortOwner);

#[derive(Clone)]
enum PortOwner {
    Native(native::Port),
    Shared(port::Port),
}

impl Port {
    pub fn connect(
        &self,
        context: &Context,
        options: sockets::SocketOptions,
    ) -> Result<sockets::Socket> {
        match &self.0 {
            PortOwner::Native(native) => native.connect(context, options),
            PortOwner::Shared(shared) => shared.connect(context, options),
        }
    }

    pub fn wait_ready(&self, context: &Context, timeout: Duration) -> HandlerFuture<()> {
        match &self.0 {
            PortOwner::Native(native) => native.wait_ready(context, timeout),
            PortOwner::Shared(shared) => shared.wait_ready(context, timeout),
        }
    }

    /// Redirects are returned, never followed. On shared groups the request
    /// body must be in hand, and the response is read whole within the
    /// provider's body bound.
    pub fn fetch(
        &self,
        context: &Context,
        request: http::OutboundRequest,
    ) -> HandlerFuture<crate::engine_api::HttpResponse> {
        match &self.0 {
            PortOwner::Native(native) => native.fetch(context, request),
            PortOwner::Shared(shared) => shared.fetch(context, request),
        }
    }

    pub fn connect_websocket(
        &self,
        context: &Context,
        url: &str,
        headers: http::Headers,
    ) -> HandlerFuture<websocket::UpgradeResponse> {
        match &self.0 {
            PortOwner::Native(native) => native.connect_websocket(context, url, headers),
            PortOwner::Shared(shared) => shared.connect_websocket(context, url, headers),
        }
    }

    pub fn upgrade_websocket(
        &self,
        context: &Context,
        url: &str,
        headers: http::Headers,
    ) -> HandlerFuture<websocket::UpgradeResponse> {
        match &self.0 {
            PortOwner::Native(native) => native.upgrade_websocket(context, url, headers),
            PortOwner::Shared(shared) => {
                shared.upgrade_websocket(context, url, headers, Vec::new())
            }
        }
    }

    /// Open a leased port WebSocket with durable session tags on a shared Raft
    /// cell. The tags are available to the open callback and later invocations
    /// through `WebSocket::tags` and `Context::websockets`.
    ///
    /// A native port refuses nonempty tags with `UnsupportedCapability`.
    pub fn upgrade_websocket_with_tags(
        &self,
        context: &Context,
        url: &str,
        headers: http::Headers,
        tags: Vec<String>,
    ) -> HandlerFuture<websocket::UpgradeResponse> {
        match &self.0 {
            PortOwner::Native(native) if tags.is_empty() => {
                native.upgrade_websocket(context, url, headers)
            }
            PortOwner::Native(_) => port::refused(
                crate::application::consensus::CommandFailure::UnsupportedCapability.into(),
            ),
            PortOwner::Shared(shared) => shared.upgrade_websocket(context, url, headers, tags),
        }
    }
}

/// Native process streams retain the activation and run that allocated them.
/// Shared-group streams belong to the provider and to the opening invocation;
/// every other invocation refuses the handle. See `Container::exec`.
pub struct Exec(Process);

enum Process {
    Native(native::Exec),
    Shared(Box<session::Exec>),
}

impl Exec {
    pub fn info(&self, context: &Context) -> Result<ExecInfo> {
        match &self.0 {
            Process::Native(native) => native.info(context),
            Process::Shared(shared) => shared.info(context),
        }
    }

    pub async fn resize(&self, context: &Context, cols: u16, rows: u16) -> Result<()> {
        match &self.0 {
            Process::Native(native) => native.resize(context, cols, rows).await,
            Process::Shared(shared) => shared.resize(context, cols, rows).await,
        }
    }

    pub async fn read_stdout(&self, context: &Context) -> Result<Vec<u8>> {
        match &self.0 {
            Process::Native(native) => native.read_stdout(context).await,
            Process::Shared(shared) => shared.read_stdout(context).await,
        }
    }

    pub async fn read_stderr(&self, context: &Context) -> Result<Vec<u8>> {
        match &self.0 {
            Process::Native(native) => native.read_stderr(context).await,
            Process::Shared(shared) => shared.read_stderr(context).await,
        }
    }

    /// A shared-group write whose delivery stays unknown after its session
    /// ends fails with a typed ambiguity, and the handle refuses later writes.
    pub async fn write(&self, context: &Context, bytes: impl AsRef<[u8]>) -> Result<()> {
        match &self.0 {
            Process::Native(native) => native.write(context, bytes).await,
            Process::Shared(shared) => shared.write(context, bytes.as_ref()).await,
        }
    }

    pub async fn close_stdin(&self, context: &Context) -> Result<()> {
        match &self.0 {
            Process::Native(native) => native.close_stdin(context).await,
            Process::Shared(shared) => shared.close_stdin(context).await,
        }
    }

    pub async fn wait(&self, context: &Context) -> Result<i64> {
        match &self.0 {
            Process::Native(native) => native.wait(context).await,
            Process::Shared(shared) => shared.wait(context).await,
        }
    }

    /// Signal only a PID verified inside the container. Without one, a
    /// shared-group handle refuses with `UnsupportedCapability`.
    pub async fn kill(&self, context: &Context, signal: u32) -> Result<()> {
        match &self.0 {
            Process::Native(native) => native.kill(context, signal).await,
            Process::Shared(shared) => shared.kill(context, signal).await,
        }
    }

    pub async fn output(self, context: &Context, max_bytes: usize) -> Result<ExecOutput> {
        match self.0 {
            Process::Native(native) => native.output(context, max_bytes).await,
            Process::Shared(shared) => (*shared).output(context, max_bytes).await,
        }
    }
}
