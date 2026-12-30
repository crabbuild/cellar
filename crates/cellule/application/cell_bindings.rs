// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Ordinary cell bindings retain their host, incarnation and child identity
//! contracts separately from the source invocation's own durability proof.

use super::storage::{RaftDispatch, RaftDispatchIo};
use super::{consensus::*, HandlerFuture};
use super::{Context, Storage};
use crate::engine_api::RpcData;
use crate::raft::cell_groups::{CellRoutingLimits, DispatchFailure, DispatchFault};
use crate::raft::completion::RuntimeError;
use crate::raft::execution::binding_seal::{PrepareRead, PrepareSource, TargetOperation};
use anyhow::Result;
use sha2::{Digest, Sha256};
use std::sync::Arc;
use std::sync::Mutex;
use std::time::Duration;

#[derive(Clone)]
pub(crate) struct Route {
    pub cluster: ClusterId,
    pub namespace: NamespaceId,
    pub cell: CellId,
    pub schema: [u8; 32],
    pub contract: OperationContract,
    pub admission: CommandAdmission,
    pub durability: Durability,
    pub max_input_bytes: usize,
    pub max_result_bytes: usize,
    pub max_retry_window_ms: u64,
    pub json_only: bool,
    pub history_hint: Option<CellHistory>,
}

/// The node installs an erased weak owner. A cached application object or a
/// parked invocation cannot keep the node's external SDK lifetime alive.
pub(crate) type BufferLease = Arc<dyn Send + Sync>;

pub(crate) trait Host: Send + Sync {
    fn container_outbound(
        &self,
        history: CellHistory,
        fence: crate::raft::cell_groups::CellActivationFence,
        call: super::consensus::native_container_outbound::Call,
        timeout: Duration,
    ) -> HandlerFuture<crate::engine_api::HttpResponse>;

    /// Immutable declared execution policy only; no enrollment or I/O authority.
    fn sandbox_configuration(
        &self,
        _source: &CellHistory,
        _configuration: [u8; 32],
        _scope: &str,
    ) -> Result<String> {
        anyhow::bail!(CommandFailure::UnsupportedCapability)
    }

    /// A pending data locator from an already applied target. This performs no
    /// I/O or enrollment and grants no execution or publication authority.
    fn prepare_kv_payload(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
        digest: [u8; 32],
        length: u64,
    ) -> Result<
        Option<(
            CellHistory,
            crate::raft::cell_groups::CellGroupPayloadReference,
        )>,
    >;

    fn kv_payload_store(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
    ) -> Result<crate::raft::cell_groups::CellGroupPayloadStore>;

    fn kv_binding_payload_store(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        target: &CellHistory,
    ) -> Result<crate::raft::cell_groups::CellGroupPayloadStore>;

    fn admit(&self, group: GroupHistory, bytes: usize) -> Result<BufferLease>;

    fn route(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
        method: &str,
    ) -> Result<Route>;

    fn queue_redrive_route(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
    ) -> Result<Route>;

    fn read_route(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
        method: &str,
    ) -> Result<Route>;

    /// The KV get or list query behind the same binding authorization, with
    /// any applied target locator. None keeps the call on its command.
    fn kv_read_route(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
        method: &str,
    ) -> Result<Option<Route>>;

    fn event_route(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
        method: &str,
        authority: &super::consensus::native_event_rpc::Authority,
    ) -> Result<Route>;

    fn query(&self, route: Route, input: Vec<u8>, timeout: Duration) -> HandlerFuture<RpcData>;

    fn resolve(&self, route: Route, timeout: Duration) -> HandlerFuture<Option<CellHistory>>;

    fn enroll(
        &self,
        history: CellHistory,
        creation: ProposalId,
        durability: Durability,
        timeout: Duration,
    ) -> HandlerFuture<()>;

    fn prove_binding_source(
        &self,
        source: crate::raft::execution::binding_seal::PrepareSource,
        timeout: Duration,
    ) -> HandlerFuture<bool>;

    fn binding_target(
        &self,
        history: CellHistory,
        schema: [u8; 32],
        operation: crate::raft::execution::binding_seal::TargetOperation,
        timeout: Duration,
    ) -> HandlerFuture<crate::raft::execution::binding_seal::TargetReceipt>;

    /// Recovery follows a proven source claim. It may finish the exact durable
    /// enrollment intent, but never dispatches the expired business input.
    fn retire(
        &self,
        pending: crate::storage::raft_binding_recovery::Pending,
        timeout: Duration,
    ) -> HandlerFuture<bool>;

    fn command(
        &self,
        history: CellHistory,
        contract: OperationContract,
        input: Vec<u8>,
        options: CommandOptions,
        admission: CommandAdmission,
        arm: PrepareSource,
    ) -> HandlerFuture<CommandReceipt>;
}

#[derive(Clone)]
pub(crate) struct Source {
    pub host: Arc<dyn Host>,
    pub history: CellHistory,
    pub group: GroupHistory,
    pub term: u64,
    pub parent: CommandId,
    pub parent_fingerprint: [u8; 32],
    pub configuration: [u8; 32],
    pub retry_until_ms: u64,
    pub now_unix_millis: u64,
    pub durability: Durability,
    pub deadline_unix_ms: Option<u64>,
    pub hint: Arc<Mutex<Option<Hint>>>,
}

pub(crate) struct Hint {
    history: CellHistory,
    _lease: BufferLease,
}

impl Source {
    /// This invocation's last verified target when it is the routed cell. It
    /// is only a locator: every later call still proves its own authority.
    fn target_hint(&self, route: &Route) -> Option<CellHistory> {
        self.hint
            .lock()
            .unwrap()
            .as_ref()
            .map(|hint| hint.history.clone())
            .filter(|history| {
                history.cluster == route.cluster
                    && history.namespace == route.namespace
                    && history.cell == route.cell
            })
    }
}

#[derive(Clone)]
pub(crate) struct Intent {
    pub parent: CommandId,
    pub ordinal: u64,
    pub epoch: [u8; 16],
    pub lane: u64,
    pub serial: u64,
    pub source_group: GroupHistory,
    pub source_term: u64,
    pub source_durability: Durability,
    pub deadline_unix_ms: u64,
    pub fingerprint: [u8; 32],
    pub route: Route,
    pub candidate: CellHistory,
    pub creation: ProposalId,
    pub enroll: bool,
    pub child: CommandId,
    pub retry_until_ms: u64,
    pub input: Vec<u8>,
}

impl Intent {
    pub(crate) fn prepare(
        source: &Source,
        route: Route,
        input: Vec<u8>,
        ordinal: u64,
        lane: u64,
        serial: u64,
    ) -> Result<Self> {
        anyhow::ensure!(
            source.group.same_namespace(&source.history) && source.term != 0,
            CommandFailure::Unavailable
        );
        anyhow::ensure!(
            input.len() <= route.max_input_bytes,
            CommandFailure::Overloaded
        );
        anyhow::ensure!(
            source
                .retry_until_ms
                .checked_sub(source.now_unix_millis)
                .is_some_and(|window| window <= route.max_retry_window_ms),
            CommandFailure::Overloaded
        );
        let mut hash = Sha256::new();
        hash.update(b"cellule-native-binding-client-1");
        hash.update(crate::raft::cell_groups::cell_image_history_digest(
            &source.history,
        ));
        hash.update(lane.to_be_bytes());
        let mut client: [u8; 32] = hash.finalize().into();
        client[..4].copy_from_slice(b"RCB1");
        let child = CommandId::new(ClientId::new(client[..16].try_into()?)?, 1)?;
        let mut hash = Sha256::new();
        hash.update(b"cellule-native-binding-enrollment-1");
        hash.update(client);
        hash.update(serial.to_be_bytes());
        let mut creation: [u8; 32] = hash.finalize().into();
        creation[0] |= 1;
        creation[16] |= 1;
        let hint = route
            .history_hint
            .clone()
            .or_else(|| source.target_hint(&route));
        let enroll = hint.is_none();
        let candidate = hint.unwrap_or(CellHistory {
            cluster: route.cluster,
            namespace: route.namespace,
            cell: route.cell.clone(),
            incarnation: IncarnationId::new(creation[16..].try_into()?)?,
        });
        let mut hash = Sha256::new();
        hash.update(b"cellule-native-binding-intent-1");
        hash.update(source.parent.client.bytes());
        hash.update(source.parent.sequence().to_be_bytes());
        hash.update(ordinal.to_be_bytes());
        hash.update(source.parent_fingerprint);
        hash.update(source.group.cluster.bytes());
        hash.update(source.group.namespace.bytes());
        hash.update(source.group.group.bytes());
        hash.update(source.group.incarnation.bytes());
        hash.update(source.term.to_be_bytes());
        hash.update(source.configuration);
        hash.update(client);
        hash.update(creation);
        hash.update(serial.to_be_bytes());
        let deadline_unix_ms = source.deadline_unix_ms.ok_or(CommandFailure::Unavailable)?;
        hash.update(deadline_unix_ms.to_be_bytes());
        hash.update([match source.durability {
            Durability::Quorum => 1,
            Durability::S3 => 2,
        }]);
        hash.update(source.retry_until_ms.to_be_bytes());
        hash.update(candidate.incarnation.bytes());
        hash.update([u8::from(enroll)]);
        hash.update(route.cluster.bytes());
        hash.update(route.namespace.bytes());
        hash.update((route.cell.as_str().len() as u64).to_be_bytes());
        hash.update(route.cell.as_str().as_bytes());
        hash.update(route.schema);
        hash.update(route.contract.operation.as_bytes());
        hash.update(route.contract.digest);
        hash.update([match route.durability {
            Durability::Quorum => 1,
            Durability::S3 => 2,
        }]);
        hash.update(command_request_digest(&input));
        Ok(Self {
            parent: source.parent,
            ordinal,
            epoch: source.history.incarnation.bytes(),
            lane,
            serial,
            source_group: source.group,
            source_term: source.term,
            source_durability: source.durability,
            deadline_unix_ms,
            fingerprint: hash.finalize().into(),
            route,
            candidate,
            creation: ProposalId::new(creation[..16].try_into()?)?,
            enroll,
            child,
            retry_until_ms: source.retry_until_ms,
            input,
        })
    }
}

/// A stateless call can lose its creation response before a business command
/// exists. Reconcile this exact history and creation at the original minimum;
/// an ambiguous creation never authorizes a new incarnation or business replay.
#[derive(Debug)]
pub struct EnrollmentCallError {
    /// Reuse this original proposal when reconciling the creation.
    pub creation: ProposalId,
    /// Original candidate history, including its proposed incarnation.
    pub target: CellHistory,
    /// Independently required target durability, including namespace policy.
    pub minimum: Durability,
    /// Concerns creation; no business command has been submitted yet.
    pub ambiguous: bool,
    pub cause: anyhow::Error,
}

impl std::fmt::Display for EnrollmentCallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "cell binding enrollment {:?} for {:?}, ambiguous={}: {}",
            self.creation, self.target, self.ambiguous, self.cause
        )
    }
}

impl std::error::Error for EnrollmentCallError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.cause.as_ref())
    }
}

/// A fresh name lookup failed while reconciling an original creation.
///
/// This is additional context on the enrollment error, which remains available
/// through `anyhow::Error::downcast_ref`. The lookup's refusal describes only
/// discovery: it never clears the original creation's ambiguity or authorizes
/// replay. Inspect `resolution` separately to retain that distinction.
#[derive(Debug)]
pub struct EnrollmentReconciliationError {
    pub resolution: anyhow::Error,
}

impl EnrollmentReconciliationError {
    pub(crate) fn context(enrollment: anyhow::Error, resolution: anyhow::Error) -> anyhow::Error {
        enrollment.context(Self { resolution })
    }
}

impl std::fmt::Display for EnrollmentReconciliationError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "cell enrollment reconciliation failed: {:#}",
            self.resolution
        )
    }
}

impl std::error::Error for EnrollmentReconciliationError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.resolution.as_ref())
    }
}

/// An admitted ordinary call can outlive its response. Preserve this identity
/// when reconciling; a source failure may leave a durable, unfinished intent.
/// A target interruption is definitive and carries the committed checkpoint
/// count in its typed command cause.
#[derive(Debug)]
pub struct CallError {
    /// The proposed child identity. It is final once `target` is present.
    pub command: CommandId,
    /// The proved dispatch target, if known. With no target, reconcile the
    /// parent invocation instead of sending the proposed child identity.
    pub target: Option<CellHistory>,
    pub ambiguous: bool,
    pub cause: anyhow::Error,
}

impl std::fmt::Display for CallError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "cell binding call {:?}, ambiguous={}: {}",
            self.command, self.ambiguous, self.cause
        )
    }
}

impl std::error::Error for CallError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(self.cause.as_ref())
    }
}

enum ReadAccess {
    Resource,
    Binding,
    Event(Box<super::consensus::native_event_rpc::Authority>),
    /// A selected KV inline query route with its target locator.
    Kv(Box<Route>),
}

pub(crate) fn read_operation(scope: &str, method: &str) -> Option<&'static str> {
    let (class, _) = scope.split_once(':')?;
    if class == crate::deploy::SQL_CLASS {
        super::sql::read_operation(method)
    } else if crate::deploy::is_workflow_class(class) {
        super::workflow::read_operation(method)
    } else {
        None
    }
}

pub(crate) fn read_resource(scope: &str, method: &str) -> bool {
    read_operation(scope, method).is_some()
        || super::consensus::native_queue_metrics::is_method(scope, method)
}

pub(crate) fn resource_rpc(
    context: &Context,
    scope: String,
    name: Option<String>,
    method: String,
    args: RpcData,
    call_scope: crate::host_rpc::CallScope,
) -> HandlerFuture<RpcData> {
    if !read_resource(&scope, &method) {
        return Box::pin(async { Err(CommandFailure::UnsupportedCapability.into()) });
    }
    rpc_read(
        context,
        scope,
        name,
        method,
        args,
        call_scope,
        ReadAccess::Resource,
    )
}

fn rpc_read(
    context: &Context,
    scope: String,
    name: Option<String>,
    method: String,
    args: RpcData,
    call_scope: crate::host_rpc::CallScope,
    access: ReadAccess,
) -> HandlerFuture<RpcData> {
    let signal = call_scope.signal.clone();
    let prepared = (|| -> Result<_> {
        context.check_binding_turn()?;
        if !matches!(&access, ReadAccess::Resource) {
            context.io.charge_subrequest().map_err(anyhow::Error::msg)?;
        }
        if let Some(signal) = &signal {
            signal.throw_if_aborted()?;
        }
        let mut dispatch = crate::storage::capture_raft_dispatch()?
            .ok_or(CommandFailure::UnsupportedCapability)?;
        dispatch = dispatch.limit_source(Duration::from_millis(
            crate::asyncrt::services().operation_deadline_ms()?,
        ))?;
        if let Some(deadline) = call_scope.deadline_ms {
            dispatch = dispatch.limit_source(Duration::from_millis(
                deadline
                    .checked_sub(crate::asyncrt::mono_ms())
                    .filter(|remaining| *remaining != 0)
                    .ok_or(RuntimeError::DeadlineExceeded)?,
            ))?;
        }
        let source = dispatch.binding_source()?;
        let route = match &access {
            ReadAccess::Event(authority) => {
                authority.validate_target(&scope, name.as_deref(), &method)?;
                source.host.event_route(
                    &source.history,
                    source.configuration,
                    &scope,
                    &method,
                    authority,
                )?
            }
            ReadAccess::Resource | ReadAccess::Binding => {
                source
                    .host
                    .read_route(&source.history, source.configuration, &scope, &method)?
            }
            ReadAccess::Kv(route) => Route::clone(route),
        };
        let (class, _) = scope
            .split_once(':')
            .ok_or(CommandFailure::UnsupportedCapability)?;
        super::consensus::native_rpc::validate_identity(
            &context.worker_config.script_name,
            class,
            &scope,
            name.as_deref(),
        )?;
        let bytes = route
            .max_input_bytes
            .checked_mul(2)
            .and_then(|bytes| {
                route
                    .max_result_bytes
                    .checked_mul(4)
                    .and_then(|result| bytes.checked_add(result))
            })
            .and_then(|bytes| bytes.checked_add(8192))
            .ok_or(CommandFailure::Overloaded)?;
        let lease = source.host.admit(source.group, bytes)?;
        let input = match access {
            ReadAccess::Event(authority) => super::consensus::native_event_rpc::encode(
                &scope,
                name.as_deref(),
                &method,
                *authority,
                &args,
                route.max_input_bytes,
            )?,
            ReadAccess::Resource | ReadAccess::Binding | ReadAccess::Kv(_) => {
                if super::consensus::native_queue_metrics::is_method(&scope, &method) {
                    super::consensus::native_queue_metrics::encode(
                        &scope,
                        name.as_deref(),
                        &args,
                        route.max_input_bytes,
                    )?
                } else {
                    super::consensus::native_rpc::encode_request(
                        name.as_deref(),
                        &args,
                        route.max_input_bytes,
                    )?
                }
            }
        };
        // Unknown Queue names and broker provisioning receipts can require
        // schema genesis. Creation needs the full source I/O checkpoint;
        // read-only proof reuse cannot authorize it. A captured existing history
        // never enters genesis. Neither path allocates a child business sequence.
        let genesis = route.history_hint.is_none()
            && (super::consensus::native_queue_metrics::is_method(&scope, &method)
                || (route.admission == super::consensus::CommandAdmission::Event
                    && super::consensus::native_event_query::broker_genesis(&scope, &input)?));
        let call = if genesis {
            dispatch.schedule_io(move |remaining| source.host.query(route, input, remaining))
        } else {
            dispatch.schedule_read(move |remaining| source.host.query(route, input, remaining))
        };
        Ok((
            call,
            crate::rpc_reservation::Reservation::shared(Arc::new(lease)),
        ))
    })();
    Box::pin(async move {
        let (call, held) = prepared?;
        let reply = async { call.future.await.and_then(std::convert::identity) };
        let response = crate::runtime::cancellation::receive(
            call_scope.parent_cancellation.as_ref(),
            signal.as_ref(),
            reply,
        )
        .await?;
        let RpcData::Structured(bytes) = response else {
            anyhow::bail!(CommandFailure::CorruptState)
        };
        if let Some(limit) = call_scope.reply_limit() {
            anyhow::ensure!(
                bytes.len() <= limit,
                crate::application::rpc::Failure::new(
                    crate::application::rpc::Code::InvalidResponse
                )
            );
        }
        Ok(RpcData::Structured(held.retain_bytes(bytes)))
    })
}

pub(crate) fn rpc(
    context: &Context,
    scope: String,
    name: Option<String>,
    method: String,
    args: RpcData,
    call_scope: crate::host_rpc::CallScope,
) -> HandlerFuture<RpcData> {
    if read_resource(&scope, &method) {
        return rpc_read(
            context,
            scope,
            name,
            method,
            args,
            call_scope,
            ReadAccess::Binding,
        );
    }
    rpc_admitted(context, scope, name, method, args, call_scope, None)
}

/// A stateful source's inline-sized KV get or list. Its target callback is
/// pure, so a known target history is read on the source-proven route without
/// a journaled child. No route or locator, or the callback's fallback marker,
/// keeps the original command; errors keep their cause.
pub(crate) fn kv_read(
    context: &Context,
    scope: String,
    name: Option<String>,
    method: String,
    args: RpcData,
    deadline: u64,
) -> HandlerFuture<RpcData> {
    let call_scope = move |context: &Context| {
        crate::host_rpc::CallScope::in_context(context, Some(deadline), None)
    };
    let selected = (|| -> Result<Option<(Route, u64)>> {
        let dispatch = crate::storage::capture_raft_dispatch()?
            .ok_or(CommandFailure::UnsupportedCapability)?;
        let source = dispatch.binding_source()?;
        let Some(mut route) =
            source
                .host
                .kv_read_route(&source.history, source.configuration, &scope, &method)?
        else {
            return Ok(None);
        };
        route.history_hint = dispatch
            .binding_hint(&route)?
            .or(route.history_hint.take())
            .or_else(|| source.target_hint(&route));
        // Discovery and enrollment stay on the command path, which also warms
        // the route metadata behind the next read's applied locator.
        if route.history_hint.is_none() {
            return Ok(None);
        }
        // A fallback keeps this call's program-order child identity.
        Ok(Some((route, crate::storage::next_raft_binding_ordinal()?)))
    })();
    let (route, ordinal) = match selected {
        Ok(Some(selected)) => selected,
        Ok(None) => {
            return rpc_admitted(
                context,
                scope,
                name,
                method,
                args,
                call_scope(context),
                None,
            )
        }
        Err(error) => return Box::pin(async move { Err(error) }),
    };
    let read = rpc_read(
        context,
        scope.clone(),
        name.clone(),
        method.clone(),
        args.clone(),
        call_scope(context),
        ReadAccess::Kv(Box::new(route)),
    );
    let context = context.clone();
    Box::pin(async move {
        let reply = read.await?;
        if !super::kv::read::is_fallback(&reply)? {
            return Ok(reply);
        }
        // Release the selected image before the command needs the same banks.
        drop(reply);
        admitted(
            &context,
            scope,
            name,
            method,
            BindingInput::Rpc { args, event: None },
            call_scope(&context).already_charged(),
            super::consensus::native_rpc::decode_response,
            Some(ordinal),
        )
        .await
    })
}

pub(crate) fn event_rpc(
    context: &Context,
    scope: String,
    name: Option<String>,
    method: String,
    args: RpcData,
    authority: super::consensus::native_event_rpc::Authority,
) -> HandlerFuture<RpcData> {
    let call_scope = crate::host_rpc::CallScope::in_context(context, None, None);
    event_rpc_scoped(context, scope, name, method, args, authority, call_scope)
}

/// The scope governs the admitted command; a receipt probe keeps its own.
pub(crate) fn event_rpc_scoped(
    context: &Context,
    scope: String,
    name: Option<String>,
    method: String,
    args: RpcData,
    authority: super::consensus::native_event_rpc::Authority,
    call_scope: crate::host_rpc::CallScope,
) -> HandlerFuture<RpcData> {
    if method == "__streamConfigure"
        && matches!(&authority, super::consensus::native_event_rpc::Authority::Event(caller)
            if caller.require_provisioning().is_ok())
    {
        // Broker genesis already installs the compiled definition. Join its
        // exact independently proven receipt before allocating a mutation.
        // Only known absence can enter ordinary durable-intent/enrollment work;
        // neither a lost response nor a proof/authorization failure can replay it.
        // Ordinary administrator updates retain their existing command path.
        let probe = rpc_read(
            context,
            scope.clone(),
            name.clone(),
            "__streamConfigureReceipt".into(),
            args.clone(),
            crate::host_rpc::CallScope::in_context(context, None, None),
            ReadAccess::Event(Box::new(authority.clone())),
        );
        let context = context.clone();
        return Box::pin(async move {
            match probe.await {
                Ok(value) => {
                    if !super::consensus::native_event_query::configuration_operation_absent(
                        &value,
                    )? {
                        return Ok(value);
                    }
                    // Release the selected SQL/archive response before a new
                    // mutation needs the same bounded operation and proof banks.
                    drop(value);
                }
                Err(error)
                    if super::consensus::native_event_query::configuration_target_missing(
                        &error,
                    ) => {}
                Err(error) => return Err(error),
            }
            rpc_admitted(
                &context,
                scope,
                name,
                method,
                args,
                call_scope,
                Some(authority),
            )
            .await
        });
    }
    if super::consensus::native_event_query::is_metadata(&method) {
        return rpc_read(
            context,
            scope,
            name,
            method,
            args,
            call_scope,
            ReadAccess::Event(Box::new(authority)),
        );
    }
    rpc_admitted(
        context,
        scope,
        name,
        method,
        args,
        call_scope,
        Some(authority),
    )
}

enum BindingInput {
    Rpc {
        args: RpcData,
        event: Option<super::consensus::native_event_rpc::Authority>,
    },
    QueueRedrive(RpcData),
    Fetch(super::Request),
}

pub(crate) fn fetch(
    context: &Context,
    scope: String,
    name: Option<String>,
    mut request: super::Request,
    signal: Option<cellule_native::web::AbortSignal>,
) -> HandlerFuture<crate::engine_api::HttpResponse> {
    let call_scope = crate::host_rpc::CallScope::in_context(context, None, signal);
    if !matches!(request.body, crate::engine_api::RequestBody::Stream(_)) {
        return admitted(
            context,
            scope,
            name,
            super::consensus::native_fetch::OPERATION.into(),
            BindingInput::Fetch(request),
            call_scope,
            super::consensus::native_fetch::decode_response,
            None,
        );
    }
    // A streamed body is read inside the invocation, within the checkpoint
    // bound, before the child's source proof. The ordinal is reserved now, so
    // child identities keep the program order of their calls.
    let prepared = (|| -> Result<_> {
        context.check_binding_turn()?;
        let limit = super::service::shared::body_budget(
            context,
            &request.method,
            &request.url,
            &request.headers,
            0,
        )?;
        Ok((limit, crate::storage::next_raft_binding_ordinal()?))
    })();
    let context = context.clone();
    Box::pin(async move {
        let (limit, ordinal) = prepared?;
        request.body = super::http::materialize(&context, request.body, limit).await?;
        admitted(
            &context,
            scope,
            name,
            super::consensus::native_fetch::OPERATION.into(),
            BindingInput::Fetch(request),
            call_scope,
            super::consensus::native_fetch::decode_response,
            Some(ordinal),
        )
        .await
    })
}

/// Use the transfer's admitted route and ordinary RPC framing before staging it.
pub(super) fn queue_transfer_argument_limit(
    scope: &str,
    name: &str,
    redrive: bool,
) -> Result<usize> {
    let dispatch =
        crate::storage::capture_raft_dispatch()?.ok_or(CommandFailure::UnsupportedCapability)?;
    let source = dispatch.binding_source()?;
    let route = if redrive {
        source
            .host
            .queue_redrive_route(&source.history, source.configuration, scope)?
    } else {
        source.host.route(
            &source.history,
            source.configuration,
            scope,
            super::queue::ACCEPT_TRANSFER,
        )?
    };
    super::consensus::native_rpc::request_argument_limit(Some(name), route.max_input_bytes)
}

/// Only the broker can send an outgoing transfer using the reverse DLQ edge.
pub(super) fn queue_redrive(
    context: &Context,
    name: String,
    args: RpcData,
) -> HandlerFuture<RpcData> {
    admitted(
        context,
        crate::engine_api::queue_cell_scope(&name),
        Some(name),
        super::queue::ACCEPT_TRANSFER.into(),
        BindingInput::QueueRedrive(args),
        crate::host_rpc::CallScope::in_context(
            context,
            context.io.rpc_deadline_ms.get().copied(),
            None,
        ),
        super::consensus::native_rpc::decode_response,
        None,
    )
}

fn rpc_admitted(
    context: &Context,
    scope: String,
    name: Option<String>,
    method: String,
    args: RpcData,
    call_scope: crate::host_rpc::CallScope,
    event: Option<super::consensus::native_event_rpc::Authority>,
) -> HandlerFuture<RpcData> {
    admitted(
        context,
        scope,
        name,
        method,
        BindingInput::Rpc { args, event },
        call_scope,
        super::consensus::native_rpc::decode_response,
        None,
    )
}

#[expect(
    clippy::too_many_arguments,
    reason = "a call's route, input, scope, codec and reserved ordinal stay explicit"
)]
fn admitted<T: Send + 'static>(
    context: &Context,
    scope: String,
    name: Option<String>,
    method: String,
    input: BindingInput,
    call_scope: crate::host_rpc::CallScope,
    decode: fn(&[u8]) -> Result<T>,
    ordinal: Option<u64>,
) -> HandlerFuture<T> {
    let signal = call_scope.signal.clone();
    let abort = signal.clone();
    let refuse_unadmitted = call_scope.refuse_unadmitted;
    let prepared = (|| -> Result<_> {
        context.check_binding_turn()?;
        if !call_scope.charged {
            context.io.charge_subrequest().map_err(anyhow::Error::msg)?;
        }
        if let Some(signal) = &call_scope.signal {
            signal.throw_if_aborted()?;
        }
        // A durable callback can own a longer turn than an ordinary child
        // route accepts. Pin the smaller window before resolving, enrolling
        // or submitting the same child identity.
        let mut dispatch = crate::storage::capture_raft_dispatch()?
            .ok_or(CommandFailure::UnsupportedCapability)?
            .limit_source(Duration::from_millis(CellRoutingLimits::MAX_TIMEOUT_MS))?;
        if let Some(deadline) = call_scope.deadline_ms {
            let remaining = deadline
                .checked_sub(crate::asyncrt::mono_ms())
                .filter(|remaining| *remaining != 0)
                .ok_or(RuntimeError::DeadlineExceeded)?;
            dispatch = dispatch.limit_source(Duration::from_millis(remaining))?;
        }
        let source = dispatch.binding_source()?;
        let mut route = match &input {
            BindingInput::Rpc {
                event: Some(authority),
                ..
            } => {
                authority.validate_target(&scope, name.as_deref(), &method)?;
                source.host.event_route(
                    &source.history,
                    source.configuration,
                    &scope,
                    &method,
                    authority,
                )?
            }
            BindingInput::QueueRedrive(_) => {
                source
                    .host
                    .queue_redrive_route(&source.history, source.configuration, &scope)?
            }
            _ => source
                .host
                .route(&source.history, source.configuration, &scope, &method)?,
        };
        route.history_hint = dispatch.binding_hint(&route)?.or(route.history_hint.take());
        let (class, _) = scope
            .split_once(':')
            .ok_or(CommandFailure::UnsupportedCapability)?;
        super::consensus::native_rpc::validate_identity(
            &context.worker_config.script_name,
            class,
            &scope,
            name.as_deref(),
        )?;
        anyhow::ensure!(
            !route.json_only
                || matches!(
                    &input,
                    BindingInput::Rpc {
                        args: RpcData::Json(_),
                        ..
                    }
                ),
            CommandFailure::UnsupportedCapability
        );
        // The source SQL stage does not own buffers retained by the child
        // dispatch or its response channel. Charge them to the same node/group
        // budget before copying input, and retain admission through delivery.
        let bytes = route
            .max_input_bytes
            .checked_mul(2)
            .and_then(|n| {
                route
                    .max_result_bytes
                    .checked_mul(4)
                    .and_then(|m| n.checked_add(m))
            })
            .and_then(|n| n.checked_add(8192))
            .ok_or(CommandFailure::Overloaded)?;
        let lease = source.host.admit(source.group, bytes)?;
        let input = match input {
            BindingInput::Rpc {
                args,
                event: Some(authority),
            } => super::consensus::native_event_rpc::encode(
                &scope,
                name.as_deref(),
                &method,
                authority,
                &args,
                route.max_input_bytes,
            )?,
            BindingInput::Rpc { args, event: None } | BindingInput::QueueRedrive(args) => {
                super::consensus::native_rpc::encode_request(
                    name.as_deref(),
                    &args,
                    route.max_input_bytes,
                )?
            }
            BindingInput::Fetch(request) => super::consensus::native_fetch::encode_request(
                name.as_deref(),
                &request,
                route.max_input_bytes,
            )?,
        };
        anyhow::ensure!(
            source
                .retry_until_ms
                .checked_sub(source.now_unix_millis)
                .is_some_and(|window| window <= route.max_retry_window_ms),
            CommandFailure::Overloaded
        );
        let ordinal = match ordinal {
            Some(ordinal) => ordinal,
            None => crate::storage::next_raft_binding_ordinal()?,
        };
        let selected = Arc::new(Mutex::new(None));
        let observed = selected.clone();
        let command = Arc::new(Mutex::new(None));
        let observed_command = command.clone();
        // Stateless durable callbacks retain internal source authority without
        // exposing the broker's Storage capability to application code.
        let storage = Storage::raft_command(
            context
                .raft_storage
                .as_ref()
                .ok_or(CommandFailure::UnsupportedCapability)?
                .clone(),
        );
        let action = dispatch.clone();
        let action_source = source.clone();
        let (identity, call) = crate::storage::raft_bindings::prepare(
            &source,
            route,
            input,
            ordinal,
            move |intent, opened| {
                let identity = intent.child;
                *observed_command.lock().unwrap() = Some(identity);
                let call = dispatch.try_schedule_binding(move |io| async move {
                    run(
                        action_source,
                        storage,
                        intent,
                        opened,
                        action,
                        io,
                        observed,
                        observed_command,
                        abort,
                        refuse_unadmitted,
                    )
                    .await
                    .and_then(|bytes| decode(&bytes))
                    .map(|value| (value, lease))
                })?;
                Ok((identity, call))
            },
        )?;
        tracing::debug!(target: "cellule::raft::binding", phase = "prepared",
            source = ?source.history, parent = ?source.parent, ordinal, child = ?identity, method = %method,
            at_ms = crate::asyncrt::mono_ms());
        Ok((identity, selected, command, call))
    })();
    Box::pin(async move {
        let (initial_command, selected, command, call) = prepared?;
        let reply = async move {
            call.future
                .await
                .and_then(std::convert::identity)
                .map(|(value, _lease)| value)
        };
        let result = if let Some(signal) = signal {
            crate::asyncrt::select_biased! { "binding abort preserves its admitted child identity";
                reason=signal.cancelled()=>Err(reason.into()), result=reply=>result,
            }
        } else {
            reply.await
        };
        result.map_err(|cause| {
            if cause.is::<CallError>() {
                cause
            } else {
                CallError {
                    command: command.lock().unwrap().unwrap_or(initial_command),
                    target: selected.lock().unwrap().clone(),
                    ambiguous: true,
                    cause,
                }
                .into()
            }
        })
    })
}

/// Await one wait on another cell to completion: an abort never cancels
/// admitted work. While the writer is parked, though, the caller's root cannot
/// observe its abort. So the first abort requests the writer; the owner then
/// resumes and polls the root, which returns the abort while this task still
/// owns the child and the parent's receipt still waits for it.
async fn admitted_wait<T>(
    signal: Option<&cellule_native::web::AbortSignal>,
    released: &mut bool,
    io: &RaftDispatchIo,
    wait: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    let mut wait = std::pin::pin!(wait);
    let Some(signal) = signal.filter(|_| !*released) else {
        return wait.await;
    };
    let finished = crate::asyncrt::select_biased! { "a ready reply needs no caller release";
        result = &mut wait => Some(result),
        _ = signal.cancelled() => None,
    };
    if let Some(result) = finished {
        return result;
    }
    *released = true;
    io.resume_writer().await?;
    io.begin_io()?;
    wait.await
}

/// Whether a submission error permits another attempt under the same child
/// identity. A source-node ordinary-lane refusal is retried within the deadline
/// unless the caller refuses unadmitted work.
fn retry_submission(error: &CellCommandError, refuse_unadmitted: bool) -> bool {
    // An entered callback can refuse its capability while its exact
    // outcome still requires retirement. Return that refusal to the
    // caller and leave the source intent pinned for recovery.
    !matches!(
        error.cause.refusal(),
        Some(CommandFailure::UnsupportedCapability)
    ) && (group_client::retry_command(error)
        || (!refuse_unadmitted
            && matches!(
                error.cause.as_ref(),
                CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                    RuntimeError::Overloaded
                )))
            )))
}

#[expect(
    clippy::too_many_arguments,
    reason = "the binding task owns its source, intent, I/O authority, observers, signal and admission policy"
)]
async fn run(
    source: Source,
    storage: Storage,
    mut intent: Intent,
    opened: Option<PrepareRead>,
    dispatch: RaftDispatch,
    io: RaftDispatchIo,
    selected: Arc<Mutex<Option<CellHistory>>>,
    command: Arc<Mutex<Option<CommandId>>>,
    signal: Option<cellule_native::web::AbortSignal>,
    refuse_unadmitted: bool,
) -> Result<Vec<u8>> {
    let signal = signal.as_ref();
    let mut released = false;
    log_phase("source-proven", &intent);
    // The Prepared source proof already authorizes this exact candidate and
    // creation ID. A hint exists only after a verified target receipt in this
    // same invocation; it never survives a request, movement or restart.
    let history = if !intent.enroll {
        intent.candidate.clone()
    } else {
        let mut noted = false;
        let enrolled = loop {
            let result = admitted_wait(
                signal,
                &mut released,
                &io,
                source.host.enroll(
                    intent.candidate.clone(),
                    intent.creation,
                    intent.route.durability,
                    dispatch.remaining_timeout()?,
                ),
            )
            .await;
            let not_admitted = result
                .as_ref()
                .err()
                .and_then(|cause| cause.downcast_ref::<Arc<CellEnrollmentError>>())
                .is_some_and(|error| {
                    !error.ambiguous
                        && matches!(
                            error.cause.as_ref(),
                            CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                                RuntimeError::Overloaded
                                    | RuntimeError::NotLeader
                                    | RuntimeError::NotReady
                            )))
                        )
                });
            if !not_admitted {
                break result.map(|()| intent.candidate.clone());
            }
            // A known admission refusal proves no initializer entered. Retain the
            // durable source intent, candidate and creation ID while waiting.
            // A cold route may already have a different retained creator. Join
            // only a fresh name observation; the selection below must still be
            // committed in the source before any child command can begin.
            // The candidate's own creation still needs its enrollment proof.
            // One lookup bounds discovery work during repeated refusals.
            if !noted {
                if let Ok(Some(history)) = admitted_wait(
                    signal,
                    &mut released,
                    &io,
                    source
                        .host
                        .resolve(intent.route.clone(), dispatch.remaining_timeout()?),
                )
                .await
                {
                    if history != intent.candidate {
                        break Ok(history);
                    }
                }
                tracing::debug!(target: "cellule::raft::enrollment", phase = "binding-admission-wait", creation = ?intent.creation);
                noted = true;
            }
            // Unknown or transmitted enrollment failures never enter this wait.
            admitted_wait(signal, &mut released, &io, dispatch.wait_admission()).await?;
        };
        match enrolled {
            Ok(history) => history,
            Err(error) => match admitted_wait(
                signal,
                &mut released,
                &io,
                source
                    .host
                    .resolve(intent.route.clone(), dispatch.remaining_timeout()?),
            )
            .await
            {
                Ok(Some(history)) => history,
                Ok(None) => return Err(error),
                Err(resolution) => {
                    return Err(EnrollmentReconciliationError::context(error, resolution));
                }
            },
        }
    };
    log_phase("target-resolved", &intent);
    let source_schema = dispatch.source_schema()?;
    let source_minimum = match source.durability {
        Durability::Quorum => 1,
        Durability::S3 => 2,
    };
    let prepared = if let Some(opened) = opened {
        // Scheduling proved the checkpoint containing the open reservation
        // before the task could issue I/O.
        opened
    } else {
        io.resume_writer().await?;
        if history != intent.candidate {
            // A different existing creator needs to be recorded in the same
            // proved checkpoint as the reservation request.
            crate::storage::raft_bindings::select(&mut intent, &history)?;
            *command.lock().unwrap() = Some(intent.child);
        }
        let prepared =
            crate::storage::raft_bindings::open_reservation(&dispatch, &intent, &history)?;
        storage.sync().await?;
        io.begin_io()?;
        prepared
    };
    log_phase("reservation-open-proven", &intent);
    let reservation = admitted_wait(
        signal,
        &mut released,
        &io,
        source.host.binding_target(
            history.clone(),
            intent.route.schema,
            TargetOperation::Reserve(Box::new(PrepareSource::new(
                &source.history,
                source_schema,
                source_minimum,
                prepared,
            ))),
            dispatch.remaining_timeout()?,
        ),
    )
    .await?;
    log_phase("target-reservation-proven", &intent);
    io.resume_writer().await?;
    let armed =
        crate::storage::raft_bindings::arm_reservation(&dispatch, &intent, &history, &reservation)?;
    storage.sync().await?;
    let arm = PrepareSource::new(&source.history, source_schema, source_minimum, armed);
    log_phase("dispatch-proven", &intent);
    *selected.lock().unwrap() = Some(history.clone());
    io.begin_io()?;
    log_phase("target-submitting", &intent);
    let mut options = CommandOptions::new(intent.child, intent.retry_until_ms);
    options.durability = intent.route.durability;
    let mut uncertain = false;
    let result = async {
        loop {
            options.timeout = dispatch.remaining_timeout()?;
            let result = admitted_wait(
                signal,
                &mut released,
                &io,
                source.host.command(
                    history.clone(),
                    intent.route.contract.clone(),
                    intent.input.clone(),
                    options.clone(),
                    intent.route.admission,
                    arm.clone(),
                ),
            )
            .await;
            let Some(error) = result
                .as_ref()
                .err()
                .and_then(|cause| cause.downcast_ref::<Arc<CellCommandError>>())
            else {
                break result;
            };
            uncertain |= error.ambiguous;
            let retry = retry_submission(error, refuse_unadmitted);
            if !retry || released || signal.is_some_and(|signal| signal.aborted()) {
                break result;
            }
            log_phase("target-retry-identity", &intent);
            if admitted_wait(signal, &mut released, &io, dispatch.wait_admission())
                .await
                .is_err()
                || released
            {
                break result;
            }
        }
    }
    .await;
    log_phase(
        if result.is_ok() {
            "target-returned"
        } else {
            "target-error"
        },
        &intent,
    );
    match result {
        Ok(receipt) => {
            anyhow::ensure!(
                receipt.id == intent.child
                    && receipt.version.history == history
                    && receipt.durability >= intent.route.durability,
                CommandFailure::CorruptState
            );
            io.resume_writer().await?;
            log_phase("writer-resumed", &intent);
            crate::storage::raft_bindings::complete(&intent, &history, &receipt.result)?;
            log_phase("completed-private", &intent);
            // This is private continuation state. Another effect must prove it
            // before dispatch; the final source response also waits for proof.
            // A crash before either retains the original unresolved intent.
            if let Ok(memory) = source.host.admit(source.group, 8192) {
                *source.hint.lock().unwrap() = Some(Hint {
                    history,
                    _lease: memory,
                });
            }
            Ok(receipt.result)
        }
        Err(cause) => {
            *source.hint.lock().unwrap() = None;
            let command_error = cause.downcast_ref::<Arc<CellCommandError>>();
            let interrupted =
                command_error.is_some_and(|error| error.proves_interruption(intent.child));
            let known =
                interrupted || (!uncertain && command_error.is_some_and(|error| !error.ambiguous));
            Err(CallError {
                command: intent.child,
                target: Some(history),
                ambiguous: !known,
                cause,
            }
            .into())
        }
    }
}

/// Diagnostic phases carry identities, never input, result bytes or authority.
/// The logging macros evaluate the clock only when their target is enabled.
fn log_phase(phase: &'static str, intent: &Intent) {
    tracing::debug!(target: "cellule::raft::binding", phase,
        parent = ?intent.parent, ordinal = intent.ordinal, child = ?intent.child,
        enroll = intent.enroll, at_ms = crate::asyncrt::mono_ms());
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::execution::ExecutionError;
    use crate::raft::transport::TransportError;

    fn error(ambiguous: bool, cause: CellDispatchError) -> CellCommandError {
        CellCommandError {
            command: CommandId::new(ClientId::new([7; 16]).unwrap(), 1).unwrap(),
            ambiguous,
            cause: Box::new(cause),
        }
    }

    #[test]
    fn only_the_source_node_lane_refusal_follows_the_admission_policy() {
        let local = error(false, CellDispatchError::runtime(RuntimeError::Overloaded));
        assert!(retry_submission(&local, false));
        assert!(!retry_submission(&local, true));
        // A receiver's lane refusal is already definite under either policy.
        let remote = error(
            false,
            CellDispatchError::transport(TransportError::CommandNotSent(
                CommandFailure::Overloaded,
            )),
        );
        // Leadership changes and lost replies keep the same identity.
        let not_leader = error(false, CellDispatchError::runtime(RuntimeError::NotLeader));
        let unknown = error(
            true,
            CellDispatchError::runtime(RuntimeError::DeadlineExceeded),
        );
        let refused = error(
            true,
            CellDispatchError::execution(ExecutionError::Refused(
                CommandFailure::UnsupportedCapability,
            )),
        );
        for refuse_unadmitted in [false, true] {
            assert!(!retry_submission(&remote, refuse_unadmitted));
            assert!(retry_submission(&not_leader, refuse_unadmitted));
            assert!(retry_submission(&unknown, refuse_unadmitted));
            assert!(!retry_submission(&refused, refuse_unadmitted));
        }
    }
}
