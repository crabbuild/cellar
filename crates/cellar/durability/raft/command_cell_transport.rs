// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Commands and enrollment share bounded RPC admission and explicit write grants.
#[cfg(test)]
#[path = "command_cell_transport_tests.rs"]
mod tests;

use super::*;
use crate::application::consensus::{CommandAdmission, CommandFailure};
use crate::raft::cell_groups::{
    CellDispatchError, CellGroupController, CellGroupDispatcher, CellGroupNamespaceStorage,
    CellRoutingLimits, DispatchFailure, DispatchFault, EnrollmentRecord,
};
use crate::raft::leader_advice::MutationDisposition;
use crate::raft::query_identity::QueryRoute;
use crate::raft::query_wire::{
    self as wire,
    command::{CellCommandCall, CellCommandProbe, CellCommandValue},
    enrollment::{CellEnrollmentCall, CellEnrollmentValue},
    receipt::{CellReceiptCall, CellReceiptValue},
};
use crate::raft::version::{CellVersionObservation, CellVersionToken, VersionKeys};
use cellar_logic::{
    cell_group::CellHistory,
    consensus::{MemberId, NodeIdentity},
};
use queries::{QueryConnection, SendQuery};
use std::time::Duration;

#[path = "binding_cell_transport.rs"]
mod bindings;
#[path = "name_cell_transport.rs"]
mod names;
pub(crate) use names::CellRemoteNameResponse;

/// Host-owned registration. The transport retains only a weak reference, so it
/// cannot extend the host's lifetime or create a runtime/transport ownership cycle.
#[derive(Clone)]
pub struct CellCommandGateway {
    inner: Arc<Registration>,
}

// Accepted requests retain Gateway, never this admission owner. In-flight work
// cannot keep accepting new commands after the final host registration is dropped.
struct Registration {
    gateway: Arc<Gateway>,
}

impl Drop for Registration {
    fn drop(&mut self) {
        self.gateway.accepting.store(false, Ordering::Release);
    }
}

pub(super) struct Gateway {
    accepting: AtomicBool,
    controller: CellGroupController,
    dispatcher: CellGroupDispatcher,
    storage: CellGroupNamespaceStorage,
}

/// Retains the same node/peer query admission through consumption of the result.
pub struct CellRemoteCommandResponse {
    value: CellCommandValue,
    _node: Permit,
    _peer: Permit,
}

impl CellRemoteCommandResponse {
    pub fn command(&self) -> cellar_logic::consensus::CommandId {
        self.value.command
    }

    pub fn retry_until_ms(&self) -> u64 {
        self.value.retry_until_ms
    }

    pub fn durability(&self) -> cellar_logic::consensus::Durability {
        self.value.durability
    }

    pub fn result(&self) -> &[u8] {
        &self.value.value.result
    }

    pub fn observation(&self) -> &CellVersionObservation {
        self.value.value.version.observation()
    }

    pub fn token(&self) -> &CellVersionToken {
        &self.value.value.token
    }

    pub fn served_by(&self) -> MemberId {
        self.value.value.served_by
    }
}

/// An authenticated creation receipt, retaining transport admission until dropped.
/// The original enrollment image is not a claim about the latest cell version.
pub struct CellRemoteEnrollmentResponse {
    record: EnrollmentRecord,
    durability: cellar_logic::consensus::Durability,
    served_by: MemberId,
    _node: Permit,
    _peer: Permit,
}

impl CellRemoteEnrollmentResponse {
    pub fn record(&self) -> &EnrollmentRecord {
        &self.record
    }

    pub fn served_by(&self) -> MemberId {
        self.served_by
    }

    pub fn durability(&self) -> cellar_logic::consensus::Durability {
        self.durability
    }
}

/// Receipt inspection retains reply admission but never owns a producer.
pub struct CellRemoteReceiptResponse {
    value: CellReceiptValue,
    stored: Option<crate::raft::execution::StoredReceipt>,
    _node: Permit,
    _peer: Permit,
}

impl CellRemoteReceiptResponse {
    pub fn durability(&self) -> cellar_logic::consensus::Durability {
        self.value.value.durability
    }

    pub fn command(&self) -> cellar_logic::consensus::CommandId {
        self.value.value.command
    }

    /// None remains ambiguous; no command or initializer was invoked by lookup.
    pub fn result(&self) -> Option<&[u8]> {
        self.stored.as_ref().map(|receipt| receipt.result())
    }

    pub fn retry_until_ms(&self) -> Option<u64> {
        self.stored.as_ref().map(|receipt| receipt.retry_until_ms())
    }

    pub(crate) fn stored_receipt(&self) -> Option<&crate::raft::execution::StoredReceipt> {
        self.stored.as_ref()
    }

    /// Keep physical reply credits while transferring the exact stored result.
    pub(in crate::raft) fn take_stored_receipt(
        &mut self,
    ) -> Option<crate::raft::execution::StoredReceipt> {
        self.stored.take()
    }

    pub fn observation(&self) -> &CellVersionObservation {
        self.value.value.value.version.observation()
    }

    pub fn token(&self) -> &CellVersionToken {
        &self.value.value.value.token
    }

    pub fn served_by(&self) -> MemberId {
        self.value.value.value.served_by
    }
}

enum WriteCall {
    Command(Box<CellCommandCall>, CommandAdmission),
    Binding(wire::binding::TargetCall),
    Probe(CellCommandProbe),
    Enrollment(CellEnrollmentCall),
    Receipt(CellReceiptCall),
    Name(wire::name::CellNameCall),
}

impl WriteCall {
    fn encode(&self, limit: usize) -> Result<Vec<u8>, TransportError> {
        match self {
            Self::Command(c, admission) => c.encode_admitted(limit, *admission),
            Self::Binding(c) => c.encode(limit),
            Self::Probe(c) => c.encode(limit),
            Self::Enrollment(c) => c.encode(limit),
            Self::Receipt(c) => c.encode(limit),
            Self::Name(c) => c.encode(limit),
        }
    }

    fn shorten_timeout(&mut self, remaining: u64) {
        let timeout = match self {
            Self::Command(c, _) => &mut c.timeout_ms,
            Self::Binding(c) => &mut c.timeout_ms,
            Self::Probe(c) => &mut c.timeout_ms,
            Self::Enrollment(c) => &mut c.timeout_ms,
            Self::Receipt(c) => &mut c.timeout_ms,
            Self::Name(c) => &mut c.timeout_ms,
        };
        *timeout = (*timeout).min(remaining);
    }

    fn input_bytes(&self) -> usize {
        match self {
            Self::Command(c, _) => c.request.input.len(),
            Self::Binding(call) => match call.operation.kind() {
                crate::raft::execution::binding_seal::TargetRead::Retirement => 4096,
                crate::raft::execution::binding_seal::TargetRead::Reservation
                | crate::raft::execution::binding_seal::TargetRead::Abort
                | crate::raft::execution::binding_seal::TargetRead::RetireReservation => 8192,
            },
            Self::Enrollment(_) | Self::Probe(_) | Self::Name(_) => 0,
            Self::Receipt(c) => c.request.input.len(),
        }
    }
}

enum WriteValue {
    Command(CellCommandValue),
    Binding(crate::raft::execution::binding_seal::TargetReceipt),
    Probe(bool),
    Enrollment(CellEnrollmentValue),
    EnrollmentFailure(crate::raft::cell_groups::CellEnrollmentError),
    Receipt(CellReceiptValue),
    Name(Option<EnrollmentRecord>),
}

struct WriteResponse {
    value: WriteValue,
    served_by: MemberId,
    node: Permit,
    peer: Permit,
}

struct QueuedCellWrite {
    _cancel: Cancel,
    result: oneshot::Receiver<Result<WriteResponse, TransportError>>,
}

// Only the owner before queue admission or the first exchange can mint this
// local proof. Never apply this translation to an exchange's failure/reply.
fn command_not_sent(command: bool, error: TransportError) -> TransportError {
    match (command, error) {
        (true, TransportError::StalePeer | TransportError::UnknownGroup) => {
            TransportError::CommandNotSent(CommandFailure::Unavailable)
        }
        (true, TransportError::Overloaded) => {
            TransportError::CommandNotSent(CommandFailure::Overloaded)
        }
        (_, error) => error,
    }
}

pub(super) struct SendCellWrite {
    route: Arc<GroupRoute<GroupHistory>>,
    peer: RaftPeer<GroupHistory>,
    cell: CellHistory,
    call: WriteCall,
    started_at: u64,
    leader_generation: Option<std::sync::Weak<()>>,
    routing_lifetime: Arc<()>,
    keys: Option<VersionKeys>,
    deadline: u64,
    cancel: watch::Receiver<bool>,
    reply: oneshot::Sender<Result<WriteResponse, TransportError>>,
    node: Permit,
    peer_bytes: Permit,
}

struct Cancel(watch::Sender<bool>);

impl Drop for Cancel {
    fn drop(&mut self) {
        self.0.send_replace(true);
    }
}

impl RaftTransport {
    /// Register compiled commands and initialization on the exact controller/runtime owner. Retain
    /// this host-owned handle while accepting commands. Dropping it refuses new
    /// admission; commands already transferred to the controller remain owned.
    /// Namespace write grants are independently required even for voter peers.
    pub fn install_cell_command_gateway(
        &self,
        dispatcher: CellGroupDispatcher,
        controller: CellGroupController,
        storage: CellGroupNamespaceStorage,
    ) -> Result<CellCommandGateway, TransportError> {
        let state = &self.handle.0;
        let runtime = state.runtime.shared()?;
        if !dispatcher.uses_domain(&state.domain) || !controller.belongs_to(runtime) {
            return Err(TransportError::Identity);
        }
        let (namespace, _, _) = dispatcher
            .host_binding()
            .map_err(|_| TransportError::Identity)?;
        storage
            .validate_namespace(&namespace)
            .map_err(|_| TransportError::Identity)?;
        let key = dispatcher.namespace();
        let mut gateways = state
            .cell_command_gateways
            .lock()
            .map_err(|_| TransportError::Closed)?;
        let registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
        state.admit(&registry)?;
        gateways.retain(|_, value| value.strong_count() > 0);
        if gateways.contains_key(&key) {
            return Err(TransportError::Refused);
        }
        if gateways.len() >= state.options.max_groups {
            return Err(TransportError::Overloaded);
        }
        let inner = Arc::new(Gateway {
            accepting: AtomicBool::new(true),
            controller,
            dispatcher,
            storage,
        });
        gateways.insert(key, Arc::downgrade(&inner));
        Ok(CellCommandGateway {
            inner: Arc::new(Registration { gateway: inner }),
        })
    }

    pub(crate) fn uses_command_domain(&self, domain: &DomainToken) -> bool {
        self.handle.0.domain.same_owner(domain)
    }

    /// Called only by a consumed catalog attempt. No forwarding or retry occurs
    /// here; the caller keeps its original deadline and attempt budget.
    pub(in crate::raft) async fn command_cell(
        &self,
        route: &cellar_logic::cell_group::GroupRoute,
        cell: &CellHistory,
        member: MemberId,
        (call, admission): (CellCommandCall, CommandAdmission),
        keys: VersionKeys,
        deadline: u64,
    ) -> Result<CellRemoteCommandResponse, TransportError> {
        let response = self
            .handle
            .0
            .write_cell(
                route,
                cell,
                member,
                WriteCall::Command(Box::new(call), admission),
                Some(keys),
                deadline,
            )
            .await?;
        let WriteValue::Command(value) = response.value else {
            return Err(TransportError::Protocol);
        };
        Ok(CellRemoteCommandResponse {
            value,
            _node: response.node,
            _peer: response.peer,
        })
    }

    pub(in crate::raft) async fn enroll_cell(
        &self,
        route: &cellar_logic::cell_group::GroupRoute,
        cell: &CellHistory,
        member: MemberId,
        call: CellEnrollmentCall,
        keys: VersionKeys,
        deadline: u64,
    ) -> Result<
        Result<CellRemoteEnrollmentResponse, crate::raft::cell_groups::CellEnrollmentError>,
        TransportError,
    > {
        let response = self
            .handle
            .0
            .write_cell(
                route,
                cell,
                member,
                WriteCall::Enrollment(call),
                Some(keys),
                deadline,
            )
            .await?;
        let value = match response.value {
            WriteValue::Enrollment(value) => value,
            WriteValue::EnrollmentFailure(error) => return Ok(Err(error)),
            _ => return Err(TransportError::Protocol),
        };
        Ok(Ok(CellRemoteEnrollmentResponse {
            record: value.record,
            durability: value.durability,
            served_by: response.served_by,
            _node: response.node,
            _peer: response.peer,
        }))
    }

    pub(in crate::raft) async fn lookup_cell_receipt(
        &self,
        route: &cellar_logic::cell_group::GroupRoute,
        cell: &CellHistory,
        member: MemberId,
        call: CellReceiptCall,
        keys: VersionKeys,
        deadline: u64,
    ) -> Result<CellRemoteReceiptResponse, TransportError> {
        let operation = call.request.contract.operation.clone();
        let contract_digest = call.request.contract.digest;
        let request_digest =
            crate::application::consensus::command_request_digest(&call.request.input);
        let response = self
            .handle
            .0
            .write_cell(
                route,
                cell,
                member,
                WriteCall::Receipt(call),
                Some(keys),
                deadline,
            )
            .await?;
        let WriteValue::Receipt(mut value) = response.value else {
            return Err(TransportError::Protocol);
        };
        let stored = if value.retained {
            Some(crate::raft::execution::StoredReceipt {
                id: value.value.command,
                operation,
                contract_digest,
                request_digest,
                result: std::mem::take(&mut value.value.value.result),
                minimum_durability: value.minimum_durability.ok_or(TransportError::Protocol)?,
                retry_until_ms: value.value.retry_until_ms,
                rpc: crate::raft::execution::RpcReceiptState::Completed,
            })
        } else {
            None
        };
        Ok(CellRemoteReceiptResponse {
            value,
            stored,
            _node: response.node,
            _peer: response.peer,
        })
    }
}

impl CellCommandGateway {
    /// The cluster and namespace bound to this host-owned registration.
    pub fn namespace(&self) -> (ClusterId, NamespaceId) {
        self.inner.gateway.dispatcher.namespace()
    }
}

impl State {
    pub(super) async fn probe_cell_command_leader(
        &self,
        route: &cellar_logic::cell_group::GroupRoute,
        cell: &CellHistory,
        member: MemberId,
        keys: VersionKeys,
        deadline: u64,
    ) -> Result<bool, TransportError> {
        let timeout_ms = deadline
            .checked_sub(self.domain.mono_ms().map_err(|_| TransportError::Closed)?)
            .filter(|ms| *ms > 0)
            .ok_or(TransportError::Timeout)?;
        let call = CellCommandProbe {
            timeout_ms,
            route_epoch: route.epoch.get(),
            birth_digest: route.birth_digest,
        };
        let timer = self
            .domain
            .sleep_until(deadline)
            .map_err(|_| TransportError::Closed)?;
        let response = crate::asyncrt::select! {
            result = self.write_cell(route, cell, member, WriteCall::Probe(call), Some(keys), deadline) => result?,
            _ = timer => return Err(TransportError::Timeout),
        };
        match response.value {
            WriteValue::Probe(leader) => Ok(leader),
            _ => Err(TransportError::Protocol),
        }
    }

    async fn write_cell(
        &self,
        route: &cellar_logic::cell_group::GroupRoute,
        cell: &CellHistory,
        member: MemberId,
        call: WriteCall,
        keys: Option<VersionKeys>,
        deadline: u64,
    ) -> Result<WriteResponse, TransportError> {
        let command = matches!(&call, WriteCall::Command(..));
        let QueuedCellWrite { _cancel, result } = self
            .queue_cell_write(route, cell, member, call, keys, deadline)
            .map_err(|error| command_not_sent(command, error))?;
        // Queue acceptance is the end of this owner's non-submission proof.
        // A lost waiter cannot establish whether the worker exchanged bytes.
        result.await.map_err(|_| TransportError::Closed)?
    }

    fn queue_cell_write(
        &self,
        route: &cellar_logic::cell_group::GroupRoute,
        cell: &CellHistory,
        member: MemberId,
        call: WriteCall,
        keys: Option<VersionKeys>,
        deadline: u64,
    ) -> Result<QueuedCellWrite, TransportError> {
        let state = self;
        // Discovery never creates a local replica or grants voting authority.
        state.runtime.shared()?;
        let (view, peer, pool, leader_generation, routing_lifetime) = {
            let registry = state.registry.lock().map_err(|_| TransportError::Closed)?;
            state.admit(&registry)?;
            let view = registry
                .physical_groups
                .get(&route.history)
                .or_else(|| registry.cell_query_groups.get(&route.history))
                .ok_or(TransportError::UnknownGroup)?
                .clone();
            if view.schema_digest != route.schema_digest || !route.history.same_namespace(cell) {
                return Err(TransportError::Identity);
            }
            let peer = view
                .peers
                .iter()
                .find(|p| {
                    p.replica.member == member
                        && p.replica.node != state.runtime.log().limits().node
                })
                .ok_or(TransportError::Identity)?
                .clone();
            let pool = registry
                .pools
                .get(&peer.replica.node)
                .ok_or(TransportError::StalePeer)?
                .clone();
            let leader_generation = registry.leaders.generation(&view);
            let routing_lifetime = registry
                .cell_query_lifetime(&view)
                .ok_or(TransportError::StalePeer)?;
            (view, peer, pool, leader_generation, routing_lifetime)
        };
        let started_at = state.domain.mono_ms().map_err(|_| TransportError::Closed)?;
        if started_at >= deadline {
            return Err(TransportError::Timeout);
        }
        let charge = queries::reservation(
            call.input_bytes()
                .checked_add(8192)
                .ok_or(TransportError::Limit)?,
            &state.options,
        )?;
        let node = state
            .outgoing
            .query
            .acquire(charge)
            .ok_or(TransportError::Overloaded)?;
        let peer_bytes = pool
            .outgoing
            .query
            .acquire(charge)
            .ok_or(TransportError::Overloaded)?;
        drop(call.encode(state.options.max_query_request_bytes)?);
        if !state.current_cell_query_route(&view, &peer, &routing_lifetime) {
            return Err(TransportError::StalePeer);
        }
        let (reply, result) = oneshot::channel();
        let (cancel, cancelled) = watch::channel(false);
        let _cancel = Cancel(cancel);
        pool.query
            .try_send(SendQuery::Write(Box::new(SendCellWrite {
                route: view,
                peer,
                cell: cell.clone(),
                call,
                started_at,
                leader_generation,
                routing_lifetime,
                keys,
                deadline,
                cancel: cancelled,
                reply,
                node,
                peer_bytes,
            })))
            .map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => TransportError::Overloaded,
                mpsc::error::TrySendError::Closed(_) => TransportError::Closed,
            })?;
        Ok(QueuedCellWrite { _cancel, result })
    }

    pub(super) fn authorize_cell_command(
        &self,
        wire: &QueryRoute,
    ) -> Result<(Arc<Pool>, Option<watch::Receiver<bool>>), TransportError> {
        let runtime = self.runtime.shared()?;
        let (source, target, _) = wire.decode_shared()?;
        let registry = self.registry.lock().map_err(|_| TransportError::Closed)?;
        self.admit(&registry)?;
        let route = registry
            .physical_groups
            .get(&target.scope)
            .ok_or(TransportError::UnknownGroup)?;
        let group = runtime
            .log()
            .cell_group(&target.scope)
            .map_err(|_| TransportError::UnknownGroup)?;
        if *group.identity() != target
            || wire.target_label() != self.auth.source()
            || wire.schema() != route.schema_digest
        {
            return Err(TransportError::StalePeer);
        }
        shared::permitted(&group, &[&target])?;
        let grant = registry
            .command_origins
            .get(&(target.scope.cluster, target.scope.namespace, source.node))
            .filter(|grant| !*grant.stop.borrow())
            .filter(|grant| {
                grant.peer.as_ref().is_some_and(|peer| {
                    peer.node == source.node
                        && peer.disk == source.disk
                        && peer.process == source.process
                        && peer.label == wire.source_label()
                })
            })
            .ok_or(TransportError::CommandOriginRefused)?;
        let pool = registry
            .pools
            .get(&source.node)
            .filter(|pool| grant.peer.as_ref() == Some(&pool.peer))
            .cloned()
            .ok_or(TransportError::Refused)?;
        Ok((pool, Some(grant.stop.subscribe())))
    }

    pub(super) async fn send_cell_write(
        &self,
        pool: &Pool,
        mut request: SendCellWrite,
        connection: &mut Option<QueryConnection>,
    ) -> bool {
        let command = matches!(&request.call, WriteCall::Command(..));
        let mut exchange_started = false;
        let result = self
            .query_until(
                pool,
                request.deadline,
                request.cancel.clone(),
                None,
                async {
                    if !self.current_cell_query_route(
                        &request.route,
                        &request.peer,
                        &request.routing_lifetime,
                    ) {
                        return Err(TransportError::StalePeer);
                    }
                    let remaining = request
                        .deadline
                        .checked_sub(self.domain.mono_ms().map_err(|_| TransportError::Closed)?)
                        .filter(|n| *n > 0)
                        .ok_or(TransportError::Timeout)?;
                    request.call.shorten_timeout(remaining);
                    let body = request.call.encode(self.options.max_query_request_bytes)?;
                    let local = self.runtime.log().limits();
                    let route = QueryRoute::new_shared(
                        NodeIdentity {
                            node: local.node,
                            disk: local.disk,
                            process: local.process,
                        },
                        self.auth.source(),
                        &request.peer.replica,
                        &request.peer.label,
                        &request.cell,
                        request.route.schema_digest,
                    )?;
                    let route = match &request.call {
                        WriteCall::Command(_, admission) => route.for_command_admission(*admission)?,
                        WriteCall::Binding(call) => match call.operation.kind() {
                            crate::raft::execution::binding_seal::TargetRead::Retirement =>
                                route.for_binding_retirement()?,
                            crate::raft::execution::binding_seal::TargetRead::Reservation =>
                                route.for_binding_reservation()?,
                            crate::raft::execution::binding_seal::TargetRead::Abort =>
                                route.for_binding_abort()?,
                            crate::raft::execution::binding_seal::TargetRead::RetireReservation =>
                                route.for_binding_retire_reservation()?,
                        },
                        WriteCall::Probe(_) => route.for_command_probe()?,
                        WriteCall::Enrollment(_) => route.for_enrollment()?,
                        WriteCall::Receipt(_) => route.for_receipt()?,
                        WriteCall::Name(_) => route.for_name()?,
                    };
                    use crate::raft::performance::Counter;
                    match request.call {
                        WriteCall::Command(..) => {
                            self.performance.increment(Counter::CellCommandAttempts, 1)
                        }
                        WriteCall::Probe(_) => {
                            self.performance.increment(Counter::CellCommandProbes, 1)
                        }
                        _ => (),
                    }
                    // From this point even a connect/partial-write failure is
                    // conservatively unknown; no local rejection is minted.
                    exchange_started = true;
                    let body = self
                        .exchange_query(connection, &RaftPeerNode::from(&request.peer), route, body)
                        .await?;
                    if !self.current_cell_query_route(
                        &request.route,
                        &request.peer,
                        &request.routing_lifetime,
                    ) {
                        return Err(TransportError::StalePeer);
                    }
                    match &request.call {
                        WriteCall::Binding(call) => {
                            let now = u64::try_from(crate::asyncrt::wall_ms())
                                .map_err(|_| TransportError::Authentication)?;
                            let result = wire::binding::decode_reply(
                                &body,
                                &call.operation,
                                (
                                    &request.cell,
                                    request.route.schema_digest,
                                    request.keys.as_ref().ok_or(TransportError::Protocol)?,
                                    now,
                                    self.options.max_query_response_bytes,
                                    request.peer.replica.member,
                                ),
                            );
                            if matches!(
                                &result,
                                Err(TransportError::Command(CommandFailure::NotLeader { .. }))
                            ) {
                                self.suspect_cell_leader(
                                    &request.route,
                                    request.leader_generation.as_ref(),
                                    request.peer.replica.member,
                                );
                            }
                            return result.map(WriteValue::Binding);
                        }
                        WriteCall::Command(call, _) => {
                            let now = u64::try_from(crate::asyncrt::wall_ms())
                                .map_err(|_| TransportError::Authentication)?;
                            let reply = wire::command::decode_reply(
                                &body,
                                (call.request.id, &request.cell, call.request.durability),
                                request.route.schema_digest,
                                request.keys.as_ref().ok_or(TransportError::Protocol)?,
                                now,
                                self.options.max_query_response_bytes,
                                request.peer.replica.member,
                            )?;
                            if reply
                                .advice
                                .as_ref()
                                .is_some_and(|advice| advice.history != request.route.scope)
                            {
                                return Err(TransportError::Authentication);
                            }
                            if matches!(&reply.result, Err(CommandFailure::NotLeader { .. })) {
                                self.suspect_cell_leader(
                                    &request.route,
                                    request.leader_generation.as_ref(),
                                    request.peer.replica.member,
                                );
                            }
                            self.remember_cell_leader(
                                &request.route,
                                request.leader_generation.as_ref(),
                                &request.peer,
                                reply.advice,
                                request.started_at,
                            );
                            return reply.result.map(WriteValue::Command).map_err(|failure| {
                                if reply.disposition == MutationDisposition::RejectedBeforeAdmission
                                {
                                    self.performance
                                        .increment(Counter::CellCommandPreAdmissionRefusals, 1);
                                    TransportError::CommandRejected(failure)
                                } else {
                                    self.performance
                                        .increment(Counter::CellCommandUnconfirmedReplies, 1);
                                    TransportError::Command(failure)
                                }
                            });
                        }
                        WriteCall::Probe(_) => {
                            let (leader, advice) = wire::command::decode_probe_result(
                                &body,
                                self.options.max_query_response_bytes,
                            )?;
                            if advice.as_ref().is_some_and(|advice| {
                                advice.history != request.route.scope
                                    || (leader && advice.leader != request.peer.replica.member)
                            }) {
                                return Err(TransportError::Authentication);
                            }
                            self.remember_cell_leader(
                                &request.route,
                                request.leader_generation.as_ref(),
                                &request.peer,
                                advice,
                                request.started_at,
                            );
                            return Ok(WriteValue::Probe(leader));
                        }
                        WriteCall::Receipt(call) => {
                            let now = u64::try_from(crate::asyncrt::wall_ms())
                                .map_err(|_| TransportError::Authentication)?;
                            let result = wire::receipt::decode_result(
                                &body,
                                (call.request.id, &request.cell, call.request.durability),
                                request.route.schema_digest,
                                request.keys.as_ref().ok_or(TransportError::Protocol)?,
                                now,
                                self.options.max_query_response_bytes,
                                request.peer.replica.member,
                            )?;
                            #[cfg(feature = "qualification-sql-reply-loss")]
                            if let Some(value) = result.as_ref().ok().filter(|value| value.retained) {
                                let source = NodeIdentity {
                                    node: local.node,
                                    disk: local.disk,
                                    process: local.process,
                                };
                                crate::raft::verification::sql_reply_loss_probe::observe_receipt(
                                    (source, &request.peer.replica, &request.cell),
                                    &call.request,
                                    crate::raft::verification::sql_reply_loss_probe::ReceivedReceipt {
                                        durability: value.value.durability,
                                        minimum: value.minimum_durability,
                                        result: &value.value.value.result,
                                        token: value.value.value.token.as_str(),
                                    },
                                );
                            }
                            result.map(WriteValue::Receipt)
                        }
                        WriteCall::Enrollment(call) => {
                            return Ok(
                                match wire::enrollment::decode_result(
                                    &body,
                                    (call.request.creation, call.request.durability),
                                    &request.cell,
                                    request.route.schema_digest,
                                    self.options.max_query_response_bytes,
                                )? {
                                    Ok(value) => WriteValue::Enrollment(value),
                                    Err(error) => {
                                        if matches!(
                                            error.cause.as_ref(),
                                            crate::raft::cell_groups::CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                                                crate::raft::completion::RuntimeError::NotLeader
                                            ))) | crate::raft::cell_groups::CellDispatchError::Failed(DispatchFailure(DispatchFault::Execution(
                                                crate::raft::execution::ExecutionError::Refused(
                                                    CommandFailure::NotLeader { .. }
                                                )
                                            )))
                                        ) {
                                            self.suspect_cell_leader(
                                                &request.route,
                                                request.leader_generation.as_ref(),
                                                request.peer.replica.member,
                                            );
                                        }
                                        WriteValue::EnrollmentFailure(error)
                                    }
                                },
                            );
                        }
                        WriteCall::Name(_) => {
                            return wire::name::decode_result(
                                &body,
                                &request.cell,
                                request.route.schema_digest,
                                self.options.max_query_response_bytes,
                            )?
                            .map(WriteValue::Name)
                            .map_err(TransportError::Query);
                        }
                    }
                    .map_err(TransportError::Command)
                },
            )
            .await;
        if matches!(
            &result,
            Err(TransportError::Io(_)
                | TransportError::Timeout
                | TransportError::StalePeer
                | TransportError::UnknownGroup)
        ) {
            self.suspect_cell_leader(
                &request.route,
                request.leader_generation.as_ref(),
                request.peer.replica.member,
            );
        }
        // A fully authenticated application refusal consumed a complete reply;
        // retain the peer connection just as the legacy query lane does.
        let failed = matches!(&result, Err(error) if !matches!(error, TransportError::Command(_) | TransportError::CommandRejected(_)));
        let result = if exchange_started {
            result
        } else {
            result.map_err(|error| command_not_sent(command, error))
        };
        let _ = request.reply.send(result.map(|value| WriteResponse {
            value,
            served_by: request.peer.replica.member,
            node: request.node,
            peer: request.peer_bytes,
        }));
        failed
    }
}

impl State {
    pub(super) async fn execute_cell_receipt(
        &self,
        route: &QueryRoute,
        call: CellReceiptCall,
    ) -> Result<super::query_replies::Reply, TransportError> {
        let route_identity = route.decode_shared()?;
        #[cfg(feature = "qualification-sql-reply-loss")]
        let probe = crate::raft::verification::sql_reply_loss_probe::matches_receipt(
            (route_identity.0, &route_identity.1, &route_identity.2),
            &call.request,
        );
        let (_, target, cell) = route_identity;
        let gateway = self
            .cell_command_gateways
            .lock()
            .map_err(|_| TransportError::Closed)?
            .get(&(cell.cluster, cell.namespace))
            .and_then(|g| g.upgrade())
            .ok_or(TransportError::Refused)?;
        if !gateway.accepting.load(Ordering::Acquire) {
            return Err(TransportError::Refused);
        }
        let options = gateway.storage.for_cell(&cell);
        let binding = crate::raft::cell_groups::RemoteMutationRoute {
            group: target.scope,
            schema: route.schema(),
            epoch: call.route_epoch,
            birth: call.birth_digest,
        };
        let command = call.request.id;
        let result = async {
            let mut invocation = gateway
                .dispatcher
                .lookup_receipt(
                    cell,
                    call.request,
                    CellRoutingLimits {
                        timeout: Duration::from_millis(call.timeout_ms),
                        max_attempts: 1,
                    },
                    None,
                )
                .map_err(|e| invocation_failure(&e, command))?;
            invocation.bind_remote_route(binding);
            self.authorize_cell_command(route)
                .map_err(|_| CommandFailure::Unavailable)?;
            gateway
                .controller
                .lookup_receipt(invocation, options, None)
                .await
                .map_err(|e| invocation_failure(&e, command))
        }
        .await;
        #[cfg(feature = "qualification-sql-reply-loss")]
        let witness = probe.and_then(|probe| {
            crate::raft::verification::sql_reply_loss_probe::completed_receipt(
                probe,
                result.as_ref().ok()?,
            )
        });
        let reply =
            super::query_replies::Reply::receipt(result, self.options.max_query_response_bytes)?;
        #[cfg(feature = "qualification-sql-reply-loss")]
        let reply = reply.with_qualification_receipt(witness);
        Ok(reply)
    }

    pub(super) async fn execute_cell_enrollment(
        &self,
        route: &QueryRoute,
        call: CellEnrollmentCall,
    ) -> Result<super::query_replies::Reply, TransportError> {
        let (_, target, cell) = route.decode_shared()?;
        let gateway = self
            .cell_command_gateways
            .lock()
            .map_err(|_| TransportError::Closed)?
            .get(&(cell.cluster, cell.namespace))
            .and_then(|g| g.upgrade())
            .ok_or(TransportError::Refused)?;
        if !gateway.accepting.load(Ordering::Acquire) {
            return Err(TransportError::Refused);
        }
        let options = gateway.storage.for_cell(&cell);
        let binding = crate::raft::cell_groups::RemoteMutationRoute {
            group: target.scope,
            schema: route.schema(),
            epoch: call.route_epoch,
            birth: call.birth_digest,
        };
        let failure = |reason, ambiguous| {
            Arc::new(crate::raft::cell_groups::CellEnrollmentError {
                creation: call.request.creation,
                ambiguous,
                cause: Box::new(CellDispatchError::execution(
                    crate::raft::execution::ExecutionError::Refused(reason),
                )),
            })
        };
        let result = async {
            let mut invocation = gateway
                .dispatcher
                .enroll_with_inputs(
                    cell,
                    call.request,
                    CellRoutingLimits {
                        timeout: Duration::from_millis(call.timeout_ms),
                        max_attempts: 1,
                    },
                    None,
                    Some((call.inputs, call.preview)),
                )
                .await
                .map_err(|error| {
                    tracing::debug!(target: "cellar::raft::enrollment", phase = "prepare", error = ?error, "remote enrollment refused");
                    Arc::new(error)
                })?;
            invocation.bind_remote_route(binding);
            if !gateway.accepting.load(Ordering::Acquire) {
                return Err(failure(CommandFailure::Unavailable, false));
            }
            self.authorize_cell_command(route)
                .map_err(|_| failure(CommandFailure::Unavailable, false))?;
            let call = gateway
                .controller
                .enroll(invocation, options)
                .map_err(|error| {
                    tracing::debug!(target: "cellar::raft::enrollment", phase = "admission", error = ?error.error, "remote enrollment refused");
                    Arc::new(error.error)
                })?;
            call.response()
                .await
                .inspect_err(|error| {
                    tracing::debug!(target: "cellar::raft::enrollment", phase = "response", error = ?error, "remote enrollment refused");
                })?
                .into_local()
                .ok_or_else(|| failure(CommandFailure::CorruptState, true))
        }
        .await;
        super::query_replies::Reply::enrollment(result, self.options.max_query_response_bytes)
    }

    pub(super) async fn execute_cell_command_probe(
        &self,
        route: &QueryRoute,
        call: CellCommandProbe,
        deadline: u64,
    ) -> Result<super::query_replies::Reply, TransportError> {
        let (_, target, cell) = route.decode_shared()?;
        let gateway = self
            .cell_command_gateways
            .lock()
            .map_err(|_| TransportError::Closed)?
            .get(&(cell.cluster, cell.namespace))
            .and_then(|g| g.upgrade())
            .ok_or(TransportError::Refused)?;
        let runtime = self.runtime.shared()?;
        self.authorize_cell_command(route)?;
        if !gateway.accepting.load(Ordering::Acquire) {
            return Err(TransportError::Refused);
        }
        let manifest = runtime
            .log()
            .cell_group(&target.scope)
            .and_then(|group| group.group_manifest())
            .map_err(|error| TransportError::Runtime(error.into()))?
            .ok_or(TransportError::UnknownGroup)?;
        let selected = manifest.route();
        if selected.history != target.scope
            || selected.schema_digest != route.schema()
            || selected.epoch.get() != call.route_epoch
            || selected.birth_digest != call.birth_digest
            || selected
                .check_cell(
                    &cell,
                    &crate::application::consensus::cell_routing_key(cell.namespace, &cell.cell),
                )
                .is_err()
        {
            return Err(TransportError::StalePeer);
        }
        // A zero-group router's probe must wake a parked voter before it can
        // trust the retained leader hint. This is read-only discovery: no
        // mutation is transmitted or retried while fresh quorum is absent.
        let (status, advice) = runtime
            .routing_observation(target.scope, deadline)
            .await
            .map_err(TransportError::Runtime)?;
        self.authorize_cell_command(route)?;
        if !gateway.accepting.load(Ordering::Acquire) {
            return Err(TransportError::Refused);
        }
        // The sample selects a destination for one attempt. Command admission
        // must independently check current local Raft authority.
        let leader = status.ready && status.leader == Some(target.member.get());
        Ok(super::query_replies::Reply::plain(
            wire::command::encode_probe_result(
                leader,
                advice.as_ref(),
                self.options.max_query_response_bytes,
            )?,
        ))
    }

    pub(super) async fn execute_cell_command(
        &self,
        route: &QueryRoute,
        call: CellCommandCall,
        deadline: u64,
        admission: CommandAdmission,
    ) -> Result<super::query_replies::Reply, TransportError> {
        let command = call.request.id;
        if route.command_admission() != Some(admission) {
            return Err(TransportError::Authentication);
        }
        let route_identity = route.decode_shared()?;
        #[cfg(feature = "qualification-sql-reply-loss")]
        let probe = if admission == CommandAdmission::Binding {
            crate::raft::verification::sql_reply_loss_probe::matches_command(
                (route_identity.0, &route_identity.1, &route_identity.2),
                &call.request,
            )
        } else {
            None
        };
        let (_, target, cell) = route_identity;
        let gateway = self
            .cell_command_gateways
            .lock()
            .map_err(|_| TransportError::Closed)?
            .get(&(cell.cluster, cell.namespace))
            .and_then(|g| g.upgrade())
            .ok_or(TransportError::Refused)?;
        if !gateway.accepting.load(Ordering::Acquire) {
            return Err(TransportError::Refused);
        }
        let options = gateway.storage.for_cell(&cell);
        let binding = crate::raft::cell_groups::RemoteMutationRoute {
            group: target.scope,
            schema: route.schema(),
            epoch: call.route_epoch,
            birth: call.birth_digest,
        };
        let mut disposition = MutationDisposition::RejectedBeforeAdmission;
        let mut advice = None;
        let result = async {
            // This observation precedes invocation/producer construction. Only
            // this explicit refusal point can prove a routing rejection.
            self.authorize_cell_command(route)
                .map_err(|_| CommandFailure::Unavailable)?;
            let (status, observed) = self
                .runtime
                .shared()
                .map_err(|_| CommandFailure::Unavailable)?
                .routing_observation(target.scope, deadline)
                .await
                .map_err(|_| CommandFailure::Unavailable)?;
            advice = observed;
            if status.leader != Some(target.member.get()) {
                return Err(CommandFailure::NotLeader {
                    leader: advice.map(|advice| advice.leader),
                });
            }
            let remaining = deadline
                .checked_sub(
                    self.domain
                        .mono_ms()
                        .map_err(|_| CommandFailure::Unavailable)?,
                )
                .filter(|remaining| *remaining > 0)
                .ok_or(CommandFailure::Unavailable)?;
            let limits = CellRoutingLimits {
                timeout: Duration::from_millis(call.timeout_ms.min(remaining)),
                max_attempts: 1,
            };
            let mut pending = gateway
                .dispatcher
                .prepare_command(
                    cell,
                    call.request,
                    limits,
                    None,
                    Some(call.inputs),
                    admission,
                )
                .map_err(|error| invocation_failure(&error.cause, command))?;
            pending.bind_source_arm(call.binding_arm);
            let mut invocation = pending
                .finish()
                .await
                .map_err(|error| invocation_failure(&error.cause, command))?;
            invocation
                .bind_remote_route(binding, deadline)
                .map_err(|error| invocation_failure(&error.cause, command))?;
            if !gateway.accepting.load(Ordering::Acquire) {
                return Err(CommandFailure::Unavailable);
            }
            // Recheck after asynchronous request construction, before ownership
            // transfers. Later revocation cannot undo an admitted mutation.
            self.authorize_cell_command(route)
                .map_err(|_| CommandFailure::Unavailable)?;
            let call = gateway
                .controller
                .command(invocation, options)
                .map_err(|error| invocation_failure(&error.error.cause, command))?;
            // From here the controller retains physical ownership even when
            // its response waiter expires, so a generic error is never a
            // rejection. A delivered definite error is one: a command becomes
            // ambiguous when it is offered to SQL staging, only a refusal before
            // enqueue, a callback failure before any staged RPC checkpoint or
            // an exact seal of a preparation after no committed RPC checkpoint
            // clears it, and a waiter's own expiry is ambiguous.
            disposition = MutationDisposition::AdmittedOrUnknown;
            call.response().await.map_err(|error| {
                if !error.ambiguous {
                    disposition = MutationDisposition::RejectedBeforeAdmission;
                }
                invocation_failure(&error.cause, command)
            })
        }
        .await;
        if result.is_ok() {
            disposition = MutationDisposition::Applied;
        } else if matches!(
            result,
            Err(CommandFailure::Interrupted { .. }
                | CommandFailure::Ambiguous { .. }
                | CommandFailure::ApplicationOverloaded
                | CommandFailure::InvocationRetired)
        ) {
            disposition = MutationDisposition::AdmittedOrUnknown;
        }
        #[cfg(feature = "qualification-sql-reply-loss")]
        let drop_candidate = match (probe, &result, disposition) {
            (Some(probe), Ok(result), MutationDisposition::Applied) => {
                crate::raft::verification::sql_reply_loss_probe::completed(probe, command, result)
            }
            _ => None,
        };
        let reply = super::query_replies::Reply::command(
            result,
            disposition,
            advice.as_ref(),
            self.options.max_query_response_bytes,
        );
        #[cfg(feature = "qualification-sql-reply-loss")]
        let reply = reply.map(|reply| reply.with_reply_loss(drop_candidate));
        reply
    }
}

fn invocation_failure(
    error: &CellDispatchError,
    command: cellar_logic::consensus::CommandId,
) -> CommandFailure {
    if matches!(
        error,
        CellDispatchError::Failed(DispatchFailure(DispatchFault::Execution(
            crate::raft::execution::ExecutionError::Uncertain
        )))
    ) {
        return CommandFailure::Ambiguous { command };
    }
    command_failure(error)
}

fn command_failure(error: &CellDispatchError) -> CommandFailure {
    use crate::raft::execution::ExecutionError;
    match error {
        CellDispatchError::Failed(DispatchFailure(DispatchFault::Execution(
            ExecutionError::Refused(failure),
        ))) => failure.clone(),
        CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
            RuntimeError::NotLeader,
        ))) => CommandFailure::NotLeader { leader: None },
        CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
            RuntimeError::Overloaded,
        ))) => CommandFailure::Overloaded,
        CellDispatchError::Registration(_) => CommandFailure::UnsupportedCapability,
        _ => CommandFailure::Unavailable,
    }
}
