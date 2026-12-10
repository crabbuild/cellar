// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! A stateless request has one target command identity and no source transaction.

use super::super::sql_ingress_identity::{self, Observation};
use super::*;
use crate::application::{
    cell_bindings::{CallError, EnrollmentCallError, EnrollmentReconciliationError},
    consensus::native_rpc,
    HandlerFuture,
};
use crate::engine_api::RpcData;
use crate::raft::cell_groups::{DispatchFailure, DispatchFault};
use crate::raft::completion::RuntimeError;
use cellar_logic::consensus::{IncarnationId, ProposalId};
use rand::RngCore as _;

#[derive(Clone)]
enum Origin {
    Binding,
    Native { configuration: [u8; 32] },
    Operator,
    QueueOperator,
    KvOperator,
    WorkflowOperator,
    KvPreparation { digest: [u8; 32], length: u64 },
    Event(Box<super::super::native_event_rpc::Authority>),
}

enum Input {
    Rpc(RpcData),
    Fetch(crate::application::Request),
    /// One inbound frame or close of a node-owned shared-group session.
    WebSocket(super::super::native_websocket::Request),
}

struct Submission {
    reservation: crate::rpc_reservation::Reservation,
    scope: String,
    name: Option<String>,
    method: String,
    input: Input,
    /// An upgrade fetch reserved in this process's session owner. Its nonce
    /// names the command and its descriptor names this process as owner.
    upgrade: Option<crate::ws_shared::Reservation>,
}

enum Reply {
    Rpc(RpcData),
    Fetch(crate::engine_api::HttpResponse),
    WebSocket(u8),
}

impl Input {
    fn rpc(&self) -> anyhow::Result<&RpcData> {
        match self {
            Self::Rpc(args) => Ok(args),
            Self::Fetch(_) | Self::WebSocket(_) => {
                Err(super::super::CommandFailure::UnsupportedCapability.into())
            }
        }
    }
}

impl RaftCells {
    pub(crate) fn event_ingress(
        &self,
        admitted: crate::outbound_rpc::Admitted,
        call_scope: crate::host_rpc::CallScope,
        deadline: u64,
        authority: super::super::native_event_rpc::Authority,
    ) -> HandlerFuture<RpcData> {
        self.submit_sql(
            admitted,
            call_scope,
            deadline,
            Origin::Event(Box::new(authority)),
        )
    }

    pub(crate) fn native_ingress(
        &self,
        admitted: crate::outbound_rpc::Admitted,
        call_scope: crate::host_rpc::CallScope,
        deadline: u64,
        configuration: [u8; 32],
    ) -> HandlerFuture<RpcData> {
        self.submit_sql(
            admitted,
            call_scope,
            deadline,
            Origin::Native { configuration },
        )
    }

    pub(crate) fn native_fetch(
        &self,
        admitted: crate::outbound_rpc::AdmittedFetch,
        call_scope: crate::host_rpc::CallScope,
        deadline: u64,
        configuration: [u8; 32],
    ) -> HandlerFuture<crate::engine_api::HttpResponse> {
        let crate::outbound_rpc::AdmittedFetch {
            reservation,
            scope,
            name,
            request,
        } = admitted;
        let upgrade = if super::super::native_fetch::is_upgrade(&request)
            || super::super::native_fetch::accepts_sse(&request)
        {
            let mut nonce = [0; 16];
            crate::asyncrt::rng("shared-websocket-upgrade").fill_bytes(&mut nonce);
            match crate::asyncrt::services()
                .websockets()
                .shared()
                .reserve(nonce, deadline)
            {
                Ok(upgrade) => Some(upgrade),
                Err(error) => return Box::pin(async move { Err(error) }),
            }
        } else {
            None
        };
        let call = self.submit_command(
            Submission {
                reservation,
                scope,
                name,
                method: super::super::native_fetch::OPERATION.into(),
                input: Input::Fetch(request),
                upgrade,
            },
            call_scope,
            deadline,
            Origin::Native { configuration },
        );
        Box::pin(async move {
            match call.await? {
                Reply::Fetch(response) => Ok(response),
                Reply::Rpc(_) | Reply::WebSocket(_) => {
                    Err(super::super::CommandFailure::CorruptState.into())
                }
            }
        })
    }

    /// Submit one inbound event of a session this node's owner holds. The
    /// reply says whether the handler ran (`DELIVERED`) or the session is not
    /// live in the executing leader term (`REVOKED`).
    pub(crate) fn websocket_event(
        &self,
        admitted: crate::outbound_rpc::Admitted,
        call_scope: crate::host_rpc::CallScope,
        deadline: u64,
        configuration: [u8; 32],
        event: super::super::native_websocket::Request,
    ) -> HandlerFuture<u8> {
        let crate::outbound_rpc::Admitted {
            reservation,
            scope,
            name,
            ..
        } = admitted;
        let call = self.submit_command(
            Submission {
                reservation,
                scope,
                name,
                method: super::super::native_websocket::OPERATION.into(),
                input: Input::WebSocket(event),
                upgrade: None,
            },
            call_scope,
            deadline,
            Origin::Native { configuration },
        );
        Box::pin(async move {
            match call.await? {
                Reply::WebSocket(outcome) => Ok(outcome),
                Reply::Rpc(_) | Reply::Fetch(_) => {
                    Err(super::super::CommandFailure::CorruptState.into())
                }
            }
        })
    }

    /// Stateless ingress may durably enroll an unknown target, then construct
    /// its pending data locator without consuming a command-stream sequence.
    /// Stateful callers retain their source-journaled enrollment path.
    pub(crate) fn prepare_kv_ingress(
        &self,
        admitted: crate::outbound_rpc::Admitted,
        call_scope: crate::host_rpc::CallScope,
        deadline: u64,
        digest: [u8; 32],
        length: u64,
    ) -> HandlerFuture<RpcData> {
        match crate::storage::capture_raft_dispatch() {
            Ok(None) => (),
            Ok(Some(_)) => {
                return Box::pin(async {
                    Err(super::super::CommandFailure::UnsupportedCapability.into())
                })
            }
            Err(error) => return Box::pin(async move { Err(error) }),
        }
        self.submit_sql(
            admitted,
            call_scope,
            deadline,
            Origin::KvPreparation { digest, length },
        )
    }

    pub(crate) fn prepare_kv_payload(
        &self,
        scope: &str,
        digest: [u8; 32],
        length: u64,
    ) -> anyhow::Result<
        Option<(
            CellHistory,
            crate::raft::cell_groups::CellGroupPayloadReference,
        )>,
    > {
        self.check_open()?;
        Ok(self.handle.core.host.prepare_ingress_kv_payload(
            scope,
            digest,
            length,
            &self.handle.core.log,
        )?)
    }

    pub(crate) fn kv_wire_input_limit(&self, scope: &str, method: &str) -> anyhow::Result<usize> {
        self.check_open()?;
        anyhow::ensure!(
            scope
                .split_once(':')
                .is_some_and(|(class, _)| class == crate::deploy::KV_CLASS),
            super::super::CommandFailure::UnsupportedCapability
        );
        Ok(self
            .handle
            .core
            .host
            .sql_ingress_route(scope, method, &self.handle.core.log)?
            .max_input_bytes)
    }

    pub(crate) async fn resolve_kv_history(
        &self,
        scope: &str,
        timeout: Duration,
    ) -> anyhow::Result<Option<CellHistory>> {
        self.check_open()?;
        let route =
            self.handle
                .core
                .host
                .sql_ingress_route(scope, "__kvPut", &self.handle.core.log)?;
        Ok(self
            .resolve_cell_history(
                route.cluster,
                route.namespace,
                route.cell,
                QueryOptions {
                    timeout,
                    ..QueryOptions::default()
                },
            )
            .await?)
    }

    pub(crate) fn kv_wire_store(
        &self,
        history: &CellHistory,
    ) -> anyhow::Result<crate::raft::cell_groups::CellGroupPayloadStore> {
        self.check_open()?;
        Ok(self
            .handle
            .core
            .host
            .kv_ingress_payload_store(history, &self.handle.core.log)?)
    }

    pub(crate) fn sql_ingress(
        &self,
        admitted: crate::outbound_rpc::Admitted,
        call_scope: crate::host_rpc::CallScope,
        deadline: u64,
    ) -> HandlerFuture<RpcData> {
        self.submit_sql(admitted, call_scope, deadline, Origin::Binding)
    }

    /// Called only by the node's peer-authenticated operator entrance.
    pub(crate) fn sql_operator(
        &self,
        admitted: crate::outbound_rpc::Admitted,
        call_scope: crate::host_rpc::CallScope,
        deadline: u64,
    ) -> HandlerFuture<RpcData> {
        self.submit_sql(admitted, call_scope, deadline, Origin::Operator)
    }

    pub(super) fn queue_operator_command(
        &self,
        admitted: crate::outbound_rpc::Admitted,
        call_scope: crate::host_rpc::CallScope,
        deadline: u64,
    ) -> HandlerFuture<RpcData> {
        self.submit_sql(admitted, call_scope, deadline, Origin::QueueOperator)
    }

    pub(crate) fn kv_operator(
        &self,
        admitted: crate::outbound_rpc::Admitted,
        call_scope: crate::host_rpc::CallScope,
        deadline: u64,
    ) -> HandlerFuture<RpcData> {
        self.submit_sql(admitted, call_scope, deadline, Origin::KvOperator)
    }

    pub(crate) async fn lookup_kv_edit(
        &self,
        name: Option<&str>,
        identity: &crate::application::kv::PutIdentity,
        args: &RpcData,
        deadline: u64,
    ) -> anyhow::Result<Option<RpcData>> {
        use crate::application::kv::raft_wire::remaining;
        let route = self
            .handle
            .core
            .host
            .kv_operator_route(identity.target.cell.as_str(), &self.handle.core.log)?;
        anyhow::ensure!(
            identity.target.cluster == route.cluster
                && identity.target.namespace == route.namespace
                && identity.target.cell == route.cell,
            super::super::CommandFailure::WrongIncarnation
        );
        let input = native_rpc::encode_request(name, args, route.max_input_bytes)?;
        let cell = self.cell(identity.target.clone())?;
        let response = cell
            .receipt_direct(
                CellReceiptRequest {
                    id: identity.command,
                    contract: route.contract,
                    input,
                    durability: route.durability,
                },
                remaining(deadline)?,
            )
            .await?;
        anyhow::ensure!(
            response.observation().version.history == identity.target
                && response.command() == identity.command
                && response.durability() >= route.durability,
            super::super::CommandFailure::CorruptState
        );
        if let Some(receipt) = response.receipt() {
            anyhow::ensure!(
                receipt.retry_until_ms() == identity.retry_until_ms,
                super::super::CommandFailure::CorruptState
            );
            if let Some(interrupted) = receipt.interruption() {
                return Err(interrupted.into());
            }
            remaining(deadline)?;
            return Ok(Some(native_rpc::decode_response(receipt.result())?));
        }
        let wall = u64::try_from(crate::asyncrt::wall_ms())?;
        anyhow::ensure!(
            identity.retry_until_ms > wall,
            super::super::CommandFailure::CommandExpired
        );
        anyhow::ensure!(
            identity.retry_until_ms - wall <= route.max_retry_window_ms,
            RuntimeError::Invalid("KV edit retry horizon exceeds the receipt window".into())
        );
        Ok(None)
    }

    pub(crate) fn workflow_operator(
        &self,
        admitted: crate::outbound_rpc::Admitted,
        call_scope: crate::host_rpc::CallScope,
        deadline: u64,
    ) -> HandlerFuture<RpcData> {
        self.submit_sql(admitted, call_scope, deadline, Origin::WorkflowOperator)
    }

    fn submit_sql(
        &self,
        admitted: crate::outbound_rpc::Admitted,
        call_scope: crate::host_rpc::CallScope,
        deadline: u64,
        origin: Origin,
    ) -> HandlerFuture<RpcData> {
        let crate::outbound_rpc::Admitted {
            reservation,
            scope,
            name,
            method,
            args,
        } = admitted;
        let call = self.submit_command(
            Submission {
                reservation,
                scope,
                name,
                method,
                input: Input::Rpc(args),
                upgrade: None,
            },
            call_scope,
            deadline,
            origin,
        );
        Box::pin(async move {
            match call.await? {
                Reply::Rpc(response) => Ok(response),
                Reply::Fetch(_) | Reply::WebSocket(_) => {
                    Err(super::super::CommandFailure::CorruptState.into())
                }
            }
        })
    }

    fn submit_command(
        &self,
        submission: Submission,
        call_scope: crate::host_rpc::CallScope,
        deadline: u64,
        origin: Origin,
    ) -> HandlerFuture<Reply> {
        let Submission {
            reservation,
            scope,
            name,
            method,
            input: payload,
            upgrade,
        } = submission;
        let fetch = matches!(payload, Input::Fetch(_));
        let accepts_sse = matches!(&payload, Input::Fetch(request)
            if super::super::native_fetch::accepts_sse(request));
        let websocket = matches!(payload, Input::WebSocket(_));
        let identified = call_scope.kv_put_identity.as_ref();
        // Only a reserved upgrade needs these to bind its claimed transport.
        let transport = match (&upgrade, &origin) {
            (Some(_), Origin::Native { configuration }) => {
                Some((scope.clone(), name.clone(), *configuration))
            }
            _ => None,
        };
        let prepared = (|| -> anyhow::Result<_> {
            self.check_open()?;
            let route = match &origin {
                Origin::Event(authority) => self.handle.core.host.event_ingress_route(
                    &scope,
                    &method,
                    authority,
                    &self.handle.core.log,
                )?,
                Origin::KvPreparation { .. } => {
                    anyhow::ensure!(
                        method == crate::application::kv::raft_wire::PREPARE,
                        super::super::CommandFailure::UnsupportedCapability
                    );
                    self.kv_wire_input_limit(&scope, &method)?;
                    native_rpc::validate_identity(
                        "cellar-kv-service",
                        crate::deploy::KV_CLASS,
                        &scope,
                        name.as_deref(),
                    )?;
                    self.handle.core.host.sql_ingress_route(
                        &scope,
                        &method,
                        &self.handle.core.log,
                    )?
                }
                Origin::Binding => self.handle.core.host.sql_ingress_route(
                    &scope,
                    &method,
                    &self.handle.core.log,
                )?,
                Origin::Native { configuration } => self.handle.core.host.native_ingress_route(
                    *configuration,
                    &scope,
                    &method,
                    &self.handle.core.log,
                )?,
                Origin::QueueOperator => {
                    anyhow::ensure!(
                        method == crate::application::queue::OPERATOR,
                        super::super::CommandFailure::UnsupportedCapability
                    );
                    self.handle
                        .core
                        .host
                        .queue_operator_route(&scope, &self.handle.core.log)?
                }
                Origin::KvOperator => {
                    anyhow::ensure!(
                        method == crate::application::kv::OPERATOR,
                        super::super::CommandFailure::UnsupportedCapability
                    );
                    self.handle
                        .core
                        .host
                        .kv_operator_route(&scope, &self.handle.core.log)?
                }
                Origin::WorkflowOperator => {
                    anyhow::ensure!(
                        method == crate::application::workflow::OPERATOR,
                        super::super::CommandFailure::UnsupportedCapability
                    );
                    self.handle
                        .core
                        .host
                        .workflow_operator_route(&scope, &self.handle.core.log)?
                }
                Origin::Operator => {
                    anyhow::ensure!(
                        method == crate::application::sql::operator::METHOD,
                        super::super::CommandFailure::UnsupportedCapability
                    );
                    self.handle
                        .core
                        .host
                        .sql_operator_route(&scope, &self.handle.core.log)?
                }
            };
            if let Some(identity) = identified {
                use crate::application::kv;
                let client = identity.command.client.bytes();
                anyhow::ensure!(
                    ((matches!(&origin, Origin::Binding)
                        && method == kv::PUT_IDENTIFIED
                        && client.starts_with(kv::PUT_IDENTITY_PREFIX))
                        || (matches!(&origin, Origin::KvOperator)
                            && method == kv::OPERATOR
                            && client.starts_with(kv::EDIT_IDENTITY_PREFIX)))
                        && scope
                            .split_once(':')
                            .is_some_and(|(class, _)| class == crate::deploy::KV_CLASS),
                    super::super::CommandFailure::UnsupportedCapability
                );
                anyhow::ensure!(
                    identity.target.cluster == route.cluster
                        && identity.target.namespace == route.namespace
                        && identity.target.cell == route.cell,
                    super::super::CommandFailure::WrongIncarnation
                );
            }
            let inline_read = if (method == "__kvGet"
                || (method == "__kvList" && matches!(&payload, Input::Rpc(RpcData::Structured(_)))))
                && matches!(&origin, Origin::Binding | Origin::Native { .. })
            {
                self.handle
                    .core
                    .host
                    .kv_inline_read_route(&route, &method)?
            } else {
                None
            };
            if route.history_hint.is_some() {
                self.handle.core.log.performance().increment(
                    crate::raft::performance::Counter::CellBindingAppliedHistoryHints,
                    1,
                );
            }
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
                .ok_or(super::super::CommandFailure::Overloaded)?;
            let now = self.handle.domain.mono_ms()?;
            let timeout = Duration::from_millis(
                deadline
                    .checked_sub(now)
                    .filter(|n| *n != 0)
                    .ok_or(RuntimeError::DeadlineExceeded)?,
            );
            // Admit at once when control metadata credit is free. A transiently
            // full bank defers to a wait inside the future, bounded by this
            // call's deadline; nothing is routed or submitted before admission.
            let memory = match self.metadata_admission(timeout, bytes) {
                Ok((_, memory)) => Some(memory),
                Err(super::super::CommandFailure::Overloaded)
                    if bytes <= self.control_budget().capacity().0 =>
                {
                    None
                }
                Err(error) => return Err(error.into()),
            };
            let mut rng = crate::asyncrt::rng("stateless-sql-command");
            let mut nonce = [0; 16];
            let mut creation = [0; 16];
            let mut incarnation = [0; 16];
            rng.fill_bytes(&mut nonce);
            if let Some(upgrade) = &upgrade {
                nonce = upgrade.nonce();
            }
            rng.fill_bytes(&mut creation);
            rng.fill_bytes(&mut incarnation);
            creation[0] |= 1;
            incarnation[0] |= 1;
            let input = match (&payload, &origin) {
                (Input::Fetch(request), Origin::Native { .. }) => {
                    anyhow::ensure!(
                        method == super::super::native_fetch::OPERATION,
                        super::super::CommandFailure::UnsupportedCapability
                    );
                    // An upgrade names this process as its session owner
                    // and carries only the hash of the reserved event token.
                    let descriptor = upgrade.as_ref().map(|upgrade| {
                        super::super::native_fetch::UpgradeDescriptor {
                            owner: self.transport().session_owner(),
                            token: upgrade.token_hash(),
                        }
                    });
                    super::super::native_fetch::encode_ingress_request(
                        name.as_deref(),
                        request,
                        route.max_input_bytes,
                        nonce,
                        descriptor.as_ref(),
                    )?
                }
                (Input::Fetch(_), _) => {
                    anyhow::bail!(super::super::CommandFailure::UnsupportedCapability)
                }
                (Input::WebSocket(event), Origin::Native { .. }) => {
                    anyhow::ensure!(
                        method == super::super::native_websocket::OPERATION,
                        super::super::CommandFailure::UnsupportedCapability
                    );
                    super::super::native_websocket::encode(nonce, event, route.max_input_bytes)?
                }
                (Input::WebSocket(_), _) => {
                    anyhow::bail!(super::super::CommandFailure::UnsupportedCapability)
                }
                (_, Origin::Event(authority)) => super::super::native_event_rpc::encode_ingress(
                    &scope,
                    name.as_deref(),
                    &method,
                    authority.as_ref().clone(),
                    payload.rpc()?,
                    route.max_input_bytes,
                    nonce,
                )?,
                (_, _) if identified.is_some() => native_rpc::encode_request(
                    name.as_deref(),
                    payload.rpc()?,
                    route.max_input_bytes,
                )?,
                (_, _) => native_rpc::encode_ingress_request(
                    name.as_deref(),
                    payload.rpc()?,
                    nonce,
                    route.max_input_bytes,
                )?,
            };
            let creation = ProposalId::new(creation)?;
            let candidate = CellHistory {
                cluster: route.cluster,
                namespace: route.namespace,
                cell: route.cell,
                incarnation: IncarnationId::new(incarnation)?,
            };
            let retry_until_ms = if let Some(identity) = identified {
                identity.retry_until_ms
            } else {
                u64::try_from(crate::asyncrt::wall_ms())?
                    .checked_add(route.max_retry_window_ms.min(60_000))
                    .ok_or(RuntimeError::DeadlineExceeded)?
            };
            Ok((
                route.admission,
                route.schema,
                route.contract,
                route.durability,
                route.history_hint,
                inline_read,
                candidate,
                creation,
                retry_until_ms,
                input,
                deadline,
                memory,
                bytes,
            ))
        })();
        tracing::debug!(target: "cellar::raft::sql_ingress", %method, phase = "prepared", success = prepared.is_ok());
        let owner = self.internal_observer();
        Box::pin(async move {
            let identified = call_scope.kv_put_identity.as_ref();
            let (
                admission,
                schema,
                contract,
                durability,
                history_hint,
                inline_read,
                candidate,
                creation,
                retry_until_ms,
                input,
                deadline,
                memory,
                admission_bytes,
            ) = prepared?;
            let tracing_enrollment = history_hint.is_none();
            if tracing_enrollment {
                tracing::trace!(target: "cellar::raft::enrollment_timing", phase = "ingress_polled",
                    %method, ?creation, at_ms = owner.handle.domain.mono_ms().ok(), deadline_ms = deadline);
            }
            let memory = match memory {
                Some(memory) => memory,
                None => {
                    owner
                        .metadata_admission_waiting(deadline, admission_bytes)
                        .await?
                }
            };
            if tracing_enrollment {
                tracing::trace!(target: "cellar::raft::enrollment_timing", phase = "metadata_admitted",
                    %method, ?creation, at_ms = owner.handle.domain.mono_ms().ok(), deadline_ms = deadline);
            }
            // Local contenders must not repeatedly overtake a caller after
            // consuming its observed sequence. The retained metadata admission
            // bounds this waiter; the original deadline includes its FIFO wait.
            // Other nodes still require the exact consumed-other proof below.
            let lane = owner
                .handle
                .core
                .sql_ingress_lanes
                .enter(&candidate, memory)?;
            let upgrade = Mutex::new(upgrade);
            let selected = Mutex::new(None);
            let command = Mutex::new(None);
            let submitted = std::sync::atomic::AtomicBool::new(false);
            // An earlier ambiguous attempt of this command; a later definite
            // refusal of the same identity cannot erase it.
            let uncertain = std::sync::atomic::AtomicBool::new(false);
            let enrollment_pending = std::sync::atomic::AtomicBool::new(false);
            let enrollment_ambiguous = std::sync::atomic::AtomicBool::new(false);
            let started = owner.handle.domain.mono_ms()?;
            let remaining = || -> anyhow::Result<Duration> {
                let now = owner.handle.domain.mono_ms()?;
                Ok(Duration::from_millis(
                    deadline
                        .checked_sub(now)
                        .filter(|n| *n != 0)
                        .ok_or(RuntimeError::DeadlineExceeded)?,
                ))
            };
            let operation = async {
                let mut inline_read = inline_read;
                // A read-only inline lookup with an already known local history
                // locator does not mutate cell sequence numbers and does not
                // need exclusive serialization on the cell's mutation lane.
                // Fresh quorum authority (and S3 coverage when required) is
                // still enforced by `query_resource`.
                if let (Some(history), Some(mut route)) =
                    (history_hint.as_ref(), inline_read.as_ref().cloned())
                {
                    owner.check_open()?;
                    remaining()?;
                    route.history_hint = Some(history.clone());
                    let response = owner
                        .query_resource(route, input.clone(), remaining()?, false)
                        .await?;
                    if !crate::application::kv::read::is_fallback(&response)? {
                        if let Some(limit) = reservation.reply_limit() {
                            anyhow::ensure!(
                                matches!(&response, RpcData::Structured(bytes) if bytes.len() <= limit),
                                crate::application::rpc::Failure::new(
                                    crate::application::rpc::Code::InvalidResponse
                                )
                            );
                        }
                        remaining()?;
                        return Ok((Reply::Rpc(response), None, None));
                    }
                    // The callback returned its fallback sentinel; enter the
                    // serialized mutation path without repeating the inline read.
                    inline_read = None;
                }
                let mut turn = lane.lock().await;
                owner.check_open()?;
                remaining()?;
                if tracing_enrollment {
                    tracing::trace!(target: "cellar::raft::enrollment_timing", phase = "lane_acquired",
                        %method, ?creation, at_ms = owner.handle.domain.mono_ms().ok(), deadline_ms = deadline);
                }
                tracing::debug!(target: "cellar::raft::sql_ingress", %method, phase = "lane_entered");
                // A local applied history is only a locator. Neither it nor a
                // handed-off sequence grants execution or durability authority.
                let (history, enrollment) = if let Some(identity) = identified {
                    let history = ready_name(&owner, &candidate, deadline)
                        .await?
                        .filter(|history| history == &identity.target)
                        .ok_or(super::super::CommandFailure::WrongIncarnation)?;
                    (history, None)
                } else if let Some(history) = history_hint {
                    (history, None)
                } else {
                    'enrollment: loop {
                        let cell = owner.cell(candidate.clone())?;
                        let call = cell.enroll(
                            CellEnrollmentRequest {
                                creation,
                                durability,
                            },
                            remaining()?,
                        );
                        enrollment_pending.store(true, Ordering::Release);
                        enrollment_ambiguous.store(true, Ordering::Release);
                        match call.await {
                            Ok(response) => {
                                enrollment_pending.store(false, Ordering::Release);
                                break (candidate.clone(), Some(response));
                            }
                            Err(error) => {
                                enrollment_ambiguous.store(error.ambiguous, Ordering::Release);
                                let retry = retry_unsubmitted_enrollment(&error);
                                loop {
                                    if !retry {
                                        match ready_name(&owner, &candidate, deadline).await {
                                            Ok(Some(history)) => {
                                                enrollment_pending.store(false, Ordering::Release);
                                                break 'enrollment (history, None);
                                            }
                                            Ok(None) => (),
                                            Err(resolution) => {
                                                return Err(
                                                    EnrollmentReconciliationError::context(
                                                        error.into(),
                                                        resolution,
                                                    ),
                                                );
                                            }
                                        }
                                    }
                                    let delay = (remaining()?.as_millis() as u64).min(
                                        owner.handle.core.controller.limits().retry_interval_ms,
                                    );
                                    let now = owner.handle.domain.mono_ms()?;
                                    owner
                                        .handle
                                        .domain
                                        .sleep_until(now.saturating_add(delay).min(deadline))?
                                        .await;
                                    // A typed pre-entry refusal proves this attempt
                                    // did not enter initialization. Retry only the
                                    // same creation; no name/absence cut is needed.
                                    // Every other failure still reconciles above.
                                    if retry {
                                        break;
                                    }
                                }
                            }
                        }
                    }
                };
                let newly_enrolled = enrollment.is_some();
                if tracing_enrollment {
                    tracing::trace!(target: "cellar::raft::enrollment_timing", phase = "history_returned",
                        %method, ?creation, at_ms = owner.handle.domain.mono_ms().ok(), deadline_ms = deadline);
                }
                // Reuse ordinary discovery/enrollment. This history is only a
                // locator; the read still needs current quorum authority. A
                // freshly enrolled cell needs the original schema command.
                if let Some(mut route) = inline_read.filter(|_| !newly_enrolled) {
                    route.history_hint = Some(history.clone());
                    let response = owner
                        .query_resource(route, input.clone(), remaining()?, false)
                        .await?;
                    if !crate::application::kv::read::is_fallback(&response)? {
                        if let Some(limit) = reservation.reply_limit() {
                            anyhow::ensure!(
                                matches!(&response, RpcData::Structured(bytes) if bytes.len() <= limit),
                                crate::application::rpc::Failure::new(
                                    crate::application::rpc::Code::InvalidResponse
                                )
                            );
                        }
                        remaining()?;
                        return Ok((Reply::Rpc(response), None, Some(turn)));
                    }
                    // Only the private callback's eligibility sentinel may
                    // enter the original command. Errors retain their cause;
                    // input, identity and deadline remain fixed.
                }
                *selected.lock().unwrap() = Some(history.clone());
                tracing::debug!(target: "cellar::raft::sql_ingress", %method,
                    phase="history", newly_enrolled, elapsed_ms=owner.handle.domain.mono_ms()?.saturating_sub(started));
                // Enrollment itself can acknowledge its exact compiled intent.
                // Keep that owned minimum proof through response construction;
                // accepted/creating grants no current catalog/broker readiness.
                if method == "__catalogConfigure"
                    && matches!(&origin, Origin::Event(authority)
                        if matches!(authority.as_ref(), super::super::native_event_rpc::Authority::Event(caller)
                            if caller.require_provisioning().is_ok()))
                {
                    let response = if let Some(proof) = &enrollment {
                        owner
                            .handle
                            .core
                            .host
                            .enrolled_event_configuration(
                                &history,
                                CellEnrollmentRequest {
                                    creation,
                                    durability,
                                },
                                proof,
                                &input,
                            )?
                            .map(|status| {
                                crate::application::encode_rpc(
                                    &cellar_native::clone::StructuredValue::from_json(
                                        serde_json::json!({"ok":status}),
                                    )?,
                                )
                            })
                            .transpose()?
                    } else {
                        owner
                            .joined_event_configuration(&history, &input, durability, deadline)
                            .await?
                    };
                    if let Some(response) = response {
                        if let Some(limit) = reservation.reply_limit() {
                            anyhow::ensure!(
                                matches!(&response, RpcData::Structured(bytes) if bytes.len() <= limit),
                                crate::application::rpc::Failure::new(
                                    crate::application::rpc::Code::InvalidResponse
                                )
                            );
                        }
                        remaining()?;
                        return Ok((Reply::Rpc(response), None, Some(turn)));
                    }
                }
                // Updates and other primitives need the same bounded SQL/image
                // admissions. Do not retain enrollment output beside a producer.
                drop(enrollment);
                if let Origin::KvPreparation { digest, length } = origin {
                    let store = owner.kv_wire_store(&history)?;
                    let reference = store.prepare_reference(&history, digest, length)?;
                    let encoded = crate::application::kv::raft_wire::prepared(&history, reference)?;
                    let response = crate::application::encode_rpc(
                        &cellar_native::clone::StructuredValue::from_json(serde_json::json!(
                            encoded
                        ))?,
                    )?;
                    if let Some(limit) = reservation.reply_limit() {
                        anyhow::ensure!(
                            matches!(&response, RpcData::Structured(bytes) if bytes.len() <= limit),
                            crate::application::rpc::Failure::new(
                                crate::application::rpc::Code::InvalidResponse
                            )
                        );
                    }
                    remaining()?;
                    owner.handle.core.log.performance().increment(
                        crate::raft::performance::Counter::CellKvResolvedPayloadPreparations,
                        1,
                    );
                    return Ok((Reply::Rpc(response), None, Some(turn)));
                }
                let cell = owner.cell(history.clone())?;
                // The runtime-owned initializer creates an empty stream. This
                // is a hint at the enrollment cut, never an exclusive sequence
                // reservation: another caller can still consume it first.
                let id = if let Some(identity) = identified {
                    identity.command
                } else {
                    let now = owner.handle.domain.mono_ms()?;
                    let inherited = turn.take_successor(&history, schema, now);
                    let node_hint = turn.take_node_successor(&history, schema, now);
                    // Consume every candidate even if a higher-priority hint wins.
                    // An unknown command cannot leave an older invocation hint behind.
                    let invocation_hint = call_scope.ingress_cursor.as_ref().and_then(|cursor| {
                        cursor.take(
                            super::super::ingress_cursor::Key::new(&history, schema),
                            now,
                        )
                    });
                    let next = if newly_enrolled {
                        1
                    } else if let Some(next) = inherited.or(invocation_hint).or(node_hint) {
                        owner.handle.core.log.performance().increment(
                            crate::raft::performance::Counter::CellIngressSequenceHints,
                            1,
                        );
                        next
                    } else {
                        observe(&cell, 0, remaining()?).await?.next
                    };
                    tracing::debug!(target: "cellar::raft::sql_ingress", %method,
                        phase="sequence", next, inherited=inherited.is_some(), elapsed_ms=owner.handle.domain.mono_ms()?.saturating_sub(started));
                    CommandId::new(sql_ingress_identity::client(), next)?
                };
                *command.lock().unwrap() = Some(id);
                let fingerprint = super::super::command_request_digest(&input);
                let mut attempt = 0u64;
                let receipt = loop {
                    let id = command
                        .lock()
                        .unwrap()
                        .ok_or(super::super::CommandFailure::CorruptState)?;
                    let mut options = CommandOptions::new(id, retry_until_ms);
                    options.durability = durability;
                    options.timeout = remaining()?;
                    let dispatch_budget_ms = options.timeout.as_millis();
                    attempt = attempt
                        .checked_add(1)
                        .ok_or(super::super::CommandFailure::Overloaded)?;
                    submitted.store(true, Ordering::Release);
                    let result = cell
                        .command_retaining_admitted(
                            &contract,
                            input.clone(),
                            options,
                            Some(reservation.clone()),
                            admission,
                            None,
                        )
                        .await;
                    tracing::debug!(target: "cellar::raft::sql_ingress", %method,
                        phase="command", attempt, sequence=id.sequence(), success=result.is_ok(),
                        elapsed_ms=owner.handle.domain.mono_ms()?.saturating_sub(started));
                    match result {
                        Ok(receipt) => break receipt,
                        Err(error)
                            if identified.is_none()
                                && matches!(
                                    error.cause.refusal(),
                                    Some(super::super::CommandFailure::CommandConflict)
                                ) =>
                        {
                            // The dispatch error alone is not non-commit proof. A
                            // fresh quorum read must find a different immutable
                            // fingerprint at this exact occupied sequence.
                            let observed = match observe(&cell, id.sequence(), remaining()?).await {
                                Ok(observed) => observed,
                                Err(proof_error) => {
                                    return Err(anyhow::Error::from(error).context(format!(
                                        "ingress sequence conflict proof failed: {proof_error}"
                                    )))
                                }
                            };
                            if !observed.consumed_other(id.sequence(), fingerprint) {
                                return Err(dispatch_failure(error, attempt, dispatch_budget_ms));
                            }
                            // Another command holds this sequence, so no
                            // earlier attempt of this identity can commit.
                            submitted.store(false, Ordering::Release);
                            uncertain.store(false, Ordering::Release);
                            *command.lock().unwrap() = Some(CommandId::new(
                                sql_ingress_identity::client(),
                                observed.next,
                            )?);
                        }
                        Err(error)
                            if identified.is_some()
                                && matches!(
                                    error.cause.refusal(),
                                    Some(super::super::CommandFailure::CommandConflict)
                                ) =>
                        {
                            // A staged or forwarded refusal can carry ambiguity.
                            // Resolve it only when a fresh read of the exact
                            // history finds a different input at this sequence.
                            let proof = cell
                                .receipt_direct(
                                    CellReceiptRequest {
                                        id,
                                        contract: contract.clone(),
                                        input: input.clone(),
                                        durability,
                                    },
                                    remaining()?,
                                )
                                .await;
                            if proof.as_ref().err().is_some_and(|cause| {
                                matches!(
                                    cause.refusal(),
                                    Some(super::super::CommandFailure::CommandConflict)
                                )
                            }) {
                                uncertain.store(false, Ordering::Release);
                                return Err(Arc::new(CellCommandError {
                                    command: id,
                                    ambiguous: false,
                                    cause: Box::new(CellDispatchError::execution(
                                        crate::raft::execution::ExecutionError::Refused(
                                            super::super::CommandFailure::CommandConflict,
                                        ),
                                    )),
                                })
                                .into());
                            }
                            return Err(dispatch_failure(error, attempt, dispatch_budget_ms)
                                .context(
                                    "identified KV receipt did not prove a conflicting command",
                                ));
                        }
                        // Resolve the original identity and input for every
                        // origin. An earlier ambiguous attempt remains unknown
                        // until a receipt or a conflicting sequence is proven.
                        Err(error) if retry_command(&error) => {
                            if error.ambiguous {
                                uncertain.store(true, Ordering::Release);
                            }
                            // The admitted attempt already returned. The
                            // sealed ingress cannot start another attempt.
                            if owner.handle.admission.is_draining() {
                                return Err(dispatch_failure(error, attempt, dispatch_budget_ms));
                            }
                            let retry_at = owner.handle.domain.mono_ms()?.saturating_add(
                                owner.handle.core.controller.limits().retry_interval_ms,
                            );
                            if retry_at >= deadline {
                                return Err(dispatch_failure(error, attempt, dispatch_budget_ms));
                            }
                            owner.handle.domain.sleep_until(retry_at)?.await;
                        }
                        Err(error) => {
                            return Err(dispatch_failure(error, attempt, dispatch_budget_ms))
                        }
                    }
                };
                let id = command
                    .lock()
                    .unwrap()
                    .ok_or(super::super::CommandFailure::CorruptState)?;
                anyhow::ensure!(
                    receipt.id == id
                        && receipt.version.history == history
                        && receipt.durability >= durability,
                    super::super::CommandFailure::CorruptState
                );
                if websocket {
                    let outcome = match receipt.result.as_slice() {
                        [outcome @ (super::super::native_websocket::DELIVERED
                        | super::super::native_websocket::REVOKED)] => *outcome,
                        _ => anyhow::bail!(super::super::CommandFailure::CorruptState),
                    };
                    remaining()?;
                    return Ok((Reply::WebSocket(outcome), Some((history, id)), Some(turn)));
                }
                if fetch {
                    let mut response =
                        super::super::native_fetch::decode_response(&receipt.result)?;
                    if let Some(crate::engine_api::HttpResponseWebSocket::Shared(mut shared)) =
                        response.websocket.take()
                    {
                        // The leader released the opening capability behind
                        // its proof. The receipt selects which transport can
                        // consume this request's one reservation.
                        anyhow::ensure!(
                            accepts_sse == (response.status == 200),
                            super::super::CommandFailure::CorruptState
                        );
                        let key = crate::ws_shared::SessionKey {
                            cell: crate::raft::cell_groups::cell_image_history_digest(&history),
                            id: shared.session,
                        };
                        let reservation = upgrade.lock().unwrap().take();
                        match reservation.and_then(|r| r.claim(key)) {
                            Some(claimed) if accepts_sse => {
                                response.stream = Some(crate::application::http::sse::body(
                                    claimed,
                                    owner.handle.domain.clone(),
                                ));
                            }
                            Some(claimed) => {
                                if let Some((scope, name, configuration)) = &transport {
                                    shared.transport = Some(crate::ws_shared::Transport {
                                        claimed,
                                        scope: scope.clone(),
                                        name: name.clone(),
                                        configuration: *configuration,
                                    });
                                    response.websocket = Some(
                                        crate::engine_api::HttpResponseWebSocket::Shared(shared),
                                    );
                                } else {
                                    response =
                                        super::super::native_fetch::session_unavailable(false);
                                }
                            }
                            // An open that was never released leaves a row
                            // that the cell's lease reports lost.
                            _ => {
                                response =
                                    super::super::native_fetch::session_unavailable(accepts_sse)
                            }
                        }
                    }
                    remaining()?;
                    return Ok((Reply::Fetch(response), Some((history, id)), Some(turn)));
                }
                let response = native_rpc::decode_response(&receipt.result)?;
                if let Some(limit) = reservation.reply_limit() {
                    anyhow::ensure!(
                        matches!(&response, RpcData::Structured(bytes) if bytes.len() <= limit),
                        crate::application::rpc::Failure::new(
                            crate::application::rpc::Code::InvalidResponse
                        )
                    );
                }
                remaining()?;
                Ok((Reply::Rpc(response), Some((history, id)), Some(turn)))
            };
            let timed = async {
                let timer = owner.handle.domain.sleep_until(deadline)?;
                crate::asyncrt::select! {
                    result = operation => result,
                    _ = timer => Err(RuntimeError::DeadlineExceeded.into()),
                }
            };
            crate::runtime::cancellation::receive(
                call_scope.parent_cancellation.as_ref(),
                call_scope.signal.as_ref(),
                timed,
            )
            .await
            .and_then(|(reply, completed, turn)| {
                // Preserve FIFO ownership through the original success selection.
                // Cancellation, deadline or an undelivered receipt replenishes
                // neither the live lane, invocation cursor nor node advice.
                if let (Some((history, id)), Some(mut turn)) = (completed, turn) {
                    let now = owner.handle.domain.mono_ms()?;
                    anyhow::ensure!(now < deadline, RuntimeError::DeadlineExceeded);
                    if identified.is_some() {
                        return Ok(reply);
                    }
                    turn.acknowledged(&history, id, schema, deadline, now);
                    if let Some(cursor) = call_scope.ingress_cursor.as_ref() {
                        cursor.remember(
                            super::super::ingress_cursor::Key::new(&history, schema),
                            id.sequence(),
                            deadline,
                            now,
                        );
                    }
                }
                Ok(reply)
            })
            .map_err(|cause| {
                let Some(command) = command.into_inner().unwrap() else {
                    if enrollment_pending.load(Ordering::Acquire) {
                        return EnrollmentCallError {
                            creation,
                            target: candidate,
                            minimum: durability,
                            ambiguous: enrollment_ambiguous.load(Ordering::Acquire),
                            cause,
                        }
                        .into();
                    }
                    return cause;
                };
                let error = cause.downcast_ref::<Arc<CellCommandError>>();
                let ambiguous = !error.is_some_and(|error| error.proves_interruption(command))
                    && (error.map_or_else(
                        || submitted.load(Ordering::Acquire),
                        |error| error.ambiguous,
                    ) || uncertain.load(Ordering::Acquire));
                CallError {
                    command,
                    target: selected.into_inner().unwrap(),
                    ambiguous,
                    cause,
                }
                .into()
            })
        })
    }
}

/// Fresh name selection is read-only, including recovery of another creator's
/// history. An absence cut never proves a pending creation cannot still commit.
pub(super) async fn ready_name(
    owner: &RaftCells,
    candidate: &CellHistory,
    deadline: u64,
) -> anyhow::Result<Option<CellHistory>> {
    ready_name_scoped(owner, candidate, deadline, false).await
}

pub(super) async fn ready_name_scoped(
    owner: &RaftCells,
    candidate: &CellHistory,
    deadline: u64,
    source_proven: bool,
) -> anyhow::Result<Option<CellHistory>> {
    if source_proven {
        super::super::require_framework_dispatch()?;
    }
    let mut noted = false;
    loop {
        let now = owner.handle.domain.mono_ms()?;
        let remaining = deadline
            .checked_sub(now)
            .filter(|remaining| *remaining != 0)
            .ok_or(RuntimeError::DeadlineExceeded)?;
        let options = QueryOptions {
            timeout: Duration::from_millis(remaining),
            ..QueryOptions::default()
        };
        let result = if source_proven {
            owner
                .resolve_cell_history_direct(
                    candidate.cluster,
                    candidate.namespace,
                    candidate.cell.clone(),
                    options,
                )
                .await
        } else {
            owner
                .resolve_cell_history(
                    candidate.cluster,
                    candidate.namespace,
                    candidate.cell.clone(),
                    options,
                )
                .await
        };
        match result {
            Err(error)
                if matches!(
                    error.as_ref(),
                    CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                        RuntimeError::NotReady
                    )))
                ) =>
            {
                if !noted {
                    tracing::debug!(target: "cellar::raft::sql_ingress", phase = "discovery-pending");
                    noted = true;
                }
                let now = owner.handle.domain.mono_ms()?;
                let next = now
                    .saturating_add(owner.handle.core.controller.limits().retry_interval_ms)
                    .min(deadline);
                owner.handle.domain.sleep_until(next)?.await;
            }
            result => return result.map_err(anyhow::Error::from),
        }
    }
}

async fn observe(
    cell: &RaftCellHandle,
    sequence: u64,
    timeout: Duration,
) -> anyhow::Result<Observation> {
    let mut nonce = [0; 16];
    crate::asyncrt::rng("sql-ingress-sequence-query").fill_bytes(&mut nonce);
    nonce[0] |= 1;
    let result = cell
        .query(
            ProposalId::new(nonce)?,
            &cell.contract(sql_ingress_identity::OPERATION)?,
            sequence.to_be_bytes().to_vec(),
            QueryOptions {
                consistency: QueryConsistency::Linearizable,
                timeout,
                ..QueryOptions::default()
            },
        )
        .await?;
    anyhow::ensure!(
        result.version.history == *cell.history(),
        super::super::CommandFailure::CorruptState
    );
    Observation::decode(&result.result)
}

fn dispatch_failure(error: Arc<CellCommandError>, attempt: u64, budget_ms: u128) -> anyhow::Error {
    // Preserve the typed original cause and ambiguity while exposing whether
    // discovery consumed the budget or the target itself missed its deadline.
    let message =
        format!("Raft target attempt {attempt} started with {budget_ms}ms remaining: {error}");
    anyhow::Error::from(error).context(message)
}

/// Whether a failed command may be retried under its identity: its
/// outcome is unknown, or a leadership or readiness refusal proves that this
/// attempt did not commit. Adapter saturation returns immediately, including
/// when earlier checkpoints leave the command's outcome unknown.
pub(crate) fn retry_command(error: &CellCommandError) -> bool {
    let refusal = error.cause.refusal();
    if matches!(
        error.cause.as_ref(),
        CellDispatchError::Failed(DispatchFailure(DispatchFault::Transport(
            crate::raft::transport::TransportError::CommandOriginRefused
        )))
    ) || matches!(
        refusal,
        Some(
            super::super::CommandFailure::ApplicationOverloaded
                | super::super::CommandFailure::InvocationRetired
        )
    ) {
        return false;
    }
    error.ambiguous
        || matches!(
            error.cause.as_ref(),
            CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                RuntimeError::NotLeader
            )))
        )
        || matches!(
            refusal,
            Some(
                super::super::CommandFailure::Unavailable
                    | super::super::CommandFailure::NotLeader { .. }
            )
        )
}

pub(super) fn retry_unsubmitted_enrollment(error: &CellEnrollmentError) -> bool {
    !error.ambiguous
        && matches!(
            error.cause.as_ref(),
            CellDispatchError::Failed(DispatchFailure(DispatchFault::Runtime(
                RuntimeError::Overloaded
                    | RuntimeError::NotReady
                    | RuntimeError::NotFound
                    | RuntimeError::NotLeader
            )))
        )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enrollment_retry_requires_a_typed_pre_entry_refusal() -> anyhow::Result<()> {
        for reason in [
            RuntimeError::Overloaded,
            RuntimeError::NotReady,
            RuntimeError::NotFound,
            RuntimeError::NotLeader,
            RuntimeError::DeadlineExceeded,
            RuntimeError::Closed,
        ] {
            let retry = matches!(
                reason,
                RuntimeError::Overloaded
                    | RuntimeError::NotReady
                    | RuntimeError::NotFound
                    | RuntimeError::NotLeader
            );
            let mut error = CellEnrollmentError {
                creation: ProposalId::new([1; 16])?,
                ambiguous: false,
                cause: Box::new(CellDispatchError::runtime(reason)),
            };
            assert_eq!(retry_unsubmitted_enrollment(&error), retry);
            error.ambiguous = true;
            assert!(!retry_unsubmitted_enrollment(&error));
        }
        let error = CellEnrollmentError {
            creation: ProposalId::new([1; 16])?,
            ambiguous: false,
            cause: Box::new(CellDispatchError::execution(
                crate::raft::execution::ExecutionError::Refused(
                    super::super::super::CommandFailure::Overloaded,
                ),
            )),
        };
        assert!(!retry_unsubmitted_enrollment(&error));
        Ok(())
    }

    #[test]
    fn session_events_retry_their_identity_only_while_the_outcome_can_resolve() -> anyhow::Result<()>
    {
        use super::super::super::CommandFailure;
        let error = |ambiguous: bool, cause: CellDispatchError| -> anyhow::Result<_> {
            Ok(CellCommandError {
                command: CommandId::new(sql_ingress_identity::client(), 7)?,
                ambiguous,
                cause: Box::new(cause),
            })
        };
        let refused = |failure| {
            CellDispatchError::execution(crate::raft::execution::ExecutionError::Refused(failure))
        };
        for (cause, retry) in [
            (CellDispatchError::runtime(RuntimeError::NotLeader), true),
            (CellDispatchError::runtime(RuntimeError::NotReady), true),
            (refused(CommandFailure::Unavailable), true),
            (refused(CommandFailure::NotLeader { leader: None }), true),
            (
                CellDispatchError::transport(
                    crate::raft::transport::TransportError::CommandOriginRefused,
                ),
                false,
            ),
            (CellDispatchError::runtime(RuntimeError::Overloaded), false),
            (refused(CommandFailure::Overloaded), false),
            (refused(CommandFailure::ApplicationOverloaded), false),
            (refused(CommandFailure::UnsupportedCapability), false),
            (
                CellDispatchError::runtime(RuntimeError::DeadlineExceeded),
                false,
            ),
        ] {
            assert_eq!(retry_command(&error(false, cause)?), retry);
        }
        assert!(
            retry_command(&error(
                true,
                CellDispatchError::runtime(RuntimeError::DeadlineExceeded)
            )?),
            "an unknown outcome is resolved by its own identity"
        );
        for terminal in [
            CommandFailure::ApplicationOverloaded,
            CommandFailure::InvocationRetired,
        ] {
            assert!(!retry_command(&error(true, refused(terminal))?));
        }
        Ok(())
    }

    #[test]
    fn only_the_original_definite_interruption_resolves_ambiguity() -> anyhow::Result<()> {
        use super::super::super::CommandFailure;
        let original = CommandId::new(sql_ingress_identity::client(), 7)?;
        let foreign = CommandId::new(sql_ingress_identity::client(), 8)?;
        let error = |command, interrupted, ambiguous| CellCommandError {
            command,
            ambiguous,
            cause: Box::new(CellDispatchError::execution(
                crate::raft::execution::ExecutionError::Refused(CommandFailure::Interrupted {
                    command: interrupted,
                    checkpoints: 1,
                }),
            )),
        };
        assert!(error(original, original, false).proves_interruption(original));
        assert!(!error(original, original, true).proves_interruption(original));
        assert!(!error(foreign, original, false).proves_interruption(original));
        assert!(!error(original, foreign, false).proves_interruption(original));
        Ok(())
    }

    #[test]
    fn enrollment_error_keeps_the_original_creation_history_minimum_and_cause() -> anyhow::Result<()>
    {
        let original = Arc::new(CellEnrollmentError {
            creation: ProposalId::new([1; 16])?,
            ambiguous: true,
            cause: Box::new(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)),
        });
        let history = CellHistory {
            cluster: cellar_logic::consensus::ClusterId::new([2; 16])?,
            namespace: cellar_logic::consensus::NamespaceId::new([3; 16])?,
            cell: cellar_logic::cell_group::CellId::new("FetchCell:target")?,
            incarnation: IncarnationId::new([4; 16])?,
        };
        let error: anyhow::Error = EnrollmentCallError {
            creation: original.creation,
            target: history.clone(),
            minimum: Durability::S3,
            ambiguous: true,
            cause: original.clone().into(),
        }
        .into();
        let stored = error
            .downcast_ref::<crate::sdk::CellBindingEnrollmentError>()
            .unwrap();
        assert_eq!(stored.creation, original.creation);
        assert_eq!(stored.target, history);
        assert_eq!(stored.minimum, Durability::S3);
        assert!(stored.ambiguous);
        assert!(Arc::ptr_eq(
            stored
                .cause
                .downcast_ref::<Arc<CellEnrollmentError>>()
                .unwrap(),
            &original
        ));
        Ok(())
    }

    #[test]
    fn dispatch_context_keeps_the_typed_unknown_outcome() -> anyhow::Result<()> {
        let original = Arc::new(CellCommandError {
            command: CommandId::new(sql_ingress_identity::client(), 2)?,
            ambiguous: true,
            cause: Box::new(CellDispatchError::runtime(RuntimeError::DeadlineExceeded)),
        });
        let contextual = dispatch_failure(original.clone(), 2, 987);
        assert!(contextual.to_string().contains("987ms remaining"));
        assert!(contextual.to_string().contains("deadline exceeded"));
        assert!(Arc::ptr_eq(
            contextual.downcast_ref::<Arc<CellCommandError>>().unwrap(),
            &original
        ));
        Ok(())
    }

    #[test]
    fn enrollment_reconciliation_keeps_both_causes_without_granting_replay() -> anyhow::Result<()> {
        use crate::sdk::CellBindingEnrollmentReconciliationError;

        let original = Arc::new(CellEnrollmentError {
            creation: ProposalId::new([1; 16])?,
            ambiguous: true,
            cause: Box::new(CellDispatchError::execution(
                crate::raft::execution::ExecutionError::Refused(
                    super::super::super::CommandFailure::CommandConflict,
                ),
            )),
        });
        for reason in [
            RuntimeError::NotReady,
            RuntimeError::Overloaded,
            RuntimeError::NotFound,
            RuntimeError::DeadlineExceeded,
            RuntimeError::Closed,
        ] {
            let resolution = Arc::new(CellDispatchError::runtime(reason));
            let error = EnrollmentReconciliationError::context(
                original.clone().into(),
                anyhow::Error::from(resolution.clone()).context("fresh quorum name lookup"),
            );
            let stored = error
                .downcast_ref::<CellBindingEnrollmentReconciliationError>()
                .unwrap();
            assert!(Arc::ptr_eq(
                stored
                    .resolution
                    .downcast_ref::<Arc<CellDispatchError>>()
                    .unwrap(),
                &resolution
            ));
            assert!(Arc::ptr_eq(
                error.downcast_ref::<Arc<CellEnrollmentError>>().unwrap(),
                &original
            ));
            let description = format!("{error:#}");
            assert!(description.contains(&format!("{resolution}")));
            assert!(description.contains("CommandConflict"));
            assert!(description.contains("ambiguous=true"));
            // Discovery admission cannot make the original unknown mutation a
            // missing-target or read-admission retry, even through context.
            assert!(!retry_unsubmitted_enrollment(&original));
            assert!(!super::super::read_admission::retryable(&error));
            assert!(!super::super::super::native_event_query::configuration_target_missing(&error));
        }
        Ok(())
    }
}
