// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Shared immutable resource queries retain the original deadline and private admission.
use super::super::{native_rpc, CommandFailure, QueryAdmission};
use super::*;
use crate::application::{cell_bindings::Route, HandlerFuture};
use crate::engine_api::RpcData;
use crate::raft::completion::RuntimeError;
use cellar_logic::consensus::ProposalId;
use rand::RngCore as _;

impl RaftCells {
    pub(crate) fn resource_read(
        &self,
        admitted: crate::outbound_rpc::Admitted,
        call_scope: crate::host_rpc::CallScope,
        deadline: u64,
        configuration: Option<[u8; 32]>,
    ) -> HandlerFuture<RpcData> {
        let prepared = (|| -> anyhow::Result<_> {
            self.check_open()?;
            let route = self.handle.core.host.resource_read_route(
                None,
                configuration,
                &admitted.scope,
                &admitted.method,
                &self.handle.core.log,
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
            let timeout = Duration::from_millis(
                deadline
                    .checked_sub(self.handle.domain.mono_ms()?)
                    .filter(|remaining| *remaining != 0)
                    .ok_or(RuntimeError::DeadlineExceeded)?,
            );
            // Admit at once when control metadata credit is free. A transiently
            // full bank defers to a wait inside the future, bounded by this
            // read's original deadline; no route is queried before admission.
            let memory = match self.metadata_admission(timeout, bytes) {
                Ok((_, memory)) => Some(memory),
                Err(CommandFailure::Overloaded) if bytes <= self.control_budget().capacity().0 => {
                    None
                }
                Err(error) => return Err(error.into()),
            };
            let input = native_rpc::encode_request(
                admitted.name.as_deref(),
                &admitted.args,
                route.max_input_bytes,
            )?;
            Ok((route, input, memory, bytes, admitted.reservation))
        })();
        let owner = self.internal_observer();
        Box::pin(async move {
            let (route, input, memory, bytes, reservation) = prepared?;
            let memory = match memory {
                Some(memory) => memory,
                None => owner.metadata_admission_waiting(deadline, bytes).await?,
            };
            let timeout = Duration::from_millis(
                deadline
                    .checked_sub(owner.handle.domain.mono_ms()?)
                    .filter(|remaining| *remaining != 0)
                    .ok_or(RuntimeError::DeadlineExceeded)?,
            );
            let held = crate::rpc_reservation::Reservation::shared(Arc::new((reservation, memory)));
            let operation = owner.query_resource(route, input, timeout, false);
            let operation = crate::runtime::cancellation::receive(
                call_scope.parent_cancellation.as_ref(),
                call_scope.signal.as_ref(),
                operation,
            );
            let timer = owner.handle.domain.sleep_until(deadline)?;
            let response = crate::asyncrt::select_biased! { "original resource read deadline";
                _=timer=>Err(anyhow::Error::from(RuntimeError::DeadlineExceeded)),
                result=operation=>result,
            }?;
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

    /// Source and ingress callers share the same immutable routing and admission.
    pub(super) fn query_resource(
        &self,
        route: Route,
        input: Vec<u8>,
        timeout: Duration,
        source_proven: bool,
    ) -> HandlerFuture<RpcData> {
        let prepared = (|| -> anyhow::Result<u64> {
            self.check_open()?;
            self.handle
                .domain
                .mono_ms()?
                .checked_add(u64::try_from(timeout.as_millis())?)
                .ok_or_else(|| RuntimeError::DeadlineExceeded.into())
        })();
        let owner = self.internal_observer();
        Box::pin(async move {
            let (reply, _) = owner
                .query_resource_after(route, input, prepared?, source_proven, None)
                .await?;
            Ok(reply)
        })
    }

    /// Every public caller (`!source_proven`) already holds one admitted control
    /// metadata reservation for this whole request, so a cold history discovery
    /// runs under it. Source-proven callers are bounded by their source and
    /// reserve the discovery's own credit.
    pub(super) fn query_resource_after(
        &self,
        route: Route,
        input: Vec<u8>,
        deadline: u64,
        source_proven: bool,
        after: Option<crate::raft::version::CellVersionToken>,
    ) -> HandlerFuture<(RpcData, crate::raft::version::CellVersionToken)> {
        let credit = if source_proven {
            super::names::DiscoveryCredit::Reserve
        } else {
            super::names::DiscoveryCredit::Admitted
        };
        let prepared = (|| -> anyhow::Result<_> {
            self.check_open()?;
            let class = route
                .cell
                .as_str()
                .split_once(':')
                .ok_or(CommandFailure::UnsupportedCapability)?
                .0;
            let admission = match route.admission {
                super::super::CommandAdmission::Event
                    if route.contract == super::super::native_event_query::contract(class) =>
                {
                    QueryAdmission::Event(route.durability)
                }
                super::super::CommandAdmission::Public
                    if class == crate::deploy::QUEUE_CLASS
                        && route.contract == super::super::native_queue_query::contract() =>
                {
                    QueryAdmission::QueueOperator(route.durability)
                }
                super::super::CommandAdmission::Public
                    if class == crate::deploy::QUEUE_CLASS
                        && route.contract == super::super::native_queue_metrics::contract() =>
                {
                    QueryAdmission::QueueMetrics(route.durability)
                }
                super::super::CommandAdmission::Public
                    if route.contract == super::super::native_operator_query::contract() =>
                {
                    QueryAdmission::Operator(route.durability)
                }
                super::super::CommandAdmission::Public
                    if route.contract.kind == super::super::OperationKind::Query
                        && (class == crate::deploy::SQL_CLASS
                            || class == crate::deploy::KV_CLASS
                            || crate::deploy::is_workflow_class(class)) =>
                {
                    QueryAdmission::Public
                }
                _ => anyhow::bail!(CommandFailure::UnsupportedCapability),
            };
            if source_proven {
                super::super::require_framework_dispatch()?;
            }
            let mut id = [0; 16];
            crate::asyncrt::rng("resource-metadata-read").fill_bytes(&mut id);
            Ok((ProposalId::new(id)?, admission))
        })();
        let owner = self.internal_observer();
        Box::pin(async move {
            let (invocation, admission) = prepared?;
            let trace = |phase: &'static str| {
                tracing::debug!(target: "cellar::raft::resource_read", phase,
                    cell = %route.cell.as_str(), ?invocation, deadline_ms = deadline,
                    at_ms = ?owner.handle.domain.mono_ms().ok());
            };
            let remaining = || -> anyhow::Result<Duration> {
                owner.check_open()?;
                Ok(Duration::from_millis(
                    deadline
                        .checked_sub(owner.handle.domain.mono_ms()?)
                        .filter(|n| *n > 0)
                        .ok_or(RuntimeError::DeadlineExceeded)?,
                ))
            };
            let operation = async {
                let mut backoff_ms = 10;
                trace("started");
                loop {
                    remaining()?;
                    let result = async {
                        trace("locating");
                        let history = match route.history_hint.clone() {
                            Some(history) => history,
                            None => {
                                owner.handle.core.log.performance().increment(
                                    crate::raft::performance::Counter::CellResourceHistoryDiscoveries,
                                    1,
                                );
                                let options = QueryOptions {
                                    timeout: remaining()?,
                                    ..Default::default()
                                };
                                let found = owner
                                    .locate_resource_history(
                                        route.cluster,
                                        route.namespace,
                                        route.cell.clone(),
                                        options,
                                        source_proven,
                                        credit,
                                    )
                                    .await;
                                found?.ok_or(RuntimeError::NotFound)?
                            }
                        };
                        trace("querying");
                        let response = owner
                            .handle
                            .core
                            .host
                            .cell(history)?
                            .query_routed_admitted(
                                CellQueryRequest {
                                    invocation,
                                    contract: route.contract.clone(),
                                    input: input.clone(),
                                    consistency: after.clone().map_or(
                                        CellQueryConsistency::Linearizable,
                                        CellQueryConsistency::LinearizableAfter,
                                    ),
                                },
                                CellRoutingLimits {
                                    timeout: remaining()?,
                                    max_attempts: 4,
                                },
                                CellQueryRouting::Automatic,
                                admission,
                                source_proven,
                            )?
                            .response()
                            .await?;
                        trace("query-returned");
                        remaining()?;
                        anyhow::ensure!(
                            response.result().len() <= route.max_result_bytes,
                            CommandFailure::Overloaded
                        );
                        let result = native_rpc::decode_response(response.result())?;
                        let RpcData::Structured(bytes) = result else {
                            anyhow::bail!(CommandFailure::CorruptState);
                        };
                        let token = response.token().clone();
                        let retained =
                            crate::rpc_reservation::Reservation::shared(Arc::new(response));
                        Ok((RpcData::Structured(retained.retain_bytes(bytes)), token))
                    }
                    .await;
                    match result {
                        Err(error) if super::read_admission::retryable(&error) => {
                            trace("admission-retry");
                            // A cold selected image can temporarily refuse a
                            // reader. Retry only immutable admission, retaining
                            // the original deadline, authority and source proof.
                            remaining()?;
                            let now = owner.handle.domain.mono_ms()?;
                            owner
                                .handle
                                .domain
                                .sleep_until(now.saturating_add(backoff_ms).min(deadline))?
                                .await;
                            backoff_ms = (backoff_ms * 2).min(100);
                        }
                        result => return result,
                    }
                }
            };
            let timer = owner.handle.domain.sleep_until(deadline)?;
            crate::asyncrt::select_biased! { "original resource metadata deadline";
                _ = timer => {
                    trace("expired");
                    Err(anyhow::Error::from(RuntimeError::DeadlineExceeded))
                },
                result = operation => {
                    trace(if result.is_ok() { "completed" } else { "failed" });
                    result
                },
            }
        })
    }
}
