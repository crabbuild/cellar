// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Weak node ownership behind ordinary binding dispatch.

use super::super::require_framework_dispatch;
use super::*;
use crate::application::{
    cell_bindings::{Host, Route},
    HandlerFuture,
};
use crate::engine_api::RpcData;
use crate::raft::completion::RuntimeError;
use crate::raft::execution::binding_seal;
use cellule_logic::{
    cell_group::CellId,
    consensus::{ClusterId, IncarnationId, NamespaceId, ProposalId},
};
use rand::RngCore;

pub(super) struct BindingHost(pub std::sync::Weak<Handle>);

impl BindingHost {
    fn owner(&self) -> anyhow::Result<RaftCells> {
        let handle = self.0.upgrade().ok_or(RuntimeError::Closed)?;
        let owner = RaftCells::from_internal_handle(handle);
        owner.check_open()?;
        Ok(owner)
    }
}

impl Host for BindingHost {
    fn container_outbound(
        &self,
        history: CellHistory,
        fence: crate::raft::cell_groups::CellActivationFence,
        call: super::super::native_container_outbound::Call,
        timeout: Duration,
    ) -> HandlerFuture<crate::engine_api::HttpResponse> {
        let owner = self.owner();
        Box::pin(async move {
            let owner = owner?;
            let cell = owner.handle.core.host.cell(history)?;
            let response = cell.container_outbound(fence, call, timeout).await?;
            super::super::native_fetch::decode_response(response.result())
        })
    }

    fn sandbox_configuration(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
    ) -> anyhow::Result<String> {
        Ok(self
            .owner()?
            .handle
            .core
            .host
            .sandbox_configuration(source, configuration, scope)?)
    }

    fn event_route(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
        method: &str,
        authority: &crate::application::consensus::native_event_rpc::Authority,
    ) -> anyhow::Result<Route> {
        let owner = self.owner()?;
        Ok(owner.handle.core.host.event_binding_route(
            source,
            configuration,
            scope,
            method,
            authority,
            &owner.handle.core.log,
        )?)
    }

    fn prepare_kv_payload(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
        digest: [u8; 32],
        length: u64,
    ) -> anyhow::Result<
        Option<(
            CellHistory,
            crate::raft::cell_groups::CellGroupPayloadReference,
        )>,
    > {
        let owner = self.owner()?;
        Ok(owner.handle.core.host.prepare_binding_kv_payload(
            source,
            configuration,
            scope,
            digest,
            length,
            &owner.handle.core.log,
        )?)
    }

    fn kv_binding_payload_store(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        target: &CellHistory,
    ) -> anyhow::Result<crate::raft::cell_groups::CellGroupPayloadStore> {
        let owner = self.owner()?;
        Ok(owner.handle.core.host.kv_binding_payload_store(
            source,
            configuration,
            target,
            &owner.handle.core.log,
        )?)
    }

    fn kv_payload_store(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
    ) -> anyhow::Result<crate::raft::cell_groups::CellGroupPayloadStore> {
        Ok(self
            .owner()?
            .handle
            .core
            .host
            .kv_payload_store(source, configuration)?)
    }

    fn admit(
        &self,
        group: GroupHistory,
        bytes: usize,
    ) -> anyhow::Result<crate::application::cell_bindings::BufferLease> {
        Ok(self
            .owner()?
            .handle
            .core
            .controller
            .retain_binding_bytes(group, bytes)?)
    }

    fn route(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
        method: &str,
    ) -> anyhow::Result<Route> {
        let owner = self.owner()?;
        let route = owner.handle.core.host.binding_route(
            source,
            configuration,
            scope,
            method,
            &owner.handle.core.log,
        )?;
        if route.history_hint.is_some() {
            owner.handle.core.log.performance().increment(
                crate::raft::performance::Counter::CellBindingAppliedHistoryHints,
                1,
            );
        }
        Ok(route)
    }

    fn queue_redrive_route(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
    ) -> anyhow::Result<Route> {
        let owner = self.owner()?;
        owner
            .handle
            .core
            .host
            .queue_redrive_route(source, configuration, scope, &owner.handle.core.log)
            .map_err(|error| match error.refusal() {
                Some(super::super::CommandFailure::UnsupportedCapability) => {
                    super::super::CommandFailure::UnsupportedCapability.into()
                }
                _ => error.into(),
            })
    }

    fn read_route(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
        method: &str,
    ) -> anyhow::Result<Route> {
        let owner = self.owner()?;
        if super::super::native_queue_metrics::is_method(scope, method) {
            return Ok(owner.handle.core.host.queue_metrics_route(
                Some(source),
                Some(configuration),
                scope,
                &owner.handle.core.log,
            )?);
        }
        Ok(owner.handle.core.host.resource_read_route(
            Some(source),
            Some(configuration),
            scope,
            method,
            &owner.handle.core.log,
        )?)
    }

    fn kv_read_route(
        &self,
        source: &CellHistory,
        configuration: [u8; 32],
        scope: &str,
        method: &str,
    ) -> anyhow::Result<Option<Route>> {
        let route = self.route(source, configuration, scope, method)?;
        Ok(self
            .owner()?
            .handle
            .core
            .host
            .kv_inline_read_route(&route, method)?)
    }

    fn query(&self, route: Route, input: Vec<u8>, timeout: Duration) -> HandlerFuture<RpcData> {
        let prepared = require_framework_dispatch()
            .and_then(|()| self.owner())
            .and_then(|owner| {
                if route.contract == super::super::native_queue_metrics::contract() {
                    Ok(owner.query_queue_metrics(route, input, timeout))
                } else if route.admission == super::super::CommandAdmission::Event {
                    let deadline = owner
                        .handle
                        .domain
                        .mono_ms()?
                        .checked_add(u64::try_from(timeout.as_millis())?)
                        .ok_or(RuntimeError::DeadlineExceeded)?;
                    Ok(owner.query_event_resource(route, input, deadline, true))
                } else {
                    Ok(owner.query_resource(route, input, timeout, true))
                }
            });
        Box::pin(async move { prepared?.await })
    }

    fn resolve(&self, route: Route, timeout: Duration) -> HandlerFuture<Option<CellHistory>> {
        let prepared = require_framework_dispatch()
            .and_then(|()| self.owner())
            .map(|owner| {
                owner.resolve_cell_history_direct(
                    route.cluster,
                    route.namespace,
                    route.cell,
                    QueryOptions {
                        timeout,
                        ..QueryOptions::default()
                    },
                )
            });
        Box::pin(async move { prepared?.await.map_err(anyhow::Error::from) })
    }

    fn enroll(
        &self,
        history: CellHistory,
        creation: super::super::ProposalId,
        durability: Durability,
        timeout: Duration,
    ) -> HandlerFuture<()> {
        let prepared = require_framework_dispatch()
            .and_then(|()| self.owner())
            .and_then(|owner| {
                Ok(owner.cell(history)?.enroll_direct(
                    CellEnrollmentRequest {
                        creation,
                        durability,
                    },
                    timeout,
                ))
            });
        Box::pin(async move {
            prepared?.await.map_err(anyhow::Error::from)?;
            Ok(())
        })
    }

    fn prove_binding_source(
        &self,
        source: binding_seal::PrepareSource,
        timeout: Duration,
    ) -> HandlerFuture<bool> {
        let owner = self.owner();
        Box::pin(async move {
            let owner = owner?;
            let history = source.history()?;
            let minimum = crate::storage::raft_binding_recovery::durability(source.minimum)?;
            let cell = owner.handle.core.host.cell(history.clone())?;
            cell.verify_binding_recovery_schema(source.schema)?;
            let mut invocation = [0; 16];
            crate::asyncrt::rng("binding-prepare-read").fill_bytes(&mut invocation);
            let response = cell
                .query_routed_admitted(
                    CellQueryRequest {
                        invocation: ProposalId::new(invocation)?,
                        contract: binding_seal::prepare_query_contract(),
                        input: serde_json::to_vec(&source.request)?,
                        consistency: CellQueryConsistency::Linearizable,
                    },
                    CellRoutingLimits {
                        timeout,
                        max_attempts: 4,
                    },
                    CellQueryRouting::Automatic,
                    super::super::QueryAdmission::BindingPrepare(minimum),
                    false,
                )?
                .response()
                .await?;
            anyhow::ensure!(
                response.observation().version.history == history,
                super::super::CommandFailure::WrongIncarnation
            );
            match response.result() {
                [1] => Ok(true),
                [0] => Ok(false),
                _ => anyhow::bail!(super::super::CommandFailure::CorruptState),
            }
        })
    }

    fn binding_target(
        &self,
        history: CellHistory,
        schema: [u8; 32],
        operation: binding_seal::TargetOperation,
        timeout: Duration,
    ) -> HandlerFuture<binding_seal::TargetReceipt> {
        let owner = self.owner();
        Box::pin(async move {
            let owner = owner?;
            owner
                .handle
                .core
                .host
                .cell(history)?
                .binding_target(&owner.handle.core.transport, schema, operation, timeout)
                .await
                .map_err(anyhow::Error::from)
        })
    }

    fn retire(
        &self,
        pending: crate::storage::raft_binding_recovery::Pending,
        timeout: Duration,
    ) -> HandlerFuture<bool> {
        let owner = self.owner();
        let host = Self(self.0.clone());
        Box::pin(async move {
            let owner = owner?;
            anyhow::ensure!(
                pending.recovery.is_none(),
                super::super::CommandFailure::UnsupportedCapability
            );
            let body = &pending.body;
            let history = CellHistory {
                cluster: ClusterId::new(body.cluster)?,
                namespace: NamespaceId::new(body.namespace)?,
                cell: CellId::new(&body.cell)?,
                incarnation: IncarnationId::new(pending.selected.unwrap_or(body.candidate))?,
            };
            let deadline = owner
                .handle
                .core
                .log
                .domain()
                .mono_ms()?
                .checked_add(u64::try_from(timeout.as_millis())?)
                .ok_or(RuntimeError::DeadlineExceeded)?;
            let remaining = || -> anyhow::Result<Duration> {
                Ok(Duration::from_millis(
                    deadline
                        .checked_sub(owner.handle.core.log.domain().mono_ms()?)
                        .filter(|n| *n != 0)
                        .ok_or(RuntimeError::DeadlineExceeded)?,
                ))
            };
            let minimum = crate::storage::raft_binding_recovery::durability(body.durability)?;
            let retirement =
                crate::raft::execution::binding_seal::Request::for_claim(&pending, &history)?;
            let target = owner.handle.core.host.cell(history.clone())?;
            target.verify_binding_recovery_schema(body.schema)?;
            if body.enroll && pending.selected.is_none() {
                // Enrollment is an independently idempotent, durable creation
                // obligation. Recovery uses its original creation and policy,
                // never the original RPC input or a fresh candidate history.
                let enrolled = owner
                    .cell(history.clone())?
                    .enroll_direct(
                        CellEnrollmentRequest {
                            creation: ProposalId::new(body.creation)?,
                            durability: minimum,
                        },
                        remaining()?,
                    )
                    .await;
                if let Err(error) = enrolled {
                    // The joined recovery job already proved its source claim
                    // and runs outside an application command. Name discovery
                    // uses host admission; its direct adapter requires a live
                    // command's framework-dispatch permit.
                    let observed = owner
                        .resolve_cell_history(
                            history.cluster,
                            history.namespace,
                            history.cell.clone(),
                            QueryOptions {
                                timeout: remaining()?,
                                ..QueryOptions::default()
                            },
                        )
                        .await?;
                    if observed.as_ref().is_some_and(|current| current != &history)
                        && body.child_sequence == 1
                    {
                        return Ok(true);
                    }
                    return Err(error.into());
                }
            }
            host.binding_target(
                history,
                body.schema,
                binding_seal::TargetOperation::Retire(retirement),
                remaining()?,
            )
            .await?;
            Ok(false)
        })
    }

    fn command(
        &self,
        history: CellHistory,
        contract: OperationContract,
        input: Vec<u8>,
        options: CommandOptions,
        admission: super::super::CommandAdmission,
        arm: binding_seal::PrepareSource,
    ) -> HandlerFuture<CommandReceipt> {
        let prepared = require_framework_dispatch()
            .and_then(|()| self.owner())
            .and_then(|owner| {
                use super::super::CommandAdmission;
                let admission = match admission {
                    CommandAdmission::Public => CommandAdmission::Binding,
                    CommandAdmission::Event => CommandAdmission::BindingEvent,
                    _ => anyhow::bail!(super::super::CommandFailure::UnsupportedCapability),
                };
                Ok(owner.cell(history)?.command_retaining_admitted(
                    &contract,
                    input,
                    options,
                    None,
                    admission,
                    Some(arm),
                ))
            });
        Box::pin(async move { prepared?.await.map_err(anyhow::Error::from) })
    }
}
