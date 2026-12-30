// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Capture namespace admission now; defer all controller dispatch until proof.

use super::*;
use crate::application::{
    consensus::{native_container_outbound, CommandFailure, Durability},
    containers::ExecutionControllerFailure,
};
use anyhow::{ensure, Result as AnyResult};
use rand::RngCore as _;
use std::time::Duration;

impl CellGroupCellHandle {
    pub(crate) async fn container_outbound(
        &self,
        fence: CellActivationFence,
        request: native_container_outbound::Call,
        timeout: Duration,
    ) -> AnyResult<CellCommandResponse> {
        self.host.check_open()?;
        let route = fence.route();
        let contract = self
            .binding
            .class
            .system_contract(native_container_outbound::OPERATION)
            .ok_or(CommandFailure::UnsupportedCapability)?;
        ensure!(
            fence.term_current() && route.schema_digest == self.binding.class.schema_digest(),
            ExecutionControllerFailure::StaleClaim
        );
        let options = self.binding.options(&self.history)?;
        let horizon = options.limits().max_retry_window_ms.min(60_000);
        let timeout = timeout.min(Duration::from_millis(horizon));
        let deadline = CellRoutingLimits {
            timeout,
            max_attempts: 1,
        }
        .deadline_at(self.host.domain.mono_ms()?)
        .ok_or(RuntimeError::DeadlineExceeded)?;
        let retry_until_ms = u64::try_from(crate::asyncrt::wall_ms())?
            .checked_add(horizon)
            .ok_or(CommandFailure::Overloaded)?;
        let mut nonce = [0; 16];
        crate::asyncrt::rng("container-outbound-command").try_fill_bytes(&mut nonce)?;
        let input = request.encode(nonce, self.binding.dispatcher.input_limit())?;
        drop(request);
        let _buffer = self.host.controller.retain_binding_bytes(
            route.history,
            input
                .len()
                .checked_add(8192)
                .ok_or(CommandFailure::Overloaded)?,
        )?;
        let remaining = || -> AnyResult<Duration> {
            ensure!(fence.term_current(), ExecutionControllerFailure::StaleClaim);
            let remaining = deadline
                .checked_sub(self.host.domain.mono_ms()?)
                .filter(|remaining| *remaining != 0)
                .ok_or(RuntimeError::DeadlineExceeded)?;
            Ok(Duration::from_millis(remaining))
        };
        loop {
            remaining()?;
            let id = self
                .host
                .controller
                .container_outbound_next(
                    options.clone(),
                    self.history.clone(),
                    route.clone(),
                    deadline,
                )
                .await?;
            let mut invocation = self
                .binding
                .dispatcher
                .system_command(
                    self.history.clone(),
                    CellCommandRequest {
                        id,
                        contract: contract.clone(),
                        input: input.clone(),
                        durability: Durability::Quorum,
                        retry_until_ms,
                    },
                    CellRoutingLimits {
                        timeout: remaining()?,
                        max_attempts: 1,
                    },
                )
                .await?;
            invocation.bind_remote_route(
                crate::raft::cell_groups::RemoteMutationRoute {
                    group: route.history,
                    schema: route.schema_digest,
                    epoch: route.epoch.get(),
                    birth: route.birth_digest,
                },
                deadline,
            )?;
            let call = self
                .host
                .controller
                .command(invocation, options.clone())
                .map_err(|error| error.error)?;
            match call.response().await {
                Ok(response) => {
                    remaining()?;
                    return Ok(response);
                }
                Err(error)
                    if !error.ambiguous
                        && error.cause.refusal() == Some(&CommandFailure::CommandConflict) =>
                {
                    // A competing intercepted request committed this sequence.
                    // Only a definite conflict permits selecting a new one.
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    pub(crate) fn prepare_sdk_command(
        &self,
        request: CellCommandRequest,
        limits: CellRoutingLimits,
    ) -> Result<
        impl std::future::Future<Output = Result<CellCommandResponse, Arc<CellCommandError>>>
            + Send
            + 'static,
        CellCommandError,
    > {
        let id = request.id;
        let failure = move |cause| CellCommandError {
            command: id,
            ambiguous: false,
            cause: Box::new(cause),
        };
        self.host.check_lifecycle().map_err(failure)?;
        let pending = self.binding.dispatcher.prepare_command(
            self.history.clone(),
            request,
            limits,
            None,
            None,
            crate::application::consensus::CommandAdmission::Public,
        )?;
        let handle = self.clone();
        Ok(async move {
            handle
                .host
                .check_open()
                .map_err(|cause| Arc::new(failure(cause)))?;
            let options = handle
                .binding
                .options(&handle.history)
                .map_err(|cause| Arc::new(failure(cause)))?;
            let call = handle
                .host
                .controller
                .dispatch_prepared_command(pending, options)
                .map_err(Arc::new)?;
            call.response().await
        })
    }

    pub(crate) fn prepare_sdk_query(
        &self,
        request: CellQueryRequest,
        limits: CellRoutingLimits,
        routing: CellQueryRouting,
    ) -> Result<
        impl std::future::Future<Output = Result<CellQueryResponse, Arc<CellDispatchError>>>
            + Send
            + 'static,
        CellDispatchError,
    > {
        self.host.check_lifecycle()?;
        let invocation = self.binding.dispatcher.query_routed(
            self.history.clone(),
            request,
            limits,
            None,
            routing,
        )?;
        let handle = self.clone();
        Ok(async move {
            handle.host.check_open().map_err(Arc::new)?;
            let options = handle.binding.options(&handle.history).map_err(Arc::new)?;
            let call = handle
                .host
                .controller
                .query(invocation, options)
                .map_err(Arc::new)?;
            call.response().await
        })
    }

    pub(crate) fn prepare_sdk_receipt(
        &self,
        request: CellReceiptRequest,
        limits: CellRoutingLimits,
        transport: RaftTransport,
    ) -> Result<
        impl std::future::Future<Output = Result<CellReceiptResponse, Arc<CellDispatchError>>>
            + Send
            + 'static,
        CellDispatchError,
    > {
        self.host.check_lifecycle()?;
        let invocation =
            self.binding
                .dispatcher
                .lookup_receipt(self.history.clone(), request, limits, None)?;
        let handle = self.clone();
        Ok(async move {
            handle.host.check_open().map_err(Arc::new)?;
            let options = handle.binding.options(&handle.history).map_err(Arc::new)?;
            handle
                .host
                .controller
                .lookup_receipt(invocation, options, Some(&transport))
                .await
                .map_err(Arc::new)
        })
    }

    pub(crate) fn prepare_sdk_enrollment(
        &self,
        request: CellEnrollmentRequest,
        limits: CellRoutingLimits,
    ) -> Result<
        impl std::future::Future<Output = Result<CellEnrollmentResponse, Arc<CellEnrollmentError>>>
            + Send
            + 'static,
        CellEnrollmentError,
    > {
        let creation = request.creation;
        let failure = move |cause| CellEnrollmentError {
            creation,
            ambiguous: false,
            cause: Box::new(cause),
        };
        self.host.check_lifecycle().map_err(failure)?;
        let prepared = self.binding.dispatcher.capture_routed_enrollment(
            self.history.clone(),
            request,
            limits,
        )?;
        let handle = self.clone();
        Ok(async move {
            handle
                .host
                .check_open()
                .map_err(|cause| Arc::new(failure(cause)))?;
            let invocation = prepared.await.map_err(Arc::new)?;
            let options = handle
                .binding
                .options(&handle.history)
                .map_err(|cause| Arc::new(failure(cause)))?;
            let call = handle
                .host
                .controller
                .enroll(invocation, options)
                .map_err(|error| Arc::new(error.error))?;
            call.response().await
        })
    }
}
