// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Ordinary native SDK values over the existing fenced controller protocol.
use super::ControllerProvider;
use crate::{
    files, native, results, values, Limits, Operation, Reconciliation, ReconciliationState,
};
use anyhow::{ensure, Context as _, Result};
use base64::{engine::general_purpose::STANDARD, Engine as _};
use cellar::sdk::{containers::*, Context, HandlerFuture};
use serde_json::{json, Value};
use std::sync::Arc;

/// Host registration for Context.container on a shared-group class.
/// The Docker profile supplies invocation-scoped exec custody and leased
/// port WebSockets. See `docs/design/multi-raft/cell-groups/container-sessions.md`.
pub struct NativeContainerAdapter {
    provider: Arc<ControllerProvider>,
    limits: Limits,
}

impl NativeContainerAdapter {
    pub fn new(provider: Arc<ControllerProvider>, limits: Limits) -> Result<Self> {
        let controller = provider.controller.limits();
        ensure!(
            limits.max_body_bytes > 0
                && limits.max_body_bytes <= controller.max_payload_bytes
                && limits.max_body_bytes <= controller.max_result_bytes,
            "native container bounds exceed the controller contract"
        );
        Ok(Self { provider, limits })
    }

    /// Opening is one Execute mutation under lifecycle admission, proven with
    /// the invocation's writes. The returned session holds no lifecycle.
    fn prepare_session<'a>(
        &'a self,
        context: &'a Context,
        operation: Operation,
        input: Value,
        lifecycle: Option<&'a BindingLifecycleGuard>,
    ) -> Result<PreparedContainerCall<'a>> {
        let lifecycle = lifecycle.context("container exec requires lifecycle admission")?;
        let invocation_relay = input["custody"] == "invocation";
        if invocation_relay {
            super::leased_relay::RelayLimits::new(
                self.provider.controller.as_ref(),
                self.limits.max_body_bytes,
            )?;
        }
        values::check_depth(&input)?;
        native::validate(operation.name(), &input, &self.limits)?;
        ensure!(
            serde_json::to_vec(&super::Request::new(operation, input.clone()))?.len()
                <= self.provider.controller.limits().max_payload_bytes,
            "native container request exceeds the controller payload bound"
        );
        self.provider
            .prepare_session(context, operation, &input, lifecycle)?;
        Ok(Box::new(move || {
            Box::pin(async move {
                let (reply, grant, opening) = self
                    .provider
                    .open_session(context, operation, input, lifecycle)
                    .await?;
                if operation == Operation::ConnectWebSocket {
                    if let Some(failure) = port_failure(&reply.value) {
                        return Err(failure);
                    }
                    results::validate(operation, &reply.value, self.limits.max_body_bytes)?;
                    if reply.value["upgraded"] == false {
                        return decode(Operation::Fetch, reply.value["response"].clone());
                    }
                    let headers = serde_json::from_value(reply.value["headers"].clone())?;
                    let protocol = values::field(&reply.value, "protocol")?.to_owned();
                    if invocation_relay {
                        let stream = super::port_stream::PortStream::new(
                            self.provider.controller.clone(),
                            grant.claim().clone(),
                            opening.id,
                            &reply.value,
                            self.limits.max_body_bytes,
                        )?;
                        return Ok(ContainerReply::PolledPortUpgrade {
                            protocol,
                            headers,
                            stream: Box::new(stream),
                        });
                    }
                    let relay = super::leased_relay::Relay::new(
                        self.provider.controller.clone(),
                        grant.claim().clone(),
                        opening.id,
                        &reply.value,
                        self.limits.max_body_bytes,
                    )?;
                    return Ok(ContainerReply::PortUpgrade {
                        protocol,
                        headers,
                        relay: Box::new(relay),
                    });
                }
                let session = super::session::ControllerSession::new(
                    self.provider.controller.clone(),
                    grant,
                    opening,
                    &reply.value,
                    self.limits.max_body_bytes,
                )?;
                Ok(ContainerReply::Session(Arc::new(session)))
            })
        }))
    }

    fn prepare_operation<'a>(
        &'a self,
        context: &'a Context,
        operation: Operation,
        input: Value,
        lifecycle: Option<&'a BindingLifecycleGuard>,
    ) -> Result<crate::PreparedProviderCall<'a>> {
        if operation != Operation::Start {
            return self
                .provider
                .prepare_call(context, operation, input, lifecycle);
        }
        let journal = BindingJournal::open(context, &self.provider.identity.binding)?;
        let previous = journal.load(context)?;
        let replacing = previous.as_ref().is_some_and(|previous| {
            previous.record.intent == BindingIntent::Running
                && previous.record.observation == BindingObservation::Confirmed
                && previous.record.resource_id.is_some()
        });
        if !replacing {
            // Pending Create/Delete keeps its original identity and recovery
            // contract. Only a confirmed resource selects native replacement.
            return self
                .provider
                .prepare_call(context, operation, input, lifecycle);
        }
        ensure!(
            lifecycle.is_some(),
            "native replacement requires lifecycle admission"
        );
        journal.check_retention(context)?;
        ensure!(
            previous
                .as_ref()
                .is_some_and(|previous| previous.record.generation < i64::MAX as u64),
            "binding generation exhausted"
        );
        let authority = context.container_provider_authority()?;
        let delete =
            self.provider
                .prepare_call(context, Operation::Destroy, json!({}), lifecycle)?;
        Ok(Box::new(move || {
            Box::pin(async move {
                // The framework proves the old generation's delete intent
                // before constructing this work. Unknown deletion returns here;
                // it never reserves or submits a new generation.
                delete().await?;
                // Like explicit Destroy.await followed by Start.await in one
                // callback, stage known retirement and the next intent in the
                // same private transaction. An uncertain Delete never gets here.
                let create =
                    self.provider
                        .prepare_call(context, Operation::Start, input, lifecycle)?;
                // Prove the resulting generation/intent/claim at the original
                // Quorum/S3 minimum before constructing any new provider work.
                // Recovery seals an unsubmitted Create with its original ID;
                // it never replays this multi-phase callback or renews expiry.
                authority.before_effect(context).await?;
                create().await
            })
        }))
    }
}

fn encode(request: ContainerRequest) -> Result<(Operation, Value)> {
    Ok(match request {
        ContainerRequest::Observe => (Operation::Reconcile, json!({})),
        ContainerRequest::Start(options) => (
            Operation::Start,
            json!({"options":{
                "entrypoint":options.entrypoint,"env":options.env,"enable_internet":options.enable_internet,"labels":options.labels
            }}),
        ),
        ContainerRequest::Destroy => (Operation::Destroy, json!({})),
        ContainerRequest::Monitor => (Operation::Monitor, json!({})),
        ContainerRequest::Signal(signal) => (Operation::Signal, json!({"signal":signal})),
        ContainerRequest::SetInactivityTimeout(timeout) => (
            Operation::SetInactivityTimeout,
            json!({"timeout_ms":u64::try_from(timeout.as_millis())?}),
        ),
        ContainerRequest::ExecOutput { options, max_bytes } => (
            Operation::ExecOutput,
            json!({"options":{"cmd":options.cmd,"env":options.env,"cwd":options.cwd,"user":options.user,
                "combined":options.combined,"pty":options.pty.map(|size|json!({"cols":size.cols(),"rows":size.rows()}))},"max_bytes":max_bytes}),
        ),
        ContainerRequest::ReadFile { path, max_bytes } => (
            Operation::ReadFile,
            json!({"path":path.as_str(),"max_bytes":max_bytes}),
        ),
        ContainerRequest::WriteFile { path, data, mode } => (
            Operation::WriteFile,
            json!({"path":path.as_str(),"data":STANDARD.encode(data),"mode":mode}),
        ),
        ContainerRequest::StatFile(path) => (Operation::StatFile, json!({"path":path.as_str()})),
        ContainerRequest::ListFiles {
            path,
            max_bytes,
            max_entries,
        } => (
            Operation::ListFiles,
            json!({"path":path.as_str(),"max_bytes":max_bytes,"max_entries":max_entries}),
        ),
        ContainerRequest::Exec(options) => (
            Operation::Exec,
            json!({"options":{"cmd":options.cmd,"env":options.env,"cwd":options.cwd,"user":options.user,
                "combined":options.combined,"pty":options.pty.map(|size|json!({"cols":size.cols(),"rows":size.rows()}))}}),
        ),
        ContainerRequest::WaitPort { port, timeout } => (
            Operation::WaitPort,
            json!({"port":port,"timeout_ms":u64::try_from(timeout.as_millis())?}),
        ),
        ContainerRequest::FetchPort {
            port,
            method,
            target,
            headers,
            body,
        } => (
            Operation::Fetch,
            json!({"port":port,"request":{"url":target,"method":method,"headers":headers,"body":STANDARD.encode(body)}}),
        ),
        ContainerRequest::UpgradePort { port, url, headers } => (
            Operation::ConnectWebSocket,
            json!({"port": port, "url": url, "headers": headers, "custody": "leased"}),
        ),
        ContainerRequest::ConnectPortWebSocket { port, url, headers } => (
            Operation::ConnectWebSocket,
            json!({"port":port,"url":url,"headers":headers,"custody":"invocation"}),
        ),
    })
}

/// A port call that ended without its result, recorded as its receipt. An
/// image without the relay refuses before any effect; a failed exchange may
/// have reached the application.
fn port_failure(value: &Value) -> Option<anyhow::Error> {
    let reason = value.get("failure")?.as_str().unwrap_or_default();
    Some(match reason {
        "relay" => cellar::sdk::consensus::CommandFailure::UnsupportedCapability.into(),
        "connect" => anyhow::anyhow!("container TCP connection could not be established"),
        "oversized" => anyhow::anyhow!("container port response exceeds the body bound"),
        "timeout" => {
            anyhow::anyhow!("container port exchange timed out; the request may have arrived")
        }
        _ => anyhow::anyhow!("container port exchange failed; the request may have arrived"),
    })
}

fn decode(operation: Operation, value: Value) -> Result<ContainerReply> {
    Ok(match operation {
        Operation::Reconcile => {
            let result: Reconciliation = serde_json::from_value(value)?;
            ContainerReply::Running(match result.state {
                ReconciliationState::Running => true,
                ReconciliationState::Stopped
                | ReconciliationState::Deleted
                | ReconciliationState::Unbound => false,
                ReconciliationState::Deleting => {
                    anyhow::bail!("container lifecycle reconciliation remains pending")
                }
            })
        }
        Operation::Start => {
            let encoded = value.as_str().context("invalid container run")?;
            let run = encoded.parse::<u64>()?;
            ensure!(
                run != 0 && run.to_string() == encoded,
                "invalid container run"
            );
            ContainerReply::Started(run)
        }
        Operation::Monitor => {
            ContainerReply::Exited(value.as_i64().context("invalid container exit status")?)
        }
        Operation::Destroy
        | Operation::Signal
        | Operation::SetInactivityTimeout
        | Operation::WriteFile => ContainerReply::Done,
        Operation::ReadFile => ContainerReply::Bytes(
            STANDARD.decode(value.as_str().context("invalid container file bytes")?)?,
        ),
        Operation::StatFile => ContainerReply::Metadata(serde_json::from_value(value)?),
        Operation::ListFiles => ContainerReply::Entries(serde_json::from_value(value)?),
        Operation::WaitPort => ContainerReply::Running(
            value
                .as_bool()
                .context("invalid container port observation")?,
        ),
        Operation::Fetch => ContainerReply::Response {
            status: u16::try_from(
                value["status"]
                    .as_u64()
                    .context("invalid response status")?,
            )?,
            headers: serde_json::from_value(value["headers"].clone())?,
            body: STANDARD.decode(value["body"].as_str().context("missing response body")?)?,
        },
        Operation::ExecOutput => ContainerReply::Execution(ExecOutput {
            exit_code: value["exit_code"]
                .as_i64()
                .context("invalid container execution status")?,
            stdout: STANDARD.decode(
                value["stdout"]
                    .as_str()
                    .context("missing container stdout")?,
            )?,
            stderr: STANDARD.decode(
                value["stderr"]
                    .as_str()
                    .context("missing container stderr")?,
            )?,
        }),
        _ => anyhow::bail!("invalid native container operation"),
    })
}

impl ContainerAdapter for NativeContainerAdapter {
    fn supports_bounded_sandbox(&self) -> bool {
        self.provider.identity.provider == super::docker::PROVIDER
    }

    fn supports_sessions(&self) -> bool {
        self.provider.supports_sessions()
    }

    fn supports_port_websocket(&self) -> bool {
        self.provider.supports_sessions()
    }

    fn supports_port_connections(&self) -> bool {
        self.provider.supports_sessions()
    }

    fn outbound_authority(
        &self,
        protocol: ContainerOutboundProtocol,
    ) -> Option<Arc<dyn ExecutionFenceAuthority>> {
        self.provider
            .controller
            .supports_outbound(protocol)
            .then(|| self.provider.controller.clone() as Arc<dyn ExecutionFenceAuthority>)
    }

    fn prepare_outbound<'a>(
        &'a self,
        context: &'a Context,
        registration: ContainerOutboundRegistration,
        _lifecycle: &'a BindingLifecycleGuard,
    ) -> Result<PreparedContainerCall<'a>> {
        ensure!(
            self.provider
                .controller
                .supports_outbound(registration.protocol()),
            cellar::sdk::consensus::CommandFailure::UnsupportedCapability
        );
        let endpoint = self.provider.controller.clone();
        let ingress = registration.ingress();
        let max_body = self.limits.max_body_bytes;
        let payload = serde_json::to_vec(&super::outbound::Configuration {
            format: 1,
            id: registration.id(),
            target: registration.target().to_owned(),
        })?;
        ensure!(
            payload.len() <= endpoint.limits().max_payload_bytes,
            ExecutionControllerFailure::Capacity
        );
        let prepared = registration.configure(
            context,
            payload,
            move |claim, operation, payload| async move {
                let opening = operation.id;
                endpoint.clone().activate(claim.clone()).await?;
                let outcome =
                    ControllerProvider::submit(endpoint.clone(), claim.clone(), operation, payload)
                        .await?;
                match outcome {
                    ExecutionOutcome::Completed(bytes) if bytes.is_empty() => {
                        Ok((endpoint, claim, opening))
                    }
                    ExecutionOutcome::Completed(_) => {
                        Err(ExecutionControllerFailure::UnknownOperation.into())
                    }
                    ExecutionOutcome::Refused | ExecutionOutcome::ExpiredBeforeSubmission => {
                        Err(super::OperationRefused.into())
                    }
                }
            },
        )?;
        Ok(Box::new(move || {
            Box::pin(async move {
                let (endpoint, claim, opening) = prepared.await?;
                // The node domain joins this task on shutdown. Provider-side
                // revocation wakes the poll and prevents another HTTP dispatch.
                cellar::asyncrt::try_spawn(async move {
                    let _ =
                        super::outbound::bridge(endpoint, claim, opening, ingress, max_body).await;
                })?
                .detach();
                Ok(ContainerReply::Done)
            })
        }))
    }

    fn connect_port(
        &self,
        context: &Context,
        port: u16,
        lifecycle: BindingLifecycleGuard,
        attach: AttachContainerPort,
    ) -> Result<HandlerFuture<()>> {
        ensure!(
            self.supports_port_connections(),
            cellar::sdk::consensus::CommandFailure::UnsupportedCapability
        );
        let controller = self.provider.controller.clone();
        let max_bytes = self.limits.max_body_bytes;
        super::leased_relay::RelayLimits::new(controller.as_ref(), max_bytes)?;
        let operation = Operation::Connect;
        let request = super::Request::new(operation, json!({"port":port, "custody":"invocation"}));
        let payload = serde_json::to_vec(&request)?;
        ensure!(
            payload.len() <= controller.limits().max_payload_bytes,
            "native container request exceeds the controller payload bound"
        );
        let journal = BindingJournal::open(context, &self.identity().binding)?;
        journal.check_retention(context)?;
        ControllerProvider::confirmed(journal.load(context)?)?;
        journal.dispatch_prepared_execution(
            context,
            lifecycle,
            controller.clone(),
            payload,
            move |claim, operation_request, payload| async move {
                let opening = operation_request.id;
                let outcome = ControllerProvider::submit(
                    controller.clone(),
                    claim.clone(),
                    operation_request,
                    payload,
                )
                .await?;
                let reply = ControllerProvider::reply(outcome, &claim, operation)?;
                if let Some(failure) = port_failure(&reply.value) {
                    return Err(failure);
                }
                let stream = super::port_stream::PortStream::new(
                    controller,
                    claim,
                    opening,
                    &reply.value,
                    max_bytes,
                )?;
                attach(Box::new(stream)).await
            },
        )
    }

    fn identity(&self) -> BackendIdentity {
        self.provider.identity()
    }

    fn max_body_bytes(&self) -> usize {
        self.limits.max_body_bytes
    }

    fn prepare<'a>(
        &'a self,
        context: &'a Context,
        request: ContainerRequest,
        lifecycle: Option<&'a BindingLifecycleGuard>,
    ) -> Result<PreparedContainerCall<'a>> {
        if let ContainerRequest::WriteFile { data, .. } = &request {
            ensure!(
                data.len() <= self.limits.max_body_bytes,
                "file data exceeds host limit"
            );
        }
        let (operation, input) = encode(request)?;
        if matches!(operation, Operation::Exec | Operation::ConnectWebSocket) {
            return self.prepare_session(context, operation, input, lifecycle);
        }
        ensure!(
            if super::protocol::session(operation) {
                self.provider.supports_sessions()
            } else {
                crate::Provider::operations(self.provider.as_ref()).contains(&operation)
            },
            cellar::sdk::consensus::CommandFailure::UnsupportedCapability
        );
        values::check_depth(&input)?;
        native::validate(operation.name(), &input, &self.limits)?;
        ensure!(
            serde_json::to_vec(&super::Request::new(operation, input.clone()))?.len()
                <= self.provider.controller.limits().max_payload_bytes,
            "native container request exceeds the controller payload bound"
        );
        let result_limit = match operation {
            Operation::ReadFile | Operation::ListFiles | Operation::ExecOutput => {
                input["max_bytes"]
                    .as_u64()
                    .context("file result limit missing")? as usize
            }
            _ => self.limits.max_body_bytes,
        };
        let entry_limit = if operation == Operation::ListFiles {
            Some(
                input["max_entries"]
                    .as_u64()
                    .context("file entry limit missing")? as usize,
            )
        } else {
            None
        };
        let call = self.prepare_operation(context, operation, input, lifecycle)?;
        Ok(Box::new(move || {
            Box::pin(async move {
                let result = call().await?;
                values::check_depth(&result)?;
                if matches!(operation, Operation::Fetch | Operation::WaitPort) {
                    if let Some(failure) = port_failure(&result) {
                        return Err(failure);
                    }
                }
                results::validate(operation, &result, result_limit)?;
                if let Some(entries) = entry_limit {
                    files::validate_listing(&result, result_limit, entries)?;
                }
                decode(operation, result)
            })
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cellar::sdk::RaftClass;
    use std::time::Duration;

    struct Metadata(usize);

    impl ContainerAdapter for Metadata {
        fn identity(&self) -> BackendIdentity {
            BackendIdentity {
                binding: "TOOL".into(),
                provider: "test".into(),
                configuration_digest: "02".repeat(32),
            }
        }

        fn max_body_bytes(&self) -> usize {
            self.0
        }

        fn prepare<'a>(
            &'a self,
            _: &'a Context,
            _: ContainerRequest,
            _: Option<&'a BindingLifecycleGuard>,
        ) -> Result<PreparedContainerCall<'a>> {
            anyhow::bail!("metadata registration must not invoke provider preparation")
        }
    }

    #[test]
    fn native_container_registration_pins_capability_and_body_bounds() -> Result<()> {
        let bare = || RaftClass::new("Counter", 1, [1; 32]);
        let journal = bare()?.provider_binding("TOOL", "test", [2; 32])?;
        let adapter = bare()?.container_adapter(Arc::new(Metadata(4096)))?;
        let larger = bare()?.container_adapter(Arc::new(Metadata(8192)))?;
        ensure!(
            journal.schema_digest() != adapter.schema_digest()
                && adapter.schema_digest() != larger.schema_digest()
        );
        ensure!(adapter.container_adapter(Arc::new(Metadata(4096))).is_err());
        ensure!(bare()?.container_adapter(Arc::new(Metadata(0))).is_err());
        Ok(())
    }

    #[test]
    fn shared_profiles_journal_exec_and_port_calls_and_refuse_other_session_operations() {
        // Session calls need provider-owned custody
        // (docs/design/multi-raft/cell-groups/container-sessions.md). An Exec
        // opening and port calls use the controller, and only the Docker
        // profile admits them for the native adapter. Named provider sessions
        // advertise none of them.
        const BOUNDED: &[Operation] = &[
            Operation::Start,
            Operation::Destroy,
            Operation::Reconcile,
            Operation::Running,
            Operation::Monitor,
            Operation::Signal,
            Operation::SetInactivityTimeout,
            Operation::ExecOutput,
            Operation::ReadFile,
            Operation::WriteFile,
            Operation::StatFile,
            Operation::ListFiles,
        ];
        let sessions = Operation::ALL
            .iter()
            .copied()
            .filter(|operation| !BOUNDED.contains(operation))
            .collect::<Vec<_>>();
        assert!(
            [
                Operation::Exec,
                Operation::WriteStdin,
                Operation::Connect,
                Operation::Fetch,
                Operation::InterceptOutboundHttp,
                Operation::InterceptOutboundHttps,
            ]
            .iter()
            .all(|operation| sessions.contains(operation)),
            "session vocabulary changed"
        );
        for operation in sessions {
            assert!(
                !super::super::OPERATIONS.contains(&operation),
                "{operation:?}"
            );
            assert!(
                !super::super::docker::OPERATIONS.contains(&operation),
                "{operation:?}"
            );
            if super::super::protocol::session(operation) {
                let (kind, input) = match operation {
                    Operation::Exec => (
                        ExecutionOperationKind::Execute,
                        json!({"options":{"cmd":["/bin/cat"],"pty":{"cols":80,"rows":24}}}),
                    ),
                    Operation::WaitPort => (
                        ExecutionOperationKind::Inspect,
                        json!({"port":8080,"timeout_ms":100}),
                    ),
                    Operation::Connect => (
                        ExecutionOperationKind::Execute,
                        json!({"port":8080,"custody":"invocation"}),
                    ),
                    Operation::ConnectWebSocket => (
                        ExecutionOperationKind::Execute,
                        json!({"port":8080,"custody":"leased","url":"http://container/ws","headers":[]}),
                    ),
                    _ => (ExecutionOperationKind::Execute, json!({"port":8080})),
                };
                assert_eq!(
                    super::super::protocol::kind(operation).ok(),
                    Some(kind),
                    "{operation:?}"
                );
                assert!(super::super::docker::validate_parameters(operation, &input).is_ok());
                continue;
            }
            assert!(
                ![
                    Operation::Exec,
                    Operation::WaitPort,
                    Operation::Fetch,
                    Operation::Connect,
                    Operation::ConnectWebSocket,
                ]
                .contains(&operation),
                "{operation:?}"
            );
            // Stream controls and interception remain outside this profile.
            assert!(
                super::super::protocol::kind(operation).is_err(),
                "{operation:?}"
            );
            let refused = super::super::docker::validate_parameters(operation, &json!({}))
                .expect_err("Docker profile admitted a session operation");
            assert_eq!(
                refused.downcast_ref::<cellar::sdk::consensus::CommandFailure>(),
                Some(&cellar::sdk::consensus::CommandFailure::UnsupportedCapability),
                "{operation:?}"
            );
        }
        let ws =
            json!({"port":8080,"custody":"invocation","url":"http://container/ws","headers":[]});
        assert!(
            super::super::docker::validate_parameters(Operation::ConnectWebSocket, &ws).is_ok()
        );
        let wrong_custody = json!({"port":8080,"custody":"leased"});
        assert!(
            super::super::docker::validate_parameters(Operation::Connect, &wrong_custody).is_err()
        );
    }

    #[test]
    fn native_container_timeout_overflow_refuses_without_json_panic() {
        assert!(encode(ContainerRequest::SetInactivityTimeout(Duration::MAX)).is_err());
    }

    #[test]
    fn native_container_pending_reconciliation_cannot_report_stopped() {
        assert!(decode(
            Operation::Reconcile,
            json!({"state":"deleting","generation":"1"})
        )
        .is_err());
    }

    #[test]
    fn native_container_runs_require_canonical_nonzero_identity() {
        for value in ["0", "01", "-1", "18446744073709551616"] {
            assert!(decode(Operation::Start, json!(value)).is_err());
        }
        assert!(matches!(
            decode(Operation::Start, json!("1")),
            Ok(ContainerReply::Started(1))
        ));
    }
}
