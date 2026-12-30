// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::{
    wire::{self, Action, Request, Response, Value},
    ClientTls, RemoteOptions,
};
use crate::controller::ControllerEndpoint;
use anyhow::{ensure, Result};
use cellule::{
    asyncrt::ExecutionDomain,
    sdk::{containers::*, HandlerFuture},
};
use rustls::pki_types::ServerName;
use sha2::{Digest, Sha256};
use std::{sync::Arc, time::Duration};
use tokio::net::TcpStream;
use tokio::sync::Semaphore;

/// Trusted host endpoint for one exact controller. Construction performs no I/O;
/// identities come from deployment configuration, never an unauthenticated
/// handshake. Each RPC authenticates afresh and makes one attempt only.
pub struct RemoteController {
    domain: Arc<ExecutionDomain>,
    options: RemoteOptions,
    identity: BackendIdentity,
    limits: ExecutionControllerLimits,
    connector: tokio_rustls::TlsConnector,
    name: ServerName<'static>,
    pin: [u8; 32],
    capacity: Semaphore,
    observations: Semaphore,
    outbound: Option<bool>,
}

impl RemoteController {
    pub fn new(
        domain: Arc<ExecutionDomain>,
        options: RemoteOptions,
        identity: BackendIdentity,
        limits: ExecutionControllerLimits,
        tls: ClientTls,
    ) -> Result<Arc<Self>> {
        options.validate()?;
        ensure!(
            options.address.port() != 0 && limits.max_inflight >= 2,
            "invalid controller endpoint"
        );
        let (connector, name, pin) = tls.build()?;
        Ok(Arc::new(Self {
            domain,
            options,
            identity,
            limits,
            connector,
            name,
            pin,
            capacity: Semaphore::new(options.max_connections),
            observations: Semaphore::new(options.max_connections - 1),
            outbound: None,
        }))
    }

    /// Configure the host side with the same immutable Docker policy as the
    /// remote provider. The supplied controller identity and TLS pin still
    /// fence every call at the server.
    pub fn new_with_docker_outbound(
        domain: Arc<ExecutionDomain>,
        options: RemoteOptions,
        identity: BackendIdentity,
        limits: ExecutionControllerLimits,
        tls: ClientTls,
        docker: &crate::controller::docker::DockerOptions,
    ) -> Result<Arc<Self>> {
        let backend = docker.identity()?;
        ensure!(
            backend.binding == identity.binding && backend.provider == identity.provider,
            "Docker outbound policy belongs to a different provider"
        );
        let outbound = docker
            .outbound
            .as_ref()
            .ok_or(ExecutionControllerFailure::ConflictingRequest)?;
        let mut endpoint = Self::new(domain, options, identity, limits, tls)?;
        Arc::get_mut(&mut endpoint)
            .expect("new controller endpoint is exclusive")
            .outbound = Some(outbound.https);
        Ok(endpoint)
    }

    async fn call(&self, claim: ExecutionClaim, action: Action) -> Result<Value> {
        ensure!(
            !self.domain.is_closed(),
            ExecutionControllerFailure::Unavailable
        );
        let _observation = if action.reserves_control() {
            Some(
                self.observations
                    .try_acquire()
                    .map_err(|_| ExecutionControllerFailure::Busy)?,
            )
        } else {
            None
        };
        let _connection = self
            .capacity
            .try_acquire()
            .map_err(|_| ExecutionControllerFailure::Busy)?;
        let result = self
            .domain
            .run(async {
                cellule::asyncrt::timeout(Duration::from_millis(self.options.timeout_ms), async {
                    let stream = TcpStream::connect(self.options.address).await?;
                    let mut stream = self.connector.connect(self.name.clone(), stream).await?;
                    let leaf = stream
                        .get_ref()
                        .1
                        .peer_certificates()
                        .and_then(|chain| chain.first())
                        .ok_or(ExecutionControllerFailure::Unavailable)?;
                    let digest: [u8; 32] = Sha256::digest(leaf.as_ref()).into();
                    ensure!(digest == self.pin, "controller certificate pin differs");
                    wire::write(
                        &mut stream,
                        &Request {
                            format: 1,
                            identity: self.identity.clone(),
                            limits: self.limits,
                            claim,
                            action,
                        },
                        self.options.max_frame_bytes,
                    )
                    .await?;
                    let response: Response =
                        wire::read(&mut stream, self.options.max_frame_bytes).await?;
                    ensure!(
                        response.format == 1,
                        "unsupported controller response format"
                    );
                    response.result.map_err(|error| error.into_error().into())
                })
                .await
            })
            .await;
        // All transport failures, including post-submission disconnects and
        // decode failures, retain uncertainty. No automatic retry or no-effect
        // classification is inferred from a lost response.
        match result {
            Ok(Ok(result)) => result.map_err(|error: anyhow::Error| match error
                .downcast_ref::<ExecutionControllerFailure>(
            ) {
                Some(failure) => (*failure).into(),
                None => ExecutionControllerFailure::UnknownOperation.into(),
            }),
            _ => Err(ExecutionControllerFailure::UnknownOperation.into()),
        }
    }
}

impl ExecutionFenceAuthority for RemoteController {
    fn identity(&self) -> BackendIdentity {
        self.identity.clone()
    }

    fn operation_timeout_ms(&self) -> Option<u64> {
        Some(self.limits.operation_timeout_ms)
    }

    fn activate(self: Arc<Self>, claim: ExecutionClaim) -> HandlerFuture<()> {
        Box::pin(async move {
            ensure!(
                matches!(self.call(claim, Action::Activate).await?, Value::Activated),
                ExecutionControllerFailure::UnknownOperation
            );
            Ok(())
        })
    }
}

impl ControllerEndpoint for RemoteController {
    fn supports_outbound(&self, protocol: ContainerOutboundProtocol) -> bool {
        self.outbound
            .is_some_and(|https| protocol == ContainerOutboundProtocol::Http || https)
    }

    fn limits(&self) -> ExecutionControllerLimits {
        self.limits
    }

    fn execute(
        self: Arc<Self>,
        claim: ExecutionClaim,
        operation: ExecutionOperation,
        payload: Vec<u8>,
    ) -> HandlerFuture<ExecutionOutcome> {
        Box::pin(async move {
            match self
                .call(claim, Action::Execute { operation, payload })
                .await?
            {
                Value::Outcome(value) => Ok(value),
                _ => Err(ExecutionControllerFailure::UnknownOperation.into()),
            }
        })
    }

    fn reconcile(
        self: Arc<Self>,
        claim: ExecutionClaim,
        original: ExecutionPendingOperation,
    ) -> HandlerFuture<ExecutionOutcome> {
        Box::pin(async move {
            match self
                .call(
                    claim,
                    Action::Reconcile {
                        original: Box::new(original),
                    },
                )
                .await?
            {
                Value::Outcome(value) => Ok(value),
                _ => Err(ExecutionControllerFailure::UnknownOperation.into()),
            }
        })
    }

    fn pending(
        self: Arc<Self>,
        claim: ExecutionClaim,
    ) -> HandlerFuture<Vec<ExecutionPendingOperation>> {
        Box::pin(async move {
            match self.call(claim, Action::Pending).await? {
                Value::Pending(value) => Ok(value),
                _ => Err(ExecutionControllerFailure::UnknownOperation.into()),
            }
        })
    }

    fn lifecycle(
        self: Arc<Self>,
        claim: ExecutionClaim,
        kind: ExecutionOperationKind,
    ) -> HandlerFuture<Option<ExecutionPendingOperation>> {
        Box::pin(async move {
            match self.call(claim, Action::Lifecycle { kind }).await? {
                Value::Lifecycle(value) => Ok(value),
                _ => Err(ExecutionControllerFailure::UnknownOperation.into()),
            }
        })
    }

    fn seal_unsubmitted(
        self: Arc<Self>,
        claim: ExecutionClaim,
        operation: ExecutionOperation,
    ) -> HandlerFuture<ExecutionPendingOperation> {
        Box::pin(async move {
            match self
                .call(claim, Action::SealUnsubmitted { operation })
                .await?
            {
                Value::Sealed(value) => Ok(value),
                _ => Err(ExecutionControllerFailure::UnknownOperation.into()),
            }
        })
    }

    fn session(
        self: Arc<Self>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        Box::pin(async move {
            match self
                .call(claim, Action::Session { opening, payload })
                .await?
            {
                Value::Session(value) => Ok(value),
                _ => Err(ExecutionControllerFailure::UnknownOperation.into()),
            }
        })
    }

    fn leased_session(
        self: Arc<Self>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        token: [u8; 32],
        payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        Box::pin(async move {
            match self
                .call(
                    claim,
                    Action::LeasedSession {
                        opening,
                        token,
                        payload,
                    },
                )
                .await?
            {
                Value::Session(value) => Ok(value),
                _ => Err(ExecutionControllerFailure::UnknownOperation.into()),
            }
        })
    }

    fn configured_session(
        self: Arc<Self>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        Box::pin(async move {
            match self
                .call(claim, Action::ConfiguredSession { opening, payload })
                .await?
            {
                Value::Session(value) => Ok(value),
                _ => Err(ExecutionControllerFailure::UnknownOperation.into()),
            }
        })
    }
}
