// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Stage deployment routes in the cell image before provider rule installation.

use super::{
    backend::Handle, done, BindingIntent, BindingJournal, BindingObservation, ExecutionClaim,
    ExecutionGrant, ExecutionOperation, ExecutionOperationKind,
};
use crate::application::{
    cell_bindings::Host,
    consensus::{native_container_outbound, CellHistory, CommandFailure},
    service::Fetcher,
    Context, HandlerFuture, Request,
};
use crate::engine_api::HttpResponse;
use crate::raft::cell_groups::CellActivationFence;
use anyhow::{ensure, Result};
use cellule_egress::HttpTarget;
use rand::RngCore as _;
use std::{net::SocketAddr, sync::Arc, time::Duration};

pub use cellule_egress::Protocol as ContainerOutboundProtocol;

/// The durable route identity and exact execution claim for one rule.
/// The route ID identifies a rule and grants no ingress authority.
pub struct ContainerOutboundRegistration {
    id: [u8; 16],
    target: HttpTarget,
    grant: ExecutionGrant,
    ingress: ContainerOutboundIngress,
}

impl ContainerOutboundRegistration {
    pub fn id(&self) -> [u8; 16] {
        self.id
    }

    pub fn target(&self) -> &str {
        self.target.as_str()
    }

    pub fn protocol(&self) -> ContainerOutboundProtocol {
        self.target.protocol()
    }

    pub fn claim(&self) -> &ExecutionClaim {
        self.grant.claim()
    }

    /// Keep this capability with the rule's authenticated provider transport.
    /// The route ID and serialized provider claim cannot recreate it.
    pub fn ingress(&self) -> ContainerOutboundIngress {
        self.ingress.clone()
    }

    /// Reserve the Configure receipt identity for the provider's encoded rule.
    /// Call once during preparation and keep that operation for reconciliation.
    pub fn operation(self, context: &Context, payload: &[u8]) -> Result<ExecutionOperation> {
        self.grant
            .next_operation(context, ExecutionOperationKind::Configure, payload)
    }

    /// Prepare a receipted provider installation and run it under the proven
    /// source turn. The returned future belongs in the adapter's prepared call.
    pub fn configure<T, F, Fut>(
        self,
        context: &Context,
        payload: Vec<u8>,
        submit: F,
    ) -> Result<HandlerFuture<T>>
    where
        T: Send + 'static,
        F: FnOnce(ExecutionClaim, ExecutionOperation, Vec<u8>) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = Result<T>> + Send + 'static,
    {
        let operation =
            self.grant
                .next_operation(context, ExecutionOperationKind::Configure, &payload)?;
        Ok(self
            .grant
            .dispatch(context, move |claim| submit(claim, operation, payload)))
    }
}

/// Host-issued authority for intercepted HTTP requests on one provider rule.
/// The adapter must authenticate the request as coming from that rule's
/// provider and pass the proxy's kernel-observed original destination.
#[derive(Clone)]
pub struct ContainerOutboundIngress {
    host: Arc<dyn Host>,
    cell: CellHistory,
    fence: CellActivationFence,
    id: [u8; 16],
    binding: String,
    target: HttpTarget,
}

impl ContainerOutboundIngress {
    /// Whether the installing leader term still owns this ingress capability.
    /// Each request also checks the retained binding, rule and deployment.
    pub fn term_current(&self) -> bool {
        self.fence.term_current()
    }

    /// Submit a fresh, buffered request within the original provider deadline.
    /// An ambiguous result may have reached the deployed service.
    pub fn fetch(
        &self,
        destination: SocketAddr,
        request: Request,
        timeout: Duration,
    ) -> HandlerFuture<HttpResponse> {
        let ingress = self.clone();
        Box::pin(async move {
            ensure!(
                !crate::application::consensus::callback_active(),
                CommandFailure::UnsupportedCapability
            );
            ensure!(
                ingress.fence.term_current(),
                super::ExecutionControllerFailure::StaleClaim
            );
            native_container_outbound::check_destination(&ingress.target, destination, &request)?;
            let call = native_container_outbound::Call {
                id: ingress.id,
                binding: ingress.binding,
                destination,
                request,
            };
            ingress
                .host
                .container_outbound(ingress.cell, ingress.fence, call, timeout)
                .await
        })
    }
}

impl Handle {
    pub(super) fn supports_outbound(
        &self,
        context: &Context,
        protocol: ContainerOutboundProtocol,
    ) -> Result<bool> {
        self.check(context)?;
        Ok(self.binding.adapter.outbound_authority(protocol).is_some())
    }

    pub(super) fn install_outbound(
        &self,
        context: &Context,
        protocol: ContainerOutboundProtocol,
        target: impl FnOnce() -> Result<HttpTarget>,
        fetcher: &Fetcher,
    ) -> HandlerFuture<()> {
        let prepared = (|| {
            self.check(context)?;
            let authority = self
                .binding
                .adapter
                .outbound_authority(protocol)
                .ok_or(CommandFailure::UnsupportedCapability)?;
            Ok((authority, target()?, fetcher.deployed_route(context)?))
        })();
        let (authority, target, (deployment, route)) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        let context = context.clone();
        let owner = self.clone();
        Box::pin(async move {
            owner.check(&context)?;
            let journal = BindingJournal::open(&context, &owner.binding.identity.binding)?;
            let lifecycle = journal.lock_lifecycle(&context).await?;
            ensure!(
                deployment == context.service_generation()?,
                CommandFailure::Unavailable
            );
            let grant = journal.prepare_outbound_grant(&context, &lifecycle, authority)?;
            let claim = grant.claim().clone();
            let binding = &claim.checkpoint().record;
            ensure!(
                binding.intent == BindingIntent::Running
                    && binding.observation == BindingObservation::Confirmed
                    && binding.resource_id.is_some(),
                CommandFailure::Unavailable
            );
            let mut id = [0; 16];
            crate::asyncrt::rng("container-outbound-route").try_fill_bytes(&mut id)?;
            let dispatch = crate::storage::capture_raft_dispatch()?
                .ok_or(CommandFailure::UnsupportedCapability)?;
            let source = dispatch.binding_source()?;
            let ingress = ContainerOutboundIngress {
                host: source.host,
                cell: source.history,
                fence: dispatch.session_fence()?,
                id,
                binding: claim.binding().to_owned(),
                target: target.clone(),
            };
            let registration = ContainerOutboundRegistration {
                id,
                target: target.clone(),
                grant,
                ingress,
            };
            let install =
                owner
                    .binding
                    .adapter
                    .prepare_outbound(&context, registration, &lifecycle)?;
            crate::storage::container_outbound::stage(
                journal.check(&context)?,
                id,
                &target,
                &claim,
                deployment,
                &route,
            )?;
            journal.authority.before_effect(&context).await?;
            owner.check(&context)?;
            ensure!(
                deployment == context.service_generation()?,
                CommandFailure::Unavailable
            );
            journal.check_outbound_claim(&context, &claim)?;
            let result = install().await;
            owner.check(&context)?;
            ensure!(
                deployment == context.service_generation()?,
                CommandFailure::Unavailable
            );
            journal.check_outbound_claim(&context, &claim)?;
            done(result?)
        })
    }
}
