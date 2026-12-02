// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Stage deployment routes in the cell image before provider rule installation.

use super::{
    backend::Handle, done, BindingIntent, BindingJournal, BindingObservation, ExecutionClaim,
    ExecutionGrant, ExecutionOperation, ExecutionOperationKind,
};
use crate::application::{consensus::CommandFailure, service::Fetcher, Context, HandlerFuture};
use anyhow::{ensure, Result};
use cellar_egress::HttpTarget;
use rand::RngCore as _;

pub use cellar_egress::Protocol as ContainerOutboundProtocol;

/// The durable route identity and exact execution claim for one rule.
/// The route ID identifies a rule and grants no ingress authority.
pub struct ContainerOutboundRegistration {
    id: [u8; 16],
    target: HttpTarget,
    grant: ExecutionGrant,
}

impl ContainerOutboundRegistration {
    pub fn id(&self) -> [u8; 16] {
        self.id
    }

    pub fn target(&self) -> &str {
        self.target.as_str()
    }

    pub fn claim(&self) -> &ExecutionClaim {
        self.grant.claim()
    }

    /// Reserve the Configure receipt identity for the provider's encoded rule.
    /// Call once during preparation and keep that operation for reconciliation.
    pub fn operation(self, context: &Context, payload: &[u8]) -> Result<ExecutionOperation> {
        self.grant
            .next_operation(context, ExecutionOperationKind::Configure, payload)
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
        let (authority, target, route) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        let context = context.clone();
        let owner = self.clone();
        Box::pin(async move {
            owner.check(&context)?;
            let journal = BindingJournal::open(&context, &owner.binding.identity.binding)?;
            let lifecycle = journal.lock_lifecycle(&context).await?;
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
            let registration = ContainerOutboundRegistration {
                id,
                target: target.clone(),
                grant,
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
                context.generation,
                &route,
            )?;
            journal.authority.before_effect(&context).await?;
            owner.check(&context)?;
            journal.check_outbound_claim(&context, &claim)?;
            let result = install().await;
            owner.check(&context)?;
            journal.check_outbound_claim(&context, &claim)?;
            done(result?)
        })
    }
}
