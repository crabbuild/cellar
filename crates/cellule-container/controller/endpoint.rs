// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use cellule::sdk::{containers::*, HandlerFuture};
use std::sync::Arc;

/// The ordinary host protocol. Implementations must preserve original operation
/// identities and uncertain outcomes; transport errors never prove no effect.
/// Recovery administration and controller shutdown are deliberately separate.
pub trait ControllerEndpoint: ExecutionFenceAuthority {
    fn limits(&self) -> ExecutionControllerLimits;

    fn supports_outbound(&self, _protocol: ContainerOutboundProtocol) -> bool {
        false
    }

    fn execute(
        self: Arc<Self>,
        claim: ExecutionClaim,
        operation: ExecutionOperation,
        payload: Vec<u8>,
    ) -> HandlerFuture<ExecutionOutcome>;

    fn reconcile(
        self: Arc<Self>,
        claim: ExecutionClaim,
        original: ExecutionPendingOperation,
    ) -> HandlerFuture<ExecutionOutcome>;

    fn pending(
        self: Arc<Self>,
        claim: ExecutionClaim,
    ) -> HandlerFuture<Vec<ExecutionPendingOperation>>;

    fn lifecycle(
        self: Arc<Self>,
        claim: ExecutionClaim,
        kind: ExecutionOperationKind,
    ) -> HandlerFuture<Option<ExecutionPendingOperation>>;

    fn seal_unsubmitted(
        self: Arc<Self>,
        claim: ExecutionClaim,
        request: ExecutionOperation,
    ) -> HandlerFuture<ExecutionPendingOperation>;

    /// One receipt-free call on a provider session; see
    /// `ExecutionController::session`. A transport failure leaves the call's
    /// outcome unknown. The default refuses: the endpoint carries no sessions.
    fn session(
        self: Arc<Self>,
        _claim: ExecutionClaim,
        _opening: [u8; 16],
        _payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        Box::pin(async {
            Err(cellule::sdk::consensus::CommandFailure::UnsupportedCapability.into())
        })
    }

    /// Receipt-free call authorized by the provider relay's lease token.
    fn leased_session(
        self: Arc<Self>,
        _claim: ExecutionClaim,
        _opening: [u8; 16],
        _token: [u8; 32],
        _payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        Box::pin(async {
            Err(cellule::sdk::consensus::CommandFailure::UnsupportedCapability.into())
        })
    }

    /// Exchange data on a claim-bound transport created by a Configure receipt.
    fn configured_session(
        self: Arc<Self>,
        _claim: ExecutionClaim,
        _opening: [u8; 16],
        _payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        Box::pin(async {
            Err(cellule::sdk::consensus::CommandFailure::UnsupportedCapability.into())
        })
    }
}

impl ControllerEndpoint for ExecutionController {
    fn limits(&self) -> ExecutionControllerLimits {
        self.options().limits
    }

    fn supports_outbound(&self, protocol: ContainerOutboundProtocol) -> bool {
        ExecutionController::supports_outbound(self, protocol)
    }

    fn execute(
        self: Arc<Self>,
        claim: ExecutionClaim,
        operation: ExecutionOperation,
        payload: Vec<u8>,
    ) -> HandlerFuture<ExecutionOutcome> {
        Box::pin(
            async move { ExecutionController::execute(&self, claim, operation, payload).await },
        )
    }

    fn reconcile(
        self: Arc<Self>,
        claim: ExecutionClaim,
        original: ExecutionPendingOperation,
    ) -> HandlerFuture<ExecutionOutcome> {
        Box::pin(async move { ExecutionController::reconcile(&self, claim, original).await })
    }

    fn pending(
        self: Arc<Self>,
        claim: ExecutionClaim,
    ) -> HandlerFuture<Vec<ExecutionPendingOperation>> {
        Box::pin(async move { ExecutionController::pending(&self, claim).await })
    }

    fn lifecycle(
        self: Arc<Self>,
        claim: ExecutionClaim,
        kind: ExecutionOperationKind,
    ) -> HandlerFuture<Option<ExecutionPendingOperation>> {
        Box::pin(async move { ExecutionController::lifecycle(&self, claim, kind).await })
    }

    fn seal_unsubmitted(
        self: Arc<Self>,
        claim: ExecutionClaim,
        request: ExecutionOperation,
    ) -> HandlerFuture<ExecutionPendingOperation> {
        Box::pin(async move { ExecutionController::seal_unsubmitted(&self, claim, request).await })
    }

    fn session(
        self: Arc<Self>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        Box::pin(async move { ExecutionController::session(&self, claim, opening, payload).await })
    }

    fn leased_session(
        self: Arc<Self>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        token: [u8; 32],
        payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        Box::pin(async move {
            ExecutionController::leased_session(&self, claim, opening, token, payload).await
        })
    }

    fn configured_session(
        self: Arc<Self>,
        claim: ExecutionClaim,
        opening: [u8; 16],
        payload: Vec<u8>,
    ) -> HandlerFuture<Vec<u8>> {
        Box::pin(async move {
            ExecutionController::configured_session(&self, claim, opening, payload).await
        })
    }
}
