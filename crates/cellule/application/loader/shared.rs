// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Loaded-worker calls of a shared-group invocation. Like a service binding
//! call, each is owned I/O that starts only after the invocation's source
//! proof and stays inside its checkpoint, result and original deadline bounds.

use super::*;
use crate::application::service::shared as owned;
use crate::engine_api::RequestBody;
use cellule_native::web::AbortSignal;

impl Entrypoint {
    /// The entrypoint name and properties travel with every call.
    fn route_bytes(&self) -> Result<usize> {
        self.name
            .len()
            .checked_add(self.props.len())
            .ok_or_else(|| consensus::CommandFailure::Overloaded.into())
    }

    pub(super) fn shared_fetch(
        &self,
        context: &Context,
        mut request: Request,
        tail_report: Option<oneshot::Sender<String>>,
    ) -> HandlerFuture<HttpResponse> {
        if matches!(request.body, RequestBody::Stream(_)) {
            // Read the body inside the invocation, within the checkpoint
            // bound, before the call proves its source.
            let budget = (|| -> Result<_> {
                context.check_binding_turn()?;
                request.method = super::super::http::normalize_method(&request.method)?;
                owned::body_budget(
                    context,
                    &request.method,
                    &request.url,
                    &request.headers,
                    self.route_bytes()?,
                )
            })();
            let entrypoint = self.clone();
            let context = context.clone();
            return Box::pin(async move {
                request.body =
                    super::super::http::materialize(&context, request.body, budget?).await?;
                entrypoint
                    .shared_fetch(&context, request, tail_report)
                    .await
            });
        }
        let prepared = (|| -> Result<_> {
            context.check_binding_turn()?;
            request.method = super::super::http::normalize_method(&request.method)?;
            context.io.charge_subrequest().map_err(anyhow::Error::msg)?;
            owned::request(
                context,
                &request.method,
                &request.url,
                &request.headers,
                Some(&request.body),
                self.route_bytes()?,
            )?;
            Ok((
                egress_gate_request(&context.io, cellule_logic::Channel::Service),
                self.origin.capture()?,
            ))
        })();
        let (gate, captured) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        request.entrypoint = self.dispatch();
        let entrypoint = self.clone();
        owned::call(context, None, move |limit| async move {
            let guard = RequestBodyGuard::of(&request.body);
            let lifetime = crate::runtime::RequestCancellationLifetime::stateless();
            // Ending the owned I/O at the deadline, on abort or with its
            // caller drops this call, which cancels the loaded event.
            let mut cancellation = Cancellation {
                lifetime: lifetime.clone(),
                armed: true,
            };
            let response = entrypoint
                .call_fetch(captured, gate, request, guard, tail_report, lifetime)
                .await?;
            cancellation.disarm();
            super::super::http::buffer(response, limit).await
        })
    }

    pub(super) fn shared_rpc(
        &self,
        context: &Context,
        operation: crate::WorkerRpcOperation,
        signal: Option<AbortSignal>,
    ) -> HandlerFuture<Vec<u8>> {
        let prepared = (|| -> Result<_> {
            context.check_binding_turn()?;
            context.io.charge_subrequest().map_err(anyhow::Error::msg)?;
            owned::rpc_request(context, &operation, self.route_bytes()?)?;
            Ok((
                egress_gate_request(&context.io, cellule_logic::Channel::Service),
                self.origin.capture()?,
            ))
        })();
        let (gate, captured) = match prepared {
            Ok(prepared) => prepared,
            Err(error) => return Box::pin(async move { Err(error) }),
        };
        let entrypoint = self.clone();
        owned::call(context, signal.as_ref(), move |limit| async move {
            let bytes = entrypoint.call_rpc(captured, gate, operation).await?;
            if let Some(limit) = limit {
                anyhow::ensure!(bytes.len() <= limit, consensus::CommandFailure::Overloaded);
            }
            Ok(bytes)
        })
    }
}
