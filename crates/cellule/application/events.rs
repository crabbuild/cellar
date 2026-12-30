// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Event values and execution-domain abort timers for Rust applications.
use super::{Context, HandlerFuture, Request};
use anyhow::Result;
pub use cellule_native::web::{
    AbortController, AbortReason, AbortSignal, AbortWait, CustomEvent, DomException, Event,
    EventDispatchError, EventInit, EventListener, EventTarget, Listener, ListenerOptions,
    SharedEventValue, WeakAbortSignal,
};

impl Context {
    /// The signal for this incoming HTTP event. Its controller belongs to the
    /// original invocation and fires before disconnect cleanup drops handlers.
    pub fn request_signal(&self) -> Option<AbortSignal> {
        self.state
            .incoming_abort
            .lock()
            .unwrap()
            .as_ref()
            .and_then(WeakAbortSignal::upgrade)
    }

    /// Timer work uses the injected clock and the original event. A timer alone
    /// cannot extend residency; finishing or retiring drops unused timers.
    ///
    /// On a shared group the timer is unreferenced invocation work. It runs
    /// while the invocation's writer is parked, so an abort can end a parked
    /// SDK call that takes the signal. It never extends the command, and it is
    /// dropped when the root callback returns. Abort listeners can run while
    /// the writer is parked; Storage refuses there.
    pub fn abort_timeout(&self, ms: f64) -> Result<AbortSignal> {
        if let Some(authority) = &self.raft_storage {
            self.check_binding_turn()?;
            return AbortSignal::timeout(ms, |delay, controller| {
                // Measured from this call, not from the timer's first poll.
                let until = crate::asyncrt::mono_ms()
                    .saturating_add(u64::try_from(delay.as_millis()).unwrap_or(u64::MAX));
                crate::storage::schedule_raft_unreferenced(
                    authority,
                    Box::pin(async move {
                        crate::asyncrt::sleep_until(until).await;
                        if let Err(error) = controller.abort(Some(AbortReason::timeout())) {
                            // As on Fleet, a throwing listener is reported and
                            // neither undoes the abort nor fails the invocation.
                            tracing::warn!(target: "cellule::raft::abort_timer", %error,
                                "an abort listener failed");
                        }
                        Ok(())
                    }),
                )
            });
        }
        self.check_turn()?;
        AbortSignal::timeout(ms, |delay, controller| {
            self.state
                .unrefed
                .lock()
                .unwrap()
                .push(Box::pin(async move {
                    crate::asyncrt::sleep(delay).await;
                    controller.abort(Some(AbortReason::timeout()))?;
                    Ok(())
                }));
            Ok(())
        })
    }

    /// Abort a routed fetch with the exact shared reason while the existing
    /// dispatch guard sends cancellation to the target and releases its body.
    pub fn fetch_cell_with_signal(
        &self,
        scope: String,
        name: Option<String>,
        request: Request,
        signal: AbortSignal,
    ) -> HandlerFuture<crate::engine_api::HttpResponse> {
        if let Err(reason) = signal.throw_if_aborted() {
            return Box::pin(async move { Err(anyhow::Error::new(reason)) });
        }
        let dispatch = if self.raft_storage.is_some() {
            // The owned binding observes the signal too, so an abort can end a
            // call whose writer is parked. The child keeps its identity.
            super::cell_bindings::fetch(self, scope, name, request, Some(signal.clone()))
        } else {
            crate::native_worker::fetch_cell(self, scope, name, request, true)
        };
        Box::pin(async move {
            crate::asyncrt::select_biased! {
                "a latched caller abort wins over an undelivered routed reply";
                reason=signal.cancelled()=>Err(anyhow::Error::new(reason)),
                result=dispatch=>result,
            }
        })
    }
}
