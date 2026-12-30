// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Application adapter admission failures, independent of node/cell capacity.

use super::consensus::{CellCommandError, CommandFailure};
use std::sync::Arc;

/// An application adapter cannot admit another invocation within its budget.
///
/// Return this before entering the refused handler. HTTP ingress classifies it
/// as overload (503), rather than an application fault. Propagation through a
/// caller does not prove that caller made no writes: the mutation outcome stays
/// unknown and the host does not automatically replay the invocation.
#[derive(Debug)]
pub struct ApplicationOverloaded;

// Service and peer handler failures can retain only a string error chain.
// This marker preserves classification, never authority or retry certainty.
const MARKER: &str = "cellule-application-overload-v1-87e24f0c";

impl ApplicationOverloaded {
    /// Recognize a typed or forwarded application refusal. A native output-gate
    /// verdict takes precedence over the handler failure retained beneath it.
    pub fn matches(error: &anyhow::Error) -> bool {
        if error
            .downcast_ref::<crate::cell_dispatch::RoutedRequestError>()
            .is_some()
        {
            return false;
        }
        error.chain().any(|cause| {
            let command = cause
                .downcast_ref::<Arc<CellCommandError>>()
                .map(Arc::as_ref)
                .or_else(|| cause.downcast_ref::<CellCommandError>());
            cause.downcast_ref::<Self>().is_some()
                || command.is_some_and(|error| {
                    matches!(
                        error.cause.refusal(),
                        Some(CommandFailure::ApplicationOverloaded)
                    )
                })
                || cause.to_string().contains(MARKER)
        })
    }
}

impl std::fmt::Display for ApplicationOverloaded {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "application admission refused ({MARKER})")
    }
}

impl std::error::Error for ApplicationOverloaded {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn typed_and_forwarded_refusals_preserve_only_classification() {
        let error = anyhow::Error::new(ApplicationOverloaded).context("nested service call");
        assert!(ApplicationOverloaded::matches(&error));
        assert!(ApplicationOverloaded::matches(&anyhow::anyhow!(
            "{error:#}"
        )));
        assert!(!ApplicationOverloaded::matches(&anyhow::anyhow!(
            "application admission refused"
        )));
    }

    #[test]
    fn output_gate_verdict_wins_over_retained_admission_failure() {
        for verdict in [
            cellule_logic::RequestError::NodeFenced,
            cellule_logic::RequestError::DurabilityUnproven,
        ] {
            let error = anyhow::Error::new(ApplicationOverloaded)
                .context(crate::cell_dispatch::RoutedRequestError(verdict));
            assert!(!ApplicationOverloaded::matches(&error));
        }
    }

    #[test]
    fn typed_raft_overload_survives_wrapping_without_promoting_other_capacity_failures() {
        use super::super::{cell_bindings::CallError, consensus::CellDispatchError};
        use crate::raft::execution::ExecutionError;
        use cellule_logic::consensus::{ClientId, CommandId};

        let command = CommandId::new(ClientId::new([1; 16]).unwrap(), 1).unwrap();
        for (refusal, recognized) in [
            (CommandFailure::ApplicationOverloaded, true),
            (CommandFailure::Overloaded, false),
        ] {
            let cause = anyhow::Error::from(Arc::new(CellCommandError {
                command,
                ambiguous: true,
                cause: Box::new(CellDispatchError::execution(ExecutionError::Refused(
                    refusal,
                ))),
            }))
            .context("forwarded command");
            let error = anyhow::Error::new(CallError {
                command,
                target: None,
                ambiguous: true,
                cause,
            });
            assert_eq!(ApplicationOverloaded::matches(&error), recognized);
            let gated = error.context(crate::cell_dispatch::RoutedRequestError(
                cellule_logic::RequestError::DurabilityUnproven,
            ));
            assert!(!ApplicationOverloaded::matches(&gated));
        }
    }
}
