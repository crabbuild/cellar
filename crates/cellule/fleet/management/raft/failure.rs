// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

use super::*;
use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RaftFleetFailureCode {
    InvalidInput,
    Conflict,
    PayloadConflict,
    Blocked,
    Limit,
    Busy,
    Unavailable,
    NotFound,
    Unsupported,
    WaitTimeout,
    AuthRequired,
    Forbidden,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RaftFleetOutcome {
    /// Rejected locally before dispatch to the coordination backend.
    NotSubmitted,
    /// This result cannot establish whether the canonical mutation committed.
    Unknown,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RaftFleetFailure {
    pub code: RaftFleetFailureCode,
    pub outcome: RaftFleetOutcome,
    pub message: String,
}

impl RaftFleetFailure {
    /// Stable operator CLI result classes. Unknown mutations retain their IDs.
    pub fn exit_code(&self) -> i32 {
        use RaftFleetFailureCode as C;
        match self.code {
            C::InvalidInput => 2,
            C::Conflict | C::PayloadConflict => 3,
            C::Blocked | C::Unsupported | C::Forbidden | C::AuthRequired => 4,
            C::WaitTimeout => 6,
            C::Limit | C::Busy | C::Unavailable | C::NotFound => 5,
        }
    }

    pub fn invalid(message: &str) -> Self {
        Self {
            code: RaftFleetFailureCode::InvalidInput,
            outcome: RaftFleetOutcome::NotSubmitted,
            message: message.into(),
        }
    }

    /// A read-only observation this server cannot answer; nothing was submitted.
    pub fn unavailable(message: &str) -> Self {
        Self {
            code: RaftFleetFailureCode::Unavailable,
            outcome: RaftFleetOutcome::NotSubmitted,
            message: message.into(),
        }
    }

    pub fn unsupported() -> Self {
        Self {
            code: RaftFleetFailureCode::Unsupported,
            outcome: RaftFleetOutcome::NotSubmitted,
            message: "Managed Raft operator access is not configured for this fleet.".into(),
        }
    }

    /// The same failure for a request that had already written something: it
    /// cannot say that nothing was submitted.
    pub(super) fn after_write(self) -> Self {
        Self {
            outcome: RaftFleetOutcome::Unknown,
            ..self
        }
    }
}

impl From<FleetCatalogError> for RaftFleetFailure {
    fn from(error: FleetCatalogError) -> Self {
        use RaftFleetFailureCode as C;
        // Name the holder of the slot, so that the caller can look it up.
        let holder = match &error {
            FleetCatalogError::DisruptionInProgress { operation } => Some(format!(
                "Fleet operation {} holds the disruption slot. Finish or cancel it, or wake the group that it parks.",
                hex::encode(operation)
            )),
            _ => None,
        };
        let refused = matches!(error, FleetCatalogError::Refused(_));
        let (code, message) = match error {
            FleetCatalogError::Invalid(reason) => (C::InvalidInput, reason),
            FleetCatalogError::Conflict => (
                C::Conflict,
                "Fleet inputs changed; reconcile the exact request before replacing it.",
            ),
            FleetCatalogError::PayloadConflict => (
                C::PayloadConflict,
                "The request ID already has a different canonical payload.",
            ),
            FleetCatalogError::Refused(reason) => (C::Conflict, reason),
            FleetCatalogError::InventoryIncomplete => (
                C::Blocked,
                "The complete managed namespace inventory is required.",
            ),
            FleetCatalogError::DisruptionInProgress { .. } => (
                C::Blocked,
                "Another fleet operation owns the disruption slot.",
            ),
            FleetCatalogError::SettlementInProgress { .. } => (
                C::Blocked,
                "A restart birth decision is unresolved; reconcile settlement before cancellation.",
            ),
            FleetCatalogError::Resource(_) | FleetCatalogError::Topology(_) => (
                C::Blocked,
                "Fleet resource or topology prerequisites are not satisfied.",
            ),
            FleetCatalogError::Limit => {
                (C::Limit, "The bounded fleet operation exceeds its limit.")
            }
            FleetCatalogError::Overloaded => (
                C::Busy,
                "Fleet control is busy; retain the exact request for retry.",
            ),
            FleetCatalogError::Corrupt(_) | FleetCatalogError::MissingRoot => {
                (C::Unavailable, "Fleet metadata could not be verified.")
            }
            FleetCatalogError::Unconfirmed
            | FleetCatalogError::Storage(_)
            | FleetCatalogError::Observation(_)
            | FleetCatalogError::Closed => (
                C::Unavailable,
                "Fleet state is unavailable or unconfirmed; reconcile the exact request.",
            ),
        };
        // A failed backend call is not a negative admission certificate. In
        // particular an older identical request may still be in flight. A
        // refusal that was found before any write is one.
        Self {
            code,
            outcome: if refused {
                RaftFleetOutcome::NotSubmitted
            } else {
                RaftFleetOutcome::Unknown
            },
            message: holder.unwrap_or_else(|| message.into()),
        }
    }
}

impl std::fmt::Display for RaftFleetFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.message)
    }
}

impl std::error::Error for RaftFleetFailure {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_refusal_found_before_any_write_is_not_submitted() {
        let refused = RaftFleetFailure::from(FleetCatalogError::Refused("Taken."));
        assert_eq!(refused.code, RaftFleetFailureCode::Conflict);
        assert_eq!(refused.outcome, RaftFleetOutcome::NotSubmitted);
        assert_eq!(refused.message, "Taken.");
        // A stale revision may answer a retry of a request that is in flight.
        let stale = RaftFleetFailure::from(FleetCatalogError::Conflict);
        assert_eq!(stale.outcome, RaftFleetOutcome::Unknown);
    }

    #[test]
    fn a_blocked_change_names_the_operation_that_holds_the_slot() {
        let failure = RaftFleetFailure::from(FleetCatalogError::DisruptionInProgress {
            operation: [0x22; 16],
        });
        assert_eq!(failure.code, RaftFleetFailureCode::Blocked);
        assert!(
            failure.message.contains(&"22".repeat(16)),
            "{}",
            failure.message
        );
    }
}
