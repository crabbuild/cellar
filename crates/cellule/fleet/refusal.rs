// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! What is known about a change that failed.
//!
//! Whoever reads an error has to know whether the change may have been made.
//! A node writes `"outcome":"not_committed"` beside `error` when it certainly
//! was not: this request changed nothing, and it never will. Preparation without
//! effect, such as an upload that nothing refers to, does not count.
//!
//! Without the field the outcome stays open. Write it only with proof, never
//! because of the text or the code of an error. [`FailedChange`] carries the
//! same knowledge through the errors of a client.

use serde_json::{json, Value};

const NOT_COMMITTED: &str = "not_committed";

/// The body of a failed reply. `refused` is the proof that nothing changed.
pub(crate) fn body(error: impl Into<Value>, refused: bool) -> Value {
    let error: Value = error.into();
    let mut body = json!({ "error": error });
    if refused {
        body["outcome"] = json!(NOT_COMMITTED);
    }
    body
}

/// Whether a reply says that the change was certainly not made.
pub(crate) fn proven(body: &Value) -> bool {
    body.get("outcome").and_then(Value::as_str) == Some(NOT_COMMITTED)
}

/// What the error of a [`FleetClient`](crate::fleet::management::FleetClient)
/// call proves about the change that the call was to make.
///
/// It speaks for one request. A call that repeats an earlier one says nothing
/// about the first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailedChange {
    /// The change was not sent, or no node took it.
    NotSubmitted,
    /// A cell or a node refused the change, and nothing changed.
    Refused,
    /// The change may have been made. Look before you send it again.
    Unknown,
}

impl FailedChange {
    /// An error that proves nothing leaves the outcome open.
    pub fn of(error: &anyhow::Error) -> Self {
        error
            .downcast_ref::<Proven>()
            .map_or(Self::Unknown, |proven| proven.outcome)
    }

    /// Adds this knowledge to `error`, which reads as before.
    pub fn with(self, error: anyhow::Error) -> anyhow::Error {
        Proven {
            outcome: self,
            error,
        }
        .into()
    }
}

/// For an error from before the request was sent.
pub(crate) fn unsent(error: anyhow::Error) -> anyhow::Error {
    FailedChange::NotSubmitted.with(error)
}

#[derive(Debug)]
struct Proven {
    outcome: FailedChange,
    error: anyhow::Error,
}

impl std::fmt::Display for Proven {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&self.error, f)
    }
}

impl std::error::Error for Proven {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        self.error.source()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::{anyhow, Context};

    #[test]
    fn only_a_proven_refusal_has_an_outcome() {
        assert_eq!(
            body("no such table: a", true),
            json!({"error":"no such table: a","outcome":"not_committed"})
        );
        let open = body(json!({"code":"Unavailable"}), false);
        assert_eq!(open, json!({"error":{"code":"Unavailable"}}));
        assert!(proven(&body("refused", true)) && !proven(&open));
        // The words count only in their own field.
        for other in [
            json!({"error":"not_committed"}),
            json!({"error":{"outcome":"not_committed"}}),
            json!({"error":"lost","outcome":"unknown"}),
            json!({"error":"lost","outcome":true}),
            json!("not_committed"),
        ] {
            assert!(!proven(&other), "{other}");
        }
    }

    #[test]
    fn an_error_keeps_its_text_its_causes_and_its_proof() {
        let plain = || anyhow!("cause").context("read the lease");
        assert_eq!(FailedChange::of(&plain()), FailedChange::Unknown);

        let error = unsent(plain());
        assert_eq!(error.to_string(), "read the lease");
        assert_eq!(format!("{error:#}"), "read the lease: cause");
        assert_eq!(FailedChange::of(&error), FailedChange::NotSubmitted);

        let error = Err::<(), _>(FailedChange::Refused.with(plain()))
            .context("save the schedule")
            .unwrap_err();
        assert_eq!(
            format!("{error:#}"),
            "save the schedule: read the lease: cause"
        );
        assert_eq!(FailedChange::of(&error), FailedChange::Refused);
        // The step that failed last knows best: a read that a cell refused
        // means that the change after it was never sent.
        assert_eq!(FailedChange::of(&unsent(error)), FailedChange::NotSubmitted);
    }
}
