// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Reconstruct the serial retirement frontier from one authenticated cut.
//! The adapter checks exact identities, receipts and current placement first.
//! Never infer shutdown from an unreachable peer or a missing record.

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Departure {
    Active,
    Draining,
    Finalizing,
    Removed,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    WaitForPlacement,
    Exclude(usize),
    Verify(usize),
    ReconcileStop(usize),
    AllRemoved,
}

/// Canonical order is part of the plan. Accept only Removed* followed by
/// at most one in-progress host and an untouched Active suffix.
pub fn next(converged: bool, departures: &[Departure]) -> Option<Step> {
    if departures.is_empty() {
        return None;
    }
    if !converged {
        return departures
            .iter()
            .all(|d| *d == Departure::Active)
            .then_some(Step::WaitForPlacement);
    }
    let Some(i) = departures.iter().position(|d| *d != Departure::Removed) else {
        return Some(Step::AllRemoved);
    };
    if departures[i + 1..].iter().any(|d| *d != Departure::Active) {
        return None;
    }
    match departures[i] {
        Departure::Active => Some(Step::Exclude(i)),
        Departure::Draining => Some(Step::Verify(i)),
        Departure::Finalizing => Some(Step::ReconcileStop(i)),
        Departure::Removed => None,
    }
}
