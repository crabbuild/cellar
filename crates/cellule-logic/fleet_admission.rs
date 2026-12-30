// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Each decision is applied to a single CAS snapshot. A conflicting write
//! requires rereading the snapshot and recomputing the decision.

pub const MAX_INCOMING: usize = 512;
pub const MAX_RECORD_BYTES: usize = 1 << 20;

#[derive(Debug, PartialEq, Eq)]
pub enum Grant {
    Insert,
    Replay,
    Refuse,
}

pub fn reserve(frozen: bool, existing_matches: Option<bool>, count: usize) -> Grant {
    match existing_matches {
        Some(true) => Grant::Replay,
        None if !frozen && count < MAX_INCOMING => Grant::Insert,
        _ => Grant::Refuse,
    }
}

/// An unchanged guard remains publishable even after expiration. A changed
/// guard can only cancel an intent if it didn't land. A new generation of
/// this same lineage proves predecessor recovery before replacement.
#[derive(Clone, Copy)]
pub enum Evidence {
    Unknown,
    Predecessor,
    Bound,
    Cancelled,
    Recovered,
    Sealed,
}

pub fn release(evidence: Evidence) -> bool {
    matches!(
        evidence,
        Evidence::Cancelled | Evidence::Recovered | Evidence::Sealed
    )
}

#[derive(Debug, PartialEq, Eq)]
pub enum Publication {
    Publish,
    Renew,
    Reject,
}

pub fn publication(exact_guard: bool, already_bound: bool) -> Publication {
    if already_bound {
        Publication::Renew
    } else if exact_guard {
        Publication::Publish
    } else {
        Publication::Reject
    }
}

/// One durable transition per resume. Holding the same step is safe after
/// losing a controller or a response.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Step {
    Frozen,
    Evacuating,
    Drained,
    Excluded,
    Removable,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Block {
    Incoming,
    Handoff,
    OpenLog,
    Exclusion,
}

pub fn advance(
    step: Step,
    incoming: usize,
    joined: bool,
    sealed: bool,
    excluded: bool,
) -> Result<Step, Block> {
    use Step::*;
    if step == Frozen {
        return Ok(Evacuating);
    }
    if incoming > 0 {
        return Err(Block::Incoming);
    }
    if !joined {
        return Err(Block::Handoff);
    }
    if !sealed {
        return Err(Block::OpenLog);
    }
    if step == Evacuating {
        return Ok(Drained);
    }
    if !excluded {
        return Err(Block::Exclusion);
    }
    Ok(if step == Drained { Excluded } else { Removable })
}
