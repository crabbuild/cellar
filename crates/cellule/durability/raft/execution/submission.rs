// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A prepared SQL attempt is accepted once or permanently sealed before append.

use crate::raft::{cell_groups::CellGroupProposal, completion::RuntimeError};
use cellule_logic::{
    cell_group::GroupHistory,
    consensus::{ProposalId, Term},
};
use std::sync::{Arc, Mutex, Weak};

#[derive(Default)]
enum Decision {
    #[default]
    Open,
    Submitting,
    Uncertain,
    Accepted(CellGroupProposal),
    Rejected,
}

struct Submission {
    engine: Arc<()>,
    decision: Mutex<Decision>,
}

#[derive(Clone)]
pub struct CellPreparedCommand {
    log_reservation: Option<Arc<crate::raft::cell_groups::log_retention::LogReservation>>,
    prepared_image: Weak<super::CellPreparedImage>,
    bytes: Arc<Vec<u8>>,
    proposal: ProposalId,
    term: Term,
    group: GroupHistory,
    submission: Arc<Submission>,
    // A final RPC preparation staged after root checkpoints of its invocation.
    // Those transactions stay committed whatever happens to this one.
    after_checkpoint: bool,
}

/// This preparation was sealed before append. It is not a claim about other
/// preparations of the same business request. All clones share the same seal.
#[derive(Clone)]
pub struct CellProposalRejection {
    submission: Arc<Submission>,
}

pub enum CellSubmissionOutcome {
    /// Acceptance remains provisional, never a commit or S3 acknowledgement.
    Accepted(CellGroupProposal),
    Rejected(CellProposalRejection),
}

impl CellPreparedCommand {
    pub(super) fn new(
        bytes: Vec<u8>,
        proposal: ProposalId,
        term: Term,
        group: GroupHistory,
        engine: Arc<()>,
    ) -> Self {
        Self {
            log_reservation: None,
            prepared_image: Weak::new(),
            bytes: Arc::new(bytes),
            proposal,
            term,
            group,
            submission: Arc::new(Submission {
                engine,
                decision: Mutex::new(Decision::Open),
            }),
            after_checkpoint: false,
        }
    }

    pub(super) fn after_checkpoints(mut self, prior_steps: u64) -> Self {
        self.after_checkpoint = prior_steps != 0;
        self
    }

    /// Whether earlier root checkpoints of this RPC invocation committed before
    /// this final preparation. Sealing it then excludes only this proposal, so
    /// the seal cannot prove that the invocation committed nothing.
    pub(crate) fn follows_checkpoint(&self) -> bool {
        self.after_checkpoint
    }

    pub(super) fn with_log_reservation(
        mut self,
        lease: Arc<crate::raft::cell_groups::log_retention::LogReservation>,
    ) -> Self {
        self.log_reservation = Some(lease);
        self
    }

    pub(super) fn with_prepared_image(mut self, image: &Arc<super::CellPreparedImage>) -> Self {
        self.prepared_image = Arc::downgrade(image);
        self
    }

    pub(crate) fn prepared_image(&self) -> Weak<super::CellPreparedImage> {
        self.prepared_image.clone()
    }

    pub(crate) fn log_reservation(
        &self,
    ) -> Result<&Arc<crate::raft::cell_groups::log_retention::LogReservation>, RuntimeError> {
        self.log_reservation
            .as_ref()
            .ok_or_else(|| RuntimeError::Invalid("missing prepared log reservation".into()))
    }

    pub(super) fn release_log_reservation(&self) -> Result<(), RuntimeError> {
        if let Some(lease) = &self.log_reservation {
            lease.release()?;
        }
        Ok(())
    }

    pub fn term(&self) -> Term {
        self.term
    }

    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }

    pub fn proposal(&self) -> ProposalId {
        self.proposal
    }

    pub(crate) fn group(&self) -> GroupHistory {
        self.group
    }

    pub(crate) fn belongs_to(&self, engine: &Arc<()>, group: GroupHistory) -> bool {
        Arc::ptr_eq(engine, &self.submission.engine) && group == self.group
    }

    pub(crate) fn submit(
        &self,
        engine: &Arc<()>,
        group: GroupHistory,
        attempt: impl FnOnce() -> Result<Option<CellGroupProposal>, RuntimeError>,
    ) -> Result<CellSubmissionOutcome, RuntimeError> {
        if !self.belongs_to(engine, group) {
            return Err(RuntimeError::Invalid("prepared submission owner".into()));
        }
        let mut decision = self
            .submission
            .decision
            .lock()
            .map_err(|_| RuntimeError::Protocol("submission state poisoned".into()))?;
        let uncertain = matches!(*decision, Decision::Uncertain);
        match &*decision {
            Decision::Accepted(accepted) => {
                return Ok(CellSubmissionOutcome::Accepted(accepted.clone()))
            }
            Decision::Rejected => return Ok(CellSubmissionOutcome::Rejected(self.rejected())),
            Decision::Submitting => return Err(RuntimeError::NotReady),
            Decision::Open | Decision::Uncertain => (),
        }
        *decision = Decision::Submitting;
        drop(decision);
        // No lock spans decoding, hashing, RawNode work or async operations.
        // Only the owner's definitive pre-append capacity refusal returns None.
        let outcome = attempt();
        let mut decision = self
            .submission
            .decision
            .lock()
            .map_err(|_| RuntimeError::Protocol("submission state poisoned".into()))?;
        match outcome {
            Ok(Some(accepted)) => {
                *decision = Decision::Accepted(accepted.clone());
                Ok(CellSubmissionOutcome::Accepted(accepted))
            }
            Ok(None) if !uncertain => {
                *decision = Decision::Rejected;
                self.release_log_reservation()?;
                Ok(CellSubmissionOutcome::Rejected(self.rejected()))
            }
            Ok(None) => {
                // This refusal says nothing about an earlier attempted append.
                *decision = Decision::Uncertain;
                Err(RuntimeError::Overloaded)
            }
            Err(error) => {
                *decision = Decision::Uncertain;
                Err(error)
            }
        }
    }

    fn rejected(&self) -> CellProposalRejection {
        CellProposalRejection {
            submission: self.submission.clone(),
        }
    }

    /// Only a never-attempted preparation may be cancelled locally. The same
    /// lock serializes the seal with every delayed or currently entering clone.
    pub(crate) fn cancel_before_submission(
        &self,
    ) -> Result<Option<CellProposalRejection>, RuntimeError> {
        let mut decision = self
            .submission
            .decision
            .lock()
            .map_err(|_| RuntimeError::Protocol("submission state poisoned".into()))?;
        if matches!(*decision, Decision::Open) {
            *decision = Decision::Rejected;
        }
        if matches!(*decision, Decision::Rejected) {
            self.release_log_reservation()?;
        }
        Ok(matches!(*decision, Decision::Rejected).then(|| self.rejected()))
    }

    /// Recover a lost rejection response without asking a closed or replaced
    /// runtime. Open, entering, uncertain and accepted attempts never yield a
    /// rejection proof without an explicit seal of a never-attempted preparation.
    pub fn rejection(&self) -> Result<Option<CellProposalRejection>, RuntimeError> {
        let decision = self
            .submission
            .decision
            .lock()
            .map_err(|_| RuntimeError::Protocol("submission state poisoned".into()))?;
        Ok(matches!(*decision, Decision::Rejected).then(|| self.rejected()))
    }

    pub(crate) fn matches_rejection(&self, rejection: &CellProposalRejection) -> bool {
        Arc::ptr_eq(&self.submission, &rejection.submission)
    }
}

#[cfg(test)]
#[path = "submission_tests.rs"]
mod tests;

impl CellProposalRejection {
    pub(crate) fn belongs_to_engine(&self, engine: &Arc<()>) -> bool {
        Arc::ptr_eq(engine, &self.submission.engine)
    }
}
