// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Bounded submission custody spans reservation and physical-job installation.
//! Caller cancellation cannot strand a joined, never-entered reservation.
use super::{hex, journal, session::Reservation, DockerBackend, Job, PhysicalOperation, Request};
use crate::controller::outbound::Configuration;
use crate::{Limits, Operation};
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::containers::{
    ExecutionClaim, ExecutionControllerFailure, ExecutionOperation, ExecutionOperationKind,
    ExecutionOutcome,
};
use std::sync::{atomic::Ordering, Arc};
use tokio::sync::OwnedSemaphorePermit;

/// Capture expiry and charge capacity before dispatching an owned continuation.
/// No journal or Engine work has started when construction returns an error.
pub(super) struct Submission {
    claim: ExecutionClaim,
    operation: ExecutionOperation,
    request: Work,
    deadline: u64,
    capacity: OwnedSemaphorePermit,
    observation: Option<OwnedSemaphorePermit>,
    session: Option<Reservation>,
}

pub(super) enum Work {
    Native(Request),
    Outbound(Configuration),
}

impl DockerBackend {
    pub(super) fn prepare_submission(
        &self,
        claim: ExecutionClaim,
        operation: ExecutionOperation,
        payload: Vec<u8>,
    ) -> Result<Submission> {
        // Capture the receiver's monotonic expiry before admission or disk I/O.
        // Later wall-clock movement can shorten admission, never extend it.
        let remaining = operation
            .expires_unix_ms
            .saturating_sub(u64::try_from(cellule::asyncrt::wall_ms())?);
        ensure!(
            remaining <= self.options.max_operation_ms,
            ExecutionControllerFailure::ConflictingRequest
        );
        let deadline = cellule::asyncrt::mono_ms()
            .checked_add(remaining)
            .context("Docker operation deadline overflow")?;
        ensure!(
            ExecutionOperation::new(
                operation.id,
                operation.kind,
                &payload,
                operation.expires_unix_ms
            )? == operation,
            ExecutionControllerFailure::ConflictingRequest
        );
        let outbound = if operation.kind == ExecutionOperationKind::Configure {
            serde_json::from_slice::<Configuration>(&payload).ok()
        } else {
            None
        };
        let request = if let Some(configuration) = outbound {
            self.options
                .outbound
                .as_ref()
                .ok_or(cellule::sdk::consensus::CommandFailure::UnsupportedCapability)?
                .target(&configuration)?;
            let record = &claim.checkpoint().record;
            ensure!(
                record.intent == cellule::sdk::containers::BindingIntent::Running
                    && record.observation
                        == cellule::sdk::containers::BindingObservation::Confirmed
                    && record.resource_id.is_some(),
                ExecutionControllerFailure::StaleClaim
            );
            Work::Outbound(configuration)
        } else {
            let request = Request::decode(
                &claim,
                &operation,
                &payload,
                &Limits {
                    max_body_bytes: self.options.max_body_bytes,
                },
            )?;
            self.engine.validate(&request)?;
            Work::Native(request)
        };
        // An opening charges its binding's session bound before anything is
        // journaled, so exhausted capacity refuses before any effect. A
        // duplicate of a recorded opening returns its receipt instead.
        let recorded = self.journal.view(|state| {
            Ok(state
                .slots
                .get(&journal::key(&claim))
                .is_some_and(|slot| slot.operations.contains_key(&hex(&operation.id))))
        })?;
        let opens_session = match &request {
            Work::Native(request) => matches!(
                Operation::parse(&request.operation)?,
                Operation::Exec | Operation::Connect | Operation::ConnectWebSocket
            ),
            Work::Outbound(_) => false,
        };
        let session = if opens_session && !recorded {
            Some(self.sessions.reserve(&journal::key(&claim))?)
        } else {
            None
        };
        let observation = if matches!(
            operation.kind,
            ExecutionOperationKind::Inspect | ExecutionOperationKind::Read
        ) {
            Some(
                self.observations
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| ExecutionControllerFailure::Busy)?,
            )
        } else {
            None
        };
        let _capacity = self
            .capacity
            .clone()
            .try_acquire_owned()
            .map_err(|_| ExecutionControllerFailure::Busy)?;
        Ok(Submission {
            claim,
            operation,
            request,
            deadline,
            capacity: _capacity,
            observation,
            session,
        })
    }

    pub(super) async fn submit(
        self: Arc<Self>,
        submission: Submission,
    ) -> Result<ExecutionOutcome> {
        let Submission {
            claim,
            operation,
            request,
            deadline,
            capacity: _capacity,
            observation,
            session,
        } = submission;
        let key = journal::key(&claim);
        let admission = self.admission.resource(&key).await?;
        ensure!(
            !self.closed.load(Ordering::Acquire),
            ExecutionControllerFailure::Unavailable
        );
        self.journal.check(&claim)?;
        let id = hex(&operation.id);
        let existing = self.journal.view(|state| {
            Ok(state
                .slots
                .get(&key)
                .and_then(|slot| slot.operations.get(&id))
                .cloned())
        })?;
        if let Some(existing) = existing {
            ensure!(
                existing.claim == claim && existing.operation == operation,
                ExecutionControllerFailure::ConflictingRequest
            );
            return existing
                .outcome
                .ok_or(ExecutionControllerFailure::UnknownOperation.into());
        }
        ensure!(
            u64::try_from(cellule::asyncrt::wall_ms())? < operation.expires_unix_ms
                && cellule::asyncrt::mono_ms() < deadline,
            ExecutionControllerFailure::UnknownOperation
        );
        let stored = PhysicalOperation {
            claim: claim.clone(),
            operation: operation.clone(),
            outcome: None,
            awaiting_outbound_entry: matches!(&request, Work::Outbound(_)),
        };
        self.update(move |state| {
            // Another binding's physical write may have occupied the writer
            // after the snapshot check. Expiry must not create a new unknown
            // reservation for work that has never entered the Engine.
            ensure!(
                cellule::asyncrt::mono_ms() < deadline
                    && u64::try_from(cellule::asyncrt::wall_ms())?
                        < stored.operation.expires_unix_ms,
                ExecutionControllerFailure::UnknownOperation
            );
            state.reserve(stored)
        })
        .await?;
        let replaced = self
            .jobs
            .lock()
            .map_err(|_| anyhow::anyhow!("Docker job inventory poisoned"))?
            .entry(key.clone())
            .or_default()
            .insert(operation.id, deadline);
        ensure!(
            replaced.is_none(),
            ExecutionControllerFailure::ConflictingRequest
        );
        let job = Job {
            backend: self.clone(),
            key: key.clone(),
            operation: operation.id,
        };
        drop(admission);
        // The job retains admission and the independent journal lock even if
        // its controller RPC disappears. Revocation joins it before successor
        // admission. An error after physical entry leaves the original unknown.
        self.domain
            .spawn(async move {
                let _capacity = _capacity;
                let _observation = observation;
                job.run(claim, operation, request, deadline, session).await
            })?
            .await?
    }
}
