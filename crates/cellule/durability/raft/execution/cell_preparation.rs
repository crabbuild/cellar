// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Captured immutable input can be verified off the SQLite owner. Completing
//! physical preparation grants no proposal, serving or acknowledgement authority.

use super::*;
use std::sync::Arc;

pub(crate) struct CellPrivatePreparation {
    options: Options,
    base: crate::raft::cell_groups::CellImagePin,
    update: crate::raft::working::CapturedUpdate,
    /// Capture already proved these files, and every replica of this group
    /// writes the image from the committed entry when a stored root needs it.
    settled: bool,
    preview_id: ImageId,
    history: [u8; 32],
    attempt: CommandAttempt,
    result: CellVersion,
    bytes: Vec<u8>,
    group: cellule_logic::cell_group::GroupHistory,
    term: Term,
    engine: Arc<()>,
    log_reservation: Arc<crate::raft::cell_groups::log_retention::LogReservation>,
    stamp: Arc<()>,
    rpc_step: Option<u64>,
    rpc_prior_steps: u64,
    receipt_settlement: Option<ReceiptSettlement>,
}

pub(crate) enum CellStageCapture {
    Captured(Box<CellPrivatePreparation>),
    Duplicate(Box<CellCommittedReceipt>),
}

pub(crate) struct CellPrivatePrepared {
    input: Option<Arc<CellPrivatePreparation>>,
    preview: Option<Preview>,
}

impl CellPrivatePrepared {
    /// A prepared image has not been submitted. Release its private retention
    /// on cancellation while keeping the pin through physical settlement.
    pub(crate) fn discard(mut self) -> Result<(), ExecutionError> {
        self.retire()
    }

    pub(crate) fn checked(self, check: Result<(), ExecutionError>) -> Result<Self, ExecutionError> {
        match check {
            Ok(()) => Ok(self),
            Err(error) => {
                self.discard()?;
                Err(error)
            }
        }
    }

    fn retire(&mut self) -> Result<(), ExecutionError> {
        if let Some(preview) = &self.preview {
            self.input
                .as_ref()
                .expect("owned private preparation")
                .options
                .images
                .retire(preview)
                .map_err(storage)?;
            self.preview = None;
        }
        Ok(())
    }
}

impl Drop for CellPrivatePrepared {
    fn drop(&mut self) {
        if let Err(error) = self.retire() {
            tracing::error!(%error, "failed to retire unadopted private image");
        }
    }
}

impl CellPrivatePreparation {
    pub(super) fn receipt_settlement(mut self, settlement: ReceiptSettlement) -> Self {
        self.receipt_settlement = Some(settlement);
        self
    }

    /// Whether preparation needs no image, and so performs no I/O.
    pub(crate) fn is_settled(&self) -> bool {
        self.settled
    }

    /// No SQLite connection, mutable transaction or reusable Raft authority
    /// crosses this boundary. The SQL owner retains the cell lease and captured bytes.
    pub(crate) fn prepare(self: Arc<Self>) -> Result<CellPrivatePrepared, ExecutionError> {
        if self.settled {
            return Ok(CellPrivatePrepared {
                input: Some(self),
                preview: None,
            });
        }
        let base = self.base.sealed()?;
        let preview = self
            .options
            .images
            .preview_cell(
                &self.options,
                &base,
                self.preview_id,
                &self.update,
                self.history,
            )
            .map_err(|error| {
                // The captured input is immutable and has not been submitted.
                // Keep inventory contention distinct until its physical owner
                // can retry these exact bytes without invoking SQL again.
                if matches!(
                    error.downcast_ref::<cellule_ltx::internal::StoreError>(),
                    Some(cellule_ltx::internal::StoreError::Busy)
                ) {
                    ExecutionError::Storage(error)
                } else {
                    storage(error)
                }
            })?;
        Ok(CellPrivatePrepared {
            input: Some(self),
            preview: Some(preview),
        })
    }

    pub(crate) fn encoded_bytes_len(&self) -> usize {
        self.bytes.len()
    }

    pub(super) fn stamp(&self) -> &Arc<()> {
        &self.stamp
    }

    pub(super) fn checkpoint(mut self, step: u64) -> Self {
        self.rpc_step = Some(step);
        self
    }

    pub(super) fn completed_rpc(mut self, prior_steps: u64) -> Self {
        self.rpc_prior_steps = prior_steps;
        self
    }
}

impl CellPrivateExecutor {
    pub(super) fn complete_capture(
        &mut self,
        captured: CellStageCapture,
    ) -> Result<CellStageOutcome, ExecutionError> {
        match captured {
            CellStageCapture::Duplicate(receipt) => Ok(CellStageOutcome::Duplicate(receipt)),
            CellStageCapture::Captured(input) => {
                let prepared = Arc::new(*input).prepare().map_err(|error| match error {
                    // Synchronous staging has no retained retry owner. Keep
                    // its existing public capacity-refusal contract.
                    ExecutionError::Storage(error) => storage(error),
                    error => error,
                })?;
                self.complete_preparation(prepared)
            }
        }
    }

    pub(super) fn capture_stage_input(
        &mut self,
        attempt: CommandAttempt,
        preparation: StagePreparation,
    ) -> Result<CellPrivatePreparation, ExecutionError> {
        if self.preparing.is_some() || self.pending.is_some() {
            return Err(ExecutionError::Busy);
        }
        let StagePreparation {
            sequence,
            log_reservation,
            ..
        } = preparation;
        let working = self
            .working
            .as_mut()
            .ok_or(ExecutionError::RebuildRequired)?;
        let update = working
            .capture_cell(&self.options, self.authority.image())
            .map_err(private_failure)?;
        if cellule_logic::cell_group::CellImage::from(update.base)
            != self.authority.cell().version.image
        {
            return Err(ExecutionError::Invalid("captured cell base"));
        }
        // Replicas adopt this summary without opening the image. Read it from
        // the exact captured cut, after its nested databases verify. A suspended
        // handler may still hold a read cursor here.
        let captured = working
            .database()
            .committed()
            .ok_or(ExecutionError::RebuildRequired)?;
        crate::storage::raft_facets::verify(captured).map_err(private_failure)?;
        let effects = crate::raft::cell_groups::effect_summary(
            captured,
            self.options.limits.max_effect_rows,
        )?;
        let route = self.authority.route();
        let bytes = CellGroupEntry {
            binding: GroupEntryBinding {
                group: route.history,
                route_epoch: route.epoch,
                birth_digest: route.birth_digest,
                schema_digest: route.schema_digest,
                proposal: attempt.proposal,
            },
            command: GroupCommand::Mutation(GroupMutation {
                cell: self.authority.cell().version.history.clone(),
                sequence,
                base: update.base,
                result: update.result,
                effects,
                files: update
                    .files
                    .iter()
                    .map(|file| GroupLtx {
                        min_txid: file.min_txid,
                        max_txid: file.max_txid,
                        page_count: file.page_count,
                        decoded_bytes: file.decoded_bytes,
                        bytes: &file.bytes,
                    })
                    .collect(),
            }),
        }
        .encode(
            route,
            GroupEntryLimits {
                envelope: self.options.limits.envelope,
                ..Default::default()
            },
        )
        .map_err(ExecutionError::Protocol)?;
        log_reservation
            .encoded(bytes.len())
            .map_err(|error| authority_failure(error.into()))?;
        let preview_id = super::super::images::cell_preview_id(
            &self.authority.cell().version.history,
            sequence.get(),
            &update,
            attempt.preview,
        )?;
        let stamp = Arc::new(());
        self.preparing = Some(PreparationOwner::Local(stamp.clone()));
        Ok(CellPrivatePreparation {
            options: self.options.clone(),
            base: self.authority.image().clone(),
            history: cell_image_history_digest(&self.authority.cell().version.history),
            result: CellVersion {
                history: self.authority.cell().version.history.clone(),
                sequence,
                image: update.result.into(),
            },
            settled: update.proven
                && self.authority.defers_images()
                && self.options.images.admits(&self.options, &update),
            update,
            preview_id,
            attempt,
            bytes,
            group: route.history,
            term: self.authority.term(),
            engine: self.authority.engine_owner().clone(),
            log_reservation,
            stamp,
            rpc_step: None,
            rpc_prior_steps: 0,
            receipt_settlement: None,
        })
    }

    /// After an ordinary command captures owned LTX, SQLite has no more work.
    /// Transfer both scratch pins and the directory lock to joined cleanup.
    /// The base pin, proposal bytes, log reservation and producer stay live.
    pub(crate) fn release_captured_workspace(
        &mut self,
        input: &mut CellPrivatePreparation,
    ) -> Option<CellPrivateCleanup> {
        if self.pending.is_some()
            || input.rpc_step.is_some()
            || input.receipt_settlement.is_some()
            || !matches!(&self.preparing, Some(PreparationOwner::Local(stamp))
                if Arc::ptr_eq(stamp, &input.stamp))
        {
            return None;
        }
        let cleanup = self.take_disposable_workspace()?;
        input.options.images.detach_workspace();
        Some(cleanup)
    }

    /// Only the owning SQL worker may retire a frozen, disposable writer.
    /// Submission and its proposal stay live until exact receipt resolution.
    pub(crate) fn release_submitted_workspace(
        &mut self,
        proposal: ProposalId,
    ) -> Option<CellPrivateCleanup> {
        let pending = self.pending.as_ref()?;
        if !pending.submitted
            || pending.prepared.proposal() != proposal
            || pending.rpc_step.is_some()
            || pending.rpc_prior_steps != 0
            || pending.receipt_settlement.is_some()
            || self.pending_binding_maintenance()
            || self.preparing.is_some()
        {
            return None;
        }
        self.take_disposable_workspace()
    }

    fn take_disposable_workspace(&mut self) -> Option<CellPrivateCleanup> {
        self.options.images.workspace()?;
        let working = self.working.take()?;
        let options = self.options.clone();
        self.options.images.detach_workspace();
        Some(CellPrivateCleanup {
            options: Some(options),
            lock: self.lock.take(),
            closed: working.close_cell_writer().map_err(storage),
            discard: true,
            retirement: None,
        })
    }

    /// A credit may have been returned while verification ran. Only a joined
    /// image with exclusive input ownership can transfer its last scratch pin.
    pub(crate) fn release_prepared_workspace(
        &mut self,
        prepared: &mut CellPrivatePrepared,
    ) -> Option<CellPrivateCleanup> {
        let input = Arc::get_mut(prepared.input.as_mut()?)?;
        self.release_captured_workspace(input)
    }

    /// Only the original live SQL producer may adopt the independently verified
    /// result. Deadline/response cancellation is checked by its owning worker.
    pub(crate) fn complete_preparation(
        &mut self,
        mut prepared: CellPrivatePrepared,
    ) -> Result<CellStageOutcome, ExecutionError> {
        let input = prepared.input.as_ref().expect("owned private preparation");
        let checked = match &self.preparing {
            Some(PreparationOwner::Local(stamp))
                if self.pending.is_none() && Arc::ptr_eq(stamp, &input.stamp) =>
            {
                Ok(())
            }
            _ => Err(ExecutionError::Invalid("private preparation producer")),
        };
        prepared = prepared.checked(checked)?;
        let pending = prepared.into_pending(&self.authority)?;
        let command = pending.prepared.clone();
        self.pending = Some(pending);
        self.preparing = None;
        self.poisoned = false;
        Ok(CellStageOutcome::Prepared(command))
    }
}

impl CellPrivatePrepared {
    pub(super) fn matches_stamp(&self, stamp: &Arc<()>) -> bool {
        self.input
            .as_ref()
            .is_some_and(|input| Arc::ptr_eq(stamp, &input.stamp))
    }

    pub(super) fn into_pending(
        mut self,
        authority: &CellExecutionAuthority,
    ) -> Result<PendingCell, ExecutionError> {
        let input = self.input.as_ref().expect("owned private preparation");
        authority.check().map_err(authority_failure)?;
        if input.group != authority.route().history
            || input.term != authority.term()
            || !Arc::ptr_eq(&input.engine, authority.engine_owner())
        {
            return Err(ExecutionError::Invalid("private preparation authority"));
        }
        if Arc::strong_count(input) != 1 {
            return Err(ExecutionError::Invalid("private preparation still running"));
        }
        // Fallible validation precedes moving the preview out of its retirement
        // guard, so an unsubmitted image is retired on every error path.
        let limits = input
            .options
            .images
            .preparation_limits(&input.options)
            .map_err(storage)?;
        authority.check().map_err(authority_failure)?;
        let input = Arc::try_unwrap(self.input.take().expect("owned private preparation"))
            .unwrap_or_else(|_| unreachable!("joined private preparation"));
        let preview = self.preview.take();
        let image = preview.as_ref().map(|preview| {
            super::super::CellPreparedImage::new(
                input.engine.clone(),
                input.group,
                input.term,
                &input.bytes,
                preview,
                limits,
            )
        });
        let mut command = CellPreparedCommand::new(
            input.bytes,
            input.attempt.proposal,
            input.term,
            input.group,
            input.engine,
        )
        .with_log_reservation(input.log_reservation)
        .after_checkpoints(input.rpc_prior_steps);
        if let Some(image) = &image {
            command = command.with_prepared_image(image);
        }
        Ok(PendingCell {
            prepared: command,
            request: input.attempt.request,
            result: input.result,
            _preview: preview,
            _prepared_image: image,
            submitted: false,
            rpc_step: input.rpc_step,
            rpc_prior_steps: input.rpc_prior_steps,
            receipt_settlement: input.receipt_settlement.clone(),
        })
    }
}
