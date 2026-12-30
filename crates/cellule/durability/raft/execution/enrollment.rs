// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Disposable SQLite initialization under a physical group's leader fence.

use super::cell::authority_failure;
use super::*;
use crate::application::consensus::group_protocol::{
    CellGroupEntry, GroupCommand, GroupEntryBinding, GroupEntryLimits, GroupLtx,
};
use crate::raft::cell_groups::{
    cell_image_history_digest, CellEnrollmentAuthority, CellEnrollmentState, EnrollmentRecord,
};
use crate::raft::completion::RuntimeError;

pub struct CellEnrollmentAttempt {
    pub creation: ProposalId,
    pub preview: ImageId,
    pub inputs: CommandInputs,
}

pub enum CellEnrollmentResolution {
    Committed(Box<EnrollmentRecord>),
    NotCommitted,
    Conflict,
}

struct Pending {
    log_reservation: std::sync::Arc<crate::raft::cell_groups::log_retention::LogReservation>,
    record: EnrollmentRecord,
    _preview: Preview,
    _prepared_image: std::sync::Arc<super::CellPreparedImage>,
    submitted: bool,
}

pub struct CellPrivateEnrollment {
    options: Options,
    authority: CellEnrollmentAuthority,
    working: Option<WorkingImage>,
    pending: Option<Pending>,
    staged: bool,
    lock: PrivateLock,
}

impl CellPrivateEnrollment {
    pub fn open(
        options: PrivateOptions,
        authority: CellEnrollmentAuthority,
    ) -> Result<Self, ExecutionError> {
        Self::open_image(options.into(), authority)
    }

    pub fn open_rooted(
        options: RootPrivateOptions,
        authority: CellEnrollmentAuthority,
    ) -> Result<Self, ExecutionError> {
        Self::open_rooted_with_apply_limits(options, authority, None)
    }

    pub(crate) fn open_rooted_with_apply_limits(
        options: RootPrivateOptions,
        authority: CellEnrollmentAuthority,
        limits: Option<cellule_ltx::apply::ApplyLimits>,
    ) -> Result<Self, ExecutionError> {
        Self::open_image(Options::rooted(options, limits), authority)
    }

    fn open_image(
        options: Options,
        authority: CellEnrollmentAuthority,
    ) -> Result<Self, ExecutionError> {
        options.limits.validate()?;
        options.images.validate_workspace(options.limits)?;
        authority.check().map_err(authority_failure)?;
        if authority.state().record().is_some()
            || authority.state().route().schema_digest != options.application_digest
        {
            return Err(ExecutionError::Invalid("initialization binding"));
        }
        let filesystem = options.host.filesystem();
        options.prepare_cell_scratch()?;
        let lock = PrivateLock {
            _lock: filesystem
                .lock_file(&options.directory.join("working.lock"))
                .map_err(storage)?,
            _workspace: options.images.workspace().cloned(),
        };
        let working = match WorkingImage::open(
            &options,
            None,
            cell_image_history_digest(authority.state().cell()),
        ) {
            Ok(working) => working,
            Err(error) => {
                options.discard_cell_scratch().map_err(storage)?;
                return Err(storage(error));
            }
        };
        if let Err(error) = authority.check() {
            working.close_cell(&options).map_err(storage)?;
            return Err(authority_failure(error));
        }
        Ok(Self {
            options,
            authority,
            working: Some(working),
            pending: None,
            staged: false,
            lock,
        })
    }

    /// Run once on the admitted blocking worker. Followers consume the encoded
    /// initial LTX image and never execute the initializer.
    pub fn prepare(
        &mut self,
        attempt: CellEnrollmentAttempt,
        initialize: impl FnOnce(&CommandTransaction<'_>) -> anyhow::Result<()>,
    ) -> Result<CellPreparedCommand, ExecutionError> {
        if self.staged {
            return Err(ExecutionError::Busy);
        }
        self.authority.check().map_err(authority_failure)?;
        let log_reservation = self
            .authority
            .state()
            .reserve_log(self.options.limits.envelope)
            .map_err(authority_failure)?;
        self.staged = true;
        let working = self
            .working
            .as_mut()
            .ok_or(ExecutionError::RebuildRequired)?;
        working.begin_mutation();
        working
            .database_mut()
            .transaction(attempt.inputs, initialize)
            .map_err(private_failure)?;
        let update = working
            .capture_initial(&self.options)
            .map_err(private_failure)?;
        let state = self.authority.state();
        let route = state.route();
        let entry = CellGroupEntry {
            binding: GroupEntryBinding {
                group: route.history,
                route_epoch: route.epoch,
                birth_digest: route.birth_digest,
                schema_digest: route.schema_digest,
                proposal: attempt.creation,
            },
            command: GroupCommand::Enroll {
                cell: state.cell().clone(),
                image: update.result,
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
            },
        };
        let bytes = entry
            .encode(
                route,
                GroupEntryLimits {
                    envelope: self.options.limits.envelope,
                    ..Default::default()
                },
            )
            .map_err(ExecutionError::Protocol)?;
        let record = EnrollmentRecord::new(
            state.cell().clone(),
            attempt.creation,
            route.schema_digest,
            update.result.into(),
        )
        .map_err(storage)?;
        let preview_id = super::images::cell_preview_id(state.cell(), 1, &update, attempt.preview)?;
        let preview = self
            .options
            .images
            .preview_initial(
                &self.options,
                preview_id,
                &update,
                cell_image_history_digest(state.cell()),
            )
            .map_err(storage)?;
        self.authority.check().map_err(authority_failure)?;
        log_reservation
            .encoded(bytes.len())
            .map_err(|error| authority_failure(error.into()))?;
        let preparation = super::CellPreparedImage::new(
            state.engine_owner().clone(),
            state.route().history,
            state.term(),
            &bytes,
            &preview,
            self.options
                .images
                .preparation_limits(&self.options)
                .map_err(storage)?,
        );
        self.pending = Some(Pending {
            log_reservation: log_reservation.clone(),
            record,
            _preview: preview,
            _prepared_image: preparation.clone(),
            submitted: false,
        });
        Ok(CellPreparedCommand::new(
            bytes,
            attempt.creation,
            state.term(),
            state.route().history,
            state.engine_owner().clone(),
        )
        .with_log_reservation(log_reservation)
        .with_prepared_image(&preparation))
    }

    pub fn mark_submitted(&mut self, creation: ProposalId) -> Result<(), ExecutionError> {
        self.authority.check().map_err(authority_failure)?;
        let pending = self.pending.as_mut().ok_or(ExecutionError::Uncertain)?;
        if pending.record.creation() != creation || pending.submitted {
            return Err(ExecutionError::Invalid("enrollment submission"));
        }
        pending.submitted = true;
        Ok(())
    }

    /// The immutable creation record survives later cell mutations and original
    /// log compaction. Absence/conflict retires an old producer only behind a
    /// strictly newer applied term. No callback or initial-image replay occurs.
    /// A stale applied observation retains the producer for fresh resolution.
    pub fn resolve(
        &mut self,
        creation: ProposalId,
        state: CellEnrollmentState,
    ) -> Result<CellEnrollmentResolution, ExecutionError> {
        let pending = self.pending.as_ref().ok_or(ExecutionError::Uncertain)?;
        if pending.record.creation() != creation || !self.authority.state().same_binding(&state) {
            return Err(ExecutionError::Invalid("enrollment resolution binding"));
        }
        // Apply can advance after this observation is queued for SQL resolution.
        // Retain the producer for fresh proof; a stale observation does not
        // establish that the shared SQL worker lost its reply.
        state.check().map_err(|error| match error {
            RuntimeError::NotReady => ExecutionError::Uncertain,
            error => authority_failure(error),
        })?;
        let outcome = match state.record() {
            Some(record) if record == &pending.record => {
                CellEnrollmentResolution::Committed(Box::new(record.clone()))
            }
            _ if state.term() <= self.authority.state().term() => {
                return Err(ExecutionError::Uncertain)
            }
            Some(_) => CellEnrollmentResolution::Conflict,
            None => CellEnrollmentResolution::NotCommitted,
        };
        // A terminal owner observation resolves this disposable preview. Its
        // live pin still protects physical work until pending is dropped; the
        // independently applied image owns every durable serving reference.
        self.options
            .images
            .retire(&pending._preview)
            .map_err(storage)?;
        pending
            .log_reservation
            .release()
            .map_err(|error| authority_failure(error.into()))?;
        self.pending = None;
        Ok(outcome)
    }

    pub fn close(mut self) -> Result<(), ExecutionError> {
        let store = self.options.images.root_store().cloned();
        if let Some(working) = self.working.take() {
            working.close_cell(&self.options).map_err(storage)?;
        }
        drop(self.options);
        drop(self.lock);
        if let Some(store) = store {
            if store.usage().map_err(storage)?.quarantined {
                return Err(storage(cellule_ltx::internal::StoreError::Quarantined));
            }
        }
        Ok(())
    }
}
