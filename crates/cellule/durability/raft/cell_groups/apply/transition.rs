// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Physical transitions shared by live committed apply and archive data replay.
//! This module supplies preparation, never a persistence ticket or serving right.
use super::super::root::PreparedCellUpdate;
use super::*;
use crate::application::consensus::group_protocol::{CellGroupEntry, GroupCommand};
use crate::raft::member_state::GroupMembership;
use cellule_logic::cell_group::CommitWitness;
use raft::prelude::{ConfState, Entry};
use sha2::{Digest, Sha256};

impl Storage {
    pub(in crate::raft::cell_groups) fn prepare_entry(
        &mut self,
        base: &PreparedGroupManifest,
        entry: &Entry,
        configuration: Option<(&ConfState, &GroupMembership)>,
        verify_existing: bool,
    ) -> Result<PreparedGroupManifest, ExecutionError> {
        self.prepare_entry_with_image(
            base,
            entry,
            configuration,
            verify_existing,
            None,
            ApplyObservations::default(),
        )
    }

    pub(in crate::raft::cell_groups) fn prepare_entry_with_image(
        &mut self,
        base: &PreparedGroupManifest,
        entry: &Entry,
        configuration: Option<(&ConfState, &GroupMembership)>,
        verify_existing: bool,
        prepared_image: Option<&crate::raft::execution::CellPreparedImage>,
        observations: ApplyObservations<'_>,
    ) -> Result<PreparedGroupManifest, ExecutionError> {
        if verify_existing && prepared_image.is_some() {
            return Err(ExecutionError::Invalid(
                "recovery cannot reuse a local preparation",
            ));
        }
        if entry.get_entry_type() == ::raft::prelude::EntryType::EntryConfChangeV2 {
            let (conf, membership) = configuration.ok_or(ExecutionError::Invalid(
                "configuration replay state missing",
            ))?;
            return self
                .tree
                .prepare_membership(&self.pages, base, entry, conf, membership)
                .map_err(storage);
        }
        // Check page owner and contiguous prefix before any image allocation/I/O.
        let unchanged = self
            .tree
            .prepare_unchanged(&self.pages, base, entry_position(entry))
            .map_err(storage)?;
        if entry.data.is_empty() {
            return Ok(unchanged);
        }
        let decoded = CellGroupEntry::decode(&entry.data, base.marker().route(), self.limits)
            .map_err(storage)?;
        if let GroupCommand::Activate {
            transition,
            publication,
            manifest,
        } = decoded.command
        {
            if decoded.binding.proposal.bytes() != transition.bytes() {
                return Err(ExecutionError::Invalid("activation proposal binding"));
            }
            let mut next = unchanged;
            next.marker
                .activate(transition, publication, manifest)
                .map_err(storage)?;
            return Ok(next);
        }
        if let GroupCommand::Seal {
            transition,
            authorization,
            ..
        } = decoded.command
        {
            if decoded.binding.proposal.bytes() != transition.bytes() {
                return Err(ExecutionError::Invalid("source seal proposal binding"));
            }
            let mut next = unchanged;
            next.marker
                .seal_source(
                    transition,
                    authorization,
                    Sha256::digest(&entry.data).into(),
                )
                .map_err(storage)?;
            return Ok(next);
        }
        if let GroupCommand::Retire {
            transition,
            publication,
        } = decoded.command
        {
            if decoded.binding.proposal.bytes() != transition.bytes() {
                return Err(ExecutionError::Invalid(
                    "source retirement proposal binding",
                ));
            }
            let mut next = unchanged;
            next.marker
                .retire_source(transition, publication)
                .map_err(storage)?;
            return Ok(next);
        }
        if let GroupCommand::PreparePark {
            generation,
            term,
            membership,
        } = decoded.command
        {
            let mut next = unchanged;
            next.marker
                .prepare_park(generation, term, membership)
                .map_err(storage)?;
            return Ok(next);
        }
        if !base.marker().is_active() {
            return Err(ExecutionError::Invalid("group is not active"));
        }
        let update = self.prepare_cell_update(
            base,
            entry,
            decoded,
            verify_existing,
            prepared_image,
            observations,
        )?;
        let Some(update) = update else {
            return Ok(unchanged);
        };
        self.finish_cell_update(base, update, observations)
    }

    pub(super) fn finish_cell_update(
        &mut self,
        base: &PreparedGroupManifest,
        update: PreparedCellUpdate,
        observations: ApplyObservations<'_>,
    ) -> Result<PreparedGroupManifest, ExecutionError> {
        observations.measure(
            crate::raft::performance::Operation::SqlManifestPrepare,
            || {
                self.tree
                    .prepare_update(
                        &mut self.pages,
                        base,
                        update.leaf,
                        update.expected.as_ref(),
                        update.image,
                    )
                    .map_err(storage)
            },
        )
    }

    pub(super) fn prepare_cell_update(
        &self,
        base: &PreparedGroupManifest,
        entry: &Entry,
        decoded: CellGroupEntry<'_>,
        verify_existing: bool,
        prepared_image: Option<&crate::raft::execution::CellPreparedImage>,
        observations: ApplyObservations<'_>,
    ) -> Result<Option<PreparedCellUpdate>, ExecutionError> {
        if !base.marker().is_active() {
            return Err(ExecutionError::Invalid("group is not active"));
        }
        let witness = CommitWitness {
            group: base.marker().route().history,
            position: entry_position(entry),
            proposal: decoded.binding.proposal,
        };
        let next = match decoded.command {
            GroupCommand::Enroll { cell, image, files } => {
                let decision = decide_enrollment(
                    self.tree.route(),
                    EnrollmentPhase::Active,
                    &entry.data,
                    base.pin_cell(&cell.cell).map(|(leaf, _)| &leaf.enrollment),
                    self.limits,
                );
                match decision {
                    Ok(EnrollmentDecision::Existing(_)) | Err(EnrollmentError::Conflict) => None,
                    Ok(EnrollmentDecision::Propose(record)) => {
                        let prepared = self.images.prepare_with_image(
                            images::ImageApply {
                                cell: &cell,
                                sequence: 1,
                                schema: self.tree.route().schema_digest,
                                base: None,
                                image,
                                files: &files,
                                max_effect_rows: self.max_effect_rows,
                                observations,
                                deferred: self.deferred,
                            },
                            verify_existing,
                            prepared_image,
                        )?;
                        let leaf = CellManifestLeaf {
                            enrollment: record,
                            version: cellule_logic::cell_group::CellVersion {
                                history: cell,
                                sequence: cellule_logic::cell_group::MutationSequence::new(1)
                                    .map_err(storage)?,
                                image: image.into(),
                            },
                            geometry: prepared.geometry,
                            last_mutation: entry_position(entry),
                            witness,
                            effects: prepared.effects,
                        };
                        Some(PreparedCellUpdate {
                            leaf,
                            expected: None,
                            image: prepared.pin,
                        })
                    }
                    Err(error) => return Err(storage(error)),
                }
            }
            GroupCommand::Mutation(mutation) => {
                let (old, image_base) = base
                    .pin_cell(&mutation.cell.cell)
                    .ok_or(ExecutionError::Invalid("apply cell missing"))?;
                mutation.check_base(&old.version).map_err(storage)?;
                let prepared = self.images.prepare_with_image(
                    images::ImageApply {
                        cell: &mutation.cell,
                        sequence: mutation.sequence.get(),
                        schema: self.tree.route().schema_digest,
                        base: Some(&image_base),
                        image: mutation.result,
                        files: &mutation.files,
                        max_effect_rows: self.max_effect_rows,
                        observations,
                        deferred: self.deferred,
                    },
                    verify_existing,
                    prepared_image,
                )?;
                if prepared.effects != mutation.effects {
                    return Err(ExecutionError::Invalid("mutation effect summary"));
                }
                let leaf = CellManifestLeaf {
                    enrollment: old.enrollment.clone(),
                    version: cellule_logic::cell_group::CellVersion {
                        history: mutation.cell,
                        sequence: mutation.sequence,
                        image: mutation.result.into(),
                    },
                    geometry: prepared.geometry,
                    last_mutation: entry_position(entry),
                    witness,
                    effects: prepared.effects,
                };
                Some(PreparedCellUpdate {
                    leaf,
                    expected: Some(old.version.clone()),
                    image: prepared.pin,
                })
            }
            _ => {
                return Err(ExecutionError::Invalid(
                    "unsupported group apply administration",
                ));
            }
        };
        Ok(next)
    }
}
