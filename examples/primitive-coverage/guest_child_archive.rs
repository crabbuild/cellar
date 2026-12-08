// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Independently verify the dropped child's retained receipt in a held archive.
use super::{restore_cell, ArchiveCell, ArchiveLocation, Publication};
use crate::{
    configuration::{Config, Namespace},
    guest_binding_receipt, guest_named_receipt as named, guest_sql_receipt as sql,
    guest_sql_reply_loss::{Cells, Probe},
};
use anyhow::{ensure, Context as _, Result};
use cellar::raft_verification::cell_groups::{
    cell_image_history_digest, CellManifestLeaf, GroupManifest,
};
use cellar::{
    sdk::consensus::CellReceiptRequest, sdk::consensus::Durability, sdk::consensus::RaftCells,
    sdk::ExecutionDomain, sql_reply_loss_probe::verify_archive_receipt,
    sql_reply_loss_probe::ArchiveWitness,
};
use serde::Serialize;
use sha2::{Digest, Sha256};

#[derive(Serialize)]
pub(crate) struct ChildEvidence {
    slot: usize,
    history: String,
    cell: String,
    cell_incarnation: String,
    cell_sequence: u64,
    cell_proposal: [u8; 16],
    index: u64,
    term: u64,
    membership_revision: u64,
    manifest_sha256: [u8; 32],
    image: &'static str,
    cells: u32,
    client: String,
    sequence: u64,
    result_sha256: String,
    request_sha256: [u8; 32],
    target_history_sha256: [u8; 32],
}

pub(crate) async fn observe_child(
    domain: &ExecutionDomain,
    config: &Config,
    service: &RaftCells,
    location: &ArchiveLocation,
    cells: Cells<'_>,
    probe: Probe,
    dropped: ArchiveWitness,
) -> Result<ChildEvidence> {
    ensure!(config.durability()? == Durability::S3);
    let source = guest_binding_receipt::source_history(service, cells.source.clone())
        .await?
        .context("archive child source has no history")?;
    let (target, operation) = match probe {
        Probe::Sql => (sql::target_history(service).await?, "__sqlQuery"),
        Probe::NamedBuffered | Probe::NamedStream => {
            let cell = cells
                .named_target
                .context("archive child has no named target")?;
            (
                named::target_history(service, cell.clone()).await?,
                "__cellar_fetch",
            )
        }
    };
    let (id, input) = probe.child_request(&source)?;
    let request = CellReceiptRequest {
        id,
        contract: service.cell(target.clone())?.contract(operation)?,
        input,
        durability: Durability::S3,
    };
    let path = location.directory.join("child");
    let cell = target.cell.clone();
    let selection = ArchiveCell {
        namespace: Namespace::Sql,
        path: &path,
        cell: &cell,
        selection: Publication::CoveringArchive,
    };
    let slot = config.slot;
    restore_cell(
        domain,
        config,
        service,
        selection,
        move |marker, leaf, image, database| {
            ensure!(
                leaf.version.history == target,
                "archive child has a different target"
            );
            let manifest_sha256 = require_dropped_cut(marker, leaf, &dropped)?;
            let cell_sequence = leaf.version.sequence.get();
            let result = verify_archive_receipt(database, request, cell_sequence, &dropped)?;
            let history = marker.route().history;
            Ok(ChildEvidence {
                slot,
                history: format!(
                    "sql/{}/{}",
                    hex::encode(history.group.bytes()),
                    hex::encode(history.incarnation.bytes())
                ),
                cell: target.cell.as_str().to_owned(),
                cell_incarnation: hex::encode(target.incarnation.bytes()),
                cell_sequence,
                cell_proposal: leaf.witness.proposal.bytes(),
                index: marker.position().index.get(),
                term: marker.position().term.get(),
                membership_revision: marker.membership_revision(),
                manifest_sha256,
                image,
                cells: marker.root().cells(),
                client: hex::encode(id.client.bytes()),
                sequence: id.sequence(),
                result_sha256: hex::encode(result),
                request_sha256: dropped.request_sha256,
                target_history_sha256: dropped.target_history_sha256,
            })
        },
    )
    .await
}

fn require_dropped_cut(
    marker: &GroupManifest,
    leaf: &CellManifestLeaf,
    dropped: &ArchiveWitness,
) -> Result<[u8; 32]> {
    let position = marker.position();
    let digest = Sha256::digest(serde_json::to_vec(marker)?).into();
    ensure!(
        dropped.covered_index > 0
            && dropped.covered_term > 0
            && dropped.archive_index >= dropped.covered_index
            && dropped.archive_term >= dropped.covered_term
            && dropped.cell_sequence > 0
            && marker.membership_revision() == dropped.membership_revision
            && position.index.get() >= dropped.archive_index
            && position.term.get() >= dropped.archive_term
            && (position.index.get() != dropped.archive_index
                || (position.term.get() == dropped.archive_term
                    && digest == dropped.manifest_sha256)),
        "archive observation does not cover the held drop cut"
    );
    let sequence = leaf.version.sequence.get();
    ensure!(
        cell_image_history_digest(&leaf.version.history) == dropped.target_history_sha256
            && leaf.witness.group == marker.route().history
            && sequence >= dropped.cell_sequence
            && (sequence != dropped.cell_sequence
                || (leaf.witness.position.index.get() == dropped.covered_index
                    && leaf.witness.position.term.get() == dropped.covered_term
                    && leaf.witness.proposal.bytes() == dropped.cell_proposal)),
        "archive observation does not cover the dropped cell decision"
    );
    Ok(digest)
}
