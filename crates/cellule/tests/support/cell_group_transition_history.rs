// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Replay public receipts and physical writer observations at stable transition cuts.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

pub(super) const PHASES: &[TransitionPhase] = &[
    TransitionPhase::Planned,
    TransitionPhase::Prepared,
    TransitionPhase::SealAuthorized,
    TransitionPhase::Sealed,
    TransitionPhase::Installed,
    TransitionPhase::Archived,
    TransitionPhase::Published,
    TransitionPhase::Active,
    TransitionPhase::Retired,
];

#[derive(Clone)]
pub(super) struct Probe {
    pub cell: CellHistory,
    pub parent: GroupHistory,
    pub child: GroupHistory,
    pub writers: Vec<(GroupHistory, NodeIdentity)>,
    pub mutation: Option<Mutation>,
}

#[derive(Clone)]
pub(super) struct Mutation {
    pub requested: CommandId,
    pub receipt: CommandReceipt,
    pub replay: CommandReceipt,
    pub before: QueryResult,
    pub before_retry: QueryResult,
    pub after_retry: QueryResult,
}

#[derive(Clone)]
pub(super) struct Cut {
    pub phase: TransitionPhase,
    pub cells: Vec<Probe>,
    pub foreign_token_refusals: Vec<CellHistory>,
}

pub(super) fn writable_group(
    phase: TransitionPhase,
    parent: GroupHistory,
    child: GroupHistory,
) -> Option<GroupHistory> {
    match phase {
        TransitionPhase::Planned | TransitionPhase::Prepared | TransitionPhase::SealAuthorized => {
            Some(parent)
        }
        TransitionPhase::Active | TransitionPhase::Retired => Some(child),
        _ => None,
    }
}

fn expected_value(phase: TransitionPhase, ordinal: usize) -> Option<i64> {
    let values = match phase {
        TransitionPhase::Planned => [7, 11],
        TransitionPhase::Prepared => [9, 11],
        TransitionPhase::SealAuthorized => [10, 11],
        TransitionPhase::Active => [11, 12],
        // The child-archive closure reopens each promoted child and applies
        // one additional public Add before the Retired observation.
        TransitionPhase::Retired => [12, 13],
        _ => return None,
    };
    values.get(ordinal).copied()
}

pub(super) fn verify(cuts: &[Cut]) -> Result<()> {
    ensure!(
        cuts.iter().map(|cut| cut.phase).eq(PHASES.iter().copied()),
        "incomplete or reordered transition history"
    );

    let mut latest = BTreeMap::new();
    let mut commands = BTreeSet::new();
    for cut in cuts {
        ensure!(
            cut.cells.len() == 2,
            "incomplete interleaved cell population"
        );
        for (ordinal, probe) in cut.cells.iter().enumerate() {
            let cell = &probe.cell;
            let initial = &cuts[0].cells[ordinal];
            ensure!(
                *cell == initial.cell
                    && probe.parent == initial.parent
                    && probe.child == initial.child,
                "cell or group identity changed during the transition history"
            );
            ensure!(
                cell.cell.as_str() == format!("Counter:cold-{ordinal}")
                    && probe.parent != probe.child
                    && probe.parent.same_namespace(cell)
                    && probe.child.same_namespace(cell),
                "probe substituted a cell or group history"
            );
            let expected = writable_group(cut.phase, probe.parent, probe.child);
            ensure!(
                probe
                    .writers
                    .iter()
                    .map(|(history, _)| *history)
                    .eq(expected),
                "missing or overlapping writable owners at {:?} for {:?}: {:?}",
                cut.phase,
                cell.cell,
                probe.writers
            );
            let (Some((group, node)), Some(write), Some(value)) = (
                probe.writers.first(),
                &probe.mutation,
                expected_value(cut.phase, ordinal),
            ) else {
                ensure!(
                    expected.is_none() && probe.mutation.is_none(),
                    "missing write witness"
                );
                continue;
            };
            let value = value.to_be_bytes();
            ensure!(
                [&write.before, &write.before_retry, &write.after_retry]
                    .into_iter()
                    .all(|read| read.served_by_node == *node && read.version.history == *cell)
                    && write.receipt.version.history == *cell
                    && write.replay.version.history == *cell,
                "write or read borrowed another cell version"
            );
            ensure!(
                write.receipt.result == value
                    && write.before.result == value
                    && write.before_retry.result == value
                    && write.after_retry.result == value,
                "write or read lost an acknowledged cell value at {:?} for {}: expected {value:?}, before {:?}, receipt {:?}, before retry {:?}, after retry {:?}",
                cut.phase,
                cell.cell.as_str(),
                write.before.result,
                write.receipt.result,
                write.before_retry.result,
                write.after_retry.result
            );
            if let Some(previous) = latest.get(cell.cell.as_str()) {
                ensure!(
                    write.before.version.covers(previous)?,
                    "new owner lost an earlier acknowledged cell version"
                );
            }
            ensure!(
                write.receipt.id == write.requested
                    && write.receipt.witness.group == *group
                    && write.receipt.durability >= Durability::Quorum
                    && commands.insert((
                        cell.cell.as_str(),
                        write.requested.client,
                        write.requested.sequence()
                    ))
                    && write.receipt.version.sequence
                        == write.before.version.sequence.checked_next()?
                    && write.before_retry.version == write.receipt.version,
                "original mutation lacks an exact receipt or its observed version"
            );
            ensure!(
                write.replay.id == write.requested
                    && write.replay.result == write.receipt.result
                    && write.replay.durability == write.receipt.durability
                    && write.replay.witness == write.receipt.witness
                    && write.replay.version == write.receipt.version
                    && write.after_retry.version == write.before_retry.version,
                "duplicate retry changed its receipt or advanced the logical cell"
            );
            latest.insert(cell.cell.as_str(), write.after_retry.version.clone());
        }
        ensure!(
            cut.foreign_token_refusals.iter().eq(cut
                .cells
                .iter()
                .filter(|probe| !probe.writers.is_empty())
                .map(|probe| &probe.cell)),
            "missing typed foreign version token refusal"
        );
    }
    ensure!(latest.len() == 2, "missing terminal cell versions");
    Ok(())
}

pub(super) fn refuse_corruption(cuts: &[Cut]) -> Result<()> {
    // Mutate the successful physical/SDK record exactly once for each control.
    // The ordinary verification path must reject each independent alteration.
    let mut changed = cuts.to_vec();
    changed.remove(3);
    refuse(&changed, "incomplete or reordered transition history")?;

    let mut changed = cuts.to_vec();
    let borrowed = changed[0].cells[1]
        .mutation
        .as_ref()
        .context("second cell")?;
    let version = borrowed.after_retry.version.clone();
    first_mutation(&mut changed)?.after_retry.version = version;
    refuse(&changed, "borrowed another cell version")?;

    let mut changed = cuts.to_vec();
    first_mutation(&mut changed)?.after_retry.result.clear();
    refuse(&changed, "lost an acknowledged cell value")?;

    let mut changed = cuts.to_vec();
    let write = first_mutation(&mut changed)?;
    write.before_retry.version = write.before.version.clone();
    write.after_retry.version = write.receipt.version.clone();
    refuse(&changed, "lacks an exact receipt")?;

    let mut changed = cuts.to_vec();
    let write = first_mutation(&mut changed)?;
    write.receipt.version.sequence = write.receipt.version.sequence.checked_next()?;
    write.replay.version = write.receipt.version.clone();
    write.before_retry.version = write.receipt.version.clone();
    write.after_retry.version = write.receipt.version.clone();
    refuse(&changed, "lacks an exact receipt")?;

    let mut changed = cuts.to_vec();
    let write = first_mutation(&mut changed)?;
    write.after_retry.version.sequence = write.before_retry.version.sequence.checked_next()?;
    refuse(&changed, "duplicate retry changed its receipt or advanced")?;

    let mut changed = cuts.to_vec();
    let probe = &mut changed[0].cells[0];
    probe.writers.push((probe.child, probe.writers[0].1));
    refuse(&changed, "overlapping writable owners")?;

    let mut changed = cuts.to_vec();
    changed[0].cells.clear();
    refuse(&changed, "incomplete interleaved cell population")?;

    let mut changed = cuts.to_vec();
    changed[0].foreign_token_refusals.pop();
    refuse(&changed, "missing typed foreign version token refusal")
}

fn first_mutation(cuts: &mut [Cut]) -> Result<&mut Mutation> {
    cuts[0].cells[0]
        .mutation
        .as_mut()
        .context("first cell mutation")
}

fn refuse(cuts: &[Cut], expected: &str) -> Result<()> {
    let error = verify(cuts).expect_err("corrupt history must refuse");
    ensure!(
        error.to_string().contains(expected),
        "history refused for the wrong reason: {error}"
    );
    Ok(())
}
