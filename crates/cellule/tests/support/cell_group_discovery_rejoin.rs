// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exercise the repaired replicas through the authorized command origin.
//! A discovery generation change must never invalidate a committed receipt.

use super::*;

#[derive(Clone, Copy, Debug)]
pub(super) enum Stage {
    Suspended,
    Rejoining,
    Converged,
}

pub(super) struct Checks<'a> {
    pub hosts: &'a [RaftCells],
    pub origin: &'a RaftCells,
    pub obsolete: usize,
    pub histories: [GroupHistory; 2],
    pub seeds: &'a [SeededCells],
    pub named: Option<Arc<AtomicUsize>>,
    pub recovery: Option<&'a service_fleet::benchmark::Recovery>,
    pub incident: Option<&'a interruption::Incident>,
}

impl Checks<'_> {
    pub async fn verify(&self, stage: Stage) -> Result<()> {
        // The named driver sends one call at a time. The first completion
        // could already be in flight. The second must have started here.
        let initial = self.named.as_ref().map(|n| n.load(Ordering::Acquire));
        if let Some(recovery) = self.recovery {
            Box::pin(recovery.verify_services(stage)).await?;
        }
        // The original command and the post-repair write used sequences 1 and 2.
        let sequence = match stage {
            Stage::Suspended => 3,
            Stage::Rejoining => 4,
            Stage::Converged => 5,
        };
        ensure!(self.hosts.len() == 3 && self.seeds.len() == self.histories.len());
        let replacement = &self.hosts[2];
        for (group, (&history, seed)) in self.histories.iter().zip(self.seeds).enumerate() {
            ensure!(seed.cells.len() == 2 && seed.receipts.len() == 2);
            let mut writes = Vec::new();
            for (i, (cell, original)) in seed.cells.iter().zip(&seed.receipts).enumerate() {
                let handle = self.origin.cell(cell.clone())?;
                let id = CommandId::new(original.id.client, sequence)?;
                let until = u64::try_from(crate::asyncrt::wall_ms())? + 60_000;
                let receipt = handle
                    .command(
                        &handle.contract("Add")?,
                        1i64.to_be_bytes().to_vec(),
                        CommandOptions::new(id, until),
                    )
                    .await
                    .with_context(|| format!("{stage:?} write group {group} cell {i}"))?;
                let load_writes = self.recovery.map_or(0, |r| r.load_writes(i))
                    + self.incident.map_or(0, |case| case.writes_per_cell(i));
                ensure!(
                    receipt.id == id
                        && receipt.durability == Durability::Quorum
                        && receipt.result == ([7i64, 11][i] + sequence as i64 - 1).to_be_bytes()
                        && receipt.version.history == *cell
                        && receipt.version.sequence.get()
                            == original.version.sequence.get() + load_writes + sequence - 1
                        && receipt.witness.group == history
                        && receipt.witness.position.index > original.witness.position.index
                );
                writes.push((receipt, until));
            }
            // Check a fresh stable majority each time. On the first pass,
            // transfer both groups while every gossip listener is suspended.
            fixture::movement::transfer_to_replacement(self.hosts, self.obsolete, history).await?;
            for (i, (write, until)) in writes.into_iter().enumerate() {
                let handle = replacement.cell(seed.cells[i].clone())?;
                if matches!(stage, Stage::Suspended) && i == 0 {
                    if let Some(recovery) = self.recovery {
                        Box::pin(recovery.replay_load(replacement, &write, group)).await?;
                    }
                }
                if matches!(stage, Stage::Suspended) && i == 1 {
                    if let Some(case) = self.incident {
                        Box::pin(case.replay(replacement, group, &write)).await?;
                    }
                }
                let replay = handle
                    .command(
                        &handle.contract("Add")?,
                        1i64.to_be_bytes().to_vec(),
                        CommandOptions::new(write.id, until),
                    )
                    .await?;
                ensure!(
                    replay.id == write.id
                        && replay.result == write.result
                        && replay.durability == write.durability
                        && replay.version == write.version
                        && replay.witness == write.witness,
                    "{stage:?} replacement changed the stored decision for group {group} cell {i}"
                );
                let invocation = u128::from(sequence) * 100 + (group * 2 + i) as u128;
                let read = handle
                    .query(
                        ProposalId::new(invocation.to_be_bytes())?,
                        &handle.contract("Get")?,
                        Vec::new(),
                        QueryOptions {
                            consistency: QueryConsistency::Linearizable,
                            routing: QueryRouting::Local,
                            ..Default::default()
                        },
                    )
                    .await?;
                ensure!(
                    read.served_by.get() == 4
                        && read.result == write.result
                        && read.version == write.version
                        && read.witness == write.witness
                );
            }
        }
        if let (Some(named), Some(before)) = (&self.named, initial) {
            let after = crate::asyncrt::timeout(TIMEOUT * 3, async {
                loop {
                    let completed = named.load(Ordering::Acquire);
                    if completed >= before + 2 {
                        return completed;
                    }
                    crate::asyncrt::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .with_context(|| format!("{stage:?} named calls stalled at {before}"))?;
            eprintln!("named {stage:?}: completed echoes advanced from {before} to {after}");
        }
        eprintln!("rejoin {stage:?}: verified 4 quorum writes, 4 exact replays and 4 linearizable reads on voter 4 across 2 RF3 groups");
        Ok(())
    }
}
