// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Interrupt an admitted replacement at joint consensus. Only the movement
//! evidence source is delayed. Quorum, fencing and settlement run normally.
use super::*;
use cellule::raft::hosting::{
    FleetGroupArchiveVerifier, FleetMovementEvidence, FleetMovementExecutionRequest,
    FleetMovementService, FleetPendingMovement,
};
use service_fleet::AssignmentLoad;

const STAGES: [&str; 5] = ["Witnessed", "Joint", "Suspended", "Restarted", "Second"];
pub(super) const WRITES: usize = STAGES.len() * 2 * 2;

#[derive(Clone, Copy, PartialEq, Eq)]
struct Joint {
    group: usize,
    reservation: [u8; 16],
    revision: u64,
}

struct Gate {
    inputs: Arc<Inputs>,
    held: Mutex<Vec<Joint>>,
    released: [AtomicBool; 2],
}

impl Gate {
    fn new(inputs: &Arc<Inputs>) -> Arc<Self> {
        Arc::new(Self {
            inputs: inputs.clone(),
            held: Mutex::default(),
            released: Default::default(),
        })
    }

    async fn held(&self, worker: &FleetMovementService, group: Option<usize>) -> Result<Joint> {
        let selected = || {
            self.held
                .lock()
                .unwrap()
                .iter()
                .copied()
                .find(|j| group.is_none_or(|g| j.group == g))
        };
        wait(worker, |s| s.running && selected().is_some()).await?;
        selected().context("no joint movement")
    }
}

impl FleetMovementEvidence for Gate {
    fn refresh<'a>(
        &'a self,
        movement: &'a FleetPendingMovement,
        timeout: Duration,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<FleetMovementExecutionRequest, FleetCatalogError>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move {
            let request = self.inputs.refresh(movement, timeout).await?;
            let group = self
                .inputs
                .histories
                .iter()
                .position(|h| *h == movement.group)
                .ok_or(FleetCatalogError::Conflict)?;
            if self.released[group].load(Ordering::Acquire) {
                return Ok(request);
            }
            // A diagnosis or a proposed configuration cannot establish joint
            // consensus. Take a fresh ReadIndex on a surviving original voter.
            let proof = RaftCellsOperator::new(&self.inputs.hosts[0])
                .group(movement.group)
                .map_err(|_| FleetCatalogError::Unconfirmed)?
                .quorum_membership(timeout)
                .await
                .map_err(|_| FleetCatalogError::Unconfirmed)?;
            if proof.configuration().voters_outgoing.is_empty() {
                return Ok(request);
            }
            let joint = Joint {
                group,
                reservation: movement.reservation,
                revision: proof.root().membership_revision(),
            };
            let mut held = self.held.lock().unwrap();
            if !held.contains(&joint) {
                held.push(joint);
            }
            // Throw away this attestation. Every retry must obtain new evidence.
            Err(FleetCatalogError::Closed)
        })
    }
}

struct Decision {
    receipt: CommandReceipt,
    until: u64,
    delta: i64,
}

pub(super) struct Incident {
    gate: Arc<Gate>,
    origin: RaftCells,
    obsolete: usize,
    decisions: [Vec<Decision>; 2],
    echoes: usize,
    context: Option<FleetFailureRecoveryContext>,
}

impl Incident {
    pub(super) fn new(inputs: &Arc<Inputs>, origin: &RaftCells, obsolete: usize) -> Self {
        Self {
            gate: Gate::new(inputs),
            origin: origin.clone(),
            obsolete,
            decisions: Default::default(),
            echoes: 0,
            context: None,
        }
    }

    pub(super) async fn start(
        &self,
        platform: &Arc<Platform>,
        verifier: &FleetGroupArchiveVerifier,
    ) -> Result<FleetMovementService> {
        failure_service::start_with_movement(
            &platform.catalog,
            &self.origin,
            &self.gate.inputs,
            self.gate.clone(),
            platform,
            verifier,
        )
        .await
    }

    async fn prove_joint(&self, joint: Joint) -> Result<u64> {
        let history = self.gate.inputs.histories[joint.group];
        let proof = RaftCellsOperator::new(&self.origin)
            .group(history)?
            .quorum_membership(TIMEOUT)
            .await?;
        let config = proof.configuration();
        let mut old = config.voters_outgoing.clone();
        let mut new = config.voters.clone();
        old.sort_unstable();
        new.sort_unstable();
        let expected: Vec<_> = (1..=4)
            .filter(|id| *id != self.obsolete as u64 + 1)
            .collect();
        ensure!(
            old == [1, 2, 3]
                && new == expected
                && config.learners.is_empty()
                && proof.root().membership_revision() == joint.revision,
            "lost the joint configuration for group {}",
            joint.group
        );
        Ok(proof.barrier().index.get())
    }

    async fn batch(
        &mut self,
        seeds: &[SeededCells],
        stage: &str,
        joint: Option<Joint>,
    ) -> Result<()> {
        let before = match joint {
            Some(j) => self.prove_joint(j).await?,
            None => 0,
        };
        ensure!(seeds.len() == 2);
        // Use the second cell so the first cell's hot and uniform load can be
        // replayed independently. Paired deltas leave the image value intact.
        for (group, seed) in seeds.iter().enumerate() {
            let cell = self.origin.cell(seed.cells[1].clone())?;
            let log = &mut self.decisions[group];
            for delta in [1i64, -1] {
                let client = ClientId::new([u8::try_from(110 + log.len())?; 16])?;
                let id = CommandId::new(client, 1)?;
                let until = u64::try_from(crate::asyncrt::wall_ms())? + 300_000;
                let receipt = cell
                    .command(
                        &cell.contract("Add")?,
                        delta.to_be_bytes().to_vec(),
                        CommandOptions::new(id, until),
                    )
                    .await
                    .with_context(|| format!("{stage} repair write on group {group}"))?;
                let prior = log.last().map_or(&seed.receipts[1], |d| &d.receipt);
                ensure!(
                    receipt.id == id
                        && receipt.durability == Durability::Quorum
                        && receipt.result == (if delta == 1 { 12i64 } else { 11i64 }).to_be_bytes()
                        && receipt.version.history == seed.cells[1]
                        && receipt.version.sequence.get() == prior.version.sequence.get() + 1
                        && receipt.witness.group == self.gate.inputs.histories[group]
                        && receipt.witness.position.index > prior.witness.position.index
                );
                if joint.is_some_and(|j| j.group == group) {
                    ensure!(receipt.witness.position.index.get() > before);
                }
                log.push(Decision {
                    receipt,
                    until,
                    delta,
                });
            }
        }
        if let Some(j) = joint {
            let after = self.prove_joint(j).await?;
            let last = self.decisions[j.group]
                .last()
                .context("missing joint writes")?;
            ensure!(last.receipt.witness.position.index.get() <= after);
            eprintln!("repair {stage}: verified 4 quorum writes across 2 groups, group {} joint at revision {}", j.group, j.revision);
        } else {
            eprintln!("repair {stage}: verified 4 quorum writes across 2 groups");
        }
        Ok(())
    }

    pub(super) async fn interrupt(
        &mut self,
        worker: &mut Option<FleetMovementService>,
        seeds: &[SeededCells],
        survivors: &[Monitor],
        platform: &Arc<Platform>,
        verifier: &FleetGroupArchiveVerifier,
        load: Option<&AssignmentLoad>,
    ) -> Result<()> {
        let catalog = &platform.catalog;
        self.batch(seeds, STAGES[0], None).await?;
        ensure!(
            platform.contexts.lock().unwrap().is_empty(),
            "lost the witness grace window"
        );
        let running = worker.as_ref().context("running controller")?;
        let first = self.gate.held(running, None).await?;
        let status = running
            .status()
            .failure_recovery
            .context("missing isolation")?;
        ensure!(
            status.phase == FleetFailureRecoveryPhase::Repairing
                && status.context.boot() == &platform.boot
        );
        self.context = Some(status.context);
        self.batch(seeds, STAGES[1], Some(first)).await?;
        ensure!(survivors
            .iter()
            .all(|m| m.mode() == RaftDiscoveryMode::Active));
        tokio::time::timeout(
            TIMEOUT * 3,
            futures_util::future::try_join_all(
                survivors
                    .iter()
                    .map(|m| m.set_mode(RaftDiscoveryMode::TargetedOnly)),
            ),
        )
        .await??;
        worker
            .take()
            .context("interrupted controller")?
            .shutdown()
            .await;
        ensure!(platform.active.load(Ordering::Acquire) == 0);
        let cut = catalog.read(TIMEOUT).await?;
        ensure!(cut.disruption_held());
        let pending = catalog.pending_movements(&cut, TIMEOUT).await?;
        ensure!(pending.iter().any(|m| m.reservation == first.reservation
            && m.group == self.gate.inputs.histories[first.group]));
        crate::asyncrt::timeout(TIMEOUT * 6, async {
            while !survivors.iter().all(|m| m.loopback_current(cut.revision())) {
                crate::asyncrt::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .context("targeted polls at controller shutdown")?;
        for owner in survivors {
            suspended(owner, cut.revision())?;
        }
        eprintln!("repair interrupted: {} listeners suspended with joint reservation retained and controller stopped", survivors.len());
        if let Some(load) = load {
            self.echoes = Box::pin(load.verify_processes()).await?;
            eprintln!(
                "repair interrupted: verified {} original service process echoes",
                self.echoes
            );
        }
        self.batch(seeds, STAGES[2], Some(first)).await?;
        ensure!(catalog.read(TIMEOUT).await?.revision() == cut.revision());

        // No scheduling state or permits survive this restart. The next
        // controller must recover the same journaled movement from storage.
        self.gate = Gate::new(&self.gate.inputs);
        *worker = Some(self.start(platform, verifier).await?);
        let running = worker.as_ref().context("restarted controller")?;
        let recovered = self.gate.held(running, Some(first.group)).await?;
        ensure!(
            first == recovered,
            "controller replaced an unresolved reservation"
        );
        self.batch(seeds, STAGES[3], Some(recovered)).await?;
        self.gate.released[first.group].store(true, Ordering::Release);
        let second = self.gate.held(running, Some(1 - first.group)).await?;
        ensure!(first.reservation != second.reservation);
        self.batch(seeds, STAGES[4], Some(second)).await?;
        self.gate.released[second.group].store(true, Ordering::Release);
        Ok(())
    }

    pub(super) fn verify_settlement(
        &self,
        worker: &FleetMovementService,
        platform: &Platform,
    ) -> Result<()> {
        let status = worker.status();
        let removed = status.failure_recovery.context("no removal proof")?;
        ensure!(
            self.context.as_ref() == Some(&removed.context)
                && status.settled_movements == 2
                && self.gate.held.lock().unwrap().len() == 2
                && platform.contexts.lock().unwrap().len() == 1
                && self.decisions.iter().all(|log| log.len() == WRITES / 2)
        );
        eprintln!(
            "repair restarted: verified original operation, 1 isolation and 2 settled movements"
        );
        Ok(())
    }

    pub(super) fn summary(&self) -> serde_json::Value {
        serde_json::json!({
            "assignments": self.echoes,
            "quorum_writes": self.decisions.iter().map(Vec::len).sum::<usize>(),
            "joint_groups": self.gate.held.lock().unwrap().len(),
        })
    }

    pub(super) fn writes_per_cell(&self, cell: usize) -> u64 {
        if cell == 1 {
            (WRITES / 2) as u64
        } else {
            0
        }
    }

    pub(super) async fn replay(
        &self,
        host: &RaftCells,
        group: usize,
        latest: &CommandReceipt,
    ) -> Result<()> {
        let cell = host.cell(latest.version.history.clone())?;
        let log = &self.decisions[group];
        ensure!(log.len() == WRITES / 2);
        for decision in log {
            let original = &decision.receipt;
            let replay = cell
                .command(
                    &cell.contract("Add")?,
                    decision.delta.to_be_bytes().to_vec(),
                    CommandOptions::new(original.id, decision.until),
                )
                .await?;
            ensure!(
                replay.id == original.id
                    && replay.result == original.result
                    && replay.durability == Durability::Quorum
                    && replay.version == latest.version
                    && replay.version.covers(&original.version) == Ok(true)
                    && replay.witness == latest.witness
            );
        }
        eprintln!(
            "rejoin Suspended: verified {} repair receipts on voter 4 for group {group}",
            log.len()
        );
        Ok(())
    }
}
