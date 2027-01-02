// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Interrupt an admitted replacement at joint consensus. Delay movement
//! evidence and partition a second voter without changing quorum policy.
use super::*;
use cellule::raft::hosting::{
    FleetGroupArchiveVerifier, FleetMovementEvidence, FleetMovementExecutionRequest,
    FleetMovementService, FleetPendingMovement, RuntimeError,
};
use cellule::raft::verification::cell_groups::{dispatch_fault, DispatchFault};
use service_fleet::benchmark::Window;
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

struct Pending {
    group: usize,
    barrier: u64,
    options: CommandOptions,
}

fn next_write(count: usize) -> Result<CommandOptions> {
    let client = ClientId::new([u8::try_from(110 + count)?; 16])?;
    let id = CommandId::new(client, 1)?;
    let until = u64::try_from(crate::asyncrt::wall_ms())? + 300_000;
    Ok(CommandOptions::new(id, until))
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

    // With the first voter already stopped, partition an original follower.
    // The new set can still exchange Raft messages with a majority. The old
    // set cannot. Keep the exact command for reconciliation after reconnect.
    async fn second_loss(
        &mut self,
        joint: Joint,
        seed: &SeededCells,
        load: Option<&AssignmentLoad>,
    ) -> Result<Pending> {
        use ::raft::prelude::MessageType;
        let inputs = &self.gate.inputs;
        let history = inputs.histories[joint.group];
        let barrier = self.prove_joint(joint).await?;
        let origin = RaftCellsOperator::new(&self.origin).group(history)?;
        let leader = origin
            .status()
            .await?
            .leader
            .context("missing joint leader")?;
        let lost = self.obsolete as u64 + 1;
        let voters: Vec<_> = (1..=4).filter(|id| *id != lost).collect();
        ensure!(voters.len() == inputs.hosts.len() && lost <= 3);
        let isolated = voters
            .iter()
            .copied()
            .find(|id| *id != leader && *id != 4)
            .context("no original follower")?;
        let position = voters
            .iter()
            .position(|id| *id == leader)
            .context("leader outside new set")?;
        let primary = RaftCellsOperator::new(&inputs.hosts[position]).group(history)?;
        let prior = primary.status().await?;
        ensure!(prior.ready && prior.leader == Some(leader));
        let cell = self.origin.cell(seed.cells[1].clone())?;
        let add = cell.contract("Add")?;
        let options = next_write(self.decisions[joint.group].len())?;
        let blocked = Arc::new(AtomicUsize::new(0));
        let replies = Arc::new(AtomicUsize::new(0));
        let filters: Vec<_> = inputs
            .hosts
            .iter()
            .map(|host| {
                let blocked = blocked.clone();
                let replies = replies.clone();
                host.transport().filter_steps(move |scope, message| {
                    if message.from == isolated || message.to == isolated {
                        if scope == history {
                            blocked.fetch_add(1, Ordering::Relaxed);
                        }
                        return false;
                    }
                    if scope == history
                        && message.to == leader
                        && message.from != leader
                        && message.get_msg_type() == MessageType::MsgHeartbeatResponse
                    {
                        replies.fetch_add(1, Ordering::Relaxed);
                    }
                    true
                })
            })
            .collect();
        let timeout = Duration::from_secs(2);
        let mut attempt = options.clone();
        attempt.timeout = timeout;
        let (write, read, echoes) = tokio::join!(
            cell.command(&add, 1i64.to_be_bytes().to_vec(), attempt),
            primary.quorum_membership(timeout),
            async {
                match load {
                    Some(load) => Box::pin(load.verify_processes()).await,
                    None => Ok(0),
                }
            }
        );
        self.echoes = echoes?;
        let error = write
            .err()
            .context("quorum write acknowledged without old majority")?;
        ensure!(
            error.command == options.id
                && (error.ambiguous
                    || matches!(
                        error.cause.refusal(),
                        Some(CommandFailure::Unavailable | CommandFailure::NotLeader { .. })
                    )
                    || matches!(
                        dispatch_fault(&error.cause),
                        Some(DispatchFault::Runtime(
                            RuntimeError::DeadlineExceeded | RuntimeError::NotLeader
                        ))
                    )),
            "unexpected second-loss write failure: {error}"
        );
        ensure!(
            matches!(
                read,
                Err(RuntimeError::DeadlineExceeded
                    | RuntimeError::NotReady
                    | RuntimeError::NotLeader)
            ),
            "fresh membership proof did not fail closed"
        );
        let blocked = blocked.load(Ordering::Relaxed);
        let replies = replies.load(Ordering::Relaxed);
        ensure!(
            blocked > 0 && replies > 0,
            "second loss blocked={blocked} replies={replies}"
        );
        ensure!(
            primary.status().await?.committed == prior.committed,
            "joint commit advanced without old majority"
        );
        eprintln!("repair second loss: group {} revision {} stopped {lost} partitioned {isolated} leader {leader} blocked {blocked} surviving replies {replies} no write receipt or ReadIndex", joint.group, joint.revision);
        if load.is_some() {
            eprintln!(
                "repair interrupted: verified {} original service process echoes",
                self.echoes
            );
        }
        drop(filters);
        // A temporary partition may have forced a new election. Wait for
        // both histories to have a leader before retrying any business work.
        crate::asyncrt::timeout(fixture::LEADER_TIMEOUT, async {
            for &history in &inputs.histories {
                let group = RaftCellsOperator::new(&self.origin).group(history)?;
                loop {
                    match group.quorum_membership(Duration::from_secs(1)).await {
                        Ok(_) => break,
                        Err(
                            RuntimeError::NotReady
                            | RuntimeError::NotLeader
                            | RuntimeError::DeadlineExceeded,
                        ) => crate::asyncrt::sleep(Duration::from_millis(50)).await,
                        Err(error) => return Err(error),
                    }
                }
            }
            Ok::<_, RuntimeError>(())
        })
        .await
        .context("original voter did not restore both majorities")??;
        Ok(Pending {
            group: joint.group,
            barrier,
            options,
        })
    }

    async fn batch(
        &mut self,
        seeds: &[SeededCells],
        stage: &str,
        joint: Option<Joint>,
        mut pending: Option<Pending>,
    ) -> Result<()> {
        let mut before = match joint {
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
                let options = if let Some(retry) = pending.take_if(|p| p.group == group) {
                    // The unacknowledged proposal could have committed during
                    // reconnection, before the post-heal membership proof.
                    ensure!(delta == 1 && joint.is_some_and(|j| j.group == group));
                    before = retry.barrier;
                    retry.options
                } else {
                    next_write(log.len())?
                };
                let id = options.id;
                let until = options.retry_until_ms;
                let receipt = cell
                    .command(
                        &cell.contract("Add")?,
                        delta.to_be_bytes().to_vec(),
                        options,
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
        ensure!(pending.is_none());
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

    // Keep the controller stopped and the same joint movement outstanding.
    // A cached endpoint must become unusable even when its boot never changes.
    async fn throttle(
        &self,
        joint: Joint,
        revision: u64,
        load: &AssignmentLoad,
        window: &Window,
    ) -> Result<usize> {
        use cellule::raft::transport::TransportError;
        let hosts = &self.gate.inputs.hosts;
        ensure!(hosts.len() == 3);
        let history = &self.gate.inputs.histories[joint.group];
        let monitors: Vec<_> = hosts.iter().map(RaftCells::discovery_monitor).collect();
        let mut peers = Vec::new();
        for (i, host) in hosts.iter().enumerate() {
            let node = monitors[(i + 1) % hosts.len()].loopback_observer();
            let boot = host
                .transport()
                .installed_fleet_node(node)?
                .boot_binding()?;
            let peer = host
                .transport()
                .managed_group_peer(history, node, revision)?;
            peers.push((node, boot, peer));
        }
        let throttle = window.throttle_trust()?;
        let start = crate::asyncrt::mono_ms();
        crate::asyncrt::sleep(Duration::from_millis(5250)).await;
        let mut youngest = u64::MAX;
        for ((host, monitor), (node, _, _)) in hosts.iter().zip(&monitors).zip(&peers) {
            let page = monitor.page(None, 1)?.context("throttled owner")?;
            youngest = youngest.min(page.trust_age_ms);
            ensure!(
                !page.fresh
                    && page.trust_age_ms >= 5000
                    && page.observed_revision == revision
                    && monitor.loopback_trust().is_none(),
                "managed trust did not expire"
            );
            ensure!(matches!(
                host.transport().installed_fleet_node(*node),
                Err(TransportError::StalePeer)
            ));
            ensure!(matches!(
                host.transport()
                    .managed_group_peer(history, *node, revision),
                Err(TransportError::StalePeer)
            ));
        }
        let echoes = Box::pin(load.verify_processes()).await?;
        ensure!(monitors.iter().all(|m| m.loopback_trust().is_none()));
        let elapsed = crate::asyncrt::mono_ms() - start;
        drop(throttle);
        crate::asyncrt::timeout(TIMEOUT, async {
            while !monitors.iter().all(|m| m.loopback_current(revision)) {
                crate::asyncrt::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .context("managed trust did not recover")?;
        for (host, (node, boot, peer)) in hosts.iter().zip(peers) {
            ensure!(
                host.transport()
                    .installed_fleet_node(node)?
                    .boot_binding()?
                    == boot
            );
            ensure!(
                host.transport()
                    .managed_group_peer(history, node, revision)?
                    == peer
            );
        }
        self.prove_joint(joint).await?;
        eprintln!("repair SlowDown: {elapsed} ms, youngest trust {youngest} ms, 3 stale refusals, {echoes} original service echoes, 3 exact peers restored");
        Ok(echoes)
    }

    pub(super) async fn interrupt(
        &mut self,
        worker: &mut Option<FleetMovementService>,
        seeds: &[SeededCells],
        survivors: &[Monitor],
        platform: &Arc<Platform>,
        verifier: &FleetGroupArchiveVerifier,
        workload: Option<(&AssignmentLoad, &Window)>,
    ) -> Result<()> {
        let catalog = &platform.catalog;
        self.batch(seeds, STAGES[0], None, None).await?;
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
        self.batch(seeds, STAGES[1], Some(first), None).await?;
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
        let pending =
            Box::pin(self.second_loss(first, &seeds[first.group], workload.map(|(load, _)| load)))
                .await?;
        self.batch(seeds, STAGES[2], Some(first), Some(pending))
            .await?;
        eprintln!("repair second loss: reconciled original command under both majorities");
        if let Some((load, window)) = workload {
            self.echoes += Box::pin(self.throttle(first, cut.revision(), load, window)).await?;
        }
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
        self.batch(seeds, STAGES[3], Some(recovered), None).await?;
        self.gate.released[first.group].store(true, Ordering::Release);
        let second = self.gate.held(running, Some(1 - first.group)).await?;
        ensure!(first.reservation != second.reservation);
        self.batch(seeds, STAGES[4], Some(second), None).await?;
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
