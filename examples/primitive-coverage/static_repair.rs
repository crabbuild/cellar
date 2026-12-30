// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Whole-group replacement on the fixed four-slot roster. The driver
//! transports the leader's preflight from slot zero to the learner.
use crate::configuration::{id, Config, Mode, Namespace, TIMEOUT};
use anyhow::{ensure, Context as _, Result};
use cellule::raft::hosting::{
    CellGroupControlError, CellGroupControllerError, CellGroupStartupError, CellRange,
    JoiningMember, LearnerActivation, RaftCellsOperator, RepairPhase, RepairPlan, RouteEpoch,
    RuntimeError, UnmanagedReplacementPreflight,
};
use cellule::raft::verification::cell_groups::GroupRoute;
use cellule::raft::verification::TransportError;
use cellule::sdk::consensus::*;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::time::{Duration, Instant};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Request {
    operation: String,
    revision: u64,
    seed: Option<Seed>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Seed {
    started: u64,
    processes: Vec<[u8; 16]>,
    birth: [u8; 32],
    schema: [u8; 32],
    engine: [u8; 16],
    standby_revision: u64,
    term: u64,
    barrier: u64,
}

fn identity(config: &Config, index: usize) -> Result<NodeIdentity> {
    let peer = config.peer(index)?;
    Ok(NodeIdentity {
        node: peer.node,
        disk: peer.disk,
        process: peer.process,
    })
}

pub async fn run(
    config: &Config,
    cells: &RaftCells,
    namespace: Namespace,
    action: &str,
    request: Request,
) -> Result<Value> {
    ensure!(config.mode == Mode::Unmanaged && config.voters.len() == 4 && request.revision > 0);
    let standby = identity(config, 3)?;
    let replacement = MemberId::new(4)?;
    let plan = RepairPlan {
        id: ProposalId::new(id(&request.operation)?)?,
        policy_revision: 1,
        expected_revision: LogIndex::new(request.revision),
        obsolete: MemberId::new(3)?,
        replacement: JoiningMember {
            member: replacement,
            node: standby.node,
            disk: standby.disk,
        },
    };
    let history = namespace.group()?;
    let operator = RaftCellsOperator::new(cells);
    let deadline = Instant::now() + TIMEOUT;
    let remaining = || -> Result<Duration> {
        let timeout = deadline.saturating_duration_since(Instant::now());
        ensure!(timeout.as_millis() > 0, "static repair {action} timed out");
        Ok(timeout)
    };
    let mut voters = (0..3)
        .map(|index| Ok((MemberId::new(index as u64 + 1)?, identity(config, index)?)))
        .collect::<Result<Vec<_>>>()?;
    if action == "begin" {
        ensure!(config.slot == 0 && request.seed.is_none());
        let group = operator.group(history)?;
        let before = loop {
            match group
                .preflight_unmanaged_replacement(plan.clone(), remaining()?)
                .await
            {
                Err(RuntimeError::NotReady) => tokio::time::sleep(Duration::from_millis(50)).await,
                other => break other?,
            }
        };
        // The authenticated barrier carries the live process generation of
        // each retained voter. Validate its configured node, disk and member
        // before handing this exact preflight to the standby.
        ensure!(before.voters.len() == voters.len());
        for ((_, configured), (_, live)) in voters.iter_mut().zip(&before.voters) {
            configured.process = live.process;
        }
        ensure!(
            before.voters == voters
                && before.learners.is_empty()
                && before.standby == standby
                && before.route.history == history
                && before.route.range == CellRange::all()
                && before.route.epoch == RouteEpoch::new(1)?
        );
        let admission = group
            .begin_unmanaged_repair(before.clone(), remaining()?)
            .await?;
        let receipt = admission
            .membership()
            .repair_status()?
            .context("missing learner receipt")?;
        ensure!(
            receipt.phase == RepairPhase::Seeding
                && receipt.plan == plan
                && admission.configuration().learners == [4]
                && receipt.started_at > plan.expected_revision
        );
        return Ok(serde_json::to_value(Seed {
            started: receipt.started_at.get(),
            processes: before
                .voters
                .iter()
                .map(|(_, peer)| peer.process.bytes())
                .collect(),
            birth: before.route.birth_digest,
            schema: before.route.schema_digest,
            engine: before.standby_engine.bytes(),
            standby_revision: before.standby_revision,
            term: before.barrier.term.get(),
            barrier: before.barrier.index.get(),
        })?);
    }
    let seed = request.seed.context("missing repair seed")?;
    let started = LogIndex::new(seed.started);
    ensure!(started > plan.expected_revision);
    if action == "install" {
        ensure!(config.is_standby());
        ensure!(seed.processes.len() == voters.len());
        for ((_, voter), generation) in voters.iter_mut().zip(seed.processes) {
            voter.process = ProcessGeneration::new(generation)?;
        }
        let preflight = UnmanagedReplacementPreflight {
            route: GroupRoute {
                history,
                range: CellRange::all(),
                epoch: RouteEpoch::new(1)?,
                birth_digest: seed.birth,
                schema_digest: seed.schema,
            },
            plan,
            barrier: LogPosition {
                index: LogIndex::new(seed.barrier),
                term: Term::new(seed.term),
            },
            voters,
            learners: vec![],
            standby,
            standby_engine: EngineInstanceId::new(seed.engine)?,
            standby_revision: seed.standby_revision,
        };
        loop {
            let activation = LearnerActivation {
                member: replacement,
                source: MemberId::new(1)?,
                source_node: config.node(0)?,
                from_s3: false,
                timeout: remaining()?,
            };
            match operator
                .activate_unmanaged_learner_group(preflight.clone(), started, activation)
                .await
            {
                Err(CellGroupStartupError::Unconfirmed(CellGroupControllerError::Transport(
                    TransportError::Io(_)
                    | TransportError::StalePeer
                    | TransportError::Refused
                    | TransportError::Runtime(RuntimeError::NotReady | RuntimeError::NotLeader),
                ))) => tokio::time::sleep(Duration::from_millis(50)).await,
                outcome => break outcome?,
            }
        }
        return Ok(json!({"installed":seed.started}));
    }
    ensure!(action == "finish" && config.slot == 0);
    let group = operator.group(history)?;
    let joint = loop {
        let progress = group.replication_status(remaining()?).await?;
        ensure!(progress.membership_revision == started);
        let peer = progress
            .members
            .iter()
            .find(|p| p.member == replacement)
            .context("missing learner")?;
        ensure!(!peer.voter);
        if peer.recent_active && peer.matched >= progress.committed {
            match group
                .promote_unmanaged_repair(plan.clone(), started, remaining()?)
                .await
            {
                Err(CellGroupControlError::Unconfirmed(RuntimeError::NotReady)) => (),
                outcome => break outcome?,
            }
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let receipt = joint
        .membership()
        .repair_status()?
        .context("missing joint repair")?;
    ensure!(
        receipt.plan == plan
            && receipt.phase == RepairPhase::Joint
            && receipt.started_at == started
    );
    drop(joint);
    let complete = group
        .finish_unmanaged_repair(plan.clone(), started, remaining()?)
        .await?;
    let receipt = complete
        .membership()
        .repair_status()?
        .context("missing stable repair")?;
    ensure!(
        receipt.plan == plan
            && receipt.phase == RepairPhase::Complete
            && receipt.started_at == started
            && complete.configuration().learners.is_empty()
            && complete.configuration().voters_outgoing.is_empty()
    );
    Ok(json!({"completed":seed.started}))
}
