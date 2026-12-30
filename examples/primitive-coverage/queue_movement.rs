// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A disposable controller per request and a joined execution worker per voter.
//! Only the fleet catalog and directory carry the operation across admission
//! and execution. No in-memory prepared plan crosses that boundary.
#[path = "../../crates/cellule/tests/support/cell_group_archive_verifier.rs"]
mod verifier;

use crate::configuration::{Config, Mode, Namespace, PROBE, TIMEOUT};
use anyhow::{ensure, Context as _, Result};
use cellule::fleet::management::*;
use cellule::raft::hosting::{CellGroupRecoveryPool, RaftCellsOperator, RaftNamespaceRegistration};
use cellule::raft::verification::cell_groups::{CellGroupArchiveTailLimits, TransitionPhase};
use cellule::sdk::{consensus::*, ExecutionDomain};
use serde_json::{json, Value};
use std::time::Duration;

const PRINCIPAL: &str = "primitive-controller";
const LEFT: u8 = 141;
const RIGHT: u8 = 142;
const MERGED: u8 = 151;

fn id(n: u8) -> String {
    hex::encode([n; 16])
}

fn history(n: u8) -> Result<GroupHistory> {
    Ok(GroupHistory {
        group: GroupId::new([n; 16])?,
        incarnation: IncarnationId::new([n; 16])?,
        ..Namespace::Probe.group()?
    })
}

fn group(history: GroupHistory) -> RaftFleetTransitionGroup {
    RaftFleetTransitionGroup {
        group_id: hex::encode(history.group.bytes()),
        incarnation_id: hex::encode(history.incarnation.bytes()),
    }
}

fn child(config: &Config, n: u8) -> Result<RaftFleetTransitionChild> {
    // The old third voter becomes a router. The standby takes its place.
    Ok(RaftFleetTransitionChild {
        group: group(history(n)?),
        request_id: id(n),
        creation_id: id(n),
        voters: std::array::from_fn(|i| RaftFleetFirstGroupVoter {
            node_id: config.voters[[0, 1, 3][i]].node.clone(),
            member_id: i as u64 + 1,
        }),
    })
}

#[derive(Default)]
pub struct Controller {
    pub(crate) declarations: Vec<RaftNamespaceRegistration>,
    worker: Option<(RaftFleetControl, RaftFleetTransitionService)>,
}

impl Controller {
    pub fn configure(&mut self, registrations: Vec<RaftNamespaceRegistration>) {
        self.declarations = registrations;
    }

    async fn connect(
        &self,
        config: &Config,
        domain: &ExecutionDomain,
        service: &RaftCells,
    ) -> Result<RaftFleetControl> {
        Ok(RaftFleetControl::connect(
            domain,
            config.bucket()?,
            config.connection(&self.declarations)?,
            TIMEOUT,
        )
        .await?
        .with_node_observer(service.clone()))
    }

    pub async fn execute(
        &mut self,
        config: &Config,
        domain: &ExecutionDomain,
        service: &RaftCells,
        action: &str,
        body: Value,
    ) -> Result<Value> {
        ensure!(config.queue_movement && config.voters.len() == 4);
        if config.mode == Mode::Unmanaged && !matches!(action, "right" | "merged") {
            return Box::pin(cellule_primitive_coverage::static_movement::run(
                config,
                domain,
                service,
                action,
                body,
                crate::events::probe("p0")?.cell,
            ))
            .await;
        }
        if matches!(action, "right" | "merged") {
            let target = history(if action == "right" { RIGHT } else { MERGED })?;
            let handle = RaftCellsOperator::new(service).group(target)?;
            let proof = handle.quorum_membership(TIMEOUT).await?;
            ensure!(proof.root().is_active() && proof.root().route().history == target);
            let mut voters = proof.configuration().voters.clone();
            voters.sort_unstable();
            ensure!(
                voters == [1, 2, 3]
                    && proof.configuration().learners.is_empty()
                    && proof.configuration().voters_outgoing.is_empty()
            );
            return Ok(
                json!({"member":proof.replica().member.get(),"leader":proof.status().leader,
                    "term":proof.status().term.get(),"group":group(target),"ready":proof.status().ready}),
            );
        }
        let namespace = hex::encode(Namespace::Probe.id()?.bytes());
        if action == "stop" {
            let (_, worker) = self.worker.take().context("missing transition worker")?;
            worker.shutdown().await;
            return Ok(json!({"stopped":true}));
        }
        if action == "start" {
            ensure!(self.worker.is_none());
            let limits = crate::managed::node_limits(config);
            let checkpoints = limits.checkpoints.context("missing checkpoint limits")?;
            let root = config
                .token
                .parent()
                .context("missing voter path")?
                .join("transition-verifier");
            let verifier = verifier::open(
                domain,
                &root,
                config.image == "extents",
                // A merge verifies both source archives under one preparation.
                CellGroupArchiveTailLimits {
                    max_operations: 2,
                    max_retained_bytes: 2 * CellGroupArchiveTailLimits::default()
                        .max_retained_bytes,
                    ..Default::default()
                },
                limits,
                checkpoints,
            )
            .await?;
            let control = self
                .connect(config, domain, service)
                .await?
                .with_transition_preparer(
                    verifier,
                    CellGroupRecoveryPool::new(Default::default())?,
                );
            let worker = control
                .start_transition_service(
                    service,
                    RaftFleetTransitionServiceOptions {
                        coordinate: config.slot == 0,
                        interval: Duration::from_millis(100),
                        retry_max_interval: Duration::from_secs(1),
                        ..Default::default()
                    },
                    TIMEOUT,
                )
                .await?;
            self.worker = Some((control, worker));
            return Ok(json!({"started":true}));
        }
        if action == "split" || action == "merge" {
            ensure!(config.slot == 0 && self.worker.is_none());
            let control = self.connect(config, domain, service).await?;
            let basis = control.transition_basis(&namespace, TIMEOUT).await?;
            let (op, partition, children) = if action == "split" {
                (
                    138,
                    RaftFleetTransitionPartition::Split {
                        parent: group(Namespace::Probe.group()?),
                        pivot_cell: crate::events::probe("p0")?.cell.as_str().into(),
                    },
                    vec![child(config, LEFT)?, child(config, RIGHT)?],
                )
            } else {
                (
                    148,
                    RaftFleetTransitionPartition::Merge {
                        left: group(history(LEFT)?),
                        right: group(history(RIGHT)?),
                    },
                    vec![child(config, MERGED)?],
                )
            };
            let mut request = RaftFleetTransitionAdmissionRequest {
                catalog_id: basis.catalog_id,
                namespace_id: namespace.clone(),
                operation_id: id(op),
                request_id: id(op + 1),
                expected_fleet_revision: basis.fleet_revision,
                expected_directory_digest: basis.directory_digest,
                class: PROBE.into(),
                partition,
                children,
            };
            // Standby admission and retained boots can advance the fleet
            // revision. Reconcile the exact operation before refreshing a
            // stale revision. A changed directory never authorizes replanning.
            let mut refreshed = false;
            let admission = loop {
                let result = control
                    .admit_transition(
                        PRINCIPAL,
                        &namespace,
                        &request.operation_id,
                        &request,
                        TIMEOUT,
                    )
                    .await;
                match result {
                    Ok(admission) => break admission,
                    Err(error) if !refreshed && error.code == RaftFleetFailureCode::Conflict => {
                        refreshed = true
                    }
                    Err(error) => return Err(error.into()),
                }
                match control
                    .transition_status(&namespace, &request.operation_id, TIMEOUT)
                    .await
                {
                    Ok(_) => continue,
                    Err(error) if error.code == RaftFleetFailureCode::NotFound => {
                        let basis = control.transition_basis(&namespace, TIMEOUT).await?;
                        ensure!(
                            basis.directory_digest == request.expected_directory_digest
                                && basis.catalog_id == request.catalog_id,
                            "placement changed during admission"
                        );
                        request.expected_fleet_revision = basis.fleet_revision;
                    }
                    Err(error) => return Err(error.into()),
                }
            };
            ensure!(admission.phase == TransitionPhase::Planned);
            let cut = control.status(TIMEOUT).await?;
            return Ok(serde_json::to_value(RaftFleetTransitionExecutionRequest {
                catalog_id: control.catalog_id().into(),
                namespace_id: namespace,
                operation_id: request.operation_id,
                request_id: id(op + 2),
                expected_revision: cut.observed_revision,
                plan_digest: admission.plan_digest,
            })?);
        }
        let (control, worker) = self.worker.as_ref().context("missing transition worker")?;
        let status = worker.status();
        ensure!(
            !status.needs_operator,
            "transition worker refused: {status:?}"
        );
        match action {
            "resume" | "status" => {
                let request: RaftFleetTransitionExecutionRequest = serde_json::from_value(body)?;
                ensure!(config.slot == 0 && request.namespace_id == namespace);
                let state = match control
                    .transition_status(&namespace, &request.operation_id, TIMEOUT)
                    .await
                {
                    Ok(state) => state,
                    // Re-observe the original plan without resubmitting the
                    // authorization. All other refusals remain terminal.
                    Err(error)
                        if action == "status"
                            && matches!(
                                error.code,
                                RaftFleetFailureCode::Unavailable | RaftFleetFailureCode::Busy
                            ) =>
                    {
                        return Ok(json!({"settled":false, "failure":error.code}))
                    }
                    Err(error) => return Err(error.into()),
                };
                ensure!(
                    state.plan_digest == request.plan_digest,
                    "transition plan changed"
                );
                if action == "resume" {
                    ensure!(state.phase == Some(TransitionPhase::Planned) && state.fleet_slot_held);
                    control
                        .authorize_transition_execution(PRINCIPAL, &request, TIMEOUT)
                        .await?;
                    return Ok(json!({"resumed":request.operation_id}));
                }
                Ok(
                    json!({"settled":state.phase==Some(TransitionPhase::Retired) && !state.fleet_slot_held,
                    "phase":format!("{:?}",state.phase),"step":status.last_action,
                    "failure":status.last_failure.as_ref().map(|e|format!("{:?}", e.code))}),
                )
            }
            "park" => {
                let cut = control.status(TIMEOUT).await?;
                let request = RaftFleetParkRequest {
                    catalog_id: control.catalog_id().into(),
                    namespace_id: namespace,
                    group: group(history(MERGED)?),
                    operation_id: id(155),
                    request_id: id(156),
                    settlement_request_id: id(157),
                    expected_revision: cut.observed_revision,
                };
                let result = control.park_group(PRINCIPAL, &request, TIMEOUT).await?;
                ensure!(result.phase == RaftFleetParkPhase::Delivered);
                Ok(json!({"parked":result.generation}))
            }
            _ => anyhow::bail!("unknown movement action"),
        }
    }
}
