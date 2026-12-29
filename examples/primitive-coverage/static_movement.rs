// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Explicit static placement. Every call reconstructs the controller from
//! the directory-selected mutation; the HTTP client only retains its digest.
use crate::{
    configuration::{Config, Mode, Namespace, TIMEOUT},
    guest_storage_archive as archive,
};
use anyhow::{ensure, Context as _, Result};
use cellule::{
    raft::{
        hosting::{Catalog, CellGroupControllerError, RaftCellsOperator, RouteEpoch, RuntimeError},
        verification::cell_groups::*,
    },
    sdk::{consensus::*, ExecutionDomain},
};
use serde_json::{json, Value};
use std::sync::Arc;

fn history(n: u8) -> Result<GroupHistory> {
    let h = Namespace::Probe.group()?;
    if n == 5 {
        return Ok(h);
    }
    Ok(GroupHistory {
        group: GroupId::new([n; 16])?,
        incarnation: IncarnationId::new([n; 16])?,
        ..h
    })
}

struct Controller<'a> {
    domain: &'a ExecutionDomain,
    service: &'a RaftCells,
    config: &'a Config,
    directory: RangeDirectory,
    parents: Vec<u8>,
    children: Vec<u8>,
    archives: CellGroupArchivePool,
    tails: CellGroupArchiveTailPool,
}

impl Controller<'_> {
    async fn plan(&self, pivot: CellId, schema: [u8; 32]) -> Result<Value> {
        let dir = &self.directory;
        let view = dir.observe().await?;
        let mut parents = vec![];
        for &n in &self.parents {
            parents.push(
                dir.materialize_selected_history(history(n)?)
                    .await?
                    .route()
                    .clone(),
            );
        }
        let split = self.parents.len() == 1;
        let ranges = if split {
            let (left, right) = parents[0]
                .range
                .split(cell_routing_key(Namespace::Probe.id()?, &pivot))
                .map_err(|_| anyhow::anyhow!("invalid split pivot"))?;
            vec![left, right]
        } else {
            vec![cellule::raft::hosting::CellRange::all()]
        };
        let mut children = vec![];
        for (&n, range) in self.children.iter().zip(ranges) {
            let mut spec = Namespace::Probe.birth(self.config)?;
            spec.history = history(n)?;
            spec.creation = ProposalId::new([n; 16])?;
            spec.epoch = RouteEpoch::new(if split { 2 } else { 3 })?;
            spec.range = range;
            spec.voters[2].node = self.config.node(3)?;
            let birth = dir.prepare_group_birth(spec)?;
            dir.reserve_group_birth(&birth).await?;
            children.push(birth.route().clone());
        }
        let op = ProposalId::new([if split { 138 } else { 148 }; 16])?;
        let plan = dir.prepare_replacement(&view, op, &parents, &children)?;
        dir.plan_transition(&plan).await?;
        Ok(
            json!({"operation_id":hex::encode(op.bytes()),"schema":schema,"split":split,"digest":hex::encode(plan.digest())}),
        )
    }

    async fn inputs(
        &self,
        groups: &[u8],
        recorded: Option<Vec<CellGroupArchiveHold>>,
        stage: &str,
    ) -> Result<(Vec<CellGroupTransitionSource>, Vec<tempfile::TempDir>)> {
        let mut inputs = Vec::new();
        let mut files = Vec::new();
        let root = self.config.token.parent().context("controller directory")?;
        for (index, &n) in groups.iter().enumerate() {
            let birth = self
                .directory
                .materialize_selected_history(history(n)?)
                .await?;
            let hold = if let Some(list) = &recorded {
                list.get(index).context("missing source hold")?.clone()
            } else {
                let registry = self
                    .directory
                    .open_group_archive(self.domain, &self.archives, &birth)
                    .await?;
                let path = root.join(format!("{stage}-{n}"));
                archive::wait_for_hold(self.domain, &registry, &path, |hold| match stage {
                    "sealed" => hold.marker().source_seal().is_some(),
                    "activated" => hold.marker().is_active(),
                    _ => false,
                })
                .await
                .with_context(|| format!("wait for {stage} archive for group {n}"))?
            };
            let (receiver, _, private) = archive::receiver(
                self.domain,
                root,
                birth.route().clone(),
                self.config.image_storage()?,
            )
            .await?;
            files.push(private);
            inputs.push(CellGroupTransitionSource {
                birth,
                hold,
                receiver,
            });
        }
        Ok((inputs, files))
    }

    async fn step(&self, action: &str, body: Value) -> Result<Value> {
        let dir = &self.directory;
        let (plan, journal) = dir
            .active_transition()
            .await?
            .context("missing durable transition")?;
        ensure!(
            hex::encode(plan.digest()) == body["digest"]
                && body["operation_id"] == hex::encode(plan.operation().bytes())
        );
        let plan = Arc::new(plan);
        let member = RaftCellsOperator::new(self.service);
        let child = || -> Result<GroupHistory> {
            let index = body["child"].as_u64().context("missing child")?;
            history(
                *self
                    .children
                    .get(usize::try_from(index)?)
                    .context("invalid child")?,
            )
        };
        let done = json!({"ok":true});
        match action {
            "resume" => {
                ensure!(journal.phase() == TransitionPhase::Planned);
                dir.prepare_transition(&plan, plan.digest()).await?;
                dir.authorize_transition_seal(&plan).await?;
                return Ok(json!({"resumed":body["operation_id"]}));
            }
            "leader" => {
                let h = if body["parent"] == true {
                    history(
                        *self
                            .parents
                            .get(usize::try_from(body["child"].as_u64().context("index")?)?)
                            .context("parent")?,
                    )?
                } else {
                    child()?
                };
                let status = member.group(h)?.status().await?;
                return Ok(json!({"leader":status.leader,"term":status.term.get()}));
            }
            "seal" => {
                let i = usize::try_from(body["child"].as_u64().context("index")?)?;
                let h = history(*self.parents.get(i).context("parent")?)?;
                let sealed = member
                    .group(h)?
                    .seal_unmanaged_source(&plan, TIMEOUT)
                    .await?;
                return Ok(json!({"ok":matches!(sealed,CellGroupSealOutcome::Applied(_))}));
            }
            "install" => {
                let holds = if journal.phase() == TransitionPhase::SealAuthorized {
                    None
                } else {
                    Some(dir.sealed_source_holds(&plan).await?)
                };
                let (sources, _files) = self
                    .inputs(&self.parents, holds, "sealed")
                    .await
                    .context("read sealed sources")?;
                let verified = dir
                    .verify_and_record_sealed_sources(
                        self.domain,
                        &self.archives,
                        &self.tails,
                        &plan,
                        sources,
                    )
                    .await
                    .context("verify exact source seals")?;
                member
                    .install_unmanaged_transfer_child(
                        plan,
                        verified,
                        child()?,
                        CellGroupRecoveryPool::new(Default::default())?,
                        TIMEOUT,
                    )
                    .await?;
            }
            "attach" => {
                member
                    .attach_unmanaged_transfer_child(plan, child()?, TIMEOUT)
                    .await?
            }
            "quorum" => {
                member
                    .group(child()?)?
                    .record_unmanaged_child_quorum(&plan, TIMEOUT)
                    .await?;
            }
            "publish" => {
                let holds = dir.sealed_source_holds(&plan).await?;
                let (sources, mut files) =
                    self.inputs(&self.parents, Some(holds), "publish").await?;
                let markers = dir
                    .installed_transfer_children(&plan)
                    .await?
                    .context("missing installed quorum")?;
                let mut targets = vec![];
                for marker in markers {
                    let root = self.config.token.parent().context("transfer path")?;
                    let (store, scratch, private) = archive::transfer_store(
                        self.domain,
                        root,
                        marker.route().clone(),
                        self.config.image_storage()?,
                    )
                    .await?;
                    targets.push(CellGroupTransferTarget {
                        store,
                        scratch,
                        directory: private.path().to_owned(),
                    });
                    files.push(private);
                }
                dir.verify_and_record_transfer_archive(
                    self.domain,
                    &plan,
                    CellGroupTransitionPreparationInputs {
                        archives: self.archives.clone(),
                        tails: self.tails.clone(),
                        restore: CellGroupRecoveryPool::new(Default::default())?,
                        sources,
                        targets,
                    },
                )
                .await?;
                dir.publish_transfer(self.domain, &self.archives, &plan)
                    .await?;
                // A transfer archive proves the imported genesis. Each
                // selected child also needs its own ongoing publisher.
                let root = self.config.token.parent().context("controller directory")?;
                for &n in &self.children {
                    let birth = dir.materialize_selected_history(history(n)?).await?;
                    let binding = dir
                        .prepare_group_archive_binding(self.domain, &self.archives, &birth)
                        .await?;
                    archive::persist_binding(
                        self.domain,
                        root.join(format!("child-{n}.intent")),
                        binding.encode(),
                    )
                    .await?;
                    binding.commit(self.domain).await?;
                }
            }
            "activate" => {
                let activation = member
                    .group(child()?)?
                    .activate_unmanaged_transfer_child(&plan, TIMEOUT)
                    .await?;
                return Ok(
                    json!({"ok":matches!(activation,CellGroupTransferActivation::Applied(_))}),
                );
            }
            "activated" => {
                let mut acks = vec![];
                for &n in &self.children {
                    let CellGroupTransferActivation::Applied(ack) = member
                        .group(history(n)?)?
                        .activate_unmanaged_transfer_child(&plan, TIMEOUT)
                        .await?
                    else {
                        return Ok(json!({"ok":false}));
                    };
                    acks.push(*ack);
                }
                dir.record_transfer_activations(&plan, acks).await?;
            }
            "retire" => {
                let i = usize::try_from(body["child"].as_u64().context("index")?)?;
                let h = history(*self.parents.get(i).context("parent")?)?;
                let retired = member
                    .group(h)?
                    .retire_unmanaged_source(&plan, TIMEOUT)
                    .await?;
                return Ok(json!({"ok":matches!(retired,CellGroupSourceRetirement::Applied(_))}));
            }
            "settle" => {
                let mut acks = vec![];
                for &n in &self.parents {
                    let CellGroupSourceRetirement::Applied(ack) = member
                        .group(history(n)?)?
                        .retire_unmanaged_source(&plan, TIMEOUT)
                        .await?
                    else {
                        return Ok(json!({"ok":false}));
                    };
                    acks.push(*ack);
                }
                let (children, _files) = self.inputs(&self.children, None, "activated").await?;
                dir.verify_and_record_child_archives(
                    self.domain,
                    &self.archives,
                    &self.tails,
                    &plan,
                    children,
                )
                .await?;
                dir.settle_transfer_retirement(self.domain, &self.archives, &plan, acks)
                    .await?;
                dir.release_retired_parent_holds(self.domain, &self.archives, &plan)
                    .await?;
                ensure!(dir.active_transition().await?.is_none());
            }
            _ => anyhow::bail!("unknown static transition step"),
        }
        Ok(done)
    }
}

pub async fn run(
    config: &Config,
    domain: &ExecutionDomain,
    service: &RaftCells,
    action: &str,
    body: Value,
    pivot: CellId,
) -> Result<Value> {
    ensure!(config.mode == Mode::Unmanaged && config.queue_movement);
    let op = RaftCellsOperator::new(service);
    if action == "refresh" {
        op.refresh_unmanaged_routes(Namespace::Probe.group()?, TIMEOUT)
            .await?;
        return Ok(json!({"refreshed":true}));
    }
    if action == "park" {
        let group = op.group(history(151)?)?;
        // Membership proofs retain a group read permit. Release it before
        // asking the owner to establish the no-outstanding-read park cut.
        let (applied, revision) = {
            let proof = group.quorum_membership(TIMEOUT).await?;
            (proof.status().applied, proof.membership().revision())
        };
        let parked = group
            .park_unmanaged(ProposalId::new([155; 16])?, applied, revision, TIMEOUT)
            .await?;
        return Ok(json!({"parked":parked.index.get()}));
    }
    let planning = matches!(action, "split" | "merge");
    let split = if planning {
        action == "split"
    } else {
        body["split"].as_bool().context("transition kind")?
    };
    let (parents, children) = if split {
        (vec![5], vec![141, 142])
    } else {
        (vec![141, 142], vec![151])
    };
    let schema = if planning {
        op.group(history(parents[0])?)?
            .quorum_membership(TIMEOUT)
            .await?
            .root()
            .route()
            .schema_digest
    } else {
        serde_json::from_value(body["schema"].clone())?
    };
    let catalog = Catalog::new(config.store()?, config.catalog())?;
    let ns = config.namespace(Namespace::Probe.id()?, schema)?;
    let directory = RangeDirectory::new(
        domain.run(catalog.existing_namespace(ns)).await??,
        crate::managed::node_limits(config).directory,
    )?;
    let cx = Controller {
        config,
        service,
        domain,
        directory,
        parents,
        children,
        archives: CellGroupArchivePool::new(Default::default())?,
        tails: CellGroupArchiveTailPool::new(CellGroupArchiveTailLimits {
            max_operations: 2,
            max_retained_bytes: 2 * CellGroupArchiveTailLimits::default().max_retained_bytes,
            ..Default::default()
        })?,
    };
    if planning {
        domain.run(Box::pin(cx.plan(pivot, schema))).await?
    } else {
        let result = domain.run(Box::pin(cx.step(action, body))).await?;
        // Discovery can precede a current-term commit or race an election.
        // Only the leader steps can be reconciled this way. Each retry
        // reopens and verifies the same journal, digest and target index.
        if matches!(action, "seal" | "quorum" | "activate" | "retire")
            && matches!(
                result
                    .as_ref()
                    .err()
                    .and_then(|e| e.downcast_ref::<CellGroupControllerError>()),
                Some(CellGroupControllerError::Runtime(
                    RuntimeError::NotReady | RuntimeError::NotLeader
                ))
            )
        {
            return Ok(json!({"ok": false}));
        }
        result
    }
}
