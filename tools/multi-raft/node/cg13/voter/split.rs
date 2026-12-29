// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The voter's part of an unmanaged split of group 0: seal the parent,
//! install and start the children, record their quorums, activate them and
//! retire the parent. Directory-only steps run in operator processes. Proofs
//! that only a Raft owner can construct stay in the process that obtained them,
//! so one voter leads both children while it records them.

use super::*;

/// This voter's installed partition, retained until its children attach.
pub(super) struct Transfer {
    partition: PreparedCellGroupTransfer,
    images: Vec<(GroupHistory, CellGroupApplyImages)>,
    attached: Vec<GroupHistory>,
}

impl Voter {
    fn plan(&self, transition: &str) -> Result<DirectoryMutation> {
        Ok(self.directory.decode_mutation(&hex::decode(transition)?)?)
    }

    /// The split children of group 0, in the plan's range order.
    fn children(&self) -> Result<Vec<GroupHistory>> {
        let groups = self.config.groups();
        Ok(vec![source_history(groups)?, source_history(groups + 1)?])
    }

    fn archive_receiver(
        &self,
        route: BirthRoute,
        label: &str,
    ) -> Result<CellGroupArchiveCheckpointReceiver> {
        let base = self.data.join("split-verifier").join(label);
        let store = physical::Physical::open(&base, self.config.rooted)?.archive(route)?;
        Ok(physical::checkpoint_pool()?.receive_archive(store, physical::scratch(8)?, base)?)
    }

    pub(super) async fn seal(&self, transition: &str) -> Result<Value> {
        ensure!(self.generation == 0, "only a source parent seals");
        let plan = self.plan(transition)?;
        let permit = self
            .directory
            .prepare_source_seal(&plan, source_history(0)?, &self.log)
            .await?;
        Ok(match self.runtime.seal_source(permit).await? {
            CellGroupSealOutcome::Accepted(proposal) => {
                json!({"sealed": false, "index": proposal.position.index.get()})
            }
            CellGroupSealOutcome::Applied(_) => json!({"sealed": true}),
        })
    }

    /// Verify the sealed parent from its archive, then install each child
    /// into this voter's log from its own partition of that closure.
    pub(super) async fn install(&self, transition: &str) -> Result<Value> {
        let plan = self.plan(transition)?;
        let parent = self.group(&history_text(&source_history(0)?))?;
        // The first verification records the sealed source set; every other
        // voter verifies that same recorded hold.
        let recorded = self.directory.sealed_source_holds(&plan).await.ok();
        let hold = match recorded.and_then(|holds| holds.into_iter().next()) {
            Some(hold) => hold,
            None => self.local_hold(parent.history).await?.1,
        };
        let birth = parent.birth.clone().context("parent birth")?;
        let receiver = self.archive_receiver(parent.route.clone(), "sealed-parent")?;
        let archives = CellGroupArchivePool::new(Default::default())?;
        let tails = CellGroupArchiveTailPool::new(Default::default())?;
        let verified = self
            .directory
            .verify_and_record_sealed_sources(
                &*self.domain,
                &archives,
                &tails,
                &plan,
                vec![CellGroupTransitionSource {
                    birth,
                    hold,
                    receiver,
                }],
            )
            .await?;
        let mut targets = vec![];
        let mut images = vec![];
        for route in verified.children().iter() {
            let base = self.data.join("state").join(history_text(&route.history));
            let physical = physical::Physical::open(&base, self.config.rooted)?;
            images.push((route.history, physical.images.clone()));
            targets.push(CellGroupTransferTarget {
                store: physical.archive(route.clone())?,
                scratch: physical::scratch(8)?,
                directory: base,
            });
        }
        let partition = recovery_pool()?
            .prepare_transfer_partition(&*self.domain, verified, targets)
            .await?;
        for child in partition.children() {
            self.directory
                .install_transfer_voter(&plan, child, &self.log)
                .await?;
        }
        *self
            .transfer
            .lock()
            .map_err(|_| anyhow::anyhow!("transfer poisoned"))? = Some(Transfer {
            partition,
            images,
            attached: vec![],
        });
        Ok(json!({"installed": true}))
    }

    /// Start each pending child once a quorum of voters installed it. Before
    /// that quorum, bootstrap refuses `Unconfirmed` and the partition stays.
    pub(super) async fn attach_children(&self, transition: &str) -> Result<Value> {
        let plan = self.plan(transition)?;
        let mut transfer = self
            .transfer
            .lock()
            .map_err(|_| anyhow::anyhow!("transfer poisoned"))?
            .take()
            .context("no installed transfer on this voter")?;
        let result = self.attach_installed(&plan, &mut transfer).await;
        if result.is_err() {
            *self
                .transfer
                .lock()
                .map_err(|_| anyhow::anyhow!("transfer poisoned"))? = Some(transfer);
        }
        result.map(|()| json!({"attached": true}))
    }

    async fn attach_installed(
        &self,
        plan: &DirectoryMutation,
        transfer: &mut Transfer,
    ) -> Result<()> {
        let schema = self.app.class.schema_digest();
        for child in transfer.partition.children() {
            let history = child.route().history;
            if transfer.attached.contains(&history) {
                continue;
            }
            let permit = self
                .directory
                .bootstrap_pending_transfer_voter(plan, history, &self.log)
                .await?;
            let applier = child.installed_applier(&permit)?;
            let recover = applier.clone();
            let current = self
                .domain
                .blocking(move || recover.recover_selected())?
                .await??;
            let images = transfer
                .images
                .iter()
                .find(|(row, _)| *row == history)
                .map(|(_, images)| images.clone())
                .context("child images")?;
            let hosted = Hosted {
                history,
                route: child.route().clone(),
                birth: None,
                recovery: None,
                images,
            };
            let transport = route(&self.config, self.generation, &hosted, schema)?;
            self.controller
                .register(CellGroupRegistration {
                    permit,
                    current,
                    applier,
                    transport,
                })?
                .response()
                .await?;
            self.groups
                .write()
                .map_err(|_| anyhow::anyhow!("hosted groups poisoned"))?
                .push(hosted);
            transfer.attached.push(history);
        }
        Ok(())
    }

    /// Record both children's committed fresh-term barriers. Only their
    /// leader can construct the proofs, so this voter must lead both.
    pub(super) async fn child_quorums(&self, transition: &str) -> Result<Value> {
        let plan = self.plan(transition)?;
        let mut proofs = vec![];
        for history in self.children()? {
            proofs.push(self.runtime.pending_transfer_quorum(history).await?);
        }
        self.directory
            .record_transfer_child_quorums(&plan, proofs)
            .await?;
        Ok(json!({"recorded": true}))
    }

    /// Activate both published children and record their acknowledgements.
    pub(super) async fn activate_children(&self, transition: &str) -> Result<Value> {
        let plan = self.plan(transition)?;
        let mut acknowledgements = vec![];
        for history in self.children()? {
            let permit = self
                .directory
                .prepare_transfer_activation(&plan, history, &self.log)
                .await?;
            match self.runtime.activate_transfer(permit).await? {
                CellGroupTransferActivation::Applied(acknowledgement) => {
                    acknowledgements.push(*acknowledgement)
                }
                CellGroupTransferActivation::Accepted(proposal) => {
                    return Ok(
                        json!({"activated": false, "accepted": proposal.position.index.get()}),
                    );
                }
            }
        }
        self.directory
            .record_transfer_activations(&plan, acknowledgements)
            .await?;
        Ok(json!({"activated": true}))
    }

    /// Retire the parent, verify each child's archive from this voter's
    /// journal heads, settle the retirement and release the parent's holds.
    /// The split then no longer owns the topology; its children are static.
    pub(super) async fn retire_parent(&self, transition: &str) -> Result<Value> {
        let plan = self.plan(transition)?;
        let permit = self
            .directory
            .prepare_source_retirement(&plan, source_history(0)?, &self.log)
            .await?;
        let acknowledgement = match self.runtime.retire_source(permit).await? {
            CellGroupSourceRetirement::Applied(acknowledgement) => *acknowledgement,
            CellGroupSourceRetirement::Accepted(proposal) => {
                return Ok(json!({"retired": false, "accepted": proposal.position.index.get()}));
            }
        };
        let archives = CellGroupArchivePool::new(Default::default())?;
        let tails = CellGroupArchiveTailPool::new(Default::default())?;
        let mut children = vec![];
        for history in self.children()? {
            let birth = self.directory.materialize_selected_history(history).await?;
            let (_, hold, _) = self.local_hold(history).await?;
            let receiver = self.archive_receiver(birth.route().clone(), &history_text(&history))?;
            children.push(CellGroupTransitionSource {
                birth,
                hold,
                receiver,
            });
        }
        self.directory
            .verify_and_record_child_archives(&*self.domain, &archives, &tails, &plan, children)
            .await?;
        self.directory
            .settle_transfer_retirement(&*self.domain, &archives, &plan, vec![acknowledgement])
            .await?;
        self.directory
            .release_retired_parent_holds(&*self.domain, &archives, &plan)
            .await?;
        Ok(json!({"retired": true}))
    }
}
