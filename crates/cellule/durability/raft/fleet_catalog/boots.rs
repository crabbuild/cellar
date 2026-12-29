// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Root-admitted physical boots order against a node's no-new-boot fence.
use super::nodes::{FleetHostAuthorization, NodeRecord, NODE_KIND};
use super::*;
use cellule_logic::consensus::{EngineInstanceId, ProcessGeneration, ProposalId};
use serde::Deserialize;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Boot {
    pub(super) id: [u8; 16],
    pub(super) process: [u8; 16],
    pub(super) epoch: u64,
    pub(super) join_key: [u8; 32],
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) discovery: Option<crate::raft::discovery::Advertisement>,
}

impl Boot {
    pub(super) fn validate(&self, epoch: u64) -> Result<()> {
        if self.discovery.as_ref().is_some_and(|entry| !entry.valid()) {
            return Err(FleetCatalogError::Corrupt("discovery advertisement"));
        }
        ProposalId::new(self.id).map_err(|_| FleetCatalogError::Corrupt("boot request"))?;
        ProcessGeneration::new(self.process)
            .map_err(|_| FleetCatalogError::Corrupt("boot process"))?;
        let key = ed25519_dalek::VerifyingKey::from_bytes(&self.join_key)
            .map_err(|_| FleetCatalogError::Corrupt("boot join key"))?;
        if key.is_weak() {
            return Err(FleetCatalogError::Corrupt("weak boot join key"));
        }
        if self.epoch == 0 || self.epoch > epoch || self.epoch >= u64::MAX - 2 {
            return Err(FleetCatalogError::Corrupt("boot epoch"));
        }
        Ok(())
    }
}

impl FleetHostAuthorization {
    // Roster entries already passed NodeRecord::validate, including boot
    // key validation. Project only the fields carried on the discovery wire.
    pub(crate) fn discovery_identity(&self) -> Result<(ProposalId, ProcessGeneration, u64)> {
        let boot = self
            .record
            .boot
            .as_ref()
            .ok_or(FleetCatalogError::Conflict)?;
        Ok((
            ProposalId::new(boot.id).map_err(|_| FleetCatalogError::Corrupt("boot request"))?,
            ProcessGeneration::new(boot.process)
                .map_err(|_| FleetCatalogError::Corrupt("boot process"))?,
            boot.epoch,
        ))
    }

    pub(crate) fn discovery(&self) -> Option<crate::raft::discovery::Advertisement> {
        self.record.boot.as_ref()?.discovery
    }

    /// The exclusive engine owner claims one boot before publishing endpoints
    /// or starting groups. Its nonce is fixed across unknown replies, including
    /// an already pinned engine. This CAS orders against Finalizing: an earlier
    /// boot is inventoried; a later attempt cannot pass the rooted boot fence.
    pub(crate) async fn bind_boot(
        &self,
        instance: EngineInstanceId,
        process: ProcessGeneration,
        id: ProposalId,
        join_key: [u8; 32],
        discovery: Option<crate::raft::discovery::Advertisement>,
        timeout: Duration,
    ) -> Result<Self> {
        self.catalog
            .run(timeout, async {
                let snapshot = self.catalog.inner.current().await?;
                let mut current = self.catalog.host_from(&snapshot, self.node()).await?;
                self.require_successor(&current)?;
                if current
                    .storage_instance()
                    .is_some_and(|pinned| pinned != instance)
                {
                    return Err(FleetCatalogError::Conflict);
                }
                if current.storage_instance().is_none() {
                    Box::pin(self.catalog.require_unclaimed_engine(&snapshot, instance)).await?;
                }
                if let Some(boot) = &current.record.boot {
                    if boot.id == id.bytes() {
                        if boot.process != process.bytes()
                            || boot.join_key != join_key
                            || boot.discovery != discovery
                            || current.storage_instance() != Some(instance)
                        {
                            return Err(FleetCatalogError::PayloadConflict);
                        }
                        self.catalog
                            .confirm_boot(&snapshot, &current.record)
                            .await?;
                        return Ok(current);
                    }
                }
                // Preparation retains voters and the old process. A new process
                // requires the later owned joined-stop/rejoin admission; neither
                // an exclusion nor an ordinary shutdown supplies that proof.
                if current.state() == FleetNodeState::RestartPending {
                    return Err(FleetCatalogError::Invalid(
                        "maintenance restart requires joined owner proof",
                    ));
                }
                // An earlier candidate with this identity retains its original
                // expected revision. Never rewrite it after a clean/unknown conflict.
                if self
                    .catalog
                    .inner
                    .read::<FleetMutation>(
                        &format!("requests/{}", hex::encode(id.bytes())),
                        REQUEST_KIND,
                        REQUEST_LIMIT,
                    )
                    .await?
                    .is_some()
                {
                    return Err(FleetCatalogError::Conflict);
                }
                if current.record.boot.is_some() {
                    self.catalog
                        .preserve_movement_source_boot(&snapshot, &current.boot_binding()?)
                        .await?;
                }
                snapshot.require_discovery_boot(discovery).await?;
                let record = Arc::make_mut(&mut current.record);
                record.storage_instance = Some(instance.bytes());
                record.epoch = record
                    .epoch
                    .checked_add(1)
                    .ok_or(FleetCatalogError::Limit)?;
                record.boot = Some(Boot {
                    id: id.bytes(),
                    process: process.bytes(),
                    epoch: record.epoch,
                    join_key,
                    discovery,
                });
                record.validate(&self.catalog.inner)?;
                let mutation = FleetMutation {
                    id: id.bytes(),
                    operation: record.registration_operation,
                    principal: "fleet-host-boot".into(),
                    expected_revision: snapshot.revision(),
                    changes: vec![FleetChange {
                        table: FleetTable::Nodes,
                        key: hex::encode(record.node),
                        value: Some(encode(NODE_KIND, record, 4096)?),
                    }],
                };
                mutation.validate()?;
                // The boot caller retains startup state while this commit
                // traverses Fleet index pages and polls the object-store client.
                let committed = Box::pin(self.catalog.commit_inner(&snapshot, &mutation)).await?;
                if let Some(claims) = self.catalog.inner.node_claims.lock().as_mut() {
                    claims.follow_boot(&snapshot, &committed, instance);
                }
                let observed = self
                    .catalog
                    .host_from(&committed.snapshot, self.node())
                    .await?;
                self.require_successor(&observed)?;
                if observed.record.boot != current.record.boot
                    || observed.storage_instance() != Some(instance)
                {
                    return Err(FleetCatalogError::Conflict);
                }
                self.catalog
                    .confirm_boot(&committed.snapshot, &observed.record)
                    .await?;
                Ok(observed)
            })
            .await
    }
}

impl FleetCatalog {
    /// Called inside the owning bounded turn. A retained boot is accepted only
    /// with its exact original node mutation and permanent journal link.
    pub(super) async fn confirm_boot(
        &self,
        snapshot: &FleetSnapshot,
        node: &NodeRecord,
    ) -> Result<()> {
        let boot = node
            .boot
            .as_ref()
            .ok_or(FleetCatalogError::Corrupt("missing physical boot"))?;
        boot.validate(node.epoch)?;
        let key = hex::encode(boot.id);
        let (mutation, _) = self
            .inner
            .read::<FleetMutation>(&format!("requests/{key}"), REQUEST_KIND, REQUEST_LIMIT)
            .await?
            .ok_or(FleetCatalogError::Corrupt("missing boot request"))?;
        mutation.validate()?;
        if mutation.principal == "fleet-maintenance-boot" {
            return self.confirm_restart_boot(snapshot, node, &mutation).await;
        }
        if mutation.id != boot.id
            || mutation.operation != node.registration_operation
            || mutation.principal != "fleet-host-boot"
            || mutation.changes.len() != 1
            || mutation.changes[0].table != FleetTable::Nodes
            || mutation.changes[0].key != hex::encode(node.node)
        {
            return Err(FleetCatalogError::Corrupt("boot request scope"));
        }
        let origin: NodeRecord = decode(
            NODE_KIND,
            mutation.changes[0]
                .value
                .as_deref()
                .ok_or(FleetCatalogError::Corrupt("boot node deletion"))?,
            4096,
        )?;
        origin.validate(&self.inner)?;
        if origin.boot.as_ref() != Some(boot)
            || origin.epoch != boot.epoch
            || !node.boot_origin_matches(&origin)
        {
            return Err(FleetCatalogError::Corrupt("boot node projection"));
        }
        let digest = hash(&encode(REQUEST_KIND, &mutation, REQUEST_LIMIT)?);
        let applied = self
            .inner
            .committed(&snapshot.head, &key, digest)
            .await?
            .ok_or(FleetCatalogError::Corrupt("unadmitted boot projection"))?;
        if mutation.expected_revision.checked_add(1) != Some(applied) {
            return Err(FleetCatalogError::Corrupt("boot applied revision"));
        }
        Ok(())
    }
}
