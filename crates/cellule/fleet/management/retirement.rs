// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Protected Fleet retirement. The admission record is the operation journal.
//! The coordinator is disposable and never deletes a disk or a lease.
use super::*;
use crate::fleet_admission::{root, Registry};
use anyhow::Context;
use cellule_logic::fleet_admission::{advance, Step};
use sha2::{Digest, Sha256};

#[derive(Deserialize, Serialize)]
#[serde(tag = "action", rename_all = "snake_case", deny_unknown_fields)]
pub enum RetirementRequest {
    Inspect,
    DryRun,
    Status,
    Begin {
        operation_id: String,
        disk: String,
        generation: String,
        expected_revision: u64,
    },
    Resume {
        operation_id: String,
        disk: String,
        generation: String,
        expected_revision: u64,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Retirement {
    principal: String,
    operation_id: String,
    pub(crate) generation: String,
    expected_revision: u64,
    digest: String,
    history: Vec<(u64, String)>,
    stop_receipt: Option<String>,
    exclusion: Option<String>,
}

impl Retirement {
    fn step(&self) -> Result<Step> {
        Ok(match self.history.last().map(|(_, name)| name.as_str()) {
            Some("Frozen") => Step::Frozen,
            Some("Evacuating") => Step::Evacuating,
            Some("Drained") => Step::Drained,
            Some("Excluded") => Step::Excluded,
            Some("Removable") => Step::Removable,
            _ => anyhow::bail!("invalid retirement history"),
        })
    }
}

#[derive(Serialize, Deserialize)]
struct Slot {
    node: String,
    disk: String,
    revision: u64,
    digest: String,
}

impl FleetClient {
    /// Trusted supervisor output. Never accept an exclusion from an API body.
    pub fn with_local_supervisor(mut self, directory: std::path::PathBuf) -> Self {
        self.supervisor = Some(directory);
        self
    }

    async fn excluded(&self, disk: &str, digest: &str) -> Result<bool> {
        let Some(directory) = &self.supervisor else {
            return Ok(false);
        };
        let path = directory.join(format!("{disk}.excluded"));
        let fs = crate::asyncrt::fs();
        match crate::asyncrt::blocking(move || fs.read(&path)).await? {
            Ok(bytes) => Ok(bytes == digest.as_bytes()),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(false),
            Err(e) => Err(e.into()),
        }
    }

    // A stale controller cannot freeze after losing this slot. Replacement
    // requires either a terminal record or a failed operation whose exact
    // predecessor revision is no longer publishable.
    async fn serialize_retirement(&self, state: &Registry, digest: &str) -> Result<()> {
        let key = "fleet/retiring.json";
        let (bytes, guard) = self
            .bucket
            .get(key)
            .await?
            .context("missing retirement interlock")?;
        if let Some(slot) = serde_json::from_slice::<Option<Slot>>(&bytes)? {
            if slot.digest == digest {
                return Ok(());
            }
            let (prior, _) =
                Registry::read(&self.bucket, &slot.node, &slot.disk, &state.policy).await?;
            ensure!(
                match &prior.retirement {
                    Some(r) => r.step()? == Step::Removable,
                    None => prior.revision > slot.revision,
                },
                "another disk retirement is active"
            );
        }
        let slot = Slot {
            node: state.node.clone(),
            disk: state.disk.clone(),
            revision: state.revision,
            digest: digest.into(),
        };
        ensure!(
            self.bucket
                .put_cas(key, serde_json::to_vec(&slot)?, Some(&guard))
                .await?
                .is_some(),
            "concurrent retirement"
        );
        Ok(())
    }

    /// The original revision remains part of the request identity across all
    /// resumes. Each forward step also compares the current registry token.
    pub async fn retirement(
        &self,
        node: &str,
        principal: &str,
        request: RetirementRequest,
    ) -> Result<Value> {
        use RetirementRequest::*;
        let (wire, _) = root(&self.bucket, node).await?;
        let policy = wire.profile.as_ref().context("protected Fleet required")?;
        let (mut state, token) = Registry::read(&self.bucket, node, &wire.lineage, policy).await?;
        let begin = matches!(request, Begin { .. });
        let dry_run = matches!(request, DryRun);
        let mut blocked = None;
        if let Begin {
            operation_id,
            disk,
            generation,
            expected_revision,
        }
        | Resume {
            operation_id,
            disk,
            generation,
            expected_revision,
        } = request
        {
            ensure!(
                disk == wire.lineage && generation == wire.generation,
                "disk or generation changed"
            );
            super::receipt_key(node, &generation, &operation_id)?;
            let digest = hex::encode(Sha256::digest(serde_json::to_vec(&(
                principal,
                &operation_id,
                node,
                &disk,
                &generation,
                expected_revision,
                policy,
            ))?));
            if let Some(operation) = &state.retirement {
                ensure!(
                    operation.digest == digest,
                    "retirement request identity changed"
                );
            } else {
                ensure!(
                    begin
                        && expected_revision == state.revision
                        && wire.expires_ms > crate::ownership_store::now_ms(),
                    "stale retirement request"
                );
                // Bind the operator's request ID across the fleet, including
                // reuse on another disk after a completed retirement.
                let request_key = format!(
                    "fleet/retirement-requests/{:x}.json",
                    Sha256::digest(serde_json::to_vec(&(principal, &operation_id))?)
                );
                let encoded = serde_json::to_vec(&digest)?;
                if self
                    .bucket
                    .put_cas(&request_key, encoded.clone(), None)
                    .await?
                    .is_none()
                {
                    let (stored, _) = self
                        .bucket
                        .get_bounded(&request_key, 128)
                        .await?
                        .context("missing retirement request binding")?;
                    ensure!(stored.as_ref() == encoded, "retirement request ID reused");
                }
                self.serialize_retirement(&state, &digest).await?;
                state.retirement = Some(Retirement {
                    principal: principal.into(),
                    operation_id,
                    generation: generation.clone(),
                    expected_revision,
                    digest: digest.clone(),
                    history: vec![(
                        state
                            .revision
                            .checked_add(1)
                            .context("revision exhausted")?,
                        "Frozen".into(),
                    )],
                    stop_receipt: None,
                    exclusion: None,
                });
                ensure!(
                    state.apply(&self.bucket, &token).await?,
                    "freeze raced admission, inspect and retry"
                );
            }
            if !begin {
                let step = state
                    .retirement
                    .as_ref()
                    .context("missing freeze")?
                    .step()?;
                if step != Step::Removable {
                    let mut changed = state.reconcile(&self.bucket, None).await?;
                    let incoming = state.incoming.len();
                    let mut joined = false;
                    let sealed = wire.log.as_ref().is_none_or(|log| log.state == "sealed");
                    let mut excluded = false;
                    if incoming == 0 && step != Step::Frozen {
                        match self.stop_receipt(node, &generation, &digest).await? {
                            Some(receipt) => {
                                joined = receipt.requested_mode == StopMode::Handoff
                                    && receipt.phase == "complete";
                            }
                            None if step == Step::Evacuating => {
                                self.node_action(
                                    node,
                                    &generation,
                                    NodeAction::Stop {
                                        operation_id: digest.clone(),
                                        mode: StopMode::Handoff,
                                    },
                                )
                                .await?;
                            }
                            None => {}
                        }
                        if joined && sealed && step != Step::Evacuating {
                            excluded = self.excluded(&disk, &digest).await?;
                        }
                    }
                    match advance(step, incoming, joined, sealed, excluded) {
                        Ok(next) => {
                            let op = state.retirement.as_mut().context("missing retirement")?;
                            if joined {
                                op.stop_receipt =
                                    Some(super::receipt_key(node, &generation, &digest)?);
                            }
                            if excluded {
                                op.exclusion = Some(format!("{disk}.excluded"));
                            }
                            op.history.push((
                                state
                                    .revision
                                    .checked_add(1)
                                    .context("revision exhausted")?,
                                format!("{next:?}"),
                            ));
                            changed = true;
                        }
                        Err(reason) => blocked = Some(format!("{reason:?}")),
                    }
                    if changed {
                        ensure!(
                            state.apply(&self.bucket, &token).await?,
                            "retirement snapshot changed, resume"
                        );
                    }
                }
            }
        }
        let step = state
            .retirement
            .as_ref()
            .map(Retirement::step)
            .transpose()?;
        let preview = dry_run.then(||json!({
            "can_begin":state.retirement.is_none() && wire.expires_ms>crate::ownership_store::now_ms(),
            "needs_owner_transition":!state.incoming.is_empty(),
            "exclusion_provider_configured":self.supervisor.is_some(),
            "next_step":if step.is_none() {"Frozen"} else {"Resume existing operation"}
        }));
        let mut removable = false;
        if let Some(operation) = &state.retirement {
            ensure!(
                operation.generation == wire.generation,
                "retirement generation mismatch"
            );
            if step == Some(Step::Removable) {
                ensure!(
                    state.incoming.is_empty()
                        && wire.log.as_ref().is_none_or(|l| l.state == "sealed")
                        && operation.stop_receipt.is_some()
                        && operation.exclusion.is_some(),
                    "terminal record lacks closure proof"
                );
                removable = self.excluded(&state.disk, &operation.digest).await?;
                if !removable {
                    blocked = Some("Exclusion".into());
                }
            } else if blocked.is_none() && !state.incoming.is_empty() {
                blocked = Some("Incoming".into());
            }
        }
        let dependencies = state
            .incoming
            .values()
            .map(|r| json!({"owner":r.owner,"epoch":r.epoch}))
            .collect::<Vec<_>>();
        Ok(
            json!({"node":node,"disk":state.disk,"policy":policy,"generation":wire.generation,"revision":state.revision,
            "preview":preview,"dependencies":dependencies,"retirement":state.retirement,"blocked":blocked,"outbound":wire.log.map(|log|log.state),
            "step":step.map(|s|format!("{s:?}")),"removable":removable}),
        )
    }
}
