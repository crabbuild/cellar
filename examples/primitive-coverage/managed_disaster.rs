// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Drive one selected stable history at a time. The launcher signs a distinct
//! membership-bound challenge for every namespace sharing the lost cohort.
use crate::configuration::{Config, Mode};
use anyhow::{ensure, Context as _, Result};
use cellule::fleet::management::*;
use cellule::raft::hosting::{
    CellGroupControllerError, CellGroupPermanentFenceAuthority, CellGroupRecoveryPool,
    FleetRecoveryAttachRequest, RaftCellsOperator, RaftNamespaceRegistration, RouteEpoch,
    RuntimeError,
};
use cellule::sdk::{consensus::*, ExecutionDomain};
use serde_json::{json, Value};
use std::{sync::Arc, time::Duration};

#[path = "../../crates/cellule/tests/support/cell_group_archive_verifier.rs"]
mod verifier;

const BUDGET: Duration = Duration::from_secs(12);
const PRINCIPAL: &str = "primitive-recovery";

pub async fn describe(
    config: &Config,
    domain: &ExecutionDomain,
    declarations: &[RaftNamespaceRegistration],
) -> Result<Value> {
    let ctrl = RaftFleetControl::connect(
        domain,
        config.bucket()?,
        config.connection(declarations)?,
        BUDGET,
    )
    .await?;
    let mut rows = vec![];
    for &n in config.target.namespaces() {
        let h = n.group()?;
        let new = crate::queue_disaster::fresh(n)?;
        rows.push(json!({"namespace":hex::encode(ctrl.namespace_digest(&hex::encode(h.namespace.bytes()))?),
            "source":{"group":hex::encode(h.group.bytes()),"incarnation":hex::encode(h.incarnation.bytes())},
            "target":{"group":hex::encode(new.group.bytes()),"incarnation":hex::encode(new.incarnation.bytes())}}))
    }
    Ok(json!({"catalog":ctrl.catalog_id(),"namespaces":rows}))
}

pub async fn execute(
    config: &Config,
    domain: &ExecutionDomain,
    service: &RaftCells,
    declarations: &[RaftNamespaceRegistration],
    action: &str,
    body: Value,
) -> Result<Value> {
    ensure!(config.mode == Mode::Managed && config.queue_disaster.is_some());
    let setup = config
        .queue_disaster
        .as_ref()
        .context("missing deployment")?;
    let index = usize::try_from(body["index"].as_u64().context("namespace ordinal")?)?;
    let n = *config.target.namespaces().get(index).context("namespace")?;
    let original = n.group()?;
    let history = crate::queue_disaster::fresh(n)?;
    let namespace = &hex::encode(original.namespace.bytes());
    // The CLI reserves 30..=65 for node grants and first-group work.
    // Keep stable recovery requests and operations distinct across namespaces.
    let operation = ProposalId::new([180 + index as u8; 16])?;
    let op = hex::encode(operation.bytes());
    let group = RaftFleetTransitionGroup {
        group_id: hex::encode(original.group.bytes()),
        incarnation_id: hex::encode(original.incarnation.bytes()),
    };
    let authority = CellGroupPermanentFenceAuthority::new(setup.public)?;
    let limits = crate::managed::node_limits(config);
    let root = config
        .token
        .parent()
        .context("controller path")?
        .join("recovery-verifier");
    let checkpoints = limits.checkpoints.context("no checkpoints")?;
    let verifier = verifier::open(
        domain,
        &root,
        config.image == "extents",
        Default::default(),
        limits,
        checkpoints,
    )
    .await?;
    let pool = CellGroupRecoveryPool::new(Default::default())?;
    let ctrl = RaftFleetControl::connect(
        domain,
        config.bucket()?,
        config.connection(declarations)?,
        BUDGET,
    )
    .await?
    .with_node_observer(service.clone())
    .with_transition_preparer(verifier, pool.clone());
    let local = RaftCellsOperator::new(service);
    if action == "stage" {
        ensure!(config.slot == 0);
        let sources = ctrl
            .stable_recovery_sources(namespace, std::slice::from_ref(&group), BUDGET)
            .await
            .context("stable recovery sources")?;
        ensure!(sources.groups == std::slice::from_ref(&group));
        let request = RaftFleetStableRecoveryRequest {
            catalog_id: ctrl.catalog_id().into(),
            namespace_id: namespace.clone(),
            operation_id: op.clone(),
            request_id: hex::encode([190 + index as u8; 16]),
            expected_revision: sources.fleet_revision,
            directory_digest: sources.directory_digest,
            groups: sources.groups,
        };
        ctrl.admit_stable_recovery(PRINCIPAL, namespace, &request, BUDGET)
            .await
            .context("admit stable recovery")?;
        let basis = ctrl
            .stable_recovery_basis(namespace, &op, BUDGET)
            .await
            .context("stable recovery basis")?;
        let hold = if n == crate::configuration::Namespace::Probe {
            // This is the first recovery. Its source quorum is still live, so
            // bind the managed verifier to the exact pending queue cut.
            ensure!(!config.restored() && index == 0);
            let (_, _, hold) =
                crate::queue_disaster::confirmed_archive(config, domain, service, n).await?;
            hold
        } else {
            // The original disks are already gone. Use only the surviving
            // catalog and the namespace's own authenticated RustFS archive.
            ensure!(config.restored() && index != 0);
            let intent = ctrl
                .prepare_stable_recovery_hold(PRINCIPAL, &basis, &group, BUDGET)
                .await
                .context("prepare stable recovery hold")?;
            ctrl.acquire_stable_recovery_hold(PRINCIPAL, &basis, &group, &intent, BUDGET)
                .await
                .context("acquire stable recovery hold")?
        };
        let verified = ctrl
            .verify_stable_recovery_archives(PRINCIPAL, &basis, vec![hold], BUDGET)
            .await
            .context("verify stable recovery archives")?;
        let intent = ctrl
            .stage_transition_recovery_intent(PRINCIPAL, &op, &verified, BUDGET)
            .await
            .context("stage transition recovery intent")?;
        return Ok(json!({"intent": hex::encode(intent.digest())}));
    }
    if action == "challenge" {
        ensure!(config.slot == 0);
        // Reopen the persisted selection after releasing the staging
        // verifier and its held images. Reconcile only this exact intent.
        let mut retries = 0;
        let (selection, challenge) = loop {
            let intent = ctrl
                .reopen_transition_recovery_intent(PRINCIPAL, namespace, &op, BUDGET)
                .await?
                .context("missing staged recovery intent")?;
            ensure!(body["intent"] == hex::encode(intent.digest()));
            match ctrl
                .transition_recovery_challenge(PRINCIPAL, namespace, &intent, BUDGET)
                .await
            {
                Ok(result) => break result,
                Err(error) if retries < 2 && error.code == RaftFleetFailureCode::Unavailable => {
                    retries += 1;
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
                Err(error) => return Err(error).context("transition recovery challenge"),
            }
        };
        return Ok(
            json!({"selection":selection,"challenge":serde_json::from_slice::<Value>(&challenge)?}),
        );
    }
    ensure!(setup.replacement);
    let selection: RaftFleetTransitionRecoverySelection =
        serde_json::from_value(body["selection"].clone())?;
    ensure!(
        selection.namespace_id == *namespace
            && selection.operation_id == op
            && selection.catalog_id == ctrl.catalog_id()
    );
    if action == "fence" {
        let certificate = serde_json::from_value(body["certificate"].clone())?;
        let fenced = ctrl
            .fence_selected_transition_recovery(
                PRINCIPAL,
                &selection,
                &authority.with_certificate(certificate)?,
                BUDGET,
            )
            .await
            .context("fence selected transition recovery")?;
        ensure!(
            fenced.archives().len() == 1
                && fenced.archives()[0].marker().route().history == original
        );
        let mut spec = n.birth(config)?;
        spec.creation = ProposalId::new([95 + index as u8; 16])?;
        spec.history = history;
        spec.epoch = RouteEpoch::new(2)?;
        for voter in &mut spec.voters {
            voter.member = MemberId::new(10 + voter.member.get())?;
        }
        let plan = ctrl
            .stage_transition_recovery_replacement(namespace, &fenced, vec![spec], BUDGET)
            .await
            .context("stage transition recovery replacement")?;
        ctrl.reserve_transition_recovery_range(namespace, &fenced, &plan, history, BUDGET)
            .await
            .context("reserve transition recovery range")?;
        return Ok(json!({"plan":plan.digest()}));
    }
    let digest: [u8; 32] = serde_json::from_value(body["plan"].clone())?;
    if matches!(action, "seed" | "publish") {
        let fenced = Arc::new(
            ctrl.reopen_fenced_transition_recovery(PRINCIPAL, &selection, &authority, BUDGET)
                .await?,
        );
        let plan = Arc::new(
            ctrl.reopen_transition_recovery_replacement(namespace, &fenced, BUDGET)
                .await?
                .context("replacement")?,
        );
        ensure!(plan.digest() == digest);
        if action == "seed" {
            let reservation = Arc::new(
                ctrl.reopen_transition_recovery_range(namespace, &fenced, &plan, history, BUDGET)
                    .await?
                    .context("range")?,
            );
            let prepared = local
                .prepare_managed_recovery_seed(&fenced, &plan, &reservation, &pool, BUDGET)
                .await
                .context("prepare managed recovery seed")?;
            let seed = local
                .seed_managed_recovery_range(fenced, plan, reservation, prepared, BUDGET)
                .await
                .context("seed managed recovery range")?;
            ensure!(
                seed.route.history == history
                    && seed.member.get() == 11 + config.slot as u64
                    && seed.plan_digest == digest
            );
            return Ok(json!({"commitment":hex::encode(seed.genesis_commitment)}));
        }
        let seeds = ctrl
            .select_transition_recovery_seed_quorums(namespace, &fenced, &plan, BUDGET)
            .await
            .context("select transition recovery seed quorums")?;
        ctrl.publish_transition_recovery(namespace, &fenced, &plan, &seeds, BUDGET)
            .await
            .context("publish transition recovery")?;
        return Ok(json!({"seeds":seeds.digest()}));
    }
    let request = FleetRecoveryAttachRequest {
        operation,
        principal: PRINCIPAL.into(),
        plan_digest: digest,
        seed_digest: serde_json::from_value(body["seeds"].clone())?,
    };
    match action {
        "attach" => {
            local
                .attach_managed_recovery_voter(request, history, BUDGET)
                .await
                .context("attach managed recovery voter")?;
            Ok(json!({"ok":true}))
        }
        "leader" => {
            let status = local.group(history)?.status().await?;
            Ok(json!({"leader":status.leader}))
        }
        "activate" => {
            // An announced leader may still lack its first current-term
            // commit. Only these typed election races, or a pending proposal,
            // permit the driver to reconcile the same activation request.
            let applied = match local
                .group(history)?
                .activate_managed_recovery(request, BUDGET)
                .await
            {
                Ok(receipt) => receipt.is_some(),
                Err(CellGroupControllerError::Runtime(
                    RuntimeError::NotReady | RuntimeError::NotLeader,
                )) => false,
                Err(error) => return Err(error).context("activate managed recovery"),
            };
            Ok(json!({"ok":applied}))
        }
        "settle" => {
            let settled = ctrl
                .advance_transition_recovery_settlement(namespace, &request, BUDGET)
                .await?;
            if settled.promoted_ranges != 1 {
                return Ok(json!({"ok":false}));
            }
            let completion = ctrl
                .record_transition_recovery_directory_completion(namespace, &request, BUDGET)
                .await?;
            let released = ctrl
                .release_transition_recovery_serving(namespace, &request, completion, BUDGET)
                .await?;
            Ok(json!({"ok":true,"completion":released}))
        }
        "retire" => {
            let completion = serde_json::from_value(body["completion"].clone())?;
            let status = ctrl
                .advance_transition_recovery_retirement(
                    namespace, &request, completion, &authority, BUDGET,
                )
                .await?;
            Ok(
                json!({"ok":status.retired_histories==status.total_histories && status.fleet_slot_released}),
            )
        }
        _ => anyhow::bail!("unknown stable recovery action"),
    }
}
