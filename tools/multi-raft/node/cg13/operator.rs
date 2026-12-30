// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One-shot CG-13 directory, fence and recovery steps. Each step reads its
//! input from the staged step file and prints one JSON line. Recovery steps
//! verify the controller's persisted permanent fence receipt; only `fence`
//! and `seed` supply the certificate.

use super::*;

pub(super) async fn run(
    domain: &ExecutionDomain,
    config: &Config,
    step: &Step,
    data: &std::path::Path,
) -> Result<()> {
    let app = service::application(false)?;
    let schema = app.class.schema_digest();
    let name = step.input["step"].as_str().context("operator step name")?;
    if name == "init" {
        return init(domain, config, schema).await;
    }
    let directory = config.directory(schema).await?;
    let request = || -> Result<CellGroupRecoveryRequest> {
        let bytes = hex::decode(step.input["request"].as_str().context("request")?)?;
        Ok(directory.decode_group_recovery(&bytes)?)
    };
    let authority = || -> Result<CellGroupPermanentFenceAuthority> {
        let authority = CellGroupPermanentFenceAuthority::new(config.fence_public)?;
        match step.input["certificate"].as_str() {
            Some(text) => Ok(authority.with_certificate(hex::decode(text)?)?),
            None => Ok(authority),
        }
    };
    match name {
        "split" => split(&directory, config, step).await,
        "plan" => {
            let index = step.input["group"].as_u64().context("source group")? as usize;
            ensure!(config.indexes().contains(&index), "unknown source group");
            let hold: CellGroupArchiveHold =
                serde_json::from_value(step.input["hold"].clone()).context("source hold")?;
            // A published split child is static after its parent retires;
            // its birth is the selected one.
            let source = if index < config.groups() {
                directory
                    .materialize_group_birth(&directory.prepare_group_birth(config.spec(index)?)?)
                    .await?
            } else {
                directory
                    .materialize_selected_history(source_history(index)?)
                    .await?
            };
            let target =
                directory.prepare_group_birth(config.replacement(source.route(), index)?)?;
            let view = directory.observe().await?;
            let operation = ProposalId::new([0x90 + index as u8; 16])?;
            // A sealed, unpublished split binds its only parent's recovery.
            let request = match step.input["transition"].as_str() {
                Some(text) => directory.prepare_transition_group_recovery(
                    &view,
                    operation,
                    &directory.decode_mutation(&hex::decode(text)?)?,
                    &source,
                    &target,
                    hold,
                )?,
                None => {
                    directory.prepare_group_recovery(&view, operation, &source, &target, hold)?
                }
            };
            output(
                json!({"request": hex::encode(request.encode()), "digest": hex::encode(request.digest())}),
            )
        }
        "fence" => {
            let proof =
                fenced(domain, config, data, &directory, &request()?, &authority()?).await?;
            output(json!({"fenced": true, "request": hex::encode(proof.request().digest())}))
        }
        "seed" => {
            ensure!(step.generation == 1, "replacement seed only");
            let authority = authority()?;
            let proof = fenced(domain, config, data, &directory, &request()?, &authority).await?;
            let route = proof.request().replacement().route().clone();
            let base = data.join("state").join(history_text(&route.history));
            let rooted = config.rooted;
            let destination = domain
                .blocking(move || physical::Physical::open(&base, rooted)?.archive(route))?
                .await??;
            let prepared = recovery_pool()?
                .prepare(
                    domain,
                    proof,
                    destination,
                    physical::scratch(8)?,
                    data.into(),
                )
                .await?;
            let mode = if step.retained {
                LogOpenMode::Resume
            } else {
                LogOpenMode::Create
            };
            let log = ReplicaLog::open(
                config.log_options(step, data, mode)?,
                Arc::new(DirectFileSystem),
            )
            .await?;
            let seeded = directory
                .seed_group_recovery(domain, prepared, &log, &authority)
                .await?;
            let value = json!({
                "seeded": true,
                "member": seeded.group().identity().member.get(),
                "binding": hex::encode(seeded.binding()),
                "cells": seeded.manifest().pinned_images(),
            });
            drop(seeded);
            log.close().await?;
            output(value)
        }
        "transfer-archive" => transfer_archive(domain, &directory, config, step, data).await,
        "bind-archive" => {
            // A published split child needs its own archive binding before its
            // archive owners can publish.
            let index = step.input["group"].as_u64().context("group")? as usize;
            ensure!(config.indexes().contains(&index), "unknown group");
            let birth = directory
                .materialize_selected_history(source_history(index)?)
                .await?;
            directory
                .prepare_group_archive_binding(
                    domain,
                    &CellGroupArchivePool::new(Default::default())?,
                    &birth,
                )
                .await?
                .commit(domain)
                .await?;
            output(json!({"bound": true}))
        }
        "publish-transfer" => {
            let plan = directory.decode_mutation(&hex::decode(
                step.input["transition"].as_str().context("transition")?,
            )?)?;
            directory
                .publish_transfer(
                    domain,
                    &CellGroupArchivePool::new(Default::default())?,
                    &plan,
                )
                .await?;
            output(json!({"published": true}))
        }
        "publish" => {
            directory
                .publish_group_recovery(&request()?, &authority()?)
                .await?;
            output(json!({"published": true}))
        }
        "target-archive" => {
            let birth = directory
                .materialize_selected_group(request()?.replacement().route())
                .await?;
            directory
                .prepare_group_archive_binding(
                    domain,
                    &CellGroupArchivePool::new(Default::default())?,
                    &birth,
                )
                .await?
                .commit(domain)
                .await?;
            output(json!({"bound": true}))
        }
        _ => anyhow::bail!("unknown CG-13 operator step"),
    }
}

/// Plan, prepare and authorize the seal of group 0's split at `pivot`. The
/// split then owns the topology and can no longer be cancelled.
async fn split(directory: &RangeDirectory, config: &Config, step: &Step) -> Result<()> {
    let pivot = step.input["pivot"].as_str().context("split pivot")?;
    let source = directory
        .materialize_group_birth(&directory.prepare_group_birth(config.spec(0)?)?)
        .await?;
    let route = source.route().clone();
    let (left, right) = route
        .range
        .split(cell_routing_key(namespace_id()?, &CellId::new(pivot)?))
        .map_err(|_| anyhow::anyhow!("pivot does not split group 0"))?;
    let view = directory.observe().await?;
    let mut children = vec![];
    for (offset, range) in [left, right].into_iter().enumerate() {
        let child =
            directory.prepare_group_birth(config.child(config.groups() + offset, range)?)?;
        directory.reserve_group_birth(&child).await?;
        children.push(child.route().clone());
    }
    let plan = directory.prepare_replacement(
        &view,
        ProposalId::new([0xa0; 16])?,
        std::slice::from_ref(&route),
        &children,
    )?;
    directory.plan_transition(&plan).await?;
    directory.prepare_transition(&plan, [0xa1; 32]).await?;
    directory.authorize_transition_seal(&plan).await?;
    output(json!({
        "transition": hex::encode(plan.encode()),
        "children": children.iter().map(|route| history_text(&route.history)).collect::<Vec<_>>(),
    }))
}

/// Verify and record the split's transfer archive: the sealed parent's
/// closure, partitioned into the installed children's genesis images.
async fn transfer_archive(
    domain: &ExecutionDomain,
    directory: &RangeDirectory,
    config: &Config,
    step: &Step,
    data: &std::path::Path,
) -> Result<()> {
    let plan = directory.decode_mutation(&hex::decode(
        step.input["transition"].as_str().context("transition")?,
    )?)?;
    let hold = directory
        .sealed_source_holds(&plan)
        .await?
        .into_iter()
        .next()
        .context("sealed source hold")?;
    let parent = directory
        .materialize_group_birth(&directory.prepare_group_birth(config.spec(0)?)?)
        .await?;
    let markers = directory
        .installed_transfer_children(&plan)
        .await?
        .context("installed children")?;
    let rooted = config.rooted;
    let base = data.join("sealed-parent");
    let store = physical::Physical::open(&base, rooted)?.archive(parent.route().clone())?;
    let receiver =
        physical::checkpoint_pool()?.receive_archive(store, physical::scratch(8)?, base)?;
    let mut targets = vec![];
    for marker in &markers {
        let route = marker.route().clone();
        let base = data.join("transfer").join(history_text(&route.history));
        targets.push(CellGroupTransferTarget {
            store: physical::Physical::open(&base, rooted)?.archive(route)?,
            scratch: physical::scratch(8)?,
            directory: base,
        });
    }
    directory
        .verify_and_record_transfer_archive(
            domain,
            &plan,
            CellGroupTransitionPreparationInputs {
                archives: CellGroupArchivePool::new(Default::default())?,
                tails: CellGroupArchiveTailPool::new(Default::default())?,
                restore: recovery_pool()?,
                sources: vec![CellGroupTransitionSource {
                    birth: parent,
                    hold,
                    receiver,
                }],
                targets,
            },
        )
        .await?;
    output(json!({"archived": true}))
}

/// Create the namespace, reserve and publish every source group, and bind
/// each group's archive.
async fn init(domain: &ExecutionDomain, config: &Config, schema: [u8; 32]) -> Result<()> {
    let catalog = Catalog::new(config.store()?, Default::default())?;
    let namespace = catalog.open_namespace(super::namespace(schema)?).await?;
    let directory = RangeDirectory::new(namespace, Default::default())?;
    let mut births = vec![];
    for index in 0..config.groups() {
        let birth = directory.prepare_group_birth(config.spec(index)?)?;
        directory.reserve_group_birth(&birth).await?;
        births.push(birth);
    }
    let routes = births
        .iter()
        .map(|birth| birth.route().clone())
        .collect::<Vec<_>>();
    let mutation = directory.prepare_initialization(ProposalId::new([7; 16])?, &routes)?;
    directory.publish(&mutation).await?;
    for birth in &births {
        let birth = directory.materialize_group_birth(birth).await?;
        directory
            .prepare_group_archive_binding(
                domain,
                &CellGroupArchivePool::new(Default::default())?,
                &birth,
            )
            .await?
            .commit(domain)
            .await?;
    }
    output(json!({"initialized": true, "groups": routes.len()}))
}

/// Verify the selected source closure from RustFS and enter or reopen the fence.
async fn fenced(
    domain: &ExecutionDomain,
    config: &Config,
    data: &std::path::Path,
    directory: &RangeDirectory,
    request: &CellGroupRecoveryRequest,
    authority: &CellGroupPermanentFenceAuthority,
) -> Result<FencedCellGroupRecovery> {
    let route = request.source().route().clone();
    let rooted = config.rooted;
    let base = data.join("cold-source-verifier");
    let store = domain
        .blocking(move || physical::Physical::open(&base, rooted)?.archive(route))?
        .await??;
    Ok(Box::pin(directory.fence_group_recovery(
        domain,
        &CellGroupArchivePool::new(Default::default())?,
        &CellGroupArchiveTailPool::new(Default::default())?,
        request,
        physical::checkpoint_pool()?.receive_archive(store, physical::scratch(8)?, data.into())?,
        authority,
    ))
    .await?)
}
