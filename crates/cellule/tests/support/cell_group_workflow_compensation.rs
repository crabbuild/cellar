// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! The committed compensation prefix survives restart and leader transfer.
use super::*;
use cellule::bucket::{BlobConditions, BlobRange, BlobRead, Bucket};
use cellule::raft::hosting::{LogOpenMode, NodeRaft, RaftCellsOperator};
use futures_util::TryStreamExt as _;

pub(super) const BUCKET: &str = "workflow-compensation-effects";
const INSTANCE: &str = "cancel-restart";
const WAITING: &str = "cutover-waiting";
const DEFINITION_VERSION: &str = "cancel-restart-v1";

#[derive(Clone, Copy, Debug)]
pub(super) enum Cut {
    RetainedRestart,
    LiveTransfer,
}

pub(super) fn original_definition() -> cellule::sdk::workflow::Definition {
    definition(DEFINITION_VERSION)
}

fn definition(version: &str) -> cellule::sdk::workflow::Definition {
    use cellule::sdk::workflow::{Definition, DefinitionEdge, DefinitionKind, DefinitionNode};
    Definition {
        version: version.into(),
        nodes: ["reserve", "charge"]
            .into_iter()
            .map(|name| DefinitionNode {
                id: name.into(),
                label: name.into(),
                kind: DefinitionKind::Activity,
                step: Some(name.into()),
                description: String::new(),
            })
            .collect(),
        edges: vec![DefinitionEdge {
            from: "reserve".into(),
            to: "charge".into(),
            label: String::new(),
        }],
    }
}

async fn qualify_redeployment(
    cluster: &mut ManagedCluster,
    generation: u8,
    signals: Arc<contract::Signals>,
) -> Result<()> {
    let proposals = [
        ("changed code", [95; 32], Some(original_definition())),
        (
            "changed definition",
            WORKFLOW_DEFINITION,
            Some(definition("replacement")),
        ),
        ("removed Workflow binding", WORKFLOW_DEFINITION, None),
    ];
    ensure!(cluster.fixtures.len() == proposals.len());
    let class = cellule::deploy::workflow_class(contract::SCRIPT);
    for (slot, (change, digest, definition)) in proposals.into_iter().enumerate() {
        let probes = Arc::new(contract::Signals {
            compensation_provider: signals.compensation_provider,
            ..Default::default()
        });
        let mut candidate = cluster.fixtures[slot].clone();
        let assigned = &candidate.additional_namespaces[0].namespace;
        let binding =
            definition.map(
                |definition| cellule::application::workflow::BindingSettings {
                    definition: Some(definition),
                    ..Default::default()
                },
            );
        let removed = binding.is_none();
        let (application, configuration) =
            application_with_sink(probes.clone(), true, digest, binding, Arc::default())?;
        match (removed, application.resolve_raft_class(&class)) {
            (false, Ok(class)) => ensure!(class.schema_digest() != assigned.schema_digest),
            (true, Err(RegistrationError::UnknownClass(_))) => (),
            _ => anyhow::bail!("{change} did not alter the retained Workflow contract"),
        }
        candidate.application = application;
        candidate.configuration = Some(configuration);
        let process = generation
            .checked_add(u8::try_from(slot)?)
            .context("Workflow redeployment boot generation exhausted")?;
        let node = candidate.start_node(cluster.roots[slot].path()).await?;
        let attempt = Box::pin(async {
            let (mut config, services) = candidate
                .config(&node, LogOpenMode::Resume, process)
                .await?;
            managed_fixture::archives::configure(&mut config);
            Ok::<_, anyhow::Error>(
                NodeRaft::new(&node)
                    .start_raft_cells(config, services)
                    .await,
            )
        })
        .await;
        node.shutdown(cellule::sdk::ShutdownMode::Preserve).await?;
        let error = match attempt? {
            Ok(_) => anyhow::bail!("{change} admitted over pending Workflow compensation"),
            Err(error) => error,
        };
        ensure!(
            matches!(
                error.downcast_ref::<RegistrationError>(),
                Some(RegistrationError::ContractMismatch)
            ),
            "{change} refused for another reason: {error:#}"
        );
        ensure!(
            probes.v2_forward.load(Ordering::SeqCst) == 0
                && probes.v2_rollback.lock().unwrap().is_empty(),
            "{change} entered a Workflow callback before refusal"
        );
    }
    let (application, configuration) = application_with_sink(
        signals,
        true,
        WORKFLOW_DEFINITION,
        Some(cellule::application::workflow::BindingSettings {
            definition: Some(original_definition()),
            ..Default::default()
        }),
        Arc::default(),
    )?;
    for fixture in &mut cluster.fixtures {
        fixture.application = application.clone();
        fixture.configuration = Some(configuration.clone());
    }
    Ok(())
}

async fn qualify_fresh_root(rooted: bool, real_rustfs: bool) -> Result<()> {
    let store = Arc::new(if real_rustfs {
        catalog_fault::Store::around(rustfs::store("workflow-replacement-root", rooted)?)
    } else {
        catalog_fault::Store::default()
    });
    let replacement = definition("replacement");
    let (application, config) = application_with_sink(
        Arc::default(),
        true,
        [95; 32],
        Some(cellule::sdk::workflow::BindingSettings {
            definition: Some(replacement.clone()),
            ..Default::default()
        }),
        Arc::default(),
    )?;
    let mut fixture = Fixture::with_namespaces(
        rooted,
        &["Sink", &cellule::deploy::workflow_class(contract::SCRIPT)],
        application,
        store,
    )
    .await?;
    fixture.configuration = Some(config);
    fixture.effects = Some(RaftEffectOptions {
        callback_timeout_ms: CALLBACK_TIMEOUT_MS,
        ..Default::default()
    });
    let domain = fixture.domain.clone();
    let started = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await;
    let cluster = match started {
        Ok(cluster) => cluster,
        Err(error) => {
            domain.shutdown().await;
            return Err(error);
        }
    };
    let (result, groups) = domain
        .run(Box::pin(async {
            let mut groups = 1;
            let result = async {
                let group = named_service::activate(&cluster, "workflow").await?;
                groups = 2;
                managed_fixture::leader(&cluster.hosts, group).await?;
                call(&cluster, "create", "archive-outage").await?;
                state(&cluster, "archive-outage", "complete").await?;
                let (status, body) = operator(
                    &cluster,
                    "archive-outage",
                    json!({"operation":"status"}),
                    None,
                    true,
                )
                .await?;
                ensure!(
                    status.is_success()
                        && body["result"]["output"] == true
                        && body["result"]["definitionSnapshot"]["revision"]
                            == replacement.revision()?
                );
                Ok(())
            }
            .await;
            (result, groups)
        }))
        .await?;
    let closed =
        managed_fixture::close_group_nodes_with_groups(cluster.nodes, &cluster.hosts, groups).await;
    domain.shutdown().await;
    result.and(closed)
}

async fn generation(cluster: &ManagedCluster) -> Result<String> {
    let (status, body) = operator(
        cluster,
        INSTANCE,
        json!({"operation":"inspect"}),
        None,
        true,
    )
    .await?;
    ensure!(
        status == 200,
        "Workflow compensation inspect: {status} {body}"
    );
    Ok(body["result"]["generation"]
        .as_str()
        .context("Workflow compensation generation")?
        .to_owned())
}

async fn history_snapshot(cluster: &ManagedCluster) -> Result<serde_json::Value> {
    let mut cursor = 0u64;
    let mut events = Vec::new();
    let mut definitions = serde_json::Map::new();
    for _ in 0..64 {
        let (status, body) = operator(
            cluster,
            INSTANCE,
            json!({"operation":"history","cursor":cursor}),
            None,
            true,
        )
        .await?;
        let page = &body["result"];
        ensure!(
            status == 200 && page["instanceId"] == INSTANCE && page["cursor"] == cursor,
            "Workflow compensation history page at {cursor}: {status} {body}"
        );
        let done = page["done"]
            .as_bool()
            .context("Workflow history completion")?;
        let batch = page["events"]
            .as_array()
            .context("Workflow history events")?;
        ensure!(page["count"] == batch.len());
        for event in batch {
            cursor += 1;
            ensure!(
                event["eventId"].as_f64() == Some(cursor as f64),
                "Workflow history omitted or repeated event {cursor}: {event}"
            );
        }
        events.extend_from_slice(batch);
        for (generation, definition) in page["definitions"]
            .as_object()
            .context("Workflow history definitions")?
        {
            if let Some(previous) = definitions.insert(generation.clone(), definition.clone()) {
                ensure!(
                    &previous == definition,
                    "Workflow definition for {generation} changed between history pages"
                );
            }
        }
        if batch.is_empty() || done {
            return Ok(json!({"events":events,"definitions":definitions,"done":done}));
        }
    }
    anyhow::bail!("Workflow compensation history exceeded the fixture's page bound")
}

async fn transfer_owner(
    cluster: &ManagedCluster,
    history: GroupHistory,
    previous: usize,
) -> Result<()> {
    let successor = (previous + 1) % cluster.hosts.len();
    let member = MemberId::new(u64::try_from(successor)? + 1)?;
    let sender = RaftCellsOperator::new(&cluster.hosts[previous]).group(history)?;
    let target = RaftCellsOperator::new(&cluster.hosts[successor]).group(history)?;
    let before = sender.replication_status(TIMEOUT).await?;
    sender
        .transfer_leadership(
            LeadershipTransfer {
                target: member,
                expected_term: before.term,
                expected_revision: before.membership_revision,
            },
            TIMEOUT,
        )
        .await
        .context("transfer the active compensation owner")?;
    let cut = cellule::asyncrt::timeout(TIMEOUT, async {
        loop {
            let state = target.status().await?;
            let former = sender.status().await?;
            if state.ready && state.leader == Some(member.get()) && former.leader == state.leader {
                break Ok::<_, anyhow::Error>(target.quorum_membership(TIMEOUT).await?);
            }
            cellule::asyncrt::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .context("election while the previous Workflow owner is still running")??;
    ensure!(
        cut.configuration().voters == [1, 2, 3],
        "Workflow election changed RF3 membership"
    );
    Ok(())
}

async fn provider_receipt(
    provider: &Bucket,
    identity: &str,
) -> Result<(String, Option<String>, i64)> {
    let key = format!("blob/{BUCKET}/{identity}");
    let BlobRead::Hit(receipt) = provider
        .get_blob(&key, BlobRange::Whole, &BlobConditions::default())
        .await?
    else {
        anyhow::bail!("provider has no receipt for the held compensation");
    };
    let bytes = receipt
        .body
        .try_concat()
        .await
        .map_err(anyhow::Error::msg)?;
    ensure!(bytes == b"undo-reserve");
    Ok((
        receipt.meta.etag.context("compensation receipt ETag")?,
        receipt.meta.version,
        receipt.meta.uploaded_ms,
    ))
}

pub(super) async fn exercise(
    cluster: &mut ManagedCluster,
    signals: &Arc<contract::Signals>,
    group: GroupHistory,
    cut: Cut,
    provider: &Bucket,
    profile: (bool, bool),
) -> Result<()> {
    let fresh_root = matches!(cut, Cut::RetainedRestart);
    if fresh_root {
        call(cluster, "create", WAITING).await?;
        state(cluster, WAITING, "waiting").await?;
        // Qualify the replacement while the old root still owns a waiting
        // step. Provisioning a fresh group must not consume an already
        // claimed compensation attempt's recovery budget.
        // Poll the second RF3 startup on its own task so the two clusters'
        // startup and workload frames do not share one debug-build stack.
        cluster.fixtures[0]
            .domain
            .spawn(Box::pin(qualify_fresh_root(profile.0, profile.1)))?
            .await??;
        state(cluster, WAITING, "waiting").await?;
    }
    call(cluster, "create", INSTANCE).await?;
    state(cluster, INSTANCE, "waiting").await?;
    let original = generation(cluster).await?;
    ensure!(signals.v2_forward.load(Ordering::SeqCst) == 2);
    call(cluster, "terminate-rollback", INSTANCE).await?;
    if let Err(error) =
        cellule::asyncrt::timeout(TIMEOUT, signals.rollback_started.notified()).await
    {
        let attempts = signals.v2_rollback.lock().unwrap().clone();
        let observed = call(cluster, "status", INSTANCE).await;
        return Err(error).context(format!(
            "first owner never entered the pending compensation: attempts={attempts:?} status={observed:?}"
        ));
    }
    let held_at = cellule::asyncrt::mono_ms();
    let first = [
        ("charge".into(), 1),
        ("charge".into(), 2),
        ("reserve".into(), 1),
    ];
    ensure!(signals.v2_rollback.lock().unwrap().as_slice() == first);
    ensure!(sink_effects(cluster, 149).await? == json!(["undo-charge"]));
    let receipts = signals.provider_receipts.lock().unwrap().clone();
    ensure!(receipts.len() == 1 && receipts[0].1);
    let effect_id = &receipts[0].0;
    let activity_key = signals
        .reserve_activity_key
        .lock()
        .unwrap()
        .clone()
        .context("reserve activity key")?;
    ensure!(&activity_key != effect_id);
    let original_receipt = provider_receipt(provider, effect_id).await?;
    let pending = history_snapshot(cluster).await?;
    let prefix = pending["events"].as_array().context("pending history")?;
    let definition = original_definition();
    let expected_definition =
        json!({"definition": &definition, "revision": definition.revision()?});
    ensure!(
        pending["done"] == false
            && pending["definitions"][original.as_str()] == expected_definition
            && prefix.iter().all(|event| event["generation"] == original),
        "pending history lost its original Workflow definition or generation"
    );
    for (kind, step, attempt) in [
        ("rollback_step_completed", "charge", 2.0),
        ("rollback_attempt_started", "reserve", 1.0),
    ] {
        ensure!(
            prefix
                .iter()
                .filter(|event| event["type"] == kind
                    && event["stepName"] == step
                    && event["attempt"].as_f64() == Some(attempt))
                .count()
                == 1,
            "missing or repeated Workflow event {kind} for {step} attempt {attempt}"
        );
    }

    let old_leader = managed_fixture::leader(&cluster.hosts, group).await?;
    let old_term = RaftCellsOperator::new(&cluster.hosts[old_leader])
        .group(group)?
        .replication_status(TIMEOUT)
        .await?
        .term;
    let boots: Vec<_> = cluster
        .hosts
        .iter()
        .map(|host| RaftCellsOperator::new(host).identity().process)
        .collect();
    match cut {
        Cut::RetainedRestart => {
            let callback_observations = signals.clone();
            named_service::restart_with_probe(cluster, move |cluster, generation| {
                Box::pin(qualify_redeployment(
                    cluster,
                    generation,
                    callback_observations,
                ))
            })
            .await?;
            ensure!(
                signals.hung_dropped.load(Ordering::SeqCst),
                "old callback was not joined"
            );
        }
        Cut::LiveTransfer => {
            transfer_owner(cluster, group, old_leader).await?;
            cellule::asyncrt::timeout(TIMEOUT, async {
                while !signals.hung_dropped.load(Ordering::SeqCst) {
                    cellule::asyncrt::sleep(Duration::from_millis(10)).await;
                }
            })
            .await
            .context("the live election did not fence the old Workflow callback")?;
        }
    }
    // The claim already holds a persisted lease for the original callback
    // budget plus one second. Let that lease become due and keep the ordinary
    // observation budget. No request to the instance can wake it here.
    let elapsed = Duration::from_millis(cellule::asyncrt::mono_ms().saturating_sub(held_at));
    let lease = Duration::from_millis(CALLBACK_TIMEOUT_MS + 1000);
    let remaining = (lease + TIMEOUT).saturating_sub(elapsed);
    cellule::asyncrt::timeout(remaining, signals.rollback_started.notified())
        .await
        .context("compensation did not resume by the original lease bound")?;
    ensure!(
        !signals.compensation_overlap.load(Ordering::SeqCst),
        "two owners entered the same pending compensation before the previous callback joined"
    );
    let observed_boots: Vec<_> = cluster
        .hosts
        .iter()
        .map(|host| RaftCellsOperator::new(host).identity().process)
        .collect();
    match cut {
        Cut::RetainedRestart => ensure!(boots
            .iter()
            .zip(&observed_boots)
            .all(|(before, after)| before != after)),
        Cut::LiveTransfer => ensure!(
            boots == observed_boots,
            "a voter restarted during live Workflow transfer"
        ),
    }
    let leader = managed_fixture::leader(&cluster.hosts, group).await?;
    ensure!(
        RaftCellsOperator::new(&cluster.hosts[leader])
            .group(group)?
            .replication_status(TIMEOUT)
            .await?
            .term
            > old_term
    );
    ensure!(generation(cluster).await? == original);
    ensure!(signals.v2_forward.load(Ordering::SeqCst) == 2);
    let mut expected = first.to_vec();
    expected.push(("reserve".into(), 1));
    ensure!(signals.v2_rollback.lock().unwrap().as_slice() == expected);
    ensure!(
        signals.provider_receipts.lock().unwrap().as_slice()
            == [(effect_id.clone(), true), (effect_id.clone(), false)],
        "the successor did not reconcile the first owner's exact provider operation"
    );
    ensure!(provider_receipt(provider, effect_id).await? == original_receipt);
    ensure!(sink_effects(cluster, 150).await? == json!(["undo-charge"]));
    ensure!(
        history_snapshot(cluster).await? == pending,
        "owner cut {cut:?} changed the proven history prefix"
    );

    signals.release_rollback.notify_one();
    let final_status = state(cluster, INSTANCE, "terminated").await?;
    ensure!(
        final_status["rollback"]["outcome"] == "complete",
        "{final_status}"
    );
    ensure!(sink_effects(cluster, 151).await? == json!(["undo-charge", "undo-reserve"]));
    ensure!(provider_receipt(provider, effect_id).await? == original_receipt);
    let terminal = history_snapshot(cluster).await?;
    let events = terminal["events"].as_array().context("terminal history")?;
    ensure!(
        terminal["done"] == true
            && terminal["definitions"] == pending["definitions"]
            && events.starts_with(prefix)
            && events[prefix.len()..]
                .iter()
                .filter(|event| event["type"] == "rollback_step_completed"
                    && event["stepName"] == "reserve"
                    && event["attempt"].as_f64() == Some(1.0)
                    && event["generation"] == original)
                .count()
                == 1,
        "completion changed prior history or did not settle the retained reserve attempt"
    );
    let history = call_at(cluster, leader, "history", INSTANCE).await?;
    let completed: Vec<_> = history
        .as_array()
        .context("Workflow compensation history")?
        .iter()
        .filter(|event| event["type"] == "rollback_step_completed")
        .map(|event| &event["step"])
        .collect();
    ensure!(
        completed == [&json!("charge"), &json!("reserve")],
        "{history}"
    );

    call(cluster, "delete", INSTANCE).await?;
    call(cluster, "create", INSTANCE).await?;
    state(cluster, INSTANCE, "waiting").await?;
    ensure!(generation(cluster).await? != original);
    let (status, body) = operator(
        cluster,
        INSTANCE,
        json!({"operation":"terminate", "rollback":true}),
        Some(&original),
        true,
    )
    .await?;
    ensure!(
        status == 400
            && body["error"]
                .as_str()
                .is_some_and(|error| error.contains("generation changed")),
        "stale cancellation: {status} {body}"
    );
    state(cluster, INSTANCE, "waiting").await?;
    ensure!(sink_effects(cluster, 152).await? == json!(["undo-charge", "undo-reserve"]));
    if fresh_root {
        call(cluster, "event", WAITING).await?;
        state(cluster, WAITING, "complete").await?;
        let (status, body) =
            operator(cluster, WAITING, json!({"operation":"status"}), None, true).await?;
        ensure!(status.is_success() && body["result"]["output"] == "recovered");
        ensure!(
            signals.first.load(Ordering::SeqCst) == 1 && signals.last.load(Ordering::SeqCst) == 1
        );
    }
    Ok(())
}
