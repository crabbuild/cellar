// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! The committed compensation prefix survives shutdown of its active owner.
use super::*;

const INSTANCE: &str = "cancel-restart";

async fn refuse_changed_definition(cluster: &ManagedCluster, generation: u8) -> Result<()> {
    let (application, configuration) = application_with_sink(
        Arc::new(contract::Signals::default()),
        false,
        true,
        [95; 32],
    )?;
    let mut candidate = cluster.fixtures[0].clone();
    candidate.application = application;
    candidate.configuration = Some(configuration);
    let node = candidate.start_node(cluster.roots[0].path()).await?;
    let attempt = Box::pin(async {
        let (mut config, services) = candidate
            .config(&node, LogOpenMode::Resume, generation)
            .await?;
        managed_fixture::archives::configure(&mut config);
        Ok::<_, anyhow::Error>(node.start_raft_cells(config, services).await)
    })
    .await;
    node.shutdown(cellar::sdk::ShutdownMode::Preserve).await?;
    let error = match attempt? {
        Ok(_) => anyhow::bail!("changed Workflow definition admitted over pending compensation"),
        Err(error) => error,
    };
    ensure!(
        matches!(
            error.downcast_ref::<RegistrationError>(),
            Some(RegistrationError::ContractMismatch)
        ),
        "changed Workflow definition refused for another reason: {error:#}"
    );
    Ok(())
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

pub(super) async fn exercise(
    cluster: &mut ManagedCluster,
    signals: &contract::Signals,
    group: GroupHistory,
) -> Result<()> {
    call(cluster, "create", INSTANCE).await?;
    state(cluster, INSTANCE, "waiting").await?;
    let original = generation(cluster).await?;
    ensure!(signals.v2_forward.load(Ordering::SeqCst) == 2);
    call(cluster, "terminate-rollback", INSTANCE).await?;
    if let Err(error) = cellar::asyncrt::timeout(TIMEOUT, signals.rollback_started.notified()).await
    {
        let attempts = signals.v2_rollback.lock().unwrap().clone();
        let observed = call(cluster, "status", INSTANCE).await;
        return Err(error).context(format!(
            "first owner never entered the pending compensation: attempts={attempts:?} status={observed:?}"
        ));
    }
    let held_at = cellar::asyncrt::mono_ms();
    let first = [
        ("charge".into(), 1),
        ("charge".into(), 2),
        ("reserve".into(), 1),
    ];
    ensure!(signals.v2_rollback.lock().unwrap().as_slice() == first);
    ensure!(sink_effects(cluster, 149).await? == json!(["undo-charge"]));

    let old_leader = managed_fixture::leader(&cluster.hosts, group).await?;
    let old_term = cluster.hosts[old_leader]
        .group(group)?
        .replication_status(TIMEOUT)
        .await?
        .term;
    named_service::restart_with_probe(cluster, |cluster, generation| {
        Box::pin(refuse_changed_definition(cluster, generation))
    })
    .await?;
    ensure!(
        signals.hung_dropped.load(Ordering::SeqCst),
        "old callback was not joined"
    );
    // The claim already holds a persisted lease for the original callback
    // budget plus one second. Let that lease become due and keep the ordinary
    // observation budget. No request to the instance can wake it here.
    let elapsed = Duration::from_millis(cellar::asyncrt::mono_ms().saturating_sub(held_at));
    let lease = Duration::from_millis(CALLBACK_TIMEOUT_MS + 1000);
    let remaining = (lease + TIMEOUT).saturating_sub(elapsed);
    cellar::asyncrt::timeout(remaining, signals.rollback_started.notified())
        .await
        .context("retained compensation did not resume by the original lease bound")?;
    let leader = managed_fixture::leader(&cluster.hosts, group).await?;
    ensure!(
        cluster.hosts[leader]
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
    ensure!(sink_effects(cluster, 150).await? == json!(["undo-charge"]));

    signals.release_rollback.notify_one();
    let final_status = state(cluster, INSTANCE, "terminated").await?;
    ensure!(
        final_status["rollback"]["outcome"] == "complete",
        "{final_status}"
    );
    ensure!(sink_effects(cluster, 151).await? == json!(["undo-charge", "undo-reserve"]));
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
    Ok(())
}
