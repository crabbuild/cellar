// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exercise each declared scenario through a real Cellule node.
use anyhow::{ensure, Context as _, Result};
use cellule::sdk::{Application, NodeOutcome, ShutdownMode};
use serde_json::Value;
use std::{sync::Arc, time::Duration};

async fn compare(address: &str, profile: &str) -> Result<()> {
    let reference: Value = serde_json::from_str(include_str!(
        "../../../../tools/qualification/workerd/reference.json"
    ))?;
    let profiles: std::collections::BTreeMap<String, Vec<String>> = serde_json::from_str(
        include_str!("../../../../tools/qualification/workerd/profiles.json"),
    )?;
    let divergences: Value = serde_json::from_str(include_str!(
        "../../../../tools/qualification/workerd/divergences.json"
    ))?;
    let cases = reference["cases"]
        .as_object()
        .context("missing reference cases")?;
    ensure!(
        profiles.len() == cases.len() && profiles.keys().all(|name| cases.contains_key(name)),
        "case set changed"
    );
    let client = reqwest::Client::builder()
        .no_proxy()
        .timeout(Duration::from_secs(20))
        .redirect(reqwest::redirect::Policy::none())
        .build()?;
    let mut count = 0;
    for (name, participants) in profiles {
        if !participants.iter().any(|p| p == profile) {
            continue;
        }
        let key = format!("{profile}/{name}");
        let response = client
            .get(format!("{address}/{name}"))
            .send()
            .await
            .with_context(|| key.clone())?;
        let status = response.status();
        let bytes = response.bytes().await?;
        ensure!(
            status == 200,
            "{key}: {status} {}",
            String::from_utf8_lossy(&bytes)
        );
        let actual: Value = serde_json::from_slice(&bytes).with_context(|| key.clone())?;
        let expected = &cases[&name];
        if let Some(known) = divergences.get(&key) {
            ensure!(
                actual != *expected && known.get("actual") == Some(&actual),
                "{key}: changed or resolved divergence, got {actual}"
            );
            eprintln!("{key} known divergence {}", known["reason"]);
        } else {
            ensure!(
                &actual == expected,
                "{key}: expected {expected}, got {actual}"
            );
            eprintln!("{key} matched {actual}");
        }
        count += 1;
    }
    ensure!(count > 0, "empty profile {profile}");
    Ok(())
}

pub fn check(
    application: Arc<dyn Application>,
    profile: &str,
    stopped: impl FnOnce(NodeOutcome),
) -> Result<()> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()?
        .block_on(async {
            let directory = tempfile::tempdir()?;
            let (node, address) =
                crate::native::start_configured(directory.path(), application, |config, _, _| {
                    // Match the Workers compatibility fixtures. This checks behavior, not latency.
                    config.runtime.handler_budget = Duration::from_secs(15);
                })
                .await?;
            let result = compare(&address, profile).await;
            let outcome = node.shutdown(ShutdownMode::Preserve).await?;
            stopped(outcome.clone());
            let NodeOutcome::Stopped(report) = outcome else {
                anyhow::bail!("node failed")
            };
            ensure!(
                report.application_work_drained && !report.drain_timed_out,
                "incomplete shutdown: {report:?}"
            );
            result
        })
}
