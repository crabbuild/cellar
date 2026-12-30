// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Stop the deployment's own RustFS, measure actual coverage lag, recover
//! and compare a separately replayed SQLite image to the producer ledger.
use super::*;
use crate::primitive_leader::settled;
use std::collections::BTreeSet;

async fn sample(d: &Deployment, slot: usize) -> Result<Value> {
    let (status, observation) = d
        .post(
            &format!("{}/queue-archive/status", d.slots[slot].command),
            &Value::Null,
        )
        .await?;
    ensure!(status == 200, "archive sample: {status} {observation}");
    Ok(observation)
}

fn files(sample: &Value) -> Result<BTreeSet<String>> {
    let files: BTreeSet<String> = serde_json::from_value(sample["files"].clone())?;
    ensure!(!files.is_empty());
    Ok(files)
}

fn broadcast(faults: &mut Faults, kind: &'static str, id: &str) {
    for path in Path::APPLICATION {
        faults.push(path, kind, id);
    }
}

impl Jobs {
    pub(super) async fn archive(
        &mut self,
        d: &Deployment,
        plan: &Plan,
        lab: &mut Lab,
        faults: &mut Faults,
    ) -> Result<()> {
        let store = plan
            .rustfs
            .container
            .as_deref()
            .context("RustFS identity")?;
        let owner = settled(d, &[0, 1, 2], "probe", |_, _| true).await?.member - 1;
        let initial = sample(d, owner).await?;
        let prior = files(&initial)?;
        let id = format!("{}:1", events::identity()?);
        let horizon = cellule::asyncrt::wall_ms() + 120_000;
        let submit = |timeout: &str| {
            d.client
                .post(format!(
                    "{}/sdk/p0/cell-queue-submit",
                    d.slots[owner].command
                ))
                .bearer_auth(&d.token)
                .header("x-command-id", &id)
                .header("x-retry-until-ms", horizon.to_string())
                .header("x-command-timeout-ms", timeout.to_owned())
                .body("bounds/sdk")
                .send()
        };
        let stopped = lab.action(Action::StoreDown, owner as u64).await?;
        ensure!(stopped.store.as_deref() == Some(store));
        broadcast(faults, "rustfs-unavailable", store);
        let during = async {
            let response = submit("2500").await?;
            let status = response.status();
            let body: Value = response.json().await?;
            if d.configuration.minimum == "quorum" {
                ensure!(
                    status == 200 && body["durability"] == "quorum" && body["result"][0] == id,
                    "quorum outage: {status} {body}"
                );
            } else {
                ensure!(
                    (status == 504 && body["ambiguous"] == true)
                        || (status == 503
                            && body["ambiguous"] == false
                            && body["failure"].is_string()),
                    "S3 outage: {status} {body}"
                );
            }
            let delayed = sample(d, owner).await?;
            let applied = delayed["applied"].as_u64().context("applied")?;
            ensure!(
                delayed["settlement"]["max_bytes"] == initial["settlement"]["max_bytes"]
                    && delayed["settlement"]["max_items"] == initial["settlement"]["max_items"]
            );
            if d.configuration.minimum == "quorum" {
                ensure!(
                    applied > initial["applied"].as_u64().context("initial apply")?
                        && delayed["published"]
                            .as_u64()
                            .is_none_or(|index| index < applied)
                );
            }
            broadcast(faults, "archive-debt-bounded", &id);
            Ok::<_, anyhow::Error>(())
        }
        .await;
        let resumed = lab.action(Action::StoreUp, owner as u64).await?;
        ensure!(resumed.store.as_deref() == Some(store));
        during?;
        broadcast(faults, "rustfs-returned", store);
        let receipt = submit("30000").await?;
        let status = receipt.status();
        let reply: Value = receipt.json().await?;
        ensure!(
            status == 200
                && reply["durability"] == d.configuration.minimum
                && reply["result"]
                    == json!([id, "sdk", "PayloadTooLarge", 0, 16, "CapabilityMissing"]),
            "outage receipt: {status} {reply}"
        );
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            self.submit(d, slot, path, faults, "archive").await?;
        }
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            self.replay(d, slot, path, faults, None).await?;
        }
        let mut expected: Vec<_> = self
            .submitted
            .iter()
            .map(|(p, call)| (p.name(), call.identity.as_str(), "[1,2,1,1]"))
            .collect();
        expected.sort_unstable();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            let current = sample(d, owner).await?;
            let now = files(&current)?;
            if let Some(removed) = prior.difference(&now).next() {
                broadcast(faults, "log-reclaimed", removed);
                break;
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "no original segment reclaimed: {prior:?} / {now:?}"
            );
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
        let leader = settled(d, &[0, 1, 2], "probe", |_, _| true).await?.member - 1;
        // A Quorum receipt can precede object-store publication. Wait for an
        // advisory observation, then verify the held cut and replay its bytes.
        // Never retry a failed verification or accept an earlier manifest.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            let coverage = sample(d, leader).await?;
            let applied = coverage["applied"].as_u64().context("last applied")?;
            if coverage["published"].as_u64() == Some(applied) {
                break;
            }
            ensure!(
                tokio::time::Instant::now() < deadline,
                "archive behind at {applied}: {coverage}"
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        let url = format!("{}/queue-archive/restore", d.slots[leader].command);
        let (status, restored) = d.post(&url, &Value::Null).await?;
        ensure!(
            status == 200
                && restored["image"] == d.configuration.image
                && restored["remaining"] == 0
                && restored["index"].as_u64().is_some_and(|n| n > 0)
                && restored["rows"] == json!(expected),
            "archive replay: {status} {restored}"
        );
        for (path, call) in &self.submitted {
            faults.push(*path, "archive-restored", &call.identity);
        }
        Ok(())
    }
}
