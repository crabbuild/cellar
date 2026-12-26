// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Abandon the original three disks, preserving the signed rustfs recovery
//! intents and only their pre-loss command and query identities.
use super::*;

impl Jobs {
    pub(super) async fn disaster(
        &mut self,
        d: &Deployment,
        lab: &mut Lab,
        faults: &mut Faults,
    ) -> Result<()> {
        ensure!(d.slots.len() == 6);
        let pending = self.pending(d, faults, "disaster").await?;
        let (code, token) = d
            .post(
                &format!("{}/queue-disaster", d.slots[0].command),
                &Value::Null,
            )
            .await?;
        ensure!(
            code == 200 && token["token"].is_string(),
            "failed to select archived queue: {code} {}",
            token["failure"]
        );
        let confirmed = token["sequence"]
            .as_u64()
            .context("last confirmed queue position")?;
        lab.action(Action::Recover, 0).await?;
        let old = [&d.slots[0], &d.slots[1], &d.slots[2]];
        faults.physical("old-writers-fenced", &old);
        faults.physical("voter-disk-erased", &old);
        let restored = d.restored()?;
        let mut nodes = std::collections::BTreeSet::new();
        for slot in &restored.slots {
            let (status, reply) = d
                .post(&format!("{}/queue-disaster", slot.command), &token)
                .await?;
            // This run fences after the archive has caught up. Report the
            // observed loss independently from the pending-state comparison.
            if let Some(recovered) = reply["sequence"].as_u64() {
                eprintln!(
                    "queue recovery minimum={} confirmed={confirmed} recovered={recovered} lost={}",
                    d.configuration.minimum,
                    confirmed.saturating_sub(recovered)
                );
            }
            ensure!(
                status == 200
                    && reply["sequence"].as_u64() == Some(confirmed)
                    && reply["rejected"] == true
                    && reply["incarnation"] == hex::encode([155; 16])
                    && nodes.insert(reply["node"].as_str().context("node")?.to_owned()),
                "restored quorum proof failed: {status} {reply}"
            );
        }
        let voters = [&d.slots[3], &d.slots[4], &d.slots[5]];
        faults.physical("fresh-quorum", &voters);
        faults.physical("fresh-incarnation", &voters);
        faults.physical("old-token-refused", &voters);
        let after = events::query(&restored, 0, "p0", "cell-queue-state").await?;
        ensure!(pending == after, "changed cold queue {after}");
        let expected = self.expected(false);
        wait_for_settlement("p0", &expected, Duration::from_secs(145), || {
            events::query(&restored, 1, "p0", "cell-queue-state")
        })
        .await?;
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            self.replay(&restored, slot, path, faults, None).await?;
        }
        Ok(())
    }
}
