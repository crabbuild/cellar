// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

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
            // Recovery imports the held image into a new history. Its first
            // sequence is always one, independent of the source high water.
            ensure!(
                status == 200
                    && reply["sequence"].as_u64() == Some(1)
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
        // Measure the recovery gap in original commands at the frozen cut,
        // before redelivery or same-ID reconciliation can mask a missing row.
        let missing = self
            .submitted
            .iter()
            .filter(|(path, call)| after[path.name()][0].as_str() != Some(call.identity.as_str()))
            .count();
        eprintln!(
            "queue recovery minimum={} source_sequence={confirmed} origin_sequence=1 confirmed_commands={} lost_commands={missing}",
            d.configuration.minimum,
            self.submitted.len()
        );
        ensure!(
            missing == 0 && pending == after,
            "changed cold queue {after}"
        );
        let expected = self.expected(false);
        wait_for_settlement("p0", &expected, Duration::from_secs(390), || {
            events::query(&restored, 1, "p0", "cell-queue-state")
        })
        .await?;
        for (slot, path) in Path::APPLICATION.into_iter().enumerate() {
            self.replay(&restored, slot, path, faults, None).await?;
        }
        Ok(())
    }
}
