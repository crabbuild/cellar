// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Wait for fleet-wide barriers without interrupting the current Foca owner.
//! The writer independently rechecks the proposed transition at the CAS cut.
use super::{tls::Rotation, *};
use crate::{
    asyncrt,
    raft::fleet_catalog::{FleetTrustSnapshot, TrustStage},
};
use std::time::Duration;
use tokio::sync::{mpsc, watch};

enum Step {
    Install(Box<Prepared>),
    Wait,
    Done(u64),
}

pub(super) struct Prepared {
    pub(super) options: RaftFocaOptions,
    // Only a final step without local peers can retire roots without
    // exchange evidence. Recheck that premise at every publication cut.
    pub(super) requires_singleton: bool,
}

impl Prepared {
    fn install(options: RaftFocaOptions) -> Step {
        Step::Install(Box::new(Self {
            options,
            requires_singleton: false,
        }))
    }

    pub(super) fn needs_exchange(&self, trust: &FleetTrustSnapshot, local: NodeId) -> bool {
        self.requires_singleton && has_local_peer(trust, local)
    }
}

// Count admitted boots, including a silent, suspended or denied peer. A
// failure to observe a neighbor can never turn a partition into a singleton.
fn has_local_peer(trust: &FleetTrustSnapshot, local: NodeId) -> bool {
    let partition = trust.partition_of(local);
    trust
        .participants()
        .any(|(id, _)| id != local && trust.partition_of(id) == partition)
}

impl Service {
    fn step(&self, request: &Rotation, trust: &FleetTrustSnapshot) -> anyhow::Result<Step> {
        let local = trust
            .node(self.local)
            .ok_or_else(|| anyhow::anyhow!("missing local node"))?;
        let (generation, ad) = trust
            .discovery_for(local)
            .ok_or_else(|| anyhow::anyhow!("missing discovery identity"))?;
        anyhow::ensure!(
            local.permits_transport() && ad == self.options.advertise,
            "discovery owner changed"
        );
        let target = request.options.advertise;
        anyhow::ensure!(!trust.revoked(target.certificate), "revoked discovery leaf");
        let mut peers = 0;
        for (id, other) in trust.participants().filter(|(id, _)| *id != self.local) {
            anyhow::ensure!(
                other.certificate != target.certificate,
                "shared discovery leaf"
            );
            if id < self.local {
                peers += 1;
            }
        }
        let Some((operation, change)) = &request.campaign else {
            anyhow::ensure!(
                target.bundle == ad.bundle && target.verified_by == ad.verified_by,
                "trust change requires a catalog rollout"
            );
            return Ok(Prepared::install(request.options.clone()));
        };
        let policy = trust
            .rollout
            .as_ref()
            .filter(|p| p.matches(*operation, change))
            .ok_or_else(|| anyhow::anyhow!("discovery rollout does not match catalog"))?;
        let stage = policy.stage(ad)?;
        if stage == TrustStage::Reissued && trust.revoked(ad.certificate) {
            // A revoked leaf cannot provide traffic evidence. Reissue under
            // the same dual bundle, then wait for fresh exchanges as usual.
            return Ok(Prepared::install(
                request.options.clone().with_overlap(change)?,
            ));
        }
        anyhow::ensure!(
            !trust.revoked(ad.certificate) || stage == TrustStage::Overlap,
            "replace revoked discovery leaf before continuing rollout"
        );
        if stage >= TrustStage::Reissued {
            anyhow::ensure!(
                ad.certificate == target.certificate,
                "rollout leaf mismatch"
            );
        }
        if stage == TrustStage::Final {
            return Ok(Step::Done(generation.get()));
        }
        if policy.service_floor() < stage {
            return Ok(Step::Wait);
        }
        let mut count = 0;
        for (_, other) in trust.participants() {
            if policy.stage(other)? < stage {
                return Ok(Step::Wait);
            }
            count += 1;
        }
        let requires_singleton =
            stage == TrustStage::Reissued && !self.monitor.exchanged(trust, asyncrt::mono_ms());
        if requires_singleton && has_local_peer(trust, self.local) {
            return Ok(Step::Wait);
        }
        // Spread attempts over the roster, including hosts which are silent.
        // This is a pacing hint only. The catalog serializes all changes.
        if !slot(asyncrt::wall_ms().max(0) as u64, peers, count) {
            return Ok(Step::Wait);
        }
        let next = match stage {
            TrustStage::Original => self.options.clone().with_overlap(change)?,
            TrustStage::Overlap => request.options.clone().with_overlap(change)?,
            TrustStage::Reissued => request.options.clone(),
            TrustStage::Final => return Ok(Step::Done(generation.get())),
        };
        Ok(Step::Install(Box::new(Prepared {
            options: next,
            requires_singleton,
        })))
    }

    async fn prepare_rotation(
        &self,
        request: &Rotation,
        mut trust: watch::Receiver<Trust>,
        name: &str,
        not_before: u64,
    ) -> anyhow::Result<Step> {
        loop {
            let wait = request
                .activate_unix_ms
                .saturating_sub(asyncrt::wall_ms().max(0) as u64);
            if wait == 0 {
                break;
            }
            asyncrt::sleep(Duration::from_millis(wait.min(60_000))).await;
        }
        // A platform agent can receive the launch receipt before this host's
        // next independent catalog refresh. Await that refresh before matching.
        if request.campaign.is_some() {
            trust.borrow_and_update();
            trust.changed().await?;
        }
        loop {
            let (at, cut) = trust.borrow_and_update().clone();
            if asyncrt::mono_ms().saturating_sub(at) >= 5000 {
                trust.changed().await?;
                continue;
            }
            match self.step(request, &cut)? {
                Step::Wait => {
                    asyncrt::sleep(Duration::from_millis(100)).await;
                }
                Step::Install(prepared) => {
                    if cut.disruption_held || asyncrt::mono_ms() < not_before {
                        trust.changed().await?;
                        continue;
                    }
                    // On the first step verify the issuer-supplied replacement
                    // before admitting even an overlap with the old identity.
                    let options = &prepared.options;
                    asyncrt::timeout(Duration::from_secs(2), async {
                        if options.advertise.certificate != request.options.advertise.certificate {
                            request.options.preflight(name.to_owned()).await?;
                        }
                        options.preflight(name.to_owned()).await
                    })
                    .await
                    .map_err(|_| anyhow::anyhow!("discovery preflight timeout"))??;
                    return Ok(Step::Install(prepared));
                }
                done => return Ok(done),
            }
        }
    }

    pub(super) async fn next_rotation(
        &self,
        rx: &mut Option<mpsc::Receiver<Rotation>>,
        staged: &mut Option<Rotation>,
        trust: &watch::Receiver<Trust>,
        name: &str,
        not_before: u64,
    ) -> Prepared {
        while let Some(channel) = rx {
            if staged.is_none() {
                *staged = channel.recv().await;
            }
            let Some(request) = staged.as_ref() else {
                break;
            };
            let result = match self
                .prepare_rotation(request, trust.clone(), name, not_before)
                .await
            {
                Ok(Step::Install(prepared)) => return *prepared,
                Ok(Step::Done(generation)) => Ok(generation),
                Ok(Step::Wait) => continue,
                Err(error) => Err(error),
            };
            if let Some(request) = staged.take() {
                let _ = request.reply.send(result);
            }
        }
        std::future::pending().await
    }
}

fn slot(unix_ms: u64, index: usize, count: usize) -> bool {
    count != 0 && unix_ms / 200 % count as u64 == index as u64
}

#[test]
fn one_thousand_participants_get_distinct_attempt_windows() {
    for index in 0..1000 {
        let at = index as u64 * 200;
        assert!(slot(at, index, 1000));
        assert!(slot(at + 199, index, 1000));
        assert!(!slot(at + 200, index, 1000));
        assert!(slot(at + 200_000, index, 1000));
    }
}
