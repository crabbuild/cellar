// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Stop only the gossip listeners after evacuation admission. The safety
//! poll, directory, and serving Raft group must outlive this interruption.
use super::*;
use std::collections::BTreeMap;

pub(super) struct Outage {
    participants: BTreeMap<String, (FleetBootBinding, u64)>,
}

impl Outage {
    pub(super) async fn suspend(
        cluster: &ManagedCluster,
        hosts: &[RaftCells],
        revision: u64,
    ) -> Result<Self> {
        let mut participants = BTreeMap::new();
        for host in hosts {
            let op = RaftCellsOperator::new(host);
            let boot = op
                .observe_node(TIMEOUT)
                .await?
                .fleet_boot
                .context("serving boot")?;
            let page = op.discovery(None, 4)?.context("active observer")?;
            ensure!(page.observer == hex::encode(boot.node));
            ensure!(page.mode == RaftDiscoveryMode::Active && page.phase == "active");
            ensure!(participants
                .insert(page.observer, (boot, page.generation))
                .is_none());
            managed_fixture::operator::repair_discovery(
                &cluster.fixtures[0],
                &cluster.directory,
                host,
                revision,
                true,
            )
            .await?;
        }
        ensure!(participants.len() == 3);
        let outage = Self { participants };
        outage.verify_suspended(hosts)?;
        Ok(outage)
    }

    pub(super) fn verify_suspended(&self, hosts: &[RaftCells]) -> Result<()> {
        for host in hosts {
            let op = RaftCellsOperator::new(host);
            let page = op.discovery(None, 4)?.context("suspended observer")?;
            let (_, generation) = self
                .participants
                .get(&page.observer)
                .context("unexpected observer")?;
            ensure!(page.fresh && page.mode == RaftDiscoveryMode::TargetedOnly);
            ensure!(page.phase == "suspended" && page.generation == *generation);
            ensure!(page.observed_peers == 0 && page.exchange_age_ms.is_none());
        }
        Ok(())
    }

    pub(super) async fn rejoin(
        &self,
        cluster: &ManagedCluster,
        hosts: &[RaftCells],
        stopped_inspector: NodeId,
    ) -> Result<()> {
        self.verify_suspended(hosts)?;
        let inspector = hex::encode(stopped_inspector.bytes());
        ensure!(!self.participants.contains_key(&inspector));
        let f = &cluster.fixtures[0];
        for host in hosts {
            // Each signed resume advances the catalog. Pin the next
            // observer to that publication, never the pre-removal cut.
            let cut = f.catalog.read(TIMEOUT).await?;
            ensure!(!cut.disruption_held());
            managed_fixture::operator::repair_discovery(
                f,
                &cluster.directory,
                host,
                cut.revision(),
                false,
            )
            .await?;
        }
        let revision = f.catalog.read(TIMEOUT).await?.revision();
        for host in hosts {
            let op = RaftCellsOperator::new(host);
            let node = hex::encode(op.identity().node.bytes());
            let (boot, generation) = self.participants.get(&node).context("rejoining boot")?;
            ensure!(op.observe_node(TIMEOUT).await?.fleet_boot.as_ref() == Some(boot));
            tokio::time::timeout(TIMEOUT * 4, async {
                loop {
                    let page = op.discovery(None, 4)?.context("resumed observer")?;
                    if page.fresh
                        && page.observed_revision >= revision
                        && page.observed_peers == 2
                        && page.exchange_age_ms.is_some_and(|age| age < 5000)
                    {
                        ensure!(page.mode == RaftDiscoveryMode::Active && page.phase == "active");
                        ensure!(page.observer == node && page.generation == generation + 1);
                        ensure!(page.last_renewal.as_deref() == Some("resume"));
                        // Preserve shutdown leaves the inspection boot enrolled.
                        // Only the other two live owners can be observed, and
                        // the removed voter's identity must be entirely absent.
                        ensure!(page.eligible_peers == 3 && page.members.len() == 3);
                        ensure!(page.members.iter().any(|m| m.node == inspector
                            && !m.observed
                            && !m.revoked
                            && !m.service_only
                            && m.generation == 1));
                        for (peer, (_, prior)) in &self.participants {
                            if peer != &node {
                                ensure!(page.members.iter().any(|m| &m.node == peer
                                    && m.observed
                                    && !m.revoked
                                    && !m.service_only
                                    && m.generation == prior + 1));
                            }
                        }
                        return Ok::<_, anyhow::Error>(());
                    }
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
            })
            .await
            .with_context(|| format!("waiting for current peer generations at {node}"))??;
        }
        Ok(())
    }
}
