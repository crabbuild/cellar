// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Immutable restart journal. Only the topology and evacuation root CASes grant
//! authority. An orphan journal from a failed admission grants none.
use super::*;

// A full boot roster is larger than an ordinary mutation.
const PLAN_LIMIT: usize = 2 * ROOT_LIMIT;
use crate::raft::fleet_stop::FleetBootBinding;
use serde::Deserialize;

const PLAN_KIND: u8 = 245;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Plan {
    format: u8,
    identity: FleetRequestIdentity,
    keep: Vec<[u8; 16]>,
    policy: FleetTopologyPolicy,
    roster: Vec<([u8; 16], u64, FleetBootBinding)>,
}

impl FleetCatalog {
    /// Pin all live boots before admission. Reconcile subsequent observations
    /// against that immutable set, including previously removed children.
    pub(crate) async fn scale_in_roster(
        &self,
        cut: &FleetSnapshot,
        identity: FleetRequestIdentity,
        keep: Vec<[u8; 16]>,
        policy: FleetTopologyPolicy,
        timeout: Duration,
    ) -> Result<Vec<FleetNodeView>> {
        self.check_snapshot(cut)?;
        histories::validate_request(&identity)?;
        self.run(timeout, async {
            let key = format!("scale-in/{}", hex::encode(identity.operation));
            let prior = self.inner.read::<Plan>(&key, PLAN_KIND, PLAN_LIMIT).await?;
            let catalog = self.birth_owner()?.catalog;
            let mut nodes = self.node_records(cut).await?;
            nodes.sort_by_key(|n| n.node);
            let plan = match prior {
                Some((plan, _)) => {
                    if plan.format != 1
                        || plan.identity != identity
                        || plan.keep != keep
                        || plan.policy != policy
                    {
                        return Err(FleetCatalogError::PayloadConflict);
                    }
                    plan
                }
                None => {
                    if cut.revision() != identity.expected_revision {
                        return Err(FleetCatalogError::Conflict);
                    }
                    let mut roster = Vec::new();
                    for n in nodes.iter().filter(|n| n.state != FleetNodeState::Removed) {
                        if n.state != FleetNodeState::Active
                            || n.isolation.is_some()
                            || n.operation().is_some()
                        {
                            return Err(FleetCatalogError::Conflict);
                        }
                        roster.push((n.physical_host, n.epoch, n.boot_binding(catalog)?));
                    }
                    if roster.len() <= keep.len()
                        || keep
                            .iter()
                            .any(|id| !roster.iter().any(|(_, _, b)| b.node == *id))
                    {
                        return Err(FleetCatalogError::Invalid(
                            "scale-in requires a strict subset of active nodes",
                        ));
                    }
                    let plan = Plan {
                        format: 1,
                        identity,
                        keep,
                        policy,
                        roster,
                    };
                    self.inner
                        .create_exact(&key, &encode(PLAN_KIND, &plan, PLAN_LIMIT)?, PLAN_LIMIT)
                        .await?;
                    plan
                }
            };
            // A resumed campaign must account for every original child.
            // Fetch only terminal records named by this immutable plan.
            let live: std::collections::BTreeSet<_> = nodes.iter().map(|n| n.node).collect();
            if plan.roster.len() > cellule_logic::raft_fleet::MAX_FLEET_NODES {
                return Err(FleetCatalogError::Limit);
            }
            for (_, _, boot) in &plan.roster {
                if !live.contains(&boot.node) {
                    nodes.push(self.retired_record(cut, boot.node).await?);
                }
            }
            nodes.sort_by_key(|n| n.node);
            let mut views = Vec::new();
            for n in nodes {
                let Some((host, epoch, boot)) = plan
                    .roster
                    .get(views.len())
                    .filter(|(_, _, b)| b.node == n.node)
                else {
                    if n.state == FleetNodeState::Removed {
                        continue;
                    }
                    return Err(FleetCatalogError::Conflict);
                };
                if n.isolation.is_some()
                    || *host != n.physical_host
                    || (n.state == FleetNodeState::Active && n.epoch != *epoch)
                    || n.boot_binding(catalog)? != *boot
                {
                    return Err(FleetCatalogError::Conflict);
                }
                views.push(n.view());
            }
            if views.len() != plan.roster.len() || views.len() <= plan.keep.len() {
                return Err(FleetCatalogError::Conflict);
            }
            Ok(views)
        })
        .await
    }
}
