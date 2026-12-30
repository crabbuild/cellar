// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Rollout decisions use the complete admitted roster, never the subset
//! reachable by gossip. The signed successor and the fleet floor share a CAS.
use super::*;
use crate::raft::discovery::{Advertisement, RaftFocaTrustChange};
use cellule_logic::consensus::NodeId;
use serde::Deserialize;

const PREFIX: &str = "trust-rollout/";
const KIND: u8 = 192;

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Stage {
    Original,
    Overlap,
    Reissued,
    Final,
}

impl Stage {
    pub(crate) fn label(self) -> &'static str {
        match self {
            Self::Original => "original",
            Self::Overlap => "overlap",
            Self::Reissued => "reissued",
            Self::Final => "final",
        }
    }

    pub(crate) fn next(self) -> Self {
        match self {
            Self::Original => Self::Overlap,
            Self::Overlap => Self::Reissued,
            Self::Reissued | Self::Final => Self::Final,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Rollout {
    pub(crate) operation: [u8; 16],
    from: [u8; 32],
    both: [u8; 32],
    to: [u8; 32],
    pub(crate) floor: Stage,
}

impl Rollout {
    pub(super) fn validate(&self) -> Result<()> {
        if self.operation == [0; 16]
            || [self.from, self.both, self.to].contains(&[0; 32])
            || self.from == self.both
            || self.from == self.to
            || self.both == self.to
        {
            return Err(FleetCatalogError::Corrupt("discovery trust rollout"));
        }
        Ok(())
    }

    pub(crate) fn matches(&self, operation: [u8; 16], change: &RaftFocaTrustChange) -> bool {
        self.operation == operation
            && self.from == change.from
            && self.both == change.both
            && self.to == change.to
    }

    pub(crate) fn stage(&self, ad: Advertisement) -> Result<Stage> {
        let stage = match (ad.bundle, ad.verified_by) {
            (b, v) if b == self.from && v == self.from => Stage::Original,
            (b, v) if b == self.both && v == self.from => Stage::Overlap,
            (b, v) if b == self.both && v == self.to => Stage::Reissued,
            (b, v) if b == self.to && v == self.to => Stage::Final,
            _ => return Err(FleetCatalogError::Conflict),
        };
        if stage < self.floor || stage > self.floor.next() {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(stage)
    }

    // Removal or isolation may have advanced the actual minimum beyond the
    // persisted floor. A new boot can only join at a compatible stage.
    fn after(
        &self,
        participants: impl Iterator<Item = (Advertisement, bool)>,
        candidate: Advertisement,
    ) -> Result<Stage> {
        let mut minimum = Stage::Final;
        let mut local = None;
        let mut others = Stage::Final;
        for (ad, own) in participants {
            let stage = self.stage(ad)?;
            minimum = minimum.min(stage);
            if own {
                local = Some(stage);
            } else {
                others = others.min(stage);
            }
        }
        let current = local.ok_or(FleetCatalogError::Conflict)?;
        let target = Self {
            floor: minimum,
            ..self.clone()
        }
        .stage(candidate)?;
        if target < current || target > current.next() {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(others.min(target))
    }
}

impl FleetTrustSnapshot {
    pub(crate) fn participants(&self) -> impl Iterator<Item = (NodeId, Advertisement)> + '_ {
        self.nodes()
            .iter()
            .filter(|host| host.permits_transport())
            .filter_map(|host| self.discovery_for(host).map(|(_, ad)| (host.node(), ad)))
    }

    pub(super) fn successor_floor(
        &self,
        local: NodeId,
        current: Advertisement,
        next: Advertisement,
    ) -> Result<Option<Stage>> {
        if let Some(policy) = &self.rollout {
            return policy
                .after(self.participants().map(|(id, ad)| (ad, id == local)), next)
                .map(Some);
        }
        if current.bundle != next.bundle || current.verified_by != next.verified_by {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(None)
    }
}

impl FleetSnapshot {
    pub(super) async fn require_discovery_boot(&self, ad: Option<Advertisement>) -> Result<()> {
        if let Some(ad) = ad {
            self.require_allowed_leaf(ad.certificate).await?;
            if let Some(policy) = &self.head.trust_rollout {
                policy.stage(ad)?;
            } else if ad.bundle != ad.verified_by {
                return Err(FleetCatalogError::Conflict);
            }
        }
        Ok(())
    }
}

impl FleetCatalog {
    /// Authorize a trust-root change for discovery. The issuer must supply new
    /// leaves locally to each participating boot. A paused or unreachable boot
    /// still counts until the catalog confirms its exclusion or replacement.
    pub async fn begin_discovery_rollout(
        &self,
        cut: &FleetSnapshot,
        request: &FleetRequestIdentity,
        change: &RaftFocaTrustChange,
        timeout: Duration,
    ) -> Result<FleetCommit> {
        self.check_snapshot(cut)?;
        histories::validate_request(request)?;
        let initial = Rollout {
            operation: request.operation,
            from: change.from,
            both: change.both,
            to: change.to,
            floor: Stage::Original,
        };
        initial.validate()?;
        let mutation = FleetMutation {
            id: request.id,
            operation: request.operation,
            expected_revision: request.expected_revision,
            principal: request.principal.clone(),
            changes: vec![FleetChange {
                table: FleetTable::Operations,
                key: format!("{PREFIX}{}", hex::encode(request.operation)),
                value: Some(encode(KIND, &initial, 4096)?),
            }],
        };
        mutation.validate()?;
        self.run(
            timeout,
            Box::pin(self.commit_with_disruption(
                cut,
                &mutation,
                None,
                resources::Authority::TrustRollout,
                || Ok(()),
            )),
        )
        .await
    }

    pub(super) async fn check_rollout(
        &self,
        cut: &FleetSnapshot,
        mutation: &FleetMutation,
        authority: resources::Authority,
    ) -> Result<Option<Box<Rollout>>> {
        let event = mutation
            .changes
            .iter()
            .find(|c| c.table == FleetTable::Operations && c.key.starts_with(PREFIX));
        if event.is_some() != (authority == resources::Authority::TrustRollout) {
            return Err(FleetCatalogError::Invalid("trust rollout authority"));
        }
        let Some(event) = event else {
            return Ok(cut.head.trust_rollout.clone());
        };
        // Service-only boots have no managed rotation supervisor. Drain them
        // before opening a campaign so they cannot silently skip a barrier.
        if cut.head.services.is_some()
            || cut.disruption_held()
            || cut.automation_hold().is_some()
            || mutation.changes.len() != 1
            || self
                .inner
                .lookup(cut.head.tables[FleetTable::Operations.slot()], &event.key)
                .await?
                .is_some()
        {
            return Err(FleetCatalogError::Conflict);
        }
        let policy: Rollout = decode(
            KIND,
            event.value.as_deref().ok_or(FleetCatalogError::Conflict)?,
            4096,
        )?;
        policy.validate()?;
        if policy.floor != Stage::Original
            || policy.operation != mutation.operation
            || cut
                .head
                .trust_rollout
                .as_ref()
                .is_some_and(|p| p.to != policy.from)
        {
            return Err(FleetCatalogError::Conflict);
        }
        let mut nodes = self
            .node_records(cut)
            .await?
            .into_iter()
            .map(|row| self.host_record(cut, row))
            .collect::<Result<Vec<_>>>()?;
        nodes.sort_unstable_by_key(|h| h.node());
        let index = discovery_index::Index::load(self, cut, &nodes, None, None).await?;
        let mut count = 0;
        for host in nodes.iter().filter(|h| h.permits_transport()) {
            if let Some((_, ad)) = index.for_host(host) {
                if policy.stage(ad)? != Stage::Original {
                    return Err(FleetCatalogError::Conflict);
                }
                count += 1;
            }
        }
        if count == 0 {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(Some(Box::new(policy)))
    }
}

#[cfg(test)]
#[test]
fn discovery_advancing_the_trust_floor_restarts_probe_authority() {
    let mut before = Head::new(
        [1; 16],
        [2; 16],
        FleetReplicaSeparation::Nodes,
        std::num::NonZeroU16::MIN,
    );
    before.trust_rollout = Some(Box::new(Rollout {
        operation: [3; 16],
        from: [4; 32],
        both: [5; 32],
        to: [6; 32],
        floor: Stage::Original,
    }));
    let mut next = before.clone();
    next.revision += 1;
    next.discovery = Some([7; 32]);
    next.journal = Some([8; 32]);
    next.trust_rollout.as_mut().unwrap().floor = Stage::Overlap;
    next.stamp_control(&before, resources::Authority::Discovery);
    assert_eq!(next.control_revision, next.revision);
    assert!(!next.discovery_successor_of(&before));
}
