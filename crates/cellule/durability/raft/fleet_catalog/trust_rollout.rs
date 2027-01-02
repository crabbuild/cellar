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
pub enum Stage {
    Original,
    Overlap,
    Reissued,
    Final,
}

impl Stage {
    pub fn label(self) -> &'static str {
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
    // Exact number of provisioned service boots at each stage. Service
    // changes and this barrier use the same conditional head.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) services: Option<[u32; 4]>,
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

    pub(super) fn validate_services(&self, count: u32) -> Result<()> {
        match self.services {
            None if count == 0 || self.floor == Stage::Final => Ok(()),
            Some(counts)
                if self.floor != Stage::Final
                    && counts.iter().map(|&n| u64::from(n)).sum::<u64>() == u64::from(count)
                    && counts.iter().enumerate().all(|(i, &n)| {
                        n == 0 || (self.floor as usize..=self.floor.next() as usize).contains(&i)
                    }) =>
            {
                Ok(())
            }
            _ => Err(FleetCatalogError::Corrupt("mixed discovery rollout")),
        }
    }

    pub(crate) fn service_floor(&self) -> Stage {
        let stages = [
            Stage::Original,
            Stage::Overlap,
            Stage::Reissued,
            Stage::Final,
        ];
        self.services
            .and_then(|counts| stages.into_iter().find(|&s| counts[s as usize] > 0))
            .unwrap_or(Stage::Final)
    }

    pub(super) fn advance_floor(&mut self, managed: Stage) {
        self.floor = managed.min(self.service_floor());
        if self.floor == Stage::Final {
            self.services = None;
        }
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
            floor: minimum.min(self.service_floor()),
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
            self.require_discovery_issuer(ad)?;
        }
        Ok(())
    }

    pub(super) fn require_discovery_issuer(&self, ad: Advertisement) -> Result<()> {
        if let Some(policy) = &self.head.trust_rollout {
            policy.stage(ad)?;
        } else if ad.bundle != ad.verified_by {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(())
    }
}

/// One revision of the managed and service issuer barrier. Service counts
/// are in original, overlap, reissued and final order while a mixed run is active.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FleetServiceRollout {
    pub revision: u64,
    pub operation: [u8; 16],
    pub floor: Stage,
    pub services: Option<[u32; 4]>,
    pub held: bool,
}

impl FleetSnapshot {
    pub fn service_rollout(&self) -> Option<FleetServiceRollout> {
        let policy = self.head.trust_rollout.as_ref()?;
        Some(FleetServiceRollout {
            revision: self.revision(),
            operation: policy.operation,
            floor: policy.floor,
            services: policy.services,
            held: self.disruption_held() || self.automation_hold().is_some(),
        })
    }
}

impl FleetCatalog {
    // Only a live exact predecessor can advance one step. Recheck the cut
    // after issuance because a campaign can change while a CA is working.
    pub(crate) async fn issuance_stage(
        &self,
        cut: &FleetSnapshot,
        node: NodeId,
        predecessor: Option<[u8; 16]>,
        campaign: Option<&([u8; 16], RaftFocaTrustChange)>,
        timeout: Duration,
    ) -> Result<Stage> {
        self.check_snapshot(cut)?;
        self.run(timeout, async {
            let old = self.service_at(cut, node).await?;
            if old.as_ref().map(|r| r.boot) != predecessor
                || cut.disruption_held()
                || cut.automation_hold().is_some()
            {
                return Err(FleetCatalogError::Conflict);
            }
            let Some(policy) = cut.head.trust_rollout.as_deref() else {
                return Ok(Stage::Original);
            };
            if policy.floor == Stage::Final {
                return Ok(Stage::Final);
            }
            let (operation, change) = campaign.ok_or(FleetCatalogError::Conflict)?;
            let row = old.ok_or(FleetCatalogError::Conflict)?;
            if !policy.matches(*operation, change)
                || policy.services.is_none()
                || policy.stage(row.ad)? != policy.floor
            {
                return Err(FleetCatalogError::Conflict);
            }
            Ok(policy.floor.next())
        })
        .await
    }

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
        self.start_rollout(cut, request, change, false, timeout)
            .await
    }

    /// Opt into rolling issuer replacement with existing service boots.
    /// Service owners replace each exact predecessor under the original
    /// issuer plus overlap, replacement issuer plus overlap, then final
    /// roots. No new service identities may enter until the final floor.
    pub async fn begin_mixed_discovery_rollout(
        &self,
        cut: &FleetSnapshot,
        request: &FleetRequestIdentity,
        change: &RaftFocaTrustChange,
        timeout: Duration,
    ) -> Result<FleetCommit> {
        self.start_rollout(cut, request, change, true, timeout)
            .await
    }

    async fn start_rollout(
        &self,
        cut: &FleetSnapshot,
        request: &FleetRequestIdentity,
        change: &RaftFocaTrustChange,
        mixed: bool,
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
            services: mixed.then_some([0; 4]),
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
        if cut.disruption_held()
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
        let mut policy: Rollout = decode(
            KIND,
            event.value.as_deref().ok_or(FleetCatalogError::Conflict)?,
            4096,
        )?;
        policy.validate()?;
        match policy.services {
            None if cut.head.services.is_none() => (),
            Some([0, 0, 0, 0]) if cut.head.service_count > 0 => {
                self.validate_service_issuers(cut, &policy).await?;
                policy.services = Some([cut.head.service_count, 0, 0, 0]);
            }
            _ => return Err(FleetCatalogError::Conflict),
        }
        if policy.floor != Stage::Original
            || policy.operation != mutation.operation
            || cut
                .head
                .trust_rollout
                .as_ref()
                .is_some_and(|p| p.floor != Stage::Final || p.to != policy.from)
        {
            return Err(FleetCatalogError::Conflict);
        }
        if self.managed_minimum(cut, &policy, true).await? != Stage::Original {
            return Err(FleetCatalogError::Conflict);
        }
        Ok(Some(Box::new(policy)))
    }

    async fn managed_minimum(
        &self,
        cut: &FleetSnapshot,
        policy: &Rollout,
        opening: bool,
    ) -> Result<Stage> {
        let mut nodes = self
            .node_records(cut)
            .await?
            .into_iter()
            .map(|row| self.host_record(cut, row))
            .collect::<Result<Vec<_>>>()?;
        nodes.sort_unstable_by_key(|h| h.node());
        let index = discovery_index::Index::load(self, cut, &nodes, None, None).await?;
        let mut minimum = None;
        for host in nodes.iter().filter(|h| h.permits_transport()) {
            if let Some((_, ad)) = index.for_host(host) {
                let stage = policy.stage(ad)?;
                if opening && stage != Stage::Original {
                    return Err(FleetCatalogError::Conflict);
                }
                minimum = Some(stage.min(minimum.unwrap_or(Stage::Final)));
            }
        }
        minimum.ok_or(FleetCatalogError::Conflict)
    }

    pub(super) async fn update_service_stage(
        &self,
        cut: &FleetSnapshot,
        next: &mut Head,
        old: Option<Advertisement>,
        new: Option<Advertisement>,
    ) -> Result<()> {
        let Some(policy) = next
            .trust_rollout
            .as_mut()
            .filter(|r| r.floor != Stage::Final)
        else {
            return Ok(());
        };
        let previous = policy.stage(old.ok_or(FleetCatalogError::Conflict)?)?;
        let target = new.map(|ad| policy.stage(ad)).transpose()?;
        let counts = policy
            .services
            .as_mut()
            .ok_or(FleetCatalogError::Conflict)?;
        counts[previous as usize] = counts[previous as usize]
            .checked_sub(1)
            .ok_or(FleetCatalogError::Corrupt("service stage count"))?;
        if let Some(stage) = target {
            if stage < previous
                || stage > previous.next()
                || cut.disruption_held()
                || cut.automation_hold().is_some()
            {
                return Err(FleetCatalogError::Conflict);
            }
            counts[stage as usize] = counts[stage as usize]
                .checked_add(1)
                .ok_or(FleetCatalogError::Limit)?;
        }
        if policy.service_floor() > policy.floor {
            let managed = self.managed_minimum(cut, policy, false).await?;
            policy.advance_floor(managed);
        }
        policy.validate_services(next.service_count)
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
        services: None,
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
