// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! A bounded set of fresh group reads against a single physical boot.
//! The request binds the operator's immutable basis, but supplies no authority.
//! Each receiver reopens the history and obtains its own safe ReadIndex.
use super::{
    cell_groups::GroupManifest,
    fleet_catalog::FleetGroupAuthorization,
    fleet_inspection_wire::{History, LocalObservation},
    host::{group_membership_digest, group_prefix, FleetPublishedCut},
    inspection::InspectionError,
    transport::TransportError,
};
use cellule_logic::consensus::{MemberId, NodeId};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

pub(crate) const MAX_CHECKS: usize = 32;
pub(crate) const MAX_REQUEST: usize = 128 * 1024;

/// An exact voter and publication to recheck. A historical cut is only a
/// minimum. Every result still requires a new quorum read and current trust.
#[derive(Clone)]
pub struct FleetQuorumCheck {
    pub(crate) authorization: FleetGroupAuthorization,
    pub(crate) target: Target,
}

impl FleetQuorumCheck {
    pub fn new(
        authorization: FleetGroupAuthorization,
        minimum: &FleetPublishedCut,
    ) -> Result<Self, InspectionError> {
        if minimum.binding() != authorization.binding()
            || authorization.history_digests() != (minimum.birth_digest(), minimum.schema_digest())
        {
            return Err(InspectionError::Refused);
        }
        let replica = minimum.replica();
        Ok(Self {
            target: Target {
                history: History::new(&authorization),
                node: replica.node.bytes(),
                disk: replica.disk.bytes(),
                process: replica.process.bytes(),
                engine: minimum.storage_instance().bytes(),
                member: replica.member.get(),
                configuration: minimum.configuration_digest(),
                fixed: minimum.root().clone(),
            },
            authorization,
        })
    }
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Target {
    pub(crate) history: History,
    pub(crate) node: [u8; 16],
    pub(crate) disk: [u8; 16],
    pub(crate) process: [u8; 16],
    pub(crate) engine: [u8; 16],
    pub(crate) member: u64,
    pub(crate) configuration: [u8; 32],
    pub(crate) fixed: GroupManifest,
}

impl Target {
    pub(crate) fn confirm(&self, view: &LocalObservation) -> Result<(), TransportError> {
        let s = &view.snapshot;
        if s.replica.node.bytes() != self.node
            || s.replica.disk.bytes() != self.disk
            || s.replica.process.bytes() != self.process
            || s.engine.bytes() != self.engine
            || s.replica.member.get() != self.member
            || s.partition.is_some()
            || group_membership_digest(&s.membership, &s.configuration)
                .map_err(|_| TransportError::Protocol)?
                != self.configuration
            || !group_prefix(&s.root, &self.fixed).map_err(|_| TransportError::Refused)?
        {
            return Err(TransportError::Refused);
        }
        Ok(())
    }
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Batch {
    pub(crate) operation: [u8; 16],
    pub(crate) basis: [u8; 32],
    pub(crate) targets: Vec<Target>,
}

impl Batch {
    pub(crate) fn validate(&self, node: NodeId) -> Result<(), TransportError> {
        if self.operation == [0; 16]
            || self.basis == [0; 32]
            || !(1..=MAX_CHECKS).contains(&self.targets.len())
        {
            return Err(TransportError::Protocol);
        }
        let mut seen = BTreeSet::new();
        for target in &self.targets {
            target.fixed.check().map_err(|_| TransportError::Protocol)?;
            let route = target.fixed.route();
            if target.node != node.bytes()
                || target.disk == [0; 16]
                || target.process == [0; 16]
                || target.engine == [0; 16]
                || MemberId::new(target.member).is_err()
                || target.configuration == [0; 32]
                || target.history.requests_partition()
                || !target.fixed.is_active()
                || !target.history.matches_route(route)?
                || !seen.insert(
                    target
                        .history
                        .binding
                        .key()
                        .map_err(|_| TransportError::Identity)?,
                )
            {
                return Err(TransportError::Identity);
            }
        }
        Ok(())
    }

    // Most groups fit together. Large route boundaries can force a smaller
    // request. Split before sending and keep one deadline for the whole set.
    pub(crate) fn frames(mut self, node: NodeId) -> Result<Vec<Self>, TransportError> {
        self.validate(node)?;
        if serde_json::to_vec(&self)
            .map_err(|_| TransportError::Protocol)?
            .len()
            <= MAX_REQUEST
        {
            return Ok(vec![self]);
        }
        if self.targets.len() == 1 {
            return Err(TransportError::Limit);
        }
        let rest = Self {
            targets: self.targets.split_off(self.targets.len() / 2),
            ..self
        };
        let mut frames = self.frames(node)?;
        frames.extend(rest.frames(node)?);
        Ok(frames)
    }
}
