use super::{FleetCatalogError, FleetReplicaSeparation, Result};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum FleetTable {
    Policy,
    Nodes,
    Histories,
    Operations,
    Admissions,
}

impl FleetTable {
    pub(super) fn slot(self) -> usize {
        self as usize
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetChange {
    pub table: FleetTable,
    pub key: String,
    pub value: Option<Vec<u8>>,
}

/// One immutable coordination mutation, not a Raft membership permit.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FleetMutation {
    pub id: [u8; 16],
    pub operation: [u8; 16],
    pub expected_revision: u64,
    pub principal: String,
    pub changes: Vec<FleetChange>,
}

impl FleetMutation {
    pub(super) fn validate(&self) -> Result<()> {
        if self.id == [0; 16]
            || self.operation == [0; 16]
            || self.expected_revision == 0
            || self.principal.is_empty()
            || self.principal.len() > 256
            || self.principal.chars().any(char::is_control)
        {
            return Err(FleetCatalogError::Invalid("mutation identity"));
        }
        if self.changes.is_empty() || self.changes.len() > 16 {
            return Err(FleetCatalogError::Limit);
        }
        let mut keys = BTreeSet::new();
        for change in &self.changes {
            validate_key(&change.key)?;
            if change
                .value
                .as_ref()
                .is_some_and(|value| value.len() > 4096)
            {
                return Err(FleetCatalogError::Limit);
            }
            if !keys.insert((change.table, &change.key)) {
                return Err(FleetCatalogError::Invalid("duplicate mutation key"));
            }
        }
        Ok(())
    }
}

pub(super) fn validate_key(key: &str) -> Result<()> {
    if key.is_empty() || key.len() > 256 || key.chars().any(char::is_control) {
        return Err(FleetCatalogError::Invalid("index key"));
    }
    Ok(())
}

/// Before the first verified retirement the regular Nodes root is also
/// the roster. Afterwards both trees still share untouched radix paths.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Retirements {
    #[serde(deserialize_with = "required_nullable")]
    pub roster: Option<[u8; 32]>,
    pub claims: [u8; 32],
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Head {
    pub format: u8,
    pub cluster: [u8; 16],
    pub incarnation: [u8; 16],
    pub protocol_digest: [u8; 32],
    pub replica_separation: FleetReplicaSeparation,
    pub discovery_partitions: std::num::NonZeroU16,
    pub revision: u64,
    /// Last commit outside verified discovery updates which left control
    /// state unchanged. Never used as a CAS or trust polling token.
    pub control_revision: u64,
    pub tables: [Option<[u8; 32]>; 5],
    #[serde(deserialize_with = "required_nullable")]
    pub retirements: Option<Box<Retirements>>,
    /// Partition roots and exclusive pending identity claims.
    #[serde(deserialize_with = "required_nullable")]
    pub reservations: Option<[u8; 32]>,
    pub reservation_count: u64,
    #[serde(deserialize_with = "required_nullable")]
    pub services: Option<[u8; 32]>,
    pub service_count: u32,
    /// Request that opened the current application read interval. Older
    /// writers must reject a head with this field rather than skip a drain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_grants: Option<[u8; 16]>,
    /// Capability digest -> immutable candidate tree. A reader must still
    /// verify the current exact boot and its availability.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub service_names: Option<[u8; 32]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub discovery: Option<[u8; 32]>,
    /// Permanent leaf fingerprint to node ID claims, independent of revocation.
    #[serde(deserialize_with = "required_nullable")]
    pub discovery_pins: Option<[u8; 32]>,
    #[serde(deserialize_with = "required_nullable")]
    pub discovery_denials: Option<[u8; 32]>,
    #[serde(deserialize_with = "required_nullable")]
    pub trust_rollout: Option<Box<super::trust_rollout::Rollout>>,
    #[serde(deserialize_with = "required_nullable")]
    pub automation_hold: Option<Box<super::automation_hold::Hold>>,
    pub journal: Option<[u8; 32]>,
    pub history_count: u64,
    pub namespace_count: u64,
    #[serde(deserialize_with = "required_nullable")]
    pub disruption: Option<[u8; 32]>,
}

impl Head {
    pub fn new(
        cluster: [u8; 16],
        incarnation: [u8; 16],
        replica_separation: FleetReplicaSeparation,
        discovery_partitions: std::num::NonZeroU16,
    ) -> Self {
        Self {
            format: 1,
            cluster,
            incarnation,
            protocol_digest: crate::application::consensus::protocol::protocol_identity(),
            replica_separation,
            discovery_partitions,
            revision: 1,
            control_revision: 1,
            tables: [None; 5],
            retirements: None,
            reservations: None,
            reservation_count: 0,
            services: None,
            service_count: 0,
            service_grants: None,
            service_names: None,
            discovery: None,
            discovery_pins: None,
            discovery_denials: None,
            trust_rollout: None,
            automation_hold: None,
            journal: None,
            history_count: 0,
            namespace_count: 0,
            disruption: None,
        }
    }

    // A probe can span multiple managed and service generation changes.
    // Only stamp_control can classify each intervening write. Keep the
    // control revision, deny list, rollout, counts and every other field
    // in this comparison even if a later update restores their old values.
    fn same_control(&self, previous: &Self) -> bool {
        let mut projected = self.clone();
        projected.revision = previous.revision;
        projected.journal = previous.journal;
        if (previous.discovery.is_some() && self.discovery.is_none())
            || (previous.discovery_pins.is_some() && self.discovery_pins.is_none())
            || previous.services.is_some() != self.services.is_some()
        {
            return false;
        }
        projected.discovery = previous.discovery;
        projected.services = previous.services;
        projected.discovery_pins = previous.discovery_pins;
        projected == *previous
    }

    pub(super) fn stamp_control(
        &mut self,
        previous: &Self,
        authority: super::resources::Authority,
    ) {
        use super::resources::Authority;
        let publication = match authority {
            Authority::Discovery => {
                self.discovery != previous.discovery && self.services == previous.services
            }
            // apply_service_change proves exact equality with the current
            // binding except for a single increment of the generation.
            Authority::ServiceRenewal => {
                self.services != previous.services
                    && self.discovery == previous.discovery
                    && self.discovery_pins == previous.discovery_pins
            }
            _ => false,
        };
        if !publication || !self.same_control(previous) {
            self.control_revision = self.revision;
        }
    }

    pub(super) fn discovery_successor_of(&self, previous: &Self) -> bool {
        self.revision > previous.revision
            && (self.discovery != previous.discovery || self.services != previous.services)
            && (self.discovery != previous.discovery
                || self.discovery_pins == previous.discovery_pins)
            && self.journal.is_some()
            && self.journal != previous.journal
            && self.same_control(previous)
    }
}

fn required_nullable<'de, T: Deserialize<'de>, D: serde::Deserializer<'de>>(
    decoder: D,
) -> std::result::Result<Option<T>, D::Error> {
    Option::<T>::deserialize(decoder)
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Pin {
    pub cluster: [u8; 16],
    pub incarnation: [u8; 16],
    pub initial_replica_separation: FleetReplicaSeparation,
    pub discovery_partitions: std::num::NonZeroU16,
    pub genesis: [u8; 32],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct CommitRecord {
    pub request_digest: [u8; 32],
    pub revision: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::raft::fleet_catalog::resources::Authority;

    fn publish(head: &Head, index: u8) -> Head {
        let mut next = head.clone();
        next.revision += 1;
        next.discovery = Some([index; 32]);
        next.discovery_pins = Some([index; 32]);
        next.journal = Some([index; 32]);
        next.stamp_control(head, Authority::Discovery);
        next
    }

    #[test]
    fn service_generation_keeps_probe_evidence_only_for_the_exact_binding() {
        let mut original = Head::new(
            [1; 16],
            [2; 16],
            FleetReplicaSeparation::Nodes,
            std::num::NonZeroU16::MIN,
        );
        original.services = Some([1; 32]);
        original.service_count = 1;
        original.reservation_count = 1;
        original.revision = 3;
        original.control_revision = 3;
        let mut next = original.clone();
        next.services = Some([2; 32]);
        next.journal = Some([2; 32]);
        next.revision += 1;
        next.stamp_control(&original, Authority::ServiceRenewal);
        assert!(next.discovery_successor_of(&original));
        assert!(publish(&next, 3).discovery_successor_of(&original));
        let mut replaced = next.clone();
        replaced.stamp_control(&original, Authority::DiscoveryService);
        assert!(!replaced.discovery_successor_of(&original));
        assert!(!publish(&replaced, 4).discovery_successor_of(&original));
        let edits: [fn(&mut Head); 5] = [
            |h| h.discovery_pins = Some([7; 32]),
            |h| h.discovery_denials = Some([8; 32]),
            |h| h.service_count = 2,
            |h| h.services = None,
            |h| h.discovery = Some([9; 32]),
        ];
        for edit in edits {
            let mut changed = next.clone();
            edit(&mut changed);
            changed.stamp_control(&original, Authority::ServiceRenewal);
            assert_eq!(changed.control_revision, changed.revision);
            assert!(!changed.discovery_successor_of(&original));
        }
    }

    #[test]
    fn probes_span_only_uninterrupted_discovery_publications() {
        let start = Head::new(
            [1; 16],
            [2; 16],
            FleetReplicaSeparation::Nodes,
            std::num::NonZeroU16::MIN,
        );
        let first = publish(&start, 1);
        let second = publish(&first, 2);
        assert!(second.discovery_successor_of(&start));
        assert!(second.discovery_successor_of(&first));
        assert!(!first.discovery_successor_of(&second));
        assert!(!first.discovery_successor_of(&first));
        let mut dropped = second.clone();
        dropped.discovery_pins = None;
        assert!(!dropped.discovery_successor_of(&first));
        assert_eq!(second.control_revision, start.revision);
        for slot in 0..first.tables.len() {
            let mut changed = second.clone();
            changed.tables[slot] = Some([5; 32]);
            assert!(!changed.discovery_successor_of(&first));
            changed.stamp_control(&first, Authority::Discovery);
            assert_eq!(changed.control_revision, changed.revision);
        }
        let mut retired = second.clone();
        retired.retirements = Some(Box::new(super::Retirements {
            roster: None,
            claims: [9; 32],
        }));
        assert!(!retired.discovery_successor_of(&first));
        let mut revoked = second.clone();
        revoked.discovery_denials = Some([7; 32]);
        assert!(!revoked.discovery_successor_of(&first));
        let mut fenced = second.clone();
        fenced.disruption = Some([8; 32]);
        assert!(!fenced.discovery_successor_of(&first));
        // Even an intervening operation restoring all the original roots
        // must remain visible across any number of later publications.
        let mut restored = first.clone();
        restored.revision = fenced.revision + 1;
        restored.stamp_control(&fenced, Authority::None);
        let later = publish(&restored, 4);
        assert_eq!(later.control_revision, restored.revision);
        assert!(!later.discovery_successor_of(&first));
        assert!(later.discovery_successor_of(&restored));
    }
}
