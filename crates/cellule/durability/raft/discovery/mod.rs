// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Managed Foca adapter. The caller supplies a single verified roster per
//! cluster, fleet and catalog. No transport or voting authority is exposed.
mod application;
pub(crate) use application::CallerCredentials;

/// Only the public ingress gate crosses the boundary from an embedded node.
/// Keep the node's actor and storage graph out of discovery handles.
pub(crate) trait ServiceIngress: Send + Sync {
    fn ready(&self) -> bool;

    fn admit(&self) -> Option<crate::actor::PublicRequestGuard>;

    fn closed(&self) -> futures_util::future::BoxFuture<'static, ()>;
}

pub use application::{
    FleetNamedService, FleetServiceApplication, FleetServiceConnection,
    FleetServiceCredentialSource, FleetServiceCredentials, FleetServiceDialError,
    FleetServiceInstances, FleetServiceName, FleetServiceResolver, FleetServiceWatch,
};
mod bundle;
pub use bundle::RaftFocaTrustChange;
mod codec;
mod enrollment;
pub use enrollment::{
    FleetHeartbeatHandoff, FleetServiceBoot, FleetServiceEnrollment, FleetServiceIssue,
    FleetServiceMaterial,
};
mod exchange;
pub(crate) mod heartbeat;
mod hints;
mod leases;
pub use heartbeat::{FleetHeartbeatCredentials, FleetHeartbeatRoute};
pub use leases::{FleetLeaseDiscovery, FleetLeaseDiscoveryStatus};
pub(crate) use leases::{LeaseListener, LeaseOffer};
mod listener;
mod mode;
pub use listener::FleetDiscoveryListener;
mod observation;
pub(crate) use observation::Monitor;
pub use observation::{
    RaftDiscoveryConnectionFailures, RaftDiscoveryMember, RaftDiscoveryMode, RaftDiscoveryPage,
    RaftDiscoveryRollout,
};
mod rollout;
mod seeds;
mod service;
mod supervisor;
pub(crate) use service::{Queue, Service, Trust};
mod tls;
pub(crate) use tls::Advertisement;
pub use tls::{RaftFocaOptions, RaftFocaRotation};

use crate::raft::fleet_stop::BootBinding;
use cellule_logic::consensus::{NodeId, ProcessGeneration, ProposalId};
use foca::Identity;
use std::{collections::BTreeMap, convert::Infallible, num::NonZeroU64};

type Roster = BTreeMap<NodeId, Peer>;

trait Lookup: Sync {
    fn lookup(&self, node: NodeId) -> Option<Peer>;
}

impl Lookup for Roster {
    fn lookup(&self, node: NodeId) -> Option<Peer> {
        self.get(&node).copied()
    }
}

impl Lookup for parking_lot::RwLock<Roster> {
    fn lookup(&self, node: NodeId) -> Option<Peer> {
        self.read().lookup(node)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Peer {
    // Derived from the rooted role during decoding, never a wire assertion.
    service_only: bool,
    node: NodeId,
    boot: ProposalId,
    process: ProcessGeneration,
    epoch: u64,
    generation: NonZeroU64,
}

impl Peer {
    fn from_service(
        node: NodeId,
        binding: &crate::raft::fleet_catalog::ServiceBinding,
    ) -> anyhow::Result<Self> {
        Ok(Self {
            service_only: true,
            node,
            boot: ProposalId::new(binding.boot)?,
            process: ProcessGeneration::new(binding.process)?,
            epoch: binding.epoch,
            generation: binding.generation,
        })
    }

    fn from_host(
        host: &crate::raft::fleet_catalog::FleetHostAuthorization,
        generation: NonZeroU64,
    ) -> anyhow::Result<Self> {
        let (boot, process, epoch) = host.discovery_identity()?;
        Ok(Self {
            service_only: false,
            node: host.node(),
            boot,
            process,
            epoch,
            generation,
        })
    }

    // Local projection only. The caller must first verify the boot binding
    // and the independently authorized discovery generation at the same root.
    fn from_binding(binding: &BootBinding, generation: NonZeroU64) -> anyhow::Result<Self> {
        binding.validate()?;
        Ok(Self {
            service_only: false,
            node: NodeId::new(binding.node)?,
            boot: ProposalId::new(binding.boot)?,
            process: ProcessGeneration::new(binding.process)?,
            epoch: binding.epoch,
            generation,
        })
    }
}

impl Identity for Peer {
    type Addr = NodeId;

    fn addr(&self) -> NodeId {
        self.node
    }

    fn renew(&self) -> Option<Self> {
        // Only a catalog decision may supersede a down identity.
        None
    }

    fn win_addr_conflict(&self, other: &Self) -> bool {
        // A withdrawn service may subsequently receive managed admission.
        // Its catalog revision and the engine boot epoch are different clocks.
        if self.service_only != other.service_only {
            return self.node == other.node && !self.service_only;
        }
        self.node == other.node
            && (self.epoch > other.epoch
                || (self.epoch == other.epoch
                    && self.boot == other.boot
                    && self.process == other.process
                    && self.generation > other.generation))
    }
}

// Share the adapter between Cellule's labeled streams and seeded replay.
struct DiscoveryRng<R>(R);

impl<R: rand::RngCore> rand_10::TryRng for DiscoveryRng<R> {
    type Error = Infallible;

    fn try_next_u32(&mut self) -> Result<u32, Infallible> {
        Ok(self.0.next_u32())
    }

    fn try_next_u64(&mut self) -> Result<u64, Infallible> {
        Ok(self.0.next_u64())
    }

    fn try_fill_bytes(&mut self, dst: &mut [u8]) -> Result<(), Infallible> {
        self.0.fill_bytes(dst);
        Ok(())
    }
}

#[cfg(test)]
#[path = "partition_tests.rs"]
mod partition_tests;

#[cfg(test)]
#[path = "service_owner_tests.rs"]
mod service_owner_tests;

#[cfg(test)]
#[path = "discovery_tests.rs"]
mod tests;

#[cfg(test)]
#[path = "../../../tests/support/cell_group_discovery_quorum.rs"]
mod quorum_tests;
