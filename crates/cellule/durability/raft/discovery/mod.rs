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

pub use crate::discovery::bundle::RaftFocaTrustChange;
#[cfg(test)]
use crate::discovery::{codec, exchange, hints, DiscoveryRng};
use crate::discovery::{runtime as service, seeds, tls, Peer, Roster};
pub use application::{
    FleetNamedService, FleetServiceApplication, FleetServiceConnection,
    FleetServiceCredentialSource, FleetServiceCredentials, FleetServiceDialError,
    FleetServiceInstances, FleetServiceName, FleetServiceRelayTraffic, FleetServiceResolver,
    FleetServiceWatch,
};
mod enrollment;
pub use enrollment::{
    FleetHeartbeatHandoff, FleetServiceBoot, FleetServiceEnrollment, FleetServiceIssue,
    FleetServiceMaterial,
};
pub(crate) mod heartbeat;
mod leases;
pub use heartbeat::{FleetHeartbeatCredentials, FleetHeartbeatRoute};
pub use leases::{FleetLeaseDiscovery, FleetLeaseDiscoveryStatus};
pub(crate) use leases::{LeaseListener, LeaseOffer};
mod listener;
mod mode;
pub use listener::FleetDiscoveryListener;
mod observation;
pub(crate) use observation::{current_trust, Monitor};
pub use observation::{
    RaftDiscoveryConnectionFailures, RaftDiscoveryMember, RaftDiscoveryMode, RaftDiscoveryPage,
    RaftDiscoveryRollout,
};
mod managed;
mod rollout;
mod supervisor;
pub(crate) use service::Queue;

pub(crate) type Service = service::Runtime<Monitor>;
pub(crate) type Trust = (u64, crate::raft::fleet_catalog::FleetTrustSnapshot);
pub(crate) use tls::Advertisement;
pub use tls::{RaftFocaOptions, RaftFocaRotation};

use crate::raft::fleet_stop::BootBinding;
use cellule_logic::consensus::{NodeId, ProcessGeneration, ProposalId};
#[cfg(test)]
use foca::Identity;
use std::{collections::BTreeMap, num::NonZeroU64};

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
