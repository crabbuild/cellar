// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Fleet decisions over explicit, bounded inputs. These values grant no catalog,
//! membership, resource-release or platform authority. Adapters must authenticate
//! observations and atomically persist reservations before admitting work.

mod headroom;
mod health;
mod ledger;
mod profile;
mod repair;
mod retirement;
pub mod scale_in;
mod topology;

pub use headroom::{
    assess_headroom, scale_in_headroom, FailureHeadroom, HeadroomError, HeadroomNode,
    HeadroomReport, HeadroomView, MAX_HEADROOM_GROUPS, MAX_HEADROOM_NODES,
};
pub use health::{HealthObservation, HealthPolicy, HealthTracker, NodeHealth};
pub use ledger::{
    CapacityScope, LedgerError, LedgerPolicy, LedgerSnapshot, Materialization, PhysicalSample,
    Reservation, ResourceCharge, ResourceKind, ResourceLedger, Resources, SampleAttribution,
};
pub use profile::{
    BootObservation, BootOutcome, NodeProfile, PendingResize, ProfileError, ProfileRecord,
    ResizePhase, RetainedFit,
};
pub(crate) use repair::rank_group;
pub use repair::{select_isolated_repair, GroupRepairPlacement, IsolatedRepairView};
pub use retirement::{
    Reclamation, RetainedCopy, RetirementError, RetirementHold, RetirementMarker, RetirementPhase,
    RetirementRecord, RetirementView, VoterApplied,
};
pub use topology::{
    balance_topology, preview_scale_in, preview_topology, verify_scale_in, NodeRecovery,
    ReplicaMove, ScaleInBatch, ScaleInPreview, ScaleInRepair, TopologyError, TopologyGroup,
    TopologyNode, TopologyPeak, TopologyPolicy, TopologyPreview, TopologyTarget, TopologyView,
};
