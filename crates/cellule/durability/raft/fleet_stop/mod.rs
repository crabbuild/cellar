// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Exact-boot lifecycle guards and post-join closure. Neither changes votes.
mod admission;
mod closure;
mod records;
mod reporter;
mod resume;

pub(crate) use admission::{
    Admission as MaintenanceAdmission, Command as MaintenanceCommand, LocalQuiescence, LocalResume,
    Receiver as MaintenanceReceiver, ResumeMode, Sender as MaintenanceSender,
};
pub(crate) use closure::Sink;
pub use closure::VerifiedFleetClosure;
pub use records::BootBinding as FleetBootBinding;
pub(crate) use records::{
    BootBinding, Guard, LifecyclePurpose, LifecycleRecord, LifecycleUpdate, StopSelector,
};
pub use records::{FleetStopAcceptance, FleetStopAction, FleetStopRequest};
pub(crate) use reporter::{Reporter, Services};
