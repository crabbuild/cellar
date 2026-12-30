// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! One node queue and physical shutdown owner. Provisioning has independent
//! admission so command ownership need not recursively acquire its own budget.
use super::*;

pub(super) enum Request {
    Archive(Box<archive::Request>),
    EnsureArchive(cellule_logic::cell_group::GroupHistory),
    S3(Box<archive::settlement::Request>),
    Registration(Box<registration::Request>),
    Retirement(Box<retirement::Request>),
    Reclamation(Box<source_reclaim::Request>),
    Provision(Box<provision::Request>),
}
