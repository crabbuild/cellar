// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Hosting and operating Raft cell groups, outside the application SDK.
//!
//! Hosts and operators use [`hosting`]; applications use [`crate::sdk`].

// Node-owned multi-group Raft effects. Business authority remains in the core.

pub(crate) mod apply;
pub(crate) mod archive;
pub(crate) mod budget;
pub(crate) mod cache;
pub(crate) mod catalog;
mod catalog_wire;
pub(crate) mod cell_groups;
pub(crate) mod completion;
pub(crate) mod coordination_index;
pub(crate) mod disaster;
pub(crate) mod discovery;
pub(crate) mod effects;
mod entry_log;
pub(crate) mod execution;
mod filesystem;
pub(crate) mod fleet_catalog;
pub(crate) mod fleet_inspection_wire;
pub(crate) mod fleet_quorum_batch;
pub(crate) mod fleet_stop;
pub(crate) mod group_host;
pub(crate) mod host;
mod host_archive;
mod host_sql;
pub mod hosting;
pub(crate) mod inspection;
mod inspection_identity;
mod inspection_wire;
mod json;
mod leader_advice;
pub(crate) mod mailbox;
mod manifest;
pub(crate) mod member_state;
mod node_inspection_wire;
pub(crate) mod object_attribution;
pub(crate) mod object_metrics;
pub(crate) mod operations;
pub(crate) mod options;
mod partition_observation_wire;
pub(crate) mod performance;
pub(crate) mod physical_inventory;
pub(crate) mod restart_leadership;

mod query;
mod query_identity;
mod query_wire;
pub(crate) mod receipt_maintenance;
pub(crate) mod receipts;
mod records;
mod recovery;
mod replica;
pub(crate) mod rooted;
pub(crate) mod runtime;
pub(crate) mod snapshot;
mod source_receipt_bank;
mod spare_files;
pub(crate) mod storage;
#[cfg(test)]
#[path = "../../tests/support/raft_storage_fault.rs"]
#[allow(dead_code)]
mod storage_fault;
pub(crate) mod transport;
mod transport_frame;
pub(crate) mod transport_options;
#[doc(hidden)]
pub mod verification;
pub(crate) mod version;
mod working;
