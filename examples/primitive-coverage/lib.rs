// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Configuration and provisioning shared by primitive lab voters.
#![allow(clippy::disallowed_methods)]

pub mod configuration;
pub mod controller_manifest;
#[cfg(feature = "qualification-sql-reply-loss")]
pub mod event_append_reply_loss;
mod guest_binding_receipt;
mod guest_named_receipt;
mod guest_queue_receipt;
mod guest_sql_receipt;
#[cfg(feature = "qualification-sql-reply-loss")]
mod guest_sql_reply_loss;
mod guest_storage_archive;
pub use guest_storage_archive::restore_queue;
pub mod guest_storage_observe;
pub mod managed;
pub mod managed_disaster;
pub mod queue;
pub mod queue_disaster;
pub mod replacement;
pub mod static_movement;
pub mod unmanaged;
