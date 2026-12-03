// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Configuration and unmanaged provisioning shared by primitive lab voters.
#![allow(clippy::disallowed_methods)]

pub mod configuration;
pub mod controller_manifest;
mod guest_storage_archive;
pub mod guest_storage_observe;
pub mod queue;
pub mod unmanaged;
