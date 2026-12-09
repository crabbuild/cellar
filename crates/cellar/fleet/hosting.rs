// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

//! Fleet durability, the embedded actor and the direct host filesystem.
//!
//! Library hosts that assemble the Fleet backend use these alongside
//! [`crate::sdk`]; applications do not need them. The replica storage, log
//! and host filesystem options they take stay in [`crate::sdk`], because node
//! configuration names them.
//!
//! Replication uses the application's storage client and explicit policy.
//! Start it inside the domain that will own its tasks and cell databases.
//!
//! ```no_run
//! use cellar::fleet::hosting::Replication;
//! use cellar::sdk::{ExecutionDomain, ReplicaStorage, ReplicaStorageOptions,
//!     ReplicationOptions};
//! use object_store::ObjectStore;
//! use std::{path::Path, sync::Arc, time::Duration};
//!
//! async fn replication(domain: &ExecutionDomain, watch: &Path,
//!     client: Arc<dyn ObjectStore>) -> anyhow::Result<Replication>
//! {
//!     let storage = ReplicaStorage::new(client, ReplicaStorageOptions {
//!         prefix: "fleets/accounts".into(), ..Default::default()
//!     })?;
//!     domain.run(async {
//!         Replication::start(watch, storage, ReplicationOptions {
//!             durability_timeout: Duration::from_secs(15),
//!             sync_concurrency: 32, restore_concurrency: 16,
//!             ..Default::default()
//!         })
//!     }).await?
//! }
//! ```
//!
//! [`ReplicaStorage::with_range_readers`] lets the application supply blocking
//! page-fault readers and their transport. The generic storage path uses the
//! supplied client on a helper executor; [`ReplicaStorage::s3`] explicitly
//! selects the signed S3 fault reader and the supplied client's provider.
//! [`crate::bucket::Bucket::from_clients`] accepts ordinary, CAS and paginated
//! clients. Configure the CAS client without retries so ambiguous writes remain
//! visible to the ownership protocol.
//!
//! Fleet logs take an immutable [`LogOptions`] and an authenticated
//! [`LogTransport`]. [`SignedPeerTransport::from_clients`] retains the host's
//! ordinary and ordered-stream HTTP pools. Custom implementations must verify
//! peer identity and protocol at both ends. Every replacement ensemble retains
//! the same host policy; [`NodeLogManager::from_environment`] is the CLI adapter.
//! Construct the manager in the replication's domain and call
//! [`NodeLogManager::recover_self`] before installing the node's lease. Retain
//! one [`DurabilityOwner`] to own the coupled log and replication tasks.
//! Its local shutdown joins those tasks after runtime admission has stopped;
//! a complete application shutdown must first drain accepted writes and preserve
//! ownership and recovery invariants. Closing an execution domain forcibly
//! cancels its work and provides no durability drain proof.
//!
//! [`ReplicaStorage::with_range_readers`]: crate::sdk::ReplicaStorage::with_range_readers
//! [`ReplicaStorage::s3`]: crate::sdk::ReplicaStorage::s3
//! [`LogOptions`]: crate::sdk::LogOptions
//! [`LogTransport`]: crate::sdk::LogTransport

pub use crate::actor::{Actor, ActorServices};
pub use crate::ltx_replication::Replication;
pub use crate::node_log::{
    DurabilityOwner, FollowerStore, NodeLogManager, OwnLog, SignedPeerTransport,
};
pub use cellar_ltx::DirectFileSystem;
