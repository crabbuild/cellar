// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! FleetCare on fleet-managed Raft cell groups at quorum durability.
//!
//! `provision` declares the fleet, one namespace per class and the three
//! voters. Each voter then starts with a fresh process generation; slot 0
//! also serves the fleet operator API and the bundled console. The runner's
//! compiled CLI admits every voter's capacity and creates each namespace's
//! first group, which every voter then starts.
// The voter's configuration and private files live on the host filesystem.
#![allow(clippy::disallowed_methods)]
pub mod configuration;
pub mod managed;
mod operations;

use anyhow::Result;
use cellule::sdk::consensus::{GroupHistory, GroupId, IncarnationId, NamespaceId, ProposalId};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};

pub use operations::{provision, serve};

/// One namespace per registered class, in observation order.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Namespace {
    Devices,
    Books,
    Inventory,
    Dispatch,
    Sql,
    Kv,
    Queue,
    Cron,
    Events,
    EventCatalog,
}

impl Namespace {
    pub const ALL: [Self; 10] = [
        Self::Devices,
        Self::Books,
        Self::Inventory,
        Self::Dispatch,
        Self::Sql,
        Self::Kv,
        Self::Queue,
        Self::Cron,
        Self::Events,
        Self::EventCatalog,
    ];

    pub fn name(self) -> &'static str {
        match self {
            Self::Devices => "devices",
            Self::Books => "books",
            Self::Inventory => "inventory",
            Self::Dispatch => "dispatch",
            Self::Sql => "sql",
            Self::Kv => "kv",
            Self::Queue => "queue",
            Self::Cron => "cron",
            Self::Events => "events",
            Self::EventCatalog => "event-catalog",
        }
    }

    pub fn class(self) -> String {
        match self {
            Self::Devices => "Device".into(),
            Self::Books => "WorkOrderBook".into(),
            Self::Inventory => "Inventory".into(),
            Self::Dispatch => cellule::deploy::workflow_class(crate::config::SCRIPT),
            Self::Sql => cellule::deploy::SQL_CLASS.into(),
            Self::Kv => cellule::deploy::KV_CLASS.into(),
            Self::Queue => cellule::deploy::QUEUE_CLASS.into(),
            Self::Cron => cellule_logic::cron::RESERVED_CLASS.into(),
            Self::Events => cellule::deploy::EVENT_STREAM_CLASS.into(),
            Self::EventCatalog => cellule::deploy::EVENT_CATALOG_CLASS.into(),
        }
    }

    fn derived(self, role: &str) -> [u8; 16] {
        let digest = Sha256::digest(format!("fleetcare/raft/v1/{role}/{}", self.name()));
        let mut bytes = [0; 16];
        bytes.copy_from_slice(&digest[..16]);
        bytes
    }

    pub fn id(self) -> Result<NamespaceId> {
        Ok(NamespaceId::new(self.derived("namespace"))?)
    }

    /// The namespace's first, all-range group.
    pub fn group(self) -> Result<GroupHistory> {
        Ok(GroupHistory {
            cluster: configuration::cluster()?,
            namespace: self.id()?,
            group: GroupId::new(self.derived("group"))?,
            incarnation: IncarnationId::new(self.derived("incarnation"))?,
        })
    }

    pub fn creation(self) -> Result<ProposalId> {
        Ok(ProposalId::new(self.derived("creation"))?)
    }
}

/// Every namespace's first-group identity, for the runner's operator plans.
pub fn plan() -> Result<Value> {
    let namespaces = Namespace::ALL
        .into_iter()
        .map(|namespace| {
            let group = namespace.group()?;
            Ok(json!({
                "name": namespace.name(),
                "class": namespace.class(),
                "namespace_id": hex::encode(group.namespace.bytes()),
                "group_id": hex::encode(group.group.bytes()),
                "incarnation_id": hex::encode(group.incarnation.bytes()),
                "creation_id": hex::encode(namespace.creation()?.bytes()),
            }))
        })
        .collect::<Result<Vec<_>>>()?;
    Ok(json!({"fleet": configuration::FLEET, "namespaces": namespaces}))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::{AppConfig, Profile};
    use std::sync::Arc;

    fn application() -> Arc<AppConfig> {
        Arc::new(AppConfig {
            profile: Profile::Smoke,
            node: "test".into(),
            token: "fleetcare-test-token".into(),
            asynchronous: true,
            simulator: None,
            container_image: Some("refused-on-cell-groups".into()),
            fence_image: Some("refused-on-cell-groups".into()),
            offline_ms: 60_000,
            reservation_ms: 60_000,
        })
    }

    #[test]
    fn the_cell_group_deployment_admits_one_class_per_namespace() -> Result<()> {
        let config = application();
        let registry = crate::raft_application(config.clone())?;
        registry.validate_deployment(&crate::deployment::raft_graph(&config).primary)?;
        let mut identities = std::collections::BTreeSet::new();
        for namespace in Namespace::ALL {
            let class = registry.resolve_raft_class(&namespace.class())?;
            assert_ne!(class.schema_digest(), [0; 32], "{}", namespace.name());
            let group = namespace.group()?;
            assert!(identities.insert(group.namespace.bytes()));
            assert!(identities.insert(group.group.bytes()));
            assert!(identities.insert(group.incarnation.bytes()));
            assert!(identities.insert(namespace.creation()?.bytes()));
        }
        Ok(())
    }

    #[test]
    fn the_fleet_host_deployment_is_refused_on_cell_groups() -> Result<()> {
        let config = application();
        let registry = crate::raft_application(config.clone())?;
        assert!(registry
            .validate_deployment(&crate::deployment::graph(&config).primary)
            .is_err());
        Ok(())
    }

    #[test]
    fn the_console_declares_the_cell_group_bindings() -> Result<()> {
        let config = application();
        let graph = crate::deployment::raft_graph(&config);
        let manifest = crate::deployment::declared_manifest(&graph)?;
        assert_eq!(
            manifest
                .native
                .as_ref()
                .map(|native| &native.application_version),
            Some(&graph.primary.version)
        );
        assert_eq!(manifest.crons, graph.primary.crons);
        cellule::native_deploy::Package {
            primary: manifest.clone(),
            cohosted: Vec::new(),
        }
        .validate()?;
        let bindings = &manifest.raw_metadata["bindings"];
        let count = |kind: &str| {
            bindings
                .as_array()
                .into_iter()
                .flatten()
                .filter(|binding| binding["type"] == kind)
                .count()
        };
        assert_eq!(count("sql"), config.profile.counts().sql);
        assert_eq!(count("kv"), config.profile.counts().kv);
        assert_eq!(count("queue"), config.profile.counts().queues);
        assert_eq!(count("workflow"), 1);
        assert_eq!(count("worker_loader") + count("service"), 0);
        Ok(())
    }

    #[test]
    fn node_limits_fit_the_replay_bank() -> Result<()> {
        let limits = configuration::limits()?;
        assert_eq!(limits.manifest.max_cells, configuration::CELLS_PER_GROUP);
        assert_eq!(limits.namespaces.max_namespaces, Namespace::ALL.len());
        Ok(())
    }
}
