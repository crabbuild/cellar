// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Shared deployment and actor settings for the embedded Linux examples.
use cellule::{
    engine_api::{Compat, WorkerConfigOptions},
    fleet::LoadedDeployment,
    sdk::*,
};

pub const NAME: &str = "native-unkernel";
pub const CLASS: &str = "JobLog";

pub(super) fn actor(signer: &PeerProbeSigner, handler_seconds: u64) -> ActorOptions {
    ActorOptions {
        core: ActorPolicy {
            max_resident: 64,
            max_cached_routes: 256,
            max_activations: 16,
            max_evictions: 4,
            max_releases: 4,
            max_outbound_websockets: 16,
            ownership_on_evict: OwnershipOnEvict::Sticky,
            require_node_lease: true,
            peer_protocol: cellule::peer_auth::PROTOCOL_VERSION,
            operation_deadline_ms: Some((handler_seconds + 10) * 1000),
            owner_log_recovery_backoff_ms: 50,
            owner_log_recovery_attempts: 3,
            alarm_resident_ms: 100,
            idle_evict_ms: None,
            pressure: Default::default(),
        },
        lease_ttl_ms: 10_000,
        placement_weight: 1,
        generation: signer.public_key_hex(),
        resume_generation: None,
    }
}

pub(super) fn graph() -> DeploymentGraph {
    DeploymentGraph::single(LoadedDeployment {
        event_streams: Vec::new(),
        native: None,
        script_name: NAME.into(),
        version: "v1".into(),
        prefix: "native-unkernel/v1".into(),
        options: WorkerConfigOptions {
            stream_bindings: Vec::new(),
            src: String::new(),
            script_name: NAME.into(),
            do_classes: vec![CLASS.into()],
            bindings: vec![("JOBS".into(), CLASS.into())],
            sql_bindings: Vec::new(),
            kv_bindings: Vec::new(),
            blob_bindings: Vec::new(),
            queue_bindings: Vec::new(),
            queue_consumers: Vec::new(),
            workflow_bindings: Vec::new(),
            vars: Vec::new(),
            node: String::new(),
            modules: Vec::new(),
            compat: Compat::default(),
        },
        asset_binding: None,
        loader_bindings: Vec::new(),
        assets: None,
        services: Vec::new(),
        crons: Vec::new(),
        cron_revision: None,
        containers: Vec::new(),
        fence_image: None,
        container_images: Vec::new(),
    })
}
