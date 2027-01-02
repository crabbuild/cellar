// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// Copyright 2026 Deno Land Inc. Apache-2.0 license.
// Modified for Cellule.

// Controller and SQL worker handles share deeply nested Send/Sync ownership.
#![recursion_limit = "256"]
#![warn(clippy::disallowed_methods, clippy::disallowed_types)]

//! Effect adapters for the clean-sheet core.
//!
//! The executable owns one serial actor which is the only caller of
//! `cellule_logic::on_event`. Adapter futures never borrow core state; they send
//! versioned completion events back through its mailbox.

// Compiles the example on the crate's page with the documentation tests.
#[cfg(doctest)]
#[doc = include_str!("README.md")]
struct ReadmeExample;

#[path = "execution/select.rs"]
mod tokio_select;
// Shared integration fixtures and retained daemon conformance sources may name
// the library dependency explicitly when included in an in-crate test.
#[cfg(any(test, cellule_internal_tests))]
extern crate self as cellule;
// Compile shared fixtures only once in the library test target.
#[cfg(test)]
#[allow(dead_code)]
#[path = "tests/support/raft_catalog_fault.rs"]
mod test_catalog_fault;
#[cfg(test)]
#[path = "tests/support/html.rs"]
mod test_deployment;
#[doc(hidden)]
pub use tokio_select::__asyncrt_select_support;

#[path = "actor/mod.rs"]
pub mod actor;
#[path = "application/mod.rs"]
pub mod application;
mod discovery;
pub mod sdk;
#[cfg(all(test, cellule_internal_tests))]
mod conformance_core_loop_tests {
    include!(env!("CELLULE_CONFORMANCE_CORE_LOOP_TESTS"));
}
#[cfg(all(test, cellule_internal_tests))]
mod conformance_facet_failure_tests {
    include!(env!("CELLULE_CONFORMANCE_FACET_FAILURE_TESTS"));
}
#[path = "runtime/assets/mod.rs"]
pub mod assets;
#[cfg(not(cellule_internal_tests))]
#[path = "execution/domain.rs"]
pub mod asyncrt;
// The internal test flag alone selects the simulated asyncrt, so an external
// test harness built with the flag sees the same simulated world the
// in-crate suites see. `test` must not be part of the gate:
// a dependency never has it, and the harness binary builds unflagged,
// so the shipped and harness builds keep the real asyncrt.
#[cfg(cellule_internal_tests)]
#[allow(clippy::disallowed_methods, clippy::disallowed_types)]
pub mod asyncrt {
    include!(env!("CELLULE_INTERNAL_ASYNCRT"));
}
#[cfg(all(test, cellule_internal_tests))]
mod asyncrt_contract_tests {
    include!(env!("CELLULE_INTERNAL_ASYNCRT_TESTS"));
}
#[path = "storage/object/bucket.rs"]
pub mod bucket;
#[path = "cli/cell_cli.rs"]
pub mod cell_cli;
#[path = "runtime/cells/dispatch.rs"]
pub mod cell_dispatch;
#[path = "runtime/cells/host.rs"]
mod cell_host;
#[path = "runtime/cells/state.rs"]
pub mod cell_runtime;
#[path = "node/reload_certificate.rs"]
pub mod clean_reload;
#[path = "cli/cli_options.rs"]
pub mod cli_options;
#[path = "cli/cli_output.rs"]
pub mod cli_output;
#[path = "containers/mod.rs"]
pub mod container;
#[path = "node/managed.rs"]
pub mod control_plane;
#[path = "node/mod.rs"]
pub mod daemon;
#[path = "fleet/retirement.rs"]
pub mod dead_node_gc;
#[path = "cli/deploy/mod.rs"]
pub mod deploy;
#[path = "cli/dev.rs"]
pub mod dev;
#[path = "containers/docker.rs"]
pub mod docker;
#[path = "fleet/drain.rs"]
pub mod drain_token;
#[path = "runtime/contracts.rs"]
pub mod engine_api;
#[path = "cli/environment.rs"]
pub mod env_vars;
#[path = "cli/sql_cli.rs"]
pub mod sql_cli;
#[cfg(cellule_internal_tests)]
#[allow(clippy::disallowed_methods)]
#[doc(hidden)]
pub mod fault {
    include!(env!("CELLULE_INTERNAL_SQLITE_FAULT"));
}
#[path = "runtime/cells/facet_streams.rs"]
pub(crate) mod facet_streams;
#[path = "deployment/fleet.rs"]
pub mod fleet;
#[path = "runtime/generation.rs"]
pub mod generation;
#[path = "runtime/invocation/channels.rs"]
pub mod host_channels;
#[path = "runtime/cells/facets/mod.rs"]
pub mod host_facets;
#[path = "transport/http/fetch.rs"]
pub(crate) mod host_fetch;
#[path = "runtime/invocation/gates.rs"]
pub mod host_gates;
// Retain host interfaces while their remaining native frontends are ported.
#[allow(dead_code)]
#[path = "runtime/invocation/context/mod.rs"]
pub mod host_io;
#[path = "runtime/workers/loader/mod.rs"]
pub mod host_loader;
#[path = "runtime/invocation/rpc.rs"]
pub(crate) mod host_rpc;
#[path = "runtime/invocation/service.rs"]
pub mod host_service;
#[path = "execution/services.rs"]
pub mod host_services;
#[path = "transport/http/policy.rs"]
pub mod http_policy;
#[path = "execution/inbound_rpc.rs"]
mod inbound_rpc;
#[path = "execution/native_rpc_decode.rs"]
mod native_rpc_decode;
#[path = "execution/outbound_rpc.rs"]
mod outbound_rpc;
#[path = "execution/rpc_reservation.rs"]
mod rpc_reservation;
#[path = "execution/rpc_response.rs"]
mod rpc_response;
#[cfg(not(cellule_internal_tests))]
#[path = "execution/turn_relief.rs"]
mod turn_relief;
// Retain host interfaces while their remaining native frontends are ported.
#[allow(dead_code)]
#[path = "transport/tcp/mod.rs"]
pub(crate) mod host_tcp;
#[path = "runtime/invocation/turn.rs"]
pub mod host_turn;
#[path = "transport/websocket/bindings.rs"]
pub(crate) mod host_websocket;
#[path = "application/html_rewriter/backend.rs"]
pub(crate) mod html_rewriter;
// Retain host interfaces while their remaining native frontends are ported.
#[allow(dead_code)]
#[path = "transport/http/streams.rs"]
pub mod http_streams;
#[path = "application/kv/blob_backend.rs"]
pub mod kv_blob;
#[path = "cli/kv_cli.rs"]
pub mod kv_cli;
#[cfg(not(cellule_internal_tests))]
#[path = "fleet/lease_runtime.rs"]
pub(crate) mod lease_runtime;
#[path = "runtime/workers/loader_policy.rs"]
pub mod loader_policy;
#[path = "storage/object/local_store.rs"]
pub(crate) mod local_store;
#[path = "durability/log/options.rs"]
pub mod log_options;
#[path = "durability/replication/backend.rs"]
pub mod ltx_repl;
#[path = "durability/replication/handle.rs"]
pub mod ltx_replication;
#[path = "platform/machine.rs"]
pub mod machine;
#[path = "platform/memory.rs"]
pub mod memory;
#[path = "cli/native_deploy/mod.rs"]
pub mod native_deploy;
#[path = "runtime/workers/native/mod.rs"]
pub(crate) mod native_worker;
#[path = "storage/object/multipart.rs"]
mod object_multipart;
#[path = "durability/raft/mod.rs"]
pub mod raft;
#[path = "cli/supervise/mod.rs"]
#[cfg(unix)]
mod supervise;
#[path = "runtime/workers/worker.rs"]
pub mod worker;
// Retain host interfaces while their remaining native frontends are ported.
#[allow(dead_code)]
#[path = "runtime/workers/config/mod.rs"]
pub mod worker_config;
/// Engine-independent Rust application primitives.
pub use cellule_native as native;
#[path = "cli/blob_cli.rs"]
pub mod blob_cli;
#[path = "storage/blob/mod.rs"]
pub(crate) mod blob_store;
#[path = "cli/event_cli.rs"]
pub mod event_cli;
#[path = "node/lifecycle.rs"]
pub mod node_lifecycle;
#[path = "durability/log/mod.rs"]
pub mod node_log;
#[path = "cli/outbox_cli.rs"]
pub mod outbox_cli;
#[path = "cli/stream_cli.rs"]
pub mod stream_cli;

#[doc(hidden)]
#[path = "observability/event_inventory.rs"]
pub mod event_inventory;
#[path = "observability/event_metrics.rs"]
pub mod event_metrics;
#[path = "observability/event_state.rs"]
pub mod event_state;
#[path = "observability/filesystem_state.rs"]
pub mod filesystem_state;
#[path = "fleet/admission.rs"]
pub(crate) mod fleet_admission;
#[path = "fleet/operator.rs"]
pub(crate) mod operator_cell;
#[doc(hidden)]
#[path = "observability/otlp.rs"]
pub mod otlp;
#[path = "fleet/ownership.rs"]
pub mod ownership_store;
#[path = "fleet/peer/auth.rs"]
pub mod peer_auth;
#[path = "fleet/peer/lease.rs"]
pub(crate) mod peer_lease;
#[path = "fleet/peer/probe.rs"]
pub mod peer_probe;
#[path = "runtime/workers/pool.rs"]
pub mod pool;
#[path = "deployment/protocol.rs"]
pub mod protocol;
#[path = "application/queue/batching.rs"]
pub(crate) mod queue_batching;
#[path = "cli/queue_cli.rs"]
pub mod queue_cli;
#[path = "application/queue/policy.rs"]
pub mod queue_policy;
#[path = "cli/raft_cli/mod.rs"]
pub mod raft_cli;
#[path = "fleet/refusal.rs"]
pub(crate) mod refusal;
#[path = "durability/replication/storage.rs"]
pub mod replica_storage;
#[path = "durability/replication/contracts.rs"]
pub mod replication;
#[path = "durability/replication/coverage.rs"]
pub(crate) mod replication_coverage;
#[path = "durability/replication/dirty_cells.rs"]
mod replication_dirty_cells;
#[path = "durability/replication/history.rs"]
mod replication_history;
#[path = "durability/replication/options.rs"]
pub mod replication_options;
#[path = "durability/replication/work.rs"]
pub(crate) mod replication_work;
#[path = "runtime/mod.rs"]
pub mod runtime;
#[path = "runtime/policy.rs"]
pub mod runtime_policy;
#[path = "node/listeners.rs"]
pub mod startup;
#[path = "storage/sqlite/mod.rs"]
pub mod storage;
#[path = "observability/telemetry.rs"]
pub mod telemetry;
#[path = "fleet/wake/mod.rs"]
pub mod wake;
#[path = "fleet/wake/entry.rs"]
pub mod wake_entry;
#[path = "fleet/wake/format.rs"]
pub mod wake_format;
#[path = "transport/websocket/client.rs"]
pub mod ws_client;
#[path = "transport/websocket/registry.rs"]
pub mod ws_registry;
#[path = "transport/websocket/shared.rs"]
pub(crate) mod ws_shared;
#[path = "transport/websocket/upgrades.rs"]
pub(crate) mod ws_tunnel;

#[cfg(all(test, cellule_internal_tests))]
mod composed_simulation {
    include!(env!("CELLULE_INTERNAL_COMPOSED_SIMULATION"));
}

#[cfg(all(test, cellule_internal_tests))]
mod simulation_reproduction {
    include!(env!("CELLULE_INTERNAL_SIMULATION_REPRODUCTION"));
}

#[cfg(all(test, cellule_internal_tests))]
mod token_lifecycle_tests {
    include!(env!("CELLULE_INTERNAL_TOKEN_PROBE"));
}

#[cfg(all(test, cellule_internal_tests))]
mod conformance_world_tests {
    include!(env!("CELLULE_CONFORMANCE_WORLD_TESTS"));
}

#[cfg(all(test, cellule_internal_tests))]
#[allow(clippy::disallowed_methods)]
mod conformance_world_s2_tests {
    include!(env!("CELLULE_CONFORMANCE_WORLD_S2_TESTS"));
}

#[cfg(all(test, cellule_internal_tests))]
#[allow(clippy::disallowed_methods)]
mod conformance_o3_oracle {
    include!(env!("CELLULE_CONFORMANCE_O3_ORACLE_TESTS"));
}

#[cfg(all(test, cellule_internal_tests))]
#[allow(clippy::disallowed_methods)]
mod conformance_world_s5a_tests {
    include!(env!("CELLULE_CONFORMANCE_WORLD_S5A_TESTS"));
}

#[cfg(all(test, cellule_internal_tests))]
#[allow(clippy::disallowed_methods)]
mod conformance_world_s5c_tests {
    include!(env!("CELLULE_CONFORMANCE_WORLD_S5C_TESTS"));
}

#[cfg(cellule_internal_tests)]
#[allow(clippy::disallowed_methods)]
#[doc(hidden)]
pub mod conformance_sim_store {
    include!(env!("CELLULE_CONFORMANCE_SIM_STORE_TESTS"));
}

#[cfg(cellule_internal_tests)]
#[allow(clippy::disallowed_methods)]
#[doc(hidden)]
pub mod conformance_sim_cell_host {
    include!(env!("CELLULE_CONFORMANCE_SIM_CELL_HOST_TESTS"));
}

#[cfg(all(test, cellule_internal_tests))]
#[allow(clippy::disallowed_methods)]
pub(crate) mod conformance_world_s1_tests {
    include!(env!("CELLULE_CONFORMANCE_WORLD_S1_TESTS"));
}

#[cfg(all(test, cellule_internal_tests))]
#[allow(clippy::disallowed_methods)]
pub(crate) mod conformance_world_coverage {
    include!(env!("CELLULE_CONFORMANCE_WORLD_COVERAGE_TESTS"));
}

#[cfg(all(test, cellule_internal_tests))]
#[allow(clippy::disallowed_methods)]
mod conformance_world_s3_tests {
    include!(env!("CELLULE_CONFORMANCE_WORLD_S3_TESTS"));
}

#[cfg(all(test, cellule_internal_tests))]
#[allow(clippy::disallowed_methods)]
mod conformance_world_s5b_tests {
    include!(env!("CELLULE_CONFORMANCE_WORLD_S5B_TESTS"));
}

/// Completion token for a resident-isolate reservation made by the decision
/// core. Dropping the queued/running job reports that the cell is idle again;
/// the token contains no selection or lifecycle policy of its own.
pub struct CellActivityGuard {
    finish: Option<Box<dyn FnOnce() + Send>>,
}

impl CellActivityGuard {
    pub fn new(finish: impl FnOnce() + Send + 'static) -> Self {
        Self {
            finish: Some(Box::new(finish)),
        }
    }
}

impl Drop for CellActivityGuard {
    fn drop(&mut self) {
        if let Some(finish) = self.finish.take() {
            finish();
        }
    }
}

/// A stateless entrypoint selected for one fetch request.
#[derive(Clone, Debug, PartialEq)]
pub struct WorkerFetchEntrypoint {
    pub name: String,
    /// The caller's `ctx.props` as structured-clone bytes. An empty vector
    /// represents an omitted or `undefined` props value.
    pub props: Vec<u8>,
}

/// Resource limits selected by a Worker Loader stub for one invocation.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkerInvocationLimits {
    pub cpu_ms: Option<u32>,
    pub sub_requests: Option<u32>,
}

/// One operation on a Worker entrypoint. A property read has no arguments,
/// while a call owns its complete receiver path and structured-clone payload.
pub enum WorkerRpcOperation {
    Get { path: Vec<String> },
    Call { path: Vec<String>, args: Vec<u8> },
}

pub enum WorkerJob {
    Fetch {
        queued_at: std::time::Instant,
        /// An entrypoint dispatcher target, or the direct default export when
        /// absent.
        entrypoint: Option<WorkerFetchEntrypoint>,
        invocation_limits: Option<WorkerInvocationLimits>,
        url: String,
        method: String,
        body: engine_api::RequestBody,
        headers: Vec<(String, String)>,
        request_id: Option<engine_api::RequestId>,
        /// Receives one completed invocation report for Dynamic Worker tails.
        /// Ordinary fetches leave this empty.
        tail_report: Option<tokio::sync::oneshot::Sender<String>>,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<engine_api::HttpResponse>>,
    },
    Rpc {
        entrypoint: String,
        operation: WorkerRpcOperation,
        /// Identifies the caller's cancellation lifetime, as for fetch.
        request_id: Option<engine_api::RequestId>,
        /// The caller's `ctx.props` as structured-clone bytes, the same
        /// encoding as `args`. It is empty when the caller sent none, which no
        /// encoded value can be. A Worker Loader entrypoint or a transferred
        /// Service Binding can set it.
        props: Vec<u8>,
        invocation_limits: Option<WorkerInvocationLimits>,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<Vec<u8>>>,
    },
    Queue {
        queued_at: std::time::Instant,
        batch: engine_api::QueueBatch,
        reply: tokio::sync::oneshot::Sender<anyhow::Result<engine_api::QueueDispatchResult>>,
    },
}

/// Temporary host seam required by the verbatim JS adapter. The runtime
/// adapter will construct the real shared Worker queue; lifecycle policy does
/// not move into this type.
/// Compatibility switches copied with the JS adapter. These are runtime
/// semantics, not lifecycle decisions.
pub fn worker_compat(metadata: &serde_json::Value) -> engine_api::Compat {
    let flags = metadata
        .get("compatibility_flags")
        .and_then(serde_json::Value::as_array);
    let has_flag = |name: &str| {
        flags.is_some_and(|flags| {
            flags
                .iter()
                .any(|flag| flag.as_str().is_some_and(|flag| flag == name))
        })
    };
    let date = metadata
        .get("compatibility_date")
        .and_then(serde_json::Value::as_str);
    let switch = |enable: &str, disable: &str, since: &str| {
        if has_flag(enable) {
            return true;
        }
        if has_flag(disable) {
            return false;
        }
        date.is_some_and(|date| date >= since)
    };
    engine_api::Compat {
        delete_all_deletes_alarm: switch(
            "delete_all_deletes_alarm",
            "delete_all_preserves_alarm",
            "2026-02-24",
        ),
        js_rpc: has_flag("js_rpc"),
        fetcher_get_put_delete: !switch(
            "fetcher_no_get_put_delete",
            "fetcher_has_get_put_delete",
            "2024-03-26",
        ),
        sqlite_vec: has_flag("sqlite_vec"),
        websocket_standard_binary_type: has_flag("websocket_standard_binary_type"),
        queue_json_messages: switch(
            "queue_json_messages",
            "queue_structured_messages",
            "2024-03-18",
        ),
    }
}

#[path = "deployment/cron.rs"]
mod deployment_cron;
