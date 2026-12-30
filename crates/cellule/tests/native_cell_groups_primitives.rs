// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Shared Storage over private commands and pinned committed queries.
// Filesystem descriptors traverse the native activation and HTTP client types.
#![recursion_limit = "256"]

use anyhow::{ensure, Context as _, Result};
use cellule::engine_api::RpcData;
use cellule::raft::hosting::{LeadershipTransfer, RaftCellsOperator, RuntimeError};
use cellule::raft::verification::cell_groups::{dispatch_fault, DispatchFault};
use cellule::raft::verification::ExecutionError;
use cellule::sdk::{
    consensus::*, Application, Cell, Context, HandlerFuture, Invocation, Output, RaftClass,
    Registry, Storage,
};
use futures_util::FutureExt;
use managed_fixture::{ArchiveSetup, FirstGroupSetup, Fixture, ManagedCluster, TIMEOUT};
use serde_json::json;
use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc, Mutex,
};
use std::time::Duration;
use tokio::sync::Notify;

#[path = "support/cell_group_dispatch_reply.rs"]
mod dispatch_reply;

#[path = "support/cell_group_primitive_acceptance.rs"]
mod acceptance;
#[path = "support/cell_group_primitive_evidence.rs"]
mod evidence;
#[path = "support/cell_group_primitive_binding_capacity.rs"]
mod primitive_binding_capacity;
#[path = "support/cell_group_primitive_case12.rs"]
mod primitive_case12;
#[path = "support/cell_group_primitive_catalog.rs"]
mod primitive_catalog;
#[path = "support/cell_group_primitive_cell_queue.rs"]
mod primitive_cell_queue;
#[path = "support/cell_group_primitive_docker_lab.rs"]
mod primitive_docker_lab;
#[path = "support/cell_group_primitive_driver.rs"]
mod primitive_driver;
#[path = "support/cell_group_primitive_event_log.rs"]
mod primitive_event_log;
#[path = "support/cell_group_primitive_events.rs"]
mod primitive_events;
#[path = "support/cell_group_primitive_guest_named.rs"]
mod primitive_guest_named;
#[path = "support/cell_group_primitive_guest_queue.rs"]
mod primitive_guest_queue;
#[path = "support/cell_group_primitive_guest_sql.rs"]
mod primitive_guest_sql;
#[path = "support/cell_group_primitive_guest_sql_child.rs"]
mod primitive_guest_sql_child;
#[path = "support/cell_group_primitive_guest_storage.rs"]
mod primitive_guest_storage;
#[path = "support/cell_group_primitive_kv.rs"]
mod primitive_kv;
#[path = "support/cell_group_primitive_kv_identity.rs"]
mod primitive_kv_identity;
#[path = "support/cell_group_primitive_kv_operator.rs"]
mod primitive_kv_operator;
#[path = "support/cell_group_primitive_lab.rs"]
mod primitive_lab;
#[path = "support/cell_group_primitive_leader.rs"]
mod primitive_leader;
#[path = "support/cell_group_primitive_operator.rs"]
mod primitive_operator;
#[path = "support/cell_group_primitive_outbox.rs"]
mod primitive_outbox;
#[path = "support/cell_group_primitive_queue.rs"]
mod primitive_queue;
#[path = "support/cell_group_primitive_relay.rs"]
mod primitive_relay;
#[path = "support/cell_group_primitive_replacement.rs"]
mod primitive_replacement;
#[path = "support/cell_group_primitive_sql.rs"]
mod primitive_sql;
#[path = "support/cell_group_primitive_stream.rs"]
mod primitive_stream;
#[path = "support/cell_group_primitive_stream_cut.rs"]
mod primitive_stream_cut;

/// The validator's negative suite. Lowering it requires reviewing case 31.
const COVERAGE_REJECTION_TESTS: usize = 15;

/// CG-17 case 31. The reviewed inventory, required coverage cells and report
/// schema are checked by the independent validator that `plan.py` runs for
/// CG-17 and the CG-15/16 release reruns. Its negative fixtures drop one API,
/// family, scenario, image mode, namespace, durability, feature, provider or
/// public path; substitute an ordinary backend; mark ignored or zero-selected
/// cases; duplicate cells; corrupt artifact hashes; or mix revisions. Each
/// refuses even when every named test prints success.
#[test]
fn primitives_coverage_manifest_and_rejection() -> Result<()> {
    let catalog: serde_json::Value = serde_json::from_str(&acceptance::python(&[
        "tools/multi-raft/primitive_coverage.py",
        "check-catalog",
    ])?)?;
    ensure!(
        catalog["entries"].as_u64().is_some_and(|n| n > 0)
            && catalog["required_cells_for_listed_entries"]
                .as_u64()
                .is_some_and(|n| n > 0),
        "the coverage catalog lists no required cells: {catalog}"
    );
    ensure!(
        catalog["unclassified_exports"].as_u64() == Some(0)
            && catalog["cases_without_cells"]
                .as_array()
                .is_some_and(Vec::is_empty),
        "the coverage catalog leaves exports or workload cases unassigned: {catalog}"
    );
    let rejections = acceptance::python_tests("tools/multi-raft", &["test_primitive_coverage"])?;
    ensure!(
        rejections >= COVERAGE_REJECTION_TESTS,
        "coverage rejection suite shrank to {rejections} tests"
    );
    // plan.py refuses every CG-17, CG-15 and CG-16 record without a verified
    // report, reads the contracts at the record's source and refuses a
    // partial inventory.
    acceptance::python_tests(
        "tools/multi-raft/release",
        &[
            "test_plan.PlanTests.test_named_passes_cannot_waive_primitive_report_in_any_acceptance_gate",
            "test_plan.PlanTests.test_outer_acceptance_reads_contracts_at_source_and_refuses_partial_inventory",
        ],
    )?;
    Ok(())
}

#[test]
fn primitive_acceptance_oracles_refuse_zero_skipped_or_failed_selections() -> Result<()> {
    ensure!(acceptance::selected("Ran 2 tests in 0.1s\n\nOK\n")? == 2);
    for summary in [
        "Ran 0 tests in 0.0s\n\nOK\n",
        "Ran 1 test in 0.1s\n\nOK (skipped=1)\n",
        "Ran 3 tests in 0.1s\n\nFAILED (failures=1)\n",
        "OK\n",
    ] {
        ensure!(
            acceptance::selected(summary).is_err(),
            "accepted {summary:?}"
        );
    }
    Ok(())
}

/// The evidence library's artifacts must satisfy the independent per-run
/// check. The plan, processes, Docker journal and outcomes here are synthetic:
/// this qualifies the format a driver emits, never a primitive or a runtime.
#[test]
#[allow(clippy::disallowed_methods)] // Writes a temporary report directory.
fn primitive_evidence_artifacts_pass_the_independent_run_check() -> Result<()> {
    let report = tempfile::tempdir()?;
    let root = report.path();
    let case = "primitives_leader_loss_quorum_refusal_and_restart";
    let voter = evidence::sha256(b"synthetic voter");
    let processes: Vec<_> = (1..=4)
        .map(|n| evidence::Process {
            id: format!("{n:064x}"),
            disk: format!("disk-{n}"),
            cgroup: format!("cgroup-{n}"),
            cpu_millis: 1000,
            memory_bytes: 1 << 30,
            voter_sha256: voter.clone(),
        })
        .collect();
    let mut binaries: std::collections::BTreeMap<_, _> = ["application", "cli", "test", "voter"]
        .into_iter()
        .map(|role| (role.to_owned(), evidence::sha256(role.as_bytes())))
        .collect();
    binaries.insert("voter".into(), voter);
    let slots = (0..)
        .zip(&processes)
        .map(|(slot, process)| evidence::Slot {
            slot,
            role: if slot < 3 { "voter" } else { "standby" }.into(),
            process: process.id.clone(),
            endpoints: evidence::Endpoints {
                public: format!("http://10.0.0.{slot}:8080"),
                command: format!("http://10.0.0.{slot}:8081"),
                observation: format!("http://10.0.0.{slot}:8081/observe"),
                peer: format!("10.0.0.{slot}:7000"),
                admin: None,
            },
        })
        .collect();
    let plan = evidence::Plan {
        format: 1,
        execution: "leader-0".into(),
        platform: evidence::Platform::Docker,
        case: case.into(),
        source_revision: "f".repeat(40),
        binaries,
        processes,
        slots,
        rustfs: evidence::Rustfs {
            container: Some("7".repeat(64)),
            endpoint: "http://rustfs:9000".into(),
            bucket: "cellule-primitive".into(),
            prefix: "run".into(),
        },
        cells: Vec::new(),
    };
    // One execution covers the entry's `sdk` and `native` cells together.
    let write_plan = |execution: &str, plan: &evidence::Plan, paths: &[&str]| -> Result<_> {
        let mut plan = plan.clone();
        plan.execution = execution.into();
        let mut contexts = Vec::new();
        for (index, path) in paths.iter().enumerate() {
            let prefix = format!("executions/{execution}/cells/{index}");
            let mut context = evidence::RunContext {
                format: 1,
                platform: plan.platform,
                cell: String::new(),
                entry: "cell-storage".into(),
                scenario: "leader".into(),
                case: case.into(),
                source_revision: plan.source_revision.clone(),
                configuration: evidence::Configuration {
                    backend: "cell-group-raft".into(),
                    feature: "native".into(),
                    image: "materialized".into(),
                    namespace: "managed".into(),
                    minimum: "quorum".into(),
                    occupancy: 1,
                    path: (*path).into(),
                    provider: "none".into(),
                },
                faults: [
                    "follower-caught-up",
                    "leader-killed",
                    "quorum-refused",
                    "retained-restart",
                    "voter-replaced",
                ]
                .map(str::to_owned)
                .into(),
                binaries: plan.binaries.clone(),
                processes: plan.processes.clone(),
                artifact_prefix: format!("{prefix}/artifacts"),
            };
            context.cell = context.derived_cell();
            std::fs::create_dir_all(root.join(&context.artifact_prefix))?;
            std::fs::write(
                root.join(format!("{prefix}/context.json")),
                serde_json::to_vec(&context)?,
            )?;
            plan.cells.push(format!("{prefix}/context.json"));
            contexts.push(context);
        }
        let location = root.join(format!("executions/{execution}/plan.json"));
        std::fs::write(&location, serde_json::to_vec(&plan)?)?;
        Ok((location, contexts))
    };
    let ids: Vec<String> = plan.processes.iter().map(|p| p.id.clone()).collect();
    let ids: Vec<&str> = ids.iter().map(String::as_str).collect();
    // The leader scenario in the order a driver causes it.
    let schedule: [(&str, &[&str]); 5] = [
        ("leader-killed", &ids[..1]),
        ("quorum-refused", &ids[1..2]),
        ("follower-caught-up", &ids[1..2]),
        ("voter-replaced", &[ids[0], ids[3]]),
        ("retained-restart", &ids[3..]),
    ];
    let symbols = evidence::inventory_symbols("cell-storage")?;
    let first_symbol = symbols.first().context("cell-storage symbols")?;
    let fill = |execution: &mut evidence::Execution, skip: usize| -> Result<()> {
        for (kind, subjects) in schedule {
            execution.event(kind, subjects)?;
        }
        for cell in execution.cells_mut() {
            for history in ["range-a/initial", "range-b/initial"] {
                cell.group(history, &ids[..3], 1)?;
                let cut = |responder: &str, voters: &[&str], term, index, revision| {
                    evidence::MembershipCut {
                        history: history.into(),
                        responder: responder.into(),
                        voters: voters.iter().map(|voter| (*voter).to_owned()).collect(),
                        term,
                        index,
                        revision,
                    }
                };
                cell.replacement(&evidence::Replacement {
                    initial: cut(ids[1], &ids[..3], 1, 10, 1),
                    joined: cut(ids[3], &ids[1..], 2, 20, 2),
                    retained: cut(ids[3], &ids[1..], 3, 30, 2),
                })?;
            }
            // Restored bytes become report artifacts the check rehashes.
            cell.payload(&evidence::sha256(b"restored bytes"), b"restored bytes")?;
            let path = cell.configuration().path.clone();
            for (number, symbol) in symbols.iter().enumerate().skip(skip) {
                let kind = if number == 0 {
                    evidence::OutcomeKind::Committed
                } else {
                    evidence::OutcomeKind::Observed
                };
                let outcome = evidence::Outcome::new(kind, symbol.as_bytes(), b"state", None);
                let proof = if number == 0 { "quorum" } else { "none" };
                let identity = format!("{path}-op-{number}");
                cell.record(symbol, &identity, outcome.clone(), outcome, proof, 0)?;
            }
            if skip == 0 {
                let outcome = evidence::Outcome::interrupted(
                    std::num::NonZeroU64::new(2).unwrap(),
                    b"synthetic checkpoint state",
                );
                cell.record(
                    first_symbol,
                    &format!("{path}-interrupted"),
                    outcome.clone(),
                    outcome,
                    "quorum",
                    0,
                )?;
            }
        }
        Ok(())
    };

    // An incomplete ledger in one cell refuses the whole execution.
    let (location, _) = write_plan("incomplete-0", &plan, &["sdk", "native"])?;
    let mut partial = evidence::Execution::open(&location, root, case)?;
    fill(&mut partial, 1)?;
    ensure!(
        partial.seal().is_err(),
        "an incomplete ledger produced evidence"
    );
    // A context that disagrees with its plan refuses before any operation.
    let (location, _) = write_plan("foreign-0", &plan, &["sdk"])?;
    let mut foreign = plan.clone();
    foreign.processes.pop();
    foreign.cells = vec!["executions/foreign-0/cells/0/context.json".into()];
    std::fs::write(&location, serde_json::to_vec(&foreign)?)?;
    ensure!(
        evidence::Execution::open(&location, root, case).is_err(),
        "a context that differs from its plan opened"
    );
    let mut repeated = plan.clone();
    repeated.slots[1].process = repeated.slots[0].process.clone();
    let (location, _) = write_plan("repeated-0", &repeated, &["sdk"])?;
    ensure!(
        evidence::Execution::open(&location, root, case).is_err(),
        "one process occupied two physical slots"
    );

    let (location, contexts) = write_plan("leader-0", &plan, &["sdk", "native"])?;
    let mut execution = evidence::Execution::open(&location, root, case)?;
    fill(&mut execution, 0)?;
    let mut output = String::from("running 1 test\n");
    for marker in execution.seal()? {
        output.push_str(&marker.line()?);
        output.push('\n');
    }
    std::fs::write(root.join("executions/leader-0/output.log"), output)?;
    // Docker's own record of the same faults, as the runner streams it.
    let event = |kind: &str, action: &str, container: &str, attributes: serde_json::Value| {
        let mut attributes = attributes;
        let actor = if kind == "network" {
            attributes["container"] = json!(container);
            json!({"ID": "f".repeat(64), "Attributes": attributes})
        } else {
            json!({"ID": container, "Attributes": attributes})
        };
        json!({"Type": kind, "Action": action, "Actor": actor, "scope": "local"}).to_string()
    };
    let journal = [
        event(
            "container",
            "create",
            ids[0],
            json!({
                "io.cellule.primitive.role": "voter",
                "io.cellule.primitive.run": "leader-0",
            }),
        ),
        event("container", "kill", ids[0], json!({"signal": "9"})),
        event("container", "die", ids[0], json!({"exitCode": "137"})),
        event(
            "network",
            "disconnect",
            ids[1],
            json!({"name": "cprim-leader-0"}),
        ),
        event(
            "network",
            "connect",
            ids[1],
            json!({"name": "cprim-leader-0"}),
        ),
        event(
            "container",
            "start",
            ids[3],
            json!({"io.cellule.primitive.slot-role": "standby"}),
        ),
        event("container", "die", ids[3], json!({"exitCode": "0"})),
        event("container", "start", ids[3], json!({})),
    ];
    std::fs::write(
        root.join("executions/leader-0/journal.jsonl"),
        journal.join("\n") + "\n",
    )?;
    let root_path = root.to_str().context("temporary report root")?;
    for (index, context) in contexts.iter().enumerate() {
        let checked: serde_json::Value = serde_json::from_str(&acceptance::python(&[
            "tools/multi-raft/primitive_coverage.py",
            "check-run",
            "--root",
            root_path,
            "--context",
            &format!("{root_path}/executions/leader-0/cells/{index}/context.json"),
            "--output",
            &format!("{root_path}/executions/leader-0/output.log"),
            "--journal",
            &format!("{root_path}/executions/leader-0/journal.jsonl"),
        ])?)?;
        ensure!(
            checked["cell"] == context.cell.as_str()
                && checked["platform"] == "docker"
                && checked["records"].as_u64() == Some(symbols.len() as u64 + 1)
                && checked["events"] == 5,
            "unexpected run check result: {checked}"
        );
    }
    Ok(())
}

/// CG-17 case 26 runs the SQL or KV driver selected by the deployment plan.
/// Without a plan it checks every delivered driver's inventory coverage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primitives_sql_sessions_kv_ttl_and_revision_conditions() -> Result<()> {
    let case = "primitives_sql_sessions_kv_ttl_and_revision_conditions";
    let execution = match evidence::Execution::from_env(case)? {
        Some(execution) if primitive_guest_sql::targets(&execution) => {
            return primitive_guest_sql::run_acceptance(execution).await;
        }
        execution => execution,
    };
    primitive_driver::run_execution(
        case,
        vec![
            Box::new(primitive_sql::SqlBinding::default()),
            Box::new(primitive_kv::KvBinding::default()),
            Box::new(primitive_kv_operator::KvOperator::default()),
            Box::new(primitive_kv_identity::KvIdentity::default()),
        ],
        execution,
    )
    .await
}

/// Native storage and scoped KV/SQL retry, or storage retry through packaged guest voters.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primitives_storage_sql_kv_atomicity() -> Result<()> {
    let case = primitive_guest_storage::CASE;
    let execution = match evidence::Execution::from_env(case)? {
        Some(execution)
            if execution.cells().iter().any(|cell| {
                matches!(
                    cell.context().entry.as_str(),
                    "cell-kv-sql" | "cell-storage"
                )
            }) =>
        {
            Some(execution)
        }
        Some(execution) => return primitive_guest_storage::run(Some(execution)).await,
        None => {
            primitive_guest_storage::run(None).await?;
            None
        }
    };
    primitive_driver::run_execution(
        case,
        vec![
            Box::new(primitive_event_log::Activity::kv_sql()),
            Box::new(primitive_event_log::Activity::storage()),
        ],
        execution,
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primitive_guest_sql_binding_probe() -> Result<()> {
    primitive_guest_sql::run().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primitive_guest_sql_child_reply_probe() -> Result<()> {
    primitive_guest_sql::run_child_reply().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primitive_guest_named_retry_probe() -> Result<()> {
    primitive_guest_named::run().await
}

/// Run the native case 12 workloads without claiming symbols or cuts that
/// this probe has yet to exercise.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primitive_case12_retry_probe() -> Result<()> {
    primitive_case12::run_retry_probe().await
}

/// Named guest fetch retries through the inventory's HTTP and RPC case.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn primitives_http_rpc_and_cross_cell_effects() -> Result<()> {
    let case = "primitives_http_rpc_and_cross_cell_effects";
    if let Some(execution) = evidence::Execution::from_env(case)? {
        primitive_guest_named::run_acceptance(execution).await?;
    }
    Ok(())
}

/// CG-17 case 4's Queue retry through all three native producer paths, or a
/// packaged guest's when the deployment plan selects one. Without a plan it
/// checks both drivers' inventory coverage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primitives_queue_leases_ack_retry_and_dead_letter() -> Result<()> {
    let case = "primitives_queue_leases_ack_retry_and_dead_letter";
    let execution = match evidence::Execution::from_env(case)? {
        Some(execution) if primitive_guest_queue::targets(&execution) => {
            return primitive_guest_queue::run(execution).await;
        }
        None => {
            primitive_guest_queue::check()?;
            None
        }
        execution => execution,
    };
    primitive_driver::run_execution(
        case,
        vec![
            Box::new(primitive_queue::Queue::default()),
            Box::new(primitive_cell_queue::Jobs::default()),
        ],
        execution,
    )
    .await
}

/// CG-17 case 5's event log, outbox, inbox and EventStream retry through all three
/// public paths, and the EventStream catalog through the operator path.
/// Without a plan it checks every driver's inventory coverage.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primitives_event_stream_outbox_inbox_replay() -> Result<()> {
    primitive_driver::run_case(
        "primitives_event_stream_outbox_inbox_replay",
        vec![
            Box::new(primitive_event_log::Activity::default()),
            Box::new(primitive_outbox::Outbox::default()),
            Box::new(primitive_stream::Stream::default()),
            Box::new(primitive_catalog::Catalog::default()),
        ],
    )
    .await
}

/// Deployment bounds for the root CellQueue. Other entries still require their own driver.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primitives_capability_inventory_and_deployment_bounds() -> Result<()> {
    primitive_driver::run_case(
        "primitives_capability_inventory_and_deployment_bounds",
        vec![Box::new(primitive_cell_queue::Jobs::bounds())],
    )
    .await
}

/// CG-17 case 30 exercises public KV and Queue timers in the runner.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primitives_clock_discontinuities_and_timer_generations() -> Result<()> {
    primitive_driver::run_case(
        "primitives_clock_discontinuities_and_timer_generations",
        vec![
            Box::new(primitive_kv::KvBinding::default()),
            Box::new(primitive_queue::Queue::default()),
            Box::new(primitive_cell_queue::Jobs::default()),
        ],
    )
    .await
}

/// CG-17 case 14 delivers the managed SQL, KV and Queue leader slice and guest
/// cell storage on packaged Node, V8 and CPython voters.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primitives_leader_loss_quorum_refusal_and_restart() -> Result<()> {
    let case = "primitives_leader_loss_quorum_refusal_and_restart";
    let execution = match evidence::Execution::from_env(case)? {
        Some(execution) if primitive_guest_storage::leader::targets(&execution) => {
            return primitive_guest_storage::leader::run(execution).await;
        }
        None => {
            primitive_guest_storage::leader::check()?;
            None
        }
        execution => execution,
    };
    primitive_driver::run_execution(
        case,
        vec![
            Box::new(primitive_sql::SqlBinding::default()),
            Box::new(primitive_kv::KvBinding::default()),
            Box::new(primitive_kv_operator::KvOperator::default()),
            Box::new(primitive_kv_identity::KvIdentity::default()),
            Box::new(primitive_queue::Queue::default()),
            Box::new(primitive_cell_queue::Jobs::default()),
        ],
        execution,
    )
    .await
}

#[path = "support/cell_group_campaign.rs"]
mod campaign;

#[test]
#[ignore = "requires every coverage cell at the same source"]
fn primitives_complete_coverage_evidence() -> Result<()> {
    campaign::verify("primitives_complete_coverage_evidence")
}

/// Each lifecycle case takes an exact plan. Without one only the inventory
/// contract is checked, just as for the existing retry and clock drivers.
macro_rules! cell_queue_cases {
    ($($case:ident,)+) => {
        $(
            #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
            async fn $case() -> Result<()> {
                primitive_driver::run_case(
                    stringify!($case),
                    vec![Box::new(primitive_cell_queue::Jobs::default())],
                ).await
            }
        )+
    };
}

cell_queue_cases! {
    primitives_split_merge_placement_and_wakeup,
    primitives_zero_quorum_fresh_incarnation,
    primitives_archive_outage_reclaim_and_recovery,
    primitives_due_work_recovery_without_requests,
    primitives_schema_definition_and_deployment_changes,
    primitives_async_callbacks_commit_and_retry,
    primitives_async_nested_transactions_and_output_gates,
    primitives_cancellation_capacity_and_joined_shutdown,
}

#[tokio::test]
async fn primitives_fleet_bucket_regression_and_no_fallback() -> Result<()> {
    primitive_cell_queue::ordinary("primitives_fleet_bucket_regression_and_no_fallback").await
}

#[tokio::test]
async fn primitives_feature_modes_and_cutover() -> Result<()> {
    primitive_cell_queue::ordinary("primitives_feature_modes_and_cutover").await
}

/// Formal CG-17 cases with no delivered driver for any of their cells. Each
/// is ignored with its blocker, so test output never shows it passing, and it
/// fails when run.
macro_rules! blocked_cases {
    ($($case:ident => $blocker:literal,)+) => {
        const BLOCKED_CASES: &[&str] = &[$(stringify!($case)),+];
        $(
            #[test]
            #[ignore = $blocker]
            fn $case() -> Result<()> {
                anyhow::bail!("{} is {}", stringify!($case), $blocker)
            }
        )+
    };
}

blocked_cases! {
    primitives_workflow_steps_waits_retries_and_cancel =>
        "blocked: no Workflow driver",
    primitives_alarms_cron_occurrence_identity =>
        "blocked: no alarm or cron driver",
    primitives_blob_filesystem_recovery_closure =>
        "blocked: no payload closure driver",
    primitives_websocket_reconnect_and_stale_owner =>
        "blocked: no WebSocket driver",
    primitives_container_restart_and_fencing =>
        "blocked: no container provider driver",
    primitives_stateless_bindings_and_ephemeral_resources =>
        "blocked: no stateless binding acceptance driver; the retry probe is diagnostic",
    primitives_public_sdk_native_axum_cli_admin =>
        "blocked: no public ingress driver for the CLI and admin paths",
    primitives_activation_storage_backend_bridge =>
        "blocked: no SQL effect bridge driver",
    primitives_external_execution_fence_and_reconciliation =>
        "blocked: no external fence driver",
    primitives_payload_reference_publication_and_gc =>
        "blocked: no Blob payload driver",
    primitives_filesystem_descriptors_transactions_and_gc =>
        "blocked: no filesystem driver",
    primitives_receipt_retention_pruning_and_recreation =>
        "blocked: no receipt horizon driver",
}

/// Every formal CG-17 case in tasks.json is a named entry point of this
/// binary, and only blocked drivers and the external report check are ignored.
#[test]
#[allow(clippy::disallowed_methods)] // The Docker image omits the task list; read the checkout's.
fn primitive_formal_cases_are_named_entry_points() -> Result<()> {
    use std::collections::BTreeSet;
    let tasks: serde_json::Value = serde_json::from_slice(&std::fs::read(
        acceptance::repository().join("tools/multi-raft/release/tasks.json"),
    )?)?;
    let task = tasks["tasks"]
        .as_array()
        .and_then(|tasks| tasks.iter().find(|task| task["id"] == "CG-17"))
        .context("the CG-17 task")?;
    let cases = task["test_cases"]
        .as_array()
        .context("the CG-17 cases")?
        .iter()
        .map(|case| case["name"].as_str().context("a CG-17 case name"))
        .collect::<Result<BTreeSet<_>>>()?;
    let listed = |ignored: bool| -> Result<BTreeSet<String>> {
        let mut command = std::process::Command::new(std::env::current_exe()?);
        command.arg("--list");
        if ignored {
            command.arg("--ignored");
        }
        let output = command.output()?;
        ensure!(
            output.status.success(),
            "the test listing failed: {output:?}"
        );
        Ok(String::from_utf8(output.stdout)?
            .lines()
            .filter_map(|line| line.strip_suffix(": test"))
            .map(str::to_owned)
            .collect())
    };
    let (named, ignored) = (listed(false)?, listed(true)?);
    let missing: Vec<_> = cases
        .iter()
        .filter(|case| !named.contains(**case))
        .collect();
    ensure!(
        !cases.is_empty() && missing.is_empty(),
        "CG-17 cases without an entry point: {missing:?}"
    );
    let skipped: BTreeSet<_> = cases
        .iter()
        .copied()
        .filter(|case| ignored.contains(*case))
        .collect();
    let blocked: BTreeSet<_> = BLOCKED_CASES
        .iter()
        .copied()
        .chain(["primitives_complete_coverage_evidence"])
        .collect();
    ensure!(
        skipped == blocked && blocked.is_subset(&cases),
        "ignored CG-17 cases {skipped:?} differ from the blocked cases {blocked:?}"
    );
    Ok(())
}

/// Check the KV binding and provider on the selected deployment without emitting evidence.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primitive_kv_public_binding_probe() -> Result<()> {
    primitive_kv::probe("primitive_kv_public_binding_probe").await
}

/// Check the node's lease-loss refusal separately from positive TTL recovery.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primitive_kv_lease_expiry_probe() -> Result<()> {
    primitive_kv::probe_lease_expiry("primitive_kv_lease_expiry_probe").await
}

/// Development-only capacity probe using the runner's separate voters.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primitive_binding_capacity_leader_probe() -> Result<()> {
    primitive_binding_capacity::run(primitive_binding_capacity::OwnerLoss::SameGroup).await
}

/// Kill the source leader while the full target runs under a separate leader.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primitive_binding_capacity_forwarded_source_probe() -> Result<()> {
    primitive_binding_capacity::run(primitive_binding_capacity::OwnerLoss::Source).await
}

/// Kill the full target's leader while the original source leader survives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primitive_binding_capacity_forwarded_target_probe() -> Result<()> {
    primitive_binding_capacity::run(primitive_binding_capacity::OwnerLoss::Target).await
}

/// Develop the leader slice through minority refusal and follower catch-up.
/// This probe emits no acceptance evidence. Voter replacement has its own gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primitive_sql_leader_minority_probe() -> Result<()> {
    primitive_driver::probe_leader("primitive_sql_leader_minority_probe", false).await
}

/// Qualify the standby and reconcile managed replacement on both groups.
/// This diagnostic separates replacement from the full leader acceptance gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primitive_sql_managed_replacement_probe() -> Result<()> {
    primitive_driver::probe_leader("primitive_sql_managed_replacement_probe", true).await
}

/// A driver that omits one public symbol of its entry fails the coverage
/// check that every case runs without a plan.
#[test]
fn primitive_drivers_must_cover_every_symbol_of_their_entries() -> Result<()> {
    struct Partial(primitive_sql::SqlBinding, usize);

    impl primitive_driver::FamilyDriver for Partial {
        fn entries(&self) -> &'static [&'static str] {
            self.0.entries()
        }

        fn coverage(&self) -> Vec<(&'static str, Vec<primitive_driver::Path>)> {
            let mut coverage = self.0.coverage();
            if self.1 == 0 {
                coverage.pop();
            } else {
                coverage[0].1.pop();
            }
            coverage
        }

        fn prepare<'a>(
            &'a mut self,
            deployment: &'a primitive_driver::Deployment,
        ) -> futures_util::future::BoxFuture<'a, Result<()>> {
            self.0.prepare(deployment)
        }

        fn phase<'a>(
            &'a mut self,
            phase: primitive_driver::Phase,
            deployment: &'a primitive_driver::Deployment,
            faults: &'a mut primitive_driver::Faults,
        ) -> futures_util::future::BoxFuture<'a, Result<()>> {
            self.0.phase(phase, deployment, faults)
        }

        fn records(
            &mut self,
            path: primitive_driver::Path,
        ) -> Result<Vec<primitive_driver::Record>> {
            self.0.records(path)
        }
    }
    primitive_driver::check_coverage(&primitive_sql::SqlBinding::default())?;
    for omission in [0, 1] {
        ensure!(
            primitive_driver::check_coverage(&Partial(Default::default(), omission)).is_err(),
            "a driver missing a symbol or a path passed its coverage check"
        );
    }
    Ok(())
}

/// The SQL driver's model predicts each scripted result and state before the
/// call, and counts duplicate effects from independent state.
#[test]
fn sql_binding_model_predicts_results_states_and_duplicates() -> Result<()> {
    use evidence::OutcomeKind;
    let mut model = primitive_sql::Model::default();
    let script = [
        ("migrate", json!(null), OutcomeKind::Committed),
        (
            "write",
            json!({"id": 1, "v": "one"}),
            OutcomeKind::Committed,
        ),
        ("run", json!({"id": 1}), OutcomeKind::Committed),
        ("exec", json!(null), OutcomeKind::Committed),
        ("batch_refused", json!(null), OutcomeKind::Refused),
        ("session", json!(null), OutcomeKind::Committed),
        ("reads", json!(null), OutcomeKind::Observed),
        ("dump", json!(null), OutcomeKind::Refused),
    ];
    for (operation, input, kind) in &script {
        let expected = model.expect(operation, input, &format!("key-{operation}"))?;
        ensure!(
            expected.kind == *kind,
            "{operation} predicted {:?}",
            expected.kind
        );
        ensure!(
            (expected.kind == OutcomeKind::Refused) == expected.error.is_some(),
            "{operation} refusal code"
        );
    }
    let state = model.state();
    ensure!(
        state["items"] == json!([[1, "one", 1, ""], [10, "ten", 1, ""], [11, "eleven", 0, ""]])
            && state["ops"] == json!([["key-write", "{\"id\":1,\"v\":\"one\"}"]])
            && state["migrations"] == json!(["init"]),
        "unexpected model state {state}"
    );
    let reads = model.expect("reads", &json!(null), "key-reads-2")?;
    ensure!(
        reads.result["first"] == "one" && reads.result["raw"][0] == json!(["id", "v", "n"]),
        "unexpected read prediction {}",
        reads.result
    );
    let resumed = model.expect(
        "session_resume",
        &json!({"bookmark": "cellule:primary"}),
        "key-resume",
    )?;
    ensure!(
        resumed.kind == OutcomeKind::Observed
            && resumed.result["before"] == "cellule:primary"
            && resumed.result["bookmark"] == "cellule:primary"
            && resumed.result["rows"] == reads.result["all"]["results"],
        "unexpected resumed session prediction {}",
        resumed.result
    );
    ensure!(
        model
            .expect(
                "session_resume",
                &json!({"bookmark": "foreign"}),
                "key-foreign"
            )
            .is_err(),
        "the driver must only resume the observed primary bookmark"
    );
    let isolation = model.expect("database_isolation", &json!(null), "key-isolation")?;
    ensure!(
        isolation.kind == OutcomeKind::Observed
            && isolation.result == json!({"matching_tables": 0})
            && model.state() == state,
        "database isolation must leave the primary state unchanged"
    );
    // The same key twice, or an increment applied twice, is a duplicate commit.
    let mut doubled = state.clone();
    doubled["ops"] = json!([["key-write", "a"], ["key-write", "a"]]);
    doubled["items"][0][2] = json!(2);
    ensure!(model.duplicates("write", &json!({"id": 1}), "key-write", &doubled) == 1);
    ensure!(model.duplicates("run", &json!({"id": 1}), "key-run", &doubled) == 1);
    ensure!(model.duplicates("write", &json!({"id": 1}), "key-write", &state) == 0);
    ensure!(
        primitive_sql::canonical(&json!({"b": 1, "a": [{"d": 2, "c": 3}]}))
            == br#"{"a":[{"c":3,"d":2}],"b":1}"#.to_vec()
    );
    Ok(())
}

/// The relay forwards the whole request, then loses exactly one successful
/// reply when armed. A failed reply passes through while it stays armed, and
/// later exchanges pass through unchanged.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[allow(clippy::disallowed_methods)] // A loopback upstream in the test process.
async fn primitive_relay_loses_one_reply_after_the_request_completes() -> Result<()> {
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
    let server = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let upstream = server.local_addr()?;
    let received = Arc::new(AtomicUsize::new(0));
    let counted = received.clone();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = server.accept().await {
            let counted = counted.clone();
            tokio::spawn(async move {
                let mut request = [0; 5];
                if stream.read_exact(&mut request).await.is_ok() {
                    let reply: &[u8] = match &request {
                        b"hello" => b"HTTP/1.1 200 OK\r\n\r\n",
                        _ => b"HTTP/1.1 503 Service Unavailable\r\n\r\n",
                    };
                    counted.fetch_add(1, Ordering::SeqCst);
                    let _ = stream.write_all(reply).await;
                }
            });
        }
    });
    let relay = primitive_relay::Relay::start(upstream).await?;
    let exchange = |request: &'static [u8]| {
        let address = relay.address();
        async move {
            let mut stream = tokio::net::TcpStream::connect(address).await?;
            stream.write_all(request).await?;
            let mut reply = Vec::new();
            stream.read_to_end(&mut reply).await?;
            Ok::<_, anyhow::Error>(reply)
        }
    };
    relay.arm();
    ensure!(
        exchange(b"fails").await?.starts_with(b"HTTP/1.1 503"),
        "an armed relay lost a failed reply"
    );
    ensure!(relay.dropped() == 0, "a failed reply disarmed the relay");
    ensure!(
        exchange(b"hello").await?.is_empty(),
        "an armed relay forwarded the reply"
    );
    ensure!(
        received.load(Ordering::SeqCst) == 2,
        "the request did not complete"
    );
    relay.settled(1)?;
    ensure!(
        exchange(b"hello").await?.starts_with(b"HTTP/1.1 200"),
        "a disarmed relay changed the reply"
    );
    relay.settled(1)?;
    ensure!(received.load(Ordering::SeqCst) == 3);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queued_sdk_replies_refuse_a_later_invocation() -> Result<()> {
    dispatch_reply::qualify().await
}

#[path = "support/raft_catalog_fault.rs"]
pub mod catalog_fault;
// The host fixture controls wall clocks, test processes and on-disk faults.
#[path = "support/cell_group_activations.rs"]
mod activations;
#[path = "support/cell_group_alarms.rs"]
mod alarms;
#[path = "support/cell_group_binding_enrollment.rs"]
mod binding_enrollment;
#[path = "support/cell_group_binding_profile.rs"]
mod binding_profile;
#[path = "support/cell_group_binding_reads.rs"]
mod binding_reads;
#[path = "support/cell_group_binding_recovery.rs"]
mod binding_recovery;
#[path = "support/cell_group_cell_queue.rs"]
mod cell_group_cell_queue;
#[path = "support/cell_group_live_binding_recovery.rs"]
mod live_binding_recovery;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_materialized_binding_recovers_without_host_restart() -> Result<()> {
    live_binding_recovery::qualify(false, false, live_binding_recovery::Cut::Checkpoint).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retained_restart_settles_binding_at_receipt_and_client_capacity() -> Result<()> {
    binding_recovery::qualify_at_capacity().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_quorum_settles_binding_at_receipt_and_client_capacity() -> Result<()> {
    binding_recovery::qualify_at_capacity_on_rustfs(Durability::Quorum).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_s3_settles_binding_at_receipt_and_client_capacity() -> Result<()> {
    binding_recovery::qualify_at_capacity_on_rustfs(Durability::S3).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_quorum_settles_binding_at_full_image() -> Result<()> {
    binding_recovery::qualify_at_full_image_on_rustfs(Durability::Quorum).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_s3_settles_binding_at_full_image() -> Result<()> {
    binding_recovery::qualify_at_full_image_on_rustfs(Durability::S3).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_quorum_settles_full_image_binding_after_leader_stop() -> Result<()> {
    binding_recovery::qualify_full_image_after_leader_stop(Durability::Quorum).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_s3_settles_full_image_binding_after_leader_stop() -> Result<()> {
    binding_recovery::qualify_full_image_after_leader_stop(Durability::S3).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_s3_target_settles_full_image_binding_after_leader_stop() -> Result<()> {
    binding_recovery::qualify_s3_target_full_image_after_leader_stop(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_extent_s3_target_settles_full_image_binding_after_leader_stop() -> Result<()> {
    binding_recovery::qualify_s3_target_full_image_after_leader_stop(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_extent_binding_recovers_without_host_restart() -> Result<()> {
    live_binding_recovery::qualify(true, false, live_binding_recovery::Cut::Checkpoint).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_materialized_refused_binding_seals_unused_sequence() -> Result<()> {
    live_binding_recovery::qualify(false, false, live_binding_recovery::Cut::Unused).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn live_extent_refused_binding_seals_unused_sequence() -> Result<()> {
    live_binding_recovery::qualify(true, false, live_binding_recovery::Cut::Unused).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_live_materialized_binding_recovery_and_unused_sequence() -> Result<()> {
    live_binding_recovery::qualify_rustfs(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_live_extent_binding_recovery_and_unused_sequence() -> Result<()> {
    live_binding_recovery::qualify_rustfs(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic only; requires its own isolated real RustFS campaign"]
async fn rustfs_trace_extent_binding_recovery() -> Result<()> {
    live_binding_recovery::trace_rustfs(true).await
}
#[path = "support/cell_group_binding_writer.rs"]
mod binding_writer;
#[path = "support/cell_group_bindings.rs"]
mod bindings;
#[path = "support/blob_contract.rs"]
mod blob_contract;
#[path = "support/cell_group_blob.rs"]
mod blobs;
#[path = "support/cell_group_checkpoint_polls.rs"]
mod checkpoint_polls;
#[path = "support/cell_group_checkpoint_proof.rs"]
mod checkpoint_proof;
#[path = "support/cell_group_checkpoint_submit.rs"]
mod checkpoint_submit;
#[path = "support/cell_group_configuration.rs"]
mod configuration;
#[path = "support/cell_group_cron.rs"]
mod cron;
#[path = "support/sql_cursor_limits.rs"]
mod cursor_limits;
#[path = "support/sql_cursor_rollback.rs"]
mod cursor_rollback;
#[path = "support/cell_group_dispatch.rs"]
mod dispatch;
#[path = "support/cell_group_erase.rs"]
mod erase;
#[path = "support/cell_group_event_stream.rs"]
mod event_streams;
#[path = "support/cell_group_events.rs"]
mod events;
#[path = "support/cell_group_private_cleanup.rs"]
mod private_cleanup;
#[path = "support/cell_group_private_workspace.rs"]
mod private_workspace;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn uncontended_binding_preserves_its_proven_source_writer() -> Result<()> {
    binding_writer::qualify(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_uncontended_binding_preserves_its_proven_source_writer() -> Result<()> {
    binding_writer::qualify(true).await
}
#[path = "support/cell_group_fetch_ingress.rs"]
mod fetch_ingress;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_stateless_cell_fetch_uses_shared_group_ingress() -> Result<()> {
    fetch_ingress::qualify(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn axum_stateless_cell_fetch_uses_shared_group_ingress() -> Result<()> {
    fetch_ingress::qualify(false, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_native_stateless_cell_fetch_uses_shared_group_ingress() -> Result<()> {
    fetch_ingress::qualify(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_axum_stateless_cell_fetch_uses_shared_group_ingress() -> Result<()> {
    fetch_ingress::qualify(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_stateless_enrollment_timeout_retains_creation_identity() -> Result<()> {
    fetch_ingress::qualify_enrollment(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn axum_stateless_enrollment_timeout_retains_creation_identity() -> Result<()> {
    fetch_ingress::qualify_enrollment(false, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_native_stateless_enrollment_timeout_retains_creation_identity() -> Result<()> {
    fetch_ingress::qualify_enrollment(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_axum_stateless_enrollment_timeout_retains_creation_identity() -> Result<()> {
    fetch_ingress::qualify_enrollment(true, true).await
}

#[path = "support/cell_group_websocket.rs"]
mod websocket_sessions;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_group_websocket_sessions_survive_leader_moves() -> Result<()> {
    websocket_sessions::qualify(websocket_sessions::Ingress::Native, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_group_sse_outlives_its_fetch_and_survives_a_leader_move() -> Result<()> {
    websocket_sessions::qualify_sse(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_shared_group_sse_outlives_its_fetch_and_survives_a_leader_move() -> Result<()> {
    websocket_sessions::qualify_sse(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn axum_shared_group_websocket_sessions_survive_leader_moves() -> Result<()> {
    websocket_sessions::qualify(websocket_sessions::Ingress::Axum, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_shared_group_websocket_sessions_survive_leader_moves() -> Result<()> {
    websocket_sessions::qualify(websocket_sessions::Ingress::Native, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic only: shared WebSocket session and delivery tracing"]
async fn trace_shared_group_websocket_sessions() -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("cellule::websocket::shared=debug,warn")
        .with_ansi(false)
        .with_test_writer()
        .try_init();
    websocket_sessions::qualify(websocket_sessions::Ingress::Native, false).await
}

#[path = "support/cell_group_fetch.rs"]
mod fetch_bindings;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_cell_fetch_retains_http_response_and_child_identity() -> Result<()> {
    fetch_bindings::qualify(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_ordinary_cell_fetch_retains_http_response_and_child_identity() -> Result<()> {
    fetch_bindings::qualify(true).await
}

#[path = "support/cell_group_filesystem.rs"]
mod filesystem;
#[path = "support/cell_group_filesystem_conformance.rs"]
mod filesystem_conformance;
#[path = "support/cell_group_initial_read.rs"]
mod initial_reads;
#[path = "support/cell_group_interleaving.rs"]
mod interleaving;
#[path = "support/cell_group_kv.rs"]
mod kv_bindings;
#[path = "support/kv_contract.rs"]
mod kv_contract;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_revision_conditions_cannot_cross_cell_histories() -> Result<()> {
    kv_bindings::revision_scope(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_ttl_uses_receiving_voter_across_clock_changes() -> Result<()> {
    kv_bindings::ttl_clock_scope().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_kv_ttl_expires_at_the_owned_clock_boundary() -> Result<()> {
    kv_bindings::ttl_boundary().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_kv_revision_conditions_cannot_cross_cell_histories() -> Result<()> {
    kv_bindings::revision_scope(true).await
}
#[path = "support/cell_group_fenced_maintenance.rs"]
mod fenced_maintenance;
#[path = "support/cell_group_managed_fixture.rs"]
#[allow(clippy::disallowed_methods)]
pub mod managed_fixture;
#[path = "support/cell_group_name_fallback.rs"]
mod name_fallback;
#[path = "support/cell_group_named_service.rs"]
mod named_service;
#[path = "support/cell_group_names.rs"]
mod names;
#[path = "support/cell_group_primitives_perf.rs"]
mod primitives_perf;
#[path = "support/cell_group_provider_bindings.rs"]
mod provider_bindings;
#[path = "support/cell_group_provider_supervision.rs"]
mod provider_supervision;
#[path = "support/cell_group_queue.rs"]
mod queues;
#[path = "support/cell_group_resume_progress.rs"]
mod resume_progress;
#[path = "support/cell_group_rpc_progress.rs"]
mod rpc_progress;

#[path = "support/cell_group_checkpoint_admission.rs"]
mod checkpoint_admission;

#[path = "support/cell_group_capture_ceiling.rs"]
mod capture_ceiling;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wal_capture_ceiling_preserves_the_original_checkpoint() -> Result<()> {
    capture_ceiling::qualify(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn extent_wal_capture_ceiling_preserves_the_original_checkpoint() -> Result<()> {
    capture_ceiling::qualify(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dependent_wal_capture_ceiling_preserves_the_original_child() -> Result<()> {
    capture_ceiling::qualify_binding().await
}

#[path = "support/cell_group_s3_foreground.rs"]
mod s3_foreground;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn quorum_callbacks_coalesce_background_archives_until_completion() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(s3_foreground::qualify_quorum(rooted)).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_invocations_coalesce_intermediate_background_archives() -> Result<()> {
    for rooted in [false, true] {
        for expire in [false, true] {
            Box::pin(s3_foreground::qualify(rooted, false, expire)).await?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_s3_invocations_coalesce_intermediate_background_archives() -> Result<()> {
    for rooted in [false, true] {
        for expire in [false, true] {
            Box::pin(s3_foreground::qualify(rooted, true, expire)).await?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn admitted_s3_checkpoint_waits_for_held_output_capacity() -> Result<()> {
    for rooted in [false, true] {
        for end in [
            checkpoint_admission::End::Release,
            checkpoint_admission::End::Deadline,
            checkpoint_admission::End::Cancel,
            checkpoint_admission::End::Close,
        ] {
            Box::pin(checkpoint_admission::qualify(rooted, false, end))
                .await
                .with_context(|| format!("checkpoint admission extents={rooted} end={end:?}"))?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_extent_checkpoint_cancellation_releases_admission() -> Result<()> {
    Box::pin(checkpoint_admission::qualify(
        true,
        true,
        checkpoint_admission::End::Cancel,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_admitted_s3_checkpoint_waits_for_held_output_capacity() -> Result<()> {
    for rooted in [false, true] {
        for end in [
            checkpoint_admission::End::Release,
            checkpoint_admission::End::Deadline,
            checkpoint_admission::End::Cancel,
            checkpoint_admission::End::Close,
        ] {
            Box::pin(checkpoint_admission::qualify(rooted, true, end))
                .await
                .with_context(|| {
                    format!("RustFS checkpoint admission extents={rooted} end={end:?}")
                })?;
        }
    }
    Ok(())
}

#[path = "support/cell_group_public_receipt.rs"]
mod public_receipt;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_final_materialized_receipt_uses_frozen_writer() -> Result<()> {
    public_receipt::qualify(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn public_final_extent_receipt_uses_frozen_writer() -> Result<()> {
    public_receipt::qualify(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_public_final_materialized_receipt_uses_frozen_writer() -> Result<()> {
    public_receipt::qualify(false, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_public_final_extent_receipt_uses_frozen_writer() -> Result<()> {
    public_receipt::qualify(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn private_image_preparation_releases_the_single_sql_worker() -> Result<()> {
    for rooted in [false, true] {
        for checkpoint in [false, true] {
            rpc_progress::private_preparation(
                rooted,
                Arc::new(catalog_fault::Store::default()),
                checkpoint,
            )
            .await?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn failed_private_image_tasks_join_and_fence_rpc_owners() -> Result<()> {
    for rooted in [false, true] {
        for checkpoint in [false, true] {
            rpc_progress::failed_preparation(rooted, checkpoint).await?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_private_image_preparation_releases_the_single_sql_worker() -> Result<()> {
    for rooted in [false, true] {
        for checkpoint in [false, true] {
            let backend = rustfs::store(
                if checkpoint {
                    "private-checkpoint-progress"
                } else {
                    "private-final-progress"
                },
                rooted,
            )?;
            rpc_progress::private_preparation(
                rooted,
                Arc::new(catalog_fault::Store::around(backend)),
                checkpoint,
            )
            .await?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn registered_image_preparation_releases_the_single_sql_worker() -> Result<()> {
    for rooted in [false, true] {
        rpc_progress::registered_preparation(rooted, Arc::new(catalog_fault::Store::default()))
            .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_registered_image_preparation_releases_the_single_sql_worker() -> Result<()> {
    for rooted in [false, true] {
        rpc_progress::registered_preparation(
            rooted,
            Arc::new(catalog_fault::Store::around(rustfs::store(
                "registered-image-progress",
                rooted,
            )?)),
        )
        .await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancelled_private_preparation_keeps_physical_custody_until_close_joins() -> Result<()> {
    for rooted in [false, true] {
        for checkpoint in [false, true] {
            rpc_progress::cancelled_preparation(
                rooted,
                Arc::new(catalog_fault::Store::default()),
                checkpoint,
            )
            .await?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_cancelled_private_preparation_keeps_physical_custody_until_close_joins(
) -> Result<()> {
    for rooted in [false, true] {
        for checkpoint in [false, true] {
            let backend = rustfs::store(
                if checkpoint {
                    "cancelled-checkpoint-progress"
                } else {
                    "cancelled-final-progress"
                },
                rooted,
            )?;
            rpc_progress::cancelled_preparation(
                rooted,
                Arc::new(catalog_fault::Store::around(backend)),
                checkpoint,
            )
            .await?;
        }
    }
    Ok(())
}
#[path = "support/cell_group_rustfs.rs"]
pub mod rustfs;
#[path = "support/cell_group_sql_bindings.rs"]
mod sql_bindings;
#[path = "support/cell_group_sql_cursors.rs"]
mod sql_cursors;
#[path = "support/sql_exec_batches.rs"]
mod sql_exec_batches;
#[path = "support/raft_storage_fault.rs"]
pub mod storage_fault;
#[path = "support/workflow_contract.rs"]
mod workflow_contract;
#[path = "support/cell_group_workflow.rs"]
mod workflows;

#[test]
fn event_stream_registration_requires_resolved_host_owned_declarations() -> Result<()> {
    event_streams::registration()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn retained_event_activation_uses_locators_but_requires_current_quorum() -> Result<()> {
    Box::pin(event_streams::qualify_retained_metadata(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_retained_event_activation_uses_locators_but_requires_current_quorum() -> Result<()>
{
    Box::pin(event_streams::qualify_retained_metadata(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clean_initial_queries_reuse_quorum_source_proof() -> Result<()> {
    Box::pin(initial_reads::qualify(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_clean_initial_queries_reuse_quorum_source_proof() -> Result<()> {
    Box::pin(initial_reads::qualify(true)).await
}

#[path = "support/cell_group_s3_read_source.rs"]
mod s3_read_source;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn s3_read_sources_reuse_only_verified_unchanged_checkpoints() -> Result<()> {
    Box::pin(s3_read_source::qualify(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_s3_read_sources_reuse_only_verified_unchanged_checkpoints() -> Result<()> {
    Box::pin(s3_read_source::qualify(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic only; enables archive and source-read phase tracing"]
async fn trace_s3_read_source_settlement() -> Result<()> {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("cellule::raft::group_archive=debug,cellule::raft::checkpoint=debug,cellule::raft::resource_read=debug")
        .with_test_writer()
        .try_init();
    Box::pin(s3_read_source::qualify(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "directed ownership diagnostic; does not qualify the full read-source case"]
async fn s3_read_source_eviction_releases_the_one_slot_bank() -> Result<()> {
    Box::pin(s3_read_source::qualify_eviction(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "directed ownership diagnostic; requires isolated local RustFS"]
async fn rustfs_s3_read_source_eviction_releases_the_one_slot_bank() -> Result<()> {
    Box::pin(s3_read_source::qualify_eviction(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_cron_recovers_occurrences_without_requests() -> Result<()> {
    Box::pin(cron::qualify(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_event_streams_activate_deliver_and_recover_through_shared_quorum() -> Result<()> {
    Box::pin(events::qualify(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn outbox_claim_and_intent_share_the_first_source_proof() -> Result<()> {
    Box::pin(events::work_proof::qualify(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_outbox_claim_and_intent_share_the_first_source_proof() -> Result<()> {
    Box::pin(events::work_proof::qualify(true)).await
}

#[test]
fn outbox_image_observer_ignores_unrelated_directory_sync() -> Result<()> {
    events::work_proof::qualify_observer()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic: complete EventStream case with target publication phases"]
async fn trace_event_stream_target_publication() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("cellule::raft::sql_ingress=debug,cellule::raft::enrollment=debug,cellule::raft::execution_readiness=trace,cellule::raft::binding=debug,cellule::raft::checkpoint=debug,cellule::raft::sql_publish=trace,cellule::raft::cell_groups::controller::effects=debug")
        .with_test_writer()
        .try_init()
        .map_err(|error| anyhow::anyhow!("trace subscriber: {error}"))?;
    Box::pin(events::qualify(false)).await
}

fn trace_event_stream_activation_phases() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("cellule::raft::sql_ingress=debug,cellule::raft::enrollment=debug,cellule::raft::enrollment_timing=trace,cellule::raft::name_discovery=debug,cellule::raft::startup_election=debug,cellule::raft::execution_readiness=debug,cellule::raft::checkpoint=debug,cellule::raft::resource_read=debug,cellule::raft::group_archive=debug")
        .with_test_writer()
        .try_init()
        .map_err(|error| anyhow::anyhow!("trace subscriber: {error}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic: cold materialized Quorum EventStream activation only"]
async fn trace_cold_event_stream_quorum_activation() -> Result<()> {
    trace_event_stream_activation_phases()?;
    Box::pin(events::trace_cold_activation()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic: cold materialized EventStream activation with S3 targets on owned RustFS"]
async fn trace_cold_event_stream_s3_activation() -> Result<()> {
    trace_event_stream_activation_phases()?;
    Box::pin(event_streams::trace_cold_s3_activation()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn axum_event_streams_activate_deliver_and_recover_through_shared_quorum() -> Result<()> {
    Box::pin(events::qualify_axum(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn event_startup_refusal_joins_owners_and_retains_disks() -> Result<()> {
    Box::pin(events::refuse_startup()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn event_startup_refuses_missing_or_ambiguous_resource_owners() -> Result<()> {
    Box::pin(events::refuse_resource_ownership()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_event_streams_activate_deliver_and_recover_through_shared_quorum() -> Result<()> {
    Box::pin(events::qualify(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_axum_event_streams_activate_deliver_and_recover_through_shared_quorum() -> Result<()>
{
    Box::pin(events::qualify_axum(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_event_streams_preserve_independent_target_s3_minimum() -> Result<()> {
    Box::pin(events::qualify_target_s3(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_axum_event_streams_preserve_independent_target_s3_minimum() -> Result<()> {
    Box::pin(events::qualify_target_s3(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fresh_catalog_activation_joins_enrollment_without_ingress_command() -> Result<()> {
    Box::pin(events::qualify_enrollment(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_fresh_catalog_activation_joins_enrollment_without_ingress_command() -> Result<()> {
    Box::pin(events::qualify_enrollment(true)).await
}

#[test]
fn cron_declarations_refuse_changed_or_invalid_contracts() -> Result<()> {
    cron::validate_contracts()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_cron_recovers_occurrences_without_requests() -> Result<()> {
    Box::pin(cron::qualify(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn event_stream_publication_subscriptions_and_outbox_recover_through_quorum() -> Result<()> {
    event_streams::qualify(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_event_stream_publication_subscriptions_and_outbox_recover_through_quorum(
) -> Result<()> {
    event_streams::qualify(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn axum_event_stream_publication_subscriptions_and_outbox_recover_through_quorum(
) -> Result<()> {
    event_streams::qualify(false, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_axum_event_stream_publication_subscriptions_and_outbox_recover_through_quorum(
) -> Result<()> {
    event_streams::qualify(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn event_stream_prunes_only_the_acknowledged_prefix() -> Result<()> {
    event_streams::qualify_retention(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_event_stream_prunes_only_the_acknowledged_prefix() -> Result<()> {
    event_streams::qualify_retention(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn filesystem_maintenance_runs_without_business_constructor() -> Result<()> {
    filesystem::qualify_cold_gc(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_filesystem_maintenance_runs_without_business_constructor() -> Result<()> {
    filesystem::qualify_cold_gc(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn filesystem_transactions_and_descriptors_recover_through_shared_quorum() -> Result<()> {
    filesystem::qualify(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn filesystem_native_conformance_uses_shared_group_storage() -> Result<()> {
    filesystem_conformance::qualify(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_filesystem_native_conformance_uses_shared_group_storage() -> Result<()> {
    filesystem_conformance::qualify(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blob_provider_contracts_follow_proven_shared_group_turns() -> Result<()> {
    blobs::qualify(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_blob_provider_contracts_follow_proven_shared_group_turns() -> Result<()> {
    blobs::qualify(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn filesystem_archive_outage_movement_and_park_wake() -> Result<()> {
    filesystem::qualify_lifecycle(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_filesystem_archive_outage_movement_and_park_wake() -> Result<()> {
    filesystem::qualify_lifecycle(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_filesystem_transactions_and_descriptors_recover_through_shared_quorum() -> Result<()>
{
    filesystem::qualify(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual timed workload; requires explicit owned RustFS and performance settings"]
async fn rustfs_perf_sql() -> Result<()> {
    primitives_perf::bindings("sql").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual timed workload; requires explicit owned RustFS and performance settings"]
async fn rustfs_perf_kv() -> Result<()> {
    primitives_perf::bindings("kv").await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "manual timed workload; requires explicit owned RustFS and performance settings"]
async fn rustfs_perf_queue() -> Result<()> {
    queues::qualify_perf().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_alarms_recover_through_shared_quorum() -> Result<()> {
    alarms::qualify(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_workflows_use_shared_quorum() -> Result<()> {
    workflows::qualify(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_controls_fence_late_step_results() -> Result<()> {
    Box::pin(workflows::continuation_fence(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_workflow_controls_fence_late_step_results() -> Result<()> {
    Box::pin(workflows::continuation_fence(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_deletion_cancels_callbacks_and_recreates() -> Result<()> {
    workflows::deletion_progress(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_cancellation_recovers_pending_compensation() -> Result<()> {
    workflows::compensation_recovery(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_workflow_cancellation_recovers_pending_compensation() -> Result<()> {
    workflows::compensation_recovery(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_cancellation_compensation_survives_live_transfer() -> Result<()> {
    workflows::compensation_transfer(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_workflow_cancellation_compensation_survives_live_transfer() -> Result<()> {
    workflows::compensation_transfer(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn axum_workflow_deletion_cancels_callbacks_and_recreates() -> Result<()> {
    workflows::deletion_progress(false, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_workflow_deletion_cancels_callbacks_and_recreates() -> Result<()> {
    workflows::deletion_progress(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_axum_workflow_deletion_cancels_callbacks_and_recreates() -> Result<()> {
    workflows::deletion_progress(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_results_survive_s3_replacement_and_park_wake() -> Result<()> {
    workflows::lifecycle(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn axum_workflow_results_survive_s3_replacement_and_park_wake() -> Result<()> {
    workflows::lifecycle(false, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_workflow_results_survive_s3_replacement_and_park_wake() -> Result<()> {
    workflows::lifecycle(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_axum_workflow_results_survive_s3_replacement_and_park_wake() -> Result<()> {
    workflows::lifecycle(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn removed_voter_name_discovery_restores_routing_after_restart() -> Result<()> {
    workflows::removed_lookup(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_removed_voter_name_discovery_restores_routing_after_restart() -> Result<()> {
    workflows::removed_lookup(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn scheduled_workflows_use_shared_quorum() -> Result<()> {
    workflows::schedules(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_scheduled_workflows_use_shared_quorum() -> Result<()> {
    workflows::schedules(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_axum_scheduled_workflows_use_shared_quorum() -> Result<()> {
    workflows::schedules(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_stream_checkpoints_allow_control_progress() -> Result<()> {
    workflows::stream_controls().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_status_reads_progress_during_checkpoints_and_restart() -> Result<()> {
    workflows::status_progress(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_workflow_status_reads_progress_during_checkpoints_and_restart() -> Result<()> {
    workflows::status_progress(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_absolute_sleep_resumes_after_wall_clock_rewind() -> Result<()> {
    workflows::absolute_sleep_replay(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_workflow_absolute_sleep_resumes_after_wall_clock_rewind() -> Result<()> {
    workflows::absolute_sleep_replay(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn workflow_committed_event_survives_wait_deadline() -> Result<()> {
    workflows::event_wait_replay(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_workflow_committed_event_survives_wait_deadline() -> Result<()> {
    workflows::event_wait_replay(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_alarm_failures_persist_backoff_and_rollback() -> Result<()> {
    alarms::qualify_failures(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_alarm_failures_exhaust_durable_retries() -> Result<()> {
    alarms::qualify_exhaustion(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_ordinary_workflows_use_shared_quorum() -> Result<()> {
    workflows::qualify(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_axum_workflows_use_shared_quorum() -> Result<()> {
    workflows::qualify(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_alarm_failures_persist_backoff_and_rollback() -> Result<()> {
    alarms::qualify_failures(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_axum_alarm_failures_persist_backoff_and_rollback() -> Result<()> {
    alarms::qualify_failures(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_alarm_failures_exhaust_durable_retries() -> Result<()> {
    alarms::qualify_exhaustion(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_stateless_cell_ingress_refuses_missing_or_ambiguous_namespaces() -> Result<()> {
    alarms::qualify_admission().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_ordinary_alarms_recover_through_shared_quorum() -> Result<()> {
    alarms::qualify(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires the owned RustFS qualification backend"]
async fn rustfs_axum_alarms_recover_through_shared_quorum() -> Result<()> {
    alarms::qualify(true, true).await
}

fn update(storage: &Storage, delta: i64) -> Result<i64> {
    storage.tx(|tx| {
        let (_, rows, _) = tx.storage().sql("SELECT value FROM counter", &[])?;
        let value = rows[0][0].as_i64().context("integer counter")?;
        ensure!(tx.get_json("value")? == Some(json!(value)));
        let next = value.checked_add(delta).context("counter overflow")?;
        tx.storage()
            .sql("UPDATE counter SET value=?1", &[json!(next)])?;
        tx.put_json("value", &json!(next))?;
        tx.tx(|nested| {
            nested.storage().sql("UPDATE counter SET value=999", &[])?;
            nested.put_json("temporary", &json!(true))?;
            nested.rollback()
        })?;
        ensure!(tx.get_json("temporary")?.is_none());
        let (_, rows, _) = tx.storage().sql("SELECT value FROM counter", &[])?;
        ensure!(rows == vec![vec![json!(next)]]);
        ensure!(tx.storage().sql("COMMIT", &[]).is_err());
        ensure!(tx
            .storage()
            .sql("SELECT v FROM __sys_cell_kv", &[])
            .is_err());
        Ok(next)
    })
}

fn cursor_keys(storage: &Storage, options: &cellule::sdk::ListOptions) -> Result<Vec<String>> {
    storage
        .list_cursor(options)?
        .map(|row| row.map(|(key, _)| key))
        .collect()
}

fn exercise_raft_kv_cursors(storage: &Storage, mutate: bool) -> Result<()> {
    use cellule::sdk::ListOptions;
    if mutate {
        storage.put_many_json(&[
            ("cursor:1".into(), json!(1)),
            ("cursor:2".into(), json!(2)),
            ("cursor:3".into(), json!(3)),
            ("outside".into(), json!(4)),
        ])?;
    }
    if mutate {
        storage.put_clone(
            "cursor:2",
            &cellule::sdk::clone::StructuredValue::from_json(json!(2))?,
        )?;
    }
    let range = ListOptions {
        prefix: Some("cursor:".into()),
        ..Default::default()
    };
    ensure!(cursor_keys(storage, &range)? == ["cursor:1", "cursor:2", "cursor:3"]);
    let mut typed = storage.list_cursor(&ListOptions {
        start: Some("cursor:2".into()),
        end: Some("cursor:3".into()),
        ..range.clone()
    })?;
    ensure!(matches!(
        typed.next().context("structured cursor row")??.1,
        cellule::storage::StoredValue::Structured(_)
    ));
    let abandoned = storage.list_cursor(&range)?;
    let mut replacement = storage.list_cursor(&range)?;
    drop(abandoned);
    ensure!(
        replacement
            .next()
            .context("dropping stale cursor keeps current cursor")??
            .0
            == "cursor:1"
    );
    drop(replacement);
    let mut first = storage.list_cursor(&range)?;
    ensure!(first.next().context("first key")??.0 == "cursor:1");
    if mutate {
        storage.delete("cursor:1")?;
        storage.put_json("cursor:15", &json!(15))?;
        ensure!(
            first
                .next()
                .context("key inserted after cursor position")??
                .0
                == "cursor:15"
        );
    }
    let reverse = ListOptions {
        prefix: Some("cursor:".into()),
        start_after: Some("cursor:1".into()),
        end: Some("cursor:4".into()),
        limit: Some(2),
        reverse: true,
        ..Default::default()
    };
    ensure!(cursor_keys(storage, &reverse)? == ["cursor:3", "cursor:2"]);
    ensure!(first
        .next()
        .context("invalidated iterator")?
        .expect_err("second iterator invalidates first")
        .to_string()
        .contains("invalidated"));
    ensure!(first.next().is_none());
    let lower = ListOptions {
        start: Some("cursor:2".into()),
        start_after: Some("cursor:1".into()),
        ..range.clone()
    };
    ensure!(cursor_keys(storage, &lower)? == ["cursor:2", "cursor:3"]);
    ensure!(cursor_keys(
        storage,
        &ListOptions {
            limit: Some(0),
            ..range.clone()
        }
    )?
    .is_empty());
    ensure!(cursor_keys(
        storage,
        &ListOptions {
            start: Some("cursor:9".into()),
            end: Some("cursor:1".into()),
            ..range.clone()
        }
    )?
    .is_empty());
    if mutate {
        storage.delete("cursor:15")?;
        storage.put_json("cursor:1", &json!(1))?;
        let rolled = storage.tx(|tx| {
            tx.put_json("cursor:rolled", &json!(9))?;
            ensure!(cursor_keys(tx, &range)?.last().map(String::as_str) == Some("cursor:rolled"));
            let cursor = tx.list_cursor(&range)?;
            tx.rollback()?;
            Ok(cursor)
        })?;
        ensure!(
            rolled
                .map(|row| row.map(|(key, _)| key))
                .collect::<Result<Vec<_>>>()?
                == ["cursor:1", "cursor:2", "cursor:3"]
        );
        ensure!(cursor_keys(storage, &range)? == ["cursor:1", "cursor:2", "cursor:3"]);
    }
    Ok(())
}

async fn run(rooted: bool, store: Arc<catalog_fault::Store>) -> Result<()> {
    let held_sql_write = Arc::new(Mutex::new(None::<cellule::sdk::storage::SqlCursor>));
    let held_sql_write_handler = held_sql_write.clone();
    let command_sql_cursor = Arc::new(Mutex::new(None::<cellule::sdk::storage::SqlCursor>));
    let query_sql_cursor = Arc::new(Mutex::new(None::<cellule::sdk::storage::SqlCursor>));
    let calls = Arc::new(AtomicUsize::new(0));
    let rejected_after_savepoint = Arc::new(AtomicUsize::new(0));
    let escaped = Arc::new(Mutex::new(None::<Storage>));
    let escaped_query = Arc::new(Mutex::new(None::<Storage>));
    let escaped_cursor = Arc::new(Mutex::new(None::<cellule::sdk::storage::KvCursor>));
    let escaped_query_cursor = Arc::new(Mutex::new(None::<cellule::sdk::storage::KvCursor>));
    let command_cursor = escaped_cursor.clone();
    let query_cursor = escaped_query_cursor.clone();
    let callback_calls = calls.clone();
    let callback_rejected = rejected_after_savepoint.clone();
    let callback_escaped = escaped.clone();
    let command_query_view = escaped_query.clone();
    let query_view = escaped_query.clone();
    let query_command_view = escaped.clone();
    let class = RaftClass::new("Counter", 1, [211; 32])?
        .initializer([212; 32], |identity, transaction| {
            if identity.cell.as_str() == "Counter:storage-empty" {
                return transaction.execute_batch(
                    "CREATE TABLE counter(value INTEGER NOT NULL); INSERT INTO counter VALUES(0);",
                );
            }
            let storage = transaction.storage()?;
            storage.sql(
                "CREATE TABLE counter(value INTEGER NOT NULL); INSERT INTO counter VALUES(0);",
                &[],
            )?;
            storage.put_json("value", &json!(0))?;
            exercise_raft_kv_cursors(&storage, true)?;
            sql_cursors::exercise(&storage, true)
        })?
        .command("Add", [213; 32], move |context, input| {
            callback_calls.fetch_add(1, Ordering::AcqRel);
            let storage = context.storage()?;
            let refused = storage.sync().now_or_never().context("sync refusal")?;
            ensure!(
                refused
                    .expect_err("synchronous commands cannot schedule RPC sync")
                    .downcast_ref::<CommandFailure>()
                    == Some(&CommandFailure::UnsupportedCapability)
            );
            let mut previous = callback_escaped.lock().unwrap();
            if let Some(old) = previous.replace(storage.clone()) {
                ensure!(old.get_json("value").is_err(), "escaped view was reused");
            }
            drop(previous);
            if let Some(old) = command_query_view.lock().unwrap().as_ref() {
                ensure!(
                    old.get_json("value").is_err(),
                    "query view entered a command"
                );
            }
            let delta = i64::from_be_bytes(input.try_into()?);
            let result = update(&storage, delta)?;
            exercise_raft_kv_cursors(&storage, true)?;
            sql_cursors::exercise(&storage, true)?;
            sql_cursors::escaped(&command_sql_cursor, &storage)?;
            if let Some(mut old) = command_cursor
                .lock()
                .unwrap()
                .replace(storage.list_cursor(&Default::default())?)
            {
                ensure!(old.next().context("escaped command cursor")?.is_err());
            }
            if delta < 0 {
                callback_rejected.fetch_add(1, Ordering::AcqRel);
                anyhow::bail!("application rejected the staged update");
            }
            Ok(result.to_be_bytes().to_vec())
        })?
        .command("HoldCursor", [225; 32], move |context, _| {
            let storage = context.storage()?;
            *held_sql_write_handler.lock().unwrap() = Some(
                storage.sql_cursor("INSERT INTO cursor_items VALUES(99,x'ff') RETURNING n", &[])?,
            );
            Ok(Vec::new())
        })?
        .query("Get", [214; 32], move |context, _| {
            let storage = context.storage();
            if let Some(old) = query_view.lock().unwrap().replace(storage.clone()) {
                ensure!(
                    old.get_json("value").is_err(),
                    "escaped query view was reused"
                );
            }
            if let Some(old) = query_command_view.lock().unwrap().as_ref() {
                ensure!(
                    old.get_json("value").is_err(),
                    "command view entered a query"
                );
            }
            let (columns, rows, written) = storage.sql("SELECT value FROM counter", &[])?;
            ensure!(columns == ["value"] && written == 0);
            let value = rows[0][0].as_i64().context("integer counter")?;
            let expected =
                (context.identity().cell.as_str() != "Counter:storage-empty").then(|| json!(value));
            ensure!(storage.get_json("value")? == expected);
            // Enter through raw application SQL before invoking the fixed KV read.
            let nested = context.query_row("SELECT 1", [], |_| Ok(storage.get_json("value")))??;
            ensure!(nested == expected);
            let rows = storage.get_many(&["value".into(), "missing".into(), "value".into()])?;
            let keys = rows.into_iter().map(|(key, _)| key).collect::<Vec<_>>();
            let listed = storage.list(&cellule::sdk::ListOptions {
                prefix: Some("val".into()),
                ..Default::default()
            })?;
            ensure!(keys.len() == usize::from(expected.is_some()));
            ensure!(keys.into_iter().eq(listed.into_iter().map(|(key, _)| key)));
            ensure!(storage.get_json("temporary")?.is_none());
            if expected.is_some() {
                exercise_raft_kv_cursors(&storage, false)?;
                sql_cursors::exercise(&storage, false)?;
            } else {
                ensure!(storage.list_cursor(&Default::default())?.next().is_none());
            }
            let mut selected_value = storage.list_cursor(&cellule::sdk::ListOptions {
                prefix: Some("val".into()),
                ..Default::default()
            })?;
            let selected = selected_value
                .next()
                .transpose()?
                .map(|(key, value)| {
                    ensure!(key == "value");
                    let cellule::storage::StoredValue::Json(value) = value else {
                        anyhow::bail!("JSON cursor value");
                    };
                    Ok::<_, anyhow::Error>(serde_json::from_str::<serde_json::Value>(&value)?)
                })
                .transpose()?;
            ensure!(
                selected == expected,
                "cursor read a different cell or committed version"
            );
            if let Some(mut old) = query_cursor
                .lock()
                .unwrap()
                .replace(storage.list_cursor(&Default::default())?)
            {
                ensure!(old.next().context("escaped query cursor")?.is_err());
            }
            ensure!(storage.sql_database_size()? > 0);
            sql_cursors::escaped(&query_sql_cursor, &storage)?;
            ensure!(storage.sql("UPDATE counter SET value=999", &[]).is_err());
            ensure!(storage.sql("CREATE TEMP TABLE forbidden(v)", &[]).is_err());
            ensure!(storage.sql("SELECT v FROM __sys_cell_kv", &[]).is_err());
            ensure!(storage.put_json("value", &json!(999)).is_err());
            ensure!(storage.delete_many(&[]).is_err());
            ensure!(matches!(storage.sync().now_or_never(), Some(Err(_))));
            ensure!(storage
                .tx::<()>(|_| panic!("read-only transaction entered"))
                .is_err());
            Ok(value.to_be_bytes().to_vec())
        })?;
    let class = erase::register(class)?;
    let fixture = Box::pin(Fixture::with_store(rooted, class, store)).await?;
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await?;
    let work = async {
        let history = cluster.history;
        let leader = managed_fixture::leader(&cluster.hosts, history).await?;
        let now = cluster.fixtures[0]
            .domain
            .run(async { cellule::asyncrt::wall_ms() })
            .await?;
        let retry = u64::try_from(now)?
            .checked_add(60_000)
            .context("retry horizon")?;
        let mut cells = Vec::new();
        for (name, creation) in [
            ("Counter:storage-one", 215),
            ("Counter:storage-two", 216),
            ("Counter:storage-empty", 221),
        ] {
            let cell = cluster.hosts[leader].cell(CellHistory {
                cluster: history.cluster,
                namespace: history.namespace,
                cell: CellId::new(name)?,
                incarnation: IncarnationId::new([217; 16])?,
            })?;
            cell.enroll(
                CellEnrollmentRequest {
                    creation: ProposalId::new([creation; 16])?,
                    durability: Durability::Quorum,
                },
                TIMEOUT,
            )
            .await?;
            cells.push(cell);
        }
        let first = &cells[0];
        let second = &cells[1];
        let add = first.contract("Add")?;
        let id = CommandId::new(ClientId::new([218; 16])?, 1)?;
        let options = CommandOptions::new(id, retry);
        let receipt = first
            .command(&add, 7i64.to_be_bytes().to_vec(), options.clone())
            .await?;
        ensure!(receipt.result == 7i64.to_be_bytes() && receipt.witness.group == history);
        ensure!(receipt.durability == Durability::Quorum);
        let old = escaped
            .lock()
            .unwrap()
            .clone()
            .context("captured Storage")?;
        ensure!(old.get_json("value").is_err());
        ensure!(escaped_cursor
            .lock()
            .unwrap()
            .as_mut()
            .context("command cursor")?
            .next()
            .context("expired cursor")?
            .is_err());
        let replay = first
            .command(&add, 7i64.to_be_bytes().to_vec(), options.clone())
            .await?;
        ensure!(replay.result == receipt.result && replay.version == receipt.version);
        ensure!(calls.load(Ordering::Acquire) == 1);

        let failure = CommandOptions::new(CommandId::new(ClientId::new([219; 16])?, 1)?, retry);
        ensure!(first
            .command(&add, (-3i64).to_be_bytes().to_vec(), failure)
            .await
            .is_err());
        ensure!(rejected_after_savepoint.load(Ordering::Acquire) == 1);
        let read = first
            .query(
                ProposalId::new([220; 16])?,
                &first.contract("Get")?,
                Vec::new(),
                QueryOptions::default(),
            )
            .await?;
        ensure!(read.result == 7i64.to_be_bytes() && read.version == receipt.version);
        ensure!(escaped_query
            .lock()
            .unwrap()
            .as_ref()
            .context("captured query Storage")?
            .get_json("value")
            .is_err());

        ensure!(escaped_query_cursor
            .lock()
            .unwrap()
            .as_mut()
            .context("query cursor")?
            .next()
            .context("expired query cursor")?
            .is_err());
        let archived = second
            .command(
                &second.contract("Add")?,
                11i64.to_be_bytes().to_vec(),
                CommandOptions {
                    durability: Durability::S3,
                    ..options
                },
            )
            .await?;
        ensure!(archived.result == 11i64.to_be_bytes() && archived.durability == Durability::S3);
        ensure!(archived.id == receipt.id && archived.witness.group == history);
        ensure!(archived.version.history != receipt.version.history);

        for (cell, durability) in [(first, Durability::Quorum), (second, Durability::S3)] {
            let error = cell
                .command(
                    &cell.contract("HoldCursor")?,
                    Vec::new(),
                    CommandOptions {
                        durability,
                        ..CommandOptions::new(CommandId::new(ClientId::new([225; 16])?, 1)?, retry)
                    },
                )
                .await
                .err()
                .context("unfinished write must refuse publication")?;
            // A dispatch failure's text names only its condition; the refusal
            // reason is in its source chain.
            ensure!(anyhow::Chain::new(&error)
                .any(|cause| cause.to_string().contains("unfinished SQL write cursor")));
            // Teardown already owns/finalized the raw VM. This drop is outside
            // any installed SQL turn and cannot touch SQLite or another cell.
            drop(held_sql_write.lock().unwrap().take());
        }

        let checked = second
            .query(
                ProposalId::new([222; 16])?,
                &second.contract("Get")?,
                Vec::new(),
                QueryOptions {
                    consistency: QueryConsistency::AtLeast(archived.version_token.clone()),
                    ..QueryOptions::default()
                },
            )
            .await?;
        ensure!(checked.result == 11i64.to_be_bytes() && checked.version == archived.version);
        let empty = &cells[2];
        let checked = empty
            .query(
                ProposalId::new([223; 16])?,
                &empty.contract("Get")?,
                Vec::new(),
                QueryOptions::default(),
            )
            .await?;
        ensure!(checked.result == 0i64.to_be_bytes() && calls.load(Ordering::Acquire) == 3);
        erase::exercise(first, second, retry, &receipt, &archived, &calls).await?;
        Ok::<_, anyhow::Error>(())
    }
    .await;
    let joined =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    if work.is_err() || joined.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!("retained Storage bridge disk: {}", root.keep().display());
        }
    }
    cluster.fixtures[0].domain.shutdown().await;
    work?;
    joined
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn storage_reads_and_writes_exact_cell_versions() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(run(rooted, Arc::new(catalog_fault::Store::default())))
            .await
            .with_context(|| format!("Storage bridge extents={rooted}"))?;
    }
    Ok(())
}

struct NativeCounter {
    storage: Storage,
    rejected: Arc<AtomicUsize>,
    gates: Arc<[RpcGate; 7]>,
    invocation_count: AtomicUsize,
    previous_context: Mutex<Option<Context>>,
}

#[derive(Default)]
struct RpcGate {
    entered: Notify,
    release: Notify,
    dropped: Notify,
    resumed: AtomicUsize,
}

struct Waiting<'a>(&'a Notify);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}

impl Cell for NativeCounter {
    fn invoke(self: Arc<Self>, context: Context, invocation: Invocation) -> HandlerFuture<Output> {
        Box::pin(async move {
            ensure!(context.var("COUNT_STEP") == Some("1"));
            ensure!(context.var("LABEL") == Some("shared \"configuration\"\n日本語"));
            let Invocation::CellRpc {
                method,
                args: RpcData::Json(input),
            } = invocation
            else {
                anyhow::bail!("expected JSON cell RPC");
            };
            let input: serde_json::Value = serde_json::from_str(&input)?;
            let invocation = self.invocation_count.fetch_add(1, Ordering::AcqRel) + 1;
            if let Some(expected) = input["invocation"].as_u64() {
                ensure!(
                    invocation as u64 == expected,
                    "activation-local invocation count changed"
                );
            }
            if let Some(previous) = self
                .previous_context
                .lock()
                .unwrap()
                .replace(context.clone())
            {
                ensure!(
                    previous.storage().is_err(),
                    "an old RPC Context entered a later invocation"
                );
            }
            if method == "Transactions" {
                exercise_raft_transactions(self.storage.clone(), context.clone()).await?;
                if input["reject"] == json!(true) {
                    self.rejected.fetch_add(1, Ordering::AcqRel);
                    anyhow::bail!("reject the outer RPC after savepoints");
                }
                return Ok(Output::Rpc(RpcData::Json("true".into())));
            }
            if method == "Sequence" {
                let delta = input["delta"].as_i64().context("first delta")?;
                let first = self
                    .storage
                    .transaction(&context, move |tx| async move { update(&tx, delta) })
                    .await?;
                let gate =
                    &self.gates[usize::try_from(input["gate"].as_u64().context("sequence gate")?)?];
                let _waiting = Waiting(&gate.dropped);
                gate.entered.notify_one();
                gate.release.notified().await;
                gate.resumed.fetch_add(1, Ordering::AcqRel);
                ensure!(context.storage()?.get_json("value")? == Some(json!(first)));
                let delta = input["after"].as_i64().context("second delta")?;
                let second = self
                    .storage
                    .transaction(&context, move |tx| async move { update(&tx, delta) })
                    .await?;
                return Ok(Output::Rpc(RpcData::Json(json!(second).to_string())));
            }
            if method == "Sync" {
                let delta = input["delta"].as_i64().context("sync delta")?;
                let first = self
                    .storage
                    .get_json("value")?
                    .and_then(|value| value.as_i64())
                    .context("value before sync")?
                    .checked_add(delta)
                    .context("sync value overflow")?;
                if input["ordered"] == json!(true) {
                    drop(self.storage.transaction(&context, move |tx| async move {
                        yield_transaction().await;
                        update(&tx, delta)
                    }));
                } else {
                    ensure!(update(&self.storage, delta)? == first);
                }
                let mut cursor = if input["detached"] == json!(true) {
                    None
                } else {
                    let value = self
                        .storage
                        .get_json("value")?
                        .and_then(|value| value.as_i64())
                        .context("cursor snapshot before sync")?;
                    let mut cursor = self.storage.sql_cursor(
                        "SELECT value FROM counter UNION ALL SELECT value FROM counter",
                        &[],
                    )?;
                    ensure!(
                        cursor.next_raw()?
                            == Some(vec![cellule::sdk::storage::SqlValue::Integer(value)])
                    );
                    Some((cursor, value))
                };
                let synced = self.storage.sync();
                if input["detached"] == json!(true) {
                    drop(synced);
                } else {
                    synced.await?;
                }
                if let Some((cursor, value)) = cursor.as_mut() {
                    ensure!(
                        cursor.next_raw()?
                            == Some(vec![cellule::sdk::storage::SqlValue::Integer(*value)])
                    );
                    ensure!(cursor.next_raw()?.is_none());
                }
                if let Some(index) = input["gate"].as_u64() {
                    let gate = self
                        .gates
                        .get(usize::try_from(index)?)
                        .context("sync gate")?;
                    let _waiting = Waiting(&gate.dropped);
                    gate.entered.notify_one();
                    gate.release.notified().await;
                    gate.resumed.fetch_add(1, Ordering::AcqRel);
                }
                ensure!(context.storage()?.get_json("value")? == Some(json!(first)));
                let second = update(
                    &self.storage,
                    input["after"].as_i64().context("after sync delta")?,
                )?;
                if input["reject"] == json!(true) {
                    anyhow::bail!("reject the RPC after explicit storage sync");
                }
                return Ok(Output::Rpc(RpcData::Json(json!(second).to_string())));
            }
            ensure!(method == "Update");
            ensure!(context.wait_until(async { Ok(()) }).is_err());
            let delta = input["delta"].as_i64().context("delta")?;
            let original = self.clone();
            let scope = context.clone();
            self.storage
                .transaction(&context, move |storage| async move {
                    let mut next = update(&storage, delta)?;
                    ensure!(scope.storage()?.get_json("value")? == Some(json!(next)));
                    if let Some(index) = input["gate"].as_u64() {
                        let mut cursor = storage.sql_cursor(
                            "SELECT value FROM counter UNION ALL SELECT value FROM counter",
                            &[],
                        )?;
                        ensure!(
                            cursor.next_raw()?
                                == Some(vec![cellule::sdk::storage::SqlValue::Integer(next)])
                        );
                        let gate = original
                            .gates
                            .get(usize::try_from(index)?)
                            .context("RPC gate")?;
                        let _waiting = Waiting(&gate.dropped);
                        gate.entered.notify_one();
                        gate.release.notified().await;
                        gate.resumed.fetch_add(1, Ordering::AcqRel);
                        let resumed = scope.storage()?;
                        ensure!(resumed.get_json("value")? == Some(json!(next)));
                        ensure!(
                            cursor.next_raw()?
                                == Some(vec![cellule::sdk::storage::SqlValue::Integer(next)])
                        );
                        ensure!(cursor.next_raw()?.is_none());
                        next = update(&resumed, input["after"].as_i64().context("resumed delta")?)?;
                    }
                    if input["malformed_reply"] == json!(true) {
                        original.rejected.fetch_add(1, Ordering::AcqRel);
                        return Ok(Output::Rpc(RpcData::Json("malformed".into())));
                    }
                    Ok(Output::Rpc(RpcData::Json(json!(next).to_string())))
                })
                .await
        })
    }
}

async fn yield_transaction() {
    let mut yielded = false;
    futures_util::future::poll_fn(|cx| {
        if std::mem::replace(&mut yielded, true) {
            std::task::Poll::Ready(())
        } else {
            cx.waker().wake_by_ref();
            std::task::Poll::Pending
        }
    })
    .await;
}

fn transaction_row(storage: &Storage, name: &str, value: i64) -> Result<()> {
    storage.sql(
        "INSERT INTO transaction_items(name,value) VALUES(?1,?2)",
        &[json!(name), json!(value)],
    )?;
    storage.put_json(name, &json!(value))
}

async fn exercise_raft_transactions(storage: Storage, context: Context) -> Result<()> {
    exercise_raft_kv_cursors(&storage, true)?;
    sql_cursors::exercise(&storage, true)?;
    let mut across_root = storage.list_cursor(&cellule::sdk::ListOptions {
        prefix: Some("cursor:".into()),
        ..Default::default()
    })?;
    ensure!(
        across_root
            .next()
            .context("key before root transaction")??
            .0
            == "cursor:1"
    );
    storage.sql(
        "CREATE TABLE IF NOT EXISTS transaction_items(name TEXT PRIMARY KEY, value INTEGER);
         DELETE FROM transaction_items;",
        &[],
    )?;
    let scope = context.clone();
    let (escaped, mut sql_across_root) = storage
        .transaction(&context, move |outer| async move {
            transaction_row(&outer, "outer", 1)?;
            outer.put_json("cursor:15", &json!(15))?;
            let refused = outer
                .sync()
                .await
                .expect_err("sync cannot split an async transaction");
            ensure!(refused.to_string().contains("open transaction"));
            yield_transaction().await;
            ensure!(scope.storage()?.get_json("outer")? == Some(json!(1)));
            let rolled = outer
                .transaction(&scope, |child| async move {
                    transaction_row(&child, "rolled", 9)?;
                    yield_transaction().await;
                    child.rollback()?;
                    Ok(child)
                })
                .await?;
            ensure!(rolled.get_json("rolled").is_err());
            ensure!(outer.get_json("rolled")?.is_none());
            let failed: Result<()> = outer
                .transaction(&scope, |child| async move {
                    transaction_row(&child, "failed", 9)?;
                    yield_transaction().await;
                    anyhow::bail!("expected child rollback")
                })
                .await;
            ensure!(failed.is_err() && outer.get_json("failed")?.is_none());
            let panicked: Result<()> = outer
                .transaction(&scope, |child| async move {
                    transaction_row(&child, "panicked", 9)?;
                    yield_transaction().await;
                    panic!("expected async transaction panic");
                })
                .await;
            ensure!(panicked.is_err() && outer.get_json("panicked")?.is_none());
            let constructor: Result<()> = outer
                .transaction(&scope, |_| -> HandlerFuture<()> {
                    panic!("expected transaction constructor panic");
                })
                .await;
            ensure!(constructor.is_err());

            let first = outer.transaction(&scope, |child| async move {
                yield_transaction().await;
                transaction_row(&child, "child", 2)?;
                Ok(child)
            });
            let second = outer.transaction(&scope, |child| async move {
                ensure!(child.get_json("child")? == Some(json!(2)));
                Ok(child)
            });
            drop(first);
            let closed = second.await?;
            ensure!(closed.get_json("child").is_err());

            let detached = outer.transaction(&scope, |child| async move {
                yield_transaction().await;
                transaction_row(&child, "detached", 3)
            });
            drop(detached);
            // Prior schema changes make SQLite invalidate live VMs on ROLLBACK
            // TO. Open after those controls to isolate the root checkpoint.
            let mut cursor = outer.sql_cursor("SELECT n FROM cursor_items ORDER BY n", &[])?;
            ensure!(cursor.next_raw()? == Some(vec![cellule::sdk::storage::SqlValue::Integer(1)]));
            Ok((outer, cursor))
        })
        .await?;
    ensure!(
        across_root
            .next()
            .context("key from independently committed root")??
            .0
            == "cursor:15"
    );
    ensure!(sql_across_root.next_raw()? == Some(vec![cellule::sdk::storage::SqlValue::Integer(2)]));
    ensure!(sql_across_root.next_raw()?.is_none());
    storage.delete("cursor:15")?;
    ensure!(escaped.get_json("outer").is_err());
    ensure!(storage.get_json("detached")? == Some(json!(3)));
    storage.tx(|sync| {
        let refused = sync
            .sync()
            .now_or_never()
            .context("sync transaction refusal")?;
        ensure!(refused
            .expect_err("sync cannot split a savepoint")
            .to_string()
            .contains("open transaction"));
        let refused = sync.transaction(&context, |_| -> HandlerFuture<()> {
            panic!("async work entered a synchronous transaction");
        });
        ensure!(matches!(refused.now_or_never(), Some(Err(_))));
        Ok(())
    })?;
    transaction_row(&storage, "quota", 0)?;
    for _ in 0..4 {
        drop(storage.transaction(&context, |tx| async move {
            yield_transaction().await;
            tx.storage().sql(
                "UPDATE transaction_items SET value=value+1 WHERE name='quota'",
                &[],
            )?;
            Ok(())
        }));
    }
    let overflow = storage
        .transaction(&context, |_| -> HandlerFuture<()> {
            panic!("overloaded callback must never run");
        })
        .await;
    let error = overflow.expect_err("task budget must refuse the fifth callback");
    ensure!(error.downcast_ref::<CommandFailure>() == Some(&CommandFailure::Overloaded));
    let error = storage
        .sync()
        .await
        .expect_err("sync shares the pending-work budget");
    ensure!(error.downcast_ref::<CommandFailure>() == Some(&CommandFailure::Overloaded));
    Ok(())
}

async fn run_native_cell_rpc(rooted: bool, store: Arc<catalog_fault::Store>) -> Result<()> {
    let calls = Arc::new(AtomicUsize::new(0));
    let rejected = Arc::new(AtomicUsize::new(0));
    let saved_context = Arc::new(Mutex::new(None::<Context>));
    let gates: Arc<[RpcGate; 7]> = Arc::new(std::array::from_fn(|_| RpcGate::default()));
    let factory_calls = calls.clone();
    let factory_rejected = rejected.clone();
    let factory_context = saved_context.clone();
    let factory_gates = gates.clone();
    let class = RaftClass::new("Counter", 1, [231; 32])?
        .initializer([232; 32], |_, tx| {
            let storage = tx.storage()?;
            storage.sql(
                "CREATE TABLE counter(value INTEGER NOT NULL); INSERT INTO counter VALUES(0);",
                &[],
            )?;
            storage.put_json("value", &json!(0))
        })?
        .json_cell_rpc("Update", [233; 32])?
        .json_cell_rpc("Transactions", [250; 32])?
        .json_cell_rpc("Sequence", [225; 32])?
        .json_cell_rpc("Sync", [210; 32])?
        .query("TransactionRows", [251; 32], |context, _| {
            let (_, rows, _) = context.storage().sql(
                "SELECT name, value FROM transaction_items ORDER BY name",
                &[],
            )?;
            Ok(serde_json::to_vec(&rows)?)
        })?
        .query("Get", [234; 32], |context, _| {
            let storage = context.storage();
            let (_, rows, _) = storage.sql("SELECT value FROM counter", &[])?;
            let value = rows[0][0].as_i64().context("integer counter")?;
            ensure!(storage.get_json("value")? == Some(json!(value)));
            let factories = storage.get_json("factories")?;
            Ok(serde_json::to_vec(&json!([value, factories]))?)
        })?;
    let application = Arc::new(
        Registry::new(|_, _| Box::pin(async { Ok(Output::Done) })).raft_cell(
            class,
            move |context, identity| {
                ensure!(context.var("LABEL") == Some("shared \"configuration\"\n日本語"));
                let step: i64 = context
                    .var("COUNT_STEP")
                    .context("declared COUNT_STEP")?
                    .parse()?;
                factory_calls.fetch_add(1, Ordering::AcqRel);
                ensure!(identity == context.identity().context("Raft cell identity")?);
                ensure!(identity.class == "Counter" && identity.epoch != 0);
                let prior = factory_context.lock().unwrap().replace(context.clone());
                if let Some(prior) = prior {
                    ensure!(prior.storage().is_err(), "retired Context acquired Storage");
                }
                let storage = context.storage()?;
                let count = storage
                    .get_json("factories")?
                    .map_or(0, |value| value.as_i64().unwrap_or(-1));
                ensure!(count >= 0);
                storage.put_json("factories", &json!(count + step))?;
                Ok(Arc::new(NativeCounter {
                    storage,
                    rejected: factory_rejected.clone(),
                    gates: factory_gates.clone(),
                    invocation_count: AtomicUsize::new(0),
                    previous_context: Mutex::new(None),
                }))
            },
        )?,
    );
    let mut options = configuration::options("counter-service");
    options.vars = vec![
        ("LABEL".into(), "shared \"configuration\"\n日本語".into()),
        ("COUNT_STEP".into(), "1".into()),
    ];
    application.validate_deployment(&configuration::deployment(options.clone()))?;
    let declared = application.resolve_raft_class("Counter")?;
    options.vars.reverse();
    options.node = "another-voter".into();
    application.validate_configuration(&options)?;
    ensure!(Arc::ptr_eq(
        &declared,
        &application.resolve_raft_class("Counter")?
    ));
    let mut changed = options.clone();
    changed.vars[0].1 = "2".into();
    ensure!(application.validate_configuration(&changed).is_err());
    ensure!(
        calls.load(Ordering::Acquire) == 0,
        "configuration constructed a cell"
    );
    let mut fixture = Box::pin(Fixture::with_application(
        rooted,
        "Counter",
        application,
        store,
    ))
    .await?;
    fixture.configuration = Some(options);
    fixture.sql_workers = 1;
    fixture.max_pending_transactions = 4;
    let mut cluster = Box::pin(ManagedCluster::start_with_applications(
        fixture,
        &[],
        ArchiveSetup::Initialized,
        false,
        None,
        FirstGroupSetup::Normal,
    ))
    .await?;
    let work = cluster.fixtures[0]
        .domain
        .run(async {
            let group = cluster.history;
            let leader = managed_fixture::leader(&cluster.hosts, group).await?;
            let mut cells = Vec::new();
            for (name, proposal) in [("Counter:ordinary", 236), ("Counter:unrelated", 244)] {
                let cell = cluster.hosts[leader].cell(CellHistory {
                    cluster: group.cluster,
                    namespace: group.namespace,
                    cell: CellId::new(name)?,
                    incarnation: IncarnationId::new([235; 16])?,
                })?;
                cell.enroll(
                    CellEnrollmentRequest {
                        creation: ProposalId::new([proposal; 16])?,
                        durability: Durability::Quorum,
                    },
                    TIMEOUT,
                )
                .await?;
                cells.push(cell);
            }
            let cell = &cells[0];
            ensure!(calls.load(Ordering::Acquire) == 0);
            let now = cluster.fixtures[0]
                .domain
                .run(async { cellule::asyncrt::wall_ms() })
                .await?;
            let retry = u64::try_from(now)?
                .checked_add(60_000)
                .context("retry horizon")?;
            let options = |client| -> Result<CommandOptions> {
                Ok(CommandOptions::new(
                    CommandId::new(ClientId::new([client; 16])?, 1)?,
                    retry,
                ))
            };
            // Five independently applied roots plus the final receipt are a
            // multi-stage conformance request. Choose its budget before admission;
            // basic requests keep the SDK default and cancellation stays at 1s.
            let multiple = |client| -> Result<CommandOptions> {
                Ok(CommandOptions { timeout: Duration::from_secs(20), ..options(client)? })
            };
            let update = cell.contract("Update")?;
            let input = serde_json::to_vec(&json!({"delta": 7, "invocation": 1}))?;
            let written = cell.command(&update, input.clone(), options(237)?).await?;
            ensure!(written.result == b"7" && written.durability == Durability::Quorum);
            ensure!(written.witness.group == group);
            let replay = cell.command(&update, input, options(237)?).await?;
            ensure!(replay.result == written.result && replay.version == written.version);
            ensure!(calls.load(Ordering::Acquire) == 1);
            let usage = RaftCellsOperator::new(&cluster.hosts[leader]).resource_usage().sql.context("activation usage")?;
            ensure!(usage.idle_activations == 1 && usage.retained_activations == 1);
            ensure!(usage.activation_capacity == usage.limits.max_pending_cells);
            ensure!(saved_context
                .lock()
                .unwrap()
                .as_ref()
                .context("saved Context")?
                .storage()
                .is_err());

            ensure!(cell
                .command(
                    &update,
                    serde_json::to_vec(&json!({"delta": 20, "malformed_reply": true, "invocation": 2}))?,
                    options(240)?,
                )
                .await
                .is_err());
            ensure!(calls.load(Ordering::Acquire) == 1);
            ensure!(RaftCellsOperator::new(&cluster.hosts[leader]).resource_usage().sql.context("retired activation usage")?.retained_activations == 0);
            ensure!(rejected.load(Ordering::Acquire) == 1);
            // The explicit root transaction committed before reply validation.
            // Its original pending invocation must never rerun the factory.
            let partial = cell
                .query(
                    ProposalId::new([238; 16])?,
                    &cell.contract("Get")?,
                    Vec::new(),
                    QueryOptions::default(),
                )
                .await?;
            ensure!(
                serde_json::from_slice::<serde_json::Value>(&partial.result)? == json!([27, 1])
            );
            ensure!(partial.version.sequence.get() == written.version.sequence.get() + 1);
            ensure!(cell
                .command(
                    &update,
                    serde_json::to_vec(&json!({"delta": 20, "malformed_reply": true, "invocation": 2}))?,
                    options(240)?
                )
                .await
                .is_err());
            ensure!(calls.load(Ordering::Acquire) == 1);
            check_rpc_read(cell, 227, &partial.version, json!([27, 1])).await?;

            let input = serde_json::to_vec(&json!({"delta": 3, "gate": 0, "after": 5, "invocation": 1}))?;
            let (resumed, interleaved) =
                tokio::join!(cell.command(&update, input.clone(), options(239)?), async {
                    cellule::asyncrt::timeout(TIMEOUT, gates[0].entered.notified()).await.context("RPC gate 0 entered")?;
                    ensure!(saved_context
                        .lock()
                        .unwrap()
                        .as_ref()
                        .context("suspended Context")?
                        .storage()
                        .is_err());
                    check_rpc_read(cell, 241, &partial.version, json!([27, 1])).await?;
                    let unrelated = cells[1]
                        .command(
                            &update,
                            serde_json::to_vec(&json!({"delta": 4}))?,
                            options(242)?,
                        )
                        .await?;
                    ensure!(unrelated.result == b"4" && unrelated.witness.group == group);
                    gates[0].release.notify_one();
                    Ok::<_, anyhow::Error>(())
                },);
            interleaved?;
            let resumed = resumed?;
            ensure!(resumed.result == b"35" && resumed.durability == Durability::Quorum);
            ensure!(gates[0].resumed.load(Ordering::Acquire) == 1);
            check_rpc_read(cell, 245, &resumed.version, json!([35, 2])).await?;
            let retry = cell.command(&update, input, options(239)?).await?;
            ensure!(retry.result == resumed.result && retry.version == resumed.version);
            ensure!(calls.load(Ordering::Acquire) == 3);
            let usage = RaftCellsOperator::new(&cluster.hosts[leader]).resource_usage().sql.context("shared activation usage")?;
            ensure!(usage.idle_activations == 2 && usage.retained_activations == 2);

            let short = CommandOptions {
                timeout: Duration::from_secs(1),
                ..options(246)?
            };
            let (expired, cleaned) = tokio::join!(
                cell.command(
                    &update,
                    serde_json::to_vec(&json!({"delta": 100, "gate": 1, "after": 1, "invocation": 2}))?,
                    short,
                ),
                async {
                    cellule::asyncrt::timeout(TIMEOUT, gates[1].entered.notified()).await.context("RPC gate 1 entered")?;
                    cellule::asyncrt::timeout(TIMEOUT, gates[1].dropped.notified()).await.context("RPC gate 1 dropped")?;
                    Ok::<_, anyhow::Error>(())
                },
            );
            cleaned?;
            ensure!(expired.is_err() && gates[1].resumed.load(Ordering::Acquire) == 0);
            check_rpc_read(cell, 247, &resumed.version, json!([35, 2])).await?;

            let long = CommandOptions {
                timeout: Duration::from_secs(20),
                ..options(248)?
            };
            let (revoked, transferred) = tokio::join!(
                cell.command(
                    &update,
                    serde_json::to_vec(&json!({"delta": 200, "gate": 2, "after": 1, "invocation": 1}))?,
                    long,
                ),
                async {
                    cellule::asyncrt::timeout(TIMEOUT, gates[2].entered.notified()).await.context("RPC gate 2 entered")?;
                    let group = RaftCellsOperator::new(&cluster.hosts[leader]).group(group)?;
                    let status = group.replication_status(TIMEOUT).await?;
                    let target = (leader + 1) % 3;
                    group
                        .transfer_leadership(
                            LeadershipTransfer {
                                target: MemberId::new(target as u64 + 1)?,
                                expected_term: status.term,
                                expected_revision: status.membership_revision,
                            },
                            TIMEOUT,
                        )
                        .await?;
                    cellule::asyncrt::timeout(TIMEOUT, gates[2].dropped.notified()).await.context("RPC gate 2 dropped")?;
                    gates[2].release.notify_one();
                    Ok::<_, anyhow::Error>(target)
                },
            );
            let target = transferred?;
            let error = revoked.expect_err("stale RPC must not commit");
            ensure!(error.cause.refusal() == Some(&CommandFailure::Unavailable));
            ensure!(gates[2].resumed.load(Ordering::Acquire) == 0);
            let current = cluster.hosts[target].cell(cell.history().clone())?;
            check_rpc_read(&current, 249, &resumed.version, json!([35, 2])).await?;
            ensure!(calls.load(Ordering::Acquire) == 4);
            let transaction_contract = current.contract("Transactions")?;
            let transaction_receipt = current
                .command(&transaction_contract, b"{}".to_vec(), multiple(252)?)
                .await?;
            ensure!(transaction_receipt.result == b"true");
            let rows = current
                .query(
                    ProposalId::new([253; 16])?,
                    &current.contract("TransactionRows")?,
                    Vec::new(),
                    QueryOptions::default(),
                )
                .await?;
            ensure!(rows.version == transaction_receipt.version);
            ensure!(
                serde_json::from_slice::<serde_json::Value>(&rows.result)?
                    == json!([["child", 2], ["detached", 3], ["outer", 1], ["quota", 4]])
            );
            ensure!(current
                .command(
                    &transaction_contract,
                    br#"{"reject":true}"#.to_vec(),
                    multiple(254)?
                )
                .await
                .is_err());
            let unchanged = current
                .query(
                    ProposalId::new([255; 16])?,
                    &current.contract("TransactionRows")?,
                    Vec::new(),
                    QueryOptions::default(),
                )
                .await?;
            ensure!(rejected.load(Ordering::Acquire) == 2);
            ensure!(unchanged.version.sequence.get() == rows.version.sequence.get() + 1);
            ensure!(
                serde_json::from_slice::<serde_json::Value>(&unchanged.result)?
                    == json!([["child", 2], ["detached", 3], ["outer", 1]])
            );

            let sequence = current.contract("Sequence")?;
            let sequence_input = serde_json::to_vec(&json!({"delta": 10, "gate": 3, "after": 20}))?;
            let strong = CommandOptions {
                durability: Durability::S3,
                ..multiple(226)?
            };
            let (sequence_result, observed) = tokio::join!(
                current.command(&sequence, sequence_input.clone(), strong.clone()),
                async {
                    cellule::asyncrt::timeout(TIMEOUT, gates[3].entered.notified()).await.context("RPC gate 3 entered")?;
                    let first = current
                        .query(
                            ProposalId::new([224; 16])?,
                            &current.contract("Get")?,
                            Vec::new(),
                            QueryOptions::default(),
                        )
                        .await?;
                    ensure!(
                        serde_json::from_slice::<serde_json::Value>(&first.result)?
                            == json!([45, 4])
                    );
                    ensure!(first.version.sequence.get() == unchanged.version.sequence.get() + 1);
                    gates[3].release.notify_one();
                    Ok::<_, anyhow::Error>(first.version)
                },
            );
            let observed = observed?;
            let sequence_result = sequence_result?;
            ensure!(
                sequence_result.result == b"65" && sequence_result.durability == Durability::S3
            );
            ensure!(sequence_result.version.sequence.get() == observed.sequence.get() + 2);
            let factories = calls.load(Ordering::Acquire);
            let replay = current.command(&sequence, sequence_input, strong).await?;
            ensure!(
                replay.result == sequence_result.result
                    && replay.version == sequence_result.version
            );
            ensure!(calls.load(Ordering::Acquire) == factories);

            // Lose leadership only after the first transaction has applied.
            // The recovered pending identity blocks whole-handler reexecution.
            let interrupted_input =
                serde_json::to_vec(&json!({"delta": 100, "gate": 4, "after": 1000}))?;
            let (interrupted, moved) = tokio::join!(
                current.command(
                    &sequence,
                    interrupted_input.clone(),
                    CommandOptions {
                        timeout: Duration::from_secs(20),
                        ..options(223)?
                    }
                ),
                async {
                    cellule::asyncrt::timeout(TIMEOUT, gates[4].entered.notified()).await.context("RPC gate 4 entered")?;
                    let first = current
                        .query(
                            ProposalId::new([222; 16])?,
                            &current.contract("Get")?,
                            Vec::new(),
                            QueryOptions::default(),
                        )
                        .await?;
                    ensure!(
                        serde_json::from_slice::<serde_json::Value>(&first.result)?
                            == json!([165, 4])
                    );
                    let pending = current.receipt(CellReceiptRequest {
                        id: options(223)?.id, contract: sequence.clone(), input: interrupted_input.clone(),
                        durability: Durability::Quorum,
                    }, TIMEOUT).await;
                    ensure!(matches!(pending, Err(error) if error.is_uncertain()), "unfinished RPC must not become an absent or completed receipt");
                    let handle = RaftCellsOperator::new(&cluster.hosts[target]).group(group)?;
                    let status = handle.replication_status(TIMEOUT).await?;
                    let destination = (target + 1) % 3;
                    handle
                        .transfer_leadership(
                            LeadershipTransfer {
                                target: MemberId::new(destination as u64 + 1)?,
                                expected_term: status.term,
                                expected_revision: status.membership_revision,
                            },
                            TIMEOUT,
                        )
                        .await?;
                    cellule::asyncrt::timeout(TIMEOUT, gates[4].dropped.notified()).await.context("RPC gate 4 dropped")?;
                    gates[4].release.notify_one();
                    Ok::<_, anyhow::Error>((destination, first.version))
                },
            );
            ensure!(interrupted.is_err() && gates[4].resumed.load(Ordering::Acquire) == 0);
            let (destination, preserved) = moved?;
            let recovered = cluster.hosts[destination].cell(current.history().clone())?;
            check_rpc_read(&recovered, 220, &preserved, json!([165, 4])).await?;
            let factories = calls.load(Ordering::Acquire);
            ensure!(recovered
                .command(&sequence, interrupted_input, options(223)?)
                .await
                .is_err());
            ensure!(calls.load(Ordering::Acquire) == factories);
            check_rpc_read(&recovered, 219, &preserved, json!([165, 4])).await?;
            let next = recovered.command(&update, br#"{"delta":0}"#.to_vec(), CommandOptions {
                id: CommandId::new(ClientId::new([223; 16])?, 2)?, ..options(223)?
            }).await?;
            ensure!(next.result == b"165");
            check_rpc_read(&recovered, 217, &next.version, json!([165, 5])).await?;
            let factories = calls.load(Ordering::Acquire);
            ensure!(recovered.command(&sequence, serde_json::to_vec(&json!({"delta":100,"gate":4,"after":1000}))?, options(223)?).await.is_err());
            ensure!(calls.load(Ordering::Acquire) == factories);
            check_rpc_read(&recovered, 216, &next.version, json!([165, 5])).await?;

            // Admission is owned before this response future is returned.
            // Dropping it cannot cancel the node's root or final receipt.
            let lost_options = options(218)?;
            let lost_input = br#"{"delta":1}"#.to_vec();
            drop(recovered.command(&update, lost_input.clone(), lost_options.clone()));
            let request = CellReceiptRequest {
                id: lost_options.id, contract: update.clone(), input: lost_input.clone(), durability: Durability::Quorum,
            };
            let completed = cellule::asyncrt::timeout(TIMEOUT, async {
                loop {
                    match recovered.receipt(request.clone(), TIMEOUT).await {
                        Ok(proof) if proof.receipt().is_some() => break Ok::<_, anyhow::Error>(proof),
                        Ok(_) => (),
                        Err(error) if matches!(dispatch_fault(&error), Some(DispatchFault::Execution(ExecutionError::Uncertain) | DispatchFault::Runtime(RuntimeError::NotReady | RuntimeError::NotLeader | RuntimeError::Overloaded))) => (),
                        Err(error) => return Err(error.into()),
                    }
                    cellule::asyncrt::sleep(Duration::from_millis(20)).await;
                }
            }).await??;
            ensure!(completed.receipt().context("unpolled RPC receipt")?.result() == b"166");
            ensure!(calls.load(Ordering::Acquire) == factories);
            let replay_deadline = cellule::asyncrt::mono_ms()
                .checked_add(u64::try_from(TIMEOUT.as_millis())?)
                .context("unpolled RPC replay deadline")?;
            let replay = cellule::asyncrt::timeout(TIMEOUT, async {
                // A committed receipt does not prove the original private SQL
                // producer has physically closed. Wait for this fixture's RF3
                // cell leases, within the same replay window, before readmitting
                // the exact ID. Retained receipt buffers need not be released.
                let mut owner_waits = 0;
                loop {
                    let mut active = 0;
                    for host in &cluster.hosts {
                        active += RaftCellsOperator::new(host).resource_usage().sql.context("RPC producer observations")?.active_cells;
                    }
                    if active == 0 { break; }
                    owner_waits += 1;
                    cellule::asyncrt::sleep(Duration::from_millis(20)).await;
                }
                eprintln!("unpolled RPC replay id={:?}: physical cell owners drained, waits={owner_waits}", lost_options.id);
                loop {
                    let remaining = replay_deadline.checked_sub(cellule::asyncrt::mono_ms())
                        .filter(|remaining| *remaining != 0).context("original RPC replay window expired")?;
                    let mut selected = lost_options.clone();
                    selected.timeout = Duration::from_millis(remaining);
                    match recovered.command(&update, lost_input.clone(), selected).await {
                        Ok(receipt) => break Ok::<_, anyhow::Error>(receipt),
                        Err(error) if error.cause.refusal() == Some(&CommandFailure::Overloaded) => (),
                        Err(error) => return Err(error.into()),
                    }
                    cellule::asyncrt::sleep(Duration::from_millis(20)).await;
                }
            }).await??;
            ensure!(replay.result == b"166" && replay.version == completed.observation().version);
            ensure!(calls.load(Ordering::Acquire) == factories);
            check_rpc_read(&recovered, 215, &replay.version, json!([166, 5])).await?;

            // Explicit sync publishes preceding SQL/KV before the response.
            // S3 additionally requires the same exact checkpoint archive proof.
            let sync = recovered.contract("Sync")?;
            let sync_input = serde_json::to_vec(&json!({"delta":10,"gate":5,"after":20,"ordered":true}))?;
            let strong = CommandOptions { durability: Durability::S3, ..multiple(209)? };
            let (synced, first) = tokio::join!(
                recovered.command(&sync, sync_input.clone(), strong.clone()),
                async {
                    cellule::asyncrt::timeout(TIMEOUT, gates[5].entered.notified()).await.context("RPC gate 5 entered")?;
                    let observed = recovered.query(
                        ProposalId::new([208; 16])?, &recovered.contract("Get")?, Vec::new(),
                        QueryOptions::default(),
                    ).await?;
                    ensure!(serde_json::from_slice::<serde_json::Value>(&observed.result)? == json!([176,5]));
                    ensure!(observed.version.sequence.get() == replay.version.sequence.get() + 2);
                    gates[5].release.notify_one();
                    Ok::<_, anyhow::Error>(observed.version)
                },
            );
            let synced = synced.context("awaited S3 sync command")?;
            let first = first.context("awaited S3 sync observer")?;
            ensure!(synced.result == b"196" && synced.durability == Durability::S3);
            ensure!(synced.version.sequence.get() == first.sequence.get() + 1);
            let factories = calls.load(Ordering::Acquire);
            let same = recovered.command(&sync, sync_input, strong).await?;
            ensure!(
                same.result == synced.result && same.version == synced.version,
                "same-ID S3 sync returned {same:?}; the original returned {synced:?}"
            );
            ensure!(calls.load(Ordering::Acquire) == factories);

            let rejected_input = serde_json::to_vec(&json!({"delta":100,"after":1000,"reject":true}))?;
            ensure!(recovered.command(&sync, rejected_input.clone(), multiple(207)?).await.is_err());
            let preserved = recovered.query(
                ProposalId::new([206; 16])?, &recovered.contract("Get")?, Vec::new(), QueryOptions::default(),
            ).await?;
            ensure!(serde_json::from_slice::<serde_json::Value>(&preserved.result)? == json!([296,5]));
            ensure!(preserved.version.sequence.get() == synced.version.sequence.get() + 1);
            let factories = calls.load(Ordering::Acquire);
            ensure!(recovered.command(&sync, rejected_input, multiple(207)?).await.is_err());
            ensure!(calls.load(Ordering::Acquire) == factories);

            // A dropped, never-polled sync future still owns its queued commit.
            // Observe that commit, then revoke leadership before the handler resumes.
            let lost_input = serde_json::to_vec(&json!({"delta":100,"gate":6,"after":1000,"detached":true}))?;
            let (lost, moved) = tokio::join!(
                recovered.command(&sync, lost_input.clone(), multiple(205)?),
                async {
                    cellule::asyncrt::timeout(TIMEOUT, gates[6].entered.notified()).await.context("RPC gate 6 entered")?;
                    let committed = cellule::asyncrt::timeout(TIMEOUT, async {
                        loop {
                            let observed = recovered.query(
                                ProposalId::new([204; 16])?, &recovered.contract("Get")?, Vec::new(), QueryOptions::default(),
                            ).await?;
                            if serde_json::from_slice::<serde_json::Value>(&observed.result)? == json!([396,6]) {
                                break Ok::<_, anyhow::Error>(observed.version);
                            }
                            cellule::asyncrt::sleep(Duration::from_millis(20)).await;
                        }
                    }).await??;
                    ensure!(committed.sequence.get() == preserved.version.sequence.get() + 1);
                    let pending = recovered.receipt(CellReceiptRequest {
                        id: multiple(205)?.id, contract: sync.clone(), input: lost_input.clone(), durability: Durability::Quorum,
                    }, TIMEOUT).await;
                    ensure!(matches!(pending, Err(error) if error.is_uncertain()));
                    let handle = RaftCellsOperator::new(&cluster.hosts[destination]).group(group)?;
                    let status = handle.replication_status(TIMEOUT).await?;
                    let successor = (destination + 1) % 3;
                    handle.transfer_leadership(LeadershipTransfer {
                        target: MemberId::new(successor as u64 + 1)?, expected_term: status.term,
                        expected_revision: status.membership_revision,
                    }, TIMEOUT).await?;
                    cellule::asyncrt::timeout(TIMEOUT, gates[6].dropped.notified()).await.context("RPC gate 6 dropped")?;
                    gates[6].release.notify_one();
                    Ok::<_, anyhow::Error>((successor, committed))
                },
            );
            ensure!(lost.is_err() && gates[6].resumed.load(Ordering::Acquire) == 0);
            let (successor, committed) = moved?;
            let final_cell = cluster.hosts[successor].cell(recovered.history().clone())?;
            check_rpc_read(&final_cell, 203, &committed, json!([396,6])).await?;
            let factories = calls.load(Ordering::Acquire);
            ensure!(final_cell.command(&sync, lost_input, multiple(205)?).await.is_err());
            ensure!(calls.load(Ordering::Acquire) == factories);
            check_rpc_read(&final_cell, 202, &committed, json!([396,6])).await?;
            Ok::<_, anyhow::Error>(())
        })
        .await
        .context("Raft RPC execution domain")
        .and_then(std::convert::identity);
    if work.is_err() {
        managed_fixture::diagnostics::record(&cluster, "ordinary-cell-rpc").await;
    }
    let joined =
        managed_fixture::close_group_nodes(std::mem::take(&mut cluster.nodes), &cluster.hosts)
            .await;
    if work.is_err() || joined.is_err() {
        for root in std::mem::take(&mut cluster.roots) {
            eprintln!("retained ordinary cell RPC disk: {}", root.keep().display());
        }
    }
    cluster.fixtures[0].domain.shutdown().await;
    work?;
    joined
}

async fn check_rpc_read(
    cell: &RaftCellHandle,
    proposal: u8,
    version: &CellVersion,
    expected: serde_json::Value,
) -> Result<()> {
    let observed = cell
        .query(
            ProposalId::new([proposal; 16])?,
            &cell.contract("Get")?,
            Vec::new(),
            QueryOptions::default(),
        )
        .await?;
    ensure!(&observed.version == version);
    ensure!(serde_json::from_slice::<serde_json::Value>(&observed.result)? == expected);
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_json_rpc_uses_raft_owned_context() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(run_native_cell_rpc(
            rooted,
            Arc::new(catalog_fault::Store::default()),
        ))
        .await
        .with_context(|| format!("ordinary Raft RPC extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_ordinary_json_rpc_uses_raft_owned_context() -> Result<()> {
    for rooted in [false, true] {
        let store = Arc::new(catalog_fault::Store::around(rustfs::store(
            "ordinary-primitives",
            rooted,
        )?));
        Box::pin(run_native_cell_rpc(rooted, store))
            .await
            .with_context(|| format!("ordinary Raft RPC RustFS extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn materialized_cached_conflict_preserves_private_writer_capacity() -> Result<()> {
    Box::pin(activations::known_conflict(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rooted_cached_conflict_preserves_private_writer_capacity() -> Result<()> {
    Box::pin(activations::known_conflict(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_cell_activation_cache_is_bounded_and_fenced() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(activations::run(
            rooted,
            Arc::new(catalog_fault::Store::default()),
        ))
        .await
        .with_context(|| format!("activation cache extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_ordinary_cell_activation_cache_is_bounded_and_fenced() -> Result<()> {
    for rooted in [false, true] {
        let store = Arc::new(catalog_fault::Store::around(rustfs::store(
            "ordinary-activations",
            rooted,
        )?));
        Box::pin(activations::run(rooted, store))
            .await
            .with_context(|| format!("activation cache RustFS extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_cell_rpcs_interleave_between_proven_roots() -> Result<()> {
    for rooted in [false, true] {
        for durability in [Durability::Quorum, Durability::S3] {
            Box::pin(interleaving::run(
                rooted,
                durability,
                Arc::new(catalog_fault::Store::default()),
            ))
            .await
            .with_context(|| format!("interleaving extents={rooted} durability={durability:?}"))?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ready_cell_work_passes_a_blocked_same_cell_resume() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(resume_progress::run(
            rooted,
            Arc::new(catalog_fault::Store::default()),
        ))
        .await
        .with_context(|| format!("resume progress extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_ready_cell_work_passes_a_blocked_same_cell_resume() -> Result<()> {
    for rooted in [false, true] {
        let store = Arc::new(catalog_fault::Store::around(rustfs::store(
            "resume-progress",
            rooted,
        )?));
        Box::pin(resume_progress::run(rooted, store))
            .await
            .with_context(|| format!("RustFS resume progress extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn proven_rpc_continuation_does_not_wait_for_unrelated_group_apply() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(rpc_progress::run(
            rooted,
            Arc::new(catalog_fault::Store::default()),
        ))
        .await
        .with_context(|| format!("RPC progress extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn new_rpc_preparation_overlaps_unrelated_group_apply() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(rpc_progress::preparation(
            rooted,
            Arc::new(catalog_fault::Store::default()),
        ))
        .await
        .with_context(|| format!("RPC preparation progress extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_sql_worker_prepares_during_materialized_group_apply() -> Result<()> {
    Box::pin(rpc_progress::preparation_one_worker(
        false,
        Arc::new(catalog_fault::Store::default()),
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_sql_worker_prepares_during_extent_group_apply() -> Result<()> {
    Box::pin(rpc_progress::preparation_one_worker(
        true,
        Arc::new(catalog_fault::Store::default()),
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_one_sql_worker_prepares_during_group_apply() -> Result<()> {
    for rooted in [false, true] {
        let store = Arc::new(catalog_fault::Store::around(rustfs::store(
            "one-worker-apply-progress",
            rooted,
        )?));
        Box::pin(rpc_progress::preparation_one_worker(rooted, store)).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_new_rpc_preparation_overlaps_unrelated_group_apply() -> Result<()> {
    for rooted in [false, true] {
        let store = Arc::new(catalog_fault::Store::around(rustfs::store(
            "rpc-preparation-progress",
            rooted,
        )?));
        Box::pin(rpc_progress::preparation(rooted, store))
            .await
            .with_context(|| format!("RustFS RPC preparation progress extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn applied_rpc_checkpoint_does_not_wait_for_unrelated_group_apply() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(rpc_progress::checkpoint(
            rooted,
            Arc::new(catalog_fault::Store::default()),
        ))
        .await
        .with_context(|| format!("RPC checkpoint progress extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_applied_rpc_checkpoint_does_not_wait_for_unrelated_group_apply() -> Result<()> {
    for rooted in [false, true] {
        let store = Arc::new(catalog_fault::Store::around(rustfs::store(
            "rpc-checkpoint-progress",
            rooted,
        )?));
        Box::pin(rpc_progress::checkpoint(rooted, store))
            .await
            .with_context(|| format!("RustFS RPC checkpoint progress extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_proven_rpc_continuation_does_not_wait_for_unrelated_group_apply() -> Result<()> {
    for rooted in [false, true] {
        let store = Arc::new(catalog_fault::Store::around(rustfs::store(
            "rpc-progress",
            rooted,
        )?));
        Box::pin(rpc_progress::run(rooted, store))
            .await
            .with_context(|| format!("RustFS RPC progress extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_ordinary_cell_rpcs_interleave_between_proven_roots() -> Result<()> {
    for rooted in [false, true] {
        for durability in [Durability::Quorum, Durability::S3] {
            let store = Arc::new(catalog_fault::Store::around(rustfs::store(
                if durability == Durability::S3 {
                    "ordinary-interleaving-s3"
                } else {
                    "ordinary-interleaving-quorum"
                },
                rooted,
            )?));
            Box::pin(interleaving::run(rooted, durability, store))
                .await
                .with_context(|| {
                    format!("RustFS interleaving extents={rooted} durability={durability:?}")
                })?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_cell_sdk_dispatch_requires_source_proof() -> Result<()> {
    for rooted in [false, true] {
        for durability in [Durability::Quorum, Durability::S3] {
            Box::pin(dispatch::run(
                rooted,
                durability,
                Arc::new(catalog_fault::Store::default()),
            ))
            .await
            .with_context(|| format!("SDK dispatch extents={rooted} durability={durability:?}"))?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn existing_named_binding_joins_before_enrollment_admission() -> Result<()> {
    Box::pin(binding_enrollment::qualify(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_existing_named_binding_joins_before_enrollment_admission() -> Result<()> {
    Box::pin(binding_enrollment::qualify(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn binding_receipt_bookkeeping_reuses_proven_quorum_reads() -> Result<()> {
    Box::pin(binding_reads::qualify(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_binding_receipt_bookkeeping_reuses_proven_quorum_reads() -> Result<()> {
    Box::pin(binding_reads::qualify(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_ordinary_cell_sdk_dispatch_requires_source_proof() -> Result<()> {
    for rooted in [false, true] {
        for durability in [Durability::Quorum, Durability::S3] {
            let store = Arc::new(catalog_fault::Store::around(rustfs::store(
                if durability == Durability::S3 {
                    "ordinary-dispatch-s3"
                } else {
                    "ordinary-dispatch-quorum"
                },
                rooted,
            )?));
            Box::pin(dispatch::run(rooted, durability, store))
                .await
                .with_context(|| {
                    format!("RustFS SDK dispatch extents={rooted} durability={durability:?}")
                })?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_name_discovery_uses_ready_physical_peers() -> Result<()> {
    for rooted in [false, true] {
        for durability in [Durability::Quorum, Durability::S3] {
            Box::pin(name_fallback::run(
                rooted,
                durability,
                Arc::new(catalog_fault::Store::default()),
            ))
            .await?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_name_discovery_uses_ready_physical_peers() -> Result<()> {
    for rooted in [false, true] {
        for durability in [Durability::Quorum, Durability::S3] {
            let store = Arc::new(catalog_fault::Store::around(rustfs::store(
                &format!("name-fallback-{durability:?}"),
                rooted,
            )?));
            Box::pin(name_fallback::run(rooted, durability, store)).await?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_cell_sdk_resolves_current_histories() -> Result<()> {
    for rooted in [false, true] {
        for durability in [Durability::Quorum, Durability::S3] {
            Box::pin(names::run(
                rooted,
                durability,
                Arc::new(catalog_fault::Store::default()),
            ))
            .await
            .with_context(|| {
                format!("name discovery extents={rooted} durability={durability:?}")
            })?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_ordinary_cell_sdk_resolves_current_histories() -> Result<()> {
    for rooted in [false, true] {
        for durability in [Durability::Quorum, Durability::S3] {
            let store = Arc::new(catalog_fault::Store::around(rustfs::store(
                if durability == Durability::S3 {
                    "ordinary-names-s3"
                } else {
                    "ordinary-names-quorum"
                },
                rooted,
            )?));
            Box::pin(names::run(rooted, durability, store))
                .await
                .with_context(|| {
                    format!("RustFS name discovery extents={rooted} durability={durability:?}")
                })?;
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_storage_reads_and_writes_exact_cell_versions() -> Result<()> {
    for rooted in [false, true] {
        let store = Arc::new(catalog_fault::Store::around(rustfs::store(
            "storage-keyset",
            rooted,
        )?));
        Box::pin(run(rooted, store))
            .await
            .with_context(|| format!("RustFS Storage bridge extents={rooted}"))?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_named_cell_bindings_use_shared_group_quorum() -> Result<()> {
    Box::pin(bindings::qualify(false)).await
}

#[test]
fn provider_binding_declarations_are_bounded_and_schema_bound() -> Result<()> {
    provider_bindings::declarations()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provider_binding_journals_use_shared_quorum() -> Result<()> {
    provider_bindings::qualify(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provider_execution_claims_fence_restarted_owners() -> Result<()> {
    provider_bindings::qualify_execution_fencing(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS and an explicitly owned Docker socket/image"]
async fn rustfs_docker_provider_execution_claims_stop_old_processes() -> Result<()> {
    provider_bindings::qualify_execution_fencing(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provider_journals_keep_checkpoint_and_caller_input_limits_separate() -> Result<()> {
    provider_bindings::qualify_small_input().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_provider_binding_journals_use_shared_quorum() -> Result<()> {
    provider_bindings::qualify(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provider_effects_reuse_only_unchanged_invocation_checkpoints() -> Result<()> {
    provider_bindings::qualify_checkpoint_proof(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_provider_effects_reuse_only_unchanged_invocation_checkpoints() -> Result<()> {
    provider_bindings::qualify_checkpoint_proof(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provider_supervision_recovers_without_application_requests() -> Result<()> {
    provider_supervision::qualify(false).await
}

#[test]
fn fenced_maintenance_registration_binds_the_namespace_contract() -> Result<()> {
    fenced_maintenance::contracts()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fenced_provider_maintenance_recovers_without_application_requests() -> Result<()> {
    fenced_maintenance::qualify(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic only: materialized S3 fenced maintenance settlement"]
async fn trace_fenced_maintenance_s3_settlement() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("cellule::raft::checkpoint=debug,cellule::raft::cell_reconciliation=trace,cellule::raft::sql_publish=trace,cellule::raft::execution_readiness=debug,cellule::raft::resource_read=debug,cellule::raft::provider_qualification=debug")
        .with_ansi(false)
        .try_init()
        .map_err(|error| anyhow::anyhow!("initialize fenced maintenance diagnostic: {error}"))?;
    fenced_maintenance::trace(false, false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic only: extent S3 fenced maintenance read settlement"]
async fn trace_extent_fenced_maintenance_s3_settlement() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("cellule::raft::checkpoint=debug,cellule::raft::cell_reconciliation=trace,cellule::raft::sql_publish=trace,cellule::raft::execution_readiness=debug,cellule::raft::resource_read=debug,cellule::raft::provider_qualification=debug")
        .with_ansi(false)
        .try_init()
        .map_err(|error| anyhow::anyhow!("initialize extent maintenance diagnostic: {error}"))?;
    fenced_maintenance::trace(true, false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic only: real RustFS/Docker materialized S3 Create settlement"]
async fn trace_rustfs_docker_fenced_maintenance_s3_settlement() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("cellule::raft::checkpoint=debug,cellule::raft::cell_reconciliation=trace,cellule::raft::sql_publish=trace,cellule::raft::execution_readiness=debug,cellule::raft::resource_read=debug,cellule::raft::provider_qualification=debug")
        .with_ansi(false)
        .try_init()
        .map_err(|error| anyhow::anyhow!("initialize real provider maintenance diagnostic: {error}"))?;
    fenced_maintenance::trace(false, true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS and an explicitly owned Docker socket/image"]
async fn rustfs_docker_fenced_maintenance_recovers_without_application_requests() -> Result<()> {
    fenced_maintenance::qualify(true, true).await
}

#[test]
fn provider_supervision_policies_bind_the_namespace_contract() -> Result<()> {
    provider_supervision::contracts()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic only: unchanged provider supervision with settlement tracing"]
async fn trace_provider_supervision_command_settlement() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("cellule::raft::checkpoint=debug,cellule::raft::cell_reconciliation=trace,cellule::raft::sql_publish=trace,cellule::raft::execution_readiness=debug,cellule::raft::resource_read=debug,cellule::raft::provider_qualification=debug")
        .with_test_writer()
        .try_init()
        .map_err(|error| anyhow::anyhow!("initialize supervision diagnostic logging: {error}"))?;
    provider_supervision::qualify(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS; diagnostic settlement tracing only"]
async fn trace_rustfs_provider_supervision_command_settlement() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("cellule::raft::checkpoint=debug,cellule::raft::cell_reconciliation=trace,cellule::raft::sql_publish=trace,cellule::raft::execution_readiness=debug,cellule::raft::resource_read=debug,cellule::raft::provider_qualification=debug")
        .with_test_writer()
        .try_init()
        .map_err(|error| anyhow::anyhow!("initialize supervision diagnostic logging: {error}"))?;
    provider_supervision::qualify(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_provider_supervision_recovers_without_application_requests() -> Result<()> {
    provider_supervision::qualify(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_ordinary_named_cell_bindings_use_shared_group_quorum() -> Result<()> {
    Box::pin(bindings::qualify(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic: complete RustFS named-binding case with proof phases"]
async fn rustfs_trace_named_binding_publication() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter("cellule::raft::sql_ingress=debug,cellule::raft::enrollment=debug,cellule::raft::binding=debug,cellule::raft::checkpoint=debug,cellule::raft::sql_publish=trace,cellule::raft::group_archive=debug,cellule::raft::cell_groups::controller::effects=debug")
        .with_test_writer()
        .try_init()
        .map_err(|error| anyhow::anyhow!("trace subscriber: {error}"))?;
    Box::pin(bindings::qualify(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic: requires owned RustFS and the stack-sampling driver"]
async fn rustfs_profile_materialized_named_bindings() -> Result<()> {
    Box::pin(binding_profile::run(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic: requires owned RustFS and the stack-sampling driver"]
async fn rustfs_profile_extent_named_bindings() -> Result<()> {
    Box::pin(binding_profile::run(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupted_named_bindings_recover_after_retained_restart() -> Result<()> {
    Box::pin(bindings::qualify_recovery(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_interrupted_named_bindings_recover_after_retained_restart() -> Result<()> {
    Box::pin(bindings::qualify_recovery(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "retained chained 20-second load control; not the independently admitted API contract"]
async fn chained_kv_contract_uses_one_original_parent_deadline() -> Result<()> {
    Box::pin(kv_bindings::qualify_chained(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated RustFS; retained chained 20-second load control"]
async fn rustfs_chained_kv_contract_uses_one_original_parent_deadline() -> Result<()> {
    Box::pin(kv_bindings::qualify_chained(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_kv_bindings_use_managed_shared_groups() -> Result<()> {
    Box::pin(kv_bindings::qualify(false, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn warm_kv_payloads_preserve_source_proof_and_cold_enrollment() -> Result<()> {
    Box::pin(kv_bindings::qualify_preparation()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS and the matching frozen CLI"]
async fn rustfs_cli_publishes_maximum_kv_value_with_original_deadline() -> Result<()> {
    Box::pin(kv_bindings::qualify_cli_publication()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fragmented_kv_payloads_progress_without_reopening_sqlite_per_chunk() -> Result<()> {
    Box::pin(kv_bindings::qualify_streaming()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_payload_reads_resume_after_outage_and_retained_restart() -> Result<()> {
    Box::pin(kv_bindings::qualify_payload_recovery(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_payload_survives_collection_and_replay_from_an_older_cut() -> Result<()> {
    Box::pin(kv_bindings::qualify_payload_archive(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_stream_intake_obeys_its_original_operation_deadline() -> Result<()> {
    Box::pin(kv_bindings::qualify_stream_deadline(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn primitive_operator_upload_obeys_the_original_deadline() -> Result<()> {
    Box::pin(kv_bindings::qualify_ingress_deadline(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_primitive_operator_upload_obeys_the_original_deadline() -> Result<()> {
    Box::pin(kv_bindings::qualify_ingress_deadline(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_kv_stream_intake_obeys_its_original_operation_deadline() -> Result<()> {
    Box::pin(kv_bindings::qualify_stream_deadline(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_kv_payload_reads_resume_after_outage_and_retained_restart() -> Result<()> {
    Box::pin(kv_bindings::qualify_payload_recovery(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_kv_payload_survives_collection_and_replay_from_an_older_cut() -> Result<()> {
    Box::pin(kv_bindings::qualify_payload_archive(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn axum_kv_bindings_use_managed_shared_groups() -> Result<()> {
    Box::pin(kv_bindings::qualify(false, true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_inline_reads_do_not_append_mutations() -> Result<()> {
    Box::pin(kv_bindings::qualify_inline_reads()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn kv_inline_reads_require_current_archive_and_quorum() -> Result<()> {
    Box::pin(kv_bindings::qualify_inline_read_boundaries()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_ordinary_kv_bindings_use_managed_shared_groups() -> Result<()> {
    Box::pin(kv_bindings::qualify(true, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_axum_kv_bindings_use_managed_shared_groups() -> Result<()> {
    Box::pin(kv_bindings::qualify(true, true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_sql_bindings_use_managed_shared_groups() -> Result<()> {
    Box::pin(sql_bindings::qualify(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_ordinary_sql_bindings_use_managed_shared_groups() -> Result<()> {
    Box::pin(sql_bindings::qualify(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn axum_sql_bindings_and_operators_use_managed_shared_groups() -> Result<()> {
    Box::pin(sql_bindings::qualify_axum(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS and the compiled SQL CLI"]
async fn rustfs_axum_sql_bindings_and_operators_use_managed_shared_groups() -> Result<()> {
    Box::pin(sql_bindings::qualify_axum(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_batch_claim_and_lease_share_one_proof_before_consumer_entry() -> Result<()> {
    Box::pin(queues::qualify_batch_proof(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit isolated real RustFS configuration"]
async fn rustfs_queue_batch_claim_and_lease_share_one_proof_before_consumer_entry() -> Result<()> {
    Box::pin(queues::qualify_batch_proof(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_queue_callbacks_use_shared_quorum() -> Result<()> {
    Box::pin(queues::qualify(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit isolated real RustFS configuration"]
async fn rustfs_ordinary_queue_callbacks_use_shared_quorum() -> Result<()> {
    Box::pin(queues::qualify(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires explicit isolated real RustFS configuration"]
async fn rustfs_ordinary_queue_axum_callbacks_use_shared_quorum() -> Result<()> {
    Box::pin(queues::qualify_axum()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn interrupted_sql_bindings_recover_without_replaying_business_calls() -> Result<()> {
    Box::pin(sql_bindings::qualify_recovery(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated local RustFS"]
async fn rustfs_interrupted_sql_bindings_recover_without_replaying_business_calls() -> Result<()> {
    Box::pin(sql_bindings::qualify_recovery(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sql_error_recovery_preserves_s3_extent_progress() -> Result<()> {
    Box::pin(sql_bindings::extent_error_progress()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_cross_deployment_faults_preserve_quorum() -> Result<()> {
    Box::pin(queues::qualify_faults(false, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn paused_queue_reclaims_purged_lease_after_leader_transfer() -> Result<()> {
    Box::pin(queues::qualify_paused_purge(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_paused_queue_reclaims_purged_lease_after_leader_transfer() -> Result<()> {
    Box::pin(queues::qualify_paused_purge(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_transfer_receipts_bind_payload_after_purge_and_restart() -> Result<()> {
    Box::pin(queues::qualify_transfer_identity(false, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_queue_transfer_receipts_bind_payload_after_purge_and_restart() -> Result<()> {
    Box::pin(queues::qualify_transfer_identity(true, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_axum_queue_transfer_receipts_bind_payload_after_purge_and_restart() -> Result<()> {
    Box::pin(queues::qualify_transfer_identity(true, true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_redrive_splits_batches_at_the_named_binding_limit() -> Result<()> {
    Box::pin(queues::qualify_bounded_redrive(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_queue_redrive_splits_batches_at_the_named_binding_limit() -> Result<()> {
    Box::pin(queues::qualify_bounded_redrive(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_transfer_receipt_expires_after_purge_without_traffic() -> Result<()> {
    Box::pin(queues::qualify_receipt_expiry(false, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_queue_transfer_receipt_expires_after_purge_without_traffic() -> Result<()> {
    Box::pin(queues::qualify_receipt_expiry(true, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_axum_queue_transfer_receipt_expires_after_purge_without_traffic() -> Result<()> {
    Box::pin(queues::qualify_receipt_expiry(true, true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_queue_cross_deployment_faults_preserve_quorum() -> Result<()> {
    Box::pin(queues::qualify_faults(true, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_queue_axum_cross_deployment_faults_preserve_quorum() -> Result<()> {
    Box::pin(queues::qualify_faults(true, true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_queue_long_callbacks_preserve_progress() -> Result<()> {
    Box::pin(queues::qualify_long(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_queue_load_preserves_acknowledged_messages() -> Result<()> {
    Box::pin(queues::qualify_load(true, 1)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_queue_four_in_flight_preserves_acknowledged_messages() -> Result<()> {
    Box::pin(queues::qualify_load(true, 2)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_long_callbacks_preserve_progress() -> Result<()> {
    Box::pin(queues::qualify_long(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_load_preserves_acknowledged_messages() -> Result<()> {
    Box::pin(queues::qualify_load(false, 1)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_operator_reads_preserve_auth_archive_and_fresh_quorum() -> Result<()> {
    Box::pin(queues::qualify_operator_read_boundaries()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_operator_reads_do_not_append_mutations() -> Result<()> {
    Box::pin(queues::qualify_operator_reads()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_mutations_commit_without_reading_their_command_stream() -> Result<()> {
    Box::pin(queues::qualify_stateless_sequence(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rooted_queue_mutations_commit_without_reading_their_command_stream() -> Result<()> {
    Box::pin(queues::qualify_stateless_sequence(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn owned_queue_callbacks_do_not_repeat_discovery_sql() -> Result<()> {
    Box::pin(queues::qualify_owned_callback_scans()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_four_in_flight_preserves_acknowledged_messages() -> Result<()> {
    Box::pin(queues::qualify_load(false, 2)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn materialized_queue_four_in_flight_preserves_acknowledged_messages() -> Result<()> {
    Box::pin(queues::qualify_load_mode(false, 2, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rooted_queue_four_in_flight_preserves_acknowledged_messages() -> Result<()> {
    Box::pin(queues::qualify_load_mode(false, 2, true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_materialized_queue_four_in_flight_preserves_acknowledged_messages() -> Result<()> {
    Box::pin(queues::qualify_load_mode(true, 2, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_rooted_queue_four_in_flight_preserves_acknowledged_messages() -> Result<()> {
    Box::pin(queues::qualify_load_mode(true, 2, true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn completed_checkpoints_advance_ready_reply_bridges() -> Result<()> {
    checkpoint_polls::qualify().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn prepared_checkpoints_replicate_before_unrelated_queued_sql() -> Result<()> {
    Box::pin(checkpoint_submit::qualify()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn checkpoint_proofs_advance_before_unrelated_queued_sql() -> Result<()> {
    Box::pin(checkpoint_proof::qualify()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn private_cleanup_releases_the_single_sql_worker() -> Result<()> {
    Box::pin(private_cleanup::qualify()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn private_cleanup_waiter_deadline_retains_physical_custody() -> Result<()> {
    Box::pin(private_cleanup::qualify_cancel()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn private_cleanup_io_failure_retains_committed_outcome() -> Result<()> {
    Box::pin(private_cleanup::qualify_failure()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_extent_load_preserves_acknowledged_messages() -> Result<()> {
    Box::pin(queues::qualify_extent_load(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_queue_extent_load_preserves_acknowledged_messages() -> Result<()> {
    Box::pin(queues::qualify_extent_load(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sdk_queue_metrics_preserve_target_versions_and_independent_minimums() -> Result<()> {
    Box::pin(queues::qualify_sdk_metadata(false, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_sdk_queue_metrics_preserve_target_versions_and_independent_minimums() -> Result<()>
{
    Box::pin(queues::qualify_sdk_metadata(true, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_axum_sdk_queue_metrics_preserve_target_versions_and_independent_minimums(
) -> Result<()> {
    Box::pin(queues::qualify_sdk_metadata(true, true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cold_queue_operator_reads_use_enrollment_without_an_ingress_command() -> Result<()> {
    Box::pin(queues::qualify_cold_metadata(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_cold_queue_operator_reads_use_enrollment_without_an_ingress_command() -> Result<()>
{
    Box::pin(queues::qualify_cold_metadata(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_operator_reads_preserve_versions_and_require_quorum() -> Result<()> {
    Box::pin(queues::qualify_metadata_reads(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_queue_operator_reads_preserve_versions_and_require_quorum() -> Result<()> {
    Box::pin(queues::qualify_metadata_reads(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn queue_operator_reads_require_selected_s3_coverage_after_bare_enrollment() -> Result<()> {
    Box::pin(queues::qualify_metadata_s3(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_queue_operator_reads_require_selected_s3_coverage_after_bare_enrollment(
) -> Result<()> {
    Box::pin(queues::qualify_metadata_s3(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn committed_event_ack_survives_interrupted_quorum_parent() -> Result<()> {
    event_streams::qualify_ack_recovery(false, Durability::Quorum).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn committed_event_ack_survives_interrupted_s3_parent() -> Result<()> {
    event_streams::qualify_ack_recovery(false, Durability::S3).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_committed_event_ack_survives_interrupted_quorum_parent() -> Result<()> {
    event_streams::qualify_ack_recovery(true, Durability::Quorum).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_committed_event_ack_survives_interrupted_s3_parent() -> Result<()> {
    event_streams::qualify_ack_recovery(true, Durability::S3).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic only; exact extent/S3 checkpoint recovery, not the full gate"]
async fn rustfs_trace_interrupted_s3_binding_settlement() -> Result<()> {
    live_binding_recovery::trace_checkpoint_s3().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[cfg(feature = "qualification-sql-reply-loss")]
async fn binding_settlement_recovers_after_lost_s3_output() -> Result<()> {
    live_binding_recovery::lost_settlement(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
#[cfg(feature = "qualification-sql-reply-loss")]
async fn rustfs_binding_settlement_recovers_after_lost_s3_output() -> Result<()> {
    live_binding_recovery::lost_settlement(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn provider_sessions_retain_existing_fenced_lifecycle_admission() -> Result<()> {
    fenced_maintenance::qualify_sessions(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS and an explicitly owned Docker socket/image"]
async fn rustfs_docker_provider_sessions_retain_existing_fenced_lifecycle_admission() -> Result<()>
{
    fenced_maintenance::qualify_sessions(true, true).await
}

#[path = "support/cell_group_controller_provider.rs"]
mod controller_provider;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_container_uses_shared_group_fences_and_owned_invocation_entry() -> Result<()> {
    controller_provider::qualify_native_container(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_container_preserves_original_quorum_and_s3_source_admission() -> Result<()> {
    controller_provider::qualify_native_container(false, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_container_replacement_preserves_original_deletion_and_deadline() -> Result<()> {
    controller_provider::qualify_native_restart(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn native_container_replacement_requires_retirement_durability() -> Result<()> {
    controller_provider::qualify_native_restart(false, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_native_container_replacement_preserves_original_deletion_and_deadline() -> Result<()>
{
    controller_provider::qualify_native_restart(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_native_container_replacement_requires_retirement_durability() -> Result<()> {
    controller_provider::qualify_native_restart(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_native_container_uses_shared_group_fences_and_owned_invocation_entry() -> Result<()>
{
    controller_provider::qualify_native_container(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_native_container_preserves_original_quorum_and_s3_source_admission() -> Result<()> {
    controller_provider::qualify_native_container(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_provider_sessions_preserve_shared_group_durability() -> Result<()> {
    controller_provider::qualify(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_provider_recovers_without_replaying_compute() -> Result<()> {
    controller_provider::qualify(false, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_retirement_confirmation_survives_lost_s3_proof() -> Result<()> {
    controller_provider::qualify_retirement_confirmation(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_retirement_confirmation_survives_lost_s3_proof() -> Result<()> {
    controller_provider::qualify_retirement_confirmation(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_retirement_confirmation_waits_for_independent_fence() -> Result<()> {
    controller_provider::qualify_retirement_order(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_retirement_confirmation_waits_for_independent_fence() -> Result<()> {
    controller_provider::qualify_retirement_order(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_provider_sessions_preserve_shared_group_durability() -> Result<()> {
    controller_provider::qualify(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_provider_recovers_without_replaying_compute() -> Result<()> {
    controller_provider::qualify(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_provider_expiry_seals_unsubmitted_creates() -> Result<()> {
    controller_provider::qualify_expiry(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_provider_expiry_seals_unsubmitted_creates() -> Result<()> {
    controller_provider::qualify_expiry(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_provider_recovers_live_write_without_replay() -> Result<()> {
    controller_provider::qualify_data_recovery(false, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_provider_reconciles_live_exec_before_destroy() -> Result<()> {
    controller_provider::qualify_data_recovery(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_provider_recovers_live_write_without_replay() -> Result<()> {
    controller_provider::qualify_data_recovery(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_provider_reconciles_live_exec_before_destroy() -> Result<()> {
    controller_provider::qualify_data_recovery(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_lifecycle_wait_reuses_unchanged_command_proof() -> Result<()> {
    controller_provider::qualify_lifecycle_wait(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_lifecycle_wait_proves_dirty_work_before_parking() -> Result<()> {
    controller_provider::qualify_lifecycle_wait(false, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_lifecycle_wait_reuses_unchanged_command_proof() -> Result<()> {
    controller_provider::qualify_lifecycle_wait(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_lifecycle_wait_proves_dirty_work_before_parking() -> Result<()> {
    controller_provider::qualify_lifecycle_wait(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_routine_inspection_yields_after_fencing_to_foreground() -> Result<()> {
    controller_provider::qualify_inspection_handoff(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_routine_inspection_yields_after_overlapping_s3_checkpoint() -> Result<()> {
    controller_provider::qualify_inspection_archive_overlap(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_routine_inspection_yields_after_overlapping_s3_checkpoint() -> Result<()>
{
    controller_provider::qualify_inspection_archive_overlap(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_routine_inspection_yields_after_fencing_to_foreground() -> Result<()> {
    controller_provider::qualify_inspection_handoff(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic only: original extent/S3 provider Create latency"]
async fn profile_extent_s3_controller_provider_create() -> Result<()> {
    controller_provider::profile_extent_create(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic only: original extent/S3 Create with isolated real RustFS"]
async fn profile_rustfs_extent_s3_controller_provider_create() -> Result<()> {
    controller_provider::profile_extent_create(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_maintenance_finishes_intent_without_delete_receipt() -> Result<()> {
    controller_provider::qualify_delete_intent(false, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_maintenance_finishes_intent_without_delete_receipt() -> Result<()> {
    controller_provider::qualify_delete_intent(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_reconciliation_finishes_intent_without_delete_receipt() -> Result<()> {
    controller_provider::qualify_delete_intent(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_reconciliation_finishes_intent_without_delete_receipt() -> Result<()> {
    controller_provider::qualify_delete_intent(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_remote_sdk_uses_mutual_tls_for_data_and_deletion_recovery() -> Result<()> {
    controller_provider::qualify_remote(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_remote_sdk_uses_mutual_tls_for_data_and_deletion_recovery() -> Result<()>
{
    controller_provider::qualify_remote(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_admission_batches_business_intent_and_fence_proof() -> Result<()> {
    controller_provider::qualify_admission(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn controller_prepared_admission_preserves_quorum_and_s3_archive_gates() -> Result<()> {
    controller_provider::qualify_admission(false, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_admission_batches_business_intent_and_fence_proof() -> Result<()> {
    controller_provider::qualify_admission(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_controller_prepared_admission_preserves_quorum_and_s3_archive_gates() -> Result<()>
{
    controller_provider::qualify_admission(true, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rooted_workspace_preparation_preserves_quorum_sql_progress() -> Result<()> {
    Box::pin(private_workspace::qualify(Durability::Quorum)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rooted_workspace_preparation_preserves_s3_sql_progress() -> Result<()> {
    Box::pin(private_workspace::qualify(Durability::S3)).await
}

#[path = "support/cell_group_egress_rpc.rs"]
mod egress_rpc;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_http_services_and_generated_rpc_use_shared_quorum() -> Result<()> {
    egress_rpc::qualify(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_ordinary_http_services_and_generated_rpc_use_shared_quorum() -> Result<()> {
    egress_rpc::qualify(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic only; not a replacement for the original four-profile gate"]
async fn trace_extent_s3_http_services_and_generated_rpc() -> Result<()> {
    egress_rpc::trace_extent_s3().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic only; preserves the original ordered four-profile cohort"]
async fn trace_four_profiles_http_services_and_generated_rpc() -> Result<()> {
    egress_rpc::trace_four_profiles().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic only; original four-profile real RustFS proof budget"]
async fn rustfs_trace_original_http_service_generated_rpc_budget() -> Result<()> {
    egress_rpc::trace::qualify(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic only; original four-profile memory-store proof budget"]
async fn trace_original_http_service_generated_rpc_budget() -> Result<()> {
    egress_rpc::trace::qualify(false).await
}

#[path = "support/cache_contract.rs"]
mod cache_contract;
#[path = "support/cell_group_cache.rs"]
mod cache_primitives;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_cache_and_response_bodies_use_shared_quorum() -> Result<()> {
    cache_primitives::qualify(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_ordinary_cache_and_response_bodies_use_shared_quorum() -> Result<()> {
    cache_primitives::qualify(true).await
}

#[path = "support/assets.rs"]
mod asset_fixture;
#[path = "support/cell_group_assets.rs"]
mod shared_assets;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ordinary_assets_use_shared_quorum_and_retained_receipts() -> Result<()> {
    shared_assets::qualify(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_ordinary_assets_use_shared_quorum_and_retained_receipts() -> Result<()> {
    shared_assets::qualify(true).await
}

#[path = "support/cell_group_auxiliary.rs"]
mod auxiliary;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_critical_sections_and_html_rewriting_hold_the_cell_writer() -> Result<()> {
    auxiliary::qualify(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_shared_critical_sections_and_html_rewriting_hold_the_cell_writer() -> Result<()> {
    auxiliary::qualify(true).await
}

#[path = "support/cell_group_streams.rs"]
mod streams;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_abort_timers_and_streams_stay_inside_their_invocation() -> Result<()> {
    streams::qualify(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_shared_abort_timers_and_streams_stay_inside_their_invocation() -> Result<()> {
    streams::qualify(true).await
}

#[path = "support/cell_group_loader.rs"]
mod worker_loader;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_worker_loads_and_calls_are_owned_io_of_the_activation() -> Result<()> {
    worker_loader::qualify(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_shared_worker_loads_and_calls_are_owned_io_of_the_activation() -> Result<()> {
    worker_loader::qualify(true).await
}

#[path = "support/cell_group_sockets.rs"]
mod sockets;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shared_tcp_sockets_belong_to_their_invocation_and_send_after_proof() -> Result<()> {
    sockets::qualify(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires isolated real RustFS"]
async fn rustfs_shared_tcp_sockets_belong_to_their_invocation_and_send_after_proof() -> Result<()> {
    sockets::qualify(true).await
}
