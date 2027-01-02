#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Qualify shared-group archives, effects and managed requests against local RustFS.

Uses only the recorded owned backend. Each invocation owns a new evidence
directory and remote prefix. Credentials are passed through the child environment,
never arguments or evidence. Positive acknowledgements require the explicit controller binding.
"""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import shutil
import subprocess
import time

from local import command
from store_probe import probe
from backend_control import BackendControl
from routing_endpoint_evidence import endpoint_observations
from routing_advice_evidence import advice_observations
from archive_owner_evidence import CASE as ARCHIVE_OWNER_CASE, observations as archive_owner_observations
from read_cohort_evidence import CASE as READ_COHORT_CASE, observations as read_cohort_observations
import named_service_evidence

ROOT = Path(__file__).resolve().parents[2]
TARGET = "native_cell_groups_archive_controller"
ARCHIVE_FAIRNESS_CASE = "rustfs_short_archived_groups_checkpoint_and_recover_independently"
KV_PAYLOAD_SUITE = "public-kv-payload-recovery"
KV_PAYLOAD_PROFILES = {
    "rustfs_kv_payload_reads_resume_after_outage_and_retained_restart":
        ("payload refusal and read recovery",),
    "rustfs_kv_payload_survives_collection_and_replay_from_an_older_cut":
        ("older payload archive minimum=Quorum", "older payload archive minimum=S3"),
}
NAMED_BINDING_CASES = {
    "rustfs_ordinary_named_cell_bindings_use_shared_group_quorum": False,
    "rustfs_interrupted_named_bindings_recover_after_retained_restart": True,
}
CASES = (
    "rustfs_quorum_continues_bounded_s3_outage",
    "rustfs_group_archive_requires_all_dependencies",
    "rustfs_group_reclaim_restart_keeps_history",
    "rustfs_archive_coverage_gates_local_compaction",
    ARCHIVE_FAIRNESS_CASE,
    "rustfs_s3_remote_outputs_preserve_durability_and_creation",
    "rustfs_s3_remote_deadlines_preserve_ambiguity_and_callbacks",
    "rustfs_s3_remote_slow_delivery_retains_proofs_and_bounds",
    "rustfs_controller_archive_publishes_stable_cuts",
    "rustfs_controller_archive_reconciles_exact_intent_and_joins_close",
    "rustfs_controller_archive_reservation_recovers_after_immutable_response_loss",
    "rustfs_s3_unrelated_publication_precedes_held_retirement",
    "rustfs_unproved_s3_responses_refuse",
    "rustfs_s3_commands_require_exact_archived_results",
    "rustfs_s3_replays_from_peer_archive_without_new_upload",
    "rustfs_follower_archiver_verifies_a_published_prefix_without_upload",
    "rustfs_follower_archiver_bootstraps_the_first_prefix",
    "rustfs_s3_command_deadlines_do_not_quarantine_committed_sql",
    "rustfs_s3_command_requires_the_sibling_archive_dependencies",
    "rustfs_s3_namespace_minimum_cannot_be_downgraded",
    "rustfs_s3_enrollment_requires_the_original_archived_creation",
    "rustfs_s3_enrollment_deadlines_preserve_resolved_ownership",
    "rustfs_s3_evicted_receipt_does_not_archive_unrelated_cells",
    "rustfs_s3_receipt_lookup_tracks_archived_observations",
    "rustfs_late_s3_receipt_reuses_completed_background_verification",
    "rustfs_s3_receipt_lookup_honors_namespace_and_stored_minimums",
    "rustfs_s3_receipt_lookup_preserves_typed_failures_and_result_admission",
    "rustfs_s3_receipt_lookup_deadlines_refund_read_admission",
)

SUITES = {
    "routing-read-cohorts": (
        "native_cell_groups_routing_optimization",
        (READ_COHORT_CASE,),
        "public fresh ReadIndex cohorts, late arrivals and physical image ownership",
        "Both image modes use separate complete and configuration fixtures with real RustFS. "
        "SDK/native HTTP/Axum reads retain original identities, five-second deadlines and "
        "the two-request bound. Actual persistence/apply holds distinguish prequeued, late "
        "and pending follower barriers; higher term and same-term membership cuts refuse "
        "without query callbacks. Cancellation retains physical image owners until joined. "
        "All four fixtures and their exact request, receipt and owner histories must complete. "
        "Constrained node-container cuts and complete RO/CG/OPT acceptance remain separate gates.",
    ),
    "archive-owners": (
        "native_cell_groups_archive",
        (ARCHIVE_OWNER_CASE,),
        "cancelled archive waiters retain actual physical checkpoint readers",
        "Both image modes hold a real filesystem image/extent read, drop the archive caller, "
        "advance all populated cells through Raft/apply and collect obsolete payloads. The physical "
        "reader retains source/archive admission and the old page/image bytes until it exits. "
        "After release, collection removes the old closure and a fresh upload independently verifies "
        "the live checkpoint. This is a host-native component boundary with real RustFS, not full "
        "RL-02/Fleet capacity settlement, constrained-voter or CG/OPT acceptance.",
    ),
    "routing-removed": (
        "native_cell_groups_routing_optimization",
        ("rustfs_removed_member_advice_cannot_grant_authority",),
        "current authenticated advice cannot restore an actually removed voter",
        "Six fresh SDK/nativeHTTP/Axum image configurations perform a real voter replacement using "
        "the existing eight-turn admission, settlement and physical-retirement proof. Handoff, receipt "
        "replay and a query on the new voter establish current client membership before a different "
        "still-current issuer then sends authenticated advice naming the removed member under the "
        "current configuration. One targeted membership repair preserves the range and the complete "
        "pre-admission non-commit proof, with no SQL/callback entry. Restored permission replays the "
        "same command once with exact S3 receipts. Original five-second windows, resource limits "
        "and native host ownership remain. Constrained Linux and full RO-03/CG/OPT acceptance stay open.",
    ),
    "routing-boot": (
        "native_cell_groups_routing_optimization",
        ("rustfs_superseded_boot_advice_cannot_change_route",),
        "a real issuer restart fences a held old-boot reply",
        "Fresh SDK, native HTTP and Axum fixtures in both image modes hold the final byte of an "
        "authenticated command reply while the issuer resumes retained storage under a new physical "
        "boot. Remote writes remain disabled during startup. Public inspection installs the current "
        "boot and a genuine owner query warms routing before release. The ledger records whether "
        "the old socket writes its tail or is fenced, then requires unchanged refusal/SQL/callback "
        "counts, original ambiguous identity, exact S3 recovery and one cached RPC for both the "
        "first recovery and replay. Original five-second windows remain; removed-member wire cuts, "
        "constrained voters and full RO-03/CG/OPT qualification remain open.",
    ),
    "routing-advice": (
        "native_cell_groups_routing_optimization",
        ("rustfs_wire_advice_preserves_admission", "rustfs_untrusted_tls_advice_cannot_grant_authority"),
        "faulty wire advice and untrusted TLS cannot authorize a command",
        "SDK, native HTTP and Axum in both image modes. Ten independently retained command/reply "
        "faults preserve original identities and inputs, no SQL/callback entry under revoked "
        "permission and once-only S3 replay. A separately rejected certificate cannot reach RPC "
        "decoding or become pre-admission proof; its cached trusted socket is joined first. "
        "The ledger requires all 60 wire observations and all six certificate observations. "
        "Keys and TLS exporters are excluded from evidence; retained authenticators are message tags. Original "
        "five-second windows and parent limits remain. Removed-member and superseded-boot wire "
        "cuts, constrained voters and full RO-03/CG/OPT acceptance remain separate gates.",
    ),
    "routing-endpoint": (
        "native_cell_groups_routing_optimization",
        ("rustfs_endpoint_refresh_keeps_membership", "rustfs_unrelated_follower_keeps_leader",
         "rustfs_read_first_refreshes_endpoint", "rustfs_unrelated_endpoint_keeps_inflight_reply"),
        "authenticated boot changes repair physical endpoints without membership or range repair",
        "Four public cases cover SDK, native HTTP and Axum in both image modes. "
        "A retained-disk voter restart keeps ingress warm. Endpoint metadata is denied until "
        "the original command selects bounded endpoint discovery, with no SQL/callback entry. "
        "Verified new boot metadata restores one application RPC, exact S3 receipts and replay, "
        "unchanged directory/membership and no ingress replicas. An unrelated restarted follower "
        "keeps its endpoint metadata unavailable while the healthy leader serves all three callers. "
        "Read-first Strong/AtLeast queries repair only their selected endpoint. A held real "
        "group-archive PUT keeps an S3 command entered while unrelated endpoint metadata changes; "
        "the unchanged leader's reply and exact receipt replay remain valid. Original deadlines "
        "and parent budgets apply. Forged advice and full RO-03 remain separate gates.",
    ),
    "routing-authority": (
        "native_cell_groups_routing_optimization",
        ("rustfs_cached_advice_respects_origin_revocation",),
        "cached leader advice respects current namespace command-origin permission",
        "Two fresh RF3/ingress fixtures cover SDK, native HTTP and Axum in both image modes. "
        "A warm direct route cannot bypass receiver-side origin revocation; denied calls enter "
        "neither SQL staging nor application callbacks. Independent read permission remains usable. "
        "Stale grant revisions and an unverified process refuse; a newer valid grant restores the "
        "same original command ID with exact S3 receipts and no duplicate callback. Original "
        "deadlines and resource limits apply. Forged/lower/conflicting-term advice, restarted "
        "endpoint wire cuts, constrained voter processes and full RO-03 remain separate gates.",
    ),
    "routing-range-repairs": (
        "native_cell_groups_routing_optimization",
        (
            "rustfs_membership_refresh_keeps_range",
            "rustfs_split_repairs_only_overlap",
            "rustfs_old_lookup_cannot_resurrect_parent",
        ),
        "public membership and split repair with original identities and S3 receipts",
        "Both image modes, seven host-native TLS nodes and the original two-history/byte limits. "
        "Membership replacement and delayed split lookup each run through SDK, native HTTP and Axum "
        "with separate object prefixes. A new-voter leader forces demand membership repair while "
        "the cell range stays unchanged. Removed replicas refuse local SQL and explicit targeting; "
        "their independently granted ingress may still forward remotely. Split repair preserves "
        "unrelated cached ranges, historical witnesses and exact S3 command receipts. Real physical "
        "metadata gates use the original five-second call windows. Peer/boot wire authority cuts, "
        "recovery publication, process crashes, measured load and complete optimization acceptance "
        "remain separate gates.",
    ),
    "named-bindings": (
        "native_cell_groups_primitives",
        tuple(NAMED_BINDING_CASES),
        "ordinary named calls and autonomous interrupted-call recovery on shared RF3",
        "Both image modes and Quorum/S3 source durability with a Quorum target minimum. "
        "The ordinary case checks exact calls, structured values, cancellation, recursive "
        "cursors and retained restart. Recovery joins the interrupted producer, restarts "
        "retained RF3, waits for autonomous settlement, verifies Interrupted for the "
        "original parent and preserves the target value, then advances the target sequence. Each case "
        "must emit all four completed configurations. Target S3 minimum, cross-class "
        "selection, concurrent creation, movement/disaster and full CG-17 remain open.",
    ),
    "native-docker": (
        "native_cell_groups_docker",
        (
            "docker_backend_joins_processes_and_retains_original_receipts",
            "docker_backend_reopens_exact_receipt_after_owner_kill",
            "docker_backend_shutdown_fences_processes_when_journal_fails",
            "docker_backend_seals_expired_unsubmitted_deletes_without_replay",
            "rustfs_native_docker_executes_and_recovers_shared_quorum",
            "rustfs_native_docker_refuses_execution_without_source_proof",
            "rustfs_native_sandboxes_execute_and_cleanup_through_shared_quorum",
            "rustfs_native_sandboxes_refuse_unproved_parent_dispatch",
            "rustfs_native_sandbox_retirement_preserves_requested_s3_minimum",
            "rustfs_native_sandbox_deletion_preserves_input_proof",
            "rustfs_native_sandbox_start_shares_parent_output_proof",
        ),
        "Bounded normal native Container/Sandbox execution against an explicitly selected Linux Engine and real RustFS, including physical fencing, original receipts and source Quorum/S3 admission.",
        "The standalone backend cases use trusted metadata. They cover recovery after owner SIGKILL, failed-journal shutdown, and durable expiry seals for controller submissions that never reach physical admission. Four public cases each cover both images and minima. Three more cover explicit S3 retirement, Delete input proof in a Quorum namespace, and S3 Start output proof in both images. Delete must coalesce its parent input, refuse actual physical entry during a source archive cut, and recover after retained restart without business construction. Start must share its parent output proof while explicit confirm_ready remains independently durable, then recover the original receipt without callback or provider replay. Sandbox additionally checks authenticated parent/child dispatch, generation replacement, retained restart and terminal confirmation without business construction. RF3 shares one native process. The fixed read-only idle scaffold is not an application entrypoint. Interactive/port APIs, physical namespace erasure, independent voters, sustained load and provider-volume/fresh-history disaster recovery remain unqualified.",
    ),
    "native-docker-sessions": (
        "native_cell_groups_docker",
        (
            "rustfs_docker_exec_sessions_fence_custody_and_reconcile_openings",
            "rustfs_docker_ports_relay_fence_and_reconcile_fetches",
            "rustfs_docker_leased_port_event_waits_for_archive_proof",
        ),
        "Interactive exec and port sessions over a pinned Docker Engine and real RustFS.",
        "Both image modes. The custody cases cover Quorum and S3 namespace minima. The port case covers "
        "bounded HTTP fetch, leased WebSocket openings and invocation-owned TCP and WebSockets. "
        "It checks same-generation server continuity and stale-claim refusal. The S3 event case holds "
        "archive writes after an inbound callback and checks that the provider write waits for proof. "
        "Voters share one native process. Independent-voter "
        "SIGKILL, complete WebSocket lifecycle and formal CG-17 evidence remain separate.",
    ),
    "controller-provider": (
        "native_cell_groups_primitives",
        (
            "rustfs_controller_provider_sessions_preserve_shared_group_durability",
            "rustfs_controller_provider_recovers_without_replaying_compute",
            "rustfs_controller_provider_expiry_seals_unsubmitted_creates",
            "rustfs_controller_provider_recovers_live_write_without_replay",
            "rustfs_controller_provider_reconciles_live_exec_before_destroy",
            "rustfs_controller_retirement_confirmation_survives_lost_s3_proof",
            "rustfs_controller_retirement_confirmation_waits_for_independent_fence",
            "rustfs_controller_routine_inspection_yields_after_fencing_to_foreground",
            "rustfs_controller_routine_inspection_yields_after_overlapping_s3_checkpoint",
        ),
        "ordinary SDK sessions backed by independently durable controller storage",
        "Both image modes and Quorum/S3 minima, original five-second requests. "
        "Check exact entry/intent/result proofs, files and buffered exec, retained "
        "voter/controller restart, accepted create/delete reply loss, constructor-"
        "independent cleanup, live original write/exec receipt recovery without "
        "controller restart or mutation replay, stale Context refusal and S3-gated output. "
        "Retirement uses explicit S3 in a Quorum-default namespace and holds its "
        "independent confirmation fence after autonomous Delete. The backend "
        "is a controlled Linux-protocol peer, not actual container execution. "
        "Healthy inspection handoff keeps entered fencing and autonomous discovery; "
        "the forced checkpoint-overlap case covers S3 in both image modes. "
        "Independent process crashes, authenticated transport, built-in native "
        "Container/sandbox, physical fencing and volume/zero-quorum recovery remain open.",
    ),
    "provider-journals": (
        "native_cell_groups_primitives",
        (
            "rustfs_provider_binding_journals_use_shared_quorum",
            "rustfs_provider_effects_reuse_only_unchanged_invocation_checkpoints",
            "rustfs_provider_supervision_recovers_without_application_requests",
        ),
        "declared provider journals, exact checkpoint gates and autonomous supervision",
        "Both image modes and Quorum/S3 minima, original five-second requests "
        "and sixty-second autonomous-recovery oracle. Check protected records, "
        "fresh invocation receipts, unchanged proof reuse, retained restart, "
        "business-constructor refusal and lost-delete identity reconciliation. "
        "The maintenance backend is an identity-checking fixture. No real provider "
        "execution fencing, native Container/SandboxCatalog adapter, provider "
        "volume restoration, independent voter crash/load or full CG-17 gate is qualified.",
    ),
    "binding-settlement": (
        "native_cell_groups_primitives",
        (
            "rustfs_ordinary_named_cell_bindings_use_shared_group_quorum",
            "rustfs_event_streams_activate_deliver_and_recover_through_shared_quorum",
            "rustfs_axum_event_streams_activate_deliver_and_recover_through_shared_quorum",
            "rustfs_event_streams_preserve_independent_target_s3_minimum",
            "rustfs_axum_event_streams_preserve_independent_target_s3_minimum",
            "rustfs_live_materialized_binding_recovery_and_unused_sequence",
            "rustfs_live_extent_binding_recovery_and_unused_sequence",
            "rustfs_interrupted_named_bindings_recover_after_retained_restart",
            "rustfs_committed_event_ack_survives_interrupted_quorum_parent",
            "rustfs_committed_event_ack_survives_interrupted_s3_parent",
            "rustfs_binding_settlement_recovers_after_lost_s3_output",
        ),
        "source/target binding proof, Consume/Ack settlement and interrupted-call recovery",
        "Both image modes, original native/Axum request budgets, Quorum/S3 source "
        "minima and independent target S3 requirements. Live recovery is observed "
        "without application traffic; checkpointed children and unused sequences "
        "preserve their original identities. A parent held after a proven child Ack "
        "must recover live or after retained restart without replaying inbox effects "
        "or turning an unknown parent into success. One SQL worker per native voter. "
        "No full primitive family, deployment/clock fault, independent voter process, "
        "load or all-voter disk loss is qualified by this suite.",
    ),
    "binding-capacity": (
        "native_cell_groups_primitives",
        (
            "rustfs_quorum_settles_binding_at_receipt_and_client_capacity",
            "rustfs_s3_settles_binding_at_receipt_and_client_capacity",
            "rustfs_quorum_settles_binding_at_full_image",
            "rustfs_s3_settles_binding_at_full_image",
            "rustfs_quorum_settles_full_image_binding_after_leader_stop",
            "rustfs_s3_settles_full_image_binding_after_leader_stop",
            "rustfs_s3_target_settles_full_image_binding_after_leader_stop",
            "rustfs_extent_s3_target_settles_full_image_binding_after_leader_stop",
        ),
        "exact interrupted binding settlement at target receipt, client and image capacity",
        "Native RF3 with RustFS, one SQL worker per voter, and the original deadlines. "
        "At both minima the receipt and client case holds a checkpointed child and rejoins the original voter disks. "
        "The full-image case commits the first child checkpoint at the SQLite ceiling, rolls back its "
        "final result transaction and proves the original parent and child receipts after retained restart "
        "or an orderly shutdown of the leader host in a shared process. The S3 target profile also "
        "proves the child's S3 namespace admission floor in both materialized and extent images. "
        "Independent voter process loss remains "
        "separate evidence.",
    ),
    "binding-ack-recovery": (
        "native_cell_groups_primitives",
        (
            "rustfs_committed_event_ack_survives_interrupted_quorum_parent",
            "rustfs_committed_event_ack_survives_interrupted_s3_parent",
        ),
        "committed target S3 Ack with a lost Quorum/S3 parent response",
        "Both images and live/retained-restart cuts, with the original five-second "
        "parent budget and independent target S3 minima. Observe autonomous "
        "settlement before application traffic; verify the original parent was "
        "interrupted, preserve one callback/inbox effect and check the next acknowledgement sequence. "
        "Voters share one native process; this does not qualify full EventStream "
        "acceptance, deployment/clock faults, load or all-voter disk loss.",
    ),
    "binding-settlement-output-loss": (
        "native_cell_groups_primitives",
        ("rustfs_binding_settlement_recovers_after_lost_s3_output",),
        "controlled loss of a private S3 binding-settlement output",
        "The committed source settlement arms a real archive write outage that "
        "lasts beyond its original maintenance window. Both images must reconcile "
        "that same private receipt without application traffic, then prove Interrupted "
        "for the original parent and child and advance the exact child sequence. "
        "Voters share one process.",
    ),
    "binding-settlement-diagnostic": (
        "native_cell_groups_primitives",
        ("rustfs_trace_interrupted_s3_binding_settlement",),
        "diagnostic of one extent/S3 checkpoint recovery configuration",
        "Private maintenance and archive phases only; this is NOT the full binding "
        "or recovery acceptance gate. Original deadlines, admission and assertions "
        "are unchanged. A diagnostic pass cannot replace a failed public gate.",
    ),
    "live-binding-recovery": (
        "native_cell_groups_primitives",
        ("rustfs_live_materialized_binding_recovery_and_unused_sequence",
         "rustfs_live_extent_binding_recovery_and_unused_sequence"),
        "live-host binding checkpoint recovery and unused target sequence sealing",
        "Both image forms, Quorum/S3 source minima and declared Quorum target minima, "
        "one SQL worker per voter and original request budgets. After a child "
        "checkpoint or rolled-back refusal, synchronous host snapshots must observe "
        "autonomous settlement before any further application request. Committed "
        "obligations, exact business state, the original parent outcome and next child "
        "sequence are then checked. Metrics do not authorize serving. RF3 voters "
        "share a process; no independent voter crash, all-voter disk loss, provider "
        "execution or complete primitive family is qualified.",
    ),
    "ordinary-event-stream": (
        "native_cell_groups_primitives",
        ("rustfs_event_stream_publication_subscriptions_and_outbox_recover_through_quorum",
         "rustfs_axum_event_stream_publication_subscriptions_and_outbox_recover_through_quorum",
         "rustfs_event_stream_prunes_only_the_acknowledged_prefix"),
        "EventStream publishing, leased subscriptions and autonomous outbox/inbox recovery",
        "Materialized and extent images, Quorum source commands and S3 destination minima, "
        "atomic business/outbox rollback, bounded wire admission, distinct logical source lanes, "
        "blocked destination archive followed by retained restart, inbox deduplication, "
        "lease replay/retry/extension, acknowledgement replay, required-prefix pruning with cursor "
        "continuation and receipt rollover after retained restart, pause/resume, terminal seals, "
        "native HTTP/Axum reads and empty polling, and quorum refusal. Three host-native TLS "
        "voters share a process. No operator CLI, name-only selectors, cross-deployment "
        "grant changes, movement/wake, independent voter limits, sustained load or "
        "all-voter disk loss is qualified by this suite.",
    ),
    "ordinary-workflows": (
        "native_cell_groups_primitives",
        ("rustfs_ordinary_workflows_use_shared_quorum",
         "rustfs_axum_workflows_use_shared_quorum",
         "rustfs_scheduled_workflows_use_shared_quorum",
         "rustfs_axum_scheduled_workflows_use_shared_quorum",
         "rustfs_workflow_status_reads_progress_during_checkpoints_and_restart",
         "rustfs_workflow_cancellation_recovers_pending_compensation",
         "rustfs_workflow_cancellation_compensation_survives_live_transfer"),
        "ordinary Workflow SDK/native/Axum execution over shared RF3 with real RustFS",
        "Both image forms with one SQL worker per node. Retained restart, durable "
        "step replay, retries, timeout continuations, compensation, stateless/stateful "
        "pinned stream reads with unchanged target version, signed operator fences, controls, "
        "archive PUT refusal and quorum refusal are checked. Workflow-only schedules "
        "autonomously create instances and retain their completed steps across restart. "
        "Eight retry/delete/recreate cycles after restart retain two concurrent status "
        "readers, followed by stream completion, within the original budgets. "
        "The native compensation drill refuses a changed definition during retained "
        "startup and resumes pending compensation under the original definition. "
        "A live election must drop the old compensation callback while keeping all voter boots "
        "and resume the original attempt without rewriting its history prefix or repeating its effect. "
        "RF3 voters share a host process. No operator CLI, full-size boundary, clock faults, movement/wake, "
        "independent voter limits or disk-loss recovery is qualified by this suite.",
    ),
    "workflow-deletion": (
        "native_cell_groups_primitives",
        ("rustfs_workflow_deletion_cancels_callbacks_and_recreates",
         "rustfs_axum_workflow_deletion_cancels_callbacks_and_recreates"),
        "Workflow delete settlement, active callback cancellation and recreation",
        "Both images, native and Axum ingress, original request/callback budgets "
        "and one SQL worker per voter. Eight deletions must settle while an active "
        "callback is held, cancel that generation, and report absence before "
        "recreation. A waiting Workflow must also delete and recreate after RF3 "
        "retained restart and complete without replaying deleted work. Voters "
        "share a native process; no provider interruption, independent host "
        "crash, clock/deployment change or all-voter disk loss is qualified.",
    ),
    "workflow-lifecycle": (
        "native_cell_groups_primitives",
        ("rustfs_workflow_results_survive_s3_replacement_and_park_wake",
         "rustfs_axum_workflow_results_survive_s3_replacement_and_park_wake"),
        "public Workflow results and streams across S3 voter replacement and group park/wake",
        "Both images, native and Axum ingress, one SQL worker per voter and original "
        "request/callback quotas. A committed waiting Workflow preserves completed "
        "steps and stream bytes while S3 seeds a replacement voter. RF3 membership, "
        "local replacement reads, whole-group park and public-read wake, retained "
        "restart and final event completion are checked. Voters share a native "
        "process; this does not qualify independent process crashes, all-voter disk "
        "loss, full-size boundaries or deployment changes.",
    ),
    "ordinary-cache": (
        "native_cell_groups_primitives",
        ("rustfs_ordinary_cache_and_response_bodies_use_shared_quorum",),
        "ordinary Cache and bounded response-body conformance over shared RF3",
        "Both image forms and requested Quorum/S3 minima, two cells in one group, "
        "one SQL worker per voter and original five-second requests. Reuses the "
        "ordinary Cache validation/body contract and checks typed body overflow, "
        "cancelled-reader join, stale Context refusal, nested-transaction I/O refusal "
        "and exact receipt replay after retained restart. Cache remains always-miss "
        "and supplies no durability proof. No streaming ingress/egress, WebSocket, "
        "independent voter processes or complete auxiliary API family is qualified.",
    ),
    "shared-websockets": (
        "native_cell_groups_primitives",
        ("rustfs_shared_group_websocket_sessions_survive_leader_moves",),
        "shared-group WebSocket sessions through leader moves over shared RF3",
        "Both image forms and requested Quorum/S3 minima, native ingress, one SQL worker per "
        "voter and original deadlines. Ingress-owned and cell-dialed sessions keep their "
        "transports, attachments and pair across a leader move; renewals report owner "
        "auto-response times between lease commands; a stopped owner's session receives its "
        "1006 close callback. Polled endpoints refuse. No JavaScript cells, independent "
        "voter processes, owner partition or complete WebSocket family is qualified.",
    ),
    "javascript-websockets": (
        "shared_websockets",
        (
            "rustfs_javascript_websocket_sessions_survive_leader_moves",
            "rustfs_node_websocket_sessions_survive_leader_moves",
        ),
        "the streaming example's JavaScript Room on shared-group WebSocket sessions over shared RF3",
        "Both image forms and requested Quorum/S3 minima, V8 and Node, native ingress and original "
        "deadlines. Ingress-owned and cell-dialed sessions keep their transports, attachments and "
        "auto-response pair across a leader move; renewals report owner auto-response times; "
        "frames continue after the leader's voter stops, and the session it owned receives its "
        "1006 close callback. Polled accept refuses with a typed, uncommitted failure. No Python "
        "cells, Axum ingress, independent voter processes, owner partition or complete WebSocket "
        "family is qualified.",
    ),
    "javascript-axum-websockets": (
        "shared_websockets",
        (
            "rustfs_javascript_axum_websocket_sessions_survive_leader_moves",
            "rustfs_node_axum_websocket_sessions_survive_leader_moves",
        ),
        "the V8 and Node Rooms over Axum on hosted shared RF3",
        "Materialized Quorum through CelluleService. Verify attachments, tags, auto-response "
        "renewals and dialed frames across a leader move. Stop the leader and check survival "
        "of the other owner's session, its peer's 1006 close callback, reconnect and typed "
        "polled refusal. Each runtime hosts its three voters in one process.",
    ),
    "python-websockets": (
        "shared_websockets",
        ("rustfs_python_websocket_sessions_survive_leader_moves",),
        "the streaming example's Python Room on shared-group WebSocket sessions over shared RF3",
        "Both image forms and requested Quorum/S3 minima, CPython 3.14, native ingress and "
        "original deadlines. Ingress-owned and cell-dialed sessions keep their transports, "
        "attachments and auto-response pair across a leader move; renewals report owner "
        "auto-response times; frames continue after the leader's voter stops, and the session "
        "it owned receives its 1006 close callback. Polled accepts refuse with typed, "
        "uncommitted failures. One CPython application serves the four configurations in "
        "turn. No Axum ingress, independent voter processes, owner partition or complete "
        "WebSocket family is qualified.",
    ),
    "python-axum-websockets": (
        "shared_websockets",
        ("rustfs_python_axum_websocket_sessions_survive_leader_moves",),
        "the CPython Room over Axum on hosted shared RF3",
        "Materialized Quorum through CelluleService. Verify attachments, tags, auto-response "
        "renewals and dialed frames across a leader move. Stop the leader and check survival "
        "of the other owner's session, its peer's 1006 close callback, reconnect and typed "
        "polled refusal. The voters share one host process.",
    ),
    "javascript-bindings": (
        "shared_bindings",
        (
            "rustfs_javascript_shared_service_bindings_survive_leader_transfer",
            "rustfs_node_shared_service_bindings_survive_leader_transfer",
        ),
        "V8 and Node language bindings, Queue and cron on shared RF3",
        "Both image forms and Quorum/S3 minima. Check SQL, KV, Queue producer and consumer "
        "delivery, buffered child fetch and fetchStream before and after a leader transfer. "
        "Observe the completed cron occurrence and its committed guest effect through different "
        "voters. Three voters share one host process. Typed RPC has a separate gate.",
    ),
    "python-bindings": (
        "shared_bindings",
        ("rustfs_python_shared_service_bindings_survive_leader_transfer",),
        "CPython language bindings, Queue and cron on shared RF3",
        "Both image forms and Quorum/S3 minima. Check SQL, KV, Queue producer and consumer "
        "delivery, buffered child fetch and fetch_stream before and after a leader transfer. "
        "Observe the completed cron occurrence and its committed guest effect through different "
        "voters. Three voters share one host process. Typed RPC has a separate gate.",
    ),
    "javascript-queue-s3": (
        "shared_bindings",
        ("rustfs_javascript_shared_queue_isolated_extents_s3",
         "rustfs_node_shared_queue_isolated_extents_s3"),
        "forwarded V8 and Node Queue delivery on shared RF3 with extent images and an S3 minimum",
        "An ordinary guest publishes one message. Read the delivery through a separate SQL "
        "group, verify broker settlement and an empty dead-letter queue, then repeat the SQL "
        "read. Three voters share one host process.",
    ),
    "python-queue-s3": (
        "shared_bindings",
        ("rustfs_python_shared_queue_isolated_extents_s3",),
        "forwarded CPython Queue delivery on shared RF3 with extent images and an S3 minimum",
        "An ordinary guest publishes one message. Read the delivery through a separate SQL "
        "group, verify broker settlement and an empty dead-letter queue, then repeat the SQL "
        "read. Three voters share one host process.",
    ),
    "python-alarm-leader": (
        "shared_alarm",
        ("rustfs_python_shared_alarm_fires_after_its_leader_stops",),
        "a CPython storage alarm retained after its group leader stops",
        "Materialized Quorum. Set and read two alarms, delete one, and stop the owner "
        "before their common deadline. The successor fires the original live alarm "
        "without an application request and retains its callback effect. The deleted "
        "alarm stays absent. The three voters start in one host process.",
    ),
    "python-cron-leader": (
        "shared_cron",
        ("rustfs_python_shared_cron_declines_retry_after_leader_stop",),
        "a forwarded CPython scheduled callback after the cron-group leader stops",
        "Materialized Quorum. Stop the voter that owns the armed cron occurrence. Observe "
        "the same occurrence in a higher term, one committed guest SQL effect, the terminal "
        "no-retry history and the next alarm. The three voters start in one host process.",
    ),
    "python-named-service-cancellation": (
        "shared_named_service",
        ("rustfs_python_shared_named_service_cancels_after_checkpoint",),
        "a native Raft cell calls an ordinary CPython provider through a named service",
        "Materialized Quorum through Axum. Read the committed source checkpoint while the "
        "provider waits, check the caller's original abort reason and the provider's joined "
        "callback, and verify a fresh service result. All three voters share one host process.",
    ),
    "javascript-named-service-cancellation": (
        "shared_named_service",
        (
            "rustfs_javascript_shared_named_service_cancels_after_checkpoint",
            "rustfs_node_axum_shared_named_service_cancels_after_checkpoint",
        ),
        "a native Raft cell calls ordinary V8 and Node providers through a named service",
        "Materialized Quorum, native V8 ingress and Node through Axum. Check the committed "
        "source checkpoint, original abort reason, expiry of the pending guest SDK operation "
        "and closure of its live HTTP connection, then call the provider again. All three "
        "voters share one host process.",
    ),
    "javascript-typed-rpc": (
        "shared_typed_rpc",
        (
            "rustfs_javascript_shared_typed_rpc_preserves_the_counter_receipt",
            "rustfs_node_shared_typed_rpc_preserves_the_counter_receipt",
        ),
        "generated typed RPC callers and providers on V8 and Node shared RF3",
        "Both image forms and Quorum/S3 minima. Check exact i64 counts, a replayed "
        "business receipt, operation conflict and an independent read after leader transfer. "
        "Three voters share one host process. Requires the built tools/rpc fixtures.",
    ),
    "python-typed-rpc": (
        "shared_typed_rpc",
        ("rustfs_python_shared_typed_rpc_preserves_the_counter_receipt",),
        "generated typed RPC callers and providers on CPython shared RF3",
        "Both image forms and Quorum/S3 minima. Check exact i64 counts, a replayed "
        "business receipt, operation conflict and an independent read after leader transfer. "
        "Three voters share one host process. Requires the pinned protobuf distribution.",
    ),
    "python-dependent-typed-rpc": (
        "shared_typed_rpc",
        ("rustfs_python_shared_dependent_typed_rpc_preserves_target_receipt",),
        "CPython generated RPC between separate shared Raft groups",
        "Materialized Quorum. A guest caller cell invokes a registered guest provider. "
        "The target moves leaders, accepts a later write and returns the original receipt "
        "on replay. Check a typed conflict and an independent read. Three voters share "
        "one host process. Requires the pinned protobuf distribution.",
    ),
    "javascript-dependent-typed-rpc": (
        "shared_typed_rpc",
        (
            "rustfs_javascript_shared_dependent_typed_rpc_preserves_target_receipt",
            "rustfs_node_axum_shared_dependent_typed_rpc_preserves_target_receipt",
        ),
        "V8 and Node generated RPC between separate shared Raft groups",
        "Materialized Quorum through native V8 ingress and Node with Axum. The target "
        "moves leaders, accepts a later write and returns the original receipt on replay. "
        "Check a typed conflict and an independent read. Three voters share one host "
        "process. Requires the built tools/rpc fixtures.",
    ),
    "javascript-dependent-typed-rpc-s3": (
        "shared_typed_rpc",
        ("rustfs_node_axum_shared_dependent_typed_rpc_preserves_target_receipt_extents_s3",),
        "Node generated RPC between separate shared Raft groups",
        "Extents and S3 through Axum. Check higher-term provider transfer, the original "
        "receipt after a later mutation, changed-input conflict and independent readback. "
        "Three voters share one host process. Requires the built tools/rpc fixtures.",
    ),
    "auxiliary-streams": (
        "native_cell_groups_primitives",
        (
            "rustfs_shared_abort_timers_and_streams_stay_inside_their_invocation",
            "rustfs_shared_critical_sections_and_html_rewriting_hold_the_cell_writer",
            "rustfs_ordinary_cell_fetch_retains_http_response_and_child_identity",
            "rustfs_ordinary_named_cell_bindings_use_shared_group_quorum",
            "rustfs_ordinary_http_services_and_generated_rpc_use_shared_quorum",
            "rustfs_ordinary_cache_and_response_bodies_use_shared_quorum",
        ),
        "shared-group abort timers and request/response streams, with the auxiliary, "
        "fetch, binding, HTTP/service/RPC and Cache regressions they touch",
        "Both image forms and requested Quorum/S3 minima, one SQL worker per voter and each "
        "test's original budgets. Abort timers end parked HTTP and binding calls without "
        "cancelling admitted children; request streams are read before the source proof "
        "within the checkpoint bound; streamed fetch responses drain into receipts within "
        "the result bound and deadline. No SSE, Worker Loader, TCP socket, independent voter "
        "processes or complete auxiliary API family is qualified.",
    ),
    "shared-worker-loader": (
        "native_cell_groups_primitives",
        (
            "rustfs_shared_worker_loads_and_calls_are_owned_io_of_the_activation",
            "rustfs_ordinary_http_services_and_generated_rpc_use_shared_quorum",
        ),
        "activation-owned shared-group Worker Loaders, with the HTTP/service/RPC "
        "regression whose service generation they share",
        "Both image forms and requested Quorum/S3 minima, one SQL worker per voter and each "
        "test's original budgets. Loads run their code callback as joined invocation work and "
        "start loaded workers as owned I/O after the source proof; fetch, tail, RPC and "
        "streamed requests stay inside the checkpoint, result and deadline bounds; an abort "
        "cancels a parked loaded RPC; disposal and leader moves release loaded workers. No "
        "loaded facets, JavaScript loaders, independent voter processes or complete auxiliary "
        "API family is qualified.",
    ),
    "shared-tcp-sockets": (
        "native_cell_groups_primitives",
        ("rustfs_shared_tcp_sockets_belong_to_their_invocation_and_send_after_proof",),
        "invocation-owned shared-group TCP sockets",
        "Both image forms and requested Quorum/S3 minima, one SQL worker per voter and original "
        "deadlines, against a local plaintext TCP peer. Dials, writes and closes follow the "
        "source proof of the invocation's preceding writes; a pending read parks the writer; "
        "a socket closes when its invocation ends or a leader move changes its fence, and a "
        "later invocation cannot use it. No TLS, STARTTLS, provider-backed port connection, "
        "independent voter processes or complete auxiliary API family is qualified.",
    ),
    "ordinary-blob": (
        "native_cell_groups_primitives",
        ("rustfs_blob_provider_contracts_follow_proven_shared_group_turns",),
        "declared Blob provider operations following proven shared-group turns",
        "Both image forms: buffered and streamed objects, conditional writes, listing, "
        "multipart, invocation-owned bodies, single-operation source proof, provider refusal/lost write replies, archive outage and exact receipt replay after restart. "
        "Provider commits are independent from metadata quorum. No mutable Blob backup, "
        "provider-process restart, independent voter limits or all-voter disk loss is qualified.",
    ),
    "external-payload-recovery": (
        "native_cell_groups_archive",
        ("rustfs_external_payload_recovery_and_gc_preserve_retained_cuts_and_readers",),
        "actual external-byte recovery verification and retained-cut/reader collection",
        "Both image forms with low-level RF3 archive fixtures. Missing and corrupt bytes "
        "refuse coverage; actual collection preserves old retained cuts and entered readers. "
        "The fixture seeds a KV row directly; ordinary SDK and independent host durability remain separate gates.",
    ),
    KV_PAYLOAD_SUITE: (
        "native_cell_groups_primitives",
        tuple(KV_PAYLOAD_PROFILES),
        "public KV payload refusal and older-cut byte recovery",
        "Separate managed fleets for missing/corrupt payload refusal and valid older-cut recovery. "
        "Both image forms retain the original public byte checks and deadlines. The older-cut case "
        "checks both Quorum/S3 namespace minima after replacement and collection. Voters share a "
        "host process. Independent voter loss and restored public ingress remain separate gates.",
    ),
    "filesystem-disaster": (
        "native_cell_groups_archive",
        ("rustfs_filesystem_survives_fenced_all_voter_disk_loss",),
        "filesystem bytes recovered from a fenced archive after all voter disks are erased",
        "Both image forms, fresh RF3 histories, exact receipts and restored file bytes. "
        "Contract fencing in one host process does not qualify independent host fencing or voter cgroups.",
    ),
    "ordinary-filesystem": (
        "native_cell_groups_primitives",
        ("rustfs_filesystem_transactions_and_descriptors_recover_through_shared_quorum",
         "rustfs_filesystem_archive_outage_movement_and_park_wake"),
        "transactional filesystem, descriptor authority and retained RF3 recovery",
        "Materialized and extent images, Quorum/S3 commands and explicit file sync, "
        "business/file rollback, directory-relative opens, cross-cell cursor refusal, "
        "bounded autonomous garbage collection, original receipt replay, retained "
        "restart, archive PUT refusal, RF3 voter replacement through a standby, park/wake and quorum refusal. Host-native TLS voters share a process; "
        "no HTTP/operator CLI, independent voter limits, sustained load or all-voter disk loss is qualified by this suite.",
    ),
    "python-filesystem-leader": (
        "shared_filesystem",
        ("rustfs_python_shared_filesystem_recovers_after_leader_stop",),
        "CPython filesystem and Storage state after the shared-group leader stops",
        "Materialized Quorum through Axum. Publish a checked file and cell-state batch, then "
        "verify exact payload, inode and metadata after renaming the open file and stopping "
        "the owner. A retired descriptor refuses a write with no completed bytes. The voters "
        "share one host process.",
    ),
    "python-guest-deadline": (
        "primitive_guest_storage",
        ("rustfs_python_packaged_storage_retires_expired_context",),
        "CPython context retirement after the public ingress deadline",
        "Materialized Quorum. Keep a parked callback and its caller alive across the "
        "five-second deadline. Check both committed writes, task cleanup, bridge admission "
        "release, retired-context refusal and a fresh same-cell call. The owner stays "
        "ready in the same term. Three voters share one host process.",
    ),
    "javascript-guest-deadline": (
        "primitive_guest_storage",
        (
            "rustfs_v8_bundled_storage_retires_expired_context",
            "rustfs_node_packaged_storage_retires_expired_context",
        ),
        "V8 and Node context retirement after the public ingress deadline",
        "Materialized Quorum. Check both committed writes, bridge admission release, "
        "retired-context refusal and a fresh same-cell call under the same owner and term. "
        "Each runtime hosts three voters in one process. Requires the built guest bundle "
        "at CELLULE_PRIMITIVE_JAVASCRIPT_BUNDLE and a supported Node executable.",
    ),
    "javascript-filesystem-leader": (
        "shared_filesystem",
        (
            "rustfs_javascript_axum_shared_filesystem_recovers_after_leader_stop",
            "rustfs_node_axum_shared_filesystem_recovers_after_leader_stop",
        ),
        "V8 and Node filesystem and Storage state after the shared-group leader stops",
        "Materialized Quorum through Axum. Check exact bytes, inode and metadata after "
        "renaming an open file and stopping the owner. The retired descriptor refuses a "
        "write with no completed bytes. Each runtime hosts three voters in one process.",
    ),
    "filesystem-conformance": (
        "native_cell_groups_primitives",
        ("rustfs_filesystem_native_conformance_uses_shared_group_storage",),
        "Native filesystem conformance assertions on shared RF3 storage",
        "Both image forms and Quorum/S3 namespace minima. Runs the native transaction, metadata, "
        "directory, quota, sync affinity and partial I/O assertions through the shared backend. "
        "Confirms independent file bytes and atomic business state before and after retained restart.",
    ),
    "ordinary-alarms": (
        "native_cell_groups_primitives",
        ("rustfs_ordinary_alarms_recover_through_shared_quorum",
         "rustfs_axum_alarms_recover_through_shared_quorum"),
        "ordinary alarm SDK/native/Axum paths and autonomous RF3 retained restart",
        "Both image forms and Quorum/S3 namespace minima, with one SQL worker per node. "
        "Public named SDK enrollment and alarm APIs, pinned-image reads, transactional "
        "rollback/cancellation, same-deadline rearming, stale Context refusal, "
        "interrupted callbacks, autonomous retained restart and quorum refusal are checked. "
        "RF3 voters share one native process. No operator CLI is exercised. "
        "Application failure/backoff exhaustion, archive outage, movement/wake, "
        "independent voter limits, load and all-voter disk loss remain separate gates.",
    ),
    "immutable-payloads": (
        "raft_cell_group_payloads",
        ("rustfs_immutable_payloads_confirm_bytes_and_preserve_old_recovery_cuts",),
        "namespace-bound immutable external payload publication and verified reads",
        "Data protocol only; no Raft voters or ordinary KV bindings are launched. "
        "Real conditional creation, lost PUT replies, concurrent publishers, cold reopen, "
        "old/new cell incarnations, corruption, body deadlines, cancellation and "
        "shared operation/retained-byte admission are checked. "
        "Persistent upload/root/reader pins, explicit owner release, irreversible retirement, actual deletion and lost control/DELETE replies are checked. Ordinary KV and combined lifecycle/disaster recovery remain separate gates.",
    ),
    "ordinary-kv-bindings": (
        "native_cell_groups_primitives",
        ("rustfs_ordinary_kv_bindings_use_managed_shared_groups",
         "rustfs_axum_kv_bindings_use_managed_shared_groups",
         "rustfs_kv_revision_conditions_cannot_cross_cell_histories"),
        "ordinary KV SDK and authenticated operator/CLI on shared RF3 with real RustFS",
        "Both image modes, separate source/KV groups, one SQL worker per node, "
        "16-KiB command inputs and unchanged result limits. Native and Axum ingress, "
        "the shared Fleet/Quorum API contract (five separately admitted source phases "
        "with 20-second parents), 1-MiB and 25-MiB values, immutable "
        "wire transport, conditional revisions, autonomous expiration, retained restart, "
        "receipt replay, archive-write outage and quorum refusal are checked. "
        "The revision drill replays identified native writes across leadership transfer "
        "at both durability minima and checks the original value, expiry and revision. "
        "Large values require the payload provider. Voters share one host process; "
        "interrupted large calls, external-object recovery closure, root-aware reclamation, "
        "independent voter limits, load and disk-loss recovery remain separate gates.",
    ),
    "ordinary-sql-bindings": (
        "native_cell_groups_primitives",
        (
            "rustfs_ordinary_sql_bindings_use_managed_shared_groups",
            "rustfs_axum_sql_bindings_and_operators_use_managed_shared_groups",
            "rustfs_interrupted_sql_bindings_recover_without_replaying_business_calls",
        ),
        "ordinary SQL SDK, authenticated operator/CLI and interrupted parent recovery on shared RF3",
        "Both image modes, separate source/database groups and one SQL worker per node. "
        "Native and Axum-owned listeners use the public SDK and actual frozen CLI. "
        "Rollback, private-contract refusal, grant revocation/regrant, lost committed replies, "
        "retained restart, receipt replay and quorum refusal are checked. "
        "Recovery covers SQL successes and rolled-back errors after child reply but before "
        "parent completion, with Quorum/S3 sources and a Quorum destination minimum. "
        "Original deadlines and quotas remain unchanged. Target-S3, before-child-completion, "
        "movement/wake/archive/disaster, independent voters and sustained load remain separate gates.",
    ),
    "queue-transfer-identity": (
        "native_cell_groups_primitives",
        ("rustfs_queue_transfer_receipts_bind_payload_after_purge_and_restart",
         "rustfs_axum_queue_transfer_receipts_bind_payload_after_purge_and_restart",
         "rustfs_queue_transfer_receipt_expires_after_purge_without_traffic",
         "rustfs_axum_queue_transfer_receipt_expires_after_purge_without_traffic",
         "rustfs_queue_cross_deployment_faults_preserve_quorum",
         "rustfs_queue_axum_cross_deployment_faults_preserve_quorum"),
        "Queue transfer payload identity through public SDK/native/Axum and retained RF3 restart",
        "Both image forms and one SQL worker per voter. Ordinary producer/consumer delivery "
        "creates a DLQ receipt; purge removes its message, archive catch-up precedes retained "
        "restart, and exact replay must not resurrect it. Changed bytes, content type, message "
        "identity and provenance refuse; a mixed batch rolls back its preceding message and "
        "receipt. The retention check verifies idle receipt expiry after purge and a new delivery "
        "under the original transfer identity. Native and Axum cross-deployment faults cover partial retries, "
        "stale generations, "
        "active purge, a lost cross-group S3 DLQ reply, retained restart and retention. "
        "Native voters share one process. Independent voter crashes, "
        "clock/deployment changes, load and disk-loss recovery remain separate gates.",
    ),
    "queue-primitives": (
        "native_cell_groups_primitives",
        (
            "rustfs_queue_load_preserves_acknowledged_messages",
            "rustfs_queue_four_in_flight_preserves_acknowledged_messages",
            "rustfs_queue_cross_deployment_faults_preserve_quorum",
            "rustfs_queue_axum_cross_deployment_faults_preserve_quorum",
            "rustfs_queue_long_callbacks_preserve_progress",
            "rustfs_ordinary_queue_callbacks_use_shared_quorum",
            "rustfs_ordinary_queue_axum_callbacks_use_shared_quorum",
        ),
        "ordinary Queue producer/callback/settlement through shared RF3 with real RustFS",
        "Both image modes, one SQL worker per node. Expanded workloads observe an initial archived "
        "group cut before setup; this does not qualify cold first-use S3 latency. Native public ingress, declared bindings, "
        "ack/retry/dead-letter delivery, authenticated Queue operator controls, exact producer replay, "
        "archive-write refusal, joined retained restart and autonomous interrupted-consumer recovery, "
        "leader transfer and quorum-loss refusal. Separate producer, consumer and DLQ deployments, "
        "partial retry, stale handlers, active purge, expired enqueue replay, cross-group S3 DLQ "
        "reply loss, 65-second callbacks and two Queues with two or four requests in flight are checked. "
        "Voters share the host process; complete CG-17 conformance, deployment removal, "
        "clock discontinuities, independent Linux voter limits and disk-loss recovery remain separate gates.",
    ),
    "ordinary-primitives": (
        "native_cell_groups_primitives",
        (
            "rustfs_ordinary_json_rpc_uses_raft_owned_context",
            "rustfs_ordinary_cell_activation_cache_is_bounded_and_fenced",
            "rustfs_ordinary_cell_rpcs_interleave_between_proven_roots",
            "rustfs_ordinary_cell_sdk_dispatch_requires_source_proof",
            "rustfs_ordinary_cell_sdk_resolves_current_histories",
            "rustfs_storage_reads_and_writes_exact_cell_versions",
        ),
        "ordinary JSON cell RPC, Storage checkpoints and bounded native activation on shared RF3",
        "Both image modes. Checkpoints use two cells sharing a group and one SQL worker per node. "
        "Exact retries, nested rollback, bounded owned transactions/syncs, independent commits, "
        "pending receipt lookup, dropped responses, explicit S3 proof and live leadership "
        "transfer are checked. Basic request and cancellation budgets remain unchanged; "
        "multi-stage conformance requests declare twenty seconds before admission. "
        "A second case checks persistent native instances across RPCs, expired invocation handles, "
        "global eviction across two SQL workers, real sixty-second idle expiry, leader fencing, "
        "retained RF3 restart and receipt replay without constructing another instance. "
        "A third case interleaves same-client invocations on one native instance between proven "
        "roots, reopens the latest image, holds private DML/DDL and atomic transactions exclusive, "
        "and fences a parked continuation after leader transfer. Joined stop cancels parked work; "
        "retained RF3 restart restores its first root and unfinished receipt without replay. "
        "It runs Quorum and explicit S3. "
        "A fourth case gates dependent SDK command, query, enrollment and receipt calls on "
        "source proof with independent target durability. It checks dropped child drainage, "
        "ordered-root deadline accounting, callback refusal, recursive calls and leader fencing "
        "with the original child identity and uncertainty. Proven SDK waits release the writer. "
        "A fifth case resolves current cell histories through authenticated read-only quorum discovery, "
        "then constructs and invokes a target handle inside an ordinary RPC after source proof. "
        "It checks absent names, original deadlines, callback refusal, leader transfer and quorum loss. "
        "A sixth case checks committed SQL/KV and keyset cursors, exact cell/version isolation, "
        "range bounds, structured values, mutation, invalidation, rollback and expired views. "
        "Declared bindings, automatic dispatch gates, other primitive families, process "
        "faults, disk-loss recovery and full CG-17 acceptance remain separate gates.",
    ),
    "managed-scheduler-fanout": (
        "native_cell_groups_scheduler",
        ("rustfs_control_plane_fanout_bounded",),
        "bounded scheduler inventory and targeted observations across actual shared groups",
        "Both image modes, 64 enrolled SQL cells and at least four RF3 groups on fifteen host-native TLS nodes. "
        "The standard planner splits during batched enrollment and writes, preserving the original two engine slots, "
        "per-node physical/byte limits and three recovery slots. Recovery retains the original sixteen-cell "
        "source/target count and byte bounds; batched sources fit 32-cell checkpoints. Directory pages contain at most two routes; stable local "
        "scheduler cuts are reused, every live group is sampled, overflow refuses before sampling, and metadata "
        "polls cannot mutate the topology journal. Creation/command replay, linearizable SQL and joined stop are checked. "
        "Independent processes/domains, sustained load and physical peaks remain separate qualification.",
    ),
    "managed-disjoint-partitions": (
        "native_cell_groups_transition_service",
        ("automatic::rustfs_partition_sampling_interval_bounds_metadata",
         "automatic::rustfs_automatic_disjoint_partitions_merge_and_resume"),
        "configured split and automatic merge across disjoint RF3 source sets",
        "Both image modes, nine host-native TLS nodes and original per-node physical limits. "
        "The standard planner selects two disjoint RF3 children under real SQL load. "
        "Controller replacement resumes the selected split; no controller hosts both merge parents. "
        "Bounded adjacent-range discovery and authenticated remote leader telemetry select the quiet "
        "merge through the existing archive-backed transition. SQL, retry receipts, fresh quorum "
        "writes and joined shutdown are checked. A stable-group sampling case checks that early "
        "local and remote repeats perform no catalog or peer work. Independent processes/domains, sustained load "
        "and physical peak measurement remain separate gates.",
    ),
    "managed-automatic-repair": (
        "native_cell_groups_scheduler",
        ("rustfs_repair_preserves_failure_domains_and_reserve",),
        "configured exact-boot failure repair restores RF3 with declared separation and reserve",
        "Both image modes and original fixture resource/deadline bounds. Six host-native TLS nodes "
        "declare four regions; two spares share surviving voter domains and must remain unused. "
        "An unfinished automatic balance yields through durable cancellation. Joined fixture fencing "
        "resumes the same operation after controller replacement; a second domain loss before repair "
        "refuses quorum writes and linearizable reads. Retained return reconciles the ambiguous command, "
        "then repair preserves cells/receipts/SQL, restores RF3 and retains the old disk and recovery room. "
        "Declared labels and joined fixture fencing do not qualify independent hosts, Docker launch "
        "revocation, sustained load or measured physical peaks.",
    ),
    "managed-automatic-topology": (
        "native_cell_groups_transition_service",
        ("automatic_topology::rustfs_configured_topology_balances_groups_and_resumes",
         "automatic_topology::rustfs_configured_topology_preserves_recovery_room",
         "automatic_topology::failure::rustfs_admitted_balance_yields_to_repair_across_controller_restart"),
        "configured whole-group balancing resumes its durable intent after controller replacement",
        "Both image modes, six host-native TLS voters and two engine slots per node. "
        "The positive case declares 1-GiB logical admission within the unchanged 1-GiB disk/3-GiB memory fixture attestation; "
        "the original 512-MiB logical profile must refuse all moves and continue quorum SQL. "
        "Startup waits for its exact boot capacity activation. Two occupied shared groups rebalance "
        "with unchanged cell routing, receipt replay, linearizable SQL reads and fresh quorum writes. "
        "Explicit operator policy takes precedence and hands back through a canonical request. "
        "An actual admitted move also survives old-voter loss and retained controller restart with its "
        "original learner/debit, exact-boot fixture fence replay, mixed quorum SQL and terminal RF3 repair. "
        "Independent failure domains, voter processes, sustained load, larger inventories and measured peaks remain separate gates.",
    ),
    "managed-retained-cleanup": (
        "native_cell_groups_scheduler",
        ("rustfs_retained_member_cleanup_resumes_on_qualified_boot",),
        "retained-engine cleanup resumes across qualified boots with node-owned startup",
        "Both image modes, original fixture bounds. Restart before GC and after GC/before settlement. "
        "Fresh capacity and original boot witness are mandatory; stale process and missing-witness attempts refuse. "
        "Configured startup owns automatic cleanup without an external handle, duplicate workers refuse, "
        "and a later boot replays the committed receipt without another refund. SQL/receipts/versions/S3 persist. "
        "Independent voter processes, domain-loss, mixed load and measured resource peaks remain separate gates.",
    ),
    "managed-member-cleanup": (
        "native_cell_groups_scheduler",
        ("rustfs_managed_member_cleanup_resumes_after_worker_restart",),
        "node-owned targeted cleanup resumes durable work after worker replacement",
        "Both image modes and unchanged fixture capacity. Two completed moves leave the first removal historical. "
        "A real settlement CAS is paused after local GC and cancelled by joined worker shutdown. "
        "The replacement discovers the node queue without caller-supplied reservations and settles once. "
        "Generic queue deletion refuses, empty restart makes no root mutation, and SQL/receipt/version/S3 checks persist. "
        "Successor boots, managed daemon startup, independent failure domains, load and measured peaks remain separate gates.",
    ),
    "managed-member-reclamation": (
        "native_cell_groups_scheduler",
        ("rustfs_removed_member_reclaimed_and_returns_with_fresh_id",),
        "completed live-member removal drains and collects the old copy before return with a fresh member ID",
        "Both image modes, host-native RF3 voters and unchanged fixture capacity. "
        "A surviving member cannot spend another member's completion. Local GC is joined, "
        "bounded and exactly replayable; an actual slot/disk-settlement CAS loses confirmation "
        "and replays once. Generic cleanup mutation refuses, old genesis refuses, and the original node returns "
        "to the same shared group with a higher member ID. Receipts, token reads and S3 writes "
        "remain intact. Known group disk reservations settle once; unknown disk debt and installed memory remain charged. Automatic cleanup discovery, retained "
        "successor cleanup, crash injection, failure domains/reserve/fanout, independent "
        "voter processes and measured peaks remain separate gates.",
    ),
    "managed-group-placement": (
        "native_cell_groups_scheduler",
        ("rustfs_whole_group_scale_out_in",),
        "rooted desired placement moves live shared-group replicas with their logical histories intact",
        "Both image modes with host-native RF3 voters and unchanged two-slot fixture capacity. "
        "Public operation retries recover their exact rooted intent. The node-owned movement "
        "worker is replaced during Joint consensus and converges the original operation. "
        "Shrinking the keep set moves replicas of the same group, preserving cell identities, "
        "receipts, minimum-version reads and S3 writes. Obsolete copies remain retained and "
        "charged. Their physical cleanup, node deletion, failure-domain loss/reserve, larger "
        "inventories, load and measured peaks remain separate gates.",
    ),
    "managed-source-settlement": (
        "native_cell_groups_transition_service",
        ("rustfs_consented_split_settles_source_capacity",),
        "rooted source occupancy is captured, collected and refunded once before transition completion",
        "Both image modes with host-native RF3 voters and unchanged two-slot fixture capacity. "
        "A pending participant blocks completion and generic intent mutation refuses. The last "
        "settlement loses its actual root CAS confirmation; replaced services replay completion. "
        "A split followed by merge reuses source capacity while preserving receipts and S3 writes. "
        "Byte/memory refunds, independent voter processes, measured peaks, automatic placement "
        "and the complete balancing/reserve/fanout matrix remain separate gates.",
    ),
    "managed-source-reclamation": (
        "native_cell_groups_transition_service",
        ("rustfs_consented_split_reclaims_retired_source",),
        "selected retired sources release engine and private page owners before local slot reuse",
        "Both image modes, host-native RF3 voters and unchanged fixture capacity. "
        "An atomic engine tombstone permanently refuses the source group ID. "
        "Collection preserves colocated child reads, receipt retries and S3 writes; "
        "retained restart reopens the refusal and exact cleanup replay. Fleet resource "
        "floor refunds, repeated placement cycles, crash injection, process RSS, disk peaks "
        "and constrained independent voter processes remain separate gates.",
    ),
    "managed-transition-capacity": (
        "native_cell_groups_transition_service",
        ("capacity::rustfs_split_capacity_keeps_parent_writable",
         "capacity::rustfs_split_capacity_counts_unmaterialized_births",
         "capacity::rustfs_split_capacity_respects_platform_storage"),
        "pre-seal capacity refusal preserves writable parents and rooted reservation debt",
        "Both image modes, host-native RF3 voters and fixture capacity. Colocated parents "
        "remain charged; a prior controller's unmaterialized birth cannot impersonate an "
        "empty destination. A two-slot placement with an oversized storage reservation also refuses. "
        "Exact retries after coordinator replacement refuse before "
        "sealing, parents serve quorum reads/writes, and cancellation retains unrelated "
        "reservations. No process RSS, temporary disk peak, independent process, load, "
        "automatic placement or physical reclamation qualification is claimed.",
    ),
    "managed-live-retirement": (
        "native_cell_groups_transition_service",
        ("rustfs_consented_split_retires_live_without_host_restart",
         "rustfs_consented_split_keeps_colocated_children_running"),
        "consented split drains and detaches every parent owner without restarting any voter host",
        "Both image modes, host-native RF3 voters and fixture capacity. All final source "
        "members must durably apply retirement before any owner detaches. Original parent "
        "processes stay live, engine histories remain charged, one child stays colocated with each "
        "parent within the unchanged two-history bound, and ingress "
        "reads/S3 writes continue. Physical disk deletion/reclamation, automatic plan selection, "
        "peak-capacity admission, independent processes, permanent fencing and load remain separate gates.",
    ),
    "managed-transition-service": (
        "native_cell_groups_transition_service",
        ("rustfs_consented_split_resumes_with_owned_workers",),
        "consented node-owned split execution resumes after controller replacement and retained voter return",
        "Both image modes, host-native RF3 voters and fixture capacity. A manual plan stays "
        "cancellable until durable execution consent. The coordinator resumes preparation "
        "after a registry write refusal. Retained parent restart supplies the existing physical "
        "quiescence proof before holds release. Live per-group quiescence, automatic plan "
        "selection, independent processes, permanent fencing and load are separate gates.",
    ),
    "managed-automatic-partitions": (
        "native_cell_groups_transition_service",
        ("automatic::rustfs_automatic_partitions_split_merge_and_resume",
         "automatic::rustfs_automatic_placement_preserves_recovery_reserve"),
        "configured RF3 placement, automatic split, cold controller resume, quiet merge and recovery reserve refusal",
        "Both image modes, host-native TLS voters and fixture capacity. Actual SQL writes trigger sizing. "
        "Deployment configuration supplies no placement callback or child identities. Native service suspension "
        "joins controllers while voters stay live; it is not an OS process crash. Independent hosts and sustained load remain separate gates.",
    ),
    "managed-partition-cancellation": (
        "native_cell_groups_transition_service",
        ("cancellation::rustfs_staged_partition_cancellation_fences_delayed_admission",
         "cancellation::rustfs_partial_partition_cancellation_recovers_birth_and_settlement",
         "cancellation::rustfs_staged_cancellation_fences_transition_slot_admission",
         "selection::rustfs_automatic_selection_resumes_partial_admission_and_executes"),
        "staged cancellation fences actual delayed child CAS writes and recovers permanent birth decisions",
        "Both image modes, host-native RF3 TLS voters and unchanged fixture bounds. Cancellation "
        "wins with zero, one or two reserved children, races transition-slot admission and loses root/birth/settlement "
        "confirmations and resumes on another controller without replacement identities. Old "
        "authorization cannot materialize a cancelled birth; reserved debt remains. Foreign "
        "principals, payload changes and generic deletion refuse. Historical completion cannot "
        "erase newer work or cancel another operation's child. Original SQL receipts, fresh quorum "
        "writes and reads survive. An admitted transition refuses staged cancellation and proceeds "
        "through its existing execution owner. Already materialized births, competing automatic "
        "selection races, independent voter processes and sustained load remain separate gates.",
    ),
    "managed-partition-service": (
        "native_cell_groups_transition_service",
        ("partition_service::rustfs_owned_partition_service_recovers_and_executes",),
        "node-owned automatic partition selection and cold recovery execute an explicitly consented split",
        "Both image modes, host-native RF3 TLS voters and unchanged fixture bounds. A blocked "
        "planner is cancelled and joined; duplicate owners refuse. A lost actual selection CAS "
        "reply precedes both child births. Another node recovers without placement callbacks or "
        "caller-held IDs. AdmissionOnly stays Planned; a foreign principal cannot consent. Explicit "
        "Complete policy drives the original plan through live retirement and child archives, "
        "preserving receipts, minimum-version reads and fresh S3 writes. Independent processes, "
        "competing selection races, stale-work cancellation, adaptive placement, reclamation peaks "
        "and sustained load remain separate gates.",
    ),
    "managed-automatic-selection": (
        "native_cell_groups_transition_service",
        ("selection::rustfs_automatic_selection_resumes_partial_admission_and_executes",),
        "automatic local group discovery resumes partial admission and executes a consented split",
        "Both image modes, host-native RF3 TLS voters and fixture capacity. The sampler discovers "
        "the group, waits for hysteresis and chooses a whole-cell split. A rooted cursor persists "
        "the full request before child reservations. Lost staging/reservation replies, recovery on "
        "another coordinator without caller-supplied IDs, missing payload/plan and changed-plan "
        "refusal, generic deletion refusal and frozen pending discovery are checked. Terminal cursor "
        "settlement loses its real CAS reply and replays once without re-enqueueing the operation. "
        "Both live local children are discovered in turn; a one-tracker profile refuses and "
        "retained retired parents are excluded. "
        "The existing node-owned worker then runs through coordinator replacement, live source "
        "retirement and original receipts/versions plus child S3 writes. Deployment placement and "
        "identities and execution consent remain explicit. Independent processes, physical source "
        "reclamation, large-fleet fanout and sustained load remain separate gates.",
    ),
    "managed-partition-scheduler": (
        "native_cell_groups_scheduler",
        ("rustfs_scheduler_hysteresis_and_hot_isolation",
         "rustfs_scheduler_cannot_grant_authority"),
        "adaptive partition admission retains partial reservations and refuses missing quorum",
        "Both image modes, host-native RF3 voters and fixture capacity. Sizing uses real "
        "SQLite geometry and owner counters. Lost reservation confirmation and joined "
        "shutdown and retained return of both followers are exercised. The minority write is "
        "reconciled with its original command identity before joined shutdown. Physical split execution, whole-group "
        "balancing, autonomous inventory selection and permanent fencing are separate gates.",
    ),
    "archive": (
        TARGET, CASES,
        "shared-group RustFS archive/setup and local/remote command/enrollment/receipt S3 settlement",
        "The bounded full-backend outage case controls only this owned container. "
        "Logical retained-entry admission and controlled-geometry Raft file purge are tested. "
        "Global physical disk bounds, process-kill restart, fencing/DR and sustained performance "
        "remain separate gates.",
    ),
    "archive-reservation": (
        TARGET,
        ("rustfs_controller_archive_reservation_recovers_after_immutable_response_loss",),
        "durable reservation intent recovers an upload after an accepted immutable PUT loses its response",
        "Both image modes use real host-native RF3 engines and conditional RustFS I/O. "
        "The original controllers, SQL workers and Raft runtimes join before an independent "
        "archive domain reopens the registry. The persisted selected root is independently "
        "recovered; exact ticket replay crosses an unrelated registry revision without another "
        "allocation. Collection preserves partial uploaded data and complete SQLite verification "
        "precedes publication. This archive-owner handoff is not a full node/process restart, "
        "power-loss or constrained-voter performance qualification.",
    ),
    "archive-publication-race": (
        "native_cell_groups_archive",
        ("rustfs_group_archive_publication_survives_competing_registry_cas",),
        "verified publication keeps its exact upload through a competing registry CAS",
        "The fixture gates the conditional write and drops the successful provider reply. "
        "Managed process failover and sustained load remain separate gates.",
    ),
    "effects": (
        "native_cell_groups_effects",
        ("rustfs_claim_receiver_and_completion_use_verified_coverage",),
        "shared-group RustFS outbox claim, receiver receipt/deduplication and complete S3 recovery closure",
        "Live effect S3 settlement and independent complete archive replay. Backend outage, "
        "live group transfer, external-effects disaster recovery and sustained load remain separate gates.",
    ),
    "sealed-sources": (
        "native_cell_groups_host",
        ("rustfs_sealed_source_archives",),
        "exact transition source seals, independently replayed RustFS holds and retained source-set CAS",
        "Three host-native voters and the unmanaged transition boundary. Managed capacity, child "
        "install, range publication and independent voter processes remain separate gates.",
    ),
    "managed-shutdown-retirement": (
        "native_cell_groups_managed",
        ("shutdown_retirement::rustfs_shutdown_removed_member_joins_held_archive",
         "shutdown_retirement::rustfs_rooted_shutdown_removed_member_joins_held_archive"),
        "removed-voter shutdown joins an admitted archive PUT before proving producer quiescence",
        "Both image modes perform real RF3 replacement with the original operation identities. "
        "The removed voter retains an entered RustFS PUT; public shutdown seals admission but "
        "cannot finish until the PUT exits. Successful physical joins then prove no unresolved "
        "local producers, while archive coverage and retained disk/reclamation remain separate. "
        "Original request and shutdown deadlines apply. Voters share one native process; "
        "independent voter cgroups, crash/disk-loss schedules and full release acceptance remain open.",
    ),
    "managed-ingress": (
        "native_cell_groups_managed",
        ("bootstrap::requests::rustfs_managed_native_axum_read_write_and_retained_restart",
         "bootstrap::lifecycle::cold_router::rustfs_managed_cold_router_returns_after_all_birth_voters_retire"),
        "managed operator provisioning, native/Axum authority, quorum requests, retained restart and replacement-voter discovery",
        "Managed boot and capacity attestations use fixture inputs. Separate voter processes, "
        "production peer authentication and sustained load remain separate gates.",
    ),
    "managed-transition": (
        "native_cell_groups_transitions",
        ("bootstrap::transition::rustfs_managed_split_plan",
         "bootstrap::transition::rustfs_managed_split_authorization"),
        "managed split cancellation, sealed archive replay, quorum child installation, publication and retained source tokens",
        "Host-native voters and fixture capacity. Phase-crash schedules, full effect continuity "
        "and permanent platform fencing remain separate gates.",
    ),
    "cg13-recovery": (
        "native_cell_groups_disaster",
        ("managed_disaster_blocks_old_lifecycle", "fence_all_possible_old_writers",
         "all_disks_deleted_restore_all_cells", "transition_disaster_selects_complete_closure",
         "disaster_retry_and_old_token_refusal", "disaster_outbox_ambiguity_refuses"),
        "CG-13 disaster cases on separate RustFS prefixes, including cold operator verification",
        "The native fence is a fixture. Permanent launch revocation and the 36-deployment "
        "rustfs_disaster profile require the dedicated campaign.",
    ),
    "cg15-reclaim": (
        "native_cell_groups_faults",
        ("rustfs_reclaim_and_transition_recovery",),
        "CG-15 archive reclamation and retained transition restart on RustFS",
        "This case covers the native reclaim and transition paths. The independent process "
        "cuts, zero-quorum replacements, loads and soak require separate campaigns.",
    ),
    "managed-disaster-retry": (
        "native_cell_groups_disaster",
        ("rustfs_disaster_retry_and_old_token_refusal",),
        "recovery-seeded SDK command retries retain results and fresh-history Quorum/S3 proofs",
        "Both image modes and host-native RF3 TLS voters with real RustFS. The fixture erases "
        "all source disks, restores the selected child tail, confirms archived receipts, then "
        "replays their original command IDs and inputs through the ordinary SDK. Old tokens "
        "refuse; unchanged cell versions and subsequent SQL values detect callback replay. "
        "Cold operator verification is retained. Permanent Docker launch revocation and the "
        "complete CG-13 profile remain separate gates.",
    ),
    "managed-disaster-outbox": (
        "native_cell_groups_disaster",
        ("rustfs_disaster_outbox_ambiguity_refuses",),
        "uncertain old-origin delivery remains blocked after managed fresh-history recovery",
        "Both image modes, host-native RF3 TLS voters and real RustFS. An external adapter holds "
        "an uncertain reply after the source claim reaches S3. All source disks are erased and "
        "callbacks joined. Recovery preserves the pending envelope, exposes reconciliation status, "
        "and dispatches an independent fresh lane without reissuing the old request. A fresh "
        "operator executable reopens the signed fence from S3 using serialized selectors and a "
        "pinned public key; foreign keys and changed selectors refuse. "
        "The external adapter is in process; no external exactly-once guarantee or permanent Docker "
        "launch revocation is claimed. Independent failure domains and load remain separate gates.",
    ),
    "managed-transition-disaster-closure": (
        "native_cell_groups_disaster",
        ("rustfs_transition_disaster_selects_complete_closure",),
        "managed recovery restores unpublished parent domains and published child S3 tails after voter disk erasure",
        "Both image modes and host-native RF3 TLS voters. The fixture joins all source owners "
        "before erasing their disks, independently replays the selected RustFS cuts, and requires "
        "fresh identities, quorum activation, receipt inspection, old-token refusal, retained restart "
        "and subsequent Quorum/S3 writes. A fresh operator executable reopens only from S3, "
        "serialized selectors and a pinned public key; foreign keys and changed selectors refuse. "
        "Platform fencing is a contract fixture; permanent Docker "
        "launch revocation, external-effect ambiguity and sustained-load qualification remain separate gates.",
    ),
    "managed-publication-loss": (
        "native_cell_groups_transitions",
        ("rustfs_publication_requires_remote_transfer_closure",),
        "published transfer baseline survives erasure of every voter disk and verifier inventory",
        "Both image modes and host-native RF3 voters. Every voter joins before its owned disk is erased, "
        "before child activation or child archives. Fresh clients and private inventories replay only the "
        "pinned S3 closure, including pending outbox, original inbox proof and prior S3 receipts. "
        "Live disaster activation, OS process-kill and permanent platform fencing remain separate gates.",
    ),
    "managed-effect-transfer": (
        "native_cell_groups_transitions",
        ("rustfs_transfer_preserves_tokens_receipts_effects",),
        "S3 outbox and receiver deduplication survive a real split, retained restart and source cleanup",
        "Both image modes and host-native voters. The receiver commits before its first reply is lost. "
        "A child retries the original envelope, then both child archives are independently replayed. "
        "OS process-kill, permanent platform fencing and sustained load remain separate gates.",
    ),
    "managed-phase-restart": (
        "native_cell_groups_transitions",
        ("rustfs_transition_restart_retains_single_writer",),
        "controller loss and exact operation resume through all nine forward transition phases",
        "Both image modes and host-native voters. Each phase cancels an observed provider read, "
        "reopens fresh metadata clients and verifies serving history. Joined voter restarts and lost "
        "CAS replies are included. OS process-kill and independent-host schedules remain separate gates.",
    ),
    "managed-retirement": (
        "native_cell_groups_transitions",
        ("rustfs_retirement_keeps_required_archive_pins",),
        "managed retirement retains source pins on child archive outage and independently restores children after cleanup",
        "Both image modes, host-native voters and fixture capacity. The retired source archive is denied "
        "during fresh child replay. All-voter disk loss, permanent platform fencing and sustained load "
        "remain separate gates.",
    ),
    "managed-split-merge": (
        "native_cell_groups_transitions",
        ("bootstrap::transition::merge::rustfs_managed_recovery_barrier_fences_transfer_and_reopens",
         "bootstrap::transition::merge::rustfs_managed_split_merge"),
        "managed split and merge through retirement, with restored SQL after source disk erasure",
        "Host-native voters, joined source shutdown and erasure of test-owned disks. "
        "Fixture capacity and fencing authority. Permanent Docker launch revocation "
        "and sustained load remain separate gates.",
    ),
    "managed-partial-merge": (
        "native_cell_groups_split_merge",
        ("rustfs_partial_merge_failure_no_double_writer",),
        "partial merge refuses every child setup step until all sealed sources verify",
        "Both image modes; one parent remains durably sealed while the other lacks quorum. "
        "Fresh control clients probe all three reserved child voters, then retry the original "
        "install after quorum returns and finish publication, activation and retirement. "
        "Voter loss uses joined shutdown; capacity is a fixture attestation. "
        "Independent process crashes and permanent launch revocation remain separate gates.",
    ),
    "managed-precopy-resources": (
        "native_cell_groups_split_merge",
        ("rustfs_transition_precopy_resource_bounds",),
        "bounded managed pre-copy keeps entered worker debt while live quorum requests progress",
        "Both image modes with a real child-page directory-sync barrier. Logical restore operation "
        "and byte admission stay charged through cancellation and physical worker completion. "
        "A live source quorum write and read progress while copy is paused. "
        "Host-native voters and fixture capacity; hard RSS, sustained load and process crashes "
        "remain separate gates.",
    ),
    "managed-movement-ledger": (
        "native_cell_groups_split_merge",
        ("rustfs_split_merge_under_writes",),
        "reconcile acknowledged writes, signed delivery and every receipt through split and merge",
        "Both image modes and host-native voters. The signed delivery loses its first S3 reply. "
        "Cached SDK handles follow merged routes before joined host restart, then refuse Closed. "
        "Fresh former-parent ingress verifies the complete command ledger, receiver deduplication, "
        "source version floors and independent merged S3 image replay. "
        "Sustained load, additional split/merge cycles and process-crash schedules remain separate gates.",
    ),
    "managed-foca-disaster": (
        "native_cell_groups_disaster",
        ("rustfs_foca_second_loss_retains_evacuation_through_cold_recovery",
         "rustfs_stable_disaster_preserves_late_archive_write"),
        "recover isolated and ordinary stable groups with fresh voters and independent cold fence verification",
        "Both image modes use owned disks, local TLS and fixture isolation. Permanent platform fencing, "
        "joint membership loss and distributed scale require separate qualification.",
    ),
    "foca-fleet": (
        "native_node",
        ("node_discovery::rustfs_node_owns_fleet_discovery_rotation_fallback_and_shutdown",
         "node_discovery::rustfs_lease_discovery_replaces_a_crashed_writer_at_the_same_address"),
        "ordinary Fleet lease publication, TLS rotation, targeted fallback and cold writer replacement",
        "Embedded nodes on one host share a private versioned RustFS store. "
        "This suite does not use a Raft catalog or establish cross-zone capacity.",
    ),
    "foca-availability": (
        "native_raft_fleet_catalog",
        ("service_registration::sdk::rustfs_generated_client_follows_live_scale_out_and_withdrawal",
         "service_registration::sdk::rotation::rustfs_caller_rotation_and_revocation_preserve_admitted_work",
         "service_registration::sdk::named::rustfs_named_calls_verify_each_route_under_concurrent_selection",
         named_service_evidence.RUSTFS_CASE,
         "service_registration::application::rustfs_lost_heartbeat_reply_recovers_without_a_catalog_revision",
         "service_registration::application::rustfs_crashed_service_expires_and_a_late_commit_cannot_revive_it",
         "service_registration::application::rustfs_replacement_rejects_the_interrupted_process_heartbeat",
         "service_registration::application::rustfs_heartbeat_cutover_and_rollback_fence_delayed_writers",
         "service_registration::application::rustfs_bounded_grants_reject_a_dial_across_independent_revocation",
         "service_registration::application::relay::rustfs_service_relay_confirms_signed_boot_and_rejects_revoked_reader",
         "service_registration::application::rustfs_heartbeat_renews_through_two_unavailable_writers",
         "service_registration::application::rustfs_foreground_heartbeat_handoff_checks_remote_epoch_and_offline_rollback"),
        "verified named RPC across scaling, caller rotation and revocation, plus versioned heartbeats with reply loss, delayed commit, boot replacement and format rollback",
        "One loopback RustFS store and local TLS. Process cancellation retains the exact conditional request. "
        "Clock synchronization and commit timestamps require provider-specific qualification.",
    ),
    "managed-foca-recovery": (
        "native_cell_groups_managed",
        ("bootstrap::lifecycle::trust_rollout::rustfs_foca_revocation_blocks_only_discovery_until_reissue",
         "bootstrap::lifecycle::trust_rollout::rustfs_foca_trust_rollout_waits_for_standby_and_preserves_quorum",
         "bootstrap::lifecycle::trust_rollout::rustfs_foca_trust_rollout_preserves_quorum_across_sparse_partitions",
         "bootstrap::lifecycle::recovery::rustfs_foca_overlapping_loss_rejoins_and_releases_after_clean_window",
         "bootstrap::lifecycle::recovery::rustfs_foca_voter_rotation_repair_and_archive_verification",
         "bootstrap::lifecycle::recovery::rustfs_foca_targeted_repair_preserves_writes_through_voter_replacement",
         "bootstrap::lifecycle::recovery::rustfs_foca_active_repair_preserves_writes_through_voter_replacement",
         "bootstrap::lifecycle::recovery::rustfs_foca_interrupted_repair_preserves_writes_through_voter_replacement",
         "bootstrap::lifecycle::recovery::rustfs_managed_failure_recovery_restarts_and_verifies_s3_before_removal"),
        "two-voter rejoin, reviewed hold release, issuer and leaf rotation, restartable repair and quorum writes with active, suspended or interrupted gossip",
        "Both image modes, four hosts in one process and fixture platform isolation. "
        "Independent machine failures and 1,000-host convergence require separate qualification.",
    ),
    "managed-minority": (
        "native_cell_groups_managed",
        ("bootstrap::lifecycle::s3::rustfs_managed_minority_cannot_reconfigure_from_s3",),
        "a committed archive and rooted reservation cannot authorize a minority replacement",
        "Fixture capacity and joined closure of two voter services. "
        "Separate process faults and sustained load remain separate gates.",
    ),
    "managed-standby": (
        "native_cell_groups_managed",
        ("bootstrap::lifecycle::s3::rustfs_registered_standby_refuses_quorumless_s3_activation",
         "bootstrap::lifecycle::rustfs_managed_s3_group_replacement_and_joined_restart"),
        "S3 standby admission requires fresh quorum and a retained joined voter recovers its exact disk",
        "Fixture capacity and joined voter shutdown. Active joint-reservation recovery, "
        "independent voter processes and sustained load remain separate gates.",
    ),
    "managed-joint-restart": (
        "native_cell_groups_managed",
        ("bootstrap::lifecycle::joint_restart::rustfs_managed_joint_replacement_restart_settles_original_debit",
         "bootstrap::lifecycle::joint_restart::rustfs_managed_joint_seed_owner_restart_settles_original_debit"),
        "retained replacement and original source boots finish and settle the exact joint move",
        "Fixture capacity and joined shutdown of one voter at a time. "
        "Independent process crashes and simultaneous reboots remain separate gates.",
    ),
    "managed-liveness": (
        "native_cell_groups_managed",
        ("bootstrap::lifecycle::s3::rustfs_managed_s3_seed_refusal_and_source_failover",
         "bootstrap::lifecycle::maintenance::rustfs_managed_archive_maintenance_stop_return_and_resume"),
        "bounded successor election after S3 source close and archived maintenance settlement",
        "The source is stopped through joined close. Fixture capacity and host-native voters "
        "leave process crash and platform fencing as separate gates.",
    ),
    "managed-lifecycle": (
        "native_cell_groups_public",
        ("rustfs_managed_group_lifecycle",),
        "managed operator birth, repair debt, handoff, stop, return and resume",
        "Managed boot and capacity attestations use fixture inputs. Production peer "
        "authentication, independent voter processes and sustained load remain separate gates.",
    ),
}

# Suites whose fixture lives in a language adapter crate: its package and the
# features its test target needs. Every other suite qualifies `cellule` itself.
ADAPTER_PACKAGES = {
    "javascript-websockets": ("cellule-javascript", "embed,node"),
    "javascript-axum-websockets": ("cellule-javascript", "embed,node"),
    "python-websockets": ("cellule-python", "embed"),
    "python-axum-websockets": ("cellule-python", "embed"),
    "javascript-bindings": ("cellule-javascript", "embed,node"),
    "python-bindings": ("cellule-python", "embed"),
    "python-cron-leader": ("cellule-python", "embed"),
    "python-alarm-leader": ("cellule-python", "embed"),
    "python-filesystem-leader": ("cellule-python", "embed"),
    "python-guest-deadline": ("cellule-python", "embed"),
    "javascript-guest-deadline": ("cellule-javascript", "embed,node"),
    "javascript-filesystem-leader": ("cellule-javascript", "embed,node"),
    "javascript-queue-s3": ("cellule-javascript", "embed,node"),
    "python-queue-s3": ("cellule-python", "embed"),
    "python-named-service-cancellation": ("cellule-python", "embed"),
    "javascript-named-service-cancellation": ("cellule-javascript", "embed,node"),
    "javascript-typed-rpc": ("cellule-javascript", "embed,node"),
    "python-typed-rpc": ("cellule-python", "embed"),
    "python-dependent-typed-rpc": ("cellule-python", "embed"),
    "javascript-dependent-typed-rpc": ("cellule-javascript", "embed,node"),
    "javascript-dependent-typed-rpc-s3": ("cellule-javascript", "node"),
}

ROUTING_SUITES = ("routing-range-repairs", "routing-authority", "routing-endpoint", "routing-advice", "routing-boot", "routing-removed", "routing-read-cohorts")


def named_binding_observations(output, case):
    """Require the exact case's four completed image/source-policy profiles."""
    if case not in NAMED_BINDING_CASES:
        raise ValueError("unknown named binding evidence case")
    expected = NAMED_BINDING_CASES[case]
    rows = []
    prefix = "named binding configuration "
    for line in output.splitlines():
        if prefix not in line:
            continue
        payload = line.split(prefix, 1)[1]
        match = re.fullmatch(
            r"recovery=(false|true) extents=(false|true) source=(Quorum|S3): PASS", payload,
        )
        if match is None or (match[1] == "true") != expected:
            raise ValueError("incomplete or foreign named binding profile")
        rows.append({"recovery": expected, "extents": match[2] == "true",
                     "source_durability": match[3], "outcome": "PASS"})
    if (len(rows) != 4 or {(row["extents"], row["source_durability"]) for row in rows}
            != {(mode, policy) for mode in (False, True) for policy in ("Quorum", "S3")}):
        raise ValueError("incomplete named binding image/source-policy evidence")
    return rows


def archive_fairness_observations(output, case):
    """Require the joined, independently verified profile for both image forms."""
    if case != ARCHIVE_FAIRNESS_CASE:
        raise ValueError("unknown archive fairness evidence case")
    prefix = "ARCHIVE_FAIRNESS_EVIDENCE "
    rows = []
    for line in output.splitlines():
        if prefix in line:
            payload = line.split(prefix, 1)[1]
            if len(payload) > 8192:
                raise ValueError("oversized archive fairness evidence")
            rows.append(json.loads(payload))
    counters = {"schema": 1, "groups": 3, "restored_images": 14,
                "checkpoint_limit": 1, "tail_operations_after_close": 0}
    proofs = ("runtime_joined", "foreign_hold_refused", "corrupt_tail_refused",
              "healthy_sibling_unchanged", "repaired_tail_same")
    if (len(rows) != 2
            or any(not isinstance(row, dict)
                   or row.get("case") != case.removeprefix("rustfs_")
                   or type(row.get("extents")) is not bool
                   or "shared_extent_roots_min" not in row
                   or (row["extents"] and (type(row.get("shared_extent_roots_min")) is not int
                                           or row["shared_extent_roots_min"] < 14))
                   or (not row["extents"] and row.get("shared_extent_roots_min") is not None)
                   or any(type(row.get(key)) is not int or row[key] != expected
                          for key, expected in counters.items())
                   or any(row.get(key) is not True for key in proofs) for row in rows)
            or {row["extents"] for row in rows} != {False, True}):
        raise ValueError("incomplete archive fairness image/owner evidence")
    return rows


def routing_observations(output, case):
    """Require complete caller/mode output; native cases enforce receipt oracles."""
    if case == READ_COHORT_CASE:
        return read_cohort_observations(output, case)
    if case in SUITES["routing-advice"][1] + SUITES["routing-boot"][1] + SUITES["routing-removed"][1]:
        return advice_observations(output, case)
    if case in ("rustfs_read_first_refreshes_endpoint", "rustfs_unrelated_endpoint_keeps_inflight_reply"):
        return endpoint_observations(output, case)
    if case not in SUITES["routing-range-repairs"][1] + SUITES["routing-authority"][1] + SUITES["routing-endpoint"][1]:
        raise ValueError("unknown routing evidence case")
    membership = case == "rustfs_membership_refresh_keeps_range"
    authority = case == "rustfs_cached_advice_respects_origin_revocation"
    endpoint = case in SUITES["routing-endpoint"][1]
    repairing_leader = case == "rustfs_endpoint_refresh_keeps_membership"
    prefix = ("MEMBERSHIP_ROUTING_EVIDENCE " if membership else
              "AUTHORITY_ROUTING_EVIDENCE " if authority else
              "ENDPOINT_ROUTING_EVIDENCE " if endpoint else "RANGE_ROUTING_EVIDENCE ")
    rows = [json.loads(line.split(prefix, 1)[1])
            for line in output.splitlines() if prefix in line]
    callers = ("SdkNativeAxum",) if case == "rustfs_split_repairs_only_overlap" else ("Sdk", "Native", "Axum")
    events = ("warm", "membership_repaired", "fences_and_receipts_verified") if membership else ("verified",)
    expected = {(caller, mode, event) for caller in callers for mode in (False, True) for event in events}
    if (len(rows) != len(expected)
            or any(not isinstance(row, dict) or type(row.get("schema")) is not int or row.get("schema") != 1
                   or type(row.get("extents")) is not bool
                   or row.get("case") != case.removeprefix("rustfs_") for row in rows)
            or {(row.get("caller"), row.get("extents"), row.get("event")) for row in rows} != expected):
        raise ValueError("incomplete routing caller/image-mode evidence")
    if authority:
        for row in rows:
            before = row.get("callbacks_before")
            stages = row.get("sql_stages_before")
            routing = (row.get("routing_before"), row.get("routing_after_refusal"))
            if (type(before) is not int or not 1 <= before < 2**63 - 1
                    or type(stages) is not int or not 0 <= stages < 2**64
                    or type(row.get("callbacks_after_refusal")) is not int
                    or row["callbacks_after_refusal"] != before
                    or type(row.get("callbacks_after")) is not int
                    or row["callbacks_after"] != before + 1
                    or type(row.get("sql_stages_after_refusal")) is not int
                    or row["sql_stages_after_refusal"] != stages
                    or row.get("required") != "S3" or row.get("achieved") != "S3"
                    or row.get("ambiguous") is not True
                    or any(type(row.get(name)) is not int or row[name] not in (0, 1)
                           for name in ("proven_rejections", "unconfirmed_replies"))
                    or row["proven_rejections"] + row["unconfirmed_replies"] > 1
                    or row.get("result_be") != (before + 1).to_bytes(8, "big").hex()
                    or any(not isinstance(row.get(field), str) or not row[field]
                           for field in ("command", "group", "origin", "version", "witness"))
                    or (row.get("sdk_ambiguous") is not True if row["caller"] == "Sdk"
                        else row.get("sdk_ambiguous") is not None)
                    or any(not isinstance(values, list) or len(values) != 6
                           or any(type(value) is not int or not 0 <= value < 2**64 for value in values)
                           for values in routing)):
                raise ValueError("invalid revoked-origin receipt/owner evidence")
            if [after - before for before, after in zip(routing[0][:5], routing[1][:5])] != [1, 0, 0, 0, 1]:
                raise ValueError("revoked origin did not use one cached direct attempt")
    if endpoint:
        for row in rows:
            before = row.get("callbacks_before")
            stages = row.get("sql_stages_before")
            routing = (row.get("routing_before"), row.get("routing_after"))
            valid_stages = (type(stages) is int and 0 <= stages < 2**64
                            and type(row.get("sql_stages_at_release")) is int
                            and row["sql_stages_at_release"] == stages) if repairing_leader else (
                                stages is None and row.get("sql_stages_at_release") is None
                                and row.get("metadata_released") is False)
            if (type(before) is not int or not 1 <= before < 2**63 - 1
                    or type(row.get("callbacks_after")) is not int
                    or row["callbacks_after"] != before + 1
                    or not valid_stages
                    or row.get("required") != "S3" or row.get("achieved") != "S3"
                    or row.get("result_be") != (before + 1).to_bytes(8, "big").hex()
                    or type(row.get("retry_until_ms")) is not int
                    or not 0 < row["retry_until_ms"] < 2**64
                    or any(not isinstance(row.get(field), str) or not row[field]
                           for field in ("command", "route", "membership_revision", "version", "witness"))
                    or any(not isinstance(row.get(field), str)
                           or not re.fullmatch(r"[0-9a-f]{32}", row[field])
                           for field in ("node", "disk", "old_process", "current_process"))
                    or row["old_process"] == row["current_process"]
                    or any(not isinstance(row.get(field), str)
                           or not re.fullmatch(r"[0-9a-f]{64}", row[field])
                           for field in ("directory_before", "directory_after"))
                    or row["directory_before"] != row["directory_after"]
                    or any(not isinstance(values, list) or len(values) != 7
                           or any(type(value) is not int or not 0 <= value < 2**64 for value in values)
                           for values in routing)):
                raise ValueError("invalid endpoint boot/receipt/owner evidence")
            delta = [after - before for before, after in zip(*routing)]
            if (any(value < 0 for value in delta) or delta[0] != 1
                    or not 1 <= delta[1] <= 4 or delta[2:4] != [0, 0]
                    or (not 1 <= delta[4] <= 4 or not 1 <= delta[5] <= 4
                        or delta[6] > delta[4] if repairing_leader else delta[4:] != [0, 0, 0])):
                raise ValueError("endpoint refresh changed placement or exceeded original attempts")
    return rows, len(callers) * 2


def cache_observations(output):
    """Require every real-backend image/minimum profile, once, in order."""
    rows = re.findall(
        r"^CG17_CACHE_PROFILE extents=(true|false) minimum=(Quorum|S3) "
        r"real_rustfs=(true|false) callbacks=(\d+) cells=(\d+) PASSED$", output, re.M)
    required = [(mode, minimum, "true", "6", "2")
                for mode in ("false", "true") for minimum in ("Quorum", "S3")]
    if rows != required:
        raise ValueError("incomplete, duplicated or foreign Cache profile evidence")
    return [{"extents": mode == "true", "minimum": minimum,
             "realRustFS": True, "callbacks": int(calls), "cells": int(cells)}
            for mode, minimum, _, calls, cells in rows]


def exact_case_passed(output, case):
    """Keep exact selection strict when validated observations interrupt libtest."""
    pattern = r"cell_group_log_reclamation_observations (\{[^\n]+\})\n"
    observations = [json.loads(value) for value in re.findall(pattern, output)]
    interleaved = bool(observations)
    if observations:
        if [value.get("mode") for value in observations] != ["materialized", "extents"]:
            raise ValueError("incomplete or duplicated reclamation observations")
        output = re.sub(pattern, "", output)
    pattern = r"QUEUE_LOAD (\{[^\n]+\})\n"
    observations = [json.loads(value) for value in re.findall(pattern, output)]
    interleaved |= bool(observations)
    queue_load_limits = {
        "rustfs_queue_load_preserves_acknowledged_messages": (2, 1),
        "rustfs_queue_four_in_flight_preserves_acknowledged_messages": (4, 2),
    }
    load_limits = queue_load_limits.get(case)
    if load_limits and not observations:
        raise ValueError("missing Queue load observations")
    if observations:
        if (not load_limits
                or [value.get("extents") for value in observations] != [False, True]
                or any(not value.get("realRustFS")
                       or value.get("steadyMessages") != 512
                       or value.get("archiveOutageMessages") != 16
                       or value.get("uniqueMessageIds") != 528
                       or value.get("delivered", 0) < 528
                       or value.get("inFlightRequests") != load_limits[0]
                       or value.get("perQueueInFlight") != load_limits[1]
                       or (load_limits[0] == 4 and (
                           value.get("peakInFlightRequests") != 4
                           or value.get("producers") != 4
                           or value.get("queues") != 2
                           or value.get("batchMessages") != 8
                           or value.get("ordinarySlots") != 8
                           or value.get("ordinaryBytes") != 131072
                           or value.get("callbackSlots") != 2))
                       or value.get("elapsedMs", 0) <= 0
                       for value in observations)):
            raise ValueError("incomplete or invalid Queue load observations")
        output = re.sub(pattern, "", output)
    # `--nocapture` interleaves the test's own output between libtest's
    # "test name ... " line and its trailing "ok" line. The exact result line is
    # authoritative; require the selected test's start line as well.
    started = re.search(rf"^test {re.escape(case)} \.\.\.", output, re.M)
    same_line = re.search(rf"^test {re.escape(case)} \.\.\. ok$", output, re.M)
    result_ok = "test result: ok. 1 passed; 0 failed; 0 ignored;" in output
    return bool(started and result_ok and (same_line or (interleaved and re.search(r"^ok$", output, re.M))))


def sha(path):
    digest = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def cargo_target_directory(env):
    """Return the directory whose binaries `CARGO_BIN_EXE_*` names for this checkout.

    Stock Cargo reports `CARGO_TARGET_DIR` when it is set; a Cargo fork with a
    fixed build layout ignores that variable and reports the checkout's `target`.
    """
    metadata = subprocess.run(
        ["cargo", "+1.98.1", "metadata", "--format-version", "1", "--no-deps", "--locked"],
        cwd=ROOT, env=env, check=True, capture_output=True, text=True)
    return Path(json.loads(metadata.stdout)["target_directory"])


def sources(suite):
    if suite not in SUITES:
        raise ValueError("unknown qualification suite")
    result = subprocess.check_output(["git", "ls-files", "-z"], cwd=ROOT)
    return [
        {"path": name, "sha256": sha(ROOT / name)}
        for name in result.decode().split("\0")
        # Public fixtures compile example modules too. Capture every tracked
        # example rather than maintaining a suite-specific list of includes.
        if name and not name.startswith(("docs/", "plans/", "packages/"))
        and (ROOT / name).is_file()
    ]


def backend(root):
    record = json.loads((root / "environment.json").read_text())
    if (record["phase"] != "backend-ready"
            or not re.fullmatch(r"cellule-multi-raft-[0-9a-f]{16}", record["owner"])
            or not re.fullmatch(r"colima-cellule-multi-raft(?:-[a-z0-9-]+)?", record["context"])
            or not re.fullmatch(r"http://127\.0\.0\.1:[0-9]+", record["endpoint"])):
        raise ValueError("requires an owned, running loopback RustFS backend")
    docker = ["docker", "--context", record["context"]]
    actual = json.loads(command(docker + [
        "inspect", "--format",
        '{"owner":{{json (index .Config.Labels "cellule.multi-raft.run")}},'
        '"image":{{json .Image}},"running":{{json .State.Running}},'
        '"limits":{{json .HostConfig}},"ports":{{json .NetworkSettings.Ports}}}',
        record["container"],
    ]))
    limits = actual["limits"]
    if (actual["owner"] != record["owner"] or actual["image"] != record["image_id"]
            or not actual["running"]
            or (limits["NanoCpus"], limits["Memory"], limits["MemorySwap"])
            != (10**9, 2 * 1024**3, 2 * 1024**3)):
        raise ValueError("backend identity/running state/resource limits changed")
    ports = actual["ports"]["9000/tcp"]
    if ports != [{"HostIp": "127.0.0.1", "HostPort": record["endpoint"].rsplit(":", 1)[1]}]:
        raise ValueError("backend endpoint differs from the captured container")
    credentials = dict(line.split("=", 1) for line in (root / "rustfs.env").read_text().splitlines())
    record["observed_rustfs"] = {
        "owner": actual["owner"], "image": actual["image"],
        "nano_cpus": limits["NanoCpus"], "memory_bytes": limits["Memory"],
        "memory_swap_bytes": limits["MemorySwap"], "ports": ports,
    }
    return record, credentials


def docker_configuration(profile, environment):
    """Bind physical execution to this run's selected private Engine, without pulling."""
    socket = Path(environment.get("CELLULE_DOCKER_BACKEND_SOCKET", ""))
    image = environment.get("CELLULE_DOCKER_BACKEND_IMAGE", "")
    if not socket.is_absolute() or not socket.is_socket():
        raise RuntimeError("native Docker requires an explicit absolute Engine socket")
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", image):
        raise RuntimeError("native Docker requires a preinstalled immutable image ID")
    context = "colima-" + profile
    selected = json.loads(command(["docker", "context", "inspect", context]))
    endpoint = selected[0]["Endpoints"]["docker"]["Host"]
    if not endpoint.startswith("unix://") or Path(endpoint[7:]).resolve(strict=True) != socket.resolve(strict=True):
        raise RuntimeError("native Docker socket differs from the owned backend profile")
    actual = command(["docker", "--context", context, "image", "inspect", image,
                      "--format", "{{.Id}}"])
    if actual.strip() != image:
        raise RuntimeError("native Docker image differs from its pinned identity")
    return {"context": context, "socket": str(socket), "image": image}


def kv_payload_profiles(output, selection):
    profiles = KV_PAYLOAD_PROFILES[selection]
    expected = {f"KV {profile} RustFS=true extents={extents} Axum=false: PASS"
                for profile in profiles for extents in ("false", "true")}
    prefixes = tuple(f"KV {profile} " for profile in profiles)
    observed = [line for line in output.splitlines() if line.startswith(prefixes)]
    if len(observed) != len(expected) or set(observed) != expected:
        raise ValueError(f"{selection} lacks its exact RustFS payload profiles")
    return sorted(observed)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--suite", choices=tuple(SUITES), default="archive",
                        help="fixed required RustFS case set; archive preserves the existing gate")
    parser.add_argument("--backend", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--target-directory", type=Path,
                        help="absolute checkout-private target for stock Cargo; "
                             "a Cargo fork with a fixed build layout ignores it")
    parser.add_argument("--keep-going", action="store_true",
                        help="collect every standalone primitive case; any failure keeps the campaign failed")
    args = parser.parse_args()
    docker_suite = args.suite in ("native-docker", "native-docker-sessions")
    formal = args.suite in ("cg13-recovery", "cg15-reclaim")
    isolated_cases = formal or docker_suite or args.suite in ("managed-foca-recovery", "managed-foca-disaster", "foca-availability", "foca-fleet", "binding-capacity", "queue-primitives", KV_PAYLOAD_SUITE)
    if args.keep_going and not isolated_cases and args.suite not in ADAPTER_PACKAGES and args.suite not in ("controller-provider", "named-bindings", "provider-journals", "binding-ack-recovery", "binding-settlement-output-loss", "binding-settlement", "binding-settlement-diagnostic", "live-binding-recovery", "ordinary-primitives", "ordinary-sql-bindings", "ordinary-kv-bindings", "ordinary-alarms", "ordinary-workflows", "workflow-lifecycle", "workflow-deletion", "queue-transfer-identity", "ordinary-event-stream", "ordinary-filesystem", "filesystem-conformance", "ordinary-blob", "ordinary-cache", "external-payload-recovery", "filesystem-disaster", "auxiliary-streams", "shared-worker-loader", "shared-tcp-sockets"):
        parser.error("--keep-going requires a process-isolated primitive or binding recovery suite")
    target, cases, scope, limitations = SUITES[args.suite]
    if args.target_directory and not args.target_directory.is_absolute():
        parser.error("--target-directory must be absolute and unique to this checkout")
    subprocess.run(["git", "diff", "--exit-code", "HEAD", "--", ".",
                    ":(exclude)docs/**", ":(exclude)plans/**"], cwd=ROOT, check=True,
                   stdout=subprocess.DEVNULL)
    untracked = subprocess.check_output(["git", "ls-files", "--others", "--exclude-standard", "-z"], cwd=ROOT)
    if any(name.startswith(("crates/", "tools/")) for name in untracked.decode().split("\0")):
        parser.error("commit qualification sources before running")
    remote, credentials = backend(args.backend.resolve())
    out = args.output.resolve()
    out.mkdir(mode=0o700, parents=True, exist_ok=False)
    prefix = "cell-groups/" + secrets.token_hex(16)
    record = {
        "format": 1, "status": "RUNNING", "scope": scope,
        "suite": args.suite, "test_target": target,
        "source_revision": subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip(),
        "source_inputs": sources(args.suite), "backend": remote, "prefix": prefix, "commands": [],
        "keep_going": args.keep_going, "passed_cases": [], "failed_cases": [],
        "limitations": (("Lease-authorized Fleet with RustFS in one local VM. "
                         if args.suite == "foca-fleet" else
                         "Service listeners and two independent caller catalogs. Read counts cover foreground client attempts only. "
                         if args.suite == "foca-availability" else
                         "Payload data protocol with RustFS in one local VM; no Raft voters or image fixtures. "
                         if args.suite == "immutable-payloads" else
                         "Host-native three-voter TLS fixture, both image forms, with RustFS in one local VM. ")
                        + limitations + " Independent hosts remain a separate gate."),
    }

    def save():
        (out / "record.json").write_text(json.dumps(record, indent=2) + "\n")

    save()
    try:
        if docker_suite:
            record["docker_backend"] = docker_configuration(remote["profile"], os.environ)
        if args.suite == "native-docker":
            record["planned_configurations"] = dict(zip(cases, (1, 1, 1, 1, 4, 4, 4, 4, 2, 2, 2), strict=True))
            record["limitations"] = ("Four standalone physical-backend cases and seven host-native RF3 suites. "
                                     + limitations)
        elif docker_suite:
            record["planned_configurations"] = dict.fromkeys(cases, 4)
        elif args.suite in ("binding-capacity", "javascript-dependent-typed-rpc-s3"):
            record["planned_configurations"] = dict.fromkeys(cases, 1)
            record["limitations"] = limitations
        bucket = remote["owner"] + "-cg-" + secrets.token_hex(4)
        record["s3_probe"] = probe(remote["endpoint"], bucket,
                                   credentials["RUSTFS_ACCESS_KEY"], credentials["RUSTFS_SECRET_KEY"],
                                   versioned=args.suite in ("foca-availability", "foca-fleet"))
        record["bucket"] = bucket
        env = dict(os.environ)
        # Avoid inheriting session credentials or arbitrary AWS endpoint overrides.
        for key in list(env):
            if key.startswith(("AWS_", "CELLULE_CELL_GROUPS_RUSTFS_")):
                del env[key]
        # The recorded Cargo CLI must be the one the operator fixture invokes.
        env.pop("CELLULE_RAFT_OPERATOR_CLI", None)
        env.update(
            AWS_ACCESS_KEY_ID=credentials["RUSTFS_ACCESS_KEY"],
            AWS_SECRET_ACCESS_KEY=credentials["RUSTFS_SECRET_KEY"],
            AWS_EC2_METADATA_DISABLED="true",
            CELLULE_CELL_GROUPS_RUSTFS_ENDPOINT=remote["endpoint"],
            CELLULE_CELL_GROUPS_RUSTFS_BUCKET=bucket,
            CELLULE_CELL_GROUPS_RUSTFS_PREFIX=prefix,
            CARGO_PROFILE_DEV_DEBUG="0", CARGO_PROFILE_TEST_DEBUG="0",
            CARGO_PROFILE_TEST_OPT_LEVEL="1",
            CARGO_PROFILE_TEST_DEBUG_ASSERTIONS="true",
            CARGO_PROFILE_TEST_OVERFLOW_CHECKS="true",
            CARGO_BUILD_JOBS="1", CARGO_TERM_COLOR="never",
        )
        if args.target_directory:
            env["CARGO_TARGET_DIR"] = str(args.target_directory)
        record["cargo_environment"] = {
            key: env[key] for key in (
                "CARGO_TARGET_DIR", "CARGO_PROFILE_DEV_DEBUG", "CARGO_PROFILE_TEST_DEBUG",
                "CARGO_PROFILE_TEST_OPT_LEVEL", "CARGO_PROFILE_TEST_DEBUG_ASSERTIONS",
                "CARGO_PROFILE_TEST_OVERFLOW_CHECKS", "CARGO_BUILD_JOBS", "CARGO_TERM_COLOR",
            ) if key in env
        }
        # Integration tests run binaries from the target directory that Cargo
        # reports, which need not contain the test executable itself.
        binaries = cargo_target_directory(env) / "debug"
        record["target_directory"] = str(binaries.parent)
        if docker_suite:
            env.update(CELLULE_DOCKER_BACKEND_SOCKET=record["docker_backend"]["socket"],
                       CELLULE_DOCKER_BACKEND_IMAGE=record["docker_backend"]["image"])
        if docker_suite or args.suite in ADAPTER_PACKAGES or args.suite in ("controller-provider", "named-bindings", "provider-journals", "binding-capacity", "binding-ack-recovery", "binding-settlement-output-loss", "binding-settlement", "binding-settlement-diagnostic", "live-binding-recovery", "ordinary-sql-bindings", "ordinary-kv-bindings", "ordinary-alarms", "ordinary-workflows", "workflow-lifecycle", "workflow-deletion", "queue-transfer-identity", "ordinary-event-stream", "ordinary-filesystem", "filesystem-conformance", "ordinary-blob", "ordinary-cache", "external-payload-recovery", "filesystem-disaster", "immutable-payloads", "queue-primitives", "auxiliary-streams", "shared-websockets", "shared-worker-loader", "shared-tcp-sockets"):
            env.update(CARGO_PROFILE_TEST_OPT_LEVEL="1",
                       CARGO_PROFILE_TEST_DEBUG_ASSERTIONS="true",
                       CARGO_PROFILE_TEST_OVERFLOW_CHECKS="true")
            record["test_profile"] = {key: env[key] for key in (
                "CARGO_PROFILE_TEST_OPT_LEVEL", "CARGO_PROFILE_TEST_DEBUG_ASSERTIONS",
                "CARGO_PROFILE_TEST_OVERFLOW_CHECKS", "CARGO_PROFILE_TEST_DEBUG")}
        package, features = ADAPTER_PACKAGES.get(args.suite, ("cellule", None))
        if args.suite in ("binding-settlement", "binding-settlement-output-loss"):
            features = "qualification-sql-reply-loss"
        cargo = ["cargo", "+1.98.1", "test", "-p", package,
                 *(["--features", features] if features else []),
                 "--locked", "--test", target, "--"]
        if args.suite in ("ordinary-filesystem", "filesystem-conformance", "ordinary-event-stream", "ordinary-blob", "ordinary-cache", "external-payload-recovery", "filesystem-disaster", KV_PAYLOAD_SUITE):
            # Large coroutine layouts make incremental cache serialization a
            # poor fit for the constrained local qualification machine.
            env.update(CARGO_INCREMENTAL="0", CARGO_BUILD_JOBS="1")
            record["build_environment"] = {key: env[key] for key in ("CARGO_INCREMENTAL", "CARGO_BUILD_JOBS")}
        operator_cli = None
        for number, selection in enumerate(("--list", *cases)):
            # Each standalone RustFS case must start from its own catalog
            # namespace. Reusing one prefix makes a later case observe an
            # earlier case's committed identities and fail with PayloadConflict.
            if isolated_cases and number != 0:
                # Standalone cases reuse deterministic catalog identities with
                # different declared minima. They must not inherit each other's
                # catalog, receipts or archive state within the same campaign.
                env["CELLULE_CELL_GROUPS_RUSTFS_PREFIX"] = f"{prefix}/case-{number:02}"
            argv = cargo + [selection]
            if number and formal:
                # Use the exact libtest selectors retained by plan.py. The
                # disaster cases also run in CI, reclaim is external-only.
                argv.extend(["--exact", "--test-threads=1"])
                if args.suite == "cg15-reclaim":
                    argv.append("--ignored")
                argv.append("--show-output")
            elif number:
                argv.extend(["--exact", "--ignored", "--test-threads=1"])
            if (selection in ("rustfs_queue_load_preserves_acknowledged_messages",
                              "rustfs_queue_four_in_flight_preserves_acknowledged_messages")):
                argv.append("--nocapture")
            elif number and (docker_suite or args.suite == KV_PAYLOAD_SUITE
                             or args.suite == "foca-availability"
                             or args.suite in ROUTING_SUITES or args.suite in ADAPTER_PACKAGES
                             or selection in (ARCHIVE_FAIRNESS_CASE, ARCHIVE_OWNER_CASE, *NAMED_BINDING_CASES)
                             or args.suite in ("controller-provider", "provider-journals", "binding-capacity", "binding-ack-recovery", "binding-settlement-output-loss", "binding-settlement", "binding-settlement-diagnostic", "live-binding-recovery", "ordinary-kv-bindings", "ordinary-alarms", "ordinary-workflows", "workflow-lifecycle", "workflow-deletion", "queue-transfer-identity", "ordinary-event-stream", "ordinary-filesystem", "filesystem-conformance", "ordinary-blob", "ordinary-cache", "external-payload-recovery", "filesystem-disaster", "auxiliary-streams", "shared-websockets", "shared-worker-loader", "shared-tcp-sockets")):
                # Keep successful diagnostics without splitting libtest's exact
                # result line. One decision: libtest exits 101 on a repeated
                # --show-output. The strict success verifier remains unchanged.
                argv.append("--show-output")
            print(f"START {number + 1}/{len(cases) + 1}: {selection}", flush=True)
            started = time.monotonic()
            if selection == "rustfs_quorum_continues_bounded_s3_outage":
                control = BackendControl(remote, out / "backend-control")
                result = control.run(argv, ROOT, env)
                control_record = control.directory / "record.json"
                record["backend_controls"] = [{
                    "case": selection, "path": str(control_record.relative_to(out)),
                    "sha256": sha(control_record),
                }]
            else:
                result = subprocess.run(argv, cwd=ROOT, env=env, text=True,
                                        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            output = result.stdout
            for secret in credentials.values():
                output = output.replace(secret, "[REDACTED]")
            log = out / f"{number:02}.log"
            log.write_text(output)
            record["commands"].append({"argv": argv, "exit_code": result.returncode,
                                       "elapsed_seconds": round(time.monotonic() - started, 3),
                                       "output": log.name, "sha256": sha(log)})
            if isolated_cases:
                record["commands"][-1]["store_prefix"] = env["CELLULE_CELL_GROUPS_RUSTFS_PREFIX"]
            match = re.search(rf"Running [^\n]*\(([^\n)]+/{re.escape(target)}-[a-f0-9]+)\)", output)
            if match:
                executable = Path(match[1])
                selected_hash = sha(executable)
                if "executable" in record and record["executable"]["sha256"] != selected_hash:
                    raise RuntimeError("executable changed during qualification")
                destination = out / executable.name
                shutil.copy2(executable, destination)
                record["executable"] = {"path": destination.name, "sha256": selected_hash}
            if args.suite in (
                "managed-ingress", "managed-lifecycle", "managed-foca-recovery", "ordinary-sql-bindings",
                "ordinary-kv-bindings", "queue-primitives", *ROUTING_SUITES
            ) and result.returncode == 0:
                current_cli = binaries / "cellule" if match else None
                if current_cli is None or not current_cli.is_file():
                    raise RuntimeError("missing managed operator CLI provenance")
                cli_hash = sha(current_cli)
                if operator_cli is None:
                    operator_cli = out / "cellule"
                    shutil.copy2(current_cli, operator_cli)
                    record["operator_cli"] = {"path": operator_cli.name, "sha256": cli_hash}
                if cli_hash != record["operator_cli"]["sha256"] or sha(operator_cli) != cli_hash:
                    raise RuntimeError("managed operator CLI changed during qualification")
                env["CELLULE_RAFT_OPERATOR_CLI"] = str(operator_cli)
                if args.suite == "ordinary-sql-bindings":
                    env["CELLULE_CELL_GROUPS_SQL_CLI"] = str(operator_cli)
                if args.suite == "queue-primitives":
                    env["CELLULE_CELL_GROUPS_QUEUE_CLI"] = str(operator_cli)
                if args.suite == "ordinary-kv-bindings":
                    env["CELLULE_CELL_GROUPS_KV_CLI"] = str(operator_cli)
            if args.suite in ("cg13-recovery", "managed-transition-disaster-closure", "managed-disaster-outbox", "managed-disaster-retry", "managed-foca-disaster"):
                current_operator = binaries / "cellule-perf-cell-group" if match else None
                if current_operator is None or not current_operator.is_file():
                    raise RuntimeError("missing cold managed recovery operator provenance")
                operator_hash = sha(current_operator)
                retained = out / current_operator.name
                if "managed_recovery_operator" not in record:
                    shutil.copy2(current_operator, retained)
                    record["managed_recovery_operator"] = {
                        "path": retained.name, "sha256": operator_hash,
                    }
                if (operator_hash != record["managed_recovery_operator"]["sha256"]
                        or sha(retained) != operator_hash):
                    raise RuntimeError("cold managed recovery operator changed during qualification")
            save()
            if not match:
                raise RuntimeError("missing executable provenance")
            if result.returncode or (number != 0 and not exact_case_passed(output, selection)):
                record["failed_cases"].append(selection)
                save()
                if not args.keep_going or number == 0:
                    raise RuntimeError(f"{selection} failed; see {log}")
                # These fixtures run in separate native processes with distinct
                # store prefixes. No managed process/fault suite can use this.
                print(f"FAIL {selection}; continuing independent cases", flush=True)
                continue
            if number == 0:
                for case in cases:
                    if not re.search(rf"^{re.escape(case)}: test$", output, re.M):
                        raise RuntimeError("missing exact RustFS test in executable inventory")
            if args.suite in ROUTING_SUITES and number:
                rows, scenarios = routing_observations(output, selection)
                ledger = out / f"{number:02}-routing-evidence.json"
                ledger.write_text(json.dumps(rows, indent=2) + "\n")
                record.setdefault("routing_evidence", []).append({
                    "case": selection, "path": ledger.name, "sha256": sha(ledger),
                    "records": len(rows), "scenarios": scenarios,
                })
            if number and args.suite == "ordinary-cache":
                rows = cache_observations(output)
                ledger = out / f"{number:02}-cache-evidence.json"
                ledger.write_text(json.dumps(rows, indent=2) + "\n")
                record["cache_evidence"] = {
                    "case": selection, "path": ledger.name, "sha256": sha(ledger),
                    "records": len(rows),
                }
            if number and args.suite == KV_PAYLOAD_SUITE:
                try:
                    profiles = kv_payload_profiles(output, selection)
                except ValueError as error:
                    record["failed_cases"].append(selection)
                    record.setdefault("evidence_failures", []).append({
                        "case": selection, "reason": str(error),
                    })
                    save()
                    if not args.keep_going:
                        raise
                    print(f"FAIL {selection}: incomplete KV payload evidence; continuing independent cases",
                          flush=True)
                    continue
                record.setdefault("kv_payload_profiles", {})[selection] = profiles
            if number and selection == named_service_evidence.RUSTFS_CASE:
                try:
                    report = named_service_evidence.observations(output)
                except ValueError as error:
                    record["failed_cases"].append(selection)
                    record.setdefault("evidence_failures", []).append({"case": selection, "reason": str(error)})
                    save()
                    if not args.keep_going:
                        raise
                    print(f"FAIL {selection}: incomplete service windows", flush=True)
                    continue
                ledger = out / f"{number:02}-service-windows.json"
                ledger.write_text(json.dumps(report, indent=2) + "\n")
                record["service_windows"] = {
                    "case": selection, "path": ledger.name, "sha256": sha(ledger),
                    "records": len(report["windows"]), "summary": report["summary"],
                }
            if number and selection == ARCHIVE_OWNER_CASE:
                rows = archive_owner_observations(output, selection)
                ledger = out / f"{number:02}-physical-owner-evidence.json"
                ledger.write_text(json.dumps(rows, indent=2) + "\n")
                record.setdefault("archive_owner_evidence", []).append({
                    "case": selection, "path": ledger.name, "sha256": sha(ledger), "records": len(rows),
                })
            if number and selection == ARCHIVE_FAIRNESS_CASE:
                rows = archive_fairness_observations(output, selection)
                ledger = out / f"{number:02}-fairness-evidence.json"
                ledger.write_text(json.dumps(rows, indent=2) + "\n")
                record.setdefault("archive_fairness_evidence", []).append({
                    "case": selection, "path": ledger.name, "sha256": sha(ledger), "records": len(rows),
                })
            if number and selection in NAMED_BINDING_CASES:
                try:
                    rows = named_binding_observations(output, selection)
                except ValueError as error:
                    record["failed_cases"].append(selection)
                    record.setdefault("evidence_failures", []).append({
                        "case": selection, "reason": str(error),
                    })
                    save()
                    if not args.keep_going:
                        raise
                    print(f"FAIL {selection}: incomplete binding evidence; continuing independent cases",
                          flush=True)
                    continue
                ledger = out / f"{number:02}-binding-evidence.json"
                ledger.write_text(json.dumps(rows, indent=2) + "\n")
                record.setdefault("named_binding_evidence", []).append({
                    "case": selection, "path": ledger.name, "sha256": sha(ledger), "records": len(rows),
                })
            if number:
                record["passed_cases"].append(selection)
            print(f"PASS {selection}", flush=True)
        if sources(args.suite) != record["source_inputs"]:
            raise RuntimeError("source changed during qualification")
        backend(args.backend.resolve())
        if record["failed_cases"]:
            raise RuntimeError(f"primitive campaign failed: {', '.join(record['failed_cases'])}")
        record["status"] = "PASSED"
        record["passed_cases"] = list(cases)
    except Exception:
        record["status"] = "FAILED"
        raise
    finally:
        save()
    print(json.dumps({"record": str(out / "record.json"), "status": record["status"],
                      "rustfs_cases": (sum(case.startswith("rustfs_") for case in cases)
                                       if args.suite == "native-docker" else len(cases)),
                      "image_modes_per_case": (None if args.suite == "native-docker" else
                                               0 if args.suite in ("immutable-payloads", "foca-fleet", "foca-availability") else
                                               1 if args.suite in (
                                                   "binding-capacity", "binding-settlement-diagnostic",
                                                   "managed-shutdown-retirement", "python-dependent-typed-rpc",
                                                   "javascript-dependent-typed-rpc", "javascript-dependent-typed-rpc-s3",
                                                   "python-named-service-cancellation",
                                                   "javascript-named-service-cancellation",
                                                   "python-cron-leader", "python-alarm-leader",
                                                   "javascript-queue-s3", "python-queue-s3",
                                                   "python-axum-websockets",
                                                   "javascript-axum-websockets",
                                                   "python-filesystem-leader",
                                                   "javascript-filesystem-leader",
                                                   "python-guest-deadline",
                                                   "javascript-guest-deadline",
                                               ) else 2)}), flush=True)


if __name__ == "__main__":
    main()
