#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Run the local discovery, placement and managed quorum checks in sequence.

For all hybrid trials use the optimized workflow profile and a dedicated host.
With --backend, provide a running local.py backend. The runner allocates a
fresh versioned bucket and checks guest clock offset before and after the run.
Sample clock steps throughout the trial on each controlled kernel.
After withdrawal, --backend inventories retained versions and payload bytes for
each full trial. Compare them with submitted PUTs and bytes through shutdown.
Inventory LIST calls are separate from timed workload traffic.
Keep host and guest clocks within 500 ms throughout. Without --backend supply
the explicit loopback RustFS fixture environment and a fresh versioned prefix.

Only availability uses RustFS. Allow roughly 200 conditional PUTs/s plus
read-backs for the individual control. Check latency and retries if registration
stalls. Both profiles must complete repair and withdrawal. Compare adapter PUTs/s
over at least ten seconds each. Require at least a 90% reduction with batching.
Report raw read attempts separately from GETs attributed to the interval of
their individual PUT. Only the first matching current receipt can cross a cut.
"""

import argparse
from contextlib import ExitStack
import json
import math
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import time

import named_service_evidence
import trial_clock

ROOT = Path(__file__).resolve().parents[2]
PLACEMENT = ("balance_thousand_nodes_and_verify_each_single_loss",)
AVAILABILITY = (
    "service_availability::tests::validity_charges_read_latency_and_refuses_skew_and_overflow",
    "service_availability::tests::delayed_renewal_cannot_revive_the_predecessor",
)
PARTITION_POLICY = (
    "service_registration::sdk::node::fleet_node_drains_admitted_rpc_and_retires_registration",
    "service_registration::sdk::generated_client_follows_live_scale_out_and_withdrawal",
    "service_registration::sdk::managed_instances_share_one_boot_and_publish_independently",
    "service_registration::sdk::node::generated_clients_follow_lease_only_instances_and_expire_with_the_host",
    "service_registration::sdk::node::lease_shutdown_joins_node_and_reports_admitted_rpc_drain_timeout",
    "service_registration::sdk::node::workload_policy_renews_rejoins_and_fences_stale_clients",
    "service_registration::sdk::node::workload_group_rotates_both_directions_without_reopening_drained_slots",
    "service_registration::sdk::named::named_calls_share_pages_without_sharing_authority_or_blocking_other_dials",
    "service_registration::sdk::readers::independent_readers_verify_named_rpc_through_scale_and_fallback",
    "service_registration::sdk::rotation::caller_source_rejects_foreign_scopes_and_late_issuance",
    "service_registration::sdk::rotation::named_queue_bounds_waits_and_checks_credentials_after_admission",
    "service_registration::sdk::rotation::caller_rotation_and_revocation_preserve_admitted_work",
    "service_registration::sdk::malformed_frames_backpressure_and_ambiguous_timeout_never_replay",
    "service_registration::sdk::invalid_declarations_leave_no_registration",
    "service_registration::application::named_watch_tracks_publication_and_withdrawal_but_does_not_authorize",
    "service_registration::application::relay::service_relay_scopes_pages_and_preserves_direct_rollback",
    "discovery_partitions_are_pinned_and_independent_of_enrollment_order",
    "reservation_and_promotion_reconcile_lost_root_responses",
    "service_registration::lost_publication_and_withdrawal_replies_preserve_one_boot",
    "service_registration::shutdown_during_publication_reconciles_before_releasing",
    "service_registration::concurrent_replacement_survives_late_withdrawal",
    "service_registration::a_fresh_listener_cannot_take_over_a_journaled_boot",
    "service_registration::revocation_stops_the_owner_and_retires_its_binding",
    "service_registration::unavailable_catalog_reports_unconfirmed_withdrawal",
    "service_registration::reissue_requires_an_uncommitted_request_and_unchanged_reservation",
    "service_registration::invalid_startup_never_publishes_a_binding",
    "service_registration::journal_write_failure_prevents_publication",
    "service_registration::application::untrusted_heartbeat_timestamp_stops_listener_and_withdraws_boot",
    "service_registration::application::admission_checks_readiness_identity_and_drains_before_withdrawal",
    "service_registration::application::drain_timeout_cancels_work_and_retires_only_the_service",
    "service_registration::application::invalid_application_identity_is_refused_before_publication",
    "service_registration::application::slow_verification_spares_capacity_and_rechecks_readiness",
    "service_registration::application::replacement_during_final_read_fences_an_authenticated_dial",
    "service_registration::application::revocation_during_shared_confirmation_never_dispatches",
    "service_registration::application::shadow_verifies_each_phase_and_rollback_rejects_inflight_reads",
    "service_registration::application::shadow_batch_rechecks_authority_and_never_admits_a_reused_process",
    "service_registration::application::shadow_replacement_disables_sharing_without_dispatch",
    "service_registration::application::failed_shadow_read_falls_back_only_in_its_own_catalog",
    "service_registration::application::denial_and_dial_timeout_do_not_admit_work",
    "service_registration::application::lost_heartbeat_reply_recovers_without_a_catalog_revision",
    "service_registration::application::crashed_service_expires_and_a_late_commit_cannot_revive_it",
    "service_registration::application::replacement_rejects_the_interrupted_process_heartbeat",
    "service_registration::restart_retires_unconfirmed_boot_and_resumes_interrupted_cleanup",
    "service_registration::restart_fences_a_late_replacement_without_removing_the_predecessor",
    "service_registration::restart_rechecks_the_receipt_when_publication_beats_the_fence",
    "service_registration::restart_preserves_a_newer_boot_and_rejects_damaged_state",
)
NAMED_RPC = ("service_registration::sdk::load::named_rpc_across_scale_out_and_withdrawal",)
LIBRARY = (
    "raft::discovery::service_owner_tests::owner_pins_scope_and_releases_pending_handshakes",
    "raft::fleet_catalog::service_names::tests::page_boundaries_preserve_every_boot_and_limit_only_watches",
    "raft::fleet_catalog::service_names::tests::bounded_selection_rotates_large_names_and_forgets_replaced_boots",
    "raft::discovery::heartbeat::tests::handoff_drains_dispatched_work_and_rejects_incomplete_frames",
    "raft::discovery::heartbeat::tests::writer_loss_cancels_an_in_progress_drain",
    "raft::fleet_catalog::service_batches::tests::batch_reads_enter_the_catalog_clock_and_refuse_a_closed_owner",
    "raft::fleet_catalog::service_batches::tests::direct_receipts_expire_when_monotonic_time_pauses",
    "raft::fleet_catalog::service_grants::tests::independent_revoker_must_drain_even_after_a_lost_close",
    "raft::fleet_catalog::service_batches::relay::wire::tests::transfer_charges_round_trip_and_never_extends_either_clock",
    "raft::fleet_catalog::service_batches::relay::wire::tests::invalid_lengths_refuse_before_reading_bodies",
    "raft::discovery::leases::identity::tests::malformed_discovery_does_not_poison_ordinary_lease_reads",
    "raft::discovery::leases::identity::tests::fleet_binding_is_specific_to_the_endpoint_and_both_deadlines",
    "raft::discovery::leases::identity::tests::capacity_candidates_reject_old_samples_wrong_scopes_and_overflow",
    "raft::discovery::quorum_tests::suspended_discovery_ports_stay_with_their_fixture",
    "raft::discovery::quorum_tests::service_fleet::benchmark::retirement_cannot_supply_a_missing_lease_renewal",
    "raft::fleet_catalog::service_availability::tests::saturated_renewals_keep_the_original_confirmation_budget",
    "raft::fleet_catalog::service_availability::tests::queued_renewal_issues_once_admitted_within_predecessor_budget",
    "raft::discovery::service_owner_tests::enrollment_follows_mixed_campaign_and_retires_only_its_boot",
    "raft::discovery::service_owner_tests::heartbeat_operator_rejects_stale_and_reused_standbys",
    "raft::fleet_catalog::service_batches::tests::decoded_shards_require_identical_bytes_policy_and_catalog",
    "raft::fleet_catalog::service_batches::tests::only_exact_version_metadata_can_reuse_a_batch_body",
    "raft::discovery::application::reads::tests::singleton_and_full_groups_seal_without_an_instance_timer",
    "raft::fleet_catalog::service_batches::tests::original_proofs_are_scoped_to_one_read_and_version",
    "raft::fleet_catalog::service_batches::tests::only_the_exact_head_can_reuse_verified_publications",
    "bucket::traffic::meters_distinguish_contention_from_failure_and_cancellation",
    "bucket::traffic::rejected_heartbeat_keeps_attempt_cost_without_a_version",
    "raft::fleet_catalog::service_batches::tests::completed_or_abandoned_turn_cannot_flush_the_next_cohort",
    "raft::fleet_catalog::service_batches::tests::writer_timeout_is_retryable_only_for_valid_heartbeat_windows",
    "raft::fleet_catalog::service_batches::tests::duplicate_submissions_reconcile_without_admitting_two_rows",
    "raft::fleet_catalog::service_batches::tests::standby_attempts_respect_holds_and_concurrent_promotions",
    "raft::discovery::service_owner_tests::targeted_service_resume_requires_new_generation_and_preserves_boot",
    "raft::discovery::service_owner_tests::mixed_issuer_progress_waits_for_service_boot_replacement",
    "raft::discovery::service_owner_tests::issuer_tests::mixed_issuer_rotates_live_managed_and_service_listeners",
    "raft::discovery::rollout::mixed_rollout_samples_cover_only_managed_neighbors_without_hotspots",
    "raft::fleet_catalog::service_batches::tests::deadline_during_encoding_preserves_old_receipt_and_healthy_neighbors",
    "raft::fleet_catalog::service_batches::tests::shard_overflow_and_cancelled_publishers_do_not_abort_renewals",
    "raft::discovery::listener::tests::renewal_backoff_polls_trust_and_rejects_revocation_before_the_next_write",
    "raft::fleet_catalog::service_batches::tests::writer_identity_and_epoch_fence_predecessors",
    "raft::fleet_catalog::service_batches::tests::confirmation_sees_only_provisioned_writers_appended_during_submission",
    "raft::fleet_catalog::service_batches::tests::only_acknowledged_opted_in_renewals_share_confirmation",
    "raft::fleet_catalog::service_batches::tests::publisher_reads_are_isolated_from_status_and_other_shards",
    "raft::fleet_catalog::service_batches::tests::shard_placement_is_bounded_and_renewals_align",
    "raft::discovery::quorum_tests::service_fleet::heartbeat_sample_requires_the_current_version_of_each_written_key",
    "raft::discovery::quorum_tests::service_fleet::heartbeat_cut_waits_for_prior_puts_while_new_ones_continue",
    "raft::discovery::quorum_tests::service_fleet::heartbeat_window_counts_crossing_receipts_once",
    "raft::fleet_catalog::service_batches::tests::signed_pulses_bind_the_precise_publication_and_predecessor",
    "raft::discovery::service_owner_tests::convergence_waits_for_the_last_boot_revision_even_in_reverse_order",
    "raft::discovery::service_owner_tests::staged_reservations_size_probes_without_publishing_members",
    "raft::discovery::service_owner_tests::registered_service_gives_peers_one_poll_before_announcing",
    "raft::discovery::service_owner_tests::service_defunct_renews_the_exact_boot_and_rejects_stale_replay",
    "raft::discovery::service_owner_tests::service_replacement_revocation_and_withdrawal_fence_old_owners",
    "raft::discovery::service_owner_tests::managed_and_service_owners_share_only_partition_local_gossip",
    "raft::fleet_catalog::reservations::tests::pending_claims_fence_cross_partition_enrollment_and_boot",
    "raft::fleet_catalog::reservations::tests::reservation_race_reconciles_against_one_head_and_fences_stale_cancellation",
    "raft::fleet_catalog::reservations::tests::reservation_pages_are_scoped_to_the_immutable_partition",
    "raft::coordination_index::tests::batched_reads_share_paths_and_preserve_missing_and_repeated_slots",
    "raft::catalog::range_directory::inventory::tests::inventory_rejects_unrooted_routes_and_missing_births",
    "raft::discovery::tests::cold_join_spreads_across_catalog_and_visits_every_seed",
    "raft::discovery::tests::late_resume_prefers_one_verified_wave_without_skipping_cold_ranks",
    "raft::discovery::tests::discovery_generation_budget_releases_only_expired_slots",
    "raft::discovery::tests::final_resume_feed_repairs_a_single_gap_without_contacting_the_missing_peer",
    "raft::discovery::partition_tests::churn_timing_counts_only_new_automatic_renewals",
    "raft::discovery::tests::seed_selection_covers_large_rosters_and_tracks_changed_generations",
    "raft::discovery::tests::automatic_renewal_spreads_shared_failures_without_delaying_operator_actions",
    "raft::discovery::tests::automatic_writers_keep_distinct_slots_across_a_shared_outage",
    "raft::discovery::tests::local_pressure_slows_gossip_without_extending_probe_deadlines",
    "raft::discovery::tests::connected_seed_fanout_leaves_capacity_for_a_probe",
    "raft::fleet_catalog::service_observations::tests::seal_before_io_and_never_reuse_completed_reads",
    "raft::fleet_catalog::service_observations::tests::initial_cut_coalesces_until_io_and_drops_cancelled_reads",
    "raft::fleet_catalog::service_observations::tests::isolate_phase_owner_policy_and_read_generation",
    "raft::fleet_catalog::service_observations::tests::cancellation_and_failure_do_not_authorize_or_retry",
    "raft::discovery::tests::suspension_during_renewal_closes_transport_and_preserves_publication",
    "raft::discovery::tests::renewal_samples_are_spread_bounded_and_stop_at_convergence",
    "raft::discovery::tests::slow_successes_pace_rejoin_without_overriding_local_overload",
    "raft::discovery::tests::roster_change_cancels_only_matching_discovery_dials",
    "raft::discovery::tests::same_connection_replies_preserve_foca_routing_and_timers",
    "raft::discovery::tests::failed_probe_notifies_only_the_exact_suspect_and_preserves_the_down_timer",
    "raft::discovery::tests::a_missed_suspicion_notice_cannot_delay_or_reverse_down",
    "raft::discovery::tests::receipt_rejects_truncated_oversized_and_multiple_replies",
    "raft::discovery::tests::delayed_rumor_cannot_discard_a_current_probe_reply",
    "raft::discovery::tests::retired_member_cannot_poison_live_probes_or_authorize_relays",
    "raft::discovery::tests::staggered_start_preserves_direct_partition_healing",
    "raft::discovery::tests::partition_rejoin_limits_silent_dials_and_preserves_direct_attempts",
    "raft::discovery::tests::missing_peer_retries_bound_failed_rounds_without_starving_healing",
    "raft::discovery::tests::staged_resume_yields_to_progress_but_cannot_starve_a_missing_peer",
    "raft::discovery::tests::resumed_partitions_save_dials_only_while_distinct_peers_return",
    "raft::discovery::tests::retained_generations_trigger_bounded_owner_replacement",
    "raft::discovery::tests::transport_counters_distinguish_local_deadlines_from_remote_failures",
    "raft::discovery::tests::inbound_evidence_requires_the_observed_session_and_an_accepted_request",
    "raft::fleet_catalog::records::tests::probes_span_only_uninterrupted_discovery_publications",
    "raft::fleet_catalog::records::tests::service_generation_keeps_probe_evidence_only_for_the_exact_binding",
    "raft::fleet_catalog::trust_rollout::discovery_advancing_the_trust_floor_restarts_probe_authority",
    "raft::fleet_catalog::automation_hold::tests::automation_hold_is_reviewed_by_exact_cut_and_cleared_by_checked_cas",
    "raft::fleet_catalog::resources::execution::service::detection::tests::registered_join_wave_cannot_starve_active_probes",
    "raft::fleet_catalog::resources::execution::service::detection::tests::roster_reuse_requires_the_exact_node_root_and_observer",
    "raft::fleet_catalog::resources::execution::service::detection::tests::failure_storm_prioritizes_longest_streaks_without_losing_the_sweep",
    "raft::transport::fleet_inspections::tests::fleet_batch_binds_every_target_and_its_order_to_the_request",
    "raft::transport::fleet_inspections::tests::fleet_batch_discards_partial_reordered_and_conflicting_streams",
    "raft::fleet_inspection_wire::tests::terminal_check_requires_the_selected_voter_and_publication",
    "raft::fleet_catalog::finalization::refresh::tests::terminal_pages_cover_every_voter_across_a_thousand_nodes",
    "raft::fleet_catalog::managed_recovery_admission::tests::stable_recovery_slot_refuses_generic_writers_and_competing_disruptions",
    "raft::fleet_catalog::resources::repair::planning::repair_windows_cover_a_thousand_nodes_and_preserve_survivors",
    "raft::discovery::tests::paged_catalog_and_two_live_discovery_owners",
    "raft::transport::tests::directory::fleet::targeted_authorizations_require_a_live_independent_poll",
    "raft::transport::tests::directory::fleet::rooted_trust_rejects_unenrolled_views_and_changed_pins",
    "raft::transport::tests::directory::fleet::inspection_endpoint_discovery_refuses_unknown_and_superseded_callers",
    "raft::transport::tests::directory::fleet::rooted_removal_cancels_pools_origins_and_seed_owners",
    "raft::transport::tests::directory::fleet::rooted_boot_refresh_restores_only_retained_routes",
)
SCALE = (
    "raft::discovery::service_owner_tests::watch_tests::watch_resynchronizes_after_overflow_while_selection_continues",
    "raft::discovery::quorum_tests::partitioned_owners_repair_across_three_partitions",
    "raft::discovery::quorum_tests::partitioned_owners_rejoin_after_managed_voter_loss",
    "raft::discovery::quorum_tests::interrupt_joint_repair_and_rejoin",
    "raft::discovery::quorum_tests::live_owners_rotate_repair_and_remove",
    "raft::discovery::quorum_tests::targeted_fallback_rejoins_after_managed_voter_loss",
    "raft::discovery::tests::thousand_instances_converge_from_sparse_seeds_after_partition",
    "raft::discovery::tests::thousand_boot_catalog_rollout_verifies_all_generations",
    "raft::discovery::quorum_tests::service_only_owners_stay_out_of_repair_and_voting",
    "raft::discovery::quorum_tests::named_service_calls_rotate_through_repair_and_withdrawal",
    "raft::discovery::quorum_tests::named_services_rejoin_with_repaired_voters",
)
TRANSITIONS = ("retirement_keeps_required_archive_pins",)
FLEET = (
    "node_discovery::fleet_bindings::fleet_workers_share_a_listener_with_independent_grants_and_drain",
    "node_discovery::fleet_bindings::saturated_shard_preserves_live_instances_and_reclaims_expired_slots",
    "node_discovery::fleet_bindings::split_publication_preserves_live_rows_and_recovers_interrupted_fanout",
    "node_discovery::team_fleet::remote_ledger_survives_provider_replacement",
    "node_discovery::node_owns_fleet_discovery_rotation_fallback_and_shutdown",
    "node_discovery::lease_discovery_replaces_a_crashed_writer_at_the_same_address",
    "node_discovery::ordinary_fleet_discovers_lease_peers_rotates_and_serves_without_gossip",
)
MANAGED = (
    "inspection_group::group_inspection_catches_up_and_cancels_owned_discovery",
    "targeted_standby_does_not_sweep_unassigned_hosts",
    "targeted_standby_inspects_more_hosts_than_its_pool_limit",
    "group_endpoint::targeted_foca_control_host_discovers_restarted_voter",
    "bootstrap::lifecycle::recovery::foca_thousand_enrollments_voter_rotation_repair_and_archive_verification",
    "bootstrap::lifecycle::recovery::foca_targeted_repair_preserves_writes_through_voter_replacement",
    "bootstrap::lifecycle::recovery::foca_active_repair_preserves_writes_through_voter_replacement",
    "bootstrap::lifecycle::recovery::foca_interrupted_repair_preserves_writes_through_voter_replacement",
    "bootstrap::lifecycle::recovery::foca_overlapping_failures_survive_controller_handoff_and_review",
    "bootstrap::lifecycle::recovery::foca_overlapping_loss_preserves_dispatched_isolation_and_repair",
    "bootstrap::lifecycle::trust_rollout::foca_suspended_voter_rejects_revoked_leaf_and_rotates_offline",
    "bootstrap::lifecycle::trust_rollout::foca_revocation_blocks_only_discovery_until_reissue",
    "bootstrap::lifecycle::trust_rollout::foca_trust_rollout_waits_for_standby_and_preserves_quorum",
    "bootstrap::lifecycle::trust_rollout::foca_trust_rollout_preserves_quorum_across_sparse_partitions",
)
DISASTER = (
    "foca_second_loss_restores_stable_group_without_releasing_evacuation",
    "managed_stable_disaster_restores_all_cells",
)
RESERVATIONS = (
    "raft::fleet_catalog::reservations::tests::ten_thousand_reservations_are_independent_of_managed_capacity",
)
SERVICE_BINDINGS = (
    "raft::discovery::service_owner_tests::ten_thousand_service_boots_project_only_the_selected_partition",
)
SERVICE_LOOPBACK = (
    "raft::discovery::service_owner_tests::two_thousand_service_owners_and_a_managed_boot",
)
SERVICE_EXTENDED = (
    "raft::discovery::service_owner_tests::ten_thousand_service_owners_and_a_managed_boot",
)
SERVICE_QUORUM = (
    "raft::discovery::quorum_tests::service_only_fleet_repairs_across_seven_partitions",
)
REGISTERED_QUORUM = (
    "raft::discovery::quorum_tests::listener_registered_services_repair_across_seven_partitions",
)
NAMED_REJOIN = (
    "raft::discovery::quorum_tests::thousand_named_services_and_voters_rejoin_across_seven_partitions",
)
INVENTORY = (
    "raft::catalog::range_directory::inventory::tests::inventory_walks_8192_groups_on_1000_nodes",
)
MANAGED_LOOPBACK = (
    "raft::discovery::quorum_tests::thousand_live_owners_rotate_repair_and_remove",
)
FALLBACK_LOOPBACK = (
    "raft::discovery::quorum_tests::thousand_targeted_fallback_rejoins_after_managed_voter_loss",
)
PARTITION_LOOPBACK = (
    "raft::discovery::quorum_tests::thousand_partitioned_owners_rotate_repair_and_remove",
)
PARTITION_FALLBACK = (
    "raft::discovery::quorum_tests::thousand_partitioned_owners_rejoin_after_managed_voter_loss",
)
LOOPBACK = MANAGED_LOOPBACK + (
    "raft::discovery::tests::thousand_live_loopback_discovery_owners",
)


def verify(output, cases):
    # Libtest exits successfully even when a renamed selector matched nothing.
    passed = re.findall(r"^test (\S+) \.\.\. ok$", output, re.M)
    summaries = re.findall(r"^test result: (.*)$", output, re.M)
    expected = f"ok. {len(cases)} passed; 0 failed; 0 ignored;"
    if (not cases or sorted(passed) != sorted(cases)
            or len(summaries) != 1 or not summaries[0].startswith(expected)):
        raise ValueError(f"Incomplete discovery checks. Expected {cases}, passed {passed}")


def run(target, cases, *, ignored=False):
    argv = ["cargo", "test", "--locked", "-p", *target, "--",
            "--exact", "--test-threads=1", "--color=never", "--format=pretty"]
    if ignored:
        argv.append("--ignored")
    if cases == PARTITION_POLICY:
        # Keep per-reader RPC traffic without splitting libtest's result lines.
        argv.append("--show-output")
    if cases in (NAMED_RPC, MANAGED, RESERVATIONS, SERVICE_BINDINGS, SERVICE_LOOPBACK, SERVICE_QUORUM, REGISTERED_QUORUM, SERVICE_EXTENDED,
                 INVENTORY, LOOPBACK, MANAGED_LOOPBACK, FALLBACK_LOOPBACK,
                 PARTITION_LOOPBACK, PARTITION_FALLBACK, NAMED_REJOIN):
        # Stream recovery, convergence and overload samples separately from libtest.
        argv.append("--nocapture")
    print(" ".join([*argv, *cases]), flush=True)
    result = subprocess.run([*argv, *cases], cwd=ROOT, stdout=subprocess.PIPE, text=True)
    print(result.stdout, flush=True)
    result.check_returncode()
    verify(result.stdout, cases)
    if cases == PARTITION_POLICY:
        report = named_service_evidence.observations(result.stdout)
        print("Verified service windows", json.dumps(report["summary"]), flush=True)


HYBRID = (
    "raft::discovery::quorum_tests::rustfs_individual_thousand",
    "raft::discovery::quorum_tests::rustfs_hybrid_thousand",
)


def verify_heartbeat_rates(output):
    pattern = (r"^verified heartbeat sample owners=996 batch=(true|false) "
               r"elapsed_ms=(\d+) puts=(\d+) gets=(\d+) historical_gets=(\d+)$")
    samples = re.findall(pattern, output, re.M)
    if len(samples) != 2 or {s[0] for s in samples} != {"false", "true"}:
        raise ValueError("Expected one sample for each heartbeat mode")
    dispatches = re.findall(
        r"^heartbeat read dispatches batch=(true|false) raw=(\d+) previous_receipts=(\d+) following_receipts=(\d+)$",
        output, re.M)
    if len(dispatches) != 2 or {s[0] for s in dispatches} != {"false", "true"}:
        raise ValueError("Expected raw read counts for each heartbeat mode")
    counts = {mode: tuple(map(int, row)) for mode, *row in dispatches}
    rates = {}
    for mode, duration, puts, gets, versions in samples:
        elapsed, writes, reads, history = map(int, (duration, puts, gets, versions))
        if elapsed < 10_000 or writes == 0 or reads < writes or history > reads:
            raise ValueError("Incomplete heartbeat sample")
        raw, previous, following = counts[mode]
        if (previous + history > raw or following > writes or raw - previous + following != reads
                or (mode == "true" and (previous or following))):
            raise ValueError("Unreconciled heartbeat read counts")
        rates[mode] = writes * 1000 / elapsed
    if rates["true"] * 10 > rates["false"]:
        raise ValueError(f"Heartbeat PUT reduction below 90% {rates}")
    return rates


def check_store_clock(context):
    """Bracket the guest clock with host samples without changing either clock."""
    profile = context.removeprefix("colima-")
    for _ in range(3):
        start = time.time_ns()
        guest = int(subprocess.check_output(
            ["colima", "ssh", "-p", profile, "--", "date", "+%s%N"], timeout=10))
        end = time.time_ns()
        if start <= end and end - 500_000_000 <= guest <= start + 500_000_000:
            return max(end - guest, guest - start)
    raise ValueError("Cannot establish RustFS guest clock offset within 500 ms. "
                     "Check host and VM clock synchronization and SSH latency.")


def heartbeat_environment(root):
    """Use only the verified private loopback store and a fresh bucket."""
    from cell_groups import backend
    from store_probe import probe

    record, credentials = backend(root)
    check_store_clock(record["context"])
    bucket = record["owner"] + "-hb-" + secrets.token_hex(8)
    access = credentials["RUSTFS_ACCESS_KEY"]
    secret = credentials["RUSTFS_SECRET_KEY"]
    probe(record["endpoint"], bucket, access, secret, versioned=True)
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("AWS_", "CELLULE_CELL_GROUPS_RUSTFS_"))}
    env.update(AWS_ACCESS_KEY_ID=access, AWS_SECRET_ACCESS_KEY=secret,
               AWS_EC2_METADATA_DISABLED="true",
               CELLULE_CELL_GROUPS_RUSTFS_ENDPOINT=record["endpoint"],
               CELLULE_CELL_GROUPS_RUSTFS_BUCKET=bucket,
               CELLULE_CELL_GROUPS_RUSTFS_PREFIX="comparison")
    return env, record["context"]


ORIGIN_PROOF = "raft::discovery::quorum_tests::rustfs_carried_heartbeat_rechecks_original_version"


def run_hybrid(selected, backend, *, overload=False):
    # Always exercise a carried row, even when all 32 shards renew in lockstep.
    cases = (ORIGIN_PROOF, *selected) if selected == LOAD else selected
    # Keep libtest output separate from traffic counters. The Rust fixture
    # requires explicit loopback credentials and never falls back to memory.
    argv = ["cargo", "test", "--locked", "-p", "cellule", "--lib", "--",
            "--exact", "--test-threads=1", "--color=never", "--format=pretty",
            "--ignored", "--nocapture", *cases]
    env, context = heartbeat_environment(backend.resolve()) if backend else (None, None)
    if backend is None and selected in (LOAD, CHURN):
        key = "CELLULE_CELL_GROUPS_RUSTFS_PREFIX"
        if not os.environ.get(key):
            raise ValueError("Load trial requires an isolated RustFS prefix")
        env = dict(os.environ)
        env[key] += ("/churn-" if selected == CHURN else "/load-") + secrets.token_hex(8)
    if selected == LOAD:
        env = dict(env)
        env.pop("CELLULE_TEST_DISCOVERY_OVERLOAD", None)
        if overload:
            env["CELLULE_TEST_DISCOVERY_OVERLOAD"] = "1"
    with ExitStack() as stack:
        clocks = [stack.enter_context(trial_clock.observe())]
        bound = 0
        if context:
            clocks.append(stack.enter_context(trial_clock.observe(context.removeprefix("colima-"))))
            bound = check_store_clock(context)
        result = subprocess.run(argv, cwd=ROOT, capture_output=True, text=True, env=env)
    print(result.stderr, file=sys.stderr)
    print(result.stdout)
    print("trial clocks", json.dumps(dict(offset_bound_ns=bound, clocks=clocks)), file=sys.stderr)
    result.check_returncode()
    verify(result.stdout, cases)
    if context:
        check_store_clock(context)
    trial_clock.verify(*clocks, offset_ns=bound)
    if backend or selected == CHURN:
        inventory = retained_heartbeats(env, selected)
        print("retained heartbeat versions", json.dumps(inventory), file=sys.stderr)
        reconcile_heartbeats(result.stderr, inventory)
    return result.stderr


def hybrid(backend=None):
    print("Measured heartbeat PUTs per second", verify_heartbeat_rates(run_hybrid(HYBRID, backend)))


LOAD = tuple(
    f"raft::discovery::quorum_tests::rustfs_load_{records}_{reads}{suffix}"
    for suffix in ("", "_targeted")
    for records in ("individual", "batch") for reads in ("direct", "shared")
)


def compare_load(output, prices=None):
    """Check entire paired samples. Never infer traffic from a nominal interval."""
    rows = {}
    for line in output.splitlines():
        if not line.startswith("verified assignment load "):
            continue
        row = json.loads(line.removeprefix("verified assignment load "))
        if (not isinstance(row, dict) or row.get("mode") not in ("active", "targeted")
                or type(row.get("batch")) is not bool or type(row.get("shared")) is not bool
                or row.get("target") not in ("hot", "uniform")):
            raise ValueError("Invalid workload dimensions")
        key = row["mode"], row["batch"], row["shared"], row["target"]
        if key in rows:
            raise ValueError("Duplicate workload sample")
        fields = ("owners", "callers", "verified", "elapsed_ms", "p99_ms", "client_reads",
                  "resolve_reads", "confirm_reads", "admit_reads", "managed_trust_reads",
                  "heartbeat_reads", "movement_reads",
                  "availability_gets", "availability_puts", "historical_gets", "availability_heads", "historical_heads",
                  "availability_lists", "conditional_puts", "other_format_puts",
                  "availability_read_bytes", "availability_write_bytes", "authority_gets",
                  "authority_puts", "authority_heads", "automatic_renewals", "renewal_reads",
                  "renewal_puts", "conflicts", "errors", "cancelled")
        if any(type(row.get(k)) is not int or row[k] < 0 for k in fields):
            raise ValueError("Invalid workload counters")
        # The p99 for each phase can refer to a different call. Each phase is
        # bounded by total latency for every call, but the p99s need not add up.
        phases = row.get("phase_p99_ms")
        if not isinstance(phases, dict) or any(
                type(phases.get(k)) is not int or not 0 <= phases[k] <= row["p99_ms"]
                for k in ("queue", "connect", "challenge")):
            raise ValueError(f"Invalid assignment phase latency for {key}")
        # Count all three authorization barriers. The task-local client
        # counter is an independent check and excludes the server.
        client = row["resolve_reads"] + row["confirm_reads"]
        row["application_reads"] = client + row["admit_reads"]
        # The application breakdown overlaps the object families. Never add
        # it to the availability request count. Historical GETs and HEADs are subsets.
        row["availability_reads"] = row["availability_gets"] + row["availability_heads"]
        row["historical_reads"] = row["historical_gets"] + row["historical_heads"]
        if (row["owners"] != 996 or row["callers"] != 100 or row["verified"] != 10_000
                or min(row["resolve_reads"], row["confirm_reads"], row["admit_reads"],
                       row["managed_trust_reads"], row["heartbeat_reads"]) == 0
                or row["client_reads"] > client
                or not 10_000 <= row["elapsed_ms"] <= 10_250 or row["p99_ms"] >= 250
                or row["client_reads"] == 0 or row["availability_puts"] == 0
                or (row["batch"] and row["availability_heads"] <= row["historical_heads"])
                or row["historical_heads"] > row["availability_heads"]
                or (row["historical_heads"] and not (row["batch"] and row["shared"]))
                or (row["historical_reads"] and not row["batch"])
                or row["availability_gets"] < max(row["availability_puts"], row["historical_gets"])
                or row["conditional_puts"] != row["availability_puts"] or row["other_format_puts"]
                or row["automatic_renewals"] or row["renewal_puts"]
                or row["availability_lists"] or row["authority_puts"] or row["cancelled"] or row["errors"] or row["conflicts"]):
            raise ValueError(f"Unqualified assignment sample {row}")
        rows[key] = row
    if len(rows) != 16:
        raise ValueError("Expected all four hot and uniform profiles with active and targeted discovery")
    for mode in ("active", "targeted"):
        baseline = rows[mode, False, False, "hot"]
        for batch in (False, True):
            direct = rows[mode, batch, False, "hot"]
            shared = rows[mode, batch, True, "hot"]
            for field in ("client_reads", "application_reads"):
                if shared[field] * 2 > min(direct[field], baseline[field]):
                    raise ValueError(f"{mode} hot-target {field} savings below 50%")
        for shared in (False, True):
            for target in ("hot", "uniform"):
                after = rows[mode, True, shared, target]
                # Compare against both the one-factor control and the original
                # individual/direct baseline. Never pool different Foca modes.
                for control in {False, shared}:
                    before = rows[mode, False, control, target]
                    if (10 * after["availability_puts"] * before["elapsed_ms"]
                            > before["availability_puts"] * after["elapsed_ms"]):
                        raise ValueError(f"{mode} steady-state heartbeat PUT savings below 90%")
        # Each window verifies exactly 10,000 assignments. Compare whole
        # counts so a slower run cannot manufacture per-second savings.
        direct = rows[mode, True, False, "uniform"]
        shared = rows[mode, True, True, "uniform"]
        for field in ("availability_reads", "availability_read_bytes"):
            if not 0 < shared[field] < direct[field]:
                raise ValueError(f"{mode} uniform shared batches did not reduce {field}")
    if prices is not None:
        if len(prices) != 3 or any(not math.isfinite(p) or p < 0 for p in prices):
            raise ValueError("Provide nonnegative GET/1k, PUT/1k and read GiB rates")
        get, put, read = prices
        for row in rows.values():
            row["estimated_availability_cost"] = (
                (row["availability_reads"] * get
                 + row["availability_puts"] * put) / 1000
                + row["availability_read_bytes"] * read / (1024**3)
            )
    return list(rows.values())


RECOVERY = ("raft::discovery::quorum_tests::rustfs_hybrid_suspended_thousand",)
CHURN = ("raft::discovery::quorum_tests::rustfs_churn_thousand",
         "raft::discovery::quorum_tests::rustfs_churn_thousand_targeted")


def retained_heartbeats(env, selected):
    """Match each isolated RustFS prefix to its Rust fixture after withdrawal."""
    from store_probe import version_inventory

    if selected not in (LOAD, RECOVERY, HYBRID, CHURN):
        raise ValueError("Unknown heartbeat profile")
    inventory = []
    for case in selected:
        batch = "_individual_" not in case
        targeted = case.endswith("_targeted") or selected == RECOVERY
        profile = ("shared" if "_shared" in case else "direct") if selected == LOAD else "default"
        if selected == CHURN:
            profile = "churn"
        label = f"services-996-{str(batch).lower()}-{profile}-{str(targeted).lower()}"
        prefix = env["CELLULE_CELL_GROUPS_RUSTFS_PREFIX"] + "/" + label + "/materialized/"
        counts = version_inventory(env["CELLULE_CELL_GROUPS_RUSTFS_ENDPOINT"],
                                   env["CELLULE_CELL_GROUPS_RUSTFS_BUCKET"],
                                   env["AWS_ACCESS_KEY_ID"], env["AWS_SECRET_ACCESS_KEY"], prefix)
        objects = 42 if selected == CHURN else (32 if batch else 996)
        if counts["objects"] != objects or counts["min_versions"] < 2:
            raise ValueError(f"Incomplete retained heartbeat history for {case}")
        inventory.append(dict(case=case, **counts))
    return inventory


def reconcile_heartbeats(output, inventory):
    """Match provider versions against full-lifecycle PUTs, including lost replies.

    Libtest executes serially but may reorder selectors. Identify each load
    case by its two samples, never by its position in the command line.
    """
    expected = {item["case"]: item for item in inventory}
    if not expected or len(expected) != len(inventory):
        raise ValueError("Missing or repeated heartbeat inventory")
    workloads = set()
    for line in output.splitlines():
        if line.startswith("verified service churn "):
            mode = json.loads(line.removeprefix("verified service churn "))["mode"]
            if mode not in ("active", "targeted") or workloads:
                raise ValueError("Invalid churn traffic sample")
            workloads.add((CHURN[int(mode == "targeted")], "churn"))
        if line.startswith("verified assignment load "):
            row = json.loads(line.removeprefix("verified assignment load "))
            profile = "batch" if row["batch"] else "individual"
            reads = "shared" if row["shared"] else "direct"
            suffix = "_targeted" if row["mode"] == "targeted" else ""
            case = f"raft::discovery::quorum_tests::rustfs_load_{profile}_{reads}{suffix}"
            workloads.add((case, row["target"]))
        if not line.startswith("service traffic through shutdown "):
            continue
        counters = json.loads(line.removeprefix("service traffic through shutdown "))
        active = [name for name in ("individual", "batches") if counters[name]["puts"]]
        if len(workloads) == 1 and next(iter(workloads))[0] in CHURN:
            case, _ = workloads.pop()
            stored = expected.pop(case, None)
            if not stored or len(active) != 2 or any(
                    counters[key]["conditional_puts"] != counters[key]["puts"] for key in active):
                raise ValueError("Expected two conditional heartbeat histories for churn")
            if (sum(counters[key]["puts"] for key in active) != stored["versions"]
                    or sum(counters[key]["attempted_write_bytes"] for key in active)
                    != stored["current_bytes"] + stored["historical_bytes"]):
                raise ValueError(f"Unreconciled churn versions or bytes for {case}")
            continue
        if len(active) != 1:
            raise ValueError("Expected writes to exactly one heartbeat format")
        batch = active[0] == "batches"
        matches = [key for key in expected
                   if key not in CHURN and ("_individual_" not in key) == batch
                   and workloads == ({(key, "hot"), (key, "uniform")} if key in LOAD else set())]
        if len(matches) != 1:
            raise ValueError("Missing or ambiguous heartbeat traffic sample")
        workloads.clear()
        case = matches[0]
        stored = expected.pop(case)
        sent = counters[active[0]]
        # These isolated cases inject a lost response after commit. A
        # rejected or ambiguous PUT needs a separate fault investigation.
        if (sent["puts"] != sent["conditional_puts"] or sent["puts"] != stored["versions"]
                or sent["attempted_write_bytes"] != stored["current_bytes"] + stored["historical_bytes"]):
            raise ValueError(f"Unreconciled heartbeat versions or bytes for {case}")
    if expected or workloads:
        raise ValueError("Incomplete heartbeat traffic samples")


def verify_overload(line):
    trial = json.loads(line.removeprefix("verified assignment overload "))
    fields = ("bursts", "hot_verified", "uniform_verified", "overloaded", "elapsed_ms",
              "burst_p99_ms", "burst_max_ms", "availability_gets", "availability_heads",
              "read_bytes", "puts", "authority_puts", "historical_gets", "historical_heads", "check_max_ms")
    if (not isinstance(trial, dict) or trial.get("mode") not in ("active", "targeted")
            or any(type(trial.get(key)) is not int for key in fields)
            or trial["bursts"] != 600 or trial["hot_verified"] != 19_200
            or trial["uniform_verified"] != 38_400 or trial["overloaded"] != 19_200
            or not 60_000 <= trial["elapsed_ms"] <= 62_000
            or not 0 < trial["burst_p99_ms"] <= trial["burst_max_ms"] < 2_000
            or not 0 <= trial["historical_heads"] < trial["availability_heads"]
            or not 0 <= trial["historical_gets"] <= trial["availability_gets"]
            or not 0 <= trial["check_max_ms"] <= trial["elapsed_ms"]
            or not trial["availability_gets"] >= trial["puts"] > 0
            or min(trial["availability_heads"], trial["read_bytes"]) <= 0
            or trial["authority_puts"]):
        raise ValueError("Invalid sustained assignment overload proof")
    return trial["mode"]


def verify_recovery(output, *, load=False, churn=False, overload=False):
    """Require the recovery proofs in order for each serial Rust fixture.

    Libtest may reorder cases. Identify a case by its own application or
    replacement samples. Never pool takeovers across withdrawals.
    """
    roster = "verified 996 service-only publications outside the managed roster"
    takeover = "verified automatic heartbeat takeover shards=32 epoch="
    suspended = "all 1000 Foca listeners suspended before loss"
    repaired = "verified two repaired RF3 groups, four cell receipts and terminal removal"
    survivors = "verified 999 survivors with gossip suspended after both repairs"
    samples = "verified assignment load "
    renewal = r"verified 996 current service heartbeats after repair, minimum sequence ([0-9]+)"
    proofs = []
    profiles = set()
    complete = set()
    if overload and not load:
        raise ValueError("Overload requires the full load matrix")
    for line in output.splitlines():
        if line.startswith(takeover) or line in (roster, suspended, repaired, survivors):
            proofs.append(line)
        elif line.startswith("verified assignment overload "):
            profiles.add((True, True, verify_overload(line)))
            proofs.append("overload")
        elif line.startswith("verified churn convergence "):
            view = json.loads(line.removeprefix("verified churn convergence "))
            if (view["owners"] != 1000 or not 0 < view["edges"] == view["expected_edges"] < 999000
                    or not 0 < view["p99_ms"] <= view["last_ms"]):
                raise ValueError("Incomplete per-owner convergence after churn")
            window = view.get("renewals", {})
            counts = [window.get(k) for k in ("peak_renewing", "roster_changes", "confirmed")]
            if not all(type(n) is int and n >= 0 for n in counts) or counts[0] > view["owners"]:
                raise ValueError("Invalid churn renewal counts")
            if view["p99_ms"] >= 30_000:
                raise ValueError(f"Churn convergence p99 {view['p99_ms']} ms exceeds the <30 s target, "
                                 f"last owner {view['last_ms']} ms, {counts[0]} renewing at peak, "
                                 f"{counts[1]} roster changes, {counts[2]} confirmed automatic renewals")
            proofs.append("convergence")
        elif line.startswith("verified service churn "):
            trial = json.loads(line.removeprefix("verified service churn "))
            timings = trial["timings_ms"]
            if (trial["mode"] not in ("active", "targeted") or trial["partitions"] != 7
                    or trial["quorum_writes"] != 20 or trial["elapsed_ms"] < 60_000
                    or len(timings) != 10 or not all(
                        type(at) is int and type(ready) is int and ready > 0
                        and 0 <= at - i * 6000 < 500 and at - i * 6000 <= ready < 5000
                        for i, (at, ready) in enumerate(timings))):
                raise ValueError("Invalid service churn schedule or join-to-ready latency")
            profiles.add((True, False, trial["mode"]))
            proofs.append("churn")
        elif line.startswith("verified 20 churn command receipts"):
            proofs.append(line)
        elif line.startswith(samples):
            row = json.loads(line.removeprefix(samples))
            profiles.add((row["batch"], row["shared"], row["mode"]))
            proofs.append(row["target"])
        elif match := re.fullmatch(renewal, line):
            if int(match[1]) <= 1:
                raise ValueError("No confirmed service renewal during repair")
            proofs.append("renewed")
        elif re.fullmatch(r"verified 996 withdrawals in [0-9]+ ms, 0 services retained", line):
            if len(profiles) != (1 if load or churn else 0):
                raise ValueError("Mixed or missing workload profiles before withdrawal")
            profile = profiles.pop() if load or churn else (True, False, "targeted")
            batch, shared, mode = profile
            expected = [roster]
            if batch:
                expected.extend((takeover + "2", takeover + "3"))
            if mode == "targeted":
                expected.append(suspended)
            if overload and batch and shared:
                expected.append("overload")
            if load:
                expected.extend(("hot", "uniform"))
            if churn:
                if mode == "active":
                    expected.append("convergence")
                expected.append("churn")
            expected.append(repaired)
            if churn:
                expected.append("verified 20 churn command receipts after both RF3 repairs")
            if mode == "targeted":
                expected.append(survivors)
            expected.append("renewed")
            if profile in complete or proofs != expected:
                raise ValueError(f"Invalid recovery evidence for {profile}: expected {expected}, got {proofs}")
            complete.add(profile)
            proofs.clear()
    if proofs or len(complete) != (len(LOAD) if load else len(CHURN) if churn else 1):
        raise ValueError("Incomplete recovery or withdrawal evidence")


def sustained(prices, *, recovery=False, backend=None, repetitions=1, overload=False):
    if recovery:
        return verify_recovery(run_hybrid(RECOVERY, backend))
    if not 1 <= repetitions <= 10:
        raise ValueError("Expected 1 to 10 independent load repetitions")
    reports = []
    for index in range(repetitions):
        print(f"Running eight workload profiles, repetition {index + 1}/{repetitions}", file=sys.stderr)
        output = run_hybrid(LOAD, backend, overload=overload)
        # Reject each complete matrix independently. Never average away a miss.
        samples = compare_load(output, prices)
        verify_recovery(output, load=True, overload=overload)
        reports.append(samples)
    print(json.dumps(reports[0] if repetitions == 1 else reports, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--backend", type=Path,
                        help="use a private local.py backend for a hybrid trial")
    parser.add_argument("--reservations", action="store_true",
                        help="also verify 10,000 reservations and 10,000 service publications without listeners")
    parser.add_argument("--quorum-loopback", action="store_true",
                        help="verify 8,192 histories, 1,000 managed owners and 1,040 mixed owners on an isolated host")
    parser.add_argument("--loopback", action="store_true",
                        help="include quorum loopback, catalog stress and the 2,049-listener trial")
    parser.add_argument("--extended-loopback", action="store_true",
                        help="include catalog trials and 10,001 TLS listeners on a dedicated host")
    parser.add_argument("--hybrid-rustfs", action="store_true",
                        help="only compare 1,000-owner profiles with a fresh versioned RustFS prefix")
    parser.add_argument("--hybrid-recovery", action="store_true",
                        help="verify standby takeover and RF3 repair with 1,000 suspended listeners")
    parser.add_argument("--hybrid-churn", action="store_true",
                        help="replace ten service boots per minute under RF3 writes, active and suspended")
    parser.add_argument("--hybrid-load", action="store_true",
                        help="eight 1,000-participant RustFS trials with active and targeted discovery")
    parser.add_argument("--sustained-overload", action="store_true",
                        help="saturate one resolver for 60 seconds before each batched/shared load trial")
    parser.add_argument("--load-repetitions", type=int, choices=range(1, 11),
                        help="gate each full eight-profile load trial on a fresh prefix")
    parser.add_argument("--availability-prices", type=float, nargs=3,
                        metavar=("GET_PER_1K", "PUT_PER_1K", "READ_GIB"),
                        help="optional rate card for adapter-level availability traffic")
    args = parser.parse_args()
    if args.sustained_overload and not args.hybrid_load:
        parser.error("--sustained-overload requires --hybrid-load")
    if args.load_repetitions and not args.hybrid_load:
        parser.error("--load-repetitions requires --hybrid-load")
    if args.availability_prices and not args.hybrid_load:
        parser.error("--availability-prices requires --hybrid-load")
    if args.hybrid_churn:
        if any((args.hybrid_load, args.hybrid_recovery, args.hybrid_rustfs, args.loopback,
                args.quorum_loopback, args.reservations, args.extended_loopback)):
            parser.error("churn trials run separately")
        return verify_recovery(run_hybrid(CHURN, args.backend), churn=True)
    if args.hybrid_load or args.hybrid_recovery:
        if args.hybrid_load and args.hybrid_recovery:
            parser.error("run load and recovery trials separately")
        if any((args.hybrid_rustfs, args.loopback, args.quorum_loopback, args.reservations, args.extended_loopback)):
            parser.error("hybrid trials run separately")
        return sustained(args.availability_prices, recovery=args.hybrid_recovery, backend=args.backend,
                         repetitions=args.load_repetitions or 1, overload=args.sustained_overload)
    if args.hybrid_rustfs:
        if args.loopback or args.quorum_loopback or args.reservations or args.extended_loopback:
            parser.error("--hybrid-rustfs runs separately")
        return hybrid(args.backend)
    if args.backend:
        parser.error("--backend requires --hybrid-rustfs, --hybrid-recovery, --hybrid-churn or --hybrid-load")
    library = ("cellule", "--lib")
    run(("cellule-logic", "--test", "raft_fleet_topology"), PLACEMENT)
    run(("cellule-logic", "--lib"), AVAILABILITY)
    run(("cellule", "--test", "native_raft_fleet_catalog"), PARTITION_POLICY)
    run(library, LIBRARY)
    run(library, SCALE, ignored=True)
    run(("cellule", "--test", "native_node"), FLEET)
    run(("cellule", "--test", "native_cell_groups_managed"), MANAGED)
    run(("cellule", "--test", "native_cell_groups_transitions"), TRANSITIONS)
    run(("cellule", "--test", "native_cell_groups_disaster"), DISASTER)
    if args.reservations or args.loopback or args.extended_loopback:
        run(library, RESERVATIONS, ignored=True)
        run(library, SERVICE_BINDINGS, ignored=True)
    # Run last. Short-lived TLS connections can exhaust ephemeral ports.
    if args.quorum_loopback or args.loopback:
        run(("cellule", "--test", "native_raft_fleet_catalog"), NAMED_RPC, ignored=True)
        run(library, INVENTORY, ignored=True)
        run(library, LOOPBACK, ignored=True)
        # Repeat in a fresh process after the discovery-only trial. A single
        # pass can miss a renewal storm during evacuation and terminal removal.
        run(library, MANAGED_LOOPBACK, ignored=True)
        run(library, FALLBACK_LOOPBACK, ignored=True)
        run(library, PARTITION_LOOPBACK, ignored=True)
        run(library, PARTITION_FALLBACK, ignored=True)
        run(library, SERVICE_QUORUM, ignored=True)
        run(library, REGISTERED_QUORUM, ignored=True)
        run(library, NAMED_REJOIN, ignored=True)
    if args.loopback:
        run(library, SERVICE_LOOPBACK, ignored=True)
    if args.extended_loopback:
        run(library, SERVICE_EXTENDED, ignored=True)


if __name__ == "__main__":
    try:
        main()
    except (ValueError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
