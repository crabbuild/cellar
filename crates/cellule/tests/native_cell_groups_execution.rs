// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

//! Real raft-rs owners, three independent engines and cell-addressed SQLite/LTX.
//! Selected fixed-pool and consensus boundaries; not SDK or snapshot qualification.
#![allow(clippy::disallowed_methods)]

#[path = "support/cell_group_archive_store.rs"]
#[allow(dead_code)]
mod archive_store;
#[path = "support/raft_storage_fault.rs"]
#[allow(dead_code)]
mod fault;

#[path = "support/cell_group_runtime.rs"]
// The shared fixture also owns cases selected by native_cell_groups_effects.
#[allow(dead_code, unused_imports)]
mod runtime_fixture;

#[path = "support/cell_group_sql_receipt_retention.rs"]
mod receipt_retention;

#[path = "support/cell_group_checkpoint.rs"]
mod checkpoint_fixture;

#[path = "support/cell_group_startup_read.rs"]
mod startup_read;

#[path = "support/cell_group_ready_network.rs"]
mod ready_network;

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn overlapping_appends_replay_exact_receipts_across_root_crash() -> Result<()> {
    Box::pin(runtime_fixture::root_settlement_crash()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "process-kill fixture for overlapping_appends_replay_exact_receipts_across_root_crash"]
async fn root_settlement_crash_child() -> Result<()> {
    Box::pin(runtime_fixture::root_settlement_crash_child()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn runtime_replicates_append_while_its_sync_is_pending() -> Result<()> {
    Box::pin(runtime_fixture::append_during_sync()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn runtime_observes_applied_cells_without_waiting_for_unrelated_sync() -> Result<()> {
    Box::pin(runtime_fixture::observations_during_sync()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn retained_read_starts_one_normal_election_without_idle_ticks() -> Result<()> {
    startup_read::retained_read_election(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn retained_read_without_quorum_never_becomes_ready_or_repeats_campaign() -> Result<()> {
    startup_read::retained_read_election(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn retained_private_requests_start_one_normal_election_without_idle_ticks() -> Result<()> {
    runtime_fixture::retained_private_election(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn retained_private_requests_without_quorum_never_grant_authority_or_recampaign() -> Result<()>
{
    runtime_fixture::retained_private_election(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn initial_private_requests_start_one_normal_election_without_idle_ticks() -> Result<()> {
    runtime_fixture::initial_private_election(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn initial_private_startup_respects_newer_vote() -> Result<()> {
    runtime_fixture::startup_vote_change(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn retained_private_startup_respects_newer_vote() -> Result<()> {
    runtime_fixture::startup_vote_change(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn initial_private_requests_without_quorum_never_grant_authority_or_recampaign() -> Result<()>
{
    runtime_fixture::initial_private_election(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn command_waits_for_committed_group_apply() -> Result<()> {
    Box::pin(runtime_fixture::command_waits_for_apply(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn command_readiness_wait_keeps_original_deadline() -> Result<()> {
    Box::pin(runtime_fixture::command_waits_for_apply(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn command_waits_for_sql_capacity_before_callback_entry() -> Result<()> {
    Box::pin(runtime_fixture::command_waits_for_capacity(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn command_sql_capacity_wait_keeps_original_deadline() -> Result<()> {
    Box::pin(runtime_fixture::command_waits_for_capacity(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn command_sql_capacity_wait_shutdown_joins_held_worker() -> Result<()> {
    Box::pin(runtime_fixture::capacity_wait_shutdown()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn command_sql_capacity_wait_refuses_oversize_and_entered_errors() -> Result<()> {
    Box::pin(runtime_fixture::capacity_terminal_refusals()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn command_full_sql_queue_refusal_is_definite() -> Result<()> {
    Box::pin(runtime_fixture::capacity_queue_refusal()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn background_sql_admits_one_pending_command() -> Result<()> {
    Box::pin(runtime_fixture::background_admission(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn command_expired_before_sql_dequeue_does_not_execute() -> Result<()> {
    Box::pin(runtime_fixture::background_admission(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn repair_budget_under_load() -> Result<()> {
    Box::pin(runtime_fixture::repair_budget_under_load()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn many_groups_mixed_roles() -> Result<()> {
    Box::pin(runtime_fixture::mixed_roles()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn hot_group_fairness() -> Result<()> {
    Box::pin(runtime_fixture::hot_group_fairness()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_effects_outbox_retries_lost_receiver_receipt() -> Result<()> {
    Box::pin(runtime_fixture::effect_lost_reply()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_effects_outbox_leader_change_preserves_dispatch() -> Result<()> {
    Box::pin(runtime_fixture::effect_leader_change()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_effects_outbox_shutdown_joins_delivery() -> Result<()> {
    Box::pin(runtime_fixture::effect_delivery_shutdown()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_effects_shutdown_joins_held_alarm_callback() -> Result<()> {
    Box::pin(runtime_fixture::shutdown_joins_alarm()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_effects_alarms_run_without_client_traffic() -> Result<()> {
    Box::pin(runtime_fixture::alarms_without_clients()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn runtime_archive_capture_retains_cut_without_blocking_quorum() -> Result<()> {
    Box::pin(runtime_fixture::capture_archive_cut()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_retry_materialized_reclaims_interrupted_disk() -> Result<()> {
    Box::pin(runtime_fixture::seed_retry(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_retry_extents_reclaim_interrupted_disk() -> Result<()> {
    Box::pin(runtime_fixture::seed_retry(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn node_reclaim_materialized_preserves_complete_shared_inventory() -> Result<()> {
    Box::pin(runtime_fixture::shared_inventory(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn node_reclaim_extents_preserve_complete_shared_inventory() -> Result<()> {
    Box::pin(runtime_fixture::shared_inventory(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_transfer_materialized_revocation_retains_physical_owner() -> Result<()> {
    Box::pin(runtime_fixture::seed_transfer_revocation(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_transfer_extents_revocation_retains_physical_owner() -> Result<()> {
    Box::pin(runtime_fixture::seed_transfer_revocation(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_pressure_materialized_preserves_bounds_and_reader() -> Result<()> {
    runtime_fixture::transfer_pressure(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_pressure_extents_preserves_bounds_and_reader() -> Result<()> {
    runtime_fixture::transfer_pressure(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn membership_crash_materialized_recovers_and_completes_joint_consensus() -> Result<()> {
    Box::pin(runtime_fixture::membership_crash(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn membership_crash_extents_recover_and_complete_joint_consensus() -> Result<()> {
    Box::pin(runtime_fixture::membership_crash(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "owned child process controlled by membership crash tests"]
async fn membership_process_fixture() -> Result<()> {
    Box::pin(runtime_fixture::membership_process_fixture()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_crash_materialized_recovers_atomic_install() -> Result<()> {
    Box::pin(runtime_fixture::seed_crash(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_crash_extents_recovers_atomic_install() -> Result<()> {
    Box::pin(runtime_fixture::seed_crash(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
#[ignore = "owned child process controlled by seed crash tests"]
async fn seed_process_fixture() -> Result<()> {
    Box::pin(runtime_fixture::seed_process_fixture()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_persistence_materialized_revocation_and_sync_outcomes() -> Result<()> {
    Box::pin(runtime_fixture::seed_persistence(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_persistence_extents_revocation_and_sync_outcomes() -> Result<()> {
    Box::pin(runtime_fixture::seed_persistence(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_receiver_materialized_refuses_forged_transfers_and_revoked_process() -> Result<()> {
    Box::pin(runtime_fixture::seed_receiver_faults(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_receiver_extents_refuse_forged_transfers_and_revoked_process() -> Result<()> {
    Box::pin(runtime_fixture::seed_receiver_faults(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_install_materialized_replaces_deleted_voter_and_resumes() -> Result<()> {
    Box::pin(runtime_fixture::seed_install(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_install_extents_replaces_deleted_voter_and_resumes() -> Result<()> {
    Box::pin(runtime_fixture::seed_install(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_group_materialized_requires_quorum_and_bound_membership() -> Result<()> {
    runtime_fixture::seed_source(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_group_extents_require_quorum_and_bound_membership() -> Result<()> {
    runtime_fixture::seed_source(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn seed_group_refuses_isolated_leader_and_expired_stream() -> Result<()> {
    runtime_fixture::seed_minority().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn membership_group_materialized_joint_changes_preserve_cells() -> Result<()> {
    runtime_fixture::membership_lifecycle(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn membership_group_extent_joint_changes_preserve_cells() -> Result<()> {
    runtime_fixture::membership_lifecycle(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn membership_group_configuration_waits_for_sync_and_joins_close() -> Result<()> {
    runtime_fixture::membership_sync().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn membership_delivery_fence_holds_prior_messages_and_allows_later_progress() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(runtime_fixture::membership_delivery_fence(rooted)).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn membership_delivery_fence_outlives_dropped_physical_waiter() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(runtime_fixture::membership_physical_delivery_fence(rooted)).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn membership_quorum_waits_for_durable_floor_before_its_barrier() -> Result<()> {
    runtime_fixture::membership_quorum_floor().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn membership_follower_quorum_preserves_group_root_without_leader_authority() -> Result<()> {
    runtime_fixture::membership_quorum_followers().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn membership_read_retries_without_unrelated_work() -> Result<()> {
    Box::pin(runtime_fixture::membership_read_retries_without_unrelated_work()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn outgoing_materialized_voter_cannot_campaign() -> Result<()> {
    Box::pin(runtime_fixture::outgoing_voter_cannot_campaign(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn outgoing_extent_voter_cannot_campaign() -> Result<()> {
    Box::pin(runtime_fixture::outgoing_voter_cannot_campaign(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn outgoing_materialized_handoff_preserves_term_fence() -> Result<()> {
    Box::pin(runtime_fixture::outgoing_handoff_preserves_term(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn outgoing_extent_handoff_preserves_term_fence() -> Result<()> {
    Box::pin(runtime_fixture::outgoing_handoff_preserves_term(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_controller_compacts_materialized_groups_during_writes() -> Result<()> {
    runtime_fixture::automatic_checkpoints(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_controller_compacts_extent_groups_during_writes() -> Result<()> {
    runtime_fixture::automatic_checkpoints(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_controller_busy_pool_preserves_apply_and_other_group_progress() -> Result<()> {
    runtime_fixture::automatic_checkpoints(false, true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_controller_relieves_a_filling_materialized_log() -> Result<()> {
    runtime_fixture::checkpoints_relieve_a_filling_log(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_controller_relieves_a_filling_extent_log() -> Result<()> {
    runtime_fixture::checkpoints_relieve_a_filling_log(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_controller_relieves_a_materialized_election_reserve() -> Result<()> {
    runtime_fixture::checkpoints_relieve_the_election_reserve(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_controller_relieves_an_extent_election_reserve() -> Result<()> {
    runtime_fixture::checkpoints_relieve_the_election_reserve(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_controller_materialized_progresses_with_full_apply_capacity() -> Result<()> {
    runtime_fixture::checkpoint_during_apply(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_controller_extents_progress_with_full_apply_capacity() -> Result<()> {
    runtime_fixture::checkpoint_during_apply(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_materialized_waits_for_full_completion_admission() -> Result<()> {
    runtime_fixture::checkpoint_completion_pressure(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_extents_waits_for_full_completion_admission() -> Result<()> {
    runtime_fixture::checkpoint_completion_pressure(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_materialized_concurrent_writers_share_capture_capacity() -> Result<()> {
    runtime_fixture::concurrent_checkpoints(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_extents_concurrent_writers_share_capture_capacity() -> Result<()> {
    runtime_fixture::concurrent_checkpoints(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_controller_materialized_holds_sync_and_joins_cancelled_close() -> Result<()> {
    runtime_fixture::controller_checkpoint_shutdown(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_controller_extents_hold_sync_and_join_cancelled_close() -> Result<()> {
    runtime_fixture::controller_checkpoint_shutdown(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_tcp_refuses_invalid_streams_and_preserves_other_group_progress() -> Result<()> {
    runtime_fixture::tcp_protocol().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_tcp_accepted_transfer_survives_dropped_delivery() -> Result<()> {
    runtime_fixture::tcp_cancelled_delivery().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_tcp_failed_transfer_allows_raft_retry() -> Result<()> {
    runtime_fixture::tcp_retry().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_tcp_materialized_catches_up_and_reopens() -> Result<()> {
    runtime_fixture::tcp_publication(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_tcp_extents_catch_up_and_reopen() -> Result<()> {
    runtime_fixture::tcp_publication(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_local_publication_preserves_suffix_and_catches_up() -> Result<()> {
    runtime_fixture::local_publication(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_local_extents_preserve_suffix_and_catch_up() -> Result<()> {
    runtime_fixture::local_publication(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_local_runtime_joins_publication_shutdown() -> Result<()> {
    runtime_fixture::local_shutdown().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_owner_rejects_overflow_cuts_before_raft() -> Result<()> {
    runtime_fixture::checkpoint_bounds().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_owner_replays_matching_log_without_install() -> Result<()> {
    runtime_fixture::checkpoint_matching_log().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_owner_restores_only_after_raft_sync() -> Result<()> {
    runtime_fixture::checkpoint_owner(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_owner_restores_extents_only_after_raft_sync() -> Result<()> {
    runtime_fixture::checkpoint_owner(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_runtime_joins_accepted_snapshot_shutdown() -> Result<()> {
    runtime_fixture::checkpoint_shutdown().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_receive_installs_and_recovers_materialized_closure() -> Result<()> {
    runtime_fixture::install_checkpoint(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_receive_installs_and_recovers_extent_closure() -> Result<()> {
    runtime_fixture::install_checkpoint(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_receive_rejects_partial_corrupt_and_over_budget_streams() -> Result<()> {
    runtime_fixture::refuse_checkpoint().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_capture_streams_one_cut_during_writes() -> Result<()> {
    checkpoint_fixture::coherent().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_capture_rejects_stale_foreign_and_unpublished_roots() -> Result<()> {
    checkpoint_fixture::refusals().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_capture_retains_bounds_until_physical_release() -> Result<()> {
    checkpoint_fixture::ownership().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_stream_detects_corruption_and_closed_engine() -> Result<()> {
    checkpoint_fixture::corruption().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn command_construction_reserves_admission_and_original_deadline() -> Result<()> {
    Box::pin(runtime_fixture::command_admission_starts_before_poll()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_owned_commands_survive_sql_disconnect() -> Result<()> {
    runtime_fixture::owned_commands(0, 0).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_owned_commands_seal_late_preparations() -> Result<()> {
    runtime_fixture::owned_commands(0, 1).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_owned_commands_survive_accepted_disconnect() -> Result<()> {
    runtime_fixture::owned_commands(1, 0).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_owned_commands_resolve_after_response_deadline() -> Result<()> {
    runtime_fixture::owned_commands(1, 1).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_owned_commands_join_cancelled_shutdown() -> Result<()> {
    runtime_fixture::owned_commands(0, 2).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_owned_commands_join_accepted_shutdown() -> Result<()> {
    runtime_fixture::owned_commands(1, 2).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_deadline_refusal_is_definite_only_after_its_seal() -> Result<()> {
    runtime_fixture::sealed_deadline_refusal().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_owned_commands_release_completed_callback_errors() -> Result<()> {
    runtime_fixture::owned_command_failure(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_owned_commands_join_a_lost_sql_reply() -> Result<()> {
    runtime_fixture::owned_command_failure(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn group_controller_drives_tls_apply_and_bounded_retry() -> Result<()> {
    runtime_fixture::controller_replication(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_group_controller_drives_tls_apply_and_bounded_retry() -> Result<()> {
    runtime_fixture::controller_replication(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn group_controller_checks_exact_owners() -> Result<()> {
    runtime_fixture::controller_owners().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn group_controller_cancelled_close_joins_sql() -> Result<()> {
    runtime_fixture::controller_close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn group_controller_apply_failure_and_shutdown_preserve_selected_root() -> Result<()> {
    runtime_fixture::controller_apply_faults(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_group_controller_apply_failure_and_shutdown_preserve_selected_root() -> Result<()> {
    runtime_fixture::controller_apply_faults(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sql_submission_rejection_seals_delayed_retries() -> Result<()> {
    runtime_fixture::submission_rejections(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_sql_submission_rejection_seals_delayed_retries() -> Result<()> {
    runtime_fixture::submission_rejections(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn queued_sql_submissions_share_ready_persistence() -> Result<()> {
    runtime_fixture::queued_submissions(false, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_queued_sql_submissions_share_ready_persistence() -> Result<()> {
    runtime_fixture::queued_submissions(true, false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn queued_sql_submissions_preserve_intervening_read() -> Result<()> {
    for rooted in [false, true] {
        runtime_fixture::queued_submissions(rooted, true).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn queued_sql_submissions_respect_event_capacity() -> Result<()> {
    runtime_fixture::bounded_queued_submissions(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_queued_sql_submissions_respect_event_capacity() -> Result<()> {
    runtime_fixture::bounded_queued_submissions(true).await
}

#[path = "support/cell_group_admission.rs"]
mod admission_fixture;

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn pending_enrollments_respect_group_capacity() -> Result<()> {
    admission_fixture::capacity().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn proposal_acceptance_retries_do_not_append_twice() -> Result<()> {
    admission_fixture::mutation_retries().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn inherited_enrollments_count_after_applied_term_barrier() -> Result<()> {
    admission_fixture::restart_capacity().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn node_runtime_bounds_proposal_acceptance_across_groups() -> Result<()> {
    runtime_fixture::shared_proposal_budget().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn node_runtime_replicates_independent_cells() -> Result<()> {
    runtime_fixture::replicated_cells().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn node_runtime_cancelled_close_joins_physical_sync() -> Result<()> {
    runtime_fixture::cancelled_close_joins_sync().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn node_runtime_batches_distinct_group_histories() -> Result<()> {
    runtime_fixture::shared_batches().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn node_runtime_reserved_completion_releases_apply_admission() -> Result<()> {
    runtime_fixture::bounded_apply_completion().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn node_runtime_attachment_reserves_before_owner() -> Result<()> {
    runtime_fixture::attachment_reserves_before_owner().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn cell_receipt_not_group_progress() -> Result<()> {
    runtime_fixture::cell_receipts(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn committed_apply_reuses_verified_materialized_preview() -> Result<()> {
    runtime_fixture::committed_apply_reuses_verified_preview().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn verified_materialized_preparation_passes_to_committed_apply() -> Result<()> {
    runtime_fixture::verified_preparation_handoff(false, runtime_fixture::PreparationCase::Live)
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn committed_apply_reuses_owned_image_persistence_barrier() -> Result<()> {
    runtime_fixture::verified_preparation_handoff(false, runtime_fixture::PreparationCase::Sealed)
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn owned_image_recheck_preserves_verification_and_cold_barriers() -> Result<()> {
    runtime_fixture::owned_image_recheck_guards().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn verified_extent_preparation_passes_to_committed_apply() -> Result<()> {
    runtime_fixture::verified_preparation_handoff(true, runtime_fixture::PreparationCase::Live)
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn materialized_apply_custody_survives_producer_close() -> Result<()> {
    runtime_fixture::verified_preparation_handoff(
        false,
        runtime_fixture::PreparationCase::Transferred,
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn extent_apply_custody_survives_producer_close() -> Result<()> {
    runtime_fixture::verified_preparation_handoff(
        true,
        runtime_fixture::PreparationCase::Transferred,
    )
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn expired_materialized_preparation_requires_independent_replay() -> Result<()> {
    runtime_fixture::verified_preparation_handoff(false, runtime_fixture::PreparationCase::Expired)
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn expired_extent_preparation_requires_independent_replay() -> Result<()> {
    runtime_fixture::verified_preparation_handoff(true, runtime_fixture::PreparationCase::Expired)
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn final_materialized_receipt_uses_frozen_prepared_writer() -> Result<()> {
    runtime_fixture::verified_preparation_handoff(false, runtime_fixture::PreparationCase::Receipt)
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn final_extent_receipt_uses_frozen_prepared_writer() -> Result<()> {
    runtime_fixture::verified_preparation_handoff(true, runtime_fixture::PreparationCase::Receipt)
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn corrupt_materialized_preparation_refuses_committed_apply() -> Result<()> {
    runtime_fixture::verified_preparation_handoff(false, runtime_fixture::PreparationCase::Corrupt)
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn corrupt_extent_preparation_refuses_committed_apply() -> Result<()> {
    runtime_fixture::verified_preparation_handoff(true, runtime_fixture::PreparationCase::Corrupt)
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_cell_receipt_not_group_progress() -> Result<()> {
    runtime_fixture::cell_receipts(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_group_fair_admission() -> Result<()> {
    runtime_fixture::sql_pool_admission(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_shared_group_fair_admission() -> Result<()> {
    runtime_fixture::sql_pool_admission(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn settlement_finish_returns_credit_before_delivery() -> Result<()> {
    for rooted in [false, true] {
        runtime_fixture::sql_settlement_delivery(rooted, false).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn settlement_reconcile_returns_credit_before_delivery() -> Result<()> {
    for rooted in [false, true] {
        runtime_fixture::sql_settlement_delivery(rooted, true).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sql_admission_refusal_observations_preserve_execution_boundary() -> Result<()> {
    for rooted in [false, true] {
        runtime_fixture::admission_refusal_observations(rooted).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn sql_workspace_refusal_observations_preserve_execution_boundary() -> Result<()> {
    runtime_fixture::workspace_refusal_observations().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn cell_sql_reconciles_after_leadership_change() -> Result<()> {
    runtime_fixture::reconcile_sql_producers(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_cell_sql_reconciles_after_leadership_change() -> Result<()> {
    runtime_fixture::reconcile_sql_producers(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn cell_sql_reconciles_expired_and_conflicting_receipts() -> Result<()> {
    runtime_fixture::reconcile_sql_refusals(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_cell_sql_reconciles_expired_and_conflicting_receipts() -> Result<()> {
    runtime_fixture::reconcile_sql_refusals(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn materialized_reconciliation_reuses_captured_receipt_image() -> Result<()> {
    receipt_retention::reconcile(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_reconciliation_reuses_captured_receipt_image() -> Result<()> {
    receipt_retention::reconcile(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_finish_retirement_keeps_unrelated_sql_runnable() -> Result<()> {
    receipt_retention::retirement(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_reconciliation_retirement_keeps_unrelated_sql_runnable() -> Result<()> {
    receipt_retention::retirement(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_rpc_checkpoint_retirement_keeps_unrelated_sql_runnable() -> Result<()> {
    receipt_retention::checkpoint_retirement().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_s3_checkpoint_proof_overlaps_private_retirement() -> Result<()> {
    receipt_retention::s3_checkpoint_retirement(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_s3_checkpoint_retirement_joins_before_shutdown() -> Result<()> {
    receipt_retention::s3_checkpoint_retirement(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn enrollment_authority_loss_keeps_controller_alive() -> Result<()> {
    Box::pin(runtime_fixture::enrollment_authority_loss_keeps_controller_alive()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn concurrent_enrollment_one_cell() -> Result<()> {
    runtime_fixture::initialize_cells(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_concurrent_enrollment_one_cell() -> Result<()> {
    runtime_fixture::initialize_cells(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_enrollment_and_commands_reuse_owned_workspace_barriers() -> Result<()> {
    Box::pin(runtime_fixture::owned_workspace_barriers()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn materialized_cell_scratch_needs_no_ancestor_sync() -> Result<()> {
    Box::pin(runtime_fixture::materialized_scratch_barriers()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn materialized_live_apply_reuses_exact_producer_image() -> Result<()> {
    Box::pin(runtime_fixture::prepared_image_reuse(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_live_apply_reuses_exact_producer_image() -> Result<()> {
    Box::pin(runtime_fixture::prepared_image_reuse(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn enrollment_recovery_after_leadership_change() -> Result<()> {
    runtime_fixture::recover_initialization(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_enrollment_recovery_after_leadership_change() -> Result<()> {
    runtime_fixture::recover_initialization(true).await
}

#[path = "support/raft_ltx_fixture.rs"]
#[allow(dead_code)]
mod images;

include!("support/cell_group_engine_fixture.rs");

use raft::prelude::Entry;

impl Cluster {
    async fn restart(&mut self, n: usize) -> Result<()> {
        let mut old = self.voters.remove(n);
        let filesystem_work = old.filesystem_work;
        drop(old.held.take());
        drop(old.owner.take());
        old.log.close().await?;
        drop(old);
        let number = n as u8 + 1;
        let base = self._root.path().join(format!("node-{number}"));
        let gate = fault::Gate::new(None);
        let log = self
            .domain
            .run(ReplicaLog::open(
                ReplicaLogOptions::new(
                    base.join("log"),
                    NodeId::new([number; 16])?,
                    DiskLineage::new([number + 10; 16])?,
                    ProcessGeneration::new([21; 16])?,
                    LogOpenMode::Resume,
                ),
                Arc::new(fault::FaultFileSystem { gate: gate.clone() }),
            ))
            .await??;
        let permit = self
            .domain
            .run(self.directory.bootstrap_group_member(&self.birth, &log))
            .await??;
        let tree = ManifestTree::new(self.birth.route().clone(), ManifestLimits::default())?;
        let mut pages = ManifestPageStore::open(
            &base.join("pages"),
            Arc::new(DirectFileSystem),
            1024,
            16 * 1024 * 1024,
            16,
        )?;
        let images = GenerationStore::open(
            base.join("images"),
            Arc::new(DirectFileSystem),
            Default::default(),
        )?;
        let marker = permit.group().group_manifest()?.context("selected root")?;
        let prepared = tree.prepare_complete(
            permit.group(),
            &mut pages,
            marker.root(),
            marker.position(),
            marker.membership_revision(),
            |leaf| {
                let CellImageCommitment::Materialized(digest) = leaf.version.image.commitment
                else {
                    return Err(ManifestError::Invalid("fixture materialized image"));
                };
                let state = ImageState {
                    epoch: leaf.version.image.epoch,
                    txid: TXID(leaf.version.image.txid),
                    checksum: leaf.version.image.checksum,
                    digest,
                    length: leaf.geometry.length,
                    page_size: leaf.geometry.page_size,
                };
                let id = image_id(&leaf.version.history, leaf.version.sequence.get())
                    .map_err(|_| ManifestError::Invalid("fixture image id"))?;
                images
                    .adopt(id, state)
                    .map(CellImagePin::Materialized)
                    .map_err(|_| ManifestError::Invalid("fixture recovery image"))
            },
        )?;
        // As startup adoption does: replay recreates images above the durable
        // root under deterministic names.
        images.retain_only(&[])?;
        while images.reclaim(4096)?.files != 0 {}
        let owner = self
            .domain
            .run(CellGroupOwner::start(
                permit,
                prepared,
                self.options.clone(),
                [number; 32],
            ))
            .await??;
        self.voters.insert(
            n,
            Voter {
                log,
                owner: Some(owner),
                tree,
                pages: Some(pages),
                images,
                extents: None,
                gate,
                paused: false,
                held: None,
                filesystem_work,
            },
        );
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn three_cells_one_rawnode_per_voter() -> Result<()> {
    let mut cluster = Cluster::new().await?;
    cluster.elect().await?;
    let route = cluster.birth.route().clone();
    let mut expected = Vec::new();
    for (n, name) in ["alpha", "beta", "gamma"].into_iter().enumerate() {
        let bytes = images::image(
            None,
            &format!(
                "CREATE TABLE value(n); INSERT INTO value VALUES ({});",
                n + 1
            ),
        )?;
        let cut = images::Cut::new(&[], &bytes, 0, true, false);
        let cell = history(&route, name)?;
        cluster.voters[0].owner.as_mut().unwrap().propose(request(
            &route,
            cell.clone(),
            1,
            &cut,
        )?)?;
        cluster.drive(false).await?;
        expected.push((cell, bytes));
    }
    for step in 0..9 {
        let i = step % 3;
        let (cell, before) = &mut expected[i];
        let sequence = step / 3 + 2;
        let after = images::image(Some(before), "UPDATE value SET n = n + 10;")?;
        let cut = images::Cut::new(before, &after, sequence as u64 - 1, true, false);
        cluster.voters[0].owner.as_mut().unwrap().propose(request(
            &route,
            cell.clone(),
            sequence as u64,
            &cut,
        )?)?;
        cluster.drive(false).await?;
        *before = after;
    }
    assert_eq!(cluster.voters.len(), 3);
    for n in 0..3 {
        let owner = cluster.voters[n].owner.as_ref().unwrap();
        assert_eq!(owner.manifest().marker().root().cells(), 3);
        for (cell, bytes) in &expected {
            let (leaf, CellImagePin::Materialized(pin)) =
                owner.manifest().pin_cell(&cell.cell).context("cell")?
            else {
                anyhow::bail!("image")
            };
            assert_eq!(leaf.version.history, *cell);
            assert_eq!(leaf.version.sequence.get(), 4);
            assert_eq!(&images::read(&pin)?, bytes);
        }
        let duplicate = cluster
            .domain
            .run(CellGroupOwner::start(
                cluster.permit(n).await?,
                owner.manifest().clone(),
                RaftRuntimeOptions::default(),
                [50; 32],
            ))
            .await?;
        assert!(matches!(duplicate, Err(RuntimeError::AlreadyAttached)));
        assert_eq!(
            owner.manifest().marker(),
            cluster.voters[0]
                .owner
                .as_ref()
                .unwrap()
                .manifest()
                .marker()
        );
    }
    cluster.voters[0]
        .owner
        .as_mut()
        .unwrap()
        .read_index(b"barrier".to_vec())?;
    cluster.drive(false).await?;
    assert!(cluster.reads.iter().any(|(n, term, index, context)| *n == 0
        && context == b"barrier"
        && *term
            == cluster.voters[0]
                .owner
                .as_ref()
                .unwrap()
                .status()
                .unwrap()
                .term
        && *index
            <= cluster.voters[0]
                .owner
                .as_ref()
                .unwrap()
                .manifest()
                .marker()
                .position()
                .index));
    cluster.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn ordinary_mutations_serve_before_their_root_and_replay_after_restart() -> Result<()> {
    let mut cluster = Cluster::new().await?;
    cluster.elect().await?;
    let route = cluster.birth.route().clone();
    let cell = history(&route, "alpha")?;
    let mut bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES (1);")?;
    let cut = images::Cut::new(&[], &bytes, 0, true, false);
    cluster.voters[0]
        .owner
        .as_mut()
        .unwrap()
        .propose(request(&route, cell.clone(), 1, &cut)?)?;
    cluster.drive(false).await?;
    let enrolled = cluster.voters[0]
        .owner
        .as_ref()
        .unwrap()
        .manifest()
        .marker()
        .clone();
    for voter in &cluster.voters {
        assert_eq!(
            voter.log.cell_groups()?[0].group_manifest()?.as_ref(),
            Some(&enrolled)
        );
    }
    for sequence in 2..=6u64 {
        let after = images::image(Some(&bytes), "UPDATE value SET n = n + 1;")?;
        let cut = images::Cut::new(&bytes, &after, sequence - 1, true, false);
        cluster.voters[0].owner.as_mut().unwrap().propose(request(
            &route,
            cell.clone(),
            sequence,
            &cut,
        )?)?;
        cluster.drive_with_flush(false, None, false).await?;
        bytes = after;
    }
    let applied = cluster.voters[0]
        .owner
        .as_ref()
        .unwrap()
        .manifest()
        .marker()
        .clone();
    for voter in &cluster.voters {
        assert_eq!(voter.owner.as_ref().unwrap().manifest().marker(), &applied);
        let durable = voter.log.cell_groups()?[0]
            .group_manifest()?
            .context("durable root")?;
        assert!(durable.position().index < applied.position().index);
        let (leaf, CellImagePin::Materialized(pin)) = voter
            .owner
            .as_ref()
            .unwrap()
            .manifest()
            .pin_cell(&cell.cell)
            .context("cell")?
        else {
            anyhow::bail!("image")
        };
        assert_eq!(leaf.version.sequence.get(), 6);
        assert_eq!(images::read(&pin)?, bytes);
    }

    // A restarted follower replays from its durable root to the same root.
    cluster.restart(2).await?;
    cluster.drive_with_flush(false, None, false).await?;
    cluster.voters[0]
        .owner
        .as_mut()
        .unwrap()
        .read_index(b"replayed".to_vec())?;
    cluster.drive_with_flush(false, None, false).await?;
    let replayed = cluster.voters[2].owner.as_ref().unwrap();
    assert_eq!(replayed.manifest().marker(), &applied);
    let (_, CellImagePin::Materialized(pin)) =
        replayed.manifest().pin_cell(&cell.cell).context("cell")?
    else {
        anyhow::bail!("image")
    };
    assert_eq!(images::read(&pin)?, bytes);

    // An idle tick persists every applied root.
    for voter in &mut cluster.voters {
        voter.owner.as_mut().unwrap().tick()?;
    }
    cluster.drive_with_flush(false, None, false).await?;
    for voter in &cluster.voters {
        assert_eq!(
            voter.log.cell_groups()?[0].group_manifest()?.as_ref(),
            Some(&applied)
        );
    }
    cluster.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn root_seal_interval_defers_an_idle_tick_until_the_oldest_unsealed_entry_ages() -> Result<()>
{
    let mut cluster = Cluster::with_options(RaftRuntimeOptions {
        tick_interval_ms: None,
        root_seal_interval_ms: Some(60_000),
        ..Default::default()
    })
    .await?;
    cluster.elect().await?;
    let route = cluster.birth.route().clone();
    let cell = history(&route, "alpha")?;
    let mut bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES (1);")?;
    let cut = images::Cut::new(&[], &bytes, 0, true, false);
    cluster.voters[0]
        .owner
        .as_mut()
        .unwrap()
        .propose(request(&route, cell.clone(), 1, &cut)?)?;
    cluster.drive_with_flush(false, None, false).await?;
    let enrolled = cluster.voters[0]
        .owner
        .as_ref()
        .unwrap()
        .manifest()
        .marker()
        .clone();
    let enrolled = enrolled.position();
    let after_two = images::image(Some(&bytes), "UPDATE value SET n = n + 1;")?;
    let cut = images::Cut::new(&bytes, &after_two, 1, true, false);
    cluster.voters[0]
        .owner
        .as_mut()
        .unwrap()
        .propose(request(&route, cell.clone(), 2, &cut)?)?;
    cluster.drive_with_flush(false, None, false).await?;
    bytes = after_two;
    let applied_two = cluster.voters[0].owner.as_ref().unwrap().status()?.applied;
    assert!(applied_two.index.get() > enrolled.index.get());
    for voter in &cluster.voters {
        let durable = voter.log.cell_groups()?[0]
            .group_manifest()?
            .context("durable root")?;
        assert_eq!(durable.position(), enrolled);
    }
    // Two idle ticks before the interval elapses leave the lazy root unsealed:
    // with the option unset the first tick would have sealed it.
    for _ in 0..2 {
        for voter in &mut cluster.voters {
            voter.owner.as_mut().unwrap().tick()?;
        }
        cluster.drive_with_flush(false, None, false).await?;
    }
    for voter in &cluster.voters {
        let durable = voter.log.cell_groups()?[0]
            .group_manifest()?
            .context("durable root")?;
        assert_eq!(durable.position(), enrolled);
        assert_eq!(
            voter.owner.as_ref().unwrap().status()?.durable,
            Some(enrolled)
        );
    }
    // A later election-stable log write can still fold the leading applied
    // root into its own sync; the newest root then stays lazy.
    let after_three = images::image(Some(&bytes), "UPDATE value SET n = n + 1;")?;
    let cut = images::Cut::new(&bytes, &after_three, 2, true, false);
    cluster.voters[0]
        .owner
        .as_mut()
        .unwrap()
        .propose(request(&route, cell.clone(), 3, &cut)?)?;
    cluster.drive_with_flush(false, None, false).await?;
    let applied_three = cluster.voters[0].owner.as_ref().unwrap().status()?.applied;
    assert!(applied_three.index.get() > applied_two.index.get());
    for voter in &cluster.voters {
        let durable = voter.log.cell_groups()?[0]
            .group_manifest()?
            .context("durable root")?;
        assert_eq!(durable.position(), applied_two);
    }
    for _ in 0..2 {
        for voter in &mut cluster.voters {
            voter.owner.as_mut().unwrap().tick()?;
        }
        cluster.drive_with_flush(false, None, false).await?;
    }
    for voter in &cluster.voters {
        let durable = voter.log.cell_groups()?[0]
            .group_manifest()?
            .context("durable root")?;
        assert_eq!(durable.position(), applied_two);
        assert_eq!(
            voter.owner.as_ref().unwrap().status()?.durable,
            Some(applied_two)
        );
    }
    // An explicit flush request bypasses the interval, as archive coverage and
    // durable-root consumers need.
    for voter in &mut cluster.voters {
        assert!(voter.owner.as_mut().unwrap().persist_root()?.is_some());
    }
    cluster.drive_with_flush(false, None, false).await?;
    for voter in &cluster.voters {
        assert_eq!(
            voter.log.cell_groups()?[0].group_manifest()?.as_ref(),
            Some(
                cluster.voters[0]
                    .owner
                    .as_ref()
                    .unwrap()
                    .manifest()
                    .marker()
            )
        );
        assert_eq!(
            voter.owner.as_ref().unwrap().status()?.durable,
            Some(applied_three)
        );
    }
    cluster.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn root_seal_interval_deadline_lets_an_idle_tick_seal_the_applied_root() -> Result<()> {
    const INTERVAL_MS: u64 = 80;
    let mut cluster = Cluster::with_options(RaftRuntimeOptions {
        tick_interval_ms: None,
        root_seal_interval_ms: Some(INTERVAL_MS),
        ..Default::default()
    })
    .await?;
    cluster.elect().await?;
    let route = cluster.birth.route().clone();
    let cell = history(&route, "alpha")?;
    let bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES (1);")?;
    let enroll = images::Cut::new(&[], &bytes, 0, true, false);
    cluster.voters[0].owner.as_mut().unwrap().propose(request(
        &route,
        cell.clone(),
        1,
        &enroll,
    )?)?;
    cluster.drive_with_flush(false, None, false).await?;
    let after = images::image(Some(&bytes), "UPDATE value SET n = n + 1;")?;
    let cut = images::Cut::new(&bytes, &after, 1, true, false);
    cluster.voters[0]
        .owner
        .as_mut()
        .unwrap()
        .propose(request(&route, cell.clone(), 2, &cut)?)?;
    cluster.drive_with_flush(false, None, false).await?;
    let applied = cluster.voters[0]
        .owner
        .as_ref()
        .unwrap()
        .manifest()
        .marker()
        .clone();
    assert!(
        cluster.voters[0].owner.as_ref().unwrap().status()?.durable != Some(applied.position())
    );
    tokio::time::sleep(std::time::Duration::from_millis(INTERVAL_MS + 60)).await;
    for voter in &mut cluster.voters {
        voter.owner.as_mut().unwrap().tick()?;
    }
    cluster.drive_with_flush(false, None, false).await?;
    for voter in &cluster.voters {
        assert_eq!(
            voter.log.cell_groups()?[0].group_manifest()?.as_ref(),
            Some(&applied)
        );
    }
    cluster.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn root_seal_interval_stays_bounded_by_lazy_entries_and_non_lazy_entries() -> Result<()> {
    let mut cluster = Cluster::with_options(RaftRuntimeOptions {
        tick_interval_ms: None,
        root_seal_interval_ms: Some(60_000),
        ..Default::default()
    })
    .await?;
    cluster.elect().await?;
    let route = cluster.birth.route().clone();
    let cell = history(&route, "alpha")?;
    let mut bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES (1);")?;
    let cut = images::Cut::new(&[], &bytes, 0, true, false);
    cluster.voters[0]
        .owner
        .as_mut()
        .unwrap()
        .propose(request(&route, cell.clone(), 1, &cut)?)?;
    cluster.drive_with_flush(false, None, false).await?;
    let enrolled = cluster.voters[0]
        .owner
        .as_ref()
        .unwrap()
        .manifest()
        .marker()
        .position();
    for sequence in 2..=34u64 {
        let after = images::image(Some(&bytes), "UPDATE value SET n = n + 1;")?;
        let cut = images::Cut::new(&bytes, &after, sequence - 1, true, false);
        cluster.voters[0].owner.as_mut().unwrap().propose(request(
            &route,
            cell.clone(),
            sequence,
            &cut,
        )?)?;
        cluster.drive_with_flush(false, None, false).await?;
        bytes = after;
        let applied = cluster.voters[0].owner.as_ref().unwrap().status()?.applied;
        for voter in &cluster.voters {
            let durable = voter.log.cell_groups()?[0]
                .group_manifest()?
                .context("durable root")?
                .position();
            assert!(
                applied.index.get().saturating_sub(durable.index.get()) <= 256,
                "lazy root lag exceeded its entry bound at sequence {sequence}"
            );
        }
    }
    let applied = cluster.voters[0].owner.as_ref().unwrap().status()?.applied;
    let durable = cluster.voters[0].log.cell_groups()?[0]
        .group_manifest()?
        .context("durable root")?
        .position();
    assert!(
        durable.index.get() > enrolled.index.get(),
        "the entry bound did not force an intermediate seal"
    );
    assert_eq!(applied.index.get() - durable.index.get(), 1);

    // An enrollment is not a lazy mutation, so it seals the leading root first
    // and then applies with its own synchronous root write.
    let beta = history(&route, "beta")?;
    let beta_bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES (2);")?;
    let beta_cut = images::Cut::new(&[], &beta_bytes, 0, true, false);
    cluster.voters[0]
        .owner
        .as_mut()
        .unwrap()
        .propose(request(&route, beta, 1, &beta_cut)?)?;
    cluster.drive_with_flush(false, None, false).await?;
    let applied = cluster.voters[0].owner.as_ref().unwrap().status()?.applied;
    for voter in &cluster.voters {
        assert_eq!(
            voter.log.cell_groups()?[0].group_manifest()?.as_ref(),
            Some(
                cluster.voters[0]
                    .owner
                    .as_ref()
                    .unwrap()
                    .manifest()
                    .marker()
            )
        );
        assert_eq!(
            voter.owner.as_ref().unwrap().status()?.durable,
            Some(applied)
        );
    }
    cluster.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn root_seal_interval_deferred_roots_replay_to_the_applied_state_after_restart() -> Result<()>
{
    let mut cluster = Cluster::with_options(RaftRuntimeOptions {
        tick_interval_ms: None,
        root_seal_interval_ms: Some(60_000),
        ..Default::default()
    })
    .await?;
    cluster.elect().await?;
    let route = cluster.birth.route().clone();
    let cell = history(&route, "alpha")?;
    let mut bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES (1);")?;
    let cut = images::Cut::new(&[], &bytes, 0, true, false);
    cluster.voters[0]
        .owner
        .as_mut()
        .unwrap()
        .propose(request(&route, cell.clone(), 1, &cut)?)?;
    cluster.drive_with_flush(false, None, false).await?;
    for sequence in 2..=5u64 {
        let after = images::image(Some(&bytes), "UPDATE value SET n = n + 1;")?;
        let cut = images::Cut::new(&bytes, &after, sequence - 1, true, false);
        cluster.voters[0].owner.as_mut().unwrap().propose(request(
            &route,
            cell.clone(),
            sequence,
            &cut,
        )?)?;
        cluster.drive_with_flush(false, None, false).await?;
        bytes = after;
    }
    let applied = cluster.voters[0]
        .owner
        .as_ref()
        .unwrap()
        .manifest()
        .marker()
        .clone();
    for voter in &cluster.voters {
        let durable = voter.log.cell_groups()?[0]
            .group_manifest()?
            .context("durable root")?;
        assert!(durable.position().index.get() < applied.position().index.get());
    }
    // The interval deferred the roots, so the restarted follower must replay
    // the committed suffix from its durable root to the same applied root.
    cluster.restart(2).await?;
    cluster.drive_with_flush(false, None, false).await?;
    cluster.voters[0]
        .owner
        .as_mut()
        .unwrap()
        .read_index(b"replayed".to_vec())?;
    cluster.drive_with_flush(false, None, false).await?;
    let replayed = cluster.voters[2].owner.as_ref().unwrap();
    assert_eq!(replayed.manifest().marker(), &applied);
    let (_, CellImagePin::Materialized(pin)) =
        replayed.manifest().pin_cell(&cell.cell).context("cell")?
    else {
        anyhow::bail!("image")
    };
    assert_eq!(images::read(&pin)?, bytes);
    cluster.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn physical_owner_rejects_exhausted_peer_entry_counters() -> Result<()> {
    let mut cluster = Cluster::new().await?;
    let before = cluster.voters[0].owner.as_ref().unwrap().status()?;
    let message = Message {
        msg_type: MessageType::MsgAppend,
        from: 2,
        to: 1,
        term: 2,
        log_term: 1,
        index: u64::MAX - 3,
        entries: vec![Entry {
            term: 1,
            index: u64::MAX - 2,
            ..Default::default()
        }]
        .into(),
        ..Default::default()
    };
    assert!(matches!(
        cluster.voters[0].owner.as_mut().unwrap().step(message),
        Err(RuntimeError::Invalid(_))
    ));
    let after = cluster.voters[0].owner.as_ref().unwrap().status()?;
    assert_eq!(before.term, after.term);
    assert_eq!(before.applied, after.applied);
    cluster.elect().await?;
    cluster.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn physical_owner_requires_read_quorum() -> Result<()> {
    let mut cluster = Cluster::new().await?;
    cluster.elect().await?;
    cluster.voters[0]
        .owner
        .as_mut()
        .unwrap()
        .read_index(b"minority".to_vec())?;
    cluster.drive(true).await?;
    assert!(cluster.reads.is_empty());
    for _ in 0..50 {
        cluster.voters[0].owner.as_mut().unwrap().tick()?;
        cluster.drive(true).await?;
    }
    assert!(!cluster.voters[0].owner.as_ref().unwrap().status()?.ready);
    assert!(cluster.voters[0]
        .owner
        .as_mut()
        .unwrap()
        .read_index(b"stale".to_vec())
        .is_err());
    cluster.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn apply_prefix_never_skips_slow_cell() -> Result<()> {
    let mut cluster = Cluster::new().await?;
    cluster.elect().await?;
    let route = cluster.birth.route().clone();
    let mut expected = Vec::new();
    for name in ["slow", "later"] {
        let cell = history(&route, name)?;
        let bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES (1);")?;
        let cut = images::Cut::new(&[], &bytes, 0, true, false);
        cluster.voters[0].owner.as_mut().unwrap().propose(request(
            &route,
            cell.clone(),
            1,
            &cut,
        )?)?;
        cluster.drive(false).await?;
        expected.push((cell, bytes));
    }
    let before = cluster.voters[0]
        .owner
        .as_ref()
        .unwrap()
        .manifest()
        .marker()
        .clone();
    cluster.voters[1].paused = true;
    cluster.voters[2].paused = true;
    for (cell, bytes) in &mut expected {
        let after = images::image(Some(bytes), "UPDATE value SET n = 2;")?;
        let cut = images::Cut::new(bytes, &after, 1, true, false);
        cluster.voters[0].owner.as_mut().unwrap().propose(request(
            &route,
            cell.clone(),
            2,
            &cut,
        )?)?;
        cluster.drive(false).await?;
        *bytes = after;
    }
    for voter in &cluster.voters[1..] {
        let status = voter.owner.as_ref().unwrap().status()?;
        assert_eq!(status.applied, before.position());
        assert_eq!(status.committed.get(), before.position().index.get() + 2);
        assert_eq!(voter.owner.as_ref().unwrap().manifest().marker(), &before);
        assert_eq!(
            voter.held.as_ref().unwrap().ticket.position().index.get(),
            before.position().index.get() + 1
        );
    }
    let foreign = cluster.voters[2].held.as_ref().unwrap().ticket.clone();
    let voter = &mut cluster.voters[1];
    let apply = voter.held.take().context("held slow apply")?;
    let next = prepare(voter, &apply)?;
    assert!(matches!(
        voter
            .owner
            .as_mut()
            .unwrap()
            .complete_apply(foreign, next.clone()),
        Err(RuntimeError::StaleCompletion)
    ));
    // Correct image and apply position cannot authorize a fabricated proposal
    // witness. Completion must match the exact committed cell-addressed entry.
    let (leaf, image) = next.pin_cell(&expected[0].0.cell).context("changed cell")?;
    let mut forged_leaf = leaf.clone();
    forged_leaf.witness.proposal = ProposalId::new([254; 16])?;
    assert_ne!(forged_leaf.witness, leaf.witness);
    let old = apply
        .base
        .pin_cell(&expected[0].0.cell)
        .context("old cell")?
        .0;
    let forged = voter.tree.prepare_update(
        voter.pages.as_mut().context("fixture page owner")?,
        &apply.base,
        forged_leaf,
        Some(&old.version),
        image,
    )?;
    assert!(matches!(
        voter
            .owner
            .as_mut()
            .unwrap()
            .complete_apply(apply.ticket.clone(), forged,),
        Err(RuntimeError::Invalid(_))
    ));
    assert_eq!(voter.owner.as_ref().unwrap().manifest().marker(), &before);
    let unchanged = voter.tree.prepare_unchanged(
        voter.pages.as_ref().context("fixture page owner")?,
        &apply.base,
        apply.ticket.position(),
    )?;
    assert!(matches!(
        voter
            .owner
            .as_mut()
            .unwrap()
            .complete_apply(apply.ticket.clone(), unchanged),
        Err(RuntimeError::Invalid(_))
    ));
    voter.paused = false;
    voter
        .owner
        .as_mut()
        .unwrap()
        .complete_apply(apply.ticket, next)?;
    cluster.drive(false).await?;
    assert_eq!(
        cluster.voters[1]
            .owner
            .as_ref()
            .unwrap()
            .manifest()
            .marker(),
        cluster.voters[0]
            .owner
            .as_ref()
            .unwrap()
            .manifest()
            .marker()
    );

    // Restart the other follower with both entries committed but neither applied.
    // The restored marker stays behind until the real owner replays its log tail.
    cluster.restart(2).await?;
    assert_eq!(
        cluster.voters[2]
            .owner
            .as_ref()
            .unwrap()
            .manifest()
            .marker(),
        &before
    );
    // A durable tail is not a commit announcement. After restart the peer
    // learns any deferred commit through the ordinary leader/quorum protocol.
    let leader_index = cluster.voters[0]
        .owner
        .as_ref()
        .unwrap()
        .status()?
        .committed;
    let restored_log = cluster.voters[2].log.cell_group(&route.history)?;
    let tail = raft::Storage::last_index(&restored_log)?;
    let durable_commit = raft::Storage::initial_state(&restored_log)?
        .hard_state
        .commit;
    assert_eq!(tail, leader_index.get(), "restart lost a durable entry");
    eprintln!(
        "RETAINED_PREFIX durable_commit={durable_commit} tail={tail} leader={}",
        leader_index.get()
    );
    let read_context = b"restarted-apply-prefix".to_vec();
    cluster.voters[0]
        .owner
        .as_mut()
        .unwrap()
        .read_index(read_context.clone())?;
    cluster.drive(false).await?;
    assert!(cluster.reads.iter().any(|(node, _, index, context)| {
        *node == 0 && *index == leader_index && context == &read_context
    }));
    for voter in &cluster.voters {
        let owner = voter.owner.as_ref().unwrap();
        assert_eq!(
            owner.manifest().marker(),
            cluster.voters[0]
                .owner
                .as_ref()
                .unwrap()
                .manifest()
                .marker()
        );
        for (cell, bytes) in &expected {
            let (leaf, CellImagePin::Materialized(pin)) = owner
                .manifest()
                .pin_cell(&cell.cell)
                .context("restored cell")?
            else {
                anyhow::bail!("image")
            };
            assert_eq!(leaf.version.sequence.get(), 2);
            assert_eq!(&images::read(&pin)?, bytes);
        }
    }
    cluster.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn physical_owner_backpressures_slow_apply_without_losing_commits() -> Result<()> {
    let mut cluster = Cluster::with_options(RaftRuntimeOptions {
        max_proposal_bytes: 8192,
        max_message_bytes: 12_288,
        max_group_apply_bytes: 16_384,
        max_apply_bytes: 32_768,
        ..Default::default()
    })
    .await?;
    cluster.elect().await?;
    let route = cluster.birth.route().clone();
    let cell = history(&route, "busy")?;
    let mut bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES (1);")?;
    let cut = images::Cut::new(&[], &bytes, 0, true, false);
    cluster.voters[0]
        .owner
        .as_mut()
        .unwrap()
        .propose(request(&route, cell.clone(), 1, &cut)?)?;
    cluster.drive(false).await?;
    let before = cluster.voters[2]
        .owner
        .as_ref()
        .unwrap()
        .manifest()
        .marker()
        .clone();
    cluster.voters[2].paused = true;
    for sequence in 2..=40 {
        let after = images::image(Some(&bytes), "UPDATE value SET n = n + 1;")?;
        let cut = images::Cut::new(&bytes, &after, sequence - 1, true, false);
        cluster.voters[0].owner.as_mut().unwrap().propose(request(
            &route,
            cell.clone(),
            sequence,
            &cut,
        )?)?;
        cluster.drive(false).await?;
        bytes = after;
    }
    assert!(
        !cluster.network.is_empty(),
        "the slow voter must exert real transport backpressure"
    );
    assert_eq!(
        cluster.voters[2]
            .owner
            .as_ref()
            .unwrap()
            .manifest()
            .marker(),
        &before
    );
    let voter = &mut cluster.voters[2];
    let apply = voter.held.take().context("held apply")?;
    let next = prepare(voter, &apply)?;
    voter.paused = false;
    voter
        .owner
        .as_mut()
        .unwrap()
        .complete_apply(apply.ticket, next)?;
    cluster.drive(false).await?;
    assert!(cluster.network.is_empty());
    for voter in &cluster.voters {
        let (leaf, CellImagePin::Materialized(pin)) = voter
            .owner
            .as_ref()
            .unwrap()
            .manifest()
            .pin_cell(&cell.cell)
            .context("caught-up cell")?
        else {
            anyhow::bail!("image")
        };
        assert_eq!(leaf.version.sequence.get(), 40);
        assert_eq!(images::read(&pin)?, bytes);
    }
    cluster.close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn physical_owner_retains_lease_through_cancelled_sync() -> Result<()> {
    let mut cluster = Cluster::new().await?;
    cluster.elect().await?;
    let permit = cluster.permit(0).await?;
    let root = cluster.voters[0].owner.as_ref().unwrap().manifest().clone();
    let route = cluster.birth.route().clone();
    let bytes = images::image(None, "CREATE TABLE value(n); INSERT INTO value VALUES (1);")?;
    let cut = images::Cut::new(&[], &bytes, 0, true, false);
    let entry = request(&route, history(&route, "held")?, 1, &cut)?;
    let owner = cluster.voters[0].owner.as_mut().unwrap();
    owner.propose(entry)?;
    let CellGroupEffect::Persist(work) = owner.poll()?.context("append persistence")? else {
        anyhow::bail!("append must persist before sending")
    };
    assert!(owner.poll()?.is_none(), "no append messages before sync");
    for _ in 0..100 {
        assert!(matches!(owner.tick(), Err(RuntimeError::NotReady)));
    }
    let gate = cluster.voters[0].gate.clone();
    let release = gate.arm(fault::HOLD_SYNC);
    let mut write = Box::pin(work.run());
    match tokio::time::timeout(
        Duration::from_secs(5),
        futures_util::future::select(&mut write, Box::pin(gate.entered.notified())),
    )
    .await?
    {
        futures_util::future::Either::Left(_) => anyhow::bail!("sync did not enter held gate"),
        futures_util::future::Either::Right(_) => (),
    }
    let early = (|| -> Result<usize> {
        let mut messages = 0;
        for _ in 0..32 {
            match cluster.voters[0].owner.as_mut().unwrap().poll()? {
                Some(CellGroupEffect::Message(message)) => {
                    anyhow::ensure!(message.get_msg_type() == MessageType::MsgAppend);
                    messages += 1;
                }
                None => break,
                _ => anyhow::bail!("application authority escaped a held append sync"),
            }
        }
        Ok(messages)
    })();
    drop(write);
    drop(cluster.voters[0].owner.take());
    let duplicate = cluster
        .domain
        .run(CellGroupOwner::start(
            permit,
            root.clone(),
            RaftRuntimeOptions::default(),
            [61; 32],
        ))
        .await?;
    assert!(matches!(duplicate, Err(RuntimeError::AlreadyAttached)));
    drop(release);
    cluster.voters[0].log.purge().await?;
    let permit = cluster.permit(0).await?;
    let owner = cluster
        .domain
        .run(CellGroupOwner::start(
            permit,
            root,
            RaftRuntimeOptions::default(),
            [62; 32],
        ))
        .await??;
    cluster.voters[0].owner = Some(owner);
    cluster.close().await?;
    let early = early?;
    eprintln!(
        "READY_NETWORK_CANCEL {{\"earlyAppendMessages\":{early},\"physicalLeaseRetained\":true}}"
    );
    anyhow::ensure!(
        early > 0,
        "eligible append messages waited for physical completion"
    );
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn linearizable_change_reads_wait_for_the_exact_cell() -> Result<()> {
    runtime_fixture::change_reads(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_linearizable_change_reads_wait_for_the_exact_cell() -> Result<()> {
    runtime_fixture::change_reads(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn version_reads_wait_for_an_unapplied_cell() -> Result<()> {
    runtime_fixture::unapplied_cell_reads(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_version_reads_wait_for_an_unapplied_cell() -> Result<()> {
    runtime_fixture::unapplied_cell_reads(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn leader_read_barrier_recovers_lost_heartbeats_without_clock_ticks() -> Result<()> {
    for rooted in [false, true] {
        Box::pin(runtime_fixture::leader_read_retry(rooted)).await?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn leader_lease_reads_skip_heartbeats_until_leadership_changes() -> Result<()> {
    Box::pin(runtime_fixture::lease_reads()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn linearizable_read_cohorts_keep_fresh_barriers() -> Result<()> {
    Box::pin(runtime_fixture::cohort_reads(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_linearizable_read_cohorts_keep_fresh_barriers() -> Result<()> {
    Box::pin(runtime_fixture::cohort_reads(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn linearizable_read_cohorts_refuse_term_change() -> Result<()> {
    Box::pin(runtime_fixture::cohort_invalidated(false, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_linearizable_read_cohorts_refuse_term_change() -> Result<()> {
    Box::pin(runtime_fixture::cohort_invalidated(true, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn linearizable_read_cohorts_refuse_configuration_change() -> Result<()> {
    Box::pin(runtime_fixture::cohort_invalidated(false, true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_linearizable_read_cohorts_refuse_configuration_change() -> Result<()> {
    Box::pin(runtime_fixture::cohort_invalidated(true, true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn strong_read_at_group_barrier() -> Result<()> {
    runtime_fixture::coherent_reads(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_strong_read_at_group_barrier() -> Result<()> {
    runtime_fixture::coherent_reads(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn selected_reader_revalidates_authority_after_callback() -> Result<()> {
    runtime_fixture::authority_during_callback(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_selected_reader_revalidates_authority_after_callback() -> Result<()> {
    runtime_fixture::authority_during_callback(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn cell_query_pins_deadline_and_cancelled_cleanup() -> Result<()> {
    runtime_fixture::query_lifecycle(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_cell_query_pins_deadline_and_cancelled_cleanup() -> Result<()> {
    runtime_fixture::query_lifecycle(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_workers_prepare_committed_cell_images() -> Result<()> {
    runtime_fixture::apply_images(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_shared_workers_prepare_committed_cell_images() -> Result<()> {
    runtime_fixture::apply_images(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn unrelated_cell_mutation_does_not_stall_sql_preparation() -> Result<()> {
    runtime_fixture::pipeline_unrelated_mutation(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_unrelated_cell_mutation_does_not_stall_sql_preparation() -> Result<()> {
    runtime_fixture::pipeline_unrelated_mutation(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_apply_cancelled_close_joins_preparation() -> Result<()> {
    runtime_fixture::apply_cancellation(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_shared_apply_cancelled_close_joins_preparation() -> Result<()> {
    runtime_fixture::apply_cancellation(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_apply_sync_failure_preserves_selected_root() -> Result<()> {
    runtime_fixture::apply_failure(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_shared_apply_sync_failure_preserves_selected_root() -> Result<()> {
    runtime_fixture::apply_failure(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn deferred_apply_barrier_failure_refuses_root_write() -> Result<()> {
    runtime_fixture::deferred_apply_failure(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_deferred_apply_barrier_failure_refuses_root_write() -> Result<()> {
    runtime_fixture::deferred_apply_failure(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_apply_recovers_selected_images_before_replay() -> Result<()> {
    runtime_fixture::recover_apply(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_shared_apply_recovers_selected_images_before_replay() -> Result<()> {
    runtime_fixture::recover_apply(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn registered_commands_use_cell_identity_and_receipts() -> Result<()> {
    runtime_fixture::registered_commands(false).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn materialized_commands_discard_scratch_without_directory_durability() -> Result<()> {
    runtime_fixture::disposable_directory().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_registered_commands_use_cell_identity_and_receipts() -> Result<()> {
    runtime_fixture::registered_commands(true).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn registered_queries_keep_cell_observation_and_ownership() -> Result<()> {
    Box::pin(runtime_fixture::registered_queries(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_registered_queries_keep_cell_observation_and_ownership() -> Result<()> {
    Box::pin(runtime_fixture::registered_queries(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_warm_readers_reuse_only_the_same_cell_and_root() -> Result<()> {
    Box::pin(runtime_fixture::warm_reader_reuse()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn joined_query_replies_release_node_operation_capacity() -> Result<()> {
    Box::pin(runtime_fixture::joined_query_capacity(false, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn joined_query_replies_release_group_operation_capacity() -> Result<()> {
    Box::pin(runtime_fixture::joined_query_capacity(false, true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_joined_query_replies_release_node_operation_capacity() -> Result<()> {
    Box::pin(runtime_fixture::joined_query_capacity(true, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_joined_query_replies_release_group_operation_capacity() -> Result<()> {
    Box::pin(runtime_fixture::joined_query_capacity(true, true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn catalog_routed_queries_preserve_invocation_and_authority() -> Result<()> {
    Box::pin(runtime_fixture::routed_queries(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_catalog_routed_queries_preserve_invocation_and_authority() -> Result<()> {
    Box::pin(runtime_fixture::routed_queries(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn catalog_routed_commands_preserve_producer_and_receipts() -> Result<()> {
    Box::pin(runtime_fixture::routed_commands(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_catalog_routed_commands_preserve_producer_and_receipts() -> Result<()> {
    Box::pin(runtime_fixture::routed_commands(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn pending_command_progress_skips_redundant_sql() -> Result<()> {
    Box::pin(runtime_fixture::pending_progress(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_pending_command_progress_skips_redundant_sql() -> Result<()> {
    Box::pin(runtime_fixture::pending_progress(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn retained_pending_producer_skips_resume_after_stale_observation() -> Result<()> {
    Box::pin(runtime_fixture::stale_pending_progress(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_retained_pending_producer_skips_resume_after_stale_observation() -> Result<()> {
    Box::pin(runtime_fixture::stale_pending_progress(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn pending_rpc_checkpoint_view_skips_repeated_sql() -> Result<()> {
    Box::pin(runtime_fixture::rpc_checkpoint_pending_progress(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_pending_rpc_checkpoint_view_skips_repeated_sql() -> Result<()> {
    Box::pin(runtime_fixture::rpc_checkpoint_pending_progress(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn physical_group_transport_multiplexes_real_raft() -> Result<()> {
    Box::pin(runtime_fixture::physical_transport()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn catalog_commands_replicate_over_physical_tls() -> Result<()> {
    Box::pin(runtime_fixture::commands_over_tcp(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_catalog_commands_replicate_over_physical_tls() -> Result<()> {
    Box::pin(runtime_fixture::commands_over_tcp(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_enrollment_survives_initializer_disconnect() -> Result<()> {
    Box::pin(runtime_fixture::owned_enrollment(0, 0)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_enrollment_seals_late_preparation() -> Result<()> {
    Box::pin(runtime_fixture::owned_enrollment(0, 1)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_enrollment_survives_accepted_disconnect() -> Result<()> {
    Box::pin(runtime_fixture::owned_enrollment(1, 0)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_enrollment_defers_unprovable_sql_resolution() -> Result<()> {
    Box::pin(runtime_fixture::owned_enrollment(1, 3)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_enrollment_resolves_after_deadline() -> Result<()> {
    Box::pin(runtime_fixture::owned_enrollment(1, 1)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_enrollment_joins_cancelled_shutdown() -> Result<()> {
    Box::pin(runtime_fixture::owned_enrollment(0, 2)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_enrollment_joins_accepted_shutdown() -> Result<()> {
    Box::pin(runtime_fixture::owned_enrollment(1, 2)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_enrollment_releases_completed_initializer_errors() -> Result<()> {
    Box::pin(runtime_fixture::owned_enrollment_failure(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_enrollment_joins_lost_worker_reply() -> Result<()> {
    Box::pin(runtime_fixture::owned_enrollment_failure(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn controller_enrollment_requires_registered_initializer() -> Result<()> {
    Box::pin(runtime_fixture::enrollment_requires_registration()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_queries_bind_cell_versions_and_gateway_owners() -> Result<()> {
    Box::pin(runtime_fixture::remote_queries()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_execution_uses_request_deadline_and_bounded_socket_io() -> Result<()> {
    Box::pin(runtime_fixture::remote_execution_deadlines()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_queries_retain_cancelled_sql_until_join() -> Result<()> {
    Box::pin(runtime_fixture::remote_query_lifecycle(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_queries_retain_expired_sql_until_join() -> Result<()> {
    Box::pin(runtime_fixture::remote_query_lifecycle(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_nonmember_queries_require_grants_without_local_replicas() -> Result<()> {
    Box::pin(runtime_fixture::nonmember_queries()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_nonmember_query_revocation_retains_physical_sql() -> Result<()> {
    Box::pin(runtime_fixture::nonmember_query_revocation(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_nonmember_query_route_replacement_refuses_stale_reply() -> Result<()> {
    Box::pin(runtime_fixture::nonmember_query_revocation(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_cached_dispatch_preserves_authority_during_catalog_outage() -> Result<()> {
    Box::pin(runtime_fixture::cached_dispatch_execution()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_commands_require_write_grants_and_exact_receipts() -> Result<()> {
    Box::pin(runtime_fixture::remote_commands()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_commands_survive_disconnected_sql_waiters() -> Result<()> {
    Box::pin(runtime_fixture::remote_command_lifecycle(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_command_revocation_preserves_admitted_ownership() -> Result<()> {
    Box::pin(runtime_fixture::remote_command_lifecycle(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_command_receipt_reconciles_unknown_reply() -> Result<()> {
    Box::pin(runtime_fixture::remote_command_receipt_reconciliation(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_command_receipt_absence_stays_unknown() -> Result<()> {
    Box::pin(runtime_fixture::remote_command_receipt_reconciliation(
        false,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_command_receipt_keeps_attempt_bank() -> Result<()> {
    Box::pin(runtime_fixture::remote_command_receipt_limits(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_command_receipt_keeps_original_admission() -> Result<()> {
    Box::pin(runtime_fixture::remote_command_receipt_limits(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_enrollment_requires_write_grants_and_exact_creation() -> Result<()> {
    Box::pin(runtime_fixture::remote_enrollment()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_enrollment_waits_for_logical_writer() -> Result<()> {
    Box::pin(runtime_fixture::remote_enrollment_writer_contention()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_enrollment_survives_disconnected_initializer() -> Result<()> {
    Box::pin(runtime_fixture::remote_enrollment_lifecycle(0)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_enrollment_revocation_retains_admitted_creation() -> Result<()> {
    Box::pin(runtime_fixture::remote_enrollment_lifecycle(1)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_enrollment_resolves_after_publication_deadline() -> Result<()> {
    Box::pin(runtime_fixture::remote_enrollment_lifecycle(2)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_receipt_lookup_requires_grants_and_never_executes_commands() -> Result<()> {
    Box::pin(runtime_fixture::receipt_lookup_ingress()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_receipt_lookup_keeps_unresolved_producers_at_capacity() -> Result<()> {
    Box::pin(runtime_fixture::receipt_lookup_pending()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_receipt_lookup_cancellation_preserves_active_writer() -> Result<()> {
    Box::pin(runtime_fixture::receipt_lookup_cancelled()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn dynamic_registration_preserves_live_groups_and_disconnected_waiters() -> Result<()> {
    runtime_fixture::registration_live().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn dynamic_registration_refuses_foreign_owners_and_retries_failed_catalog() -> Result<()> {
    runtime_fixture::registration_refusals().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn dynamic_registration_joins_attachment_before_cancelled_shutdown() -> Result<()> {
    runtime_fixture::registration_close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn dynamic_registration_recovers_selected_roots_into_an_empty_controller() -> Result<()> {
    runtime_fixture::registration_recovery().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn group_quarantine_retains_producer_and_serves_healthy_group() -> Result<()> {
    runtime_fixture::group_quarantine_retains_producer_and_serves_healthy_group().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_engine_sync_failure_still_stops_all_groups() -> Result<()> {
    runtime_fixture::shared_engine_sync_failure_still_stops_all_groups().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn provisioning_coalesces_and_serves() -> Result<()> {
    runtime_fixture::provisioning_coalesces_and_serves().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn provisioning_retries_retained_owner() -> Result<()> {
    runtime_fixture::provisioning_retries_retained_owner().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn provisioning_joins_cancelled_close() -> Result<()> {
    runtime_fixture::provisioning_joins_cancelled_close().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn provisioning_recovers_selected_roots() -> Result<()> {
    runtime_fixture::provisioning_recovers_selected_roots().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn provisioning_refusals_preserve_healthy_group() -> Result<()> {
    runtime_fixture::provisioning_refusals_preserve_healthy_group().await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn retained_log_materialized_refuses_new_callbacks_and_reclaims() -> Result<()> {
    Box::pin(runtime_fixture::retained_log_admission(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn retained_log_extents_refuse_new_callbacks_and_reclaim() -> Result<()> {
    Box::pin(runtime_fixture::retained_log_admission(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_follower_linearizable_reads_bind_live_quorum() -> Result<()> {
    Box::pin(runtime_fixture::follower_linearizable(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_follower_linearizable_reads_bind_live_quorum() -> Result<()> {
    Box::pin(runtime_fixture::follower_linearizable(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_recent_source_reads_keep_physical_deadline() -> Result<()> {
    Box::pin(runtime_fixture::recent_source_reads(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_recent_source_reads_keep_physical_deadline() -> Result<()> {
    Box::pin(runtime_fixture::recent_source_reads(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn shared_remote_follower_reads_preserve_constraints() -> Result<()> {
    Box::pin(runtime_fixture::remote_follower_reads(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_remote_follower_reads_preserve_constraints() -> Result<()> {
    Box::pin(runtime_fixture::remote_follower_reads(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn shared_controller_replica_routing_keeps_one_invocation() -> Result<()> {
    Box::pin(runtime_fixture::controller_routed_queries(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rooted_controller_replica_routing_keeps_one_invocation() -> Result<()> {
    Box::pin(runtime_fixture::controller_routed_queries(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn expired_replica_queries_report_their_deadline() -> Result<()> {
    Box::pin(runtime_fixture::expired_replica_queries_report_their_deadline()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn automatic_queries_leave_blocked_local_replica() -> Result<()> {
    Box::pin(runtime_fixture::automatic_queries_leave_blocked_local(
        false,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rooted_automatic_queries_leave_blocked_local_replica() -> Result<()> {
    Box::pin(runtime_fixture::automatic_queries_leave_blocked_local(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn automatic_queries_keep_first_progress_during_failover() -> Result<()> {
    Box::pin(runtime_fixture::automatic_queries_keep_first_progress(
        false,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rooted_automatic_queries_keep_first_progress_during_failover() -> Result<()> {
    Box::pin(runtime_fixture::automatic_queries_keep_first_progress(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn automatic_queries_join_catalog_refresh_before_first_reply() -> Result<()> {
    Box::pin(runtime_fixture::automatic_queries_finish_catalog_refresh(
        false,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rooted_automatic_queries_join_catalog_refresh_before_first_reply() -> Result<()> {
    Box::pin(runtime_fixture::automatic_queries_finish_catalog_refresh(
        true,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn shared_controller_queries_without_local_group_require_grants() -> Result<()> {
    Box::pin(runtime_fixture::nonmember_controller_queries(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn rooted_controller_queries_without_local_group_require_grants() -> Result<()> {
    Box::pin(runtime_fixture::nonmember_controller_queries(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn commit_metadata_joins_applied_root_publication() -> Result<()> {
    Box::pin(runtime_fixture::commit_metadata_publication(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_commit_metadata_joins_applied_root_publication() -> Result<()> {
    Box::pin(runtime_fixture::commit_metadata_publication(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn follower_commit_metadata_joins_applied_root_publication() -> Result<()> {
    Box::pin(runtime_fixture::follower_commit_metadata_publication(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn same_group_appends_while_applied_root_directory_sync_is_held() -> Result<()> {
    Box::pin(runtime_fixture::append_during_settlement()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_follower_commit_metadata_joins_applied_root_publication() -> Result<()> {
    Box::pin(runtime_fixture::follower_commit_metadata_publication(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn checkpoint_preserves_deferred_commit_for_applied_root() -> Result<()> {
    Box::pin(runtime_fixture::commit_metadata_checkpoint(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_checkpoint_preserves_deferred_commit_for_applied_root() -> Result<()> {
    Box::pin(runtime_fixture::commit_metadata_checkpoint(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn deferred_commit_ticket_refuses_another_replica_engine() -> Result<()> {
    Box::pin(runtime_fixture::foreign_commit_ticket()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn committed_prefetch_read_failure_keeps_selected_root() -> Result<()> {
    Box::pin(runtime_fixture::prepared_prefetch(
        false,
        runtime_fixture::PrefetchCheck::ReadFailure,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn committed_prefetch_close_releases_charged_successor() -> Result<()> {
    Box::pin(runtime_fixture::prepared_prefetch(
        false,
        runtime_fixture::PrefetchCheck::Close,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn committed_prefetch_yields_capacity_to_original_apply() -> Result<()> {
    Box::pin(runtime_fixture::prepared_prefetch(
        false,
        runtime_fixture::PrefetchCheck::Pressure,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn committed_prefetch_reuses_full_item_bank() -> Result<()> {
    Box::pin(runtime_fixture::prepared_prefetch(
        false,
        runtime_fixture::PrefetchCheck::ItemPressure,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_committed_prefetch_reuses_full_item_bank() -> Result<()> {
    Box::pin(runtime_fixture::prepared_prefetch(
        true,
        runtime_fixture::PrefetchCheck::ItemPressure,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn committed_prefetch_recheck_under_full_item_bank() -> Result<()> {
    Box::pin(runtime_fixture::prepared_prefetch(
        false,
        runtime_fixture::PrefetchCheck::ItemPressureReadFailure,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_committed_prefetch_recheck_under_full_item_bank() -> Result<()> {
    Box::pin(runtime_fixture::prepared_prefetch(
        true,
        runtime_fixture::PrefetchCheck::ItemPressureReadFailure,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_committed_prefetch_read_failure_keeps_selected_root() -> Result<()> {
    Box::pin(runtime_fixture::prepared_prefetch(
        true,
        runtime_fixture::PrefetchCheck::ReadFailure,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_committed_prefetch_close_releases_charged_successor() -> Result<()> {
    Box::pin(runtime_fixture::prepared_prefetch(
        true,
        runtime_fixture::PrefetchCheck::Close,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_committed_prefetch_yields_capacity_to_original_apply() -> Result<()> {
    Box::pin(runtime_fixture::prepared_prefetch(
        true,
        runtime_fixture::PrefetchCheck::Pressure,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn committed_prefetch_sync_failure_preserves_selected_root() -> Result<()> {
    Box::pin(runtime_fixture::prepared_prefetch(
        false,
        runtime_fixture::PrefetchCheck::SyncFailure,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_committed_prefetch_sync_failure_preserves_selected_root() -> Result<()> {
    Box::pin(runtime_fixture::prepared_prefetch(
        true,
        runtime_fixture::PrefetchCheck::SyncFailure,
    ))
    .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn committed_successor_arriving_during_image_preparation_shares_manifest_barrier(
) -> Result<()> {
    Box::pin(runtime_fixture::late_committed_prefetch(false, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn late_prefetch_cancelled_close_joins_new_reservation() -> Result<()> {
    Box::pin(runtime_fixture::late_committed_prefetch(false, true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_committed_successor_arriving_during_image_preparation_shares_manifest_barrier(
) -> Result<()> {
    Box::pin(runtime_fixture::late_committed_prefetch(true, false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_late_prefetch_cancelled_close_joins_new_reservation() -> Result<()> {
    Box::pin(runtime_fixture::late_committed_prefetch(true, true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn locally_durable_uncommitted_successor_is_not_prefetched() -> Result<()> {
    Box::pin(runtime_fixture::uncommitted_prefetch(false)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_locally_durable_uncommitted_successor_is_not_prefetched() -> Result<()> {
    Box::pin(runtime_fixture::uncommitted_prefetch(true)).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn submitted_mark_reached_after_apply_keeps_the_writer_warm() -> Result<()> {
    Box::pin(runtime_fixture::late_submitted_mark()).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn rooted_warm_writer_reuses_workspace_and_drains_on_retirement() -> Result<()> {
    Box::pin(runtime_fixture::warm_writer_reuse()).await
}
