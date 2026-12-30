# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Validate raw owner observations and derive bounded, source-stable deltas.

These are API/socket byte counts and operation histograms, not device I/O,
business acknowledgements or exact quantiles. Completion windows include work
started before the window; in-flight counts at both boundaries remain visible.
"""
import re

FIRST_GROUP_OPERATIONS = (
    'engine_queue',
    'engine_file_sync',
    'engine_directory_sync',
    'engine_persist',
    'sql_queue',
    'sql_stage',
    'sql_prepare',
    'sql_publish',
    'sql_query',
    'sql_archive_capture',
    'sql_other',
    'object_get',
    'object_put_create',
    'object_put_update',
    'object_put_overwrite',
    'controller_probe',
    'controller_action',
    'transport_control_queue',
    'transport_data_queue',
    'transport_control_exchange',
    'transport_data_exchange',
    'transport_query_reply_write',
    'transport_control_admit',
    'transport_data_admit',
    'archive_admission_check',
    'archive_admission_wait',
    'archive_publication_batch',
    'snapshot_encode',
    'recovery_authorize',
    'recovery_peer_fetch',
    'recovery_peer_receive',
    'recovery_append_queue',
    'recovery_append',
    'recovery_archive_fetch',
    'recovery_peer_verify',
    'recovery_archive_replay',
    'recovery_install',
    'recovery_archive_wait',
    'snapshot_encode_queue',
    'snapshot_seed_encode',
    'snapshot_checkpoint_encode',
    'snapshot_transfer_encode',
    'archive_physical_admission',
    'archive_physical_queue',
    'engine_purge',
    'first_group_archive',
    'first_group_attach',
    'first_group_quorum',
)
COMMAND_OPERATIONS = FIRST_GROUP_OPERATIONS + (
    'cell_command_local',
    'cell_command_s3_coverage',
    'cell_command_output_check',
    'cell_command_output_wait',
    'cell_command_s3_freshness',
)
SETTLEMENT_OPERATIONS = COMMAND_OPERATIONS + (
    'cell_command_prepare',
    'cell_command_submit',
    'cell_command_settle',
)
CHECKPOINT_OPERATIONS = SETTLEMENT_OPERATIONS + (
    'cell_checkpoint_prepare',
    'cell_checkpoint_submit',
    'cell_checkpoint_handoff',
    'cell_checkpoint_proof',
)
APPLY_PHASE_OFFSET = CHECKPOINT_OPERATIONS.index('sql_archive_capture')
APPLY_PHASE_OPERATIONS = CHECKPOINT_OPERATIONS[:APPLY_PHASE_OFFSET] + (
    'sql_image_prepare',
    'sql_image_inspect',
    'sql_manifest_prepare',
    'sql_manifest_recheck',
) + CHECKPOINT_OPERATIONS[APPLY_PHASE_OFFSET:]
ROOT_SETTLE_OPERATIONS = APPLY_PHASE_OPERATIONS + ('cell_root_settle', 'cell_root_settle_append_wait')
SETTLEMENT_COUNTERS = (
    'engine_file_read_bytes',
    'engine_file_write_requested_bytes',
    'engine_file_write_completed_bytes',
    'engine_persist_groups',
    'engine_persist_entries',
    'engine_persist_entry_bytes',
    'sql_stage_input_bytes',
    'sql_prepared_proposal_bytes',
    'sql_prepared_ltx_bytes',
    'sql_query_input_bytes',
    'sql_query_output_bytes',
    'object_get_body_bytes',
    'object_put_requested_bytes',
    'object_put_confirmed_bytes',
    'transport_control_read_bytes',
    'transport_control_write_bytes',
    'transport_data_read_bytes',
    'transport_data_write_bytes',
    'transport_query_read_bytes',
    'transport_query_write_bytes',
    'archive_admission_granted',
    'archive_admission_observation_refused',
    'archive_admission_retained_bytes_refused',
    'archive_admission_retained_entries_refused',
    'archive_admission_reserved_bytes_deferred',
    'archive_admission_reserved_entries_deferred',
    'archive_publication_cut_succeeded',
    'archive_publication_cut_failed',
    'archive_coverage_advanced',
    'archive_coverage_index_advance',
    'archive_coverage_image_pending',
    'archive_coverage_rejected',
    'archive_coverage_unchanged',
    'archive_coverage_missing_cell',
    'recovery_peer_received_bytes',
    'recovery_peer_appended_bytes',
    'snapshot_seed_encoded_bytes',
    'snapshot_checkpoint_encoded_bytes',
    'snapshot_transfer_encoded_bytes',
    'snapshot_prepared_hits',
    'snapshot_prepared_misses',
    'snapshot_prepared_reused_bytes',
    'cell_command_rpc_attempts',
    'cell_command_leader_probes',
    'cell_command_pre_admission_refusals',
    'cell_command_unconfirmed_replies',
    'cell_leader_advice_hits',
    'cell_command_directory_lookups',
    'cell_membership_demand_refreshes',
    'cell_membership_background_observations',
    'cell_membership_discovery_owners',
    'cell_membership_refresh_joins',
    'cell_linearizable_read_barriers',
    'cell_linearizable_read_cohort_joins',
    'cell_binding_applied_history_hints',
    'cell_linearizable_read_cohorts_started',
    'cell_leader_probe_owners',
    'cell_leader_probe_joins',
    'cell_leader_probe_finishes',
    'cell_group_tick_rounds',
    'cell_group_ticks_requested',
    'cell_group_ticks_coalesced',
    'cell_group_ticks_executed',
    'cell_group_election_timeouts',
    'cell_group_tick_admission_refusals',
    'cell_endpoint_demand_refreshes',
    'cell_endpoint_discovery_owners',
    'cell_endpoint_refresh_joins',
    'cell_kv_local_payload_preparations',
    'cell_kv_resolved_payload_preparations',
    'sql_node_admission_refusals',
    'sql_group_admission_refusals',
    'sql_worker_admission_refusals',
    'sql_stage_admission_refusals',
    'sql_stage_execution_refusals',
    'sql_private_open_refusals',
    'cell_command_submission_rejections',
    'cell_command_settlement_overloads',
)
CHECKPOINT_COUNTERS = SETTLEMENT_COUNTERS + (
    'cell_name_quorum_selections',
    'cell_binding_recovery_claims',
    'cell_binding_recovery_settlements',
    'cell_ingress_sequence_hints',
)
RETAINED_COUNTERS = CHECKPOINT_COUNTERS + (
    'cell_apply_prepared_pairs',
    'cell_apply_prefetch_hits',
    'cell_apply_prefetch_evictions',
    'cell_apply_prefetch_no_successor',
    'cell_apply_prefetch_admission_refusals',
    'cell_apply_prefetch_skipped',
    'cell_command_deadline_refusals',
    # Wide-population admission waits and per-site read refusal attribution.
    'sql_worker_queue_waits',
    'runtime_request_refusals',
    'runtime_queue_refusals',
    'cell_read_pin_refusals',
    'cell_read_group_refusals',
    'cell_read_cohort_refusals',
    'cell_read_capacity_waits',
    'cell_ingress_admission_waits',
    # Immutable-read SQL admission, local read execution and history discovery
    # refusals, then resource queries that had to discover their history.
    'sql_read_admission_refusals',
    'cell_read_execution_refusals',
    'cell_name_discovery_admission_refusals',
    'cell_resource_history_discoveries',
)
WRITER_COUNTER_OFFSET = RETAINED_COUNTERS.index('cell_command_submission_rejections')
ROOT_SETTLE_COUNTERS = RETAINED_COUNTERS[:WRITER_COUNTER_OFFSET] + (
    'sql_invocation_writer_parks',
    'sql_invocation_writer_resumes',
) + RETAINED_COUNTERS[WRITER_COUNTER_OFFSET:]
OBJECT_OPERATIONS = ROOT_SETTLE_OPERATIONS + ('object_list', 'object_delete')
PREPARATION_OPERATIONS = OBJECT_OPERATIONS + (
    'sql_credit_wait',
    'cell_command_authority',
    'sql_private_open',
    'sql_writer_wait',
    'sql_capture_growth',
)
WORKSPACE_OPERATIONS = PREPARATION_OPERATIONS + (
    'sql_workspace_lane',
    'sql_workspace_capacity',
    'sql_workspace_allocate',
    'sql_executor_open',
    'sql_workspace_reuse',
    'sql_writer_cleanup',
)
CLEANUP_OPERATIONS = WORKSPACE_OPERATIONS + ('sql_cleanup_queue', 'sql_cleanup_physical')
PHYSICAL_CLEANUP_OPERATIONS = CLEANUP_OPERATIONS + ('sql_cleanup_preview_retire', 'sql_cleanup_log_release', 'sql_cleanup_remove', 'sql_cleanup_sync_wait', 'sql_cleanup_sync')
ROOT_SYNC_OPERATIONS = PHYSICAL_CLEANUP_OPERATIONS + ('cell_root_image_sync', 'cell_root_page_sync')
BARRIER_OPERATIONS = ROOT_SYNC_OPERATIONS + ('cell_root_image_file_sync', 'cell_root_image_directory_sync')
PINNED_OPERATIONS = BARRIER_OPERATIONS + ('cell_read_authority', 'sql_query_open', 'sql_captured_cleanup')
CAPTURED_OPERATIONS = PINNED_OPERATIONS + ('sql_captured_retention', 'sql_captured_detached')
ARCHIVE_JOB_OPERATIONS = CAPTURED_OPERATIONS + (
    'archive_job',
    'archive_job_predecessor',
    'archive_job_capture',
    'archive_job_upload',
    'archive_job_verify',
    'archive_job_publish',
    'archive_job_adopt',
)
ROOT_WRITE_OFFSET = ARCHIVE_JOB_OPERATIONS.index('cell_root_settle_append_wait')
OPERATIONS = ARCHIVE_JOB_OPERATIONS[:ROOT_WRITE_OFFSET] + (
    'cell_root_write',
) + ARCHIVE_JOB_OPERATIONS[ROOT_WRITE_OFFSET:]
REQUEST_COUNTERS = ROOT_SETTLE_COUNTERS + (
    'object_head_requests', 'object_not_found', 'object_precondition_failures', 'object_list_entries',
)
OBJECT_FAMILIES = ('catalog', 'directory', 'registry', 'checkpoint', 'tail', 'payload', 'other')
OBJECT_SUBSETS = ('object_confirmation_reads', 'object_verification_reads', 'object_collection_reads',
                  'object_restore_reads', 'object_background_starts', 'object_foreground_starts')
OBJECT_COUNTERS = REQUEST_COUNTERS + tuple(
    f'object_{family}_{verb}' for family in OBJECT_FAMILIES for verb in ('reads', 'writes')
) + OBJECT_SUBSETS
OPENING_COUNTERS = OBJECT_COUNTERS + ('sql_opening_full', 'sql_opening_expired')
LEASE_COUNTERS = OPENING_COUNTERS + ('cell_linearizable_read_lease_hits', 'cell_linearizable_read_lease_probes',
                                     'engine_group_commit_lingers', 'engine_group_commit_linger_joins',
                                     'sql_query_warm_hits')
HELD_CUT_COUNTERS = LEASE_COUNTERS + (
    'checkpoint_cuts_held',
    'checkpoint_cuts_refused_sources',
    'checkpoint_cuts_refused_bytes',
    'checkpoint_cuts_evicted',
    'checkpoint_cuts_resumed',
    'checkpoint_resumes_refused',
    'checkpoint_undurable_skips',
    'checkpoint_busy_retries',
    'checkpoint_not_ready_retries',
    'checkpoint_overloaded_retries',
)
MEMORY_APPLY_OFFSET = HELD_CUT_COUNTERS.index('checkpoint_cuts_held')
# Stateless ingress identities replaced the per-cell sequence hints.
COUNTERS = tuple(name for name in HELD_CUT_COUNTERS[:MEMORY_APPLY_OFFSET]
                 if name != 'cell_ingress_sequence_hints') + (
    'sql_query_writer_hits',
    'cell_update_proofs',
    'cell_update_previews',
    'cell_memory_applies',
) + HELD_CUT_COUNTERS[MEMORY_APPLY_OFFSET:]
RECOVERY_COUNTERS = COUNTERS[:COUNTERS.index('cell_command_rpc_attempts')]
# The main-line archive used these routing counters before the recovery block.
MAIN_ROUTING_COUNTERS = (
    'cell_kv_resolved_payload_preparations',
    'cell_kv_local_payload_preparations',
    'cell_binding_applied_history_hints',
    'cell_membership_discovery_owners',
    'cell_membership_refresh_joins',
    'cell_linearizable_read_barriers',
    'cell_linearizable_read_cohort_joins',
    'cell_command_directory_lookups',
    'cell_membership_background_observations',
    'cell_membership_demand_refreshes',
    'cell_leader_advice_hits',
    'cell_command_rpc_attempts',
    'cell_command_leader_probes',
    'cell_command_pre_admission_refusals',
    'cell_command_unconfirmed_replies',
) + RECOVERY_COUNTERS
LEGACY_OPERATIONS = ('engine_queue', 'engine_file_sync', 'engine_directory_sync', 'engine_persist',
              'sql_queue', 'sql_stage', 'sql_prepare', 'sql_publish', 'sql_query',
              'sql_archive_capture', 'sql_other', 'object_get', 'object_put_create', 'object_put_update',
              'object_put_overwrite', 'controller_probe', 'controller_action',
              'transport_control_queue', 'transport_data_queue',
              'transport_control_exchange', 'transport_data_exchange',
              'transport_control_admit', 'transport_data_admit')
LEGACY_COUNTERS = ('engine_file_read_bytes', 'engine_file_write_requested_bytes',
            'engine_file_write_completed_bytes', 'engine_persist_groups',
            'engine_persist_entries', 'engine_persist_entry_bytes', 'sql_stage_input_bytes',
            'sql_prepared_proposal_bytes', 'sql_prepared_ltx_bytes',
            'sql_query_input_bytes', 'sql_query_output_bytes', 'object_get_body_bytes',
            'object_put_requested_bytes', 'object_put_confirmed_bytes', 'transport_control_read_bytes',
            'transport_control_write_bytes', 'transport_data_read_bytes', 'transport_data_write_bytes',
            'transport_query_read_bytes', 'transport_query_write_bytes')
ARCHIVE_OPERATIONS = LEGACY_OPERATIONS + ('archive_admission_check', 'archive_admission_wait',
                                   'archive_publication_batch', 'snapshot_encode')
ARCHIVE_COUNTERS = LEGACY_COUNTERS + ('archive_admission_granted', 'archive_admission_observation_refused',
    'archive_admission_retained_bytes_refused', 'archive_admission_retained_entries_refused',
    'archive_admission_reserved_bytes_deferred', 'archive_admission_reserved_entries_deferred',
    'archive_publication_cut_succeeded', 'archive_publication_cut_failed',
    'archive_coverage_advanced', 'archive_coverage_index_advance', 'archive_coverage_image_pending',
    'archive_coverage_rejected', 'archive_coverage_unchanged', 'archive_coverage_missing_cell')
BOUNDS = (50, 100, 250, 500, 1000, 2500, 5000, 10000, 25000, 50000,
          100000, 250000, 1000000, 5000000, 30000000, 60000000, 120000000, 300000000, 900000000, 1800000000, 3600000000, None)
LEGACY_BOUNDS = BOUNDS[:15] + (None,)
SCHEMAS = ((LEGACY_OPERATIONS, LEGACY_COUNTERS, LEGACY_BOUNDS),
           (ARCHIVE_OPERATIONS, ARCHIVE_COUNTERS, LEGACY_BOUNDS),
           (ARCHIVE_OPERATIONS + ('engine_purge',), ARCHIVE_COUNTERS, LEGACY_BOUNDS),
           # Retained measurement artifacts have a source-frozen vocabulary.
           # These schemas parse evidence only; they are not runtime readers.
           (FIRST_GROUP_OPERATIONS[:-3], COUNTERS[:COUNTERS.index('cell_command_rpc_attempts')], BOUNDS),
           (FIRST_GROUP_OPERATIONS[:-3], COUNTERS[:COUNTERS.index('cell_group_ticks_executed')], BOUNDS),
           (FIRST_GROUP_OPERATIONS, COUNTERS[:COUNTERS.index('cell_kv_local_payload_preparations')], BOUNDS),
           (FIRST_GROUP_OPERATIONS, COUNTERS[:COUNTERS.index('sql_node_admission_refusals')], BOUNDS),
           (FIRST_GROUP_OPERATIONS[:-3], MAIN_ROUTING_COUNTERS, BOUNDS),
           (FIRST_GROUP_OPERATIONS, RECOVERY_COUNTERS, BOUNDS),
           (FIRST_GROUP_OPERATIONS, SETTLEMENT_COUNTERS, BOUNDS),
           (COMMAND_OPERATIONS, SETTLEMENT_COUNTERS, BOUNDS),
           (SETTLEMENT_OPERATIONS, SETTLEMENT_COUNTERS, BOUNDS),
           (CHECKPOINT_OPERATIONS, CHECKPOINT_COUNTERS, BOUNDS),
           (APPLY_PHASE_OPERATIONS, RETAINED_COUNTERS[:RETAINED_COUNTERS.index('sql_worker_queue_waits')], BOUNDS),
           (APPLY_PHASE_OPERATIONS, RETAINED_COUNTERS[:RETAINED_COUNTERS.index('sql_read_admission_refusals')], BOUNDS),
           (APPLY_PHASE_OPERATIONS, RETAINED_COUNTERS, BOUNDS),
           (APPLY_PHASE_OPERATIONS, ROOT_SETTLE_COUNTERS, BOUNDS),
           (ROOT_SETTLE_OPERATIONS, ROOT_SETTLE_COUNTERS, BOUNDS),
           (OBJECT_OPERATIONS, REQUEST_COUNTERS, BOUNDS),
           (OBJECT_OPERATIONS, OBJECT_COUNTERS, BOUNDS),
           (PREPARATION_OPERATIONS, OBJECT_COUNTERS, BOUNDS),
           (WORKSPACE_OPERATIONS, OPENING_COUNTERS, BOUNDS),
           (CLEANUP_OPERATIONS, OPENING_COUNTERS, BOUNDS),
           (PHYSICAL_CLEANUP_OPERATIONS, OPENING_COUNTERS, BOUNDS),
           (ROOT_SYNC_OPERATIONS, OPENING_COUNTERS, BOUNDS),
           (BARRIER_OPERATIONS, OPENING_COUNTERS, BOUNDS),
           (PINNED_OPERATIONS, OPENING_COUNTERS, BOUNDS),
           (CAPTURED_OPERATIONS, OPENING_COUNTERS, BOUNDS),
           (CAPTURED_OPERATIONS, LEASE_COUNTERS, BOUNDS),
           (ARCHIVE_JOB_OPERATIONS, HELD_CUT_COUNTERS, BOUNDS),
           (OPERATIONS, COUNTERS, BOUNDS))
FIELDS = ('started', 'succeeded', 'failed', 'abandoned', 'timing_unavailable', 'count', 'sum_us')


def require(condition, message):
    if not condition:
        raise ValueError(message)


def decimal(value):
    require(isinstance(value, str) and re.fullmatch(r'0|[1-9][0-9]{0,19}', value),
            'invalid decimal observation')
    result = int(value)
    # A saturated value cannot distinguish overflow from an exact MAX sample.
    require(result < 2**64 - 1, 'saturated observation')
    return result


def histogram(operation, bounds):
    require(operation['count'] == operation['succeeded'] + operation['failed'] + operation['abandoned'],
            'outcome/histogram mismatch')
    require(operation['timing_unavailable'] == 0, 'unavailable operation timing')
    previous, minimum, maximum = 0, 0, 0
    for index, (bound, count) in enumerate(zip(bounds, operation['buckets'])):
        require(count >= previous, 'nonmonotone histogram')
        population = count - previous
        minimum += population * (0 if index == 0 else bounds[index-1] + 1)
        if bound is None:
            if population:
                maximum = None
        else:
            maximum += population * bound
        previous = count
    require(previous == operation['count'], 'histogram count mismatch')
    require(operation['sum_us'] >= minimum and (maximum is None or operation['sum_us'] <= maximum),
            'impossible histogram duration sum')


def snapshot(raw):
    require(isinstance(raw, dict) and set(raw) == {'source', 'available', 'saturated', 'sampled_at_us', 'counters', 'operations'},
            'invalid performance fields')
    require(raw['available'] is True and raw['saturated'] is False, 'unavailable performance sample')
    require(isinstance(raw['source'], str) and re.fullmatch('[0-9a-f]{32}', raw['source']), 'invalid performance source')
    counters, operations = {}, {}
    require(isinstance(raw['counters'], list) and isinstance(raw['operations'], list), 'invalid performance inventory')
    candidates = [(ops, counts, bounds) for ops, counts, bounds in SCHEMAS
                  if len(ops) == len(raw['operations']) and len(counts) == len(raw['counters'])]
    require(len(candidates) == 1, 'performance vocabulary differs')
    expected_operations, expected_counters, bounds = candidates[0]
    require(isinstance(raw['counters'], list) and len(raw['counters']) == len(expected_counters), 'counter vocabulary differs')
    for counter in raw['counters']:
        require(set(counter) == {'name', 'value'}, 'invalid counter fields')
        name = counter['name']
        require(name in expected_counters and name not in counters, 'counter vocabulary differs')
        counters[name] = decimal(counter['value'])
    require(isinstance(raw['operations'], list) and len(raw['operations']) == len(expected_operations), 'operation vocabulary differs')
    for operation in raw['operations']:
        require(set(operation) == {'name', 'buckets', *FIELDS}, 'invalid operation fields')
        name = operation['name']
        require(name in expected_operations and name not in operations, 'operation vocabulary differs')
        parsed = {field: decimal(operation[field]) for field in FIELDS}
        buckets = operation['buckets']
        require(isinstance(buckets, list) and len(buckets) == len(bounds), 'histogram bounds differ')
        parsed['buckets'] = []
        for bucket, expected in zip(buckets, bounds):
            require(set(bucket) == {'upper_us', 'count'}, 'invalid bucket fields')
            bound = None if bucket['upper_us'] is None else decimal(bucket['upper_us'])
            require(bound == expected, 'histogram bounds differ')
            parsed['buckets'].append(decimal(bucket['count']))
        histogram(parsed, bounds)
        require(parsed['started'] >= parsed['count'], 'completions exceed starts')
        operations[name] = parsed
    return {'source': raw['source'], 'sampled_at_us': decimal(raw['sampled_at_us']),
            'bounds': bounds, 'counters': counters, 'operations': operations}


def delta(before_raw, after_raw):
    before, after = snapshot(before_raw), snapshot(after_raw)
    require(before['source'] == after['source'], 'performance source changed')
    require(after['sampled_at_us'] > before['sampled_at_us'], 'owner sample clock did not advance')
    def difference(left, right):
        require(right >= left, 'performance counter reset')
        return right - left
    require(before['counters'].keys() == after['counters'].keys()
            and before['operations'].keys() == after['operations'].keys()
            and before['bounds'] == after['bounds'], 'performance vocabulary changed within run')
    bounds = before['bounds']
    counters = {name: difference(before['counters'][name], after['counters'][name]) for name in before['counters']}
    operations = {}
    for name in before['operations']:
        left, right = before['operations'][name], after['operations'][name]
        operation = {field: difference(left[field], right[field]) for field in FIELDS}
        operation['buckets'] = [difference(a, b) for a, b in zip(left['buckets'], right['buckets'])]
        histogram(operation, bounds)
        operation['inflight_before'] = left['started'] - left['count']
        operation['inflight_after'] = right['started'] - right['count']
        operation['quantile_upper_us'] = {}
        for label, numerator, denominator in [('p50', 1, 2), ('p95', 95, 100), ('p99', 99, 100), ('p99_9', 999, 1000)]:
            rank = (operation['count'] * numerator + denominator - 1) // denominator
            bound = next((bound for bound, count in zip(bounds, operation['buckets']) if count >= rank), None) if rank else None
            operation['quantile_upper_us'][label] = bound
        operations[name] = operation
    return {'source': before['source'], 'owner_sample_interval_us': after['sampled_at_us'] - before['sampled_at_us'],
            'counters': counters, 'operations': operations}


def samples(rows, node_count=3):
    require(type(node_count) is int and 3 <= node_count <= 5, 'unsupported sampled topology')
    return node_samples(rows, range(1, node_count + 1))


def node_samples(rows, nodes):
    require(isinstance(rows, list) and len(rows) == len(nodes), 'missing node samples')
    result, sources = {}, set()
    for row in rows:
        require(set(row) == {'node', 'started_ns', 'finished_ns', 'sample'}, 'invalid sample envelope')
        node = row['node']
        require(type(node) is int and node in nodes and node not in result, 'invalid or duplicate sampled node')
        require(type(row['started_ns']) is int and type(row['finished_ns']) is int
                and 0 <= row['started_ns'] < row['finished_ns'], 'invalid request interval')
        require(isinstance(row['sample'], dict) and set(row['sample']) == {'resources', 'performance'}, 'invalid node sample')
        require(isinstance(row['sample']['resources'], dict) and row['sample']['resources'].get('sql') is not None
                and row['sample']['resources'].get('physical_counts') is not None, 'unavailable resource sample')
        observed = snapshot(row['sample']['performance'])
        require(observed['source'] not in sources, 'duplicate physical measurement source')
        sources.add(observed['source'])
        result[node] = row
    return result


def window_delta(before, after):
    require(before.keys() == after.keys(), 'sampled cohort changed within a phase')
    require(max(row['finished_ns'] for row in before.values()) <= min(row['started_ns'] for row in after.values()),
            'overlapping phase boundaries')
    return [{'node': node, 'request_window_ns': [before[node]['started_ns'], after[node]['finished_ns']],
             **delta(before[node]['sample']['performance'], after[node]['sample']['performance'])}
            for node in sorted(before)]


def phases(raw, warmup, node_count=3):
    expected = ['warmup', 'measurement'] if warmup else ['measurement']
    require(isinstance(raw, dict) and set(raw) == set(expected), 'missing or unexpected measurement phase')
    result, previous = {}, None
    for phase in expected:
        require(set(raw[phase]) == {'before', 'after'}, 'missing phase boundary')
        before, after = samples(raw[phase]['before'], node_count), samples(raw[phase]['after'], node_count)
        if previous is not None:
            require(max(row['finished_ns'] for row in previous.values()) <= min(row['started_ns'] for row in before.values()),
                    'overlapping phases')
            for node in before:
                delta(previous[node]['sample']['performance'], before[node]['sample']['performance'])
        result[phase] = window_delta(before, after)
        previous = after
    return result


def periodic(observations, sources):
    node_count = len(sources)
    require(set(sources) == set(range(1, node_count + 1)), 'invalid periodic source nodes')
    previous, count = None, 0
    for raw in observations:
        current = samples(raw, node_count)
        for node, row in current.items():
            require(row['sample']['performance']['source'] == sources[node], 'periodic source differs from phase source')
        if previous is not None:
            require(max(row['finished_ns'] for row in previous.values()) <= min(row['started_ns'] for row in current.values()),
                    'overlapping periodic samples')
            for node in current:
                delta(previous[node]['sample']['performance'], current[node]['sample']['performance'])
        previous, count = current, count + 1
    require(count > 0, 'missing periodic node samples')
    return count
