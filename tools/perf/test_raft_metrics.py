# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Measurement evidence must fail closed on reset, loss or impossible samples."""
import copy
from pathlib import Path
import re
import unittest
from raft_metrics import (
    APPLY_PHASE_OPERATIONS, WORKSPACE_OPERATIONS, OBJECT_COUNTERS, PREPARATION_OPERATIONS, OBJECT_OPERATIONS, BOUNDS, CHECKPOINT_COUNTERS, CHECKPOINT_OPERATIONS, COMMAND_OPERATIONS,
    ARCHIVE_JOB_OPERATIONS, CAPTURED_OPERATIONS, COUNTERS, FIELDS, FIRST_GROUP_OPERATIONS, HELD_CUT_COUNTERS,
    LEASE_COUNTERS, OPENING_COUNTERS, OPERATIONS,
    PINNED_OPERATIONS, RETAINED_COUNTERS, ROOT_SETTLE_COUNTERS,
    ROOT_SETTLE_OPERATIONS, SETTLEMENT_COUNTERS,
    SETTLEMENT_OPERATIONS, delta, node_samples, periodic, phases, samples, snapshot, window_delta,
)


def observation(source='1' * 32, stamp=1, operations=OPERATIONS, counters=COUNTERS):
    return {'source': source, 'available': True, 'saturated': False, 'sampled_at_us': str(stamp),
            'counters': [{'name': name, 'value': '0'} for name in counters],
            'operations': [{'name': name, **dict.fromkeys(FIELDS, '0'),
                            'buckets': [{'upper_us': None if upper is None else str(upper), 'count': '0'} for upper in BOUNDS]}
                           for name in operations]}


def completed(raw, duration, outcome='succeeded'):
    operation = raw['operations'][1]
    for field in ('started', outcome, 'count'):
        operation[field] = str(int(operation[field]) + 1)
    operation['sum_us'] = str(int(operation['sum_us']) + duration)
    for bucket in operation['buckets']:
        if bucket['upper_us'] is None or duration <= int(bucket['upper_us']):
            bucket['count'] = str(int(bucket['count']) + 1)


def rows(stamp, node_count=3):
    return [{'node': node, 'started_ns': stamp * 10 + node, 'finished_ns': stamp * 10 + node + 1,
             'sample': {'performance': observation(str(node) * 32, stamp), 'resources': {'sql': {}, 'physical_counts': {}}}}
            for node in range(1, node_count + 1)]


class Measurements(unittest.TestCase):
    def test_metric_contract_matches_the_native_owner(self):
        rust = (Path(__file__).resolve().parents[2] / 'crates/cellule/durability/raft/performance.rs').read_text()
        def native_names(kind):
            names = dict(re.findall(r'Self::(\w+) =>\s*(?:\{\s*)?"([a-z0-9_]+)"',
                                    rust.split(f'impl {kind} {{', 1)[1].split('#[derive', 1)[0]))
            variants = re.findall(rf'{kind}::(\w+)',
                                  rust.split(f'const {kind.upper()}S:', 1)[1].split('];', 1)[0])
            return tuple(names[variant] for variant in variants)
        self.assertEqual(OPERATIONS, native_names('Operation'))
        self.assertEqual(COUNTERS, native_names('Counter'))
        bounds = rust.split('const BOUNDS_US:', 1)[1].split('= [', 1)[1].split('];', 1)[0]
        values = [value.strip().replace('_', '') for value in bounds.split(',') if value.strip()]
        self.assertEqual(BOUNDS, tuple(None if value == 'u64::MAX' else int(value) for value in values))

    def test_integer_precision_and_bucket_upper_bounds(self):
        before, after = observation(), observation(stamp=2)
        before['counters'][0]['value'] = str(2**63)
        after['counters'][0]['value'] = str(2**63 + 3)
        for duration in (50, 51, 100, 101):
            completed(after, duration)
        result = delta(before, after)
        self.assertEqual(result['counters'][COUNTERS[0]], 3)
        self.assertEqual(result['operations']['engine_file_sync']['quantile_upper_us'],
                         {'p50': 100, 'p95': 250, 'p99': 250, 'p99_9': 250})
        self.assertEqual(result['operations']['engine_file_sync']['sum_us'], 302)
        self.assertIsNone(result['operations']['sql_query']['quantile_upper_us']['p50'])

    def test_inflight_crosses_window_and_failure_is_not_success(self):
        before, after = observation(), observation(stamp=2)
        before['operations'][1]['started'] = '1'
        completed(after, 40_000_000, 'failed')
        operation = delta(before, after)['operations']['engine_file_sync']
        self.assertEqual((operation['started'], operation['failed'], operation['succeeded']), (0, 1, 0))
        self.assertEqual((operation['inflight_before'], operation['inflight_after']), (1, 0))
        self.assertEqual(operation['quantile_upper_us']['p99'], 60_000_000)

    def test_missing_unavailable_saturated_and_clock_samples_refuse(self):
        for field, value in [('available', False), ('saturated', True), ('sampled_at_us', None),
                             ('available', 1), ('source', 'invalid')]:
            with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                raw = observation()
                raw[field] = value
                snapshot(raw)
        raw = observation()
        del raw['operations']
        with self.assertRaises(ValueError):
            snapshot(raw)

    def test_bad_decimal_observations_refuse(self):
        for value in (0, True, '-1', '1.0', '01', '1e3', str(2**64 - 1), str(2**64), ''):
            with self.subTest(value=value), self.assertRaises(ValueError):
                raw = observation()
                raw['counters'][0]['value'] = value
                snapshot(raw)

    def test_duplicate_or_missing_vocabulary_refuses(self):
        for field in ('operations', 'counters'):
            for duplicate in (False, True):
                with self.subTest(field=field, duplicate=duplicate), self.assertRaises(ValueError):
                    raw = observation()
                    if duplicate:
                        raw[field][1] = raw[field][0]
                    else:
                        raw[field].pop()
                    snapshot(raw)

    def test_changed_source_and_reset_refuse(self):
        before, after = observation(), observation(stamp=2)
        for mutate in (lambda r: r.update(source='2' * 32), lambda r: r.update(sampled_at_us='1')):
            changed = copy.deepcopy(after)
            mutate(changed)
            with self.assertRaises(ValueError):
                delta(before, changed)
        before['counters'][0]['value'] = '1'
        with self.assertRaises(ValueError):
            delta(before, after)

    def test_impossible_histogram_and_missing_clock_refuse(self):
        for field, value in [('count', '2'), ('sum_us', '49'), ('started', '0'), ('timing_unavailable', '1')]:
            with self.subTest(field=field), self.assertRaises(ValueError):
                raw = observation()
                completed(raw, 51)
                raw['operations'][1][field] = value
                snapshot(raw)
        raw = observation()
        raw['operations'][1]['buckets'][0]['upper_us'] = '51'
        with self.assertRaises(ValueError):
            snapshot(raw)

    def test_monotone_snapshots_with_impossible_bucket_delta_refuse(self):
        before, after = observation(), observation(stamp=2)
        completed(before, 100)
        completed(after, 50)
        completed(after, 101)
        # Both snapshots and each cumulative count are valid independently.
        # Their delta has [1, 0, 1], which cannot be a histogram.
        snapshot(before)
        snapshot(after)
        with self.assertRaises(ValueError):
            delta(before, after)

    def test_phases_require_every_node_and_continuous_sources(self):
        raw = {'warmup': {'before': rows(1), 'after': rows(2)},
               'measurement': {'before': rows(3), 'after': rows(4)}}
        self.assertEqual(len(phases(raw, True)['measurement']), 3)
        raw['measurement']['before'][0]['sample']['performance']['source'] = '4' * 32
        with self.assertRaises(ValueError):
            phases(raw, True)
        for modify in (lambda r: r.pop(), lambda r: r[0].update(node=2),
                       lambda r: r[0]['sample'].update(resources={'groups': None}),
                       lambda r: r[0].update(finished_ns=0)):
            raw = rows(1)
            modify(raw)
            with self.assertRaises(ValueError):
                samples(raw)

    def test_periodic_samples_require_nonempty_continuous_phase_sources(self):
        sources = {node: str(node) * 32 for node in (1, 2, 3)}
        self.assertEqual(periodic([rows(1), rows(2)], sources), 2)
        for evidence in ([], [rows(2), rows(1)]):
            with self.assertRaises(ValueError):
                periodic(evidence, sources)
        bad = rows(1)
        bad[0]['sample']['performance']['source'] = '4' * 32
        with self.assertRaises(ValueError):
            periodic([bad], sources)

    def test_window_delta_requires_exact_noncontiguous_cohort_and_same_boots(self):
        keep = [1, 3, 4, 6]
        before, after = [[row for row in rows(stamp, 6) if row['node'] in keep] for stamp in (1, 2)]
        start = node_samples(before, keep)
        end = node_samples(after, keep)
        self.assertEqual([row['node'] for row in window_delta(start, end)], keep)
        with self.assertRaisesRegex(ValueError, 'cohort changed'):
            window_delta(start, node_samples(rows(2, 6), range(1, 7)))
        with self.assertRaisesRegex(ValueError, 'overlapping phase'):
            window_delta(end, start)
        after[-1]['sample']['performance']['source'] = '7' * 32
        with self.assertRaisesRegex(ValueError, 'source changed'):
            window_delta(start, end)

    def test_overlapping_boundaries_or_missing_phase_refuse(self):
        for raw in ({}, {'measurement': {'before': rows(2), 'after': rows(1)}},
                    {'measurement': {'before': rows(1)}}):
            with self.assertRaises(ValueError):
                phases(raw, False)


class ReclamationVocabulary(unittest.TestCase):
    def test_current_command_phases_require_the_complete_counter_inventory(self):
        for boundary in ('cell_kv_local_payload_preparations', 'sql_node_admission_refusals'):
            raw = observation()
            raw['counters'] = raw['counters'][:COUNTERS.index(boundary)]
            with self.subTest(boundary=boundary), self.assertRaises(ValueError):
                snapshot(raw)

    def test_retained_first_group_windows_keep_all_operations(self):
        raw = observation(operations=FIRST_GROUP_OPERATIONS, counters=SETTLEMENT_COUNTERS)
        later = copy.deepcopy(raw)
        later['sampled_at_us'] = '2'
        self.assertEqual(tuple(delta(raw, later)['operations']), FIRST_GROUP_OPERATIONS)
        with self.assertRaises(ValueError):
            delta(raw, observation(stamp=2))
        raw['operations'].pop()
        with self.assertRaises(ValueError):
            snapshot(raw)

    def test_primitive_snapshots_preserve_complete_historical_counter_inventories(self):
        for boundary in ('cell_kv_local_payload_preparations', 'sql_node_admission_refusals'):
            raw = observation(operations=FIRST_GROUP_OPERATIONS)
            raw['counters'] = raw['counters'][:COUNTERS.index(boundary)]
            later = copy.deepcopy(raw)
            later['sampled_at_us'] = '2'
            later['counters'][-1]['value'] = '3'
            result = delta(raw, later)
            self.assertEqual(result['counters'][raw['counters'][-1]['name']], 3)
            self.assertNotIn('sql_node_admission_refusals', result['counters'])
            with self.assertRaises(ValueError):
                delta(raw, observation(stamp=2))
            raw['counters'].pop()
            with self.assertRaises(ValueError):
                snapshot(raw)
        # Retained evidence ends at a complete earlier vocabulary; every partial
        # truncation of the two newest counter blocks still refuses.
        oldest = RETAINED_COUNTERS.index('sql_worker_queue_waits')
        retained = {oldest, RETAINED_COUNTERS.index('sql_read_admission_refusals')}
        for kept in range(oldest + 1, len(RETAINED_COUNTERS)):
            raw = observation(operations=APPLY_PHASE_OPERATIONS, counters=RETAINED_COUNTERS)
            raw['counters'] = raw['counters'][:kept]
            with self.subTest(kept=kept):
                if kept in retained:
                    snapshot(raw)
                else:
                    with self.assertRaises(ValueError):
                        snapshot(raw)

        older = observation(operations=APPLY_PHASE_OPERATIONS, counters=RETAINED_COUNTERS)
        later = observation(stamp=2, operations=APPLY_PHASE_OPERATIONS, counters=RETAINED_COUNTERS)
        self.assertEqual(tuple(delta(older, later)['counters']), RETAINED_COUNTERS)
        with self.assertRaisesRegex(ValueError, 'vocabulary changed'):
            delta(older, observation(stamp=2))
        for name in ('sql_invocation_writer_parks', 'sql_invocation_writer_resumes'):
            raw = observation()
            raw['counters'] = [counter for counter in raw['counters'] if counter['name'] != name]
            with self.subTest(name=name), self.assertRaises(ValueError):
                snapshot(raw)

    def test_root_settlement_histograms_preserve_the_previous_schema(self):
        before = observation(operations=APPLY_PHASE_OPERATIONS, counters=ROOT_SETTLE_COUNTERS)
        after = observation(stamp=2, operations=APPLY_PHASE_OPERATIONS, counters=ROOT_SETTLE_COUNTERS)
        self.assertEqual(tuple(delta(before, after)['operations']), APPLY_PHASE_OPERATIONS)
        with self.assertRaisesRegex(ValueError, 'vocabulary changed'):
            delta(before, observation(stamp=2))
        partial = observation(operations=ROOT_SETTLE_OPERATIONS[:-1], counters=ROOT_SETTLE_COUNTERS)
        with self.assertRaisesRegex(ValueError, 'vocabulary differs'):
            snapshot(partial)

    def test_preparation_timers_require_complete_matching_windows(self):
        prior = observation(operations=OBJECT_OPERATIONS, counters=OBJECT_COUNTERS)
        previous = observation(operations=PREPARATION_OPERATIONS, counters=OBJECT_COUNTERS)
        self.assertIn('sql_credit_wait', snapshot(previous)['operations'])
        self.assertNotIn('sql_workspace_lane', snapshot(previous)['operations'])
        for counter in ('sql_opening_full', 'sql_opening_expired'):
            with self.assertRaisesRegex(ValueError, 'vocabulary differs'):
                snapshot(observation(counters=tuple(x for x in COUNTERS if x != counter)))
        self.assertNotIn('sql_credit_wait', snapshot(prior)['operations'])
        with self.assertRaisesRegex(ValueError, 'vocabulary changed'):
            delta(prior, observation(stamp=2))
        for op in ('sql_credit_wait', 'sql_private_open', 'cell_command_authority',
                   'sql_writer_wait', 'sql_capture_growth', 'sql_workspace_lane',
                   'sql_workspace_capacity', 'sql_workspace_allocate', 'sql_executor_open',
                   'sql_writer_cleanup', 'sql_workspace_reuse', 'sql_cleanup_queue', 'sql_cleanup_physical', 'sql_cleanup_preview_retire', 'sql_cleanup_log_release', 'sql_cleanup_remove', 'sql_cleanup_sync_wait', 'sql_cleanup_sync', 'cell_root_image_sync', 'cell_root_page_sync',
                   'cell_root_image_file_sync', 'cell_root_image_directory_sync',
                   'cell_read_authority', 'sql_query_open', 'sql_captured_cleanup'):
            self.assertIn(op, snapshot(observation())['operations'])
            with self.assertRaisesRegex(ValueError, 'vocabulary differs'):
                snapshot(observation(operations=tuple(x for x in OPERATIONS if x != op)))

    def test_captured_retention_has_its_own_window(self):
        old = observation(operations=PINNED_OPERATIONS, counters=OPENING_COUNTERS)
        self.assertNotIn('sql_captured_retention', snapshot(old)['operations'])
        for op in ('sql_captured_retention', 'sql_captured_detached'):
            self.assertIn(op, snapshot(observation())['operations'])
            with self.assertRaisesRegex(ValueError, 'vocabulary differs'):
                snapshot(observation(operations=tuple(x for x in OPERATIONS if x != op)))
        with self.assertRaisesRegex(ValueError, 'vocabulary changed'):
            delta(old, observation(stamp=2))

    def test_quorum_roadmap_counters_require_complete_matching_windows(self):
        prior = observation(operations=CAPTURED_OPERATIONS, counters=OPENING_COUNTERS)
        self.assertNotIn('cell_linearizable_read_lease_hits', snapshot(prior)['counters'])
        current = snapshot(observation())['counters']
        for counter in ('cell_linearizable_read_lease_hits', 'cell_linearizable_read_lease_probes',
                        'engine_group_commit_lingers', 'engine_group_commit_linger_joins',
                        'sql_query_warm_hits'):
            self.assertIn(counter, current)
            with self.assertRaisesRegex(ValueError, 'vocabulary differs'):
                snapshot(observation(counters=tuple(x for x in COUNTERS if x != counter)))
        with self.assertRaisesRegex(ValueError, 'vocabulary changed'):
            delta(prior, observation(stamp=2))

    def test_log_cleanup_observations_require_complete_matching_windows(self):
        prior = observation(operations=CAPTURED_OPERATIONS, counters=LEASE_COUNTERS)
        self.assertNotIn('archive_job', snapshot(prior)['operations'])
        self.assertNotIn('checkpoint_cuts_held', snapshot(prior)['counters'])
        current = snapshot(observation())
        for op in ('archive_job', 'archive_job_predecessor', 'archive_job_capture', 'archive_job_upload',
                   'archive_job_verify', 'archive_job_publish', 'archive_job_adopt'):
            self.assertIn(op, current['operations'])
            with self.assertRaisesRegex(ValueError, 'vocabulary differs'):
                snapshot(observation(operations=tuple(x for x in OPERATIONS if x != op)))
        for counter in ('checkpoint_cuts_held', 'checkpoint_cuts_refused_sources', 'checkpoint_cuts_refused_bytes',
                        'checkpoint_cuts_evicted', 'checkpoint_cuts_resumed', 'checkpoint_resumes_refused',
                        'checkpoint_undurable_skips', 'checkpoint_busy_retries', 'checkpoint_not_ready_retries',
                        'checkpoint_overloaded_retries'):
            self.assertIn(counter, current['counters'])
            with self.assertRaisesRegex(ValueError, 'vocabulary differs'):
                snapshot(observation(counters=tuple(x for x in COUNTERS if x != counter)))
        with self.assertRaisesRegex(ValueError, 'vocabulary changed'):
            delta(prior, observation(stamp=2))

    def test_memory_apply_observations_require_complete_matching_windows(self):
        prior = observation(operations=ARCHIVE_JOB_OPERATIONS, counters=HELD_CUT_COUNTERS)
        self.assertNotIn('cell_root_write', snapshot(prior)['operations'])
        self.assertIn('cell_ingress_sequence_hints', snapshot(prior)['counters'])
        current = snapshot(observation())
        self.assertNotIn('cell_ingress_sequence_hints', current['counters'])
        self.assertIn('cell_root_write', current['operations'])
        with self.assertRaisesRegex(ValueError, 'vocabulary differs'):
            snapshot(observation(operations=tuple(x for x in OPERATIONS if x != 'cell_root_write')))
        for counter in ('sql_query_writer_hits', 'cell_update_proofs', 'cell_update_previews', 'cell_memory_applies'):
            self.assertIn(counter, current['counters'])
            with self.assertRaisesRegex(ValueError, 'vocabulary differs'):
                snapshot(observation(counters=tuple(x for x in COUNTERS if x != counter)))
        with self.assertRaisesRegex(ValueError, 'vocabulary changed'):
            delta(prior, observation(stamp=2))

    def test_prior_workspace_window_cannot_mix_cleanup_timings(self):
        old = observation(operations=WORKSPACE_OPERATIONS, counters=OPENING_COUNTERS)
        self.assertNotIn('sql_cleanup_queue', snapshot(old)['operations'])
        with self.assertRaisesRegex(ValueError, 'vocabulary changed'):
            delta(old, observation(stamp=2))

    def test_object_metrics_require_complete_matching_windows(self):
        old = observation(operations=ROOT_SETTLE_OPERATIONS, counters=ROOT_SETTLE_COUNTERS)
        self.assertNotIn('object_list', snapshot(old)['operations'])
        with self.assertRaisesRegex(ValueError, 'vocabulary changed'):
            delta(old, observation(stamp=2))
        after = observation(stamp=2)
        next(o for o in after['operations'] if o['name'] == 'object_list')['started'] = '4'
        next(c for c in after['counters'] if c['name'] == 'object_list_entries')['value'] = '37'
        changes = delta(observation(), after)
        self.assertEqual(changes['operations']['object_list']['started'], 4)
        self.assertEqual(changes['counters']['object_list_entries'], 37)
        partial = observation(operations=OPERATIONS[:-1])
        with self.assertRaisesRegex(ValueError, 'vocabulary differs'):
            snapshot(partial)

    def test_retained_routing_windows_keep_their_complete_source_vocabulary(self):
        for counter_count in (COUNTERS.index('cell_command_rpc_attempts'),
                              COUNTERS.index('cell_group_ticks_executed')):
            raw = observation(operations=FIRST_GROUP_OPERATIONS[:-3])
            raw['counters'] = raw['counters'][:counter_count]
            later = copy.deepcopy(raw)
            later['sampled_at_us'] = '2'
            later['counters'][-1]['value'] = '3'
            result = delta(raw, later)
            self.assertEqual(result['counters'][raw['counters'][-1]['name']], 3)
            self.assertNotIn('first_group_quorum', result['operations'])
            self.assertNotIn('cell_group_ticks_executed', result['counters'])
            with self.assertRaises(ValueError):
                delta(raw, observation(stamp=2))
            raw['counters'].pop()
            with self.assertRaises(ValueError):
                snapshot(raw)

    def extended(self, purge):
        from raft_metrics import ARCHIVE_COUNTERS, ARCHIVE_OPERATIONS, LEGACY_BOUNDS
        raw = observation(); template = copy.deepcopy(raw['operations'][0])
        template['buckets'] = [{'upper_us': None if upper is None else str(upper), 'count': '0'}
                               for upper in LEGACY_BOUNDS]
        raw['operations'] = [{**copy.deepcopy(template), 'name': name}
                             for name in ARCHIVE_OPERATIONS + (('engine_purge',) if purge else ())]
        raw['counters'] = [{'name': name, 'value': '0'} for name in ARCHIVE_COUNTERS]
        return raw

    def test_complete_baseline_and_candidate_schemas_preserve_extra_metrics(self):
        for purge in (False, True):
            raw = self.extended(purge); later = copy.deepcopy(raw); later['sampled_at_us'] = '2'
            parsed = snapshot(raw)
            self.assertEqual('engine_purge' in parsed['operations'], purge)
            self.assertIn('archive_coverage_advanced', parsed['counters'])
            result = delta(raw, later)
            self.assertEqual(set(result['operations']), set(parsed['operations']))
            self.assertEqual(set(result['counters']), set(parsed['counters']))

    def test_within_run_schema_changes_and_unknown_metrics_refuse(self):
        before, after = self.extended(False), self.extended(True); after['sampled_at_us'] = '2'
        with self.assertRaises(ValueError): delta(before, after)
        after['operations'][-1]['name'] = 'unknown_purge'
        with self.assertRaises(ValueError): snapshot(after)

    def test_routing_counters_preserve_historical_windows_and_refuse_mixed_windows(self):
        from raft_metrics import RECOVERY_COUNTERS
        before = observation(operations=FIRST_GROUP_OPERATIONS)
        before['counters'] = [row for row in before['counters'] if row['name'] in RECOVERY_COUNTERS]
        after = copy.deepcopy(before)
        after['sampled_at_us'] = '2'
        self.assertEqual(set(delta(before, after)['counters']), set(RECOVERY_COUNTERS))
        self.assertIn('cell_linearizable_read_barriers', snapshot(observation())['counters'])
        with self.assertRaises(ValueError):
            delta(before, observation(stamp=2))

    def test_command_phases_preserve_frozen_evidence_and_refuse_mixed_windows(self):
        for operations, counters in ((COMMAND_OPERATIONS, SETTLEMENT_COUNTERS),
                                     (SETTLEMENT_OPERATIONS, SETTLEMENT_COUNTERS),
                                     (CHECKPOINT_OPERATIONS, CHECKPOINT_COUNTERS),
                                     (OPERATIONS, COUNTERS)):
            with self.subTest(operations=len(operations)):
                before = observation(operations=operations, counters=counters)
                after = observation(stamp=2, operations=operations, counters=counters)
                measured = delta(before, after)
                self.assertEqual(tuple(measured['operations']), operations)
                self.assertEqual(tuple(measured['counters']), counters)
        with self.assertRaises(ValueError):
            delta(observation(operations=CHECKPOINT_OPERATIONS, counters=CHECKPOINT_COUNTERS), observation(stamp=2))


if __name__ == '__main__':
    unittest.main()
