# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Distributed offered traffic, scheduler admission and offline verification."""
from collections import Counter
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from raft_distributed import catalog
from raft_groups import BalancedSchedule, profile_layout
from raft_run import decode_json, traffic_objectives, validate_profile
from raft_topology import verify_populations, verify_traffic
from raft_workload import DistributedLedger, run_load


class Distributed(unittest.TestCase):
    def test_balanced_cycles_cover_both_operations_and_every_group(self):
        for nodes in (3, 4, 5):
            profiles = catalog(nodes, 'balanced', 120, 30)['profiles']
            quorum, s3 = profiles.values()
            self.assertEqual({**quorum, 'durability': 's3'}, s3)
            self.assertEqual(quorum['slo']['min_completed_per_second'], 1000)
            self.assertGreater(quorum['arrival']['rate_per_second'], 1000)
            layout = profile_layout(quorum)
            schedule = BalancedSchedule(quorum)
            traffic = Counter()
            for cycle in range(2):
                offered = [schedule.arrival(cycle * 1000 + index) for index in range(1000)]
                self.assertEqual({cell for cell, _ in offered}, set(range(1000)))
                self.assertEqual(Counter(op for _, op in offered), {'command': 500, 'query': 500})
                for offset in range(0, 1000, 50):
                    self.assertEqual([layout.assignment[c] for c, _ in offered[offset:offset+50]], list(range(50)))
                for index, (cell, op) in enumerate(offered):
                    other_cell, other_op = schedule.arrival((cycle+1)*1000 + index)
                    self.assertEqual(other_cell, cell)
                    self.assertNotEqual(other_op, op)
                    traffic[layout.members(cell, nodes)[int(op == 'query')], op] += 1
            self.assertEqual(len(traffic), nodes * 2)
            self.assertLessEqual(max(traffic.values()) - min(traffic.values()), 20)

    def test_rejections_preserve_and_verify_the_offered_sequence(self):
        profile = catalog(5, 'balanced', 1, 0)['profiles']['local-5-1k']
        state = {cell: {'blocked': True} for cell in range(1000)}
        send = Mock()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'events'
            ledger = DistributedLedger(path)
            try:
                with patch('raft_workload.os.fsync') as sync:
                    result = run_load(profile, 'measurement', 1, state, ledger, send, 'test',
                                      clock=lambda: 0, sleep=lambda _: None)
                    self.assertEqual(sync.call_count, 8)
                    self.assertEqual(ledger.synced, 1020)
            finally:
                ledger.close()
            self.assertEqual(result['generator_rejected'], 1020)
            send.assert_not_called()
            events = list(map(decode_json, path.read_text().splitlines()))
        distribution = verify_traffic(reversed(events), profile)
        self.assertEqual(distribution['completed_cells'], 0)
        self.assertEqual([node['offered'] for node in distribution['planned_ingress']], [204] * 5)
        for key, value in [('id', 'measurement:1'), ('cell', events[1]['cell']),
                           ('operation', 'query'), ('scheduled_seconds', 1)]:
            with self.assertRaisesRegex(ValueError, 'balanced schedule'):
                verify_traffic([{**events[0], key: value}, *events[1:]], profile)
        with self.assertRaisesRegex(ValueError, 'incomplete'):
            verify_traffic(events[1:], profile)

    def test_drain_time_and_untouched_cells_cannot_supply_the_target(self):
        profile = catalog(5, 'balanced', 1, 0)['profiles']['local-5-1k']
        layout = profile_layout(profile)
        schedule = BalancedSchedule(profile)
        events = []
        for index in range(1020):
            cell, operation = schedule.arrival(index)
            assignment = layout.members(cell, 5)
            group = layout.group(cell)
            reply = {'cell': f'Workload:{cell}', 'incarnation': bytes([4] * 16).hex(),
                     'group': group['group'], 'group_incarnation': group['incarnation'],
                     'sequence': 1, 'index': 1, 'term': 1, 'version_token': 'token',
                     'served_by': assignment[int(operation == 'query')], 'durability': 'quorum'}
            item = dict(phase='measurement', id=f'measurement:{index}', scheduled_seconds=index/1020,
                        cell=cell, operation=operation)
            events.append(dict(item, event='invoke', input={'consistency': 'at-least'}))
            events.append(dict(item, event='complete', status=200, complete_seconds=(index+1)/1020, response=reply))
        summary = dict(latency_ms={'p99': 10}, error_fraction=0, completed_per_second=1020)
        distribution = verify_traffic(events, profile)
        self.assertTrue(traffic_objectives(summary, profile, distribution))
        self.assertEqual(distribution['in_window_per_second'], 1020)
        for op in ('query', 'command'):
            stats = distribution['by_operation'][op]
            self.assertEqual(stats['offered'], stats['in_window'])
            self.assertAlmostEqual(stats['latency_ms']['p99'], 1000/1020)
        events[101]['complete_seconds'] = 1.01
        distribution = verify_traffic(events, profile)
        self.assertEqual(distribution['in_window_per_second'], 1019)
        self.assertEqual(distribution['completed_cells'], 999)
        self.assertFalse(traffic_objectives(summary, profile, distribution))
        events[101]['complete_seconds'] = .05
        for event in events[1:42:2]:
            event['complete_seconds'] = 1.01
        distribution = verify_traffic(events, profile)
        self.assertEqual(distribution['in_window_per_second'], 999)
        self.assertFalse(traffic_objectives(summary, profile, distribution))

    def test_barrier_failure_and_invocations_cannot_bypass_sync(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = DistributedLedger(Path(directory) / 'events')
            try:
                for kind in ('invoke', 'complete', 'seed_invoke'):
                    with self.assertRaisesRegex(ValueError, 'only generator rejections'):
                        ledger.buffer_rejection({'event': kind})
                ledger.buffer_rejection({'event': 'reject'})
                self.assertEqual(ledger.synced, 0)
                with patch('raft_workload.os.fsync', side_effect=OSError('disk error')):
                    with self.assertRaisesRegex(OSError, 'disk error'):
                        ledger.sync()
                with self.assertRaisesRegex(OSError, 'unavailable'):
                    ledger.append({'event': 'invoke'})
            finally:
                ledger.close()

    def test_gather_wait_covers_traffic_and_keeps_the_sync_barrier(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = DistributedLedger(Path(directory) / 'events')
            try:
                with patch.object(ledger.ready, 'wait_for') as wait, patch('raft_workload.os.fsync') as sync:
                    ledger.append({'event': 'seed_invoke'})
                    wait.assert_not_called()
                    ledger.append({'event': 'invoke'})
                    self.assertEqual(wait.call_args.kwargs['timeout'], .008)
                    self.assertEqual(sync.call_count, 2)
                    self.assertEqual(ledger.synced, 2)
            finally:
                ledger.close()

    def test_small_delta_is_opt_in_and_checked_on_every_node(self):
        control = catalog(3, 'balanced', 15, 0)['profiles']
        candidate = catalog(3, 'balanced', 15, 0, small_delta=True)['profiles']
        for name, profile in candidate.items():
            self.assertEqual(profile, {**control[name], 'max_payload_bytes': 1024**2})
            planned = profile_layout(profile).placement(3)
            rows = [{'node': node, 'sample': {'resources': {
                'physical_counts': dict(durable_groups=50, attached_groups=50, unattached_groups=0,
                                        dormant_groups=0, pending_groups=0),
                'execution_max_payload_bytes': 1024**2}}} for node in (1, 2, 3)]
            verify_populations(rows, planned, profile)
            rows[1]['sample']['resources']['execution_max_payload_bytes'] = 16 * 1024**2
            with self.assertRaisesRegex(ValueError, 'payload limit'):
                verify_populations(rows, planned, profile)
            with self.assertRaisesRegex(ValueError, 'delta limit'):
                validate_profile({**profile, 'max_payload_bytes': 32 * 1024**2})
        with self.assertRaisesRegex(ValueError, 'delta limit'):
            catalog(3, 'uniform', 15, 0, small_delta=True)

    def test_uniform_preserves_the_original_random_schedule(self):
        profile = catalog(5, 'uniform', 15, 0)['profiles']['local-5-1k']
        self.assertNotIn('cell_schedule', profile)
        self.assertEqual(profile['skew'], dict(hot_fraction=0, hot_probability=0))
        self.assertEqual(profile['cells']['active'], 1000)

    def test_long_ledgers_require_explicit_balanced_sustained_profile(self):
        for nodes in (3, 5):
            profiles = catalog(nodes, 'balanced', 1800, 30, sustained=True)['profiles']
            for profile in profiles.values():
                self.assertTrue(validate_profile(profile)['sustained'])
                with self.assertRaisesRegex(ValueError, 'sustained'):
                    validate_profile({**profile, 'arrival': {**profile['arrival'], 'rate_per_second': 1021}})
        for mode, seconds, warmup in [('uniform', 1800, 0), ('balanced', 1801, 0), ('balanced', 1800, 31)]:
            with self.assertRaisesRegex(ValueError, 'sustained'):
                catalog(5, mode, seconds, warmup, sustained=True)

    def test_sustained_gate_refuses_a_short_minute_or_an_ambiguous_result(self):
        profile = catalog(3, 'balanced', 1800, 0, sustained=True)['profiles']['local-3-1k']
        summary = dict(latency_ms={'p99': 5}, error_fraction=0, counts={}, completed_per_second=1010)
        minutes = [60600] * 30
        classes = {op: dict(offered=918000, in_window=909000, completed_cells=1000,
                            per_minute_by_planned_node=[[10100]*3 for _ in range(30)],
                            latency_ms={'p50': 5, 'p99': 20}) for op in ('query', 'command')}
        distribution = dict(completed_cells=1000, in_window_per_second=1010, completions_per_minute=minutes, by_operation=classes)
        self.assertTrue(traffic_objectives(summary, profile, distribution))
        minutes[2] = 59999
        self.assertFalse(traffic_objectives(summary, profile, distribution))
        minutes[2] = 60600
        for op in classes:
            stats = classes[op]
            stats['per_minute_by_planned_node'][0][0] -= 301
            stats['per_minute_by_planned_node'][1][0] += 301
            self.assertFalse(traffic_objectives(summary, profile, distribution))
            stats['per_minute_by_planned_node'][0][0] += 301
            stats['per_minute_by_planned_node'][1][0] -= 301
            for key, bad in [('completed_cells', 999), ('latency_ms', {'p50': 5, 'p99': 151}), ('offered', 919000)]:
                previous, stats[key] = stats[key], bad
                self.assertFalse(traffic_objectives(summary, profile, distribution))
                stats[key] = previous
        self.assertTrue(traffic_objectives(summary, profile, distribution))
        summary['counts']['ambiguous'] = 1
        self.assertFalse(traffic_objectives(summary, profile, distribution))

    def test_dual_cpu_sweep_uses_distinct_cores_and_exact_memory(self):
        from raft_topology import vm_requirements, node_flags, cgroup_matches
        for rate in (100, 250, 500, 750, 1020):
            profile = catalog(3, 'balanced', 120, 30, dual_cpu=True, rate=rate, sql_workers=2)['profiles']['local-3-1k']
            limits = profile['resources']
            self.assertEqual(profile['arrival']['rate_per_second'], rate)
            self.assertEqual(profile['slo']['min_completed_per_second'], 1000)
            self.assertEqual(vm_requirements(3, limits), dict(cpus=9, memory_bytes=17 * 1024**3))
            self.assertEqual([node_flags(i, limits)[3] for i in range(3)], ['0,1', '2,3', '4,5'])
            row = dict(cpu_max='200000 100000', memory_max=4 * 1024**3, swap_max=0)
            self.assertTrue(cgroup_matches(row, limits))
            self.assertFalse(cgroup_matches({**row, 'cpu_max': '100000 100000'}, limits))
            with self.assertRaises(ValueError):
                validate_profile({**profile, 'resources': {**limits, 'node_memory_bytes': 3 * 1024**3}})
        with self.assertRaises(ValueError):
            catalog(3, 'balanced', 1800, 30, dual_cpu=True, rate=750, sustained=True)

    def test_sql_workers_must_match_each_node_observation(self):
        profile = catalog(3, 'balanced', 15, 0, dual_cpu=True, sql_workers=2)['profiles']['local-3-1k']
        planned = profile_layout(profile).placement(3)
        rows = [{'node': node, 'sample': {'resources': {
            'physical_counts': dict(durable_groups=50, attached_groups=50, unattached_groups=0,
                                    dormant_groups=0, pending_groups=0),
            'execution_max_payload_bytes': 16*1024**2, 'sql_workers': 2}}} for node in (1, 2, 3)]
        verify_populations(rows, planned, profile)
        rows[1]['sample']['resources']['sql_workers'] = 4
        with self.assertRaisesRegex(ValueError, 'worker count'):
            verify_populations(rows, planned, profile)
        del rows[1]['sample']['resources']['sql_workers']
        with self.assertRaisesRegex(ValueError, 'worker count'):
            verify_populations(rows, planned, profile)

    def test_invalid_profiles_are_refused(self):
        profile = catalog(5, 'balanced', 15, 0)['profiles']['local-5-1k']
        for field, value in [('cell_schedule', 'invalid'), ('read_fraction', 1),
                             ('cells', {**profile['cells'], 'active': 30}),
                             ('cells', {**profile['cells'], 'per_group': 19}),
                             ('skew', {'hot_fraction': .1, 'hot_probability': .8})]:
            with self.assertRaisesRegex(ValueError, 'balanced traffic'):
                validate_profile({**profile, field: value})
        with self.assertRaisesRegex(ValueError, 'one million'):
            catalog(5, 'balanced', 1800, 0)
