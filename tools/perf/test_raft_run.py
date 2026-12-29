# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Refusal, arrival accounting and independent workload oracle regressions."""
import argparse
import contextlib
import concurrent.futures
import copy
import hashlib
import io
import json
from pathlib import Path
import tempfile
import threading
import time
import unittest
from unittest.mock import Mock, patch

from raft_run import (LoadHTTP, request, audit_replicas, check_replica, drain_archive, verify_workspace_settings, capacity, check_capacity, main, matched_comparison, parse_manifest, quorum_options, read_json, reference_read_headers, voter_read_headers,
                      summarize_ledger, validate_profile, verify_image)
from raft_groups import Layout, group_members, profile_layout
from raft_topology import verify_traffic
from raft_workload import BatchedLedger, Ledger, WorkloadViolation, input_digest, model, run_load


class VoterRouting(unittest.TestCase):
    def test_load_pins_assigned_member_without_changing_linearizable_or_audit_budgets(self):
        for consistency in ('at-least', 'stale'):
            headers = voter_read_headers(consistency, 'v3', 2)
            self.assertEqual(headers, {**reference_read_headers(consistency, 'v3'),
                                       'x-query-members': '2', 'x-query-attempt-ms': '5000'})
        self.assertEqual(voter_read_headers('linearizable', None, 3), {'x-read-consistency': 'linearizable'})
        self.assertEqual(voter_read_headers('at-least', 'v4', 1, audit=True),
                         {'x-read-consistency': 'at-least', 'x-min-version': 'v4', 'x-query-members': '1'})

    def test_cold_workspace_budget_cannot_silently_enable_a_writer_pool(self):
        report = dict(workspace_slots=1, reuse_cell_writers=False, warm_writers=0)
        resource = dict(report)
        rows = [{'sample': {'resources': resource}}]
        verify_workspace_settings(rows, report)
        for value in (None, False, 512):
            resource['warm_writers'] = value
            with self.assertRaisesRegex(ValueError, 'warm writer'):
                verify_workspace_settings(rows, report)


class LoadConnections(unittest.TestCase):
    @patch('raft_run.http.client.HTTPConnection')
    def test_exclusive_reuse_and_lost_reply_never_resends(self, dial):
        base = 'http://127.0.0.1:1234'
        client = LoadHTTP([base], 1)
        connection = dial.return_value
        response = connection.getresponse.return_value.__enter__.return_value
        response.status, response.will_close = 200, False
        response.read.return_value = b'{"ok":true}'
        self.assertEqual(request(base, '/cells/1', 'token', load_http=client), (200, {'ok': True}))
        connection.getresponse.side_effect = TimeoutError()
        with self.assertRaises(TimeoutError):
            request(base, '/cells/2', 'token', method='POST', body={'v': 1}, load_http=client)
        self.assertEqual(dial.call_count, 1)
        self.assertEqual(connection.request.call_count, 2)
        connection.close.assert_called_once()
        self.assertEqual(client.close(), {'opened': 1, 'reused': 1})

    @patch('raft_run.http.client.HTTPConnection')
    def test_overload_and_joined_connection_close(self, dial):
        base = 'http://127.0.0.1:1234'
        client = LoadHTTP([base], 1)
        connection = dial.return_value
        response = connection.getresponse.return_value.__enter__.return_value
        response.status, response.will_close = 503, False
        response.read.return_value = b'{"ambiguous":false}'
        self.assertEqual(request(base, '/cells/1', 'token', method='POST', body={}, load_http=client),
                         (503, {'ambiguous': False}))
        connection.close.assert_not_called()
        client.close()
        connection.close.assert_called_once()


class Profiles(unittest.TestCase):
    def test_pinned_read_failure_keeps_only_timing_evidence_and_stops(self):
        state = {4: {'state': 'private', 'version_token': 'secret', 'index': 7}}
        send = Mock(side_effect=[(200, dict(state[4], served_by=3)), (503, {'error': 'Deadline secret'})])
        report = {}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with self.assertRaisesRegex(ValueError, 'voter=1 HTTP 503'):
                audit_replicas(root, state, lambda cell: [3, 1, 2], send, report)
            raw = (root / 'replica-timings.jsonl').read_text()
            self.assertNotIn('private', raw)
            self.assertNotIn('secret', raw)
            rows = [json.loads(line) for line in raw.splitlines()]
        self.assertEqual([(r['node'], r['verified']) for r in rows], [(3, True), (1, False)])
        self.assertEqual([c.kwargs['member'] for c in send.call_args_list], [2, 0])
        self.assertEqual(report['replica_failure']['verified'], 1)
        self.assertGreaterEqual(rows[1]['seconds'], 0)

    def profile(self):
        return read_json(Path(__file__).with_name('raft_profiles.json'))['profiles']['local-q0']

    def test_replica_gate_identifies_the_failed_check_without_exposing_payloads(self):
        expected = {'index': 20, 'state': 8}
        valid = dict(expected, served_by=3)
        check_replica(3, 3, expected, 200, valid)
        for code, reply, reason in [(503, {'error': 'private'}, 'HTTP 503'),
                                    (503, {'error': 'Deadline private'}, 'HTTP 503 .*Deadline'),
                                    (200, dict(valid, served_by=2), 'wrong serving voter'),
                                    (200, dict(valid, state='private'), 'state mismatch'),
                                    (200, dict(valid, index=19), 'behind required index 20')]:
            with self.assertRaisesRegex(ValueError, 'cell=3 voter=3 ' + reason) as error:
                check_replica(3, 3, expected, code, reply)
            self.assertNotIn('private', str(error.exception))

    def test_archive_poll_uses_highest_index_and_audits_every_cell(self):
        layout = Layout(6, 3, 'Workload')
        state = {i: {'index': 12 - i} for i in range(6)}
        probes, log = [], io.StringIO()

        def probe(cell):
            probes.append(cell)
            group = layout.group(cell)
            return 200, {'cell': cell, 'group': group['group'], 'group_incarnation': group['incarnation'],
                         'archived': 0 if len(probes) == 1 else 12}

        with patch('raft_run.time.sleep'):
            rows, _ = drain_archive(self.profile(), 'final', layout, state, probe, log)
        expected = [layout.assignment.index(i) for i in range(2)]
        self.assertEqual(probes, expected * 2 + list(range(6)))
        self.assertEqual([item['cell'] for _, item in rows], list(range(6)))
        self.assertFalse(json.loads(log.getvalue().splitlines()[0])['groups'][0]['covered'])
        with patch('raft_run.time.monotonic', side_effect=[0, 1, 9999]):
            with self.assertRaisesRegex(ValueError, 'archive drain'):
                drain_archive(self.profile(), 'final', layout, state, probe, log)

    def test_live_sql_workspace_policy_must_match_the_declared_budget(self):
        config = {'workspace_slots': 8, 'reuse_cell_writers': True}
        rows = [{'sample': {'resources': dict(config)}}]
        verify_workspace_settings(rows, config)
        for key, value in [('workspace_slots', 1), ('reuse_cell_writers', False), ('reuse_cell_writers', 1)]:
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, 'workspace'):
                verify_workspace_settings(rows, {**config, key: value})

    def test_workspace_limit_uses_live_serving_inventory(self):
        config = {'workspace_slots': 1, 'reuse_cell_writers': False, 'workspace_limit': 4}
        resources = dict(config)
        rows = [{'sample': {'resources': resources}}]
        for actual in (None, True, 256, 4.0, '4'):
            resources['serving_images'] = {'extents': {'max_workspaces': actual}}
            with self.subTest(actual=actual), self.assertRaisesRegex(ValueError, 'workspace concurrency'):
                verify_workspace_settings(rows, config)
        resources['serving_images']['extents']['max_workspaces'] = 4
        verify_workspace_settings(rows, config)

    def test_only_at_least_reads_send_a_minimum_version(self):
        for consistency in ('linearizable', 'stale', 'owner'):
            self.assertEqual(reference_read_headers(consistency, 'prior-version'),
                             {'x-read-consistency': consistency})
        self.assertEqual(reference_read_headers('at-least', 'prior-version'),
                         {'x-read-consistency': 'at-least', 'x-min-version': 'prior-version'})
        with self.assertRaisesRegex(ValueError, 'requires a minimum version'):
            reference_read_headers('at-least')

    def test_linearizable_traffic_can_be_served_by_an_assigned_leader(self):
        profile = self.profile()
        profile['topology']['nodes'] = 4
        layout = profile_layout(profile)
        voters, group = layout.members(0, 4), layout.group(0)
        response = {'cell': 'Workload:0', 'incarnation': bytes([4 + layout.generation] * 16).hex(),
                    'group': group['group'], 'group_incarnation': group['incarnation'],
                    'sequence': 1, 'index': 1, 'term': 1, 'version_token': 'token', 'served_by': voters[0]}
        events = [{'event': 'complete', 'status': 200, 'cell': 0, 'operation': 'query', 'response': response}]
        with self.assertRaisesRegex(ValueError, 'assigned follower'):
            verify_traffic(events, profile)
        profile['read_consistency'] = 'linearizable'
        verify_traffic(events, profile)
        response['served_by'] = next(node for node in range(1, 5) if node not in voters)
        with self.assertRaisesRegex(ValueError, 'assigned voter'):
            verify_traffic(events, profile)

    def test_checkpoint_capacity_counts_each_cell_in_its_assigned_group(self):
        profile = self.profile()
        profile['cells'] = {'total': 33, 'active': 12, 'per_group': 32}
        profile['database_bytes'] = [8 * 1024**2]
        plan = capacity(validate_profile(profile))['checkpoint']
        self.assertEqual(plan['peak_minimum_bytes'], 256 * 1024**2 + 33)
        self.assertEqual(plan['peak_minimum_fragments'], 4096 + 33)
        self.assertEqual(plan['groups_known_too_large'], 1)
        with self.assertRaisesRegex(ValueError, 'checkpoint bounds'):
            check_capacity(profile)
        profile['database_bytes'] = [1, 65537]
        layout = profile_layout(profile)
        large = sum(i % 2 for i, group in enumerate(layout.assignment) if group == 0)
        plan = capacity(validate_profile(profile))['checkpoint']
        self.assertEqual(plan['peak_minimum_fragments'], 33 + 32 + large)
        self.assertEqual(plan['groups_known_too_large'], 0)
        # Sizing without allocation. 100 MB exceeds the seed API's separate 8 MiB limit.
        profile['cells'].update(total=200, per_group=200)
        profile['database_bytes'] = [100_000_000]
        self.assertEqual(capacity(profile)['checkpoint']['peak_minimum_fragments'], 305401)
        with self.assertRaises(ValueError):
            validate_profile(profile)

    def test_q1_preserves_the_real_capacity_gap(self):
        catalog = read_json(Path(__file__).with_name('raft_profiles.json'))
        profile = validate_profile(catalog['profiles']['q1-capacity-plan'])
        original = copy.deepcopy(profile)
        original['cells']['per_group'] = 1
        result = capacity(original)
        self.assertEqual(result['average_replicas_per_node'], 5000)
        self.assertEqual(result['minimum_peak_with_20_percent_repair_reserve'], 6000)
        self.assertFalse(result['host_bound_admits_balanced_placement'])
        self.assertFalse(result['density_qualified'])
        shared = capacity(profile)
        self.assertEqual(shared['physical_groups'], 313)
        self.assertEqual(shared['total_voter_replicas'], 939)
        self.assertEqual(shared['planned_peak_replicas_per_node'], 157)
        self.assertEqual(shared['minimum_peak_with_20_percent_repair_reserve'], 189)
        self.assertTrue(shared['host_bound_admits_balanced_placement'])
        self.assertFalse(shared['density_qualified'])

    def test_density_ladder_changes_only_live_cell_population(self):
        catalog = read_json(Path(__file__).with_name('raft_profiles.json'))['profiles']
        from raft_topology import local_placement
        for cells in (500, 1500):
            profile = validate_profile(catalog['local-density-' + str(cells)])
            expected = copy.deepcopy(catalog['local-five'])
            expected['cells']['total'] = cells
            expected['qualification'] = profile['qualification']
            self.assertEqual(profile, expected)
            placement = local_placement(profile)
            self.assertEqual(sum(r['replica_cells'] for r in placement), cells * 3)
            self.assertEqual(sum(r['replica_groups'] for r in placement), ((cells + 31) // 32) * 3)
            self.assertLessEqual(max(r['replica_groups'] for r in placement) - min(r['replica_groups'] for r in placement), 2)
            self.assertFalse(capacity(profile)['density_qualified'])

    def test_missing_and_unknown_workload_fields_are_refused(self):
        for key in self.profile():
            profile = self.profile()
            del profile[key]
            with self.subTest(key=key), self.assertRaises(ValueError):
                validate_profile(profile)
        profile = self.profile()
        profile['bucket'] = 'production'
        with self.assertRaises(ValueError):
            validate_profile(profile)

    def test_nonnumeric_invalid_bounds_and_unknown_nested_fields_are_refused(self):
        for path, value in [(('arrival', 'rate_per_second'), float('nan')),
                            (('arrival', 'max_inflight'), 0),
                            (('cells', 'active'), 13),
                            (('resources', 'node_memory_bytes'), 0),
                            (('topology', 'nodes'), True),
                            (('timing', 'request_timeout_ms'), 5001),
                            (('slo', 'max_error_fraction'), 2)]:
            profile = self.profile()
            profile[path[0]][path[1]] = value
            with self.subTest(path=path), self.assertRaises(ValueError):
                validate_profile(profile)
        profile = self.profile()
        profile['arrival']['queue'] = 1000000000
        with self.assertRaises(ValueError):
            validate_profile(profile)

    def test_unavailable_fault_capability_refuses_before_docker_or_output(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'run'
            for scenario in ('leader-loss', 'minority-partition', 'disk-stall', 'snapshot-crash'):
                args = ['raft_run.py', '--profile', str(Path(__file__).with_name('raft_profiles.json')),
                        '--scenario', scenario, '--output', str(output)]
                with self.subTest(scenario=scenario), patch('sys.argv', args), patch('raft_run.subprocess.run') as docker:
                    with self.assertRaisesRegex(ValueError, 'fault capability'):
                        main()
                    docker.assert_not_called()
                    self.assertFalse(output.exists())

    def test_slow_follower_requires_a_checked_fault_profile_before_resources(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'run'
            args = ['raft_run.py', '--profile', str(Path(__file__).with_name('raft_profiles.json')),
                    '--scenario', 'slow-follower', '--output', str(output)]
            with patch('sys.argv', args), patch('raft_run.subprocess.run') as docker:
                with self.assertRaisesRegex(ValueError, 'requires a fault profile'):
                    main()
                docker.assert_not_called()
                self.assertFalse(output.exists())

    def test_local_placement_enforces_actual_peak_and_the_five_node_ceiling(self):
        from raft_topology import local_placement, members, placement, vm_requirements
        self.assertEqual(group_members(4, 5), (5, 1, 2))
        self.assertEqual([row['replica_cells'] for row in placement(3, 5, 1)], [1, 2, 3, 2, 1])
        for nodes in (3, 4, 5):
            profile = self.profile()
            profile['topology']['nodes'] = nodes
            profile['cells'] = {'total': nodes * 7, 'active': 1, 'per_group': 1}
            self.assertTrue(all(row['replica_cells'] == 21 and row['leader_cells'] == 7 for row in local_placement(profile)))
            self.assertEqual(vm_requirements(nodes)['cpus'], nodes + 3)
        for nodes, cells in ((2, 12), (6, 12), (5, 6827), (3, 4097)):
            profile = self.profile()
            profile['topology']['nodes'] = nodes
            profile['cells'] = {'total': cells, 'active': 1, 'per_group': 1}
            with self.subTest(nodes=nodes, cells=cells), self.assertRaises(ValueError):
                local_placement(profile)
        profile = self.profile()
        profile['topology']['nodes'] = 5
        profile['cells'] = {'total': 6826, 'active': 1, 'per_group': 1}
        self.assertEqual(max(row['replica_cells'] for row in local_placement(profile)), 4096)
        profile['cells'] = {'total': 1, 'active': 1, 'per_group': 32}
        self.assertEqual([r['replica_groups'] for r in local_placement(profile)], [1, 1, 1, 0, 0])
        for nodes in (2, 6, True):
            with self.assertRaises(ValueError):
                vm_requirements(nodes)


class SeedDiagnostics(unittest.TestCase):
    def test_exited_or_foreign_voters_refuse_startup_without_waiting_for_elections(self):
        from raft_run import startup_processes
        for state in ({'owner': 'owned', 'running': False, 'exit_code': 1},
                      {'owner': 'foreign', 'running': True, 'exit_code': 0}):
            docker = Mock(return_value=json.dumps(state))
            with self.subTest(state=state), self.assertRaises(ValueError):
                startup_processes(docker, ['node-1', 'node-2'], 'owned')
            self.assertEqual(docker.call_count, 1)

    def test_failed_seed_inspects_all_assigned_peers_and_preserves_partial_errors(self):
        from raft_run import observe_failed_seed
        layout = Layout(1000, 32, 'Workload')
        assigned = layout.members(781, 5)
        bases = ['node1', 'node2', 'node3', 'node4', 'node5']
        nodes = bases + ['store']
        with patch('raft_run.request', side_effect=[TimeoutError('private context'), (200, {'leader': None}), (200, {'leader': 2})]) as request, \
             patch('raft_run.capture_kernel', side_effect=[ValueError('private context')] + [[{'node': node}] for node in nodes[1:]]) as kernel:
            result = observe_failed_seed(781, bases, 'private-token', Mock(), nodes, 'owner', layout)
        self.assertEqual([row['node'] for row in result['replicas']], list(assigned))
        self.assertEqual(result['replicas'][0]['error_type'], 'TimeoutError')
        self.assertEqual(result['kernel'][0]['error_type'], 'ValueError')
        self.assertEqual(len(result['kernel']), 6)
        self.assertNotIn('private', json.dumps(result))
        self.assertEqual(kernel.call_count, 6)
        for call, base in zip(request.call_args_list, [bases[n-1] for n in assigned]):
            self.assertEqual(call.args, (base, '/admin/781', 'private-token'))
            self.assertEqual(call.kwargs, {'timeout': .5})



class Freshness(unittest.TestCase):
    def test_harness_rejects_stale_binary(self):
        digest = 'a' * 64
        docker = Mock(side_effect=['sha256:' + digest, digest + '  crates/old.rs\n'])
        with self.assertRaisesRegex(ValueError, 'stale image'):
            verify_image('sha256:' + digest, docker, {'crates/new.rs': digest})
        self.assertEqual(docker.call_count, 2)
        self.assertTrue(all('volume' not in call.args and 'create' not in call.args for call in docker.call_args_list))

    def test_tag_is_not_an_immutable_executable_identity(self):
        docker = Mock()
        with self.assertRaisesRegex(ValueError, 'immutable'):
            verify_image('cellule:latest', docker, {})
        docker.assert_not_called()

    def test_equal_source_and_recorded_binary_hash_pass(self):
        digest = 'a' * 64
        binary = 'b' * 64
        docker = Mock(side_effect=['sha256:' + digest, digest + '  crates/new.rs\n', binary + '  /usr/local/bin/cellule-perf-raft'])
        self.assertEqual(verify_image('sha256:' + digest, docker, {'crates/new.rs': digest})['binary_sha256'], binary)

    def test_embedded_and_generated_inputs_participate_in_freshness(self):
        from raft_run import source_manifest
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in ('Cargo.toml', 'Cargo.lock', 'crates/app/schema.sql',
                         'vendor/parser/wire.proto', 'examples/app/native.c',
                         'tools/perf/driver.py', 'tools/xtask/template.html',
                         'tools/cellule-rpc-codegen/main.rs', 'tools/cellule-recovery-tests/Cargo.toml',
                         'tools/rpc/host/main.rs'):
                path = root / name
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text('original')
            before = source_manifest(root)
            (root / 'crates/app/schema.sql').write_text('changed schema')
            after_sql = source_manifest(root)
            self.assertNotEqual(before, after_sql)
            (root / 'vendor/parser/wire.proto').write_text('changed protocol')
            self.assertNotEqual(after_sql, source_manifest(root))
            self.assertIn('examples/app/native.c', before)
            self.assertIn('tools/xtask/template.html', before)
            self.assertIn('tools/perf/driver.py', before)
            for tool in ('tools/cellule-rpc-codegen/main.rs', 'tools/cellule-recovery-tests/Cargo.toml',
                         'tools/rpc/host/main.rs'):
                self.assertIn(tool, before)
            cache = root / 'tools/perf/__pycache__/generated.pyc'
            cache.parent.mkdir()
            cache.write_bytes(b'cache')
            self.assertNotIn('tools/perf/__pycache__/generated.pyc', source_manifest(root))

    def test_duplicate_manifest_path_is_refused(self):
        with self.assertRaises(ValueError):
            parse_manifest(('a' * 64 + '  crates/source.rs\n') * 2)

    def test_raft_image_context_contains_every_workspace_member(self):
        import tomllib
        root = Path(__file__).resolve().parents[2]
        workspace = tomllib.loads((root / 'Cargo.toml').read_text())['workspace']
        copies = [line.split()[1] for line in (root / 'tools/perf/raft.Dockerfile').read_text().splitlines()
                  if line.startswith('COPY ') and '--from=' not in line]
        for pattern in workspace['members']:
            for member in root.glob(pattern):
                relative = str(member.relative_to(root))
                self.assertTrue(any(relative == source or relative.startswith(source + '/') for source in copies),
                                f'Docker context omits workspace member {relative}')


class Comparison(unittest.TestCase):
    def report(self):
        return {'durability_contract': {'replicas_before_ack': 2, 's3_before_ack': False},
                'hardware': {'node_cpus': 1, 'nodes': 3}, 'workload_contract': {'reads': .5},
                'build_profile': 'lab', 'reconciled': True, 'completed_per_second': 10}

    def test_matching_contract_is_required_for_speedup(self):
        left = self.report()
        right = copy.deepcopy(left)
        right['completed_per_second'] = 15
        self.assertEqual(matched_comparison(left, right)['throughput_ratio'], 1.5)
        for key in ('durability_contract', 'hardware', 'workload_contract', 'build_profile', 'reconciled'):
            changed = copy.deepcopy(right)
            changed[key] = None
            with self.subTest(key=key), self.assertRaises(ValueError):
                matched_comparison(left, changed)
        with self.assertRaisesRegex(ValueError, 'connection reuse'):
            matched_comparison(left, dict(right, reuse_load_http=True))
        right['durability_contract']['s3_before_ack'] = True
        with self.assertRaisesRegex(ValueError, 'durability_contract'):
            matched_comparison(left, right)


class QuorumOptions(unittest.TestCase):
    def test_defaults_add_no_node_settings(self):
        options, env = quorum_options(object())
        self.assertEqual(options, {'lease_reads': False, 'group_commit_linger_us': 0, 'group_commit_min_writers': 3,
                                   'warm_readers': 0, 'root_seal_interval_ms': 0})
        self.assertEqual(env, [])

    def test_enabled_mechanisms_reach_every_node(self):
        args = argparse.Namespace(lease_reads=True, group_commit_linger_us=500, group_commit_min_writers=4,
                                  warm_readers=64, root_seal_interval_ms=1000)
        options, env = quorum_options(args)
        self.assertEqual(options, {'lease_reads': True, 'group_commit_linger_us': 500, 'group_commit_min_writers': 4,
                                   'warm_readers': 64, 'root_seal_interval_ms': 1000})
        self.assertEqual(env, ['-e', 'RAFT_LEASE_READS=1', '-e', 'RAFT_GROUP_COMMIT_LINGER_US=500',
                               '-e', 'RAFT_GROUP_COMMIT_MIN_WRITERS=4', '-e', 'RAFT_WARM_READERS=64',
                               '-e', 'RAFT_ROOT_SEAL_INTERVAL_MS=1000'])

    def test_out_of_range_options_are_refused(self):
        for changed in ({'group_commit_linger_us': 100001}, {'group_commit_linger_us': -1},
                        {'group_commit_min_writers': 1}, {'lease_reads': 1}, {'warm_readers': 1025},
                        {'warm_readers': -1}, {'root_seal_interval_ms': 60001},
                        {'root_seal_interval_ms': -1}):
            args = argparse.Namespace(**dict({'lease_reads': False, 'group_commit_linger_us': 0,
                                              'group_commit_min_writers': 3, 'warm_readers': 0,
                                              'root_seal_interval_ms': 0}, **changed))
            with self.subTest(changed=changed), self.assertRaisesRegex(ValueError, 'Quorum roadmap'):
                quorum_options(args)


class OfferedLoad(unittest.TestCase):
    def profile(self):
        profile = read_json(Path(__file__).with_name('raft_profiles.json'))['profiles']['local-q0']
        profile['cells'] = {'total': 1, 'active': 1}
        profile['read_fraction'] = 0
        profile['arrival'] = {'rate_per_second': 100, 'max_inflight': 2, 'max_lateness_ms': 1000}
        return profile

    def state(self):
        initial, _ = model(None, {'kind': 'initialize'})
        return {0: {'state': initial, 'next_sequence': 2, 'version_token': 'seed', 'index': 3}}

    def test_pending_records_share_the_next_durable_barrier(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'ledger.jsonl'
            ledger = BatchedLedger(path)
            entered = [threading.Event(), threading.Event()]
            release = [threading.Event(), threading.Event()]
            sync_index = iter((0, 1))

            def sync(_):
                index = next(sync_index)
                entered[index].set()
                self.assertTrue(release[index].wait(3))

            with patch('raft_workload.os.fsync', side_effect=sync) as fsync, \
                 concurrent.futures.ThreadPoolExecutor(4) as executor:
                first = executor.submit(ledger.append, {'id': 0})
                try:
                    self.assertTrue(entered[0].wait(3))
                    writes = [executor.submit(ledger.append, {'id': i}) for i in range(1, 4)]
                    with ledger.ready:
                        self.assertTrue(ledger.ready.wait_for(lambda: ledger.order == 4, timeout=3))
                    release[0].set()
                    self.assertTrue(entered[1].wait(3))
                    self.assertEqual(first.result(timeout=3), 1)
                    self.assertTrue(all(not write.done() for write in writes))
                finally:
                    for barrier in release:
                        barrier.set()
                self.assertEqual(sorted(write.result(timeout=3) for write in writes), [2, 3, 4])
                self.assertEqual(fsync.call_count, 2)
            ledger.close()
            records = list(map(json.loads, path.read_text().splitlines()))
            self.assertEqual([r['order'] for r in records], [1, 2, 3, 4])
            self.assertEqual({r['id'] for r in records}, {0, 1, 2, 3})

    def test_sync_failure_refuses_every_waiter_and_future_append(self):
        with tempfile.TemporaryDirectory() as directory:
            ledger = BatchedLedger(Path(directory) / 'ledger.jsonl')
            entered, release = threading.Event(), threading.Event()

            def fail_sync(_):
                entered.set()
                self.assertTrue(release.wait(3))
                raise OSError('disk error')

            with patch('raft_workload.os.fsync', side_effect=fail_sync) as fsync, \
                 concurrent.futures.ThreadPoolExecutor(2) as executor:
                first = executor.submit(ledger.append, {'id': 1})
                try:
                    self.assertTrue(entered.wait(3))
                    second = executor.submit(ledger.append, {'id': 2})
                    with ledger.ready:
                        self.assertTrue(ledger.ready.wait_for(lambda: ledger.order == 2, timeout=3))
                finally:
                    release.set()
                for write in (first, second):
                    with self.assertRaises(OSError):
                        write.result(timeout=3)
                with self.assertRaisesRegex(OSError, 'unavailable'):
                    ledger.append({'id': 3})
                fsync.assert_called_once()
            ledger.close()

    def test_failed_invocation_sync_never_dispatches_a_mutation(self):
        send = Mock()
        with tempfile.TemporaryDirectory() as directory:
            ledger = BatchedLedger(Path(directory) / 'ledger.jsonl')
            try:
                with patch('raft_workload.os.fsync', side_effect=OSError('disk error')):
                    with self.assertRaisesRegex(OSError, 'disk error'):
                        run_load(self.profile(), 'measurement', .01, self.state(), ledger, send, 'test')
            finally:
                ledger.close()
        send.assert_not_called()

    def test_wrong_history_fails_the_workload_and_is_recorded(self):
        profile = self.profile()
        profile['read_fraction'] = 1
        state = self.state()
        send = Mock(side_effect=WorkloadViolation('wrong cell history'))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'ledger.jsonl'
            ledger = BatchedLedger(path)
            try:
                with self.assertRaisesRegex(ValueError, 'wrong cell history'):
                    run_load(profile, 'measurement', .01, state, ledger, send, 'test')
            finally:
                ledger.close()
            records = list(map(json.loads, path.read_text().splitlines()))
            self.assertEqual(records[-1]['violation'], 'wrong cell history')
            self.assertTrue(state[0]['blocked'])

    def test_goodput_counts_on_time_successes_and_retains_late_and_failed_samples(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'ledger.jsonl'
            ledger = Ledger(path)
            for index, (operation, outcome, latency, status) in enumerate([
                ('command', 'completed', 20, 200), ('command', 'completed', 5500, 200),
                ('command', 'ambiguous', 5000, None), ('query', 'completed', 40, 200),
                ('query', 'rejected', 15, 503), ('query', 'generator_rejected', None, None),
            ]):
                item = {'phase': 'transition', 'id': str(index), 'cell': index, 'operation': operation,
                        'scheduled_seconds': index / 4}
                if outcome == 'generator_rejected':
                    ledger.append({**item, 'event': 'reject'})
                    continue
                ledger.append({**item, 'event': 'invoke', 'input': {}, 'input_sha256': input_digest({})})
                ledger.append({**item, 'event': 'complete', 'outcome': outcome, 'status': status,
                               'latency_ms': latency, 'timed_out': outcome == 'ambiguous'})
            ledger.close()
            result = summarize_ledger(path, 'transition', 2, deadline_ms=5000)
            writes = result['by_operation']['command']
            reads = result['by_operation']['query']
            self.assertEqual((writes['goodput_per_second'], reads['goodput_per_second']), (.5, .5))
            self.assertAlmostEqual(writes['deadline_miss_fraction'], 2 / 3)
            self.assertAlmostEqual(reads['deadline_miss_fraction'], 2 / 3)
            self.assertEqual(writes['counts']['timed_out'], 1)
            self.assertEqual(reads['latency_to_terminal_ms']['p50'], 15)
            self.assertEqual(result['latency_by_operation_ms']['command']['p99'], 5500)
            movement = summarize_ledger(path, 'transition', 2, deadline_ms=5000, scheduled_window=(.75, 1.25))
            self.assertEqual(movement['by_operation']['query']['goodput_per_second'], 2)
            self.assertEqual(movement['counts']['offered'], 2)

    def test_slow_server_does_not_reduce_or_hide_offered_arrivals(self):
        state = self.state()
        observed = []
        def send(cell, kind, body, headers):
            observed.append(headers['command_id'])
            time.sleep(.05)
            next_state, changed = model(state[cell]['state'], body)
            return 200, {'state': next_state, 'changed': changed, 'durability': 'quorum',
                         'version_token': 'new', 'index': state[cell]['index'] + 1}
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'ledger.jsonl'
            ledger = Ledger(path)
            result = run_load(self.profile(), 'measurement', .12, state, ledger, send, 'test')
            ledger.close()
            self.assertEqual(result['offered'], 12)
            self.assertGreater(result['generator_rejected'], 0)
            self.assertEqual(result['completed'], len(observed))
            self.assertEqual([int(identity.split(':')[1]) for identity in observed], list(range(2, 2+len(observed))))
            self.assertEqual(len({identity.split(':')[0] for identity in observed}), 1)
            summary = summarize_ledger(path, 'measurement', .12)
            self.assertEqual(summary['counts']['offered'], 12)
            self.assertEqual(summary['offered_per_second'], 100)
            self.assertGreater(summary['error_fraction'], 0)

    def test_lost_response_quarantines_the_cell_across_phases(self):
        state = self.state()
        send = Mock(side_effect=TimeoutError)
        with tempfile.TemporaryDirectory() as directory:
            ledger = Ledger(Path(directory) / 'ledger.jsonl')
            first = run_load(self.profile(), 'warmup', .03, state, ledger, send, 'test')
            second = run_load(self.profile(), 'measurement', .03, state, ledger, send, 'test')
            ledger.close()
        self.assertEqual(send.call_count, 1)
        self.assertEqual(first['ambiguous'], 1)
        self.assertEqual(second['submitted'], 0)
        self.assertEqual(second['generator_rejected'], 3)
        self.assertEqual(state[0]['next_sequence'], 2)

    def test_admission_cannot_change_future_offered_cells_or_operation_mix(self):
        profile = self.profile()
        profile['cells'] = {'total': 2, 'active': 2}
        profile['read_fraction'] = .5
        profile['skew'] = {'hot_fraction': .5, 'hot_probability': .5}
        plans = []
        for delay in (0, .04):
            state = {cell: copy.deepcopy(self.state()[0]) for cell in range(2)}
            def send(cell, kind, body, headers):
                time.sleep(delay)
                if kind == 'query':
                    return 200, {'state': state[cell]['state']}
                next_state, changed = model(state[cell]['state'], body)
                return 200, {'state': next_state, 'changed': changed, 'durability': 'quorum',
                    'version_token': 'new', 'index': state[cell]['index']+1}
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / 'ledger'
                ledger = Ledger(path)
                run_load(profile, 'measurement', .12, state, ledger, send, 'test')
                ledger.close()
                events = [json.loads(line) for line in path.read_text().splitlines()]
                offered = sorted((event for event in events if event['event'] in ('invoke', 'reject')),
                                 key=lambda event: int(event['id'].split(':')[1]))
                plans.append([(event['cell'], event['operation']) for event in offered])
        self.assertEqual(len(plans[0]), 12)
        self.assertEqual(plans[0], plans[1])

    def test_read_timeout_is_counted_without_inventing_mutation_ambiguity(self):
        profile = self.profile()
        profile['read_fraction'] = 1
        state = self.state()
        send = Mock(side_effect=TimeoutError)
        # This case checks completed read accounting. A real worker can still
        # own the cell's completion fsync at the next 10ms arrival, correctly
        # rejecting it as busy. Control completion and time here; the separate
        # slow-server case checks real concurrent admission and offered load.
        now = [0.0]
        def advance(seconds):
            now[0] += seconds
        def submit(work, *args):
            future = concurrent.futures.Future()
            try:
                future.set_result(work(*args))
            except BaseException as error:
                future.set_exception(error)
            return future
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'ledger'
            ledger = Ledger(path)
            with patch('raft_workload.concurrent.futures.ThreadPoolExecutor') as executor:
                executor.return_value.__enter__.return_value.submit.side_effect = submit
                result = run_load(profile, 'measurement', .03, state, ledger, send, 'test',
                                  clock=lambda: now[0], sleep=advance)
            ledger.close()
            summary = summarize_ledger(path, 'measurement', .03)
        self.assertEqual(send.call_count, 3)
        self.assertEqual(result['offered'], 3)
        self.assertEqual(result['submitted'], 3)
        self.assertEqual(result['generator_rejected'], 0)
        self.assertEqual(result['ambiguous'], 0)
        self.assertEqual(result['blocked_cells'], [])
        self.assertEqual(result['failed'], 3)
        self.assertEqual(summary['counts']['timed_out'], 3)
        self.assertEqual(state, self.state())

    def test_command_is_durably_journaled_before_send(self):
        state = self.state()
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'ledger.jsonl'
            ledger = Ledger(path)
            def send(cell, kind, body, headers):
                record = json.loads(path.read_text().splitlines()[-1])
                self.assertEqual(record['event'], 'invoke')
                self.assertEqual(record['command_id'], headers['command_id'])
                return 503, {'error': 'Overloaded', 'ambiguous': False}
            result = run_load(self.profile(), 'measurement', .01, state, ledger, send, 'test')
            ledger.close()
        self.assertEqual(result['rejected'], 1)
        self.assertEqual(state[0]['next_sequence'], 2)

    def test_conditional_reference_operations_do_not_commute(self):
        state = self.state()[0]['state']
        first = {'kind': 'set', 'expected_revision': 0, 'value': 10, 'payload': 'a'}
        second = {'kind': 'transfer', 'expected_revision': 1, 'value': 3, 'payload': 'b'}
        after, _ = model(*[model(state, first)[0], second])
        self.assertEqual((after['left'], after['right']), (7, 999993))
        self.assertEqual(model(state, second), (state, False))
        self.assertEqual(after['payload_sha256'], hashlib.sha256(b'b').hexdigest())

class HistoryOracle(unittest.TestCase):
    def events(self):
        from raft_workload import input_digest
        initial = {'kind': 'initialize', 'database_bytes': 0}
        state, _ = model(None, initial)
        change = {'kind': 'set', 'expected_revision': 0, 'value': 7, 'payload': 'abc'}
        next_state, _ = model(state, change)
        scope = {'group': Layout(1, 2, 'Workload').group(0)['group'], 'group_incarnation': '04' * 16,
                 'cell': 'Workload:0', 'incarnation': '04' * 16, 'term': 1, 'durability': 'quorum'}
        return [
            {'event': 'seed_invoke', 'cell': 0, 'command_id': 'client:1', 'input': initial, 'input_sha256': input_digest(initial)},
            {'event': 'seed_complete', 'cell': 0, 'status': 200, 'response': {**scope, 'state': state, 'changed': True, 'sequence': 2, 'index': 4, 'version_token': 'v2'}},
            {'event': 'invoke', 'cell': 0, 'phase': 'measurement', 'id': 'm:1', 'operation': 'command', 'command_id': 'client:2', 'input': change, 'input_sha256': input_digest(change)},
            {'event': 'complete', 'cell': 0, 'phase': 'measurement', 'id': 'm:1', 'operation': 'command', 'status': 200, 'outcome': 'completed', 'response': {**scope, 'state': next_state, 'changed': True, 'sequence': 3, 'index': 5, 'version_token': 'v3'}},
            {'event': 'invoke', 'cell': 0, 'phase': 'measurement', 'id': 'm:2', 'operation': 'query', 'min_version': 'v3', 'input': {'consistency': 'at-least'}, 'input_sha256': input_digest({'consistency': 'at-least'})},
            {'event': 'complete', 'cell': 0, 'phase': 'measurement', 'id': 'm:2', 'operation': 'query', 'status': 200, 'outcome': 'completed', 'response': {**scope, 'state': next_state, 'sequence': 3, 'index': 5, 'version_token': 'v3'}}]

    def check(self, events, sustained=False):
        from raft_workload import reconcile
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'ledger'
            path.write_text(''.join(json.dumps({**event, 'order': index}) + '\n' for index, event in enumerate(events, 1)))
            try:
                return reconcile(path, sustained=sustained)
            finally:
                self.assertEqual(list(path.parent.iterdir()), [path])

    def test_disk_history_preserves_scope_and_identity(self):
        self.assertEqual(self.check(self.events()), self.check(self.events(), sustained=True))
        events = self.events()
        events[3]['response']['version_token'] = 'v2'
        with self.assertRaisesRegex(ValueError, 'token reused'):
            self.check(events, sustained=True)
        with self.assertRaisesRegex(ValueError, 'duplicate offered'):
            self.check(self.events() + self.events()[2:4], sustained=True)

    def test_independent_replay_checks_result_scope_sequence_and_prefix(self):
        self.assertEqual(self.check(self.events())['queries'], 1)
        for name, corrupt in {
            'wrong_value': lambda e: e[3]['response']['state'].update(left=8),
            'wrong_scope': lambda e: e[3]['response'].update(incarnation='other'),
            'wrong_cell': lambda e: e[3]['response'].update(cell='Workload:1'),
            'wrong_group_history': lambda e: e[3]['response'].update(group_incarnation='other'),
            'wrong_logical_sequence': lambda e: e[3]['response'].update(sequence=4),
            'wrong_sequence': lambda e: e[2].update(command_id='client:3'),
            'older_version_token': lambda e: e[3]['response'].update(version_token=e[1]['response']['version_token']),
            'old_read': lambda e: e[5]['response'].update(index=2),
            'weaker_durability': lambda e: e[3]['response'].update(durability='local'),
            'wrong_minimum': lambda e: e[4].update(min_version='v1'),
            'ambiguous': lambda e: e[3].update(outcome='ambiguous'),
        }.items():
            events = self.events()
            corrupt(events)
            with self.subTest(name=name), self.assertRaises(ValueError):
                self.check(events)


    def test_interleaved_sibling_cannot_supply_its_version_token(self):
        first = self.events()
        sibling = self.events()
        for row in sibling:
            row['cell'] = 1
            if 'id' in row:
                row['id'] = 'sibling:' + row['id']
            if 'min_version' in row:
                row['min_version'] += '-sibling'
            if 'response' in row:
                row['response']['cell'] = 'Workload:1'
                row['response']['version_token'] += '-sibling'
        events = [row for pair in zip(first, sibling) for row in pair]
        self.assertEqual(self.check(events)['cells'], 2)
        sibling[5]['response']['version_token'] = first[5]['response']['version_token']
        with self.assertRaisesRegex(ValueError, 'reused across logical cell versions'):
            self.check(events)


class IndependentReport(unittest.TestCase):
    def fixture(self, root, node_count=3):
        from raft_topology import local_placement, members, vm_requirements
        from raft_metrics import phases
        from test_raft_metrics import rows
        total = 1 if node_count == 3 else node_count
        occupancy = 2
        layout = Layout(total, occupancy, 'Workload')
        events = []
        for cell in range(total):
            for event in copy.deepcopy(HistoryOracle().events()):
                event['cell'] = cell
                if 'id' in event:
                    event['id'] = str(cell) + ':' + event['id']
                if 'min_version' in event:
                    event['min_version'] = f"{cell}:{event['min_version']}"
                if 'response' in event:
                    event['response'].update(group=layout.group(cell)['group'],
                                             group_incarnation=layout.group(cell)['incarnation'],
                                             cell=f'Workload:{cell}',
                                             version_token=f"{cell}:{event['response']['version_token']}")
                if event['event'] == 'complete':
                    event['latency_ms'] = 10.0
                    event['response']['served_by'] = members(cell, node_count, layout)[1]
                events.append(event)
        path = root / 'operations.jsonl'
        path.write_text(''.join(json.dumps({**event, 'order': index}) + '\n' for index, event in enumerate(events, 1)))
        profile = Profiles().profile()
        profile['topology']['nodes'] = node_count
        profile['cells'] = {'total': total, 'active': total, 'per_group': occupancy}
        profile['arrival']['rate_per_second'] = total
        profile['timing']['measurement_seconds'] = 2
        planned = local_placement(profile)
        report = {'completed': True, 'reconciled': True, 'profile': profile, 'prefix': 'fixture',
            'run_id': 'owned',
            'scenario': 'healthy', 'fault_profile': None, 'fault_profile_sha256': input_digest(None), 'fault_result': None,
            'profile_sha256': input_digest(profile), 'summary': summarize_ledger(path, 'measurement', 2),
            'initial_archive_seconds': profile['slo']['max_archive_lag_seconds'], 'final_archive_seconds': 1,
            'traffic_objectives_met': False, 'measurement': {'offered': 2 * total}, 'final_archive': [[200, {'cell': cell, 'archived': 5}] for cell in range(total)],
            'cgroups': [{'node': f'fixture-node{n}', 'cpu_max': '100000 100000', 'memory_max': 3 * 1024**3, 'swap_max': 0} for n in range(1, node_count + 1)],
            'placement': planned, 'vm': vm_requirements(node_count),
            'limits': [{'NanoCpus': 10**9, 'CpusetCpus': str(n), 'Memory': 3 * 1024**3, 'MemorySwap': 3 * 1024**3, 'Tmpfs': {}} for n in range(node_count)],
            'store_limits': {'NanoCpus': 2 * 10**9, 'CpusetCpus': f'{node_count},{node_count+1}', 'Memory': 4 * 1024**3, 'MemorySwap': 4 * 1024**3, 'Tmpfs': {}},
            'limitations': ['synthetic test evidence']}
        def physical(stamp):
            result = rows(stamp, node_count)
            for sample, node in zip(result, planned):
                sample['sample']['resources']['physical_counts'].update(durable_groups=node['replica_groups'], attached_groups=node['replica_groups'], unattached_groups=0, dormant_groups=0, pending_groups=0)
            return result
        measurements = {'measurement': {'before': physical(3), 'after': physical(4)}}
        if profile['timing']['warmup_seconds']:
            measurements['warmup'] = {'before': physical(1), 'after': physical(2)}
        (root / 'measurements.json').write_text(json.dumps(measurements))
        (root / 'node-samples.jsonl').write_text(json.dumps(physical(4)) + '\n')
        report['performance'] = phases(measurements, bool(profile['timing']['warmup_seconds']), node_count)
        replicas = []
        topology = []
        for cell in range(total):
            assigned = members(cell, node_count, layout)
            response = next(event['response'] for event in reversed(events) if event['cell'] == cell)
            replicas.extend({'cell': cell, 'node': n, 'response': {**response, 'served_by': n}} for n in assigned)
            for node in range(1, node_count + 1):
                group = layout.group(cell)
                view = {'cell': cell, 'node': node, 'registered': node in assigned,
                        'group': group['group'], 'group_incarnation': group['incarnation'],
                        'group_ordinal': group['ordinal'], 'group_cells': group['cells'],
                        'observed_cells': group['cells']}
                if node in assigned:
                    view.update(leader=assigned[0], role='Leader' if node == assigned[0] else 'Voter',
                                voters=sorted(assigned) if node == assigned[0] else None)
                topology.append({'cell': cell, 'node': node, 'status': 200, 'response': view})
        (root / 'topology.json').write_text(json.dumps({'before': topology, 'after': topology}))
        from test_raft_kernel import rows as kernel_rows
        from raft_kernel import analyze as analyze_kernel
        kernel = {'measurement': {'before': kernel_rows(report, 30), 'after': kernel_rows(report, 40)}}
        report['measurement'].update(started_monotonic_seconds=31, elapsed_seconds=2)
        if profile['timing']['warmup_seconds']:
            kernel['warmup'] = {'before': kernel_rows(report, 1), 'after': kernel_rows(report, 20)}
            report['warmup'] = {'started_monotonic_seconds': 2, 'elapsed_seconds': profile['timing']['warmup_seconds']}
        report['kernel'] = analyze_kernel(kernel, report)
        report['memory_objectives_met'] = True
        (root / 'kernel-measurements.json').write_text(json.dumps(kernel))
        return report, replicas

    def test_four_and_five_node_evidence_covers_only_assigned_replicas(self):
        from raft_analyze import analyze
        for nodes in (4, 5):
            for corrupt in ('valid', 'unassigned_replica', 'missing_node', 'extra_registration', 'wrong_voters', 'wrong_population', 'shared_cpu', 'short_vm', 'wrong_cgroup', 'false_durability', 'false_read_mode', 'false_memory', 'changed_kernel'):
                with self.subTest(nodes=nodes, corrupt=corrupt), tempfile.TemporaryDirectory() as directory:
                    root = Path(directory)
                    report, replicas = self.fixture(root, nodes)
                    if corrupt == 'false_memory':
                        report['memory_objectives_met'] = False
                    elif corrupt == 'changed_kernel':
                        raw = json.loads((root / 'kernel-measurements.json').read_text())
                        raw['measurement']['after'][0]['identity']['started'] = 'changed-process'
                        (root / 'kernel-measurements.json').write_text(json.dumps(raw))
                    if corrupt == 'unassigned_replica':
                        layout = Layout(report['profile']['cells']['total'], 2, 'Workload')
                        unassigned = next(n for n in range(1, nodes+1) if n not in layout.members(replicas[0]['cell'], nodes))
                        replicas[0]['node'] = unassigned
                        replicas[0]['response']['served_by'] = unassigned
                    elif corrupt == 'missing_node':
                        raw = json.loads((root / 'measurements.json').read_text())
                        raw['measurement']['after'].pop()
                        (root / 'measurements.json').write_text(json.dumps(raw))
                    elif corrupt in ('extra_registration', 'wrong_voters'):
                        raw = json.loads((root / 'topology.json').read_text())
                        if corrupt == 'extra_registration':
                            next(r for r in raw['before'] if not r['response']['registered'])['response']['registered'] = True
                        else:
                            next(r for r in raw['before'] if r['response'].get('role') == 'Leader')['response']['voters'] = [1, 1, 2]
                        (root / 'topology.json').write_text(json.dumps(raw))
                    elif corrupt == 'wrong_population':
                        raw = json.loads((root / 'node-samples.jsonl').read_text())
                        raw[-1]['sample']['resources']['physical_counts']['durable_groups'] += 1
                        (root / 'node-samples.jsonl').write_text(json.dumps(raw) + '\n')
                    elif corrupt == 'shared_cpu':
                        report['limits'][-1]['CpusetCpus'] = '0'
                    elif corrupt == 'short_vm':
                        report['vm']['memory_bytes'] -= 1
                    elif corrupt in ('false_durability', 'false_read_mode'):
                        report['profile']['durability' if corrupt == 'false_durability' else 'read_consistency'] = 's3' if corrupt == 'false_durability' else 'linearizable'
                        report['profile_sha256'] = input_digest(report['profile'])
                    elif corrupt == 'wrong_cgroup':
                        report['cgroups'][-1]['node'] = 'other-run'
                    (root / 'report.json').write_text(json.dumps(report))
                    (root / 'replicas.json').write_text(json.dumps(replicas))
                    if corrupt == 'valid':
                        result = analyze(root)
                        self.assertEqual(result['replicas'], nodes * 3)
                        self.assertEqual(result['placement'], Layout(nodes, 2, 'Workload').placement(nodes))
                    else:
                        with self.assertRaises(ValueError):
                            analyze(root)

    def test_report_claims_cannot_override_ledger_or_replica_failures(self):
        from raft_analyze import analyze
        for name, corrupt in {
            'valid': lambda report, replicas: None,
            'unsupported_scenario': lambda report, replicas: report.update(scenario='disk-stall'),
            'unobserved_slow_follower': lambda report, replicas: report.update(scenario='slow-follower'),
            'missing_replica': lambda report, replicas: replicas.pop(),
            'wrong_scope': lambda report, replicas: replicas[0]['response'].update(incarnation='other'),
            'false_pass': lambda report, replicas: report.update(traffic_objectives_met=True),
            'inflated_tps': lambda report, replicas: report['summary'].update(completed_per_second=1000),
            'late_initial_scan': lambda report, replicas: report.update(initial_archive_seconds=report['profile']['slo']['max_archive_lag_seconds'] + 0.01),
            'late_final_scan': lambda report, replicas: report.update(final_archive_seconds=report['profile']['slo']['max_archive_lag_seconds'] + 0.01),
            'no_archive_timing': lambda report, replicas: report.pop('initial_archive_seconds'),
            'wrong_archive': lambda report, replicas: report['final_archive'][0][1].update(archived=2),
            'uncapped_cpu': lambda report, replicas: report['cgroups'][0].update(cpu_max='max 100000'),
            'inflated_fsync': lambda report, replicas: report['performance']['measurement'][0]['counters'].update(engine_persist_groups=100),
        }.items():
            with self.subTest(name=name), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                report, replicas = self.fixture(root)
                corrupt(report, replicas)
                (root / 'report.json').write_text(json.dumps(report))
                (root / 'replicas.json').write_text(json.dumps(replicas))
                if name == 'valid':
                    self.assertTrue(analyze(root)['verified'])
                else:
                    with self.assertRaises(ValueError):
                        analyze(root)



class PayloadPattern(unittest.TestCase):
    def test_retention_workload_has_deterministic_high_entropy_payloads(self):
        import zlib
        from raft_workload import payload_for
        profile = Profiles().profile()
        self.assertEqual(payload_for(profile, 'measurement', 1, 1024), 'x' * 1024)
        profile['payload_pattern'] = 'random_ascii'
        validate_profile(profile)
        value = payload_for(profile, 'measurement', 1, 32768)
        self.assertEqual(len(value), 32768)
        self.assertGreater(len(zlib.compress(value.encode())), len(value) * .7)
        self.assertEqual(value, payload_for(profile, 'measurement', 1, 32768))
        self.assertNotEqual(value, payload_for(profile, 'measurement', 2, 32768))
        profile['payload_pattern'] = 'unknown'
        with self.assertRaises(ValueError): validate_profile(profile)


if __name__ == '__main__':
    unittest.main()
