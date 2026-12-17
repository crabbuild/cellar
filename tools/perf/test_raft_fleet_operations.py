# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import raft_fleet_load as load
import raft_fleet_operations as operations
from raft_groups import Layout
from raft_run import read_json


class OperationsTests(unittest.TestCase):
    def scale_run(self, root):
        run = object.__new__(operations.Run)
        run.root = Path(root)
        run.policy = {'nodes': 6, 'cells': 8, 'cells_per_group': 4,
                      'incarnation': [8] * 16, 'owner': 'test',
                      'resources': {'placement': {'revision': 1}}}
        run.report = {'run_id': 'frozen', 'layout': Layout(8, 4, 'Counter').json(5)}
        return run

    def test_initial_seed_excludes_the_sixth_node(self):
        with tempfile.TemporaryDirectory() as folder:
            run = self.scale_run(folder)
            run.status = lambda node: {'state': 'Active' if node <= 5 else 'Registered',
                                       'revision': 10}
            run.enrollment_leader = lambda cell, voters, group: voters[0]
            commands = []

            def command(node, key, make):
                body = make()
                commands.append((node, body))
                if body['action'] == 'InstallOrigins':
                    return {'revision': 10, 'origins': [peer for peer in range(1, 6) if peer != node]}

            run.command = command
            run.seed()
            self.assertTrue(all(node <= 5 for node, _ in commands))
            self.assertEqual([node for node, body in commands if body['action'] == 'InstallOrigins'],
                             list(range(1, 6)))
            self.assertTrue(all(max(body['voters']) <= 5 for _, body in commands
                                if body['action'] == 'Reserve'))

    def test_scale_out_activates_only_node_six_and_resumes_same_operation(self):
        with tempfile.TemporaryDirectory() as folder:
            run = self.scale_run(folder)
            old = {'operation_id': 'old'}
            new = {'operation_id': 'new', 'phase': 'running'}
            run.placement = Mock(side_effect=[old, new, new])
            staged = {'state': 'Registered', 'groups': 0, 'registered_histories': 0, 'boot': {'node': 6}}
            run.status = lambda node, deadline=None: (staged.copy()
                                       if node == 6 else {'revision': 77, 'topology_running': False,
                                                          'topology': {'active': new}})
            run.admit = Mock(side_effect=lambda nodes: staged.update(state='Active', revision=70))
            run.install_origins = Mock()
            run.verify_placement = Mock(return_value=[])
            actions = []
            run.command = lambda node, key, make: actions.append(make()['action'])
            run.scale_out(interrupt_controller=True)
            self.assertEqual(actions, ['StartTopology', 'StopTopology', 'StartTopology',
                                       'StopTopology', 'StartTopology'])
            run.admit.assert_called_once_with([6])
            run.install_origins.assert_called_once_with(list(range(1, 7)))
            self.assertEqual(run.placement.call_args.kwargs['operation'], 'new')
            self.assertEqual(read_json(run.root / 'scale-out-paused.json')['operation'], 'new')

    def four_plus_one_run(self, root):
        run = self.scale_run(root)
        run.policy.update(nodes=5, initial_active=4)
        run.report['layout'] = Layout(8, 4, 'Counter').json(4)
        return run

    def test_four_plus_one_seed_places_every_group_on_four_nodes(self):
        with tempfile.TemporaryDirectory() as folder:
            run = self.four_plus_one_run(folder)
            run.status = lambda node: {'state': 'Active' if node <= 4 else 'Registered',
                                       'revision': 10}
            run.enrollment_leader = lambda cell, voters, group: voters[0]
            run.install_origins = Mock()
            commands = []
            run.command = lambda node, key, make: commands.append((node, make()))
            run.seed()
            run.install_origins.assert_called_once_with([1, 2, 3, 4])
            self.assertTrue(all(node <= 4 for node, _ in commands))
            reserved = [list(body['voters']) for _, body in commands if body['action'] == 'Reserve']
            self.assertEqual(reserved, [[1, 2, 3], [2, 3, 4]])

    def test_four_plus_one_seed_refuses_an_eligible_staged_node(self):
        with tempfile.TemporaryDirectory() as folder:
            run = self.four_plus_one_run(folder)
            run.status = lambda node: {'state': 'Active', 'revision': 10}
            with self.assertRaisesRegex(ValueError, 'staged node must remain ineligible'):
                run.seed()

    def test_four_plus_one_scale_out_activates_only_node_five(self):
        with tempfile.TemporaryDirectory() as folder:
            run = self.four_plus_one_run(folder)
            old = {'operation_id': 'old'}
            run.placement = Mock(side_effect=[old, {'operation_id': 'new'}])
            staged = {'state': 'Registered', 'groups': 0, 'registered_histories': 0, 'boot': {'node': 5}}
            run.status = lambda node, deadline=None: (staged.copy()
                                       if node == 5 else {'revision': 77, 'topology_running': True})
            run.admit = Mock(side_effect=lambda nodes: staged.update(state='Active', revision=70))
            run.install_origins = Mock()
            run.verify_placement = Mock(return_value=[])
            run.command = lambda node, key, make: make()
            result = run.scale_out()
            run.admit.assert_called_once_with([5])
            run.install_origins.assert_called_once_with([1, 2, 3, 4, 5])
            self.assertEqual(run.placement.call_args_list[0].kwargs['keep'], [1, 2, 3, 4])
            self.assertEqual(run.placement.call_args_list[1].kwargs['keep'], [1, 2, 3, 4, 5])
            self.assertEqual(run.verify_placement.call_args.kwargs['required_boots'], {5: {'node': 5}})
            self.assertEqual((result['staged_node'], result['staged_boot']), (5, {'node': 5}))

    def test_scale_out_and_scale_in_require_a_staged_node(self):
        with tempfile.TemporaryDirectory() as folder:
            run = self.scale_run(folder)
            run.policy['nodes'] = 5
            with self.assertRaisesRegex(ValueError, 'staged node'):
                run.scale_out()
            with self.assertRaisesRegex(ValueError, 'staged node'):
                run.scale_in([1, 2, 3, 4])

    def test_scale_in_keep_is_bounded_by_the_policy(self):
        self.assertEqual(operations.scale_in_keep([4, 3, 2, 1], 5), [1, 2, 3, 4])
        with self.assertRaisesRegex(ValueError, 'four or five distinct'):
            operations.scale_in_keep([1, 2, 3, 6], 5)

    def test_scale_in_reconciles_exact_keep_set_after_lost_admission(self):
        with tempfile.TemporaryDirectory() as folder:
            run = self.scale_run(folder)
            before = {'operation_id': 'old', 'keep': [operations.node_id(n) for n in range(1, 7)]}
            run.placement = Mock(return_value=before)
            run.status = Mock(return_value={'topology': {'catalog_id': 'catalog', 'active': None,
                                          'placement': before, 'observed_revision': 12}})
            attempts = []

            def command(node, key, make):
                body = make()
                if body['action'] == 'StartTopology':
                    return None
                attempts.append(body)
                if len(attempts) == 1:
                    raise OSError('lost reply')
                return body['request']

            run.command = command
            run.verify_placement = Mock(return_value=[])
            with self.assertRaises(OSError):
                run.scale_in([4, 3, 2, 1])
            run.status.side_effect = AssertionError('must not obtain a new revision for the same request')
            run.scale_in([1, 2, 3, 4])
            self.assertEqual(attempts[0], attempts[1])
            self.assertEqual(attempts[1]['request']['expected_revision'], 12)
            self.assertEqual(attempts[1]['request']['keep'], [operations.node_id(n) for n in range(1, 5)])

    def test_scale_in_rejects_under_replication_and_excluded_voters(self):
        with tempfile.TemporaryDirectory() as folder:
            run = self.scale_run(folder)
            with self.assertRaisesRegex(ValueError, 'four or five distinct'):
                run.scale_in([1, 2, 3])
            operation = {'converged': True, 'operation_id': 'same'}
            run.status = Mock(return_value={'revision': 12, 'topology': {
                'active': None, 'placement': operation}})
            for voters in ({1: 1, 2: 2}, {1: 1, 2: 1, 3: 3}, {1: 1, 2: 2, 6: 6}):
                with self.subTest(voters=voters):
                    run.observe = Mock(return_value={'ordinal': 0, 'revision': 12,
                                                     'members': {operations.node_id(n): m
                                                                 for n, m in voters.items()}})
                    with self.assertRaisesRegex(ValueError, 'stable RF3 keep set'):
                        run.verify_placement(operation, [1, 2, 3, 4], operations.time.monotonic() + 1)

    def test_placement_witness_reads_from_fresh_member_and_exact_sixth_boot(self):
        with tempfile.TemporaryDirectory() as folder:
            run = self.scale_run(folder)
            run.token = 'test'
            run.base = str
            operation = {'converged': True, 'operation_id': 'six'}
            revision = 12
            settle_cleanup_on_read = False
            run.status = lambda node, deadline=None: {
                'revision': revision, 'state': 'Active', 'boot': {'node': node, 'generation': 2},
                'topology': {'active': None, 'placement': operation},
            }
            run.observe = lambda node, body, deadline: {
                'revision': revision, 'ordinal': body['ordinal'],
                'members': {operations.node_id(n): n + 30
                            for n in range(body['ordinal'] * 3 + 1, body['ordinal'] * 3 + 4)},
            }
            requests = []

            def read(base, path, token, **options):
                nonlocal revision, settle_cleanup_on_read
                requests.append((base, options['headers']))
                if settle_cleanup_on_read:
                    revision += 1
                    settle_cleanup_on_read = False
                cell = int(path.split('/')[-1])
                group = run.report['layout']['groups'][run.report['layout']['cell_groups'][cell]]
                return 200, {'served_by': int(base) + 30, 'group': group['group'],
                             'group_incarnation': group['incarnation'], 'index': 12}

            with patch.object(operations, 'request', side_effect=read), patch.object(operations.time, 'sleep'):
                keep = list(range(1, 7))
                deadline = operations.time.monotonic() + 30
                boot = {'node': 6, 'generation': 2}
                windows = run.verify_placement(operation, keep, deadline, required_boots={6: boot})
                self.assertEqual(len(windows), 3)
                for sample in windows:
                    witness = sample['foreground_reads'][operations.node_id(6)]
                    self.assertEqual((witness['boot'], witness['member']), (boot, 36))
                self.assertEqual([headers['x-query-members'] for base, headers in requests if base == '6'],
                                 ['36', '36', '36'])
                with self.assertRaisesRegex(ValueError, 'expected Active boot'):
                    run.verify_placement(operation, keep, deadline,
                                         required_boots={6: {'node': 6, 'generation': 1}})
                settle_cleanup_on_read = True
                windows = run.verify_placement(operation, keep, deadline, required_boots={6: boot})
                self.assertEqual([sample['revision'] for sample in windows], [13, 13, 13])

    def test_reference_linearizable_read_uses_live_ingress_without_minimum_token(self):
        run = Mock(token='token')
        run.base = str
        profile = {'timing': {'request_timeout_ms': 5000}}
        with patch.object(load, 'request', return_value=(200, {})) as request:
            load.send_reference(run, profile, [1, 3, 6], 2, 'query', {'consistency': 'linearizable'},
                                {'min_version': 'preceding-write'})
        request.assert_called_once_with('6', '/cells/2', 'token', timeout=5,
                                        headers={'x-read-consistency': 'linearizable', 'x-query-timeout-ms': '5000'})

    def test_expired_scheduled_write_is_refused_before_dispatch(self):
        run = Mock()
        profile = {'timing': {'request_timeout_ms': 5000}}
        with patch.object(load, 'request') as request:
            code, value = load.send_reference(run, profile, [1], 0, 'command', {},
                                              {'deadline_monotonic_seconds': 0})
        request.assert_not_called()
        self.assertEqual(code, 408)
        self.assertNotIn('ambiguous', value)

    def test_load_routes_to_the_verified_leader_with_a_joined_member_id(self):
        with tempfile.TemporaryDirectory() as folder:
            run = self.scale_run(folder)
            run.base, run.token = str, 'fixture'
            group = run.report['layout']['groups'][run.report['layout']['cell_groups'][0]]
            leader = {'ready': True, 'role': 'Leader', 'leader': 33, 'group': group['group'],
                      'group_incarnation': group['incarnation']}
            routes = load.LiveRoutes(run)
            with patch.object(load, 'request', side_effect=[(503, {}), (200, leader)]) as request:
                deadline = operations.time.monotonic() + 5
                hint = routes.leader(0, [1, 6], deadline)
                self.assertEqual(hint.node, 6)
                self.assertIs(routes.leader(0, [1, 6], deadline), hint)
            self.assertEqual([call.args[0] for call in request.call_args_list], ['1', '6'])

    def test_ambiguous_write_evicts_the_hint_without_redispatch(self):
        with tempfile.TemporaryDirectory() as folder:
            run = self.scale_run(folder)
            run.base, run.token = str, 'fixture'
            group = run.report['layout']['groups'][run.report['layout']['cell_groups'][0]]
            leader = {'ready': True, 'role': 'Leader', 'group': group['group'],
                      'group_incarnation': group['incarnation']}
            routes = load.LiveRoutes(run)
            profile = {'timing': {'request_timeout_ms': 5000}}
            deadline = operations.time.monotonic() + 4
            headers = {'command_id': 'identity', 'retry_until_ms': 9000, 'deadline_monotonic_seconds': deadline}
            with patch.object(load, 'request', side_effect=[(200, leader), TimeoutError(), (200, leader)]) as request:
                old = routes.leader(0, [1, 6], deadline)
                with self.assertRaises(TimeoutError):
                    load.send_reference(run, profile, [1, 6], 0, 'command', {}, headers, routes=routes)
                self.assertEqual(request.call_count, 2)
                args = request.call_args.kwargs
                self.assertEqual(args['method'], 'POST')
                self.assertEqual(args['headers']['x-command-id'], 'identity')
                self.assertEqual(args['headers']['x-retry-until-ms'], '9000')
                self.assertTrue(0 < int(args['headers']['x-command-timeout-ms']) <= 4000)
                replacement = routes.leader(0, [1, 6], deadline)
                routes.invalidate(old)
                self.assertIs(routes.leader(0, [1, 6], deadline), replacement)

    def test_route_hints_expire_and_cannot_cross_ingress_cohorts(self):
        with tempfile.TemporaryDirectory() as folder:
            run = self.scale_run(folder)
            run.base, run.token = str, 'fixture'
            group = run.report['layout']['groups'][run.report['layout']['cell_groups'][0]]
            leader = {'ready': True, 'role': 'Leader', 'group': group['group'],
                      'group_incarnation': group['incarnation']}
            routes = load.LiveRoutes(run)
            with patch.object(load, 'request', return_value=(200, leader)) as request, \
                 patch.object(load.time, 'monotonic', return_value=10) as clock:
                first = routes.leader(0, [1, 6], 30)
                self.assertEqual(routes.leader(0, [1], 30).node, 1)
                self.assertEqual(request.call_count, 2)
                clock.return_value = first.expires_at + 1
                routes.leader(0, [1], 30)
                self.assertEqual(request.call_count, 3)

    def test_cached_ingress_rejects_a_success_for_the_wrong_cell(self):
        with tempfile.TemporaryDirectory() as folder:
            run = self.scale_run(folder)
            run.base, run.token = str, 'fixture'
            group = run.report['layout']['groups'][run.report['layout']['cell_groups'][0]]
            leader = {'ready': True, 'role': 'Leader', 'group': group['group'],
                      'group_incarnation': group['incarnation']}
            routes = load.LiveRoutes(run)
            profile = {'timing': {'request_timeout_ms': 5000}}
            wrong = {**leader, 'cell': 'Workload:1'}
            timing = {}
            with patch.object(load, 'request', side_effect=[(200, leader), (200, wrong)]) as request:
                with self.assertRaisesRegex(load.WorkloadViolation, 'frozen cell'):
                    load.send_reference(run, profile, [1, 6], 0, 'query', {'consistency': 'linearizable'},
                                        {'dispatch_timing_ms': timing}, routes=routes)
                self.assertEqual(request.call_count, 2)
                self.assertEqual(timing.keys(), {'route', 'http'})
                self.assertFalse(routes.leaders)

    def test_measured_transition_covers_both_operations_and_uses_the_kept_ingress_afterward(self):
        with tempfile.TemporaryDirectory() as folder:
            run = self.scale_run(folder)
            run.report.update(build={'binary_sha256': 'candidate'}, containers=[str(n) for n in range(1, 7)])
            profile = read_json(Path(__file__).with_name('raft_profiles.json'))['profiles']['local-q0']
            profile['timing'].update(warmup_seconds=30, measurement_seconds=120)
            profile['read_consistency'] = 'linearizable'
            run.report['workload_profile'] = profile
            run.status = Mock(return_value={'state': 'Registered'})
            run.docker = Mock(return_value='candidate /proc/1/exe')
            run.command = Mock()
            run.placement = Mock(return_value={'operation_id': 'five'})
            run.scale_out = Mock(return_value={'operation': {'operation_id': 'six'}, 'staged_node': 6, 'staged_boot': 'boot-6'})
            run.scale_in = Mock(return_value={'operation': {'operation_id': 'four'}})
            sample = {'successful_samples': 1000, 'deadline_miss_fraction': 0, 'goodput_per_second': 50}
            summary = {'by_operation': {'query': sample, 'command': sample},
                       'latency_by_operation_ms': {'query': {'p99': 5}, 'command': {'p99': 5}}}

            def traffic(profile, phase, seconds, state, ledger, send, run_id, *, on_start, **options):
                began = operations.time.monotonic() - 1
                if on_start:
                    on_start(began)
                send(0, 'query', {}, {})
                return {'started_monotonic_seconds': began, 'ambiguous': 0, 'blocked_cells': []}

            def boundary(run, nodes, phase, edge):
                if (phase, edge) == ('steady-scale-in', 'after'):
                    raise TimeoutError('sample timed out')
                return {node: edge for node in nodes}

            with patch.object(load, 'initialize', return_value={}), patch.object(load, 'run_load', side_effect=traffic), \
                 patch.object(load, 'summarize_ledger', return_value=summary) as summarize, \
                 patch.object(load, 'send_reference') as send, patch.object(load, 'reconcile', return_value={'final': {}}), \
                 patch.object(load, 'verify_replicas', return_value={'verified_cell_copies': 24}) as verify, \
                 patch.object(load, 'performance_boundary', side_effect=boundary) as metrics, \
                 patch.object(load, 'window_delta', return_value=[{'node': 1}]) as delta:
                load.measure(run, 600, True, [4, 3, 2, 1], stage_metrics=True)
            run.scale_out.assert_called_once_with(True)
            run.scale_in.assert_called_once_with([1, 2, 3, 4])
            self.assertEqual([call.args[2] for call in send.call_args_list],
                             [[1, 2, 3, 4, 5]] * 2 + [[1, 2, 3, 4, 5, 6]] * 4 + [[1, 2, 3, 4]] * 2)
            self.assertEqual([call.args[1] for call in summarize.call_args_list if 'scheduled_window' in call.kwargs],
                             ['scale-out', 'scale-in'])
            self.assertEqual([call.args[-1] for call in verify.call_args_list], [{6: 'boot-6'}, {}])
            report = read_json(run.root / 'scale-out-load.json')
            self.assertTrue(report['completed'])
            self.assertEqual(report['scale-in']['operation_id'], 'four')
            self.assertEqual([call.args[1:] for call in metrics.call_args_list], [
                (nodes, phase, edge) for nodes, phase in [
                    ([1, 2, 3, 4, 5], 'steady-five'), ([1, 2, 3, 4, 5, 6], 'steady-six'),
                    ([1, 2, 3, 4], 'steady-scale-in')]
                for edge in ('before', 'after')])
            self.assertEqual(delta.call_count, 2)
            self.assertEqual(report['phases']['steady-six']['performance'], {'nodes': [{'node': 1}]})
            self.assertEqual(report['phases']['steady-scale-in']['performance'], {'after_error': 'sample timed out'})

    def test_shared_seed_reserves_complete_population_before_activation_and_enrollment(self):
        run = object.__new__(operations.Run)
        layout = Layout(65, 32, 'Counter')
        run.policy = {'nodes': 5, 'cells': 65, 'cells_per_group': 32,
                      'incarnation': [8] * 16, 'owner': 'test'}
        run.report = {'run_id': 'frozen', 'layout': layout.json(5)}
        run.status = Mock(return_value={'state': 'Active', 'revision': 10})
        run.enrollment_leader = lambda cell, voters, group: voters[0]
        commands = []
        run.command = lambda node, key, make: commands.append((node, key, make()))
        run.seed()
        actions = [body['action'] for _, _, body in commands]
        self.assertEqual(actions[:3], ['Reserve'] * 3)
        self.assertEqual(actions[3:9], ['Confirm', 'InitializeArchive'] * 3)
        self.assertEqual(actions[9:18], ['ActivateInitial'] * 9)
        self.assertEqual(actions[18:], ['Enroll'] * 65)
        self.assertEqual(len({key for _, key, _ in commands}), len(commands))
        for node, _, body in commands[18:]:
            self.assertEqual(node, layout.members(body['cell'], 5)[0])
        commands.clear()
        run.report['layout']['cells_per_group'] = 1
        with self.assertRaisesRegex(ValueError, 'frozen population changed'):
            run.seed()
        self.assertEqual(commands, [])

    def test_enrollment_waits_for_the_actual_initial_leader(self):
        run = object.__new__(operations.Run)
        run.base, run.token = str, 'fixture'
        group = {'group': 'group', 'incarnation': 'incarnation'}
        leader = {'ready': True, 'leader': 3, 'role': 'Leader',
                  'group': 'group', 'group_incarnation': 'incarnation'}
        with patch.object(operations, 'request', side_effect=[(200, {**leader, 'role': 'Follower'}),
                                                             (200, leader)]) as request:
            self.assertEqual(run.enrollment_leader(8, [2, 3, 4], group), 3)
            self.assertEqual([call.args[0] for call in request.call_args_list], ['2', '3'])

    def test_mount_identity_ignores_order_but_preserves_every_binding_field(self):
        mounts = [{'Destination': '/data', 'Name': 'metadata', 'RW': True},
                  {'Destination': '/data/node/raft', 'Name': 'raft', 'RW': True}]
        expected = operations.mount_bindings(mounts)
        self.assertEqual(operations.mount_bindings(list(reversed(mounts))), expected)
        for field, value in [('Name', 'other'), ('RW', False), ('Destination', '/other')]:
            changed = [{**mounts[0], field: value}, mounts[1]]
            with self.subTest(field=field):
                self.assertNotEqual(operations.mount_bindings(changed), expected)
        with self.assertRaisesRegex(ValueError, 'duplicate mount destination'):
            operations.mount_bindings(mounts + [mounts[0]])

    def test_kernel_observations_must_match_enforced_profile(self):
        valid = ['100000 100000', '3221225472', '0', '1048576']
        self.assertEqual(operations.kernel_limits(valid)['cpu_millis'], 1000)
        for index, value in [(0, 'max 100000'), (0, '200000 100000'), (1, '1073741824'),
                             (2, '1073741824'), (3, '0'), (3, '4294967296')]:
            lines = valid.copy()
            lines[index] = value
            with self.subTest(value=value), self.assertRaises(ValueError):
                operations.kernel_limits(lines)

    def test_unknown_result_reconciles_original_request_without_new_revision(self):
        with tempfile.TemporaryDirectory() as folder:
            run = object.__new__(operations.Run)
            run.root = Path(folder)
            original = {'action': 'Capacity', 'request': {'identity': {'expected_revision': 12}}}
            factory = Mock(return_value=original)
            with patch.object(operations, 'apply', side_effect=[OSError('lost reply'), None]) as apply:
                with self.assertRaises(OSError):
                    run.command(1, 'capacity-1-Qualify', factory)
                factory.side_effect = AssertionError('must not resample/revise an unknown request')
                run.command(1, 'capacity-1-Qualify', factory)
                sent = [read_json(call.args[0].command) for call in apply.call_args_list]
                self.assertEqual(sent, [original, original])
                self.assertEqual(factory.call_count, 1)
                with self.assertRaisesRegex(ValueError, 'intent conflict'):
                    run.command(2, 'capacity-1-Qualify', factory)
                self.assertEqual(apply.call_count, 2)


if __name__ == '__main__':
    unittest.main()
