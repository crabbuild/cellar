# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import copy
from concurrent.futures import Future
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

from raft_fleet_scale_in import (check_receipts, command_id, confirm_exit, counter, execute, exercise, foreground,
                                 management_report, node_id, overlap_report, reconcile, retry_report,
                                 verify_replicas, verify_versions)
from raft_fleet_storage import lab_profile


class ScaleInTests(unittest.TestCase):
    def test_leader_preflight_rejects_follower_before_any_mutation(self):
        with tempfile.TemporaryDirectory() as directory:
            run = Mock(root=Path(directory), report={}, policy={'nodes': 5})
            with patch('raft_fleet_handoff.departing_leader', side_effect=ValueError('no leader')), \
                    self.assertRaisesRegex(ValueError, 'no leader'):
                execute(run, [1, 2, 3, 5], require_leader=True)
            run.command.assert_not_called()
            run.install_origins.assert_not_called()
            self.assertEqual(list(run.root.iterdir()), [])

    def test_management_report_separates_archive_wait_from_unknown_outcomes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            turns = []
            success = {'placement': {'phase': 'complete', 'admitted_movements': 1}, 'removed': [],
                       'child': {'phase': 'verifying_before_stop', 'checked_histories': 0,
                                 'blocker': {'stage': 'archive_coverage', 'reason': 'archive_behind'}}}
            for i, status in enumerate([503, 503, 503, 200, 503, 200]):
                turns.append((i * 2, i * 2 + 1))
                (root / f'run-turn-{i}.json').write_text(json.dumps({
                    'started_ns': i * 2, 'finished_ns': i * 2 + 1, 'status': status,
                    'response': success if status == 200 else {}}))
            report = management_report(root, 'run', turns[1:])
            self.assertEqual(report['max_consecutive_failures'], 2)
            self.assertEqual(report['waiting'], {'archive_coverage/archive_behind': 2})
            self.assertEqual(len(report['milestones']), 1)
            self.assertEqual(report['milestones'][0]['checked'], 0)

    def test_exact_replay_and_every_original_floor(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            run = Mock(root=root, report={'run_id': 'r', 'layout': {
                'cell_groups': [0], 'groups': [{'group': 'g', 'incarnation': 1}]}})
            run.base.side_effect = lambda node: f'node-{node}'
            for seq in (1, 2):
                (root / f'run-cell-0.{seq}.receipt').write_text(json.dumps({'write': {
                    'version': f'v{seq}', 'sequence': seq + 1, 'index': 10 + seq, 'ingress': 1}}))
            intent = {'x-command-id': command_id(run, 'run', 0, 2), 'x-write-durability': 'quorum',
                      'x-retry-until-ms': str(int(time.time() * 1000) + 60000)}
            path = root / 'run-cell-0.2.intent'
            path.write_text(json.dumps(intent))
            reply = {'cell': 'Counter:0', 'incarnation': 1, 'group': 'g', 'group_incarnation': 1,
                     'value': 2, 'sequence': 3, 'index': 12, 'durability': 'quorum'}

            def verify():
                return verify_versions(run, [1, 2], 'run', [2], time.monotonic() + 5)

            with patch('raft_fleet_scale_in.request', return_value=(200, reply)) as send:
                self.assertEqual(verify(), [{'cell': 0, 'verified_floors': 2, 'replayed_index': 12}])
                replay, first, second = send.call_args_list
                self.assertEqual(replay.args[0], 'node-2')
                self.assertEqual(replay.kwargs['headers'], intent)
                self.assertEqual([call.kwargs['headers']['x-min-version'] for call in (first, second)],
                                 ['v1', 'v2'])
            with patch('raft_fleet_scale_in.request', return_value=(200, {**reply, 'index': 13})):
                with self.assertRaisesRegex(ValueError, 'commit index changed'):
                    verify()
            with patch('raft_fleet_scale_in.request', side_effect=[(200, reply), (503, {})]):
                with self.assertRaisesRegex(ValueError, 'version floor failed'):
                    verify()
            for change in ({'x-command-id': 'other:2'}, {'x-retry-until-ms': '0'}):
                path.write_text(json.dumps({**intent, **change}))
                with patch('raft_fleet_scale_in.request') as send, self.assertRaises(ValueError):
                    verify()
                send.assert_not_called()

    def test_overlapping_calls_exclude_previous_invocation_and_touching_endpoints(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)

            def call(start, end):
                return {'started_ns': start, 'finished_ns': end, 'ingress': 3}

            (root / 'run-cell-0.2.receipt').write_text(json.dumps({
                'write': call(10, 40), 'read': call(40, 60)}))
            report = overlap_report(root, 'run', [1], [2], [(1, 10), (15, 25), (30, 40), (60, 80)])
            self.assertEqual(report['overlapping_rpc'], {'write': 1, 'read': 0})
            self.assertEqual(report['pairs_per_cell'], [1])
            self.assertEqual(report['ingress_nodes'], [3])
            self.assertEqual(report['during_reconciliation'], 2)

    def test_probe_uses_each_ingress_and_stops_at_command_boundary(self):
        done = Mock()
        done.is_set.side_effect = [False, False, False, False, False, True]
        with patch('raft_fleet_scale_in.exercise', side_effect=[2, 2, 2, 2]) as send:
            self.assertEqual(foreground(Mock(), [1, 2, 3, 4], 'key', [1] * 4,
                                        time.monotonic() + 1, done), [2] * 4)
        self.assertEqual([c.args[1][0] for c in send.call_args_list], [2, 3, 4, 1])
        self.assertTrue(all(c.kwargs['previous'] == 1 for c in send.call_args_list))

    def test_failed_probe_stops_further_management_requests(self):
        probe = Future()
        probe.set_exception(ValueError('wrong counter value'))
        with patch('raft_fleet_scale_in.request') as post, self.assertRaisesRegex(ValueError, 'wrong counter'):
            reconcile(Mock(), 'key', {'request': {}}, [5], time.monotonic() + 1, [], probe)
        post.assert_not_called()

    def test_typed_refusal_and_timeout_retained_across_ingress_retry(self):
        run = Mock()
        run.report = {'layout': {'cell_groups': [0], 'groups': [{'group': 'g', 'incarnation': 1}]}}
        replies = [(503, {'error': 'NotLeader'}), TimeoutError(),
                   (200, {'group': 'g', 'group_incarnation': 1, 'value': 2, 'version_token': 'v',
                          'cell': 'Counter:0', 'incarnation': 1, 'sequence': 3, 'index': 8})]
        with patch('raft_fleet_scale_in.request', side_effect=replies), patch('time.sleep'):
            result = counter(run, [1, 2, 3], 0, time.monotonic() + 1)
        self.assertEqual(result['attempts'], [503, 0, 200])
        self.assertEqual(result['failures'], [{'node': 1, 'status': 503, 'cause': 'NotLeader'},
                                              {'node': 2, 'status': 0, 'cause': 'TimeoutError'}])

    def test_per_voter_read_requires_exact_history_value_and_boot(self):
        run = Mock()
        run.report = {'layout': {'cell_groups': [0], 'groups': [{'group': 'g', 'incarnation': 1}]}}
        boots = {i: 'boot' for i in (1, 2, 3)}
        window = {'revision': 4, 'memberships': [{node_id(i): i for i in boots}]}
        run.status.return_value = {'revision': 4, 'state': 'Active', 'boot': 'boot'}
        responses = [(200, {'group': 'g', 'group_incarnation': 1, 'served_by': i,
                            'cell': 'Counter:0', 'incarnation': 1, 'sequence': 7,
                            'value': 6, 'index': 13}) for i in boots]

        def verify():
            with patch('raft_fleet_scale_in.request', side_effect=responses):
                return verify_replicas(run, window, boots, [6], time.monotonic() + 5)

        self.assertEqual([r['node'] for r in verify()], [1, 2, 3])
        original = responses[2][1]
        for change in ({'served_by': 1}, {'group_incarnation': 2}, {'value': 5},
                       {'cell': 'Counter:1'}, {'incarnation': 2}, {'sequence': 8}):
            responses[2] = (200, {**original, **change})
            with self.assertRaises(ValueError):
                verify()
        responses[2] = (200, original)
        run.status.return_value['boot'] = 'replacement'
        with self.assertRaises(ValueError):
            verify()

    def test_successful_retry_still_counts_as_foreground_impact(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            receipt = {'write': {'value': 1, 'attempts': [503, 503, 200]},
                       'read': {'value': 1, 'attempts': [200]}}
            (root / 'run-cell-0.1.receipt').write_text(json.dumps(receipt))
            (root / 'run-turn-1.json').write_text(json.dumps({'status': 503}))
            report = retry_report(root, 'run', [1])
            self.assertEqual(report['completed_pairs'], 1)
            self.assertEqual(report['foreground_retries'], [
                {'cell': 0, 'kind': 'write', 'sequence': 1, 'statuses': [503, 503]}])
            self.assertEqual(report['management_failures'], [503])

    def test_isolated_profiles_only(self):
        self.assertEqual(lab_profile('colima-cellule-si647f'), 'cellule-si647f')
        for context in ('default', 'colima', 'colima-cellule-si../', 'desktop-linux'):
            with self.assertRaises(ValueError):
                lab_profile(context)

    def test_wrong_or_incomplete_receipts(self):
        plan = {'all_removed': True, 'child': None,
                'placement': {'converged': True, 'catalog_id': 'catalog'},
                'removed': [{'node_id': node_id(n), 'phase': 'removed', 'terminal': True,
                             'catalog_id': 'catalog', 'closure_digest': 'digest', 'stop_id': str(n),
                             'checked_histories': 5, 'total_histories': 5} for n in (5, 6)]}
        check_receipts(plan, [5, 6])
        for change in ({'node_id': node_id(5)}, {'phase': 'joined'}, {'checked_histories': 4},
                       {'closure_digest': None}, {'stop_id': None}, {'catalog_id': 'old'}):
            broken = copy.deepcopy(plan)
            broken['removed'][1].update(change)
            with self.assertRaises(ValueError):
                check_receipts(broken, [5, 6])
        with self.assertRaises(ValueError):
            check_receipts(plan, [5])

    def test_only_clean_single_use_exact_exit_counts(self):
        run = Mock()
        run.report = {'containers': ['cid'], 'run_id': 'run', 'bootstrap': {'catalog': 'cat'}}
        info = {'Id': 'cid', 'RestartCount': 0, 'HostConfig': {'RestartPolicy': {'Name': 'no'}},
                'State': {'Status': 'exited', 'ExitCode': 0, 'OOMKilled': False, 'Running': False,
                          'FinishedAt': 'finished', 'Error': ''},
                'Config': {'Labels': {'io.cellule.fleet.lab': 'run', 'io.cellule.fleet.node': node_id(1),
                                      'io.cellule.fleet.catalog': 'cat', 'io.cellule.fleet.boot-mode': 'single-use'}}}
        run.docker.return_value = json.dumps([info])
        self.assertEqual(confirm_exit(run, 1, time.monotonic() + 1)['container'], 'cid')
        for change in ({'Id': 'new'}, {'RestartCount': 1}, {'State': {**info['State'], 'ExitCode': 1}},
                       {'State': {**info['State'], 'OOMKilled': True}}):
            run.docker.return_value = json.dumps([{**info, **change}])
            with self.assertRaises(ValueError):
                confirm_exit(run, 1, time.monotonic() + 1)

    def test_lost_counter_response_retains_exact_payload(self):
        with tempfile.TemporaryDirectory() as root, patch('raft_fleet_scale_in.counter') as counter:
            run = Mock(root=Path(root), report={'run_id': 'run'})
            counter.side_effect = [TimeoutError(), {'value': 1}, {'value': 1}]
            with self.assertRaises(TimeoutError):
                exercise(run, [1], 'key', 0, 30)
            self.assertEqual(exercise(run, [1], 'key', 0, 30), 1)
            self.assertEqual(counter.call_args_list[0], counter.call_args_list[1])
            receipt = json.loads((Path(root) / 'key-cell-0.1.receipt').read_text())
            self.assertTrue(receipt['resumed'])
