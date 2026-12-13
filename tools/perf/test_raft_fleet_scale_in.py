# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import copy
import json
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

from raft_fleet_scale_in import (check_receipts, confirm_exit, counter, exercise, node_id,
                                 retry_report, verify_replicas)
from raft_fleet_storage import lab_profile


class ScaleInTests(unittest.TestCase):
    def test_typed_refusal_and_timeout_retained_across_ingress_retry(self):
        run = Mock()
        run.report = {'layout': {'cell_groups': [0], 'groups': [{'group': 'g', 'incarnation': 1}]}}
        replies = [(503, {'error': 'NotLeader'}), TimeoutError(),
                   (200, {'group': 'g', 'group_incarnation': 1, 'value': 2, 'version_token': 'v'})]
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
                            'value': 6, 'index': 13}) for i in boots]

        def verify():
            with patch('raft_fleet_scale_in.request', side_effect=responses):
                return verify_replicas(run, window, boots, [6], time.monotonic() + 5)

        self.assertEqual([r['node'] for r in verify()], [1, 2, 3])
        original = responses[2][1]
        for change in ({'served_by': 1}, {'group_incarnation': 2}, {'value': 5}):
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
        self.assertEqual(lab_profile('colima-cellar-si647f'), 'cellar-si647f')
        for context in ('default', 'colima', 'colima-cellar-si../', 'desktop-linux'):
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
                'Config': {'Labels': {'io.cellar.fleet.lab': 'run', 'io.cellar.fleet.node': node_id(1),
                                      'io.cellar.fleet.catalog': 'cat', 'io.cellar.fleet.boot-mode': 'single-use'}}}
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
