# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import argparse
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import raft_fleet
from raft_groups import Layout


class ManagedOperatorTests(unittest.TestCase):
    def test_four_plus_one_example_policy_serves_a_quarter_of_leaders(self):
        policy = json.loads((Path(__file__).parent / 'raft_fleet_four_plus_one.json').read_text())
        raft_fleet.validate_policy(policy)
        self.assertEqual((raft_fleet.initial_nodes(policy), raft_fleet.staged_node(policy)), (4, 5))
        layout = Layout(policy['cells'], policy['cells_per_group'], 'Counter')
        rows = layout.placement(raft_fleet.initial_nodes(policy))
        self.assertEqual({(row['leader_cells'], row['replica_cells']) for row in rows}, {(250, 750)})
        # One loss leaves every survivor with every group.
        self.assertGreaterEqual(policy['group_capacity'], len(layout.groups))

    def test_initial_and_staged_nodes(self):
        for policy, initial, staged in [({'nodes': 4}, 4, None), ({'nodes': 5}, 5, None),
                                        ({'nodes': 6}, 5, 6),
                                        ({'nodes': 5, 'initial_active': 4}, 4, 5),
                                        ({'nodes': 6, 'initial_active': 5}, 5, 6)]:
            with self.subTest(policy=policy):
                self.assertEqual(raft_fleet.initial_nodes(policy), initial)
                self.assertEqual(raft_fleet.staged_node(policy), staged)
        for nodes, active in [(5, 3), (5, 5), (6, 4), (4, 3)]:
            with self.subTest(nodes=nodes, active=active), self.assertRaisesRegex(
                    ValueError, 'initial_active must stage exactly one node'):
                raft_fleet.validate_policy({'nodes': nodes, 'initial_active': active})

    def test_unknown_response_retry_preserves_original_request(self):
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            (root / 'config').mkdir()
            (root / 'config/token').write_text('private-token')
            raft_fleet.save_new(root / 'report.json', {
                'registered': True, 'containers': ['container'], 'port_base': 19800})
            command = {'action': 'Capacity', 'request': {'identity': {
                'id': [7] * 16, 'operation': [8] * 16, 'expected_revision': 19}}}
            raft_fleet.save_new(root / 'command.json', command)
            args = argparse.Namespace(run=root, node=1, command=root / 'command.json')
            calls = []

            def send(*positional, **kwargs):
                intents = list(root.glob('operator-*.json'))
                self.assertTrue(any(json.loads(p.read_text()) == {'node': 1, 'command': command}
                                    for p in intents))
                calls.append(kwargs['body'])
                return (503, {'outcome': 'unconfirmed'}) if len(calls) == 1 else (200, {'revision': 20})

            with patch.object(raft_fleet, 'request', side_effect=send), patch('builtins.print'):
                with self.assertRaises(ValueError):
                    raft_fleet.apply(args)
                raft_fleet.apply(args)
            self.assertEqual(calls, [command, command])
            self.assertEqual(len(list(root.glob('operator-*-response-*.json'))), 2)

    def test_unsynced_intent_never_dispatches(self):
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / 'intent.json'
            with patch.object(raft_fleet.os, 'fsync', side_effect=OSError('disk failure')):
                with self.assertRaises(OSError):
                    raft_fleet.save_new(path, {'identity': [1] * 16})
            with self.assertRaises(FileExistsError):
                raft_fleet.save_new(path, {'identity': [2] * 16})

    def test_shared_or_unrelated_docker_context_is_refused(self):
        for context in ('default', 'colima', 'colima-cellar-dr-3617'):
            with self.assertRaises(ValueError):
                raft_fleet.engine(context)


if __name__ == '__main__':
    unittest.main()
