# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import json
from pathlib import Path
import tempfile
from threading import Event
import time
import unittest
from unittest.mock import Mock, patch

import raft_fleet_handoff as handoff
from raft_fleet_scale_in import node_id


class HandoffTests(unittest.TestCase):
    def setUp(self):
        self.layout = {'cell_groups': [0, 1], 'groups': [
            {'group': 'g', 'incarnation': 'a', 'voters': [4, 5, 1]},
            {'group': 'h', 'incarnation': 'b', 'voters': [1, 2, 3]}]}
        self.run_lab = Mock(report={'layout': self.layout})
        self.deadline = time.monotonic() + 5
        self.old = {'node': 4, 'cell': 0, 'group': 'g', 'group_incarnation': 'a', 'role': 'Leader',
                    'leader': 4, 'ready': True, 'term': 3, 'applied': 12, 'committed': 12,
                    'voters': [1, 4, 5], 'registered': True}
        self.successor = {**self.old, 'node': 1, 'leader': 1, 'term': 4, 'learners': [6]}
        self.new = {**self.old, 'node': 2, 'leader': 6, 'term': 4, 'voters': [1, 5, 6]}

    def test_departure_requires_actual_original_leader(self):
        for change in ({'role': 'Voter'}, {'ready': False}, {'group_incarnation': 'x'}, {'voters': [1, 4]}):
            with self.subTest(change=change), patch('raft_fleet_handoff.request',
                    return_value=(200, {**self.old, **change})), self.assertRaises(ValueError):
                handoff.departing_leader(self.run_lab, 4, self.deadline)
        with patch('raft_fleet_handoff.request', return_value=(200, self.old)):
            self.assertEqual(handoff.departing_leader(self.run_lab, 4, self.deadline)['term'], 3)

    def test_final_leader_uses_quorum_member_and_new_term(self):
        members = {node_id(2): 6, node_id(5): 5, node_id(1): 1}
        with patch('raft_fleet_handoff.request', return_value=(200, self.new)):
            actual = handoff.final_leader(self.run_lab, self.old, members, self.deadline)
            self.assertEqual(actual['leader'], 6)
        for change in ({'term': 3}, {'leader': 2}, {'voters': [1, 4, 5]}, {'applied': 11}):
            with self.subTest(change=change), patch('raft_fleet_handoff.request',
                    return_value=(200, {**self.new, **change})), self.assertRaises(ValueError):
                handoff.final_leader(self.run_lab, self.old, members, self.deadline)

    def test_witness_ignores_unavailable_and_leaderless_samples(self):
        done = Mock(spec=Event)
        done.is_set.return_value = False
        seeding = {**self.old, 'learners': [6]}
        with patch('raft_fleet_handoff.sample', side_effect=[
                self.old, seeding, None, {'leader': None, 'term': 4}, self.successor]) as sample:
            observed = handoff.watch(self.run_lab, self.old, self.deadline, done)
            self.assertEqual([call.args[1] for call in sample.call_args_list], [1, 4, 1, 1, 1])
            self.assertEqual(observed, {'seeding': seeding, 'before': self.old, 'after': self.successor,
                                        'successor': self.successor, 'missed': 1})

    def test_election_of_promoted_learner_is_not_a_pre_joint_handoff(self):
        done = Mock(spec=Event)
        done.is_set.return_value = False
        with patch('raft_fleet_handoff.sample', side_effect=[
                self.old, {**self.old, 'learners': [6]}, self.new]):
            observed = handoff.watch(self.run_lab, self.old, self.deadline, done)
            self.assertEqual(observed['after']['leader'], 6)
            self.assertIsNone(observed['successor'])

    def test_only_pairs_on_the_moving_group_bracket_the_change(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            observed = {'before': {'started_ns': 40}, 'seeding': {**self.old, 'learners': [6],
                                                                    'started_ns': 36, 'finished_ns': 38},
                        'after': {**self.successor, 'started_ns': 55, 'finished_ns': 60},
                        'successor': self.successor}

            def coverage():
                return handoff.coverage(root, 'k', self.layout, self.old, observed, {**self.new, 'leader': 1},
                                        [1, 1], [3, 2], [(10, 100)])

            def pair(cell, seq, start, end):
                (root / f'k-cell-{cell}.{seq}.receipt').write_text(json.dumps({
                    'write': {'started_ns': start}, 'read': {'finished_ns': end}}))

            pair(0, 2, 20, 30)
            pair(0, 3, 35, 70)
            pair(1, 2, 80, 90)
            self.assertIsNone(coverage())
            pair(0, 3, 70, 80)
            self.assertEqual(coverage()['pairs_after'], 1)
            for change in ({'voters': [1, 5, 6]}, {'learners': []}, {'ready': False},
                           {'leader': 6}, {'term': 5}, {'applied': 1}):
                observed['successor'] = {**self.successor, **change}
                self.assertIsNone(coverage())
            observed['successor'] = self.successor
            seeding = observed['seeding']
            observed['seeding'] = {**seeding, 'learners': [7]}
            self.assertIsNone(coverage())
            observed['seeding'] = None
            self.assertIsNone(coverage())
            observed['seeding'] = seeding
            observed['after']['leader'] = 5
            with self.assertRaises(ValueError):
                coverage()
            observed['before'] = None
            self.assertIsNone(coverage())
