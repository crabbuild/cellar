# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

from pathlib import Path
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from endurance import audit, drain, observe, summarize, timed_window
from failover import check_elections, leaders
from fleet import node_id, read_json, save_new
from raft_groups import Layout


class RetentionTests(unittest.TestCase):
    def setUp(self):
        self.members = [{node_id(i): i for i in range(1, 4)}]
        self.rows = [dict(ordinal=0, node=i, cell=0, ready=i == 2, leader=2, term=3, applied=500,
                          checkpoint=245, persisted=500, archived=500, committed=500, error=False)
                     for i in range(1, 4)]

    def test_archive_and_checkpoint_progress_are_independent(self):
        self.rows[0]['checkpoint'] -= 1
        report = summarize(self.rows, self.members)
        self.assertEqual(report['settled_groups'], 1)
        self.assertEqual(report['due'], 1)
        self.assertEqual(report['positions_per_node'], [256, 255, 255, 0, 0])
        self.rows[0].update(archived=495, checkpoint=495)
        report = summarize(self.rows, self.members)
        self.assertEqual(report['due'], 0)
        self.assertEqual(report['archive_current'], 2)
        self.assertEqual(report['settled_groups'], 0)
        self.rows[0].update(applied=495, committed=495, persisted=495)
        self.assertEqual(summarize(self.rows, self.members)['settled_groups'], 0)

    def test_duplicate_or_missing_voters_cannot_pass(self):
        for rows in (self.rows[1:], self.rows[1:]+self.rows[1:2]):
            with self.assertRaisesRegex(ValueError, 'incomplete'):
                summarize(rows, self.members)

    def test_survivor_drain_excludes_only_the_planned_outage(self):
        with TemporaryDirectory() as temp:
            fleet = SimpleNamespace(root=Path(temp))
            with patch('endurance.observe', return_value=self.rows[1:]):
                with self.assertRaisesRegex(ValueError, 'incomplete RF3'):
                    drain(fleet, self.members)
                drain(fleet, self.members, absent=1)
            self.assertFalse((fleet.root/'drain.complete').exists())
            self.assertEqual(read_json(fleet.root/'survivor-drain.complete')['archive_current'], 2)
        for rows in (self.rows[1:2], self.rows[1:2]*2, self.rows):
            with self.assertRaises(ValueError):
                summarize(rows, self.members, absent=1)

    def test_survivor_audit_checks_every_remaining_sequence(self):
        with TemporaryDirectory() as temp:
            fleet = SimpleNamespace(layout=Layout(1, 1, 'Counter'), root=Path(temp), token='test', base=str)
            save_new(fleet.root/'outage.metrics', dict(values=[2]))
            group = fleet.layout.group(0)

            def read(host, path, token, headers):
                member = int(headers['x-query-members'])
                self.assertEqual(str(member), host)
                self.assertIn(member, [2, 3])
                return 200, dict(cell='Counter:0', group=group['group'], group_incarnation=group['incarnation'],
                                 value=2, served_by=member, sequence=versions[member])

            with patch('verify.request', read):
                versions = {2: 4, 3: 5}
                with self.assertRaisesRegex(ValueError, 'voters disagree'):
                    audit(fleet, self.members, 'outage', absent=1)
                versions[3] = 4
                audit(fleet, self.members, 'outage', absent=1)
            self.assertEqual(len(read_json(fleet.root/'outage.survivors.verified')), 2)
            self.assertFalse((fleet.root/'outage.verified').exists())

    def test_follower_observations_have_no_replication_map(self):
        layout = Layout(1, 1, 'Counter')
        fleet = SimpleNamespace(layout=layout, token='test', base=str)

        def read(host, path, token):
            row = self.rows[int(host)-1]
            return 200, dict(row, group=layout.group(0)['group'],
                             group_incarnation=layout.group(0)['incarnation'], registered=True,
                             group_ordinal=0, role='Leader' if row['ready'] else 'Follower',
                             voters=[1, 2, 3] if row['ready'] else None,
                             archive=dict(stopped=False, error=None))

        with patch('endurance.request', read):
            observed = observe(fleet, self.members)
        self.assertEqual(observed, self.rows)

    def test_elections_require_new_term_and_complete_leadership(self):
        previous = leaders(self.rows, self.members)
        with self.assertRaisesRegex(ValueError, 'missing ready'):
            leaders(self.rows[::2], self.members, absent=2)
        current = [dict(self.rows[0], leader=1, ready=True, term=4)]
        self.assertEqual(check_elections(previous, current, 2), 1)
        for changes in (dict(term=3), dict(applied=499), dict(node=2)):
            with self.assertRaises(ValueError):
                check_elections(previous, [dict(current[0], **changes)], 2)

    def test_sample_failure_preserves_successful_mutation_ledger(self):
        from threading import Event
        from unittest.mock import Mock

        release = Event()

        def workload(*args, **kwargs):
            if not release.wait(2):
                raise AssertionError('missing concurrent sample')
            return dict(values=[1], elapsed_s=1200, read=dict(count=1), mutate=dict(count=1))

        def sample(fleet, members, name, start):
            if name.endswith('load-1'):
                release.set()
                raise RuntimeError('sample unavailable')

        with TemporaryDirectory() as temp:
            fleet = SimpleNamespace(root=Path(temp), record_usage=Mock())
            with patch('endurance.run', workload), patch('endurance.snapshot', sample), \
                    patch('endurance.wait', return_value=(set(), set())):
                with self.assertRaisesRegex(RuntimeError, 'sample unavailable'):
                    timed_window(fleet, self.members, [0], 'probe')
            self.assertEqual(read_json(fleet.root/'probe.metrics')['values'], [1])
            with self.assertRaises(FileExistsError):
                timed_window(fleet, self.members, [0], 'probe')
