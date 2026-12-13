# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fleet import Fleet
from measure import benchmark, summarize
from report import report
from verify import verify


class CounterTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        (self.root/'bucket').write_text('cellar-scale-test')
        (self.root/'token').write_text('test')
        self.members = []
        for group in range(10):
            voters = [1+(group+i)%5 for i in range(3)]
            self.members.append({bytes([n]*16).hex(): n for n in voters})
        for n in range(1, 6):
            self.put(f'node-{n}.json', dict(ec2=dict(node=n, ip=f'10.0.0.{n}')))
        self.put('base.placement', dict(windows=[dict(revision=3, memberships=self.members)]*3,
                                        operation=dict(converged=True, phase='complete',
                                                       admitted_movements=0), seconds=10))
        self.put('base-warm.started', dict(expected=[0]*20))
        self.put('base-warm.metrics', dict(mutate=dict(count=20)))
        self.put('base.metrics', dict(values=[3]*20, mutate=dict(count=40)))

    def put(self, path, data):
        (self.root/path).write_text(json.dumps(data))

    def test_nearest_rank(self):
        stats = summarize(range(1_000_000, 101_000_000, 1_000_000), 2)
        self.assertEqual(stats, dict(count=100, ops_s=50, p50_ms=50, p95_ms=95, p99_ms=99))

    def test_ingress_cannot_substitute_for_voters(self):
        placement = dict(windows=[dict(revision=4, memberships=self.members)]*3, diagnostic=True)
        requests = {str(n): 8 for n in range(1, 11)}
        for phase in ['balanced', 'diag10', 'out']:
            self.put(phase+'.placement', placement)
            self.put(phase+'.verified', [{}]*60)
            self.put(phase+'-warm.metrics', dict(mutate=dict(count=20)))
            self.put(phase+'.metrics', dict(values=[3]*20, ingress_requests=requests,
                                           read=dict(count=40), mutate=dict(count=40)))
        self.assertEqual(report(self.root, 'diag10')['copies'], [6]*5+[0]*5)
        with self.assertRaisesRegex(ValueError, 'incomplete voter'):
            report(self.root, 'balanced')
        with self.assertRaisesRegex(ValueError, 'qualification mode'):
            report(self.root, 'out')

    def test_missing_value_after_move_blocks_mutations(self):
        self.put('out.placement', dict(windows=[dict(memberships=self.members)],
                                       operation=dict(converged=True)))
        with patch('verify.request', return_value=(503, {})), patch('measure.run') as load:
            with self.assertRaisesRegex(ValueError, 'voter check'):
                benchmark(self.root, Fleet(self.root), 'out', 'base')
            load.assert_not_called()
        self.assertFalse((self.root/'out-warm.started').exists())

    def test_pending_request_keeps_original_payload(self):
        fleet = Fleet(self.root)
        with patch.object(fleet, 'post', side_effect=TimeoutError):
            with self.assertRaises(TimeoutError):
                fleet.command(1, 'admit', lambda: {'revision': 3})
        with patch.object(fleet, 'post', return_value={'ok': True}) as send:
            fleet.command(1, 'admit', lambda: self.fail('regenerated intent'))
            fleet.command(1, 'admit', lambda: self.fail('replayed an acknowledged request'))
            send.assert_called_once_with(1, {'revision': 3})

    def test_all_voters_and_wrong_value_refusal(self):
        layout = Fleet(self.root).layout

        def reply(base, path, token, headers):
            cell = int(path.split('/')[-1])
            group = layout.group(cell)
            return 200, dict(served_by=int(headers['x-query-members']), value=3,
                             group=group['group'], group_incarnation=group['incarnation'],
                             cell=f'Counter:{cell}', sequence=3)

        with patch('verify.request', side_effect=reply) as req:
            verify(self.root, 'base')
            self.assertEqual(req.call_count, 60)
        self.assertEqual(report(self.root, 'base')['copies'], [6]*5)
        self.put('base.metrics', dict(values=[4, 2]+[3]*18, mutate=dict(count=40)))
        with patch('verify.request', side_effect=reply), self.assertRaisesRegex(ValueError, 'voter check'):
            verify(self.root, 'base')


if __name__ == '__main__':
    unittest.main()
