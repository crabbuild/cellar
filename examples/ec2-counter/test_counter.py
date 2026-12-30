# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from fleet import Fleet, node_id
from measure import benchmark, run, summarize
from report import report
from soak import soak
from verify import verify


class CounterTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        (self.root/'bucket').write_text('cellule-scale-test')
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

    def test_read_only_diagnostic_never_issues_a_mutation(self):
        fleet = Fleet(self.root)
        group = fleet.layout.group(0)['group']
        with patch.object(fleet, 'layout') as layout, patch('measure.http.client.HTTPConnection') as conn, \
                patch('measure.time.perf_counter', side_effect=[0, .1, 1, 1.1]):
            layout.total = 1
            layout.assignment = [0]
            layout.group.return_value = dict(group=group)
            response = conn.return_value.getresponse.return_value
            response.status = 200
            response.read.return_value = json.dumps(dict(cell='Counter:0', group=group, value=7)).encode()
            result = run(fleet, 'reads', 1, [7], self.members, read_only=True)
        self.assertEqual(result['read']['count'], 1)
        self.assertNotIn('mutate', result)
        self.assertEqual(result['values'], [7])
        self.assertEqual([call.args[0] for call in conn.return_value.request.call_args_list], ['GET', 'GET'])

    def test_soak_checks_all_cells_and_keeps_the_unpaced_ledger(self):
        self.put('in.placement', dict(windows=[dict(memberships=self.members)],
                                      operation=dict(converged=True)))
        self.put('in.metrics', dict(values=[3]*20))
        self.put('in.verified', [{}]*60)
        with patch('soak.check_values') as check, patch('soak.run') as load:
            load.return_value = dict(values=[4]*20, mutate=dict(count=20),
                                     read=dict(count=20), elapsed_s=360)
            soak(self.root)
            self.assertEqual(load.call_args.args[1:4], ('soak', 360, [3]*20))
            self.assertEqual(load.call_args.kwargs['pair_interval_s'], .4)
            self.assertEqual([c.args[2] for c in check.call_args_list], [[3]*20, [4]*20])
            self.assertEqual(json.loads((self.root/'soak.public').read_text())['total_after'], 80)
            with self.assertRaises(FileExistsError):
                soak(self.root)
            load.assert_called_once()

    def test_unpaced_repeat_starts_from_the_completed_soak(self):
        self.put('in.placement', dict(windows=[dict(memberships=self.members)],
                                      operation=dict(converged=True)))
        self.put('soak.metrics', dict(values=[4]*20))
        self.put('soak.verified', [{}]*60)
        with patch('soak.check_values'), patch('soak.run') as load:
            with self.assertRaises(FileNotFoundError):
                soak(self.root, 'repeat')
            load.assert_not_called()
            self.put('soak.public', dict(phase='soak'))
            load.return_value = dict(values=[5]*20, mutate=dict(count=20),
                                     read=dict(count=20), elapsed_s=60)
            soak(self.root, 'repeat')
            self.assertEqual(load.call_args.args[1:4], ('repeat', 60, [4]*20))
            self.assertEqual(load.call_args.kwargs['pair_interval_s'], 0)

    def test_soak_rejects_stalled_cell_even_if_total_matches(self):
        self.put('in.placement', dict(windows=[dict(memberships=self.members)],
                                      operation=dict(converged=True)))
        self.put('in.metrics', dict(values=[3]*20))
        self.put('in.verified', [{}]*60)
        with patch('soak.check_values'), patch('soak.run') as load:
            load.return_value = dict(values=[3, 5]+[4]*18, mutate=dict(count=20),
                                     read=dict(count=20), elapsed_s=360)
            with self.assertRaisesRegex(ValueError, 'incomplete endurance'):
                soak(self.root)
        self.assertFalse((self.root/'soak.public').exists())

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

    def test_departures_require_an_unchanged_placement_and_empty_histories(self):
        fleet = Fleet(self.root)
        placement = dict(operation_id='op', converged=True, keep=list(map(node_id, range(1, 6))))
        self.put('in.placement', dict(operation=placement, windows=[dict(revision=10)]*3))
        status = dict(topology_worker=None, topology_running=False, revision=10,
                      topology=dict(active=None, placement=placement),
                      groups=0, registered_histories=0)
        with patch.object(fleet, 'post', return_value={'running': False}), \
                patch.object(fleet, 'status', return_value=status) as inspect:
            fleet.check_departures()
            self.assertEqual([call.args[0] for call in inspect.call_args_list], [1, 6, 7, 8, 9, 10, 1])
            status['registered_histories'] = 1
            with self.assertRaisesRegex(ValueError, 'still hosts'):
                fleet.check_departures()
            status['revision'] += 1
            with self.assertRaisesRegex(ValueError, 'placement changed'):
                fleet.check_departures()

    def test_pending_request_keeps_original_payload(self):
        fleet = Fleet(self.root)
        body = {'action': 'Capacity', 'revision': 3}
        with patch.object(fleet, 'post', side_effect=TimeoutError):
            with self.assertRaises(TimeoutError):
                fleet.command(1, 'admit', lambda: body)
        with patch.object(fleet, 'post', return_value={'ok': True}) as send:
            fleet.command(1, 'admit', lambda: self.fail('regenerated intent'))
            fleet.command(1, 'admit', lambda: self.fail('replayed an acknowledged request'))
            send.assert_called_once_with(1, body)

    def test_unconfirmed_begin_reconciles_only_the_saved_intent(self):
        fleet = Fleet(self.root)
        request = dict(operation_id='op', keep=['one'], expected_revision=3)
        body = dict(action='BeginTopology', request=request)
        with patch('fleet.request', side_effect=[(503, {}), (200, dict(request, phase='running'))]) as send, \
                patch('fleet.time.sleep'):
            receipt = fleet.command(1, 'reduce', lambda: body)
        self.assertEqual(receipt['operation_id'], 'op')
        self.assertEqual([call.kwargs['body'] for call in send.call_args_list], [body, body])
        self.put('reduce.receipt', dict(request, expected_revision=4))
        with self.assertRaisesRegex(ValueError, 'receipt differs'):
            fleet.command(1, 'reduce', lambda: self.fail('regenerated scale-in intent'))

    def test_reconciliation_is_bounded_and_specific_to_begin(self):
        fleet = Fleet(self.root)
        for action, attempts in [('BeginTopology', 2), ('Capacity', 1)]:
            with patch('fleet.request', return_value=(503, {})) as send, patch('fleet.time.sleep'):
                with self.assertRaisesRegex(ValueError, 'HTTP 503'):
                    fleet.command(1, action, lambda: dict(action=action))
                self.assertEqual(send.call_count, attempts)
                self.assertFalse((self.root/f'{action}.receipt').exists())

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
