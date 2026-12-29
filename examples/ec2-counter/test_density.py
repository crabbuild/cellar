# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
from collections import Counter
import json
from pathlib import Path
from types import SimpleNamespace
import tempfile
import threading
import unittest
from unittest.mock import patch

from configure import policy
from density import DenseFleet, NODES
from fleet import node_id
from measure import run
from raft_groups import group_members


class DensityTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.owner = 'cellule-scale-density-test'
        (self.root/'token').write_text('test')
        (self.root/'bucket').write_text(self.owner)
        for n in NODES:
            config = policy(self.owner, dense=True)
            config['ec2'] = dict(node=n, ip=f'10.0.0.{n}', start_balanced=False)
            (self.root/f'node-{n}.json').write_text(json.dumps(config))

    def test_each_single_node_loss_has_space_for_replacement_voters(self):
        fleet = DenseFleet(self.root)
        resources = fleet.policy['resources']
        for failed in NODES:
            # The next node in ring order is outside the original triple.
            # Each of the three affected triples occurs ten times.
            copies = Counter()
            for ordinal in range(len(fleet.layout.groups)):
                voters = group_members(ordinal, 5)
                target = (ordinal+3) % 5 + 1
                repaired = {target if n == failed else n for n in voters}
                self.assertEqual(len(repaired), 3)
                self.assertNotIn(failed, repaired)
                copies.update(repaired)
            self.assertEqual(sum(copies.values()), 150)
            self.assertLessEqual(max(copies.values()) + resources['reserve']['engine_slots'],
                                 fleet.policy['group_capacity'])
            self.assertLessEqual(max(copies.values()) * resources['peak']['durable_bytes']
                                 + resources['durable_overhead_bytes']
                                 + resources['reserve']['durable_bytes'], fleet.policy['durable_bytes'])

    def test_reject_different_profile(self):
        path = self.root/'node-3.json'
        record = json.loads(path.read_text())
        record['image_bytes'] *= 2
        path.write_text(json.dumps(record))
        with self.assertRaisesRegex(ValueError, 'differs'):
            DenseFleet(self.root)

    def test_all_cells_are_mutated_and_read_with_bounded_clients(self):
        fleet = DenseFleet(self.root)
        total = fleet.layout.total
        values = [0]*total
        commands = set()
        created = []
        members = [{node_id(n): n for n in group_members(g, 5)} for g in range(50)]

        class Connection:
            def __init__(self, ip, port, timeout):
                created.append(ip)

            def request(self, method, path, headers):
                cell = int(path.split('?')[0].rsplit('/', 1)[-1])
                if method == 'POST':
                    commands.add(headers['x-command-id'])
                    values[cell] += 1
                self.reply = dict(cell=f'Counter:{cell}', value=values[cell], durability='quorum',
                                  group=fleet.layout.group(cell)['group'])

            def getresponse(self):
                return SimpleNamespace(status=200, read=lambda: json.dumps(self.reply).encode())

            def close(self):
                pass

        expected = [0]*total
        with patch('measure.http.client.HTTPConnection', Connection):
            result = run(fleet, 'sweep', None, expected, members)
        self.assertEqual(result['workers'], 20)
        self.assertLessEqual(len(created), 20*5)
        self.assertEqual(len(commands), 50_000)
        self.assertEqual(expected, [0]*total)
        self.assertEqual(result['values'], [1]*total)
        self.assertEqual(result['read']['count'], total)
        self.assertEqual(result['mutate']['count'], total)
        self.assertEqual(sum(result['ingress_requests'].values()), 2*total)

        with patch('measure.http.client.HTTPConnection', Connection):
            sample = run(fleet, 'small', None, result['values'], members,
                         workers=5, first_cell=49_987)
        self.assertEqual(sample['values'], [1]*49_987+[2]*13)
        self.assertEqual(sample['workers'], 5)
        self.assertEqual(sample['touched_cells'], 13)
        self.assertEqual(len(commands), 50_013)

    def test_failed_lane_stops_new_sweep_writes(self):
        fleet = DenseFleet(self.root)
        members = [{node_id(n): n for n in group_members(g, 5)} for g in range(50)]
        aborted = threading.Event()
        writes = set()

        class Connection:
            def __init__(self, ip, port, timeout):
                self.failed = False

            def request(self, method, path, headers):
                cell = int(path.split('?')[0].rsplit('/', 1)[-1])
                if method == 'POST':
                    writes.add(cell)
                    if cell == 0:
                        self.failed = True
                        raise ValueError('injected failure')
                    if not aborted.wait(5):
                        raise RuntimeError('lane failed to stop')
                self.reply = dict(cell=f'Counter:{cell}', value=int(cell in writes),
                                  durability='quorum', group=fleet.layout.group(cell)['group'])

            def getresponse(self):
                return SimpleNamespace(status=200, read=lambda: json.dumps(self.reply).encode())

            def close(self):
                if self.failed:
                    aborted.set()

        with patch('measure.http.client.HTTPConnection', Connection):
            with self.assertRaisesRegex(ValueError, 'injected failure'):
                run(fleet, 'sweep', None, [0]*fleet.layout.total, members)
        self.assertIn(0, writes)
        self.assertLess(max(writes), 20)

    def test_collection_must_fit_alongside_long_lived_services(self):
        fleet = DenseFleet(self.root)
        control = dict(bytes=63 << 20, max_bytes=64 << 20)
        collection = dict(working_bytes=64_266_496, failures=0, running=True)
        resources = dict(control=control, control_services=dict(bytes=6_295_552),
                         collection=collection)
        response = dict(resources=resources, performance=dict(counters=[]))
        with patch('density.request', return_value=(200, response)):
            with self.assertRaisesRegex(ValueError, 'cannot fund'):
                fleet.record_usage('sweep')
            self.assertFalse((self.root/'sweep.usage').exists())
            collection['working_bytes'] = 34 << 20
            fleet.record_usage('sweep')
            self.assertEqual(len(json.loads((self.root/'sweep.usage').read_text())), 5)
