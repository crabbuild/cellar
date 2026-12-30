# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import json
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from fleet import node_id
from measure import benchmark


class OverloadTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        members = [{node_id(n): n for n in (1, 2, 3)}]
        placement = dict(windows=[dict(memberships=members)])
        (self.root/'base.placement').write_text(json.dumps(placement))
        self.fleet = SimpleNamespace(
            layout=SimpleNamespace(total=2, assignment=[0, 0], group=lambda cell: {'group': 'g'}),
            hosts={n: {'ip': str(n)} for n in (1, 2, 3)},
            policy={'owner': 'lab'}, token='private-token')

    def test_unresolved_mutation_stops_new_pairs_and_drains_other_writes(self):
        in_flight = Event()
        failed = Event()
        attempts = []
        other_writes = []

        class Connection:
            def __init__(self, ip, port, timeout):
                self.node = int(ip)
                self.cell = None

            def request(self, method, path, headers):
                self.cell = int(path.split('?')[0].rsplit('/', 1)[1])
                self.status = 200
                if method == 'POST':
                    if self.cell == 0:
                        if not in_flight.wait(3):
                            raise AssertionError('second worker did not start')
                        attempts.append((self.node, headers.copy()))
                        self.status = 503
                    else:
                        other_writes.append(headers.copy())
                        in_flight.set()
                        if not failed.wait(3):
                            raise AssertionError('first worker did not exit')

            def getresponse(self):
                if self.status == 503:
                    return SimpleNamespace(status=503, read=lambda: b'Overloaded private-response')
                value = len(other_writes) if self.cell == 1 else 0
                body = dict(cell=f'Counter:{self.cell}', value=value, group='g', durability='quorum')
                return SimpleNamespace(status=200, read=lambda: json.dumps(body).encode())

            def close(self):
                if self.cell == 0:
                    failed.set()

        with patch('measure.http.client.HTTPConnection', Connection), patch('measure.time.sleep'):
            with self.assertRaisesRegex(RuntimeError, 'mutation seq 1 unresolved'):
                benchmark(self.root, self.fleet, 'base', None)
        raw = (self.root/'base-warm.unresolved').read_text()
        self.assertNotIn('private-', raw)
        evidence = json.loads(raw)
        self.assertEqual(evidence['acknowledged'], [0, 1])
        self.assertEqual(len(other_writes), 1)
        self.assertEqual(len(attempts), 6)
        record, = evidence['unresolved']
        for node, headers in attempts:
            self.assertEqual(record['command_id'], headers['x-command-id'])
            self.assertEqual(str(record['retry_until_ms']), headers['x-retry-until-ms'])
        self.assertEqual(record['attempts'], [
            dict(node=node, outcome='HTTP 503 Overloaded') for node in [3, 1, 2, 3, 1, 2]])
        self.assertTrue((self.root/'base-warm.started').exists())
        self.assertFalse((self.root/'base-warm.metrics').exists())
        self.assertFalse((self.root/'base.started').exists())

    def test_preflight_transport_failure_retains_the_original_error(self):
        with patch('measure.http.client.HTTPConnection') as conn, patch('measure.time.sleep'):
            conn.return_value.request.side_effect = TimeoutError
            with self.assertRaisesRegex(RuntimeError, 'read seq 0 unresolved'):
                benchmark(self.root, self.fleet, 'base', None)
        evidence = json.loads((self.root/'base-warm.unresolved').read_text())
        self.assertEqual(evidence['acknowledged'], [0, 0])
        self.assertEqual(len(evidence['unresolved']), 2)
        for record in evidence['unresolved']:
            self.assertNotIn('command_id', record)
            self.assertEqual([x['outcome'] for x in record['attempts']], ['transport'] * 6)
