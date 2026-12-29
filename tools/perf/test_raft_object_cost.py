# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import unittest
from decimal import Decimal

from raft_metrics import COUNTERS, OBJECT_OPERATIONS, OPERATIONS, REQUEST_COUNTERS, delta
from raft_object_cost import requests
from test_raft_metrics import observation


def window(counters=COUNTERS):
    operations = OBJECT_OPERATIONS if counters == REQUEST_COUNTERS else OPERATIONS
    before = observation(operations=operations, counters=counters)
    after = observation(operations=operations, counters=counters, stamp=1_000_001)
    for row in after['operations']:
        row['started'] = str({'object_get': 10, 'object_put_update': 2, 'object_list': 1,
                             'object_delete': 5}.get(row['name'], 0))
    for row in after['counters']:
        row['value'] = str({'object_registry_reads': 10, 'object_tail_writes': 2,
                            'object_head_requests': 4, 'object_list_entries': 100}.get(row['name'], 0))
    return delta(before, after)


class ObjectCost(unittest.TestCase):
    def test_cost_and_subsets(self):
        result = requests([window()], commands=2, groups=5)
        self.assertEqual(Decimal(result['logical_request_usd']), Decimal('0.000019'))
        self.assertEqual(Decimal(result['window_usd_per_successful_command']), Decimal('0.0000095'))
        self.assertEqual(Decimal(result['logical_usd_per_group_hour']), Decimal('0.01368'))
        self.assertEqual(result['families']['registry']['get'], 10)
        self.assertIsNone(result['provider_bill_usd'])
        self.assertEqual(result['operations']['object_put_update']['started'], 2)
        self.assertEqual(result['operations']['object_get']['succeeded'], 0)
        other = window()
        other.update(source='b' * 32, owner_sample_interval_us=2_000_000)
        self.assertEqual(Decimal(requests([window(), other], groups=5)['logical_usd_per_group_hour']),
                         Decimal('0.02052'))

    def test_unavailable_is_not_zero(self):
        old = requests([window(REQUEST_COUNTERS)], commands=0)
        self.assertIsNone(old['families'])
        self.assertIsNone(old['window_usd_per_successful_command'])
        row = window()
        row['counters']['object_tail_reads'] += 1
        mismatch = requests([row])
        self.assertFalse(mismatch['attribution_consistent'])
        self.assertIsNone(mismatch['families'])
        with self.assertRaises(ValueError):
            requests([row, row])
