# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import unittest

from raft_fleet_baseline import dependencies, inventory


class DiscoveryBaseline(unittest.TestCase):
    def test_replay_and_shared_endpoints(self):
        for nodes in (6, 32, 64):
            fixture = inventory(nodes, 128, 9)
            self.assertEqual(inventory(nodes, 128, 9), fixture)
            self.assertNotEqual(inventory(nodes, 128, 10)['groups'], fixture['groups'])
        summary = dependencies(inventory(3, 64, 1))
        self.assertEqual(summary['required_voter_pairs'], 6)
        self.assertEqual(summary['replicas'], 192)
        self.assertEqual(summary['terminal_batches_min'], 6)

    def test_full_size_distinguishes_proof_count_from_endpoint_fanout(self):
        fixture = inventory(1000, 8192, 1)
        self.assertEqual(list(map(len, fixture['zones'])), [334, 333, 333])
        summary = dependencies(fixture)
        self.assertEqual(summary['replicas'], 24576)
        self.assertEqual(summary['all_peer_pairs'], 999000)
        self.assertEqual(summary['max_replicas'], 25)
        self.assertLessEqual(summary['max_voter_peers'], 50)
        self.assertLessEqual(summary['required_voter_pairs'], 49152)
        self.assertEqual(summary['terminal_batches_min'], 1000)

    def test_invalid_inventory_never_counts_as_coverage(self):
        fixture = inventory(6, 2, 1)
        fixture['groups'][1] = fixture['groups'][0]
        with self.assertRaisesRegex(ValueError, 'duplicate'):
            dependencies(fixture)
        for voters in ([1, 4, 3], [1, 2, 7], [1, 2], [1, 2, 2]):
            fixture = inventory(6, 2, 1)
            fixture['groups'][0]['voters'] = voters
            with self.assertRaisesRegex(ValueError, 'one voter'):
                dependencies(fixture)
