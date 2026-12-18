# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

from copy import deepcopy
import unittest

from fleet_campaign import policy_for_lab
from fleet_canary import verify_capacity


class CanaryTests(unittest.TestCase):
    def test_canary_blocks_incomplete_or_over_limit_observations(self):
        policy = policy_for_lab()
        pool = dict(bytes=1, peak=2, limit=2)
        owner = dict(mode="fleet", eligible=2, minimum=2, target=2, distinct_domains=2,
                     exposure_trip=None, blocked_recovery_phase=None, outstanding_rows=2,
                     outstanding_bytes=policy["max_bytes"], reserved_bytes=100, oldest_ms=10,
                     work=dict(bundle=pool, index=pool, scratch=pool, direct=dict(windows=pool, streams=pool),
                               follower=dict(commit=pool, spool=pool)))
        sample = dict(authoritative=True, owner=owner)
        verify_capacity(sample, policy)
        for key, value in (("eligible", 1), ("minimum", 1), ("distinct_domains", 1),
                           ("exposure_trip", "Age"), ("blocked_recovery_phase", "claim"),
                           ("oldest_ms", 30001), ("outstanding_bytes", policy["max_bytes"] + 1)):
            with self.assertRaises(RuntimeError):
                verify_capacity(dict(sample, owner=dict(owner, **{key: value})), policy)
        broken = deepcopy(sample)
        broken["owner"]["work"]["scratch"]["peak"] += 1
        with self.assertRaises(RuntimeError):
            verify_capacity(broken, policy)
        with self.assertRaises(RuntimeError):
            verify_capacity(dict(sample, authoritative=False), policy)
