# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

from copy import deepcopy
import unittest

from fleet_campaign import policy_for_lab
from fleet_canary import verify_capacity, verify_peer_writes


class CanaryTests(unittest.TestCase):
    def sample(self, policy):
        pool = dict(bytes=1, peak=2, limit=2)
        owner = dict(mode="fleet", eligible=2, minimum=2, target=2, distinct_domains=2,
                     exposure_trip=None, blocked_recovery_phase=None, outstanding_rows=2,
                     outstanding_bytes=policy["max_bytes"], reserved_bytes=100, oldest_ms=10,
                     work=dict(bundle=pool, index=pool, scratch=pool, direct=dict(windows=pool, streams=pool),
                               follower=dict(commit=pool, spool=dict(pool, files=1, file_limit=2))))
        return dict(authoritative=True, owner=owner, generation="current",
                    decisions=dict(default=dict(fleet=dict(accepted=3), bucket=dict(accepted=1))))

    def test_canary_blocks_incomplete_or_over_limit_observations(self):
        policy = policy_for_lab()
        sample = self.sample(policy)
        owner = sample["owner"]
        verify_capacity(sample, policy)
        for key, value in (("eligible", 1), ("minimum", 1), ("distinct_domains", 1),
                           ("exposure_trip", "Age"), ("blocked_recovery_phase", "claim"),
                           ("oldest_ms", 30001), ("outstanding_bytes", policy["max_bytes"] + 1)):
            with self.assertRaises(RuntimeError):
                verify_capacity(dict(sample, owner=dict(owner, **{key: value})), policy)
        overflow = deepcopy(sample)
        overflow["owner"]["work"]["follower"]["spool"]["files"] = 3
        with self.assertRaisesRegex(RuntimeError, "file budget"):
            verify_capacity(overflow, policy)
        broken = deepcopy(sample)
        broken["owner"]["work"]["scratch"]["peak"] += 1
        with self.assertRaises(RuntimeError):
            verify_capacity(broken, policy)
        with self.assertRaises(RuntimeError):
            verify_capacity(dict(sample, authoritative=False), policy)

    def test_successor_must_earn_fresh_credit_with_the_original_witness_disks(self):
        policy = policy_for_lab()
        before = self.sample(policy)
        after = deepcopy(before)
        after["decisions"]["default"]["fleet"]["accepted"] += 1
        targets = {n: policy["nodes"][n]["disk"] for n in ("node2", "node3")}
        lease = dict(node="node1", generation="current", lineage=policy["nodes"]["node1"]["disk"],
                     log=dict(ensemble=sorted(targets), binding=dict(targets=targets),
                              state="open", may_have_fleet_acks=True))
        verify_peer_writes(before, after, lease, policy, 1)
        for sample, wire in ((before, lease), (after, dict(lease, generation="old")),
                             (after, dict(lease, log=dict(lease["log"], may_have_fleet_acks=False)))):
            with self.assertRaises(RuntimeError):
                verify_peer_writes(before, sample, wire, policy, 1)
        after["decisions"]["default"]["bucket"]["accepted"] += 1
        with self.assertRaisesRegex(RuntimeError, "fallback"):
            verify_peer_writes(before, after, lease, policy, 1)
        after["decisions"]["default"]["bucket"]["accepted"] -= 1
        targets["node3"] = targets["node2"]
        with self.assertRaisesRegex(RuntimeError, "witness disks"):
            verify_peer_writes(before, after, lease, policy, 1)
