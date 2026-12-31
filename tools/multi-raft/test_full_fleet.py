# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import json
import unittest

import full_fleet


class FleetTraffic(unittest.TestCase):
    @staticmethod
    def sample(label):
        work = dict(assignments=0, quorum_writes=0, managed_trust_reads=75)
        if label in ("hot", "uniform"):
            work.update(assignments=3000, quorum_writes=60)
        if label == "repair":
            work = dict(groups=2, receipts=4)
        return dict(window=label, elapsed_ms=30000, leases_renewed=4, workload=work, http=dict(
            attempts=dict(heartbeat=dict(PUT=192, GET=330), fleet_head=dict(GET=1200),
                          lease=dict(PUT=30, HEAD=30), ordinary=dict(LIST=30)),
            statuses={"200": 1812}, pending=0, cancelled=0))

    def test_physical_requests_are_counted_once(self):
        result = full_fleet.rates(self.sample("hot"), 100)
        self.assertEqual(result["per_second"]["reads"], 53)
        self.assertEqual(result["per_second"]["writes"], 7.4)
        self.assertEqual(result["per_second"]["PUT"], 7.4)
        self.assertEqual(result["per_second"]["LIST"], 1)

    def test_idle_budget_counts_head_and_list_and_fails_at_the_exact_limit(self):
        row = dict(elapsed_ms=30_000, totals=dict(GET=2998, HEAD=1, LIST=1, PUT=250))
        with self.assertRaisesRegex(ValueError, "3000 reads"):
            full_fleet.check_idle_budget(row, 100)
        full_fleet.check_idle_budget(row | {"elapsed_ms": 30_001}, 100)
        with self.assertRaises(ValueError):
            full_fleet.check_idle_budget(row | {"elapsed_ms": 29_999}, 100)

    def test_missing_evidence_and_accounting_errors_invalidate_the_run(self):
        for field, value in (("leases_renewed", 3), ("elapsed_ms", 29_999)):
            with self.assertRaises(ValueError):
                full_fleet.rates(self.sample("idle") | {field: value}, 100)
        for field, value in (("pending", 1), ("cancelled", 1), ("statuses", {"200": 1800}),
                             ("statuses", {"503": 1, "200": 1811})):
            sample = self.sample("hot")
            sample["http"][field] = value
            with self.assertRaises(ValueError):
                full_fleet.rates(sample, 100)
        for field in ("assignments", "quorum_writes", "managed_trust_reads"):
            sample = self.sample("uniform")
            sample["workload"][field] = 0
            with self.assertRaises(ValueError):
                full_fleet.rates(sample, 100)

    def test_missing_or_reordered_windows_are_rejected(self):
        rows = [full_fleet.WINDOW + json.dumps(self.sample(name))
                for name in ("idle", "hot", "uniform", "repair")]
        rows += ["verified 996 service-only publications outside the managed roster",
                 "verified automatic heartbeat takeover shards=32 epoch=2",
                 "verified automatic heartbeat takeover shards=32 epoch=3",
                 "verified two repaired RF3 groups, four cell receipts and terminal removal",
                 "verified 996 current service heartbeats after repair, minimum sequence 5",
                 "verified 996 withdrawals in 12500 ms, 0 services retained"]
        self.assertEqual(len(full_fleet.verify("\n".join(rows), 100)), 4)
        for i in range(len(rows)):
            with self.assertRaises(ValueError):
                full_fleet.verify("\n".join(rows[:i] + rows[i + 1:]), 100)
        with self.assertRaises(ValueError):
            full_fleet.verify("\n".join([rows[1], rows[0], *rows[2:]]), 100)
