# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import unittest

from fleet_batching import LIMIT, arrivals, compare
from fleet_cost import Meter


class FleetCostTests(unittest.TestCase):
    def test_attempts_conflicts_bytes_and_retries_reconcile(self):
        meter = Meter()
        for status in (503, 200, 412, 200):
            meter("PUT", "/lab/nodes/n.json", "nodes/n.json", status, 5, 7)
        meter("GET", "/lab?list-type=2&prefix=log%2Fn%2Fbundle%2F", "", 200, 0, 33)
        for method, key in (("GET", "cells/a/own.json"), ("GET", "log/g/recovered/c"),
                            ("PUT", "cells/b/ltx/e1"), ("DELETE", "log/g/bundle/2")):
            meter(method, "/lab/" + key, key, 200, 1, 1)
        result = meter.snapshot()
        self.assertEqual(result["leases"], dict(PUT=4, failed=2, conflicts=1, retries=1, sent=20, received=28))
        self.assertEqual(result["bundles"], dict(LIST=1, sent=0, received=33))
        self.assertEqual(result["ownership"]["GET"], 1)
        self.assertEqual(result["cleanup"]["DELETE"], 1)
        self.assertEqual(result["capture"]["PUT"], 1)
        self.assertEqual(result["recovery"]["GET"], 1)
        self.assertEqual(sum(row["sent"] for row in result.values()), 24)
        self.assertEqual(sum(row["received"] for row in result.values()), 65)

    def test_adaptive_candidate_keeps_urgent_work_and_misses_cost_gate(self):
        results = list(compare())
        self.assertEqual([case["trace"] for case in results], ["sparse", "burst", "saturated"])
        for (_, times), case in zip(arrivals(), results):
            for result in (case["fixed"], case["adaptive"]):
                self.assertLessEqual(result["peak_bytes"], LIMIT)
                self.assertEqual(result["rows"], len(times))
                self.assertEqual(result["direct"], len(range(0, len(times), 37)))
                self.assertEqual(result["timeouts"], 0)
                self.assertGreaterEqual(result["amplification"], 1)
        self.assertFalse(all(case["passed"] for case in results))
