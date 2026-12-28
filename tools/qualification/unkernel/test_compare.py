# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""Check ratios independently of runner capacity and benchmark noise."""

import unittest

from tools.qualification.unkernel.compare import METRICS, relative_to_reference, summarize


def measurements(scale):
    samples = [[scale * i] * len(METRICS) for i in range(1, 41)]
    return summarize([dict(samples=samples, peak_rss_bytes=scale << 20, cpu_seconds=scale)])


class Paired(unittest.TestCase):
    def setUp(self):
        self.data = dict(cellar=measurements(4), optimized=measurements(1),
                         wasmkernel=measurements(2))

    def test_direction_and_percentiles(self):
        self.data["optimized"]["warm_us"]["p95"] *= 3
        ratios = relative_to_reference(self.data)
        self.assertEqual(ratios["optimized"]["warm_us"], dict(p50=.5, p95=1.5, p99=.5))
        self.assertEqual(ratios["cellar"]["file_us"]["p50"], 2)
        self.assertEqual(ratios["cellar"]["mean_peak_mib"], 2)
        self.assertEqual(ratios["optimized"]["mean_cpu_seconds"], .5)

    def test_reject_missing_measurements(self):
        self.data["cellar"]["observations"] = 39
        with self.assertRaisesRegex(ValueError, "unequal"):
            relative_to_reference(self.data)

    def test_reject_zero_reference(self):
        self.data["wasmkernel"]["shell_loop_us"]["p50"] = 0
        with self.assertRaisesRegex(ValueError, "invalid timing"):
            relative_to_reference(self.data)
