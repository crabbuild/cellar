# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Check ratios independently of runner capacity and benchmark noise."""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from tools.qualification.unkernel.compare import METRICS, paired, relative_to_reference, summarize, validate


def measurements(scale):
    samples = [[scale * i] * len(METRICS) for i in range(1, 41)]
    return summarize([dict(samples=samples, peak_rss_bytes=scale << 20, cpu_seconds=scale, seconds=scale + 1)])


class Paired(unittest.TestCase):
    def setUp(self):
        self.data = dict(cellule=measurements(4), optimized=measurements(1),
                         compute=measurements(3), wasmkernel=measurements(2))

    def test_direction_and_percentiles(self):
        self.data["optimized"]["warm_us"]["p95"] *= 3
        ratios = relative_to_reference(self.data)
        self.assertEqual(ratios["optimized"]["warm_us"], dict(p50=.5, p95=1.5, p99=.5))
        self.assertEqual(ratios["cellule"]["file_us"]["p50"], 2)
        self.assertEqual(ratios["cellule"]["mean_peak_mib"], 2)
        self.assertEqual(ratios["optimized"]["mean_cpu_seconds"], .5)
        self.assertEqual(ratios["compute"]["file_us"]["p50"], 1.5)
        self.assertEqual(ratios["compute"]["mean_wall_seconds"], 4/3)

    def test_order_and_cpu_eligibility(self):
        for cpus in (1, 2, 4, 8, 16):
            expected = ["portable", None, "serial"] + (["compute"] if cpus == 1 else [])
            with patch("tools.qualification.unkernel.compare.measure") as run:
                reports = paired("cellule", "kernel", ("reference", "images"), Path("work"), 20, cpus)
                self.assertEqual([c.args[-1] for c in run.call_args_list], expected + expected[::-1])
                self.assertEqual(len({c.args[2] for c in run.call_args_list}), 2 * len(expected))
                for c in run.call_args_list:
                    self.assertEqual(c.args[3:5], (20, cpus))
                    self.assertEqual(c.args[:2], ("cellule", "kernel") if c.args[-1]
                                     else ("reference", "images"))
                self.assertEqual("compute" in reports, cpus == 1)
                self.assertTrue(all(len(runs) == 2 for runs in reports.values()))

    def test_abort_keeps_only_complete_processes_and_raises(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            partial = root / "partial.json"
            for index, name in enumerate(("cellule", "wasmkernel", "optimized")):
                results = [dict(samples=[i]) for i in range(index)]
                results.append(subprocess.CalledProcessError(1, "benchmark"))
                with patch("tools.qualification.unkernel.compare.measure", side_effect=results):
                    with self.assertRaisesRegex(RuntimeError, f"8 vCPUs, {name}"):
                        paired("cellule", "kernel", ("peer", "image"), root, 20, 8, partial)
                data = json.loads(partial.read_text())
                self.assertEqual(data["failed_profile"], name)
                self.assertEqual(data["process"], index + 1)
                self.assertEqual(sum(map(len, data["runs"].values())), index)
                self.assertNotIn("summary", data)
                self.assertNotIn("relative_to_wasmkernel", data)
                partial.unlink()

    def test_cold_profile_provenance_and_sample_integrity(self):
        data = dict(profile="compute", cache_hit=False, rewrite_hit=False,
                    compile_us=12, samples=[[1] * len(METRICS)])
        self.assertEqual(validate(data, 1, "compute", False), data)
        for changes in (dict(profile="serial"), dict(cache_hit=True), dict(rewrite_hit=True),
                        dict(compile_us=0), dict(samples=[]), dict(samples=[[1] * 8]),
                        dict(samples=[[1] * (len(METRICS) - 2)]),
                        dict(samples=[[1] * (len(METRICS) - 2) + [0, 1]]),
                        dict(samples=[[1] * (len(METRICS) - 1) + [0]]),
                        dict(samples=[[1, 1, 3, 2] + [1] * (len(METRICS) - 4)])):
            with self.assertRaises(ValueError):
                validate({**data, **changes}, 1, "compute", False)
        with self.assertRaises(ValueError):
            validate(data, 1, "compute", True)
        self.assertEqual(validate(data["samples"], 1, None, False)["samples"], data["samples"])

    def test_transfer_directions_are_distinct_from_guest_file_io(self):
        row = [1] * len(METRICS)
        row[-2:] = [42, 17]
        data = summarize([dict(samples=[row], peak_rss_bytes=1, cpu_seconds=1, seconds=1)])
        self.assertEqual(data["file_us"]["p50"], 1)
        self.assertEqual(data["upload_us"]["p50"], 42)
        self.assertEqual(data["download_us"]["p50"], 17)

    def test_reject_missing_measurements(self):
        self.data["cellule"]["observations"] = 39
        with self.assertRaisesRegex(ValueError, "unequal"):
            relative_to_reference(self.data)

    def test_reject_zero_reference(self):
        self.data["wasmkernel"]["shell_loop_us"]["p50"] = 0
        with self.assertRaisesRegex(ValueError, "invalid timing"):
            relative_to_reference(self.data)
