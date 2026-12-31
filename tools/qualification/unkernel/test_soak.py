# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Exercise the resident day gate without simulating passing hardware runs."""

import unittest

from tools.qualification.unkernel.soak import MINUTE, MIB, verify


class Endurance(unittest.TestCase):
    def setUp(self):
        samples = [dict(cycle=i, elapsed_us=i * MINUTE, rss_bytes=100 * MIB)
                   for i in range(1, 1441)]
        self.history = dict(elapsed_us=1440 * MINUTE, cycles=1440, samples=samples,
                            verified_roundtrips=8 * 1440, payload_bytes=65536 + 17,
                            first_settled_rss=100 * MIB, last_settled_rss=100 * MIB,
                            max_settled_rss=200 * MIB)
        usage = dict(guests=0, vcpus=0, memory_bytes=0, checkpoint_bytes=0,
                     cpu_interruptions=0, refusals=0, peak_checkpoint_bytes=MIB,
                     sampled_cpu_ns=1)
        self.report = dict(soak=self.history, governor=usage, cache_hit=True, rewrite_hit=True,
                           cells=4, rounds=3, warm_per_round=10,
                           results=dict(prepared=dict(verified_roundtrips=8, startup_us=dict(n=12)),
                                        warm=dict(provider_us=dict(n=120))))

    def test_day_checks_settled_rss_before_trim(self):
        self.assertTrue(verify(self.report, 86400, 64)["passed"])
        for point in self.history["samples"][-60:]:
            point["rss_bytes"] += 65 * MIB
        self.history["last_settled_rss"] = 165 * MIB
        self.assertFalse(verify(self.report, 86400, 64)["passed"])

    def test_sustained_midrun_growth_cannot_hide_behind_final_recovery(self):
        for point in self.history["samples"][719:779]:
            point["rss_bytes"] += 65 * MIB
        result = verify(self.report, 86400, 64)
        self.assertEqual(result["growth_mib"], 0)
        self.assertEqual(result["worst_growth_mib"], 65)
        self.assertFalse(result["passed"])

    def test_short_run_excludes_warmup_and_tolerates_one_peak(self):
        self.history.update(cycles=15, elapsed_us=15 * MINUTE, verified_roundtrips=120)
        self.history["samples"] = self.history["samples"][:15]
        for point in self.history["samples"][1:3]:
            point["rss_bytes"] += 90 * MIB
        self.history["samples"][10]["rss_bytes"] += 90 * MIB
        self.assertTrue(verify(self.report, 900, 64)["passed"])
        for point in self.history["samples"][7:11]:
            point["rss_bytes"] = 164 * MIB
        self.assertTrue(verify(self.report, 900, 64)["passed"])
        for point in self.history["samples"][7:11]:
            point["rss_bytes"] += 1
        self.assertFalse(verify(self.report, 900, 64)["passed"])

    def test_two_hours_requires_continuous_samples_and_checks_rolling_half_hours(self):
        self.history.update(cycles=120, elapsed_us=120 * MINUTE, verified_roundtrips=960)
        self.history["samples"] = self.history["samples"][:120]
        with self.assertRaisesRegex(ValueError, "incomplete resident run"):
            verify(self.report, 7201, 64)
        self.assertTrue(verify(self.report, 7200, 64)["passed"])
        for point in self.history["samples"][59:89]:
            point["rss_bytes"] += 65 * MIB
        result = verify(self.report, 7200, 64)
        self.assertEqual(result["window_us"], 30 * MINUTE)
        self.assertEqual(result["growth_mib"], 0)
        self.assertFalse(result["passed"])
        del self.history["samples"][60:63]
        with self.assertRaisesRegex(ValueError, "interrupted sampling"):
            verify(self.report, 7200, 64)

    def test_reject_non_integer_measurements(self):
        for key, value in (("cycle", True), ("rss_bytes", float("nan")), ("elapsed_us", 61.5 * MINUTE)):
            samples = self.history["samples"].copy()
            samples[60] = {**samples[60], key: value}
            with self.subTest(key=key), self.assertRaisesRegex(ValueError, "sampling history"):
                verify(dict(self.report, soak=dict(self.history, samples=samples)), 86400, 64)

    def test_invalid_endpoint(self):
        self.history["samples"][-1] = None
        with self.assertRaisesRegex(ValueError, "sampling history"):
            verify(self.report, 86400, 64)

    def test_reject_short_run_and_discontinuous_samples(self):
        with self.assertRaisesRegex(ValueError, "incomplete resident run"):
            verify(self.report, 86401, 64)
        del self.history["samples"][60:63]
        with self.assertRaisesRegex(ValueError, "interrupted sampling"):
            verify(self.report, 86400, 64)

    def test_reject_retained_pages(self):
        self.report["governor"]["checkpoint_bytes"] = 1
        with self.assertRaisesRegex(ValueError, "unreleased"):
            verify(self.report, 86400, 64)

    def test_require_every_sibling_round_trip(self):
        self.history["verified_roundtrips"] -= 1
        with self.assertRaisesRegex(ValueError, "incomplete binary round trips"):
            verify(self.report, 86400, 64)
        self.history["verified_roundtrips"] += 1
        self.history["payload_bytes"] = 65536
        with self.assertRaisesRegex(ValueError, "incomplete binary round trips"):
            verify(self.report, 86400, 64)
