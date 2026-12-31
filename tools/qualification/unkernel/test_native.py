# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Negative controls for native qualification. No external fixtures required."""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from tools.qualification.unkernel import applications, native, soak


def batch(cpus=2, start=0, count=2):
    return dict(cpus=cpus, start=start, after_rollback=start + count, samples=[
        dict(generation=start + i + 1, elapsed_us=20, capture_us=12, publish_us=3, sealed_bytes=64)
        for i in range(count)
    ])


class Native(unittest.TestCase):
    @patch("platform.system", return_value="Linux")
    @patch("platform.machine", return_value="aarch64")
    def test_linux_host_and_executable_must_agree(self, machine, system):
        with tempfile.TemporaryDirectory() as tmp:
            binary = Path(tmp) / "example"
            header = bytearray(64)
            header[:7] = b"\x7fELF\x02\x01\x01"
            for arch, code in (("aarch64", 183), ("x86_64", 62)):
                machine.return_value = arch
                header[18:20] = code.to_bytes(2, "little")
                binary.write_bytes(header)
                soak.require_native(binary, arch)
                other = "aarch64" if arch == "x86_64" else "x86_64"
                with self.assertRaisesRegex(ValueError, "host"):
                    soak.require_native(binary, other)
                machine.return_value = other
                with self.assertRaisesRegex(ValueError, "ELF64"):
                    soak.require_native(binary, other)
            system.return_value = "Darwin"
            with self.assertRaisesRegex(ValueError, "host"):
                soak.require_native(binary, "aarch64")
            system.return_value = "Linux"
            binary.write_bytes(header[:20])
            with self.assertRaisesRegex(ValueError, "ELF64"):
                soak.require_native(binary, "aarch64")

    def test_validate_every_publication_and_rollback(self):
        native.check_batch(batch(), 2, 0, 2)
        for change in (dict(cpus=8), dict(start=False), dict(after_rollback=3), dict(samples=[])):
            with self.subTest(change=change), self.assertRaises(ValueError):
                native.check_batch({**batch(), **change}, 2, 0, 2)
        for change in (dict(generation=1), dict(elapsed_us=14), dict(capture_us=-1),
                       dict(sealed_bytes=False), dict(sealed_bytes=0)):
            report = batch()
            report["samples"][1].update(change)
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, "generation 2"):
                native.check_batch(report, 2, 0, 2)

    def test_restart_continues_with_same_store_and_key(self):
        calls = []

        def launch(argv, **kwargs):
            binary, workspace, cycle, store, key, cpus, start, count = argv
            calls.append((store, key.read_bytes(), int(cpus), int(start), int(count)))
            return json.dumps(batch(int(cpus), int(start), int(count)))

        with tempfile.TemporaryDirectory() as tmp, patch.object(subprocess, "check_output", launch):
            output = Path(tmp)
            native.checkpoints("example", output, 5)
            self.assertEqual(json.loads((output / "summary.json").read_text())["verified_checkpoints"], 15)
            self.assertEqual(len(set(call[0] for call in calls)), 3)
            self.assertEqual(len(set(call[1] for call in calls)), 1)
            self.assertEqual([call[2:] for call in calls],
                             [(cpu, start, count) for cpu in (2, 8, 16) for start, count in ((0, 2), (2, 2), (4, 1))])
            self.assertEqual(len(list(output.iterdir())), 10)

    def test_ten_thousand_includes_partial_last_batches(self):
        calls = []

        def launch(argv, **kwargs):
            cpu, start, count = map(int, argv[-3:])
            calls.append((cpu, start, count))
            return json.dumps(batch(cpu, start, count))

        with tempfile.TemporaryDirectory() as tmp, patch.object(subprocess, "check_output", launch), patch("builtins.print"):
            output = Path(tmp)
            native.checkpoints("example", output, None, 10000)
            summary = json.loads((output / "summary.json").read_text())
            self.assertEqual(summary["commits_by_cpu"], {"2": 3334, "8": 3333, "16": 3333})
            self.assertEqual(summary["verified_checkpoints"], 10000)
            self.assertEqual(summary["verified_rollbacks"], 102)
            self.assertEqual(summary["host_restarts"], 99)
            for cpu in (2, 8, 16):
                generations = [i for c, start, count in calls if c == cpu for i in range(start, start + count)]
                self.assertEqual(generations, list(range(3334 if cpu == 2 else 3333)))
            self.assertTrue(all(1 <= count <= 100 for _, _, count in calls))

    def test_reject_mixed_or_unbounded_commit_counts(self):
        for args in ((1, None), (10001, None), (20, 60), (None, 5), (None, 30001)):
            with self.subTest(args=args), self.assertRaises(ValueError):
                native.allocation(*args)

    def test_application_images_and_entrypoints(self):
        names = set()
        for suite in applications.SUITES:
            self.assertRegex(suite.image, r"@sha256:[0-9a-f]{64}$")
            for case in suite.cases:
                self.assertNotIn(case.name, names)
                names.add(case.name)
                argv = applications.launch(suite, case)
                self.assertIn(applications.SETUP, " ".join(argv))
                if suite.name == "git":
                    self.assertEqual((argv[0], argv[-1]), ("-c", "compat"))
                else:
                    self.assertEqual(argv[:2], ["/bin/sh", "-ec"])
        self.assertTrue({"git-history", "git-release", "pip-wheel", "node-io",
                         "npm-build", "npm-ci-test"}.issubset(names))

    def test_failed_save_is_not_retried_or_counted(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(subprocess, "check_output") as launch:
            launch.side_effect = subprocess.TimeoutExpired("example", 1)
            with self.assertRaises(subprocess.TimeoutExpired):
                native.checkpoints("example", Path(tmp), 20)
            self.assertEqual(launch.call_count, 1)
            self.assertEqual(list(Path(tmp).iterdir()), [])

    def test_exact_oci_result_including_expected_failure(self):
        case = next(c for c in applications.CASES if c.name == "failure-status")
        row = dict(id=1, exit_code=23, stdout="partial\n", stderr="rejected\n")
        applications.check(case, [row])
        for records in ([], [row, row], [{**row, "id": True}], [{**row, "exit_code": 0}],
                        [{**row, "stderr": ""}], [{**row, "stdout": "partial"}]):
            with self.subTest(records=records), self.assertRaises(ValueError):
                applications.check(case, records)

    def test_guest_failure_midway_keeps_partial_evidence(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(subprocess, "check_output") as launch:
            first = applications.CASES[0]
            launch.side_effect = [
                json.dumps([dict(id=1, exit_code=0, stdout=first.stdout, stderr="")]),
                subprocess.TimeoutExpired("example", 1),
            ]
            output = Path(tmp)
            with self.assertRaisesRegex(RuntimeError, "application failed"):
                applications.exercise("example", "kernel", "disk", "sha", output)
            result = json.loads((output / "python.json").read_text())
            self.assertFalse(result["complete"])
            self.assertEqual(len(result["measurements"]), 1)

    def test_overlap_excludes_host_startup_and_rejects_impossible_timings(self):
        report = batch()
        self.assertEqual(native.overlap_us(report, 70, 100), 10)
        for elapsed, wall in [(60, 100), (50, 100), (101, 100), (32, 35), (True, 40)]:
            with self.subTest(elapsed=elapsed, wall=wall), self.assertRaises(ValueError):
                native.overlap_us(report, elapsed, wall)

    def test_performance_checks_both_cache_states_and_requires_startup(self):
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(native.compare, "measure") as measure, \
                patch.object(native.compare, "summarize", return_value={"observations": 40}):
            root = Path(directory)
            measure.return_value = {}
            with self.assertRaisesRegex(ValueError, "startup"):
                native.performance("host", "kernel", root)
            self.assertFalse((root / "performance.json").exists())
            measure.reset_mock()
            measure.return_value = {"prepared_startup_us": [3] * 20}
            native.performance("host", "kernel", root)
            cold, warm = measure.call_args_list
            self.assertFalse(cold.kwargs["hit"])
            self.assertTrue(warm.kwargs["hit"])
            self.assertEqual(cold.kwargs["cache"], warm.kwargs["cache"])
            self.assertNotEqual(cold.args[2], warm.args[2])
            self.assertEqual(cold.args[3:], (20, 1, "parallel-cached-jit"))
            report = json.loads((root / "performance.json").read_text())
            self.assertEqual(len(report["runs"]), 2)
            self.assertEqual(report["summary"]["observations"], 40)

    def test_guest_ninep_rejects_missing_case_bad_order_and_invalid_timing(self):
        rows = [dict(round=r, reverse=rev, files=n, case=op, elapsed_us=10+r)
                for r in range(20) for rev in (False, True)
                for n in ((96, 16, 1) if rev else (1, 16, 96)) for op in ("metadata", "read", "write")]
        report = dict(bytes=65536, samples=rows)
        summary = native.ninep_summary(report, 20)
        self.assertEqual(len(summary), 18)
        self.assertEqual(summary[-1]["us"]["p95"], 28)
        for bad in (rows[:-1], rows[::-1], [dict(rows[0], elapsed_us=False), *rows[1:]],
                    [dict(rows[0], case="read"), *rows[1:]]):
            with self.assertRaisesRegex(ValueError, "invalid 9P"):
                native.ninep_summary(dict(report, samples=bad), 20)

    @patch.object(native.os, "sched_getaffinity", create=True, return_value={0, 1})
    def test_native_pairs_have_distinct_process_directories_and_both_orders(self, affinity):
        summary = {"sustained_shell": {"calls_per_second": 20},
                   **{k: {"p95": 30} for k in ("prepared_startup_us", "reopen_read_save_us", "fork_write_save_us")}}
        with tempfile.TemporaryDirectory() as tmp, patch.object(native, "digest", side_effect=str), \
                patch.object(native.compare, "summarize", return_value=summary), \
                patch.object(native.compare, "measure", return_value={
                    "prepared_startup_us": [3] * 60, "samples": [[0, 0, 0, 40, 50], [0, 0, 0, 42, 60]],
                    "publications": [{name: dict(capture_us=1, seal_us=2, publish_us=t, sync_us=3)
                                      for name in ("fork", "reopen")} for t in (3, 20)],
                }) as measure:
            out = Path(tmp)
            with self.assertRaisesRegex(ValueError, "identical"):
                native.paired_performance("a", "a", "kernel", out)
            native.paired_performance("b", "a", "kernel", out)
            self.assertEqual([c.args[0] for c in measure.call_args_list], list("abbabaab"))
            self.assertEqual(len(set(c.args[2] for c in measure.call_args_list)), 8)
            report = json.loads((out / "paired.json").read_text())
            self.assertEqual(report["candidate_over_baseline"]["sustained_calls"], 1)
            self.assertEqual(report["pair_ratios"], [report["candidate_over_baseline"]] * 4)
            detail = report["publication_timings"]["candidate"]
            self.assertEqual(detail["fork"]["publish_us"]["p95"], 20)
            self.assertEqual(detail["reopen"]["outside_save_us"]["p95"], 41)
            affinity.side_effect = [{0}, {1}]
            with self.assertRaisesRegex(ValueError, "assignment"):
                native.paired_performance("b", "a", "kernel", out)

    def test_cold_stage_orders_samples_and_percentiles(self):
        counts = (1, 3, 4, 16, 32)
        samples = [dict(round=r, reverse=rev, files=n, elapsed_us=1+r)
                   for r in range(20) for rev in (False, True)
                   for n in (counts[::-1] if rev else counts)]
        report = dict(bytes=65536, samples=samples)
        summary = native.stage_summary(report, 20)
        self.assertEqual(len(summary), 10)
        self.assertTrue(all(row["p50_us"] == 10 and row["p95_us"] == 19 for row in summary))
        for edit in (dict(elapsed_us=0), dict(files=True), dict(reverse=0), dict(round=1)):
            with self.subTest(edit=edit), self.assertRaises(ValueError):
                native.stage_summary(dict(report, samples=[{**samples[0], **edit}, *samples[1:]]), 20)
        with self.assertRaises(ValueError):
            native.stage_summary(dict(report, samples=samples[:-1]), 20)

    def test_unrestricted_mixed_preserves_scheduling_and_checks_reopen(self):
        def execute(command, **kwargs):
            self.assertEqual(command[0], "host")
            if command[1] == "oci":
                return json.dumps(dict(invocation_us=400, records=[]))
            return json.dumps(batch(*map(int, command[-3:])))

        with tempfile.TemporaryDirectory() as directory, patch.object(native, "time") as clock, \
                patch.object(native, "run_on", side_effect=AssertionError("unexpected affinity change")), \
                patch.object(subprocess, "check_output", side_effect=execute) as run, \
                patch.object(applications, "check") as check:
            clock.monotonic_ns.side_effect = [0, 700000, 1000000, 1700000]
            root = Path(directory)
            native.mixed("host", "kernel", "disk", "digest", root, unrestricted=True)
            self.assertEqual(run.call_count, 9)
            self.assertEqual(check.call_count, 3)
            for cpus in (8, 16):
                result = json.loads((root / f"mixed-{cpus}.json").read_text())
                self.assertEqual(result["scheduling"], "unrestricted")
                self.assertEqual(result["build_nice_increment"], 0)
                self.assertIsNone(result["build_cpus"])
                self.assertIsNone(result["checkpoint_cpus"])
                self.assertEqual(result["minimum_overlap_us"], 340)
                self.assertEqual(result["reopened"], batch(cpus, 34, 1))

    def test_mixed_keeps_all_allowed_cpus_for_checkpoints(self):
        self.assertEqual(native.cpu_sets({7, 3, 10}), ([3], [3, 7, 10]))
        self.assertEqual(native.cpu_sets({7, 3}), ([3], [3, 7]))
        with self.assertRaises(ValueError):
            native.cpu_sets({3})

    def test_mixed_restores_thread_affinity_after_timeout_without_retry(self):
        with patch.object(native.os, "sched_getaffinity", create=True, side_effect=[{2, 5}, {5}]), \
                patch.object(native.os, "sched_setaffinity", create=True) as pin, \
                patch.object(subprocess, "check_output", side_effect=subprocess.TimeoutExpired("cycle", 1)) as run:
            with self.assertRaises(subprocess.TimeoutExpired):
                native.run_on([5], ["cycle"], timeout=1)
            run.assert_called_once_with(["cycle"], timeout=1)
            self.assertEqual([call.args for call in pin.call_args_list], [(0, [5]), (0, {2, 5})])
