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

    def test_wheel_budget_only_applies_to_the_isolated_install(self):
        suite = applications.SUITES[0]
        cases = [*suite.cases, *reversed(suite.cases)]
        expected = [120 if case.name == "pip-wheel" else 60 for case in cases]
        with tempfile.TemporaryDirectory() as tmp, patch.object(subprocess, "check_output") as launch:
            launch.side_effect = [
                json.dumps([dict(id=1, exit_code=case.status, stdout=case.stdout, stderr=case.stderr)])
                for case in cases
            ]
            applications.exercise("example", "kernel", "disk", "sha", Path(tmp))
            report = json.loads((Path(tmp) / "python.json").read_text())
            self.assertEqual([row["guest_seconds"] for row in report["measurements"]], expected)
            self.assertEqual([int(call.kwargs["env"]["CELLULE_UNKERNEL_OCI_SECONDS"])
                              for call in launch.call_args_list], expected)
            self.assertTrue(all(call.kwargs["timeout"] == 240 for call in launch.call_args_list))

    def test_overlap_excludes_host_startup_and_rejects_impossible_timings(self):
        report = batch()
        self.assertEqual(native.overlap_us(report, 70, 100), 10)
        for elapsed, wall in [(60, 100), (50, 100), (101, 100), (32, 35), (True, 40)]:
            with self.subTest(elapsed=elapsed, wall=wall), self.assertRaises(ValueError):
                native.overlap_us(report, elapsed, wall)

    def test_restores_require_reuse_after_first_guest_and_enforce_limits(self):
        def execute(directory, args):
            self.assertTrue(directory.is_dir())
            profile = args[5]
            enabled = profile == "restore-jit-cache"
            rows = [dict(installed=3, reused=1, cache_hits=int(enabled and i > 0),
                         startup_us=10, elapsed_us=30 + i, compile_ns=900) for i in range(3)]
            return dict(profile=profile, compiler_threads=4, cache_hit=False, rewrite_hit=False,
                        jit=dict(installed=9, reused=3, cache_hits=2 if enabled else 0,
                                 cache_bytes=8000 if enabled else 0, peak_vm_bytes=9000,
                                 binding_limit=0, exhausted=0, rejected=0, compile_ns=2800), restores=rows)

        with tempfile.TemporaryDirectory() as tmp, patch.object(native.compare, "execute", execute):
            native.restore_performance("bin", "kernel", Path(tmp), rounds=3)
            results = json.loads((Path(tmp) / "restores.json").read_text())
        off, on = "restore-jit", "restore-jit-cache"
        self.assertEqual([r["run"]["profile"] for r in results], [off, on, on, off])
        self.assertEqual(results[1]["summary"]["subsequent"]["elapsed_us"]["p50"], 31)
        run = results[1]["run"]
        for key, value in (("exhausted", 1), ("cache_bytes", (8 << 20) + 1),
                           ("peak_vm_bytes", (16 << 20) + 1), ("installed", 8)):
            with self.subTest(key=key), self.assertRaises(ValueError):
                native.restore_summary(dict(run, jit={**run["jit"], key: value}), on, 3)
        for row in run["restores"][1:]:
            row["cache_hits"] = 0
        run["restores"][0]["cache_hits"] = 2
        with self.assertRaises(ValueError):
            native.restore_summary(run, on, 3)
        with self.assertRaises(ValueError):
            native.restore_summary(dict(run, profile=off), off, 3)

    def test_performance_checks_both_cache_states_and_requires_startup(self):
        with tempfile.TemporaryDirectory() as directory, \
                patch.object(native.compare, "measure") as measure, \
                patch.object(native.compare, "summarize", return_value={"observations": 120}):
            root = Path(directory)
            measure.return_value = {}
            with self.assertRaisesRegex(ValueError, "startup"):
                native.performance("host", "kernel", root)
            self.assertFalse((root / "performance.json").exists())
            measure.reset_mock()
            measure.return_value = {"prepared_startup_us": [3] * 60}
            native.performance("host", "kernel", root)
            cold, warm = measure.call_args_list
            self.assertFalse(cold.kwargs["hit"])
            self.assertTrue(warm.kwargs["hit"])
            self.assertEqual(cold.kwargs["cache"], warm.kwargs["cache"])
            self.assertNotEqual(cold.args[2], warm.args[2])
            self.assertEqual(cold.args[3:], (60, 1, "parallel-cached-jit"))
            report = json.loads((root / "performance.json").read_text())
            self.assertEqual(len(report["runs"]), 2)
            self.assertEqual(report["summary"]["observations"], 120)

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
        summary = {"sustained_shell": {"calls_per_second": 20}, "jit_cost": {"compile_ns": 900},
                   "file_us": {"p95": 32},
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
            self.assertEqual(report["rounds"], 60)
            self.assertTrue(all(call.args[3] == 60 for call in measure.call_args_list))
            measure.reset_mock()
            faster = dict(summary, file_us={"p95": 24}, jit_cost={"compile_ns": 720})
            with patch.object(native.compare, "summarize", side_effect=[summary, faster] * 5):
                native.paired_performance("b", "a", "kernel", out, 100)
            report = json.loads((out / "paired.json").read_text())
            self.assertEqual(report["rounds"], 100)
            self.assertTrue(all(call.args[3] == 100 for call in measure.call_args_list))
            for ratio in [report["candidate_over_baseline"], *report["pair_ratios"]]:
                self.assertEqual(ratio["file_us"], 0.75)
                self.assertEqual(ratio["compile_ns"], 0.8)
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

    def test_stage_pair_reverses_profiles_and_keeps_each_tail(self):
        counts = (1, 3, 4, 16, 32)
        samples = [dict(round=r, reverse=rev, files=n, elapsed_us=1+r)
                   for r in range(20) for rev in (False, True)
                   for n in (counts[::-1] if rev else counts)]

        def report(profile, cached):
            scale = 2 if profile == "portable" else 1
            return json.dumps(dict(profile=profile, cache_hit=cached, load_us=100, bytes=65536,
                                   samples=[dict(s, elapsed_us=s["elapsed_us"] * scale) for s in samples]))

        profiles = ("portable", "compute")
        with tempfile.TemporaryDirectory() as tmp, patch.object(subprocess, "check_output") as launch:
            output = Path(tmp)
            order = [*profiles, *reversed(profiles)]
            launch.side_effect = [report(p, i >= 2) for i, p in enumerate(order)]
            native.staging("example", "kernel", output)
            rows = json.loads((output / "p95.json").read_text())
            self.assertEqual([r["first"] for r in rows], [p for p in profiles for _ in range(10)])
            self.assertTrue(all(r["portable_us"] == 38 and r["compute_us"] == 19 for r in rows))
            self.assertEqual([c.kwargs["env"]["CELLULE_UNKERNEL_FILE_PROFILE"]
                              for c in launch.call_args_list], order)
            for profile, cached in [("compute", False), ("portable", True)]:
                launch.side_effect = [report(profile, cached)]
                with self.assertRaisesRegex(ValueError, "profile or compiler cache"):
                    native.staging("example", "kernel", output)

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

    def test_unrestricted_rounds_inherit_scheduling_and_resume_the_same_workspace(self):
        cycles = []
        builds = []

        def launch(argv, **kwargs):
            self.assertEqual(argv[0], "example")
            if argv[1] == "oci":
                builds.append(argv[3])
                return json.dumps(dict(records=[], invocation_us=600))
            cpu, start, count = map(int, argv[-3:])
            cycles.append((cpu, argv[3], start, count))
            return json.dumps(batch(cpu, start, count))

        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(native.os, "sched_getaffinity", create=True, return_value={6, 2}), \
                patch.object(native, "run_on", side_effect=AssertionError("unexpected affinity change")), \
                patch.object(subprocess, "check_output", side_effect=launch), \
                patch.object(applications, "check") as check, patch("builtins.print"), \
                patch.object(native.time, "monotonic_ns", side_effect=[0, 1_000_000] * 10):
            output = Path(tmp)
            native.mixed("example", "kernel", "disk", "digest", output, unrestricted=True)
            self.assertEqual(len(set(builds)), 11)
            self.assertEqual(check.call_count, 11)
            self.assertEqual(len(cycles), 30)
            for cpu in (8, 16):
                self.assertEqual(len({path for c, path, _, _ in cycles if c == cpu}), 1)
                self.assertEqual([(start, n) for c, _, start, n in cycles if c == cpu],
                                 [(i * 35 + offset, n) for i in range(5)
                                  for offset, n in [(0, 2), (2, 32), (34, 1)]])
                for i in range(5):
                    row = json.loads((output / f"mixed-{cpu}-{i}.json").read_text())
                    self.assertTrue(row["unrestricted"])
                    self.assertEqual(row["scheduling"], "unrestricted")
                    self.assertEqual(row["checkpoint_cpus"], [2, 6])
                    self.assertEqual(row["reopened"], batch(cpu, i * 35 + 34, 1))
                    self.assertEqual(row["build_nice_increment"], 0)
                    self.assertEqual(row["build_cpus"], [2, 6])
                    self.assertEqual(row["minimum_overlap_us"], 240)
                    self.assertEqual(row["reopened"]["after_rollback"], 35 * (i + 1))

    def test_unrestricted_linux_still_requires_two_available_cpus(self):
        with patch.object(native.os, "sched_getaffinity", create=True, return_value={2}), \
                self.assertRaisesRegex(ValueError, "at least two"):
            native.mixed("example", "kernel", "disk", "digest", None, unrestricted=True)

    def test_unrestricted_checkpoint_timeout_ends_campaign_without_replay(self):
        calls = []

        def launch(argv, **kwargs):
            if argv[1] == "oci":
                return json.dumps(dict(records=[], invocation_us=600))
            cpu, start, count = map(int, argv[-3:])
            calls.append((cpu, start, count))
            if start == 2:
                raise subprocess.TimeoutExpired("cycle", 20)
            return json.dumps(batch(cpu, start, count))

        with tempfile.TemporaryDirectory() as tmp, \
                patch.object(native.os, "sched_getaffinity", create=True, return_value={0, 1}), \
                patch.object(subprocess, "check_output", side_effect=launch), patch.object(applications, "check"):
            with self.assertRaises(subprocess.TimeoutExpired):
                native.mixed("example", "kernel", "disk", "digest", Path(tmp), unrestricted=True)
            self.assertEqual(calls, [(8, 0, 2), (8, 2, 32)])
            self.assertEqual(list(Path(tmp).iterdir()), [])
