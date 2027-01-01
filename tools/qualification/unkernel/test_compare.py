# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Check ratios independently of runner capacity and benchmark noise."""

import json
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest.mock import patch

from tools.qualification.unkernel import compare
from tools.qualification.unkernel.compare import (
    BASE_KERNEL, JIT_OPERATIONS, METRICS, paired, relative_to_reference, repeatability, shared_files,
    summarize, validate,
)


def measurements(scale):
    samples = [[scale * i] * len(METRICS) for i in range(1, 41)]
    return summarize([dict(samples=samples, peak_rss_bytes=scale << 20, cpu_seconds=scale, seconds=scale + 1)])


def publications():
    write = dict(incremental=True, sealed_bytes=100, read_bytes=4096, reused_bytes=8192,
                 capture_us=0, seal_us=1, publish_us=0, sync_us=0)
    return [dict(fork=write, reopen=dict(write, incremental=False, sealed_bytes=2 << 20))]


class Paired(unittest.TestCase):
    def test_shell_latency_keeps_cold_calls_and_splits_out_compilation(self):
        def process(calls):
            rows = []
            activity = {op: [[0, 0, 0]] * len(calls) for op in JIT_OPERATIONS}
            activity["shell"] = []
            for duration, counters in calls:
                row = [1] * len(METRICS)
                row[METRICS.index("shell_loop_us")] = duration
                rows.append(row)
                activity["shell"].append(counters)
            return dict(samples=rows, jit_activity=activity, jit=dict(source_bytes=64, compile_ns=200, reused=0,
                        peak_vm_bytes=64, native_bytes=64, installed=1, rebound=0, exhausted=0),
                        seconds=1, cpu_seconds=1, peak_rss_bytes=1)

        # A rebind is not a compile. An install with a zero clock delta or
        # a timed failed attempt must not enter the no-compilation group.
        first = process([(70, [1, 1, 100]), (30, [0, 3, 0]), (10, [0, 0, 0])])
        second = process([(90, [1, 0, 0]), (80, [0, 0, 100])])
        first["samples"][1][METRICS.index("file_us")] = 42
        first["jit_activity"]["file"][1] = [1, 0, 12]
        second["samples"][0][METRICS.index("gzip_roundtrip_us")] = 63
        second["jit_activity"]["gzip"][0] = [1, 0, 24]
        summary = summarize([first, second])
        self.assertEqual(summary["jit_file"]["with_compilation_us"], dict(observations=1, p50=42, p95=42, p99=42))
        self.assertEqual(summary["jit_gzip"]["with_compilation_us"], dict(observations=1, p50=63, p95=63, p99=63))
        self.assertEqual(summary["jit_gzip"]["compile_ns_when_active"]["p95"], 24)
        self.assertEqual(summary["jit_file"]["without_compilation_us"]["observations"], 4)
        self.assertEqual(summary["shell_loop_us"], dict(p50=70, p95=90, p99=90))
        self.assertAlmostEqual(summary["shell_calls_per_second"], 5_000_000 / 280)
        self.assertEqual(summary["sustained_shell"], dict(
            observations=2, calls_per_second=2_000_000 / 90, p50=10, p95=80, p99=80))
        self.assertEqual(summarize([process([(0, [0, 0, 0])])])["sustained_shell"], dict(observations=0))
        self.assertEqual(summarize([second, first])["sustained_shell"], summary["sustained_shell"])
        self.assertAlmostEqual(measurements(1)["shell_calls_per_second"], 40_000_000 / 820)
        self.assertEqual(summary["jit_shell"]["without_compilation_us"],
                         dict(observations=2, p50=10, p95=30, p99=30))
        self.assertEqual(summary["jit_shell"]["with_compilation_us"],
                         dict(observations=3, p50=80, p95=90, p99=90))
        self.assertEqual(summary["jit_shell"]["compile_ns_when_active"], dict(p50=100, p95=100, p99=100))
        self.assertEqual(summarize([second])["jit_shell"]["without_compilation_us"],
                         dict(observations=0))
        self.assertNotIn("jit_shell", measurements(1))

    def test_matched_alpine_pins_both_inputs_and_checks_each_boot(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            kernel = root / "kernel"
            disk = root / "alpine.erofs"
            kernel.write_bytes(b"upstream")
            disk.write_bytes(b"Alpine")
            original = root / "SHA256SUMS"
            original.write_text("production fixture")
            image_hash = compare.digest(disk)
            kernel_hash = compare.digest(kernel)

            def run(directory, args):
                self.assertEqual(args[1], root / "matched")
                self.assertEqual(args[2:5], [directory, "1", "1"])
                data = dict(guest=compare.ALPINE_PROBE, transfer_bytes=65553, samples=[[10] * len(METRICS)])
                if args[0] == "host":
                    self.assertEqual(args[5:], ["matched", directory / "cache"])
                    data.update(profile="matched", cache_hit=False, rewrite_hit=False,
                                compile_us=100, publications=publications())
                else:
                    self.assertEqual(args[5:], ["65553", "matched"])
                    data["save_admission_waits"] = 0
                return data

            with (patch.object(compare, "BASE_KERNEL", kernel_hash),
                  patch.dict(compare.DIGESTS, {"alpine.erofs": image_hash}),
                  patch.object(compare, "execute", side_effect=run) as execute):
                paired("host", kernel, ("peer", root), root, 1, 1, matched=True)
                self.assertEqual([c.args[1][0] for c in execute.call_args_list], ["host", "peer", "peer", "host"])
                self.assertEqual(len({c.args[0] for c in execute.call_args_list}), 4)
                self.assertEqual(original.read_text(), "production fixture")
                self.assertEqual((root / "matched/SHA256SUMS").read_text(),
                                 f"{kernel_hash}  smp.wasm\n{image_hash}  alpine.erofs\n")
                for path in (kernel, disk):
                    old = path.read_bytes()
                    path.write_bytes(b"changed")
                    with self.assertRaisesRegex(ValueError, "digest"):
                        compare.matched_fixture(kernel, root, root / ("bad-" + path.name))
                    path.write_bytes(old)

    def test_matched_jit_keeps_alpine_probe_and_peer_control_in_both_orders(self):
        with (tempfile.TemporaryDirectory() as tmp,
              patch.object(compare, "matched_fixture", return_value="verified") as fixture,
              patch.object(compare, "measure", return_value={}) as run):
            root = Path(tmp)
            runs = paired("host", "kernel", ("peer", "set"), root, 20, 1, matched_jit=True)
            fixture.assert_called_once_with("kernel", "set", root / "matched")
            self.assertEqual(list(runs), ["matched-jit", "wasmkernel"])
            order = [("host", "matched-jit"), ("peer", None)]
            self.assertEqual([(c.args[0], c.args[5]) for c in run.call_args_list], order + order[::-1])
            for i, call in enumerate(run.call_args_list):
                self.assertEqual(call.args[1:5], ("verified", root / str(i), 20, 1))
                self.assertEqual(call.kwargs, dict(transfer_bytes=65553, matched=True))
            for opts in (dict(cpus=2), dict(cpus=1, matched=True), dict(cpus=1, extended=True)):
                with self.assertRaisesRegex(ValueError, "matched Alpine"):
                    paired("host", "kernel", ("peer", "set"), root, 1, matched_jit=True, **opts)

    def test_matched_alpine_refuses_wrong_uid_or_image_and_mixed_profiles(self):
        for opts in (dict(cpus=2), dict(cpus=1, extended=True), dict(cpus=1, native_transfer_bytes=1)):
            with self.assertRaisesRegex(ValueError, "matched Alpine"):
                paired("host", "kernel", ("peer", "set"), Path("unused"), 1, matched=True, **opts)
        for profile in ("matched", "matched-jit", None):
            for guest in ("", compare.ALPINE_PROBE.replace("\n0\n", "\n1000\n"), compare.ALPINE_PROBE[:-3]):
                with (tempfile.TemporaryDirectory() as tmp,
                      patch.object(compare, "execute", return_value={"guest": guest}),
                      self.assertRaisesRegex(ValueError, "BusyBox")):
                    compare.measure("binary", "set", Path(tmp) / "work", 1, 1, profile, matched=True)

    def setUp(self):
        self.data = dict(cellule=measurements(4), optimized=measurements(1),
                         compute=measurements(3), wasmkernel=measurements(2))

    def test_pipe_pair_times_only_echo_on_fresh_matched_guests(self):
        sample = dict(samples=[[3, 7, 8], [7, 7, 9]], profile="pipe", transfer_bytes=1 << 20,
                      guest=compare.ALPINE_PROBE, seconds=3, cpu_seconds=2, peak_rss_bytes=2**20)
        host = dict(sample, cache_hit=False, rewrite_hit=False, compile_us=100)
        with (tempfile.TemporaryDirectory() as tmp,
              patch.object(compare, "matched_fixture", return_value="verified") as fixture,
              patch.object(compare, "digest", return_value=BASE_KERNEL),
              patch.object(compare, "execute", side_effect=[host, sample, sample, host]) as run):
            root = Path(tmp)
            report = compare.pipes("host", ("peer", "set"), "kernel", root, 2, 1 << 20)
            fixture.assert_called_once_with("kernel", "set", root / "matched")
        args = [call.args[1] for call in run.call_args_list]
        self.assertEqual([a[0] for a in args], ["host", "peer", "peer", "host"])
        self.assertEqual(len({a[2] for a in args}), 4)
        for binary, kernel, path, rounds, cpus, *tail in args:
            self.assertEqual((kernel, rounds, cpus), ("verified", "2", "1"))
            self.assertEqual(tail, ["1048576", "pipe"] if binary == "peer" else
                             ["pipe", path / "cache", "1048576"])
        for summary in report["summary"].values():
            self.assertEqual(summary["observations"], 4)
            self.assertEqual(summary["first_stdout_us"]["p50"], 3)
            self.assertEqual(summary["last_stdout_us"]["p50"], 7)
            self.assertEqual(summary["echo_close_us"]["p95"], 9)
            # Subtract within each observation before taking percentiles.
            self.assertEqual(summary["stdout_span_us"]["p50"], 0)
            self.assertEqual(summary["stdout_span_us"]["p95"], 4)
            self.assertEqual(summary["after_stdout_us"]["p95"], 2)
            self.assertNotIn("warm_us", summary)

    def test_pipe_comparison_exposes_order_sensitive_regressions(self):
        def echo(total):
            return dict(samples=[[2, 2, total]] * 20, profile="pipe", transfer_bytes=1,
                        guest=compare.ALPINE_PROBE, seconds=3, cpu_seconds=2, peak_rss_bytes=2**20,
                        cache_hit=False, rewrite_hit=False)

        with (tempfile.TemporaryDirectory() as tmp,
              patch.object(compare, "matched_fixture", return_value="verified"),
              patch.object(compare, "digest", return_value=BASE_KERNEL),
              patch.object(compare, "execute", side_effect=[echo(4), echo(8), echo(8), echo(12)])):
            report = compare.pipes("host", ("peer", "set"), "kernel", Path(tmp), 20, 1)
        self.assertEqual(report["summary"]["cellule"]["stdout_span_us"]["p50"], 0)
        ratios = report["relative_to_wasmkernel"]["cellule"]
        self.assertEqual(ratios["echo_close_us"]["p50"], 0.5)
        pair = report["repeatability"]["cellule"]
        self.assertEqual([p["echo_close_us"]["p50"] for p in pair["passes"]], [0.5, 1.5])
        self.assertIn("echo_close_us", pair["latency_gaps"])
        self.assertFalse(pair["meets_reference_gate"])

    def test_pipe_pair_rejects_invalid_pass_on_either_host(self):
        peer = dict(samples=[[3, 7, 8]], profile="pipe", transfer_bytes=101, guest=compare.ALPINE_PROBE,
                    seconds=3, cpu_seconds=2, peak_rss_bytes=2**20)
        host = dict(peer, cache_hit=False, rewrite_hit=False, compile_us=100)
        for index in range(4):
            for bad in [dict(samples=[]), dict(samples=[[3, 7, 8], [3, 7, 8]]),
                        dict(samples=[[9, 8, 10]]), dict(samples=[[1, 9, 8]]), dict(samples=[[3, 8]]),
                        dict(samples=[[0, 2, 3]]), dict(samples=[[True, 2, 3]]), dict(samples=[[3]]),
                        dict(guest="wrong"), dict(transfer_bytes=100), dict(profile="kwshm")]:
                reports = [host, peer, peer, host]
                reports[index] = reports[index] | bad
                with (self.subTest(index=index, bad=bad), tempfile.TemporaryDirectory() as tmp,
                      patch.object(compare, "matched_fixture", return_value="verified"),
                      patch.object(compare, "digest", return_value=BASE_KERNEL),
                      patch.object(compare, "execute", side_effect=reports),
                      self.assertRaises(ValueError)):
                    compare.pipes("host", ("peer", "set"), "kernel", Path(tmp), 1, 101)

    def test_shared_file_pair_uses_the_same_kernel_and_fresh_caches(self):
        sample = dict(samples=[[3, 8], [7, 6]], profile="kwshm", transfer_bytes=101,
                      seconds=3, cpu_seconds=2, peak_rss_bytes=2**20)
        host = dict(sample, cache_hit=False, rewrite_hit=False)
        with (tempfile.TemporaryDirectory() as root,
              patch("tools.qualification.unkernel.compare.digest", return_value=BASE_KERNEL),
              patch("tools.qualification.unkernel.compare.execute",
                    side_effect=[host, sample, sample, host]) as run):
            result = shared_files("host", "peer", "kernel", Path(root), 2, 101)
        args = [call.args[1] for call in run.call_args_list]
        self.assertEqual([a[0] for a in args], ["host", "peer", "peer", "host"])
        self.assertEqual(len({a[2] for a in args}), 4)
        for binary, kernel, path, rounds, cpus, *tail in args:
            self.assertEqual((kernel, rounds, cpus), ("kernel", "2", "1"))
            self.assertEqual(tail, ["101", "kwshm"] if binary == "peer" else
                             ["kwshm", path / "cache", "101"])
        for data in result["summary"].values():
            self.assertEqual(data["observations"], 4)
            self.assertEqual(data["read_us"]["p95"], 8)
            self.assertEqual(data["write_us"]["p50"], 3)
            self.assertNotIn("warm_us", data)

    def test_shared_files_reject_invalid_results_and_kernel(self):
        sample = dict(samples=[[3, 8]], profile="kwshm", transfer_bytes=101,
                      cache_hit=False, rewrite_hit=False)
        for bad in [dict(samples=[]), dict(samples=[[1, 2, 3]]), dict(samples=[[True, 2]]),
                    dict(samples=[[1, 0]]), dict(profile="native"), dict(transfer_bytes=102),
                    dict(cache_hit=True), dict(rewrite_hit=True)]:
            with (self.subTest(bad=bad), tempfile.TemporaryDirectory() as root,
                  patch("tools.qualification.unkernel.compare.digest", return_value=BASE_KERNEL),
                  patch("tools.qualification.unkernel.compare.execute", return_value=sample | bad),
                  self.assertRaises(ValueError)):
                shared_files("host", "peer", "kernel", Path(root), 1, 101)
        with (patch("tools.qualification.unkernel.compare.digest", return_value="wrong"),
              self.assertRaisesRegex(ValueError, "kernel")):
            shared_files("host", "peer", "kernel", Path("work"), 1, 101)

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
            expected = ["portable", None, "serial", "compute" if cpus == 1 else "compact"]
            with patch("tools.qualification.unkernel.compare.measure") as run:
                reports = paired("cellule", "kernel", ("reference", "images"), Path("work"), 20, cpus)
                self.assertEqual([c.args[-1] for c in run.call_args_list], expected + expected[::-1])
                self.assertEqual(len({c.args[2] for c in run.call_args_list}), 2 * len(expected))
                for c in run.call_args_list:
                    self.assertEqual(c.args[3:5], (20, cpus))
                    self.assertEqual(c.args[:2], ("cellule", "kernel") if c.args[-1]
                                     else ("reference", "images"))
                self.assertEqual("compute" in reports, cpus == 1)
                self.assertEqual("compact" in reports, cpus > 1)
                self.assertTrue(all(len(runs) == 2 for runs in reports.values()))

    def test_reference_gate_requires_both_orders_and_all_resources(self):
        def process(n):
            return dict(samples=[[n] * len(METRICS) for _ in range(20)],
                        peak_rss_bytes=1 << 20, seconds=n, cpu_seconds=n)

        runs = dict(compute=[process(1), process(1)], wasmkernel=[process(2), process(2)])
        self.assertTrue(repeatability(runs)["compute"]["meets_reference_gate"])
        # Pooled medians and p95s can mask a regression in one order.
        runs["compute"][1]["samples"][-1][-1] = 3
        runs["compute"][1]["samples"][-2][-1] = 3
        runs["compute"][0]["peak_rss_bytes"] += 1
        result = repeatability(runs)["compute"]
        self.assertFalse(result["meets_reference_gate"])
        self.assertEqual(result["latency_gaps"], {"download_us": ["p95"]})
        self.assertEqual(result["resource_regressions"], ["mean_peak_mib"])
        self.assertEqual(result["faster_in_both_orders"], list(METRICS[:-1]))
        runs["compute"][1]["samples"].pop()
        with self.assertRaisesRegex(ValueError, "unequal"):
            repeatability(runs)
        runs["compute"].pop()
        with self.assertRaisesRegex(ValueError, "two passes"):
            repeatability(runs)

    def test_extended_comparison_requires_real_guest_compilation(self):
        with patch("tools.qualification.unkernel.compare.measure") as run:
            expected = ["portable", None, "serial", "compute", "native", "jit", "jit-fast", "jit-chained", "parallel",
                        "compact-compute"]
            paired("host", "kernel", ("peer", "set"), Path("test"), 20, 1, extended=True)
            self.assertEqual([c.args[-1] for c in run.call_args_list], expected + expected[::-1])
            with self.assertRaisesRegex(ValueError, "one vCPU"):
                paired("host", "kernel", ("peer", "set"), Path("test"), 20, 2, extended=True)
        data = dict(profile="jit", transfer_bytes=65553, compile_us=1, cache_hit=False, rewrite_hit=False,
                    samples=[[1] * len(METRICS)], publications=publications())
        for profile, hit in [("jit", False), ("cached-jit", False), ("cached-jit", True),
                             ("parallel-cached-jit", False), ("parallel-cached-jit", True), ("matched-jit", False),
                             ("jit-fast", False), ("cached-jit-fast", False), ("cached-jit-fast", True),
                             ("jit-chained", False), ("cached-jit-chained", False), ("cached-jit-chained", True)]:
            links = int(profile.endswith("-chained"))
            stats = dict(installed=1, reused=0, rebound=0, binding_limit=0, chained=links, dispatch_tables=links,
                         rejected=0, exhausted=2,
                         source_bytes=2048, native_bytes=16384, peak_vm_bytes=16384, compile_ns=10000, backoffs=1)
            activity = {k: [[0, 0, 0]] for k in JIT_OPERATIONS}
            report = dict(data, profile=profile, cache_hit=hit, rewrite_hit=hit, jit_activity=activity)
            if profile in ("parallel-cached-jit", "matched-jit"):
                with self.assertRaisesRegex(ValueError, "compiler threads"):
                    validate(dict(report, jit=stats), 1, profile, hit)
                report["compiler_threads"] = 4
            validate(dict(report, jit=stats), 1, profile, hit)
            for invalid in (None, {}, dict(activity, shell=[]), dict(activity, shell=[[1, 2]]),
                            dict(activity, shell=[[True, 0, 0]]), dict(activity, uname=[[0, -1, 0]]),
                            dict(activity, shell=[[1, 0, 9000]], file=[[0, 0, 1001]])):
                with self.assertRaisesRegex(ValueError, "guest JIT"):
                    validate(dict(report, jit=stats, jit_activity=invalid), 1, profile, hit)
            long_run = dict(report, samples=report["samples"] * 20, publications=report["publications"] * 20,
                            jit_activity={k: v * 20 for k, v in activity.items()})
            reused = dict(stats, rebound=3, dispatch_tables=4 * links)
            with self.assertRaisesRegex(ValueError, "guest JIT"):
                validate(dict(long_run, jit=reused), 20, profile, hit)
            long_run["jit_activity"]["shell"][0] = [1, 3, 10000]
            with self.assertRaisesRegex(ValueError, "guest JIT"):
                validate(dict(long_run, jit=stats), 20, profile, hit)
            validate(dict(long_run, jit=reused), 20, profile, hit)
            sample = dict(long_run, jit=reused, peak_rss_bytes=1, seconds=1, cpu_seconds=1)
            other = dict(sample, jit=dict(reused, installed=2, reused=1, compile_ns=12000, source_bytes=4096))
            summary = summarize([sample, other])
            self.assertEqual(summary["jit_cost"], dict(source_bytes=6144, compile_ns=22000, reused=1,
                             ns_per_source_byte=22000 / 6144, mean_compile_seconds=11000 / 1e9))
            self.assertEqual(summary["jit_memory"], dict(peak_vm_bytes=16384, native_bytes=32768,
                             installed=3, rebound=6, exhausted=4))
            evict = dict(sample, jit=dict(reused, evicted=1))
            self.assertEqual(summarize([evict, evict])["jit_memory"]["evicted"], 2)
            by_op = summary["jit_activity"]
            self.assertEqual(by_op["shell"], dict(installed=2, rebound=6, compile_ns=20000, rounds_compiling=2))
            self.assertEqual(by_op["uname"], dict(installed=0, rebound=0, compile_ns=0, rounds_compiling=0))
            for bad in (None, dict(stats, rejected=1), dict(stats, installed=0),
                        dict(stats, reused=True), dict(stats, reused=-1), dict(stats, reused=1),
                        {k: v for k, v in stats.items() if k != "reused"},
                        dict(stats, rebound=True), dict(stats, rebound=-1), dict(stats, binding_limit=1),
                        dict(reused, dispatch_tables=5), dict(reused, chained=2),
                        {k: v for k, v in stats.items() if k != "rebound"},
                        {k: v for k, v in stats.items() if k != "binding_limit"},
                        dict(stats, chained=1-links), dict(stats, chained=2), dict(stats, chained=True),
                        dict(stats, dispatch_tables=1-links), dict(stats, dispatch_tables=2),
                        {k: v for k, v in stats.items() if k != "chained"},
                        {k: v for k, v in stats.items() if k != "dispatch_tables"},
                        dict(stats, evicted=True), dict(stats, evicted=-1), dict(stats, evicted=2),
                        dict(stats, exhausted=-1), dict(stats, source_bytes=True),
                        dict(stats, compile_ns=0), dict(stats, backoffs=2),
                        dict(stats, native_bytes=1), dict(stats, peak_vm_bytes=0),
                        dict(stats, native_bytes=1 << 26, peak_vm_bytes=(16 << 20) + 1)):
                with self.assertRaisesRegex(ValueError, "guest JIT"):
                    validate(dict(report, jit=bad), 1, profile, hit)

    def test_jit_counters_cannot_leak_into_control_profiles(self):
        data = dict(profile="compute", transfer_bytes=65553, compile_us=1, cache_hit=True,
                    rewrite_hit=True, samples=[[1] * len(METRICS)], publications=publications())
        validate(data, 1, "compute", True)
        for field in ("jit", "jit_activity"):
            with self.assertRaisesRegex(ValueError, "unexpected guest JIT"):
                validate(dict(data, **{field: {}}), 1, "compute", True)

    def test_parallel_compiler_cannot_report_a_serial_control(self):
        data = dict(profile="parallel", transfer_bytes=65553, compile_us=1, compiler_threads=4,
                    samples=[[1] * len(METRICS)], publications=publications())
        for hit in (False, True):
            run = dict(data, cache_hit=hit, rewrite_hit=hit)
            for profile in ("parallel", "parallel-compact-compute"):
                sample = dict(run, profile=profile)
                validate(sample, 1, profile, hit)
                for threads in (None, True, 1, 4.0, 16):
                    with self.assertRaisesRegex(ValueError, "compiler threads"):
                        validate(dict(sample, compiler_threads=threads), 1, profile, hit)
            with self.assertRaisesRegex(ValueError, "compiler threads"):
                validate(dict(run, profile="compute"), 1, "compute", hit)

    def test_short_smoke_cannot_pass_reference_gate(self):
        def single(n):
            return dict(samples=[[n] * len(METRICS)], peak_rss_bytes=n, seconds=n, cpu_seconds=n)
        runs = dict(compute=[single(1), single(1)], wasmkernel=[single(2), single(2)])
        self.assertFalse(repeatability(runs)["compute"]["meets_reference_gate"])

    def test_abort_keeps_only_complete_processes_and_raises(self):
        with tempfile.TemporaryDirectory() as work:
            root = Path(work)
            partial = root / "partial.json"
            for index, name in enumerate(("cellule", "wasmkernel", "optimized", "compact")):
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
        data = dict(profile="compute", transfer_bytes=65553, cache_hit=False, rewrite_hit=False,
                    compile_us=12, samples=[[1] * len(METRICS)], publications=publications())
        self.assertEqual(validate(data, 1, "compute", False), data)
        timed = dict(data, prepared_startup_us=[1], seconds=1, cpu_seconds=1, peak_rss_bytes=1)
        validate(timed, 1, "compute", False)
        self.assertEqual(summarize([timed])["prepared_startup_us"], {"p50": 1, "p95": 1, "p99": 1})
        for bad in (None, [], [1, 1], [True], [0], [2]):
            with self.assertRaisesRegex(ValueError, "prepared startup"):
                validate(dict(data, prepared_startup_us=bad), 1, "compute", False)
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
        peer = dict(transfer_bytes=65553, samples=data["samples"], save_admission_waits=0)
        self.assertEqual(validate(peer, 1, None, False)["samples"], data["samples"])

    def test_reference_counts_only_bounded_save_admission_waits(self):
        peer = dict(transfer_bytes=65553, samples=[[1] * len(METRICS)],
                    seconds=1, cpu_seconds=1, peak_rss_bytes=10)
        for count in (None, True, -1, 16, 1.0):
            with self.assertRaisesRegex(ValueError, "save admission"):
                validate(dict(peer, save_admission_waits=count), 1, None, False)
        reports = [validate(dict(peer, save_admission_waits=n), 1, None, False) for n in (0, 15)]
        self.assertEqual(summarize(reports)["save_admission_waits"], 15)

    def test_native_pair_alternates_matching_payloads_and_checks_each_driver(self):
        size = 1 << 20
        args = ("host", "kernel", ("peer", "set"), Path("work"), 20)
        with patch("tools.qualification.unkernel.compare.measure") as run:
            paired(*args, 1, native_transfer_bytes=size)
            self.assertEqual([c.args[0] for c in run.call_args_list], ["host", "peer", "peer", "host"])
            self.assertEqual([c.args[-1] for c in run.call_args_list], ["native", None, None, "native"])
            self.assertEqual([c.kwargs["transfer_bytes"] for c in run.call_args_list], [size] * 4)
            run.reset_mock()
            for n, cpus, extended in [(0, 1, False), (True, 1, False), (size + 1, 1, False),
                                      (size, 2, False), (size, 1, True)]:
                with self.assertRaisesRegex(ValueError, "native pair"):
                    paired(*args, cpus, extended=extended, native_transfer_bytes=n)
            run.assert_not_called()
        for profile in ("native", None):
            data = dict(samples=[[1] * len(METRICS)])
            if profile:
                data.update(profile=profile, cache_hit=False, rewrite_hit=False,
                            compile_us=1, publications=publications())
            else:
                data["save_admission_waits"] = 0
            with self.assertRaisesRegex(ValueError, "transfer size"):
                validate(data, 1, profile, False, size)
            for bad in (65553, True, float(size)):
                with self.assertRaisesRegex(ValueError, "transfer size"):
                    validate(dict(data, transfer_bytes=bad), 1, profile, False, size)
            result = validate(dict(data, transfer_bytes=size), 1, profile, False, size)
            self.assertEqual(result["transfer_bytes"], size)

    def test_sustained_rates_and_worst_publications_remain_process_local(self):
        def process(duration):
            writes = [publications()[0] for _ in range(4)]
            writes[1]["reopen"]["publish_us"] = 74
            writes[3]["reopen"]["publish_us"] = 74
            writes[0]["fork"]["publish_us"] = 90
            samples = [[t] * len(METRICS) for t in (300000, 300000, duration, duration)]
            return dict(samples=samples, publications=writes, seconds=1, peak_rss_bytes=1, cpu_seconds=1)

        runs = [process(25000), process(50000)]
        report = summarize(runs)
        self.assertAlmostEqual(report["sustained_shell"]["calls_per_second"], 4e6 / 150000)
        timings = report["process_timings"]
        self.assertEqual([r["sustained_shell"]["calls_per_second"] for r in timings], [40, 20])
        for r in timings:
            self.assertEqual(r["reopen"], dict(round=2, publish_us=74))
            self.assertEqual(r["fork"], dict(round=1, publish_us=90))
        self.assertEqual(summarize(runs[::-1])["process_timings"], timings[::-1])

    def test_workspace_phases_explain_each_acknowledged_write(self):
        data = dict(profile="compact", transfer_bytes=65553, cache_hit=True, rewrite_hit=True, compile_us=2,
                    samples=[[1] * len(METRICS)], publications=publications(),
                    seconds=1, peak_rss_bytes=1, cpu_seconds=1)
        valid = validate(data, 1, "compact", True)
        report = summarize([valid, valid])["publications"]
        self.assertEqual(report["fork"]["incremental"], 2)
        self.assertEqual(report["reopen"]["full"], 2)
        self.assertEqual(report["reopen"]["median"]["sealed_bytes"], 2 << 20)
        # Keep stalls visible even when the median and p95 are unchanged.
        slow = publications()
        slow[0]["reopen"]["publish_us"] = 99
        tail = dict(valid, samples=[[100] * len(METRICS)] * 60,
                    publications=publications() * 59 + slow)
        pooled = summarize([validate(tail, 60, "compact", True)])
        # One outlier reaches p99 in 60 reopens, but not in 120 writes.
        self.assertEqual(pooled["combined_publish_us"]["p99"], 0)
        summary = pooled["publications"]
        self.assertEqual(summary["reopen"]["publish_us"], {"p50": 0, "p95": 0, "p99": 99})
        self.assertEqual(summary["fork"]["publish_us"]["p99"], 0)
        for bad in (None, [], [None], [{}], publications() * 2):
            with self.assertRaisesRegex(ValueError, "publication"):
                validate(dict(data, publications=bad), 1, "compact", True)
        for key, value in (("sync_us", 1), ("capture_us", -1), ("seal_us", False),
                           ("incremental", 1), ("sealed_bytes", 0), ("sealed_bytes", (1 << 20) + 1)):
            bad = publications()
            bad[0]["fork"][key] = value
            with self.assertRaisesRegex(ValueError, "fork publication"):
                validate(dict(data, publications=bad), 1, "compact", True)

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
