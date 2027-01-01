# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Run independently built Linux hosts in alternating order. No network in guests."""

import argparse
import hashlib
import json
import math
import os
from pathlib import Path
import platform
import shutil
import statistics
import subprocess
import sys
import tempfile
import time

HERE = Path(__file__).resolve().parent
DEFAULT_TRANSFER_BYTES = 65553
REVISION = "a408422b3b9c9a128c008f52723acf18e94e69fa"
SET = "kernels-d972500-d7.1-wkcpu.2-vdso.2-fence.1"
DIGESTS = {
    "smp.wasm": "ffa97f46e8530b18dd949fd2c2df3ae2519d7ed8e3f4673e2ed754f82998db6c",
    "alpine.erofs": "ec3c3a141b4b0be202b526b9217a7bc2c9cedce99a7ee0764b6913629375ab3c",
    "SHA256SUMS": "61d4410086bd5d5dbeedbb6fc24f4e8c94adc419e73f2e46eda2c6f746441cd2",
}
METRICS = ("warm_us", "prepared_uname_close_us", "fork_handle_us",
           "fork_write_save_us", "reopen_read_save_us", "shell_loop_us",
           "file_us", "sha256_us", "gzip_roundtrip_us", "upload_us", "download_us")
PHASES = ("capture_us", "seal_us", "publish_us", "sync_us")
SIZES = ("sealed_bytes", "read_bytes", "reused_bytes")
SHARED_METRICS = ("write_us", "read_us")
PIPE_METRICS = ("first_stdout_us", "last_stdout_us", "echo_close_us")
JIT_OPERATIONS = ("uname", "shell", "file", "sha256", "gzip", "upload", "download")
JIT_COUNTERS = ("installed", "rebound", "compile_ns")
BASE_KERNEL = "462be42ae29e3b0797dbb49fd55bf1a092d8b7f31c4dcd781c42038edd52d61b"
# Verify the booted filesystem and effective UID independently of the input
# digests. Neither falling back to the initramfs nor changing user is valid.
ALPINE_PROBE = ("7.3.8+\n3.24.4\n0\n"
                "97d52efa149563c8d886e3670e2496d4140d3c54138017afd3a105e0397fae2e  /bin/busybox\n")


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def reference(root):
    if not root.exists():
        subprocess.run(["git", "clone", "--no-checkout",
                        "https://github.com/Aditya1404Sal/wasmkernel.git", root], check=True)
        subprocess.run(["git", "checkout", "--detach", REVISION], cwd=root, check=True)
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    if head != REVISION:
        raise ValueError("unexpected WasmKernel revision")
    subprocess.run(["git", "diff", "--quiet", "HEAD", "--"], cwd=root, check=True)
    fixture = root / "fixture"
    fixture.mkdir(exist_ok=True)
    for name, expected in DIGESTS.items():
        target = fixture / name
        if not target.exists():
            url = f"https://github.com/Aditya1404Sal/wasmkernel/releases/download/{SET}/{name}"
            subprocess.run(["curl", "--fail", "--location", "--retry", "2",
                            "--output", target, url], check=True)
        if digest(target) != expected:
            raise ValueError(f"unexpected digest for {name}")
    example = root / "crates/wasmkernel-sandbox/examples/cellule_reference.rs"
    example.parent.mkdir(exist_ok=True)
    source = (HERE / "reference.rs").read_bytes()
    if example.is_symlink():
        raise ValueError("unexpected symlink at reference adapter path")
    if not example.exists() or example.read_bytes() != source:
        example.write_bytes(source)
    subprocess.run(["cargo", "+1.98.1", "build", "--release", "--locked", "-j1",
                    "-p", "wasmkernel-sandbox", "--example", "cellule_reference"],
                   cwd=root, check=True)
    return root / "target/release/examples/cellule_reference", fixture


def matched_fixture(kernel, fixture, target):
    """Build a private kernel set without modifying either host's release inputs."""
    target.mkdir(mode=0o700)
    manifest = []
    for name, source, expected in (("smp.wasm", kernel, BASE_KERNEL),
                                   ("alpine.erofs", fixture / "alpine.erofs", DIGESTS["alpine.erofs"])):
        shutil.copyfile(source, target / name)
        if digest(target / name) != expected:
            raise ValueError(f"unexpected matched {name} digest")
        manifest.append(f"{expected}  {name}\n")
    (target / "SHA256SUMS").write_text("".join(manifest), encoding="ascii")
    return target


def measure(binary, kernel, directory, rounds, cpus, profile=None, *, cache=None, hit=False,
            transfer_bytes=DEFAULT_TRANSFER_BYTES, matched=False):
    directory.mkdir()
    args = [binary, kernel, directory, str(rounds), str(cpus)]
    if profile:
        args += [profile, cache or directory / "cache"]
    elif matched:
        args += [str(DEFAULT_TRANSFER_BYTES), "matched"]
    if transfer_bytes != DEFAULT_TRANSFER_BYTES:
        if profile not in (None, "native"):
            raise ValueError("custom payload requires the native pair")
        args.append(str(transfer_bytes))
    data = execute(directory, args)
    if matched and data.get("guest") != ALPINE_PROBE:
        raise ValueError("unexpected kernel, Alpine release, UID or BusyBox digest")
    return validate(data, rounds, profile, hit, transfer_bytes)


def execute(directory, args):
    start = time.monotonic()
    with tempfile.TemporaryFile(dir=directory) as output:
        with subprocess.Popen(args, stdout=output) as process:
            _, status, stats = os.wait4(process.pid, 0)
            process.returncode = os.waitstatus_to_exitcode(status)
            if process.returncode:
                raise subprocess.CalledProcessError(process.returncode, args)
        elapsed = time.monotonic() - start
        output.seek(0)
        data = json.load(output)
    if not isinstance(data, dict):
        raise ValueError("expected a benchmark report")
    data.update(seconds=elapsed, cpu_seconds=stats.ru_utime + stats.ru_stime,
                peak_rss_bytes=stats.ru_maxrss * (1 if sys.platform == "darwin" else 1024))
    return data


def shared_files(cellule, peer, kernel, scratch, rounds, size):
    """Measure kwshm separately. Both runtimes boot the same base kernel."""
    if not 1 <= size <= 1 << 20 or not 1 <= rounds <= 100 or digest(kernel) != BASE_KERNEL:
        raise ValueError("invalid shared file parameters or kernel")
    return transfer_pair(cellule, peer, kernel, scratch, rounds, size, "kwshm", SHARED_METRICS)


def pipes(cellule, reference_host, kernel, scratch, rounds, size):
    """Compare fresh prepared guests, including command startup and teardown."""
    if not 1 <= size <= 1 << 20 or not 1 <= rounds <= 100:
        raise ValueError("invalid pipe parameters")
    peer, fixture = reference_host
    image = matched_fixture(kernel, fixture, scratch / "matched")
    report = transfer_pair(cellule, peer, image, scratch, rounds, size, "pipe", PIPE_METRICS)
    # Compare the positive timestamps only. A derived interval may be zero.
    report.update(rootfs_set=SET, rootfs_sha256=DIGESTS["alpine.erofs"], guest_uid=0,
                  relative_to_wasmkernel=relative_to_reference(report["summary"], PIPE_METRICS),
                  repeatability=repeatability(report["runs"], PIPE_METRICS))
    return report


def transfer_pair(cellule, peer, kernel, scratch, rounds, size, profile, metrics):
    binaries = {"cellule": cellule, "wasmkernel": peer}
    runs = {name: [] for name in binaries}
    order = [*binaries, *reversed(binaries)]
    for i, name in enumerate(order):
        directory = scratch / str(i)
        directory.mkdir()
        args = [binaries[name], kernel, directory, str(rounds), "1"]
        if name == "cellule":
            args.extend([profile, directory / "cache", str(size)])
        else:
            args.extend([str(size), profile])
        report = execute(directory, args)
        if name == "cellule" and (report.get("cache_hit") is not False
                                  or report.get("rewrite_hit") is not False):
            raise ValueError(f"expected a fresh {profile} benchmark cache")
        rows = report.get("samples")
        if (report.get("profile") != profile or type(report.get("transfer_bytes")) is not int
                or report["transfer_bytes"] != size or not isinstance(rows, list) or len(rows) != rounds
                or any(not isinstance(row, list) or len(row) != len(metrics)
                       or any(type(us) is not int or us <= 0 for us in row) for row in rows)):
            raise ValueError(f"invalid {profile} samples")
        if profile == "pipe":
            if report.get("guest") != ALPINE_PROBE:
                raise ValueError("unexpected kernel, Alpine release, UID or BusyBox digest")
            if any(not first <= last <= total for first, last, total in rows):
                raise ValueError("invalid pipe timestamp order")
        runs[name].append(report)
    summary = {k: summarize(v, metrics) for k, v in runs.items()}
    return dict(host=platform.platform(), cpus=1, memory_mib=256, reference=REVISION,
                kernel_sha256=BASE_KERNEL, transfer_bytes=size, order=order, metrics=metrics,
                binaries={k: digest(v) for k, v in binaries.items()}, runs=runs, summary=summary)


def validate(data, rounds, profile, hit, transfer_bytes=DEFAULT_TRANSFER_BYTES):
    if (not isinstance(data, dict) or type(data.get("transfer_bytes")) is not int
            or data["transfer_bytes"] != transfer_bytes):
        raise ValueError("unexpected transfer size")
    if data.get("profile") != profile or (profile is not None and (
            data.get("cache_hit") is not hit or data.get("rewrite_hit") is not hit
            or type(data.get("compile_us")) is not int or data["compile_us"] <= 0)):
        raise ValueError("unexpected profile, compilation time or cache reuse")
    if profile in ("parallel", "parallel-compact-compute", "parallel-cached-jit", "matched-jit"):
        if type(data.get("compiler_threads")) is not int or data["compiler_threads"] != 4:
            raise ValueError("expected four kernel compiler threads")
    elif "compiler_threads" in data:
        raise ValueError("unexpected compiler threads in control")
    rows = data.get("samples")
    if profile in ("jit", "cached-jit", "parallel-cached-jit", "matched-jit",
                   "jit-fast", "cached-jit-fast", "jit-chained", "cached-jit-chained"):
        stats = data.get("jit")
        chaining = profile.endswith("-chained")
        if (not isinstance(stats, dict)
                or any(type(stats.get(k)) is not int or stats[k] < 0
                       for k in ("installed", "reused", "rebound", "binding_limit", "chained", "dispatch_tables",
                                 "exhausted", "rejected", "source_bytes", "native_bytes",
                                 "peak_vm_bytes", "compile_ns", "backoffs"))
                or any((stats[k] > 0) != chaining for k in ("chained", "dispatch_tables"))
                or type(stats.get("evicted", 0)) is not int
                or not 0 <= stats.get("evicted", 0) <= stats["installed"]
                or stats["reused"] >= stats["installed"] or stats["chained"] > stats["installed"]
                or stats["dispatch_tables"] > stats["installed"] + stats["rebound"]
                or stats["binding_limit"] or (rounds >= 20 and not stats["rebound"])
                or not stats["installed"] or stats["rejected"] or not stats["source_bytes"]
                or not stats["compile_ns"] or stats["backoffs"] > stats["installed"]
                or not 0 < stats["peak_vm_bytes"] <= min(stats["native_bytes"], 16 << 20)):
            raise ValueError("missing or failed guest JIT activity")
        validate_jit_activity(data.get("jit_activity"), rounds, stats)
    elif "jit_activity" in data or "jit" in data:
        raise ValueError("unexpected guest JIT activity")
    if (not isinstance(rows, list) or len(rows) != rounds or
            any(not isinstance(row, list) or len(row) != len(METRICS)
                or any(type(v) is not int or v < 0 for v in row) or row[2] > row[3]
                or min(row[-2:]) <= 0
                for row in rows)):
        raise ValueError("invalid benchmark samples")
    if "prepared_startup_us" in data:
        startup = data["prepared_startup_us"]
        if (not isinstance(startup, list) or len(startup) != rounds
                or any(type(us) is not int or not 0 < us <= row[1]
                       for us, row in zip(startup, rows, strict=True))):
            raise ValueError("invalid prepared startup samples")
    if profile is not None:
        validate_publications(data.get("publications"), rows)
    else:
        # One parent setup save, then a fork and a reopen save per round.
        waits = data.get("save_admission_waits")
        if type(waits) is not int or not 0 <= waits <= 5 * (1 + 2 * rounds):
            raise ValueError("invalid reference save admission waits")
    return data


def validate_jit_activity(activity, rounds, totals):
    """Per-operation deltas exclude boot and workspace activity in the process totals."""
    if not isinstance(activity, dict) or set(activity) != set(JIT_OPERATIONS):
        raise ValueError("missing guest JIT operation")
    sums = [0] * len(JIT_COUNTERS)
    for rows in activity.values():
        if not isinstance(rows, list) or len(rows) != rounds:
            raise ValueError("missing guest JIT rounds")
        for row in rows:
            if (not isinstance(row, list) or len(row) != len(JIT_COUNTERS)
                    or any(type(n) is not int or n < 0 for n in row)):
                raise ValueError("invalid guest JIT sample")
            sums = [a + b for a, b in zip(sums, row)]
    if (any(n > totals[k] for k, n in zip(JIT_COUNTERS, sums))
            or (rounds >= 20 and not all(sums))):
        raise ValueError("inconsistent guest JIT counters")


def validate_publications(publications, rows):
    """These are host diagnostics. Only end-to-end samples enter the comparison."""
    if not isinstance(publications, list) or len(publications) != len(rows):
        raise ValueError("missing workspace publications")
    for pair, row in zip(publications, rows):
        for operation, total in (("fork", row[3]), ("reopen", row[4])):
            p = pair.get(operation) if isinstance(pair, dict) else None
            if (not isinstance(p, dict) or type(p.get("incremental")) is not bool
                    or any(type(p.get(k)) is not int or p[k] < 0 for k in PHASES + SIZES)
                    or not p["sealed_bytes"] or (p["incremental"] and p["sealed_bytes"] > 1 << 20)
                    or sum(p[k] for k in PHASES) > total):
                raise ValueError(f"invalid {operation} publication")


def profiles(cpus, extended=False):
    # Keep the tracked serial profile as a control for compact dispatch.
    # The two profiles use the same optimizer, exact marks and CPU count.
    order = {"cellule": "portable", "wasmkernel": None, "optimized": "serial"}
    if cpus == 1:
        order["compute"] = "compute"
        if extended:
            order.update(native="native", jit="jit", fast="jit-fast", chained="jit-chained", parallel="parallel",
                         compact_compute="compact-compute")
    elif extended:
        raise ValueError("native file and JIT comparisons require one vCPU")
    else:
        order["compact"] = "compact"
    return order


def paired(cellule, kernel, reference_host, scratch, rounds, cpus, partial=None, *, extended=False,
           native_transfer_bytes=None, matched=False, matched_jit=False):
    if matched or matched_jit:
        if cpus != 1 or extended or native_transfer_bytes is not None or (matched and matched_jit):
            raise ValueError("matched Alpine requires the dedicated one-vCPU pair")
        kernel = matched_fixture(kernel, reference_host[1], scratch / "matched")
        reference_host = reference_host[0], kernel
        profile = "matched-jit" if matched_jit else "matched"
        order = {profile: profile, "wasmkernel": None}
    elif native_transfer_bytes is not None:
        if (type(native_transfer_bytes) is not int or not 1 <= native_transfer_bytes <= 1 << 20
                or cpus != 1 or extended):
            raise ValueError("native pair requires one vCPU and 1–1048576 bytes")
        order = {"native": "native", "wasmkernel": None}
    else:
        order = profiles(cpus, extended)
    transfer_bytes = native_transfer_bytes or DEFAULT_TRANSFER_BYTES
    runs = {name: [] for name in order}
    for i, name in enumerate([*order, *reversed(order)]):
        binary, image = reference_host if name == "wasmkernel" else (cellule, kernel)
        try:
            runs[name].append(measure(binary, image, scratch / str(i), rounds, cpus, order[name],
                                      transfer_bytes=transfer_bytes, matched=matched or matched_jit))
        except (OSError, ValueError, subprocess.CalledProcessError) as exc:
            # A partial run has no ratios. Preserve successful processes for
            # diagnosis without passing them to the comparison or its gates.
            if partial is not None:
                with partial.open("x") as output:
                    json.dump(dict(cpus=cpus, rounds=rounds, reference=REVISION, transfer_bytes=transfer_bytes,
                                   failed_profile=name, process=i + 1, runs=runs), output)
            raise RuntimeError(f"{cpus} vCPUs, {name}, process {i + 1} failed") from exc
    return runs


def percentiles(values):
    ordered = sorted(values)
    if not ordered:
        return {}
    return {f"p{p}": ordered[math.ceil(len(ordered) * p / 100) - 1] for p in (50, 95, 99)}


def compiled_during_call(counters):
    installed, _, compile_ns = counters
    return installed > 0 or compile_ns > 0


def compilation_activity(runs, operation, column):
    # Use actual calls rather than subtracting timers or assuming a fixed warmup.
    active, inactive, compilation = [], [], []
    for run in runs:
        for row, counters in zip(run["samples"], run["jit_activity"][operation], strict=True):
            if compiled_during_call(counters):
                active.append(row[column])
                compilation.append(counters[2])
            else:
                inactive.append(row[column])
    return dict(with_compilation_us=dict(observations=len(active), **percentiles(active)),
                without_compilation_us=dict(observations=len(inactive), **percentiles(inactive)),
                compile_ns_when_active=percentiles(compilation))


def sustained_shell(runs, shell):
    # Each process starts cold. Take its last half before pooling, so
    # reversing process order cannot turn a cold start into a warm sample.
    durations = [row[shell] for run in runs
                 for row in run["samples"][(len(run["samples"]) + 1) // 2:]]
    report = dict(observations=len(durations), **percentiles(durations))
    elapsed = sum(durations)
    if elapsed:
        report["calls_per_second"] = len(durations) * 1_000_000 / elapsed
    return report


def process_timings(run, shell):
    """Preserve process order and the first slowest round, including cold writes."""
    result = {"sustained_shell": sustained_shell([run], shell)}
    for stage in ("fork", "reopen"):
        times = [pair[stage]["publish_us"] for pair in run["publications"]]
        worst = max(times)
        result[stage] = dict(round=times.index(worst) + 1, publish_us=worst)
    return result


def summarize(runs, metrics=METRICS):
    rows = [row for run in runs for row in run["samples"]]
    if metrics == PIPE_METRICS:
        # One-chunk responses have zero span. Compute both intervals per echo,
        # since the fastest restore and fastest drain may be different guests.
        metrics += ("stdout_span_us", "after_stdout_us")
        rows = [(first, last, total, last - first, total - last) for first, last, total in rows]
    latencies = {name: percentiles(values) for name, values in zip(metrics, zip(*rows))}
    if "shell_loop_us" in metrics:
        # Count complete shell invocations over their combined service time,
        # including compilation and outliers, in both hosts and both orders.
        shell = metrics.index("shell_loop_us")
        elapsed_us = sum(row[shell] for row in rows)
        if elapsed_us:
            latencies["shell_calls_per_second"] = len(rows) * 1_000_000 / elapsed_us
        latencies["sustained_shell"] = sustained_shell(runs, shell)
    if all("prepared_startup_us" in run for run in runs):
        latencies["prepared_startup_us"] = percentiles(
            us for run in runs for us in run["prepared_startup_us"])
    if all("save_admission_waits" in run for run in runs):
        latencies["save_admission_waits"] = sum(run["save_admission_waits"] for run in runs)
    if all("jit_activity" in run for run in runs):
        for op, metric in (("shell", "shell_loop_us"), ("file", "file_us"), ("gzip", "gzip_roundtrip_us")):
            if metric in metrics:
                latencies[f"jit_{op}"] = compilation_activity(runs, op, metrics.index(metric))
        # Hotness feedback can change how much code each process translates.
        # Include startup and recovery here. The operation deltas below exclude them.
        compiled = sum(run["jit"]["source_bytes"] for run in runs)
        elapsed = sum(run["jit"]["compile_ns"] for run in runs)
        latencies["jit_cost"] = dict(
            source_bytes=compiled, compile_ns=elapsed,
            reused=sum(run["jit"]["reused"] for run in runs),
            ns_per_source_byte=elapsed / compiled,
            mean_compile_seconds=elapsed / len(runs) / 1e9,
        )
        # A VM can retire and replace images. Keep its peak live charge
        # separate from cumulative image bytes and whole-process peak RSS.
        latencies["jit_memory"] = dict(
            peak_vm_bytes=max(run["jit"]["peak_vm_bytes"] for run in runs),
            **{key: sum(run["jit"][key] for run in runs)
               for key in ("native_bytes", "installed", "rebound", "exhausted")},
        )
        if all("evicted" in run["jit"] for run in runs):
            latencies["jit_memory"]["evicted"] = sum(run["jit"]["evicted"] for run in runs)
        activity = {}
        for op in JIT_OPERATIONS:
            samples = [sample for run in runs for sample in run["jit_activity"][op]]
            activity[op] = {key: sum(values) for key, values in zip(JIT_COUNTERS, zip(*samples))}
            activity[op]["rounds_compiling"] = sum(map(compiled_during_call, samples))
        latencies["jit_activity"] = activity
    if all("publications" in run for run in runs):
        publications = {}
        for name in ("fork", "reopen"):
            writes = [pair[name] for run in runs for pair in run["publications"]]
            publications[name] = dict(
                incremental=sum(w["incremental"] for w in writes),
                full=sum(not w["incremental"] for w in writes),
                median={k: statistics.median(w[k] for w in writes) for k in PHASES + SIZES},
                publish_us=percentiles(w["publish_us"] for w in writes))
        latencies["publications"] = publications
        # A pooled rate can hide a slow process, and the same round may
        # stall on both a warm and a cold kernel cache.
        if "shell_loop_us" in metrics:
            latencies["process_timings"] = [process_timings(run, shell) for run in runs]
        # A periodic database stall can fall on either transaction.
        latencies["combined_publish_us"] = percentiles(
            pair[name]["publish_us"] for run in runs for pair in run["publications"]
            for name in ("fork", "reopen"))
    return dict(latencies, observations=len(rows),
                mean_wall_seconds=statistics.mean(run["seconds"] for run in runs),
                mean_peak_mib=statistics.mean(run["peak_rss_bytes"] for run in runs) / 2**20,
                mean_cpu_seconds=statistics.mean(run["cpu_seconds"] for run in runs))


def compare_profiles(baseline, optimized):
    ratios = {name: optimized[name]["p50"] / baseline[name]["p50"] for name in METRICS}
    ratios["rss"] = optimized["mean_peak_mib"] / baseline["mean_peak_mib"]
    ratios["cpu_geomean"] = statistics.geometric_mean(
        ratios[name] for name in ("shell_loop_us", "sha256_us", "gzip_roundtrip_us"))
    ratios["qualified"] = (ratios["cpu_geomean"] <= 0.8 and
                           max(ratios[name] for name in
                               ("warm_us", "prepared_uname_close_us", "rss")) <= 1.1)
    return ratios


def relative_to_reference(summary, metrics=METRICS):
    """Ratios below one favor Cellule. Keep unlike operations separate."""
    reference = summary["wasmkernel"]
    report = {}
    for name, candidate in summary.items():
        if name == "wasmkernel":
            continue
        if candidate["observations"] != reference["observations"]:
            raise ValueError("unequal paired observations")
        ratios = {}
        for metric in metrics:
            ratios[metric] = {}
            for percentile in ("p50", "p95", "p99"):
                value = candidate[metric][percentile]
                denominator = reference[metric][percentile]
                if not all(math.isfinite(n) and n > 0 for n in (value, denominator)):
                    raise ValueError(f"invalid timing for {metric}")
                ratios[metric][percentile] = value / denominator
        for metric in ("mean_peak_mib", "mean_cpu_seconds", "mean_wall_seconds"):
            if not all(math.isfinite(n) and n > 0 for n in (candidate[metric], reference[metric])):
                raise ValueError(f"invalid resource usage for {metric}")
            ratios[metric] = candidate[metric] / reference[metric]
        report[name] = ratios
    return report


def repeatability(runs, metrics=METRICS):
    """Compare each profile with its peer in both execution orders."""
    if "wasmkernel" not in runs or len(runs) < 2 or any(len(pair) != 2 for pair in runs.values()):
        raise ValueError("expected two passes for every profile and the reference")
    counts = {len(run["samples"]) for pair in runs.values() for run in pair}
    if len(counts) != 1 or 0 in counts:
        raise ValueError("unequal or empty passes")
    passes = [relative_to_reference({k: summarize([v[i]], metrics) for k, v in runs.items()}, metrics)
              for i in range(2)]
    result = {}
    for name in passes[0]:
        pair = [p[name] for p in passes]
        slower_or_tied = {
            metric: [p for p in ("p50", "p95") if any(r[metric][p] >= 1 for r in pair)]
            for metric in metrics
        }
        resources = [m for m in ("mean_peak_mib", "mean_cpu_seconds", "mean_wall_seconds")
                     if any(r[m] > 1 for r in pair)]
        gaps = {m: p for m, p in slower_or_tied.items() if p}
        result[name] = dict(passes=pair, latency_gaps=gaps, resource_regressions=resources,
                            faster_in_both_orders=[m for m in metrics if m not in gaps],
                            meets_reference_gate=not gaps and not resources and min(counts) >= 20)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scratch", type=Path, required=True, help="private benchmark directory")
    parser.add_argument("--cellule", type=Path, default=Path("target/release/examples/unkernel-compare"))
    parser.add_argument("--partial", type=Path,
                        help="write completed runs separately on a process failure")
    parser.add_argument("--cpus", type=int, choices=range(1, 17), default=1)
    parser.add_argument("--rounds", type=int, choices=range(1, 101), default=10)
    choice = parser.add_mutually_exclusive_group()
    choice.add_argument("--extended", action="store_true",
                        help="include native file operations and guest JIT as separate one-vCPU profiles")
    choice.add_argument("--matched-alpine", action="store_true",
                        help="boot both one-vCPU hosts with the same kernel, Alpine root and guest UID")
    choice.add_argument("--matched-alpine-jit", action="store_true",
                        help="run the matched Alpine pair with four Cellule kernel compiler threads and guest JIT")
    choice.add_argument("--native-transfer-bytes", type=int,
                        help="compare the native file API and WasmKernel on a single vCPU, up to 1 MiB")
    choice.add_argument("--pipe-bytes", type=int,
                        help="echo binary stdin on fresh matched Alpine guests, up to 1 MiB")
    choice.add_argument("--shared-file-bytes", type=int,
                        help="compare named kwshm transfers on one vCPU, up to 1 MiB")
    args = parser.parse_args()
    if (args.matched_alpine or args.matched_alpine_jit) and args.cpus != 1:
        parser.error("matched Alpine requires one vCPU")
    if args.pipe_bytes is not None and (
            args.cpus != 1 or not 1 <= args.pipe_bytes <= 1 << 20 or args.partial):
        parser.error("--pipe-bytes requires one vCPU, 1–1048576 bytes and no partial report")
    if args.shared_file_bytes is not None and (
            args.cpus != 1 or not 1 <= args.shared_file_bytes <= 1 << 20 or args.partial):
        parser.error("--shared-file-bytes requires one vCPU, 1–1048576 bytes and no partial report")
    if args.native_transfer_bytes is not None and (
            args.cpus != 1 or not 1 <= args.native_transfer_bytes <= 1 << 20):
        parser.error("--native-transfer-bytes requires one vCPU and 1–1048576 bytes")
    root = args.scratch.resolve()
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    kernel = HERE / ("smp.wasm" if args.cpus > 1 else "unkernel.wasm")
    cellule = args.cellule.resolve(strict=True)
    host = reference(root / "wk")
    with tempfile.TemporaryDirectory(dir=root) as tmp:
        if args.pipe_bytes is not None:
            print(json.dumps(pipes(cellule, host, kernel, Path(tmp), args.rounds, args.pipe_bytes), indent=2))
            return
        if args.shared_file_bytes is not None:
            print(json.dumps(shared_files(cellule, host[0], kernel, Path(tmp), args.rounds,
                                          args.shared_file_bytes), indent=2))
            return
        runs = paired(cellule, kernel, host, Path(tmp), args.rounds, args.cpus, args.partial,
                      extended=args.extended, native_transfer_bytes=args.native_transfer_bytes,
                      matched=args.matched_alpine, matched_jit=args.matched_alpine_jit)
    cellule_digest = digest(cellule)
    binaries = {name: cellule_digest for name in runs}
    binaries["wasmkernel"] = digest(host[0])
    summary = {name: summarize(data) for name, data in runs.items()}
    ratios = (compare_profiles(summary["cellule"], summary["optimized"])
              if "optimized" in summary else None)
    inputs = dict(reference_set=SET)
    if args.matched_alpine or args.matched_alpine_jit:
        inputs = dict(rootfs_set=SET, rootfs_sha256=DIGESTS["alpine.erofs"], guest_uid=0,
                      order=[*runs, *reversed(runs)])
    print(json.dumps(dict(host=platform.platform(), cpus=args.cpus, memory_mib=256,
                          reference=REVISION, kernel_sha256=digest(kernel), **inputs,
                          transfer_bytes=args.native_transfer_bytes or DEFAULT_TRANSFER_BYTES,
                          binaries=binaries,
                          metrics=METRICS, runs=runs,
                          summary=summary, optimized_over_baseline=ratios,
                          relative_to_wasmkernel=relative_to_reference(summary),
                          repeatability=repeatability(runs)),
                     indent=2))


if __name__ == "__main__":
    main()
