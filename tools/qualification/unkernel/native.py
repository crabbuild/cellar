# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Qualify native Linux applications, repository builds, staging and multi-CPU checkpoints."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
from pathlib import Path
import platform
import subprocess
import tempfile
import time

from . import applications, compare, dependencies, repository, workspace_ci
from .compare import BASE_KERNEL
from .fetch import SMP_SHA256
from .soak import ELF_MACHINES, digest, require_native


HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]
CPU_COUNTS = (2, 8, 16)


def check_batch(report, cpus, start, count):
    expected = {"cpus": cpus, "start": start, "after_rollback": start + count}
    if not isinstance(report, dict) or any(type(report.get(k)) is not int or report[k] != v
                                          for k, v in expected.items()):
        raise ValueError("wrong CPU count, start generation or rollback result")
    samples = report.get("samples")
    if not isinstance(samples, list) or len(samples) != count:
        raise ValueError("incomplete checkpoint sequence")
    for generation, sample in enumerate(samples, start + 1):
        keys = ("generation", "sealed_bytes", "elapsed_us", "capture_us", "publish_us")
        if (not isinstance(sample, dict)
                or any(type(sample.get(k)) is not int or sample[k] < 0 for k in keys)
                or sample["generation"] != generation or not sample["sealed_bytes"]
                or not sample["elapsed_us"]
                or sample["capture_us"] + sample["publish_us"] > sample["elapsed_us"]):
            raise ValueError(f"invalid checkpoint generation {generation}")


def allocation(rounds, commits):
    if commits is None:
        if not 2 <= rounds <= 10000:
            raise ValueError("expected 2 to 10000 rounds per topology")
        return {cpu: rounds for cpu in CPU_COUNTS}
    if rounds is not None or not 2 * len(CPU_COUNTS) <= commits <= 10000 * len(CPU_COUNTS):
        raise ValueError("expected 6 to 30000 total commits without --rounds")
    each, remainder = divmod(commits, len(CPU_COUNTS))
    return {cpu: each + int(index < remainder) for index, cpu in enumerate(CPU_COUNTS)}


def checkpoints(binary, output, rounds, commits=None):
    """Use independent processes over the same private state, never retry a failed save."""
    plan = allocation(rounds, commits)
    verified = 0
    batches = 0
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        key = root / "key"
        key.write_bytes(os.urandom(32))
        for cpus, rounds in plan.items():
            cache = root / f"cache-{cpus}"
            cache.mkdir(mode=0o700)
            env = dict(os.environ, CELLULE_UNKERNEL_CACHE=str(cache))
            # Force a host restart even in the short campaign. Longer runs
            # retain at most 100 publication samples per process.
            batch = min(rounds // 2, 100)
            for start in range(0, rounds, batch):
                count = min(batch, rounds - start)
                command = [binary, "workspace", "cycle", root / f"data-{cpus}", key,
                           str(cpus), str(start), str(count)]
                raw = subprocess.check_output(command, cwd=ROOT, env=env, timeout=300 + count * 20)
                report = json.loads(raw)
                check_batch(report, cpus, start, count)
                (output / f"checkpoints-{cpus}-{start}.json").write_text(json.dumps(report, indent=2))
                verified += count
                batches += 1
                print(f"{cpus} vCPUs: generation {start + count}, {verified}/{sum(plan.values())} total", flush=True)
    (output / "summary.json").write_text(json.dumps({
        "cpus": CPU_COUNTS, "commits_by_cpu": plan, "verified_checkpoints": verified,
        "verified_rollbacks": batches, "host_restarts": batches - len(plan),
    }, indent=2))


def overlap_us(batch, invocation_us, wall_us):
    """A conservative lower bound without comparing process clock origins.

    Sequential checkpoint intervals and the single OCI call are both inside
    the wall interval. Setup, shutdown and inter-call gaps only lower the bound.
    """
    busy = sum(sample["elapsed_us"] for sample in batch["samples"])
    if (type(invocation_us) is not int or not 0 < invocation_us <= wall_us
            or not 0 < busy <= wall_us or busy + invocation_us <= wall_us):
        raise ValueError("no verified overlap between checkpoints and application")
    return busy + invocation_us - wall_us


def cpu_sets(available):
    """Confine the build to one CPU, keeping all allowed CPUs available to SMP."""
    cpus = sorted(available)
    if len(cpus) < 2:
        raise ValueError("mixed qualification requires at least two available host CPUs")
    return cpus[:1], cpus


def run_on(cpus, command, **kwargs):
    # On Linux pid 0 targets only this calling thread. The child inherits
    # its mask across exec and creates its runtime workers within that set.
    # Restore even on launch errors. Avoid preexec_fn in a threaded parent.
    original = os.sched_getaffinity(0)
    try:
        os.sched_setaffinity(0, cpus)
        if os.sched_getaffinity(0) != set(cpus):
            raise RuntimeError("mixed workload CPU allocation changed")
        return subprocess.check_output(command, **kwargs)
    finally:
        os.sched_setaffinity(0, original)


def mixed(binary, kernel, disk, disk_hash, output, *, unrestricted=False):
    if unrestricted and not hasattr(os, "sched_getaffinity"):
        # A local macOS run has no Linux affinity mask to report.
        build_cpus = checkpoint_cpus = None
    else:
        build_cpus, checkpoint_cpus = cpu_sets(os.sched_getaffinity(0))
        if unrestricted:
            build_cpus = checkpoint_cpus

    def run(cpus, command, **kwargs):
        if unrestricted:
            # Leave affinity and priority unchanged for both child processes.
            return subprocess.check_output(command, **kwargs)
        return run_on(cpus, command, **kwargs)

    suite = next(s for s in applications.SUITES if s.image == applications.NODE)
    cases = {case.name: case for case in suite.cases}
    with tempfile.TemporaryDirectory() as tmp, ThreadPoolExecutor(max_workers=1) as pool:
        root = Path(tmp).resolve()
        key = root / "key"
        key.write_bytes(os.urandom(32))
        cache = root / "app-cache"
        cache.mkdir(mode=0o700)

        def launch(name, directory):
            case = cases[name]
            command = [binary, "oci", "timed", directory, kernel, disk, disk_hash,
                       *applications.launch(suite, case)]
            env = dict(os.environ, PATH=str(root), CELLULE_UNKERNEL_CACHE=str(cache))
            # A single-core mask for the SMP host can strand a Linux park
            # under contention. Restrict only the background OCI workload.
            if not unrestricted:
                command = ["/usr/bin/nice", "-n", "6", *command]
            report = json.loads(run(build_cpus, command, cwd=root, env=env, timeout=240))
            applications.check(case, report["records"])
            return report["invocation_us"]

        # Warm the two independent compiler caches before measuring. Each
        # operation still uses a new guest and reopens the durable workspace.
        launch("node-io", "warm")
        for cpus in (8, 16):
            smp = root / f"smp-{cpus}"
            smp.mkdir(mode=0o700)
            env = dict(os.environ, CELLULE_UNKERNEL_CACHE=str(smp))

            def cycle(start, count):
                command = [binary, "workspace", "cycle", root / f"data-{cpus}", key,
                           str(cpus), str(start), str(count)]
                raw = run(checkpoint_cpus, command, cwd=ROOT, env=env, timeout=300 + 20 * count)
                report = json.loads(raw)
                check_batch(report, cpus, start, count)
                return report

            # Reopen the same durable state in every process. Every build
            # gets a fresh guest, even when stressing successive generations.
            start = 0
            for index in range(5 if unrestricted else 1):
                primer = cycle(start, 2)
                began = time.monotonic_ns()
                future = pool.submit(cycle, start + 2, 32)
                invocation = launch("npm-build", f"build-{cpus}-{index}")
                report = future.result()
                wall = (time.monotonic_ns() - began + 999) // 1000
                overlap = overlap_us(report, invocation, wall)
                reopened = cycle(start + 34, 1)
                result = dict(image=suite.image, rootfs_sha256=disk_hash, case="npm-build",
                              build_cpus=build_cpus, build_nice_increment=0 if unrestricted else 6,
                              scheduling="unrestricted" if unrestricted else "controlled",
                              checkpoint_cpus=checkpoint_cpus, unrestricted=unrestricted,
                              primer=primer, concurrent=report, invocation_us=invocation,
                              wall_us=wall, minimum_overlap_us=overlap, reopened=reopened)
                suffix = f"-{index}" if unrestricted else ""
                (output / f"mixed-{cpus}{suffix}.json").write_text(json.dumps(result, indent=2))
                start = reopened["after_rollback"]
                print(f"{cpus} vCPUs through generation {start}: npm build and checkpoints "
                      f"overlapped for >= {overlap} us", flush=True)


def stage_summary(report, rounds):
    counts = (1, 3, 4, 16, 32)
    samples = report["samples"]
    expected = [(r, reverse, files) for r in range(rounds) for reverse in (False, True)
                for files in (counts[::-1] if reverse else counts)]
    if (report["bytes"] != 65536 or len(samples) != len(expected)
            or any(type(s["round"]) is not int or type(s["reverse"]) is not bool
                   or type(s["files"]) is not int or type(s["elapsed_us"]) is not int
                   or s["elapsed_us"] <= 0 or (s["round"], s["reverse"], s["files"]) != key
                   for s, key in zip(samples, expected))):
        raise ValueError("invalid cold staging measurements")
    result = []
    for reverse in (False, True):
        for files in counts:
            times = sorted(s["elapsed_us"] for s in samples if s["files"] == files and s["reverse"] == reverse)
            result.append(dict(files=files, reverse=reverse, p50_us=times[(rounds - 1) // 2],
                               p95_us=times[(95 * rounds - 1) // 100]))
    return result


def stage_pair(binary, kernel, output, cache, profiles, cached):
    """Keep kernel load time separate. Every timed sample still starts at guest boot."""
    summaries = {}
    for profile in profiles:
        env = dict(os.environ, CELLULE_UNKERNEL_CACHE=cache, CELLULE_UNKERNEL_FILE_PROFILE=profile)
        raw = subprocess.check_output([binary, "stage", kernel, "20"], env=env, cwd=ROOT, timeout=900)
        report = json.loads(raw)
        if (report["profile"] != profile or report["cache_hit"] is not cached
                or type(report["load_us"]) is not int or report["load_us"] <= 0):
            raise ValueError("unexpected staging profile or compiler cache state")
        summaries[profile] = report["summary"] = stage_summary(report, 20)
        # Preserve the original portable report path for existing readers.
        name = "staging" if profile == "portable" else profile
        if cached:
            name += "-cached"
        (output / f"{name}.json").write_text(json.dumps(report, indent=2))
    return [dict(first=profiles[0], files=p["files"], reverse=p["reverse"],
                 portable_us=p["p95_us"], compute_us=c["p95_us"])
            for p, c in zip(summaries["portable"], summaries["compute"])]


def staging(binary, kernel, output):
    profiles = ("portable", "compute")
    with tempfile.TemporaryDirectory() as cache:
        results = stage_pair(binary, kernel, output, cache, profiles, False)
        results += stage_pair(binary, kernel, output, cache, profiles[::-1], True)
    (output / "p95.json").write_text(json.dumps(results, indent=2))
    for row in results:
        if row["files"] >= 16:
            print(row, flush=True)


def performance(binary, kernel, output):
    """Keep both raw processes and the summary, with independent guest data."""
    with tempfile.TemporaryDirectory() as directory:
        root = Path(directory).resolve()
        cache = root / "cache"
        runs = []
        # Match the paired suite and pool 120 publications of each kind.
        # With only 40, nearest-rank p99 is always the single worst sample.
        for hit in (False, True):
            run = compare.measure(binary, kernel, root / ("warm" if hit else "cold"),
                                  60, 1, "parallel-cached-jit", cache=cache, hit=hit)
            if "prepared_startup_us" not in run:
                raise ValueError("missing prepared startup timing")
            runs.append(run)
        report = dict(runs=runs, summary=compare.summarize(runs))
        (output / "performance.json").write_text(json.dumps(report, indent=2))
        print(json.dumps(report["summary"]), flush=True)


def restore_summary(run, profile, rounds):
    """Separate the first guest from subsequent boots on the same image."""
    enabled = profile == "restore-jit-cache"
    if (run.get("profile") != profile or run.get("compiler_threads") != 4
            or run.get("cache_hit") is not False or run.get("rewrite_hit") is not False):
        raise ValueError("unexpected restore profile or warm kernel cache")
    counters = ("installed", "reused", "cache_hits", "compile_ns")
    stats = run.get("jit")
    if (not isinstance(stats, dict)
            or any(type(stats.get(k)) is not int or stats[k] < 0 for k in
                   (*counters, "cache_bytes", "peak_vm_bytes", "binding_limit", "rejected", "exhausted"))
            or stats["binding_limit"] or stats["rejected"] or stats["exhausted"]
            or not 0 < stats["peak_vm_bytes"] <= 16 << 20
            or stats["cache_bytes"] > 8 << 20 or bool(stats["cache_bytes"]) != enabled
            or bool(stats["cache_hits"]) != enabled):
        raise ValueError("invalid guest JIT budgets or cache state")
    rows = run.get("restores")
    if (not isinstance(rows, list) or len(rows) != rounds or rounds < 2
            or any(not isinstance(row, dict)
                   or any(type(row.get(k)) is not int or row[k] < 0
                          for k in (*counters, "startup_us", "elapsed_us"))
                   or not 0 < row["startup_us"] <= row["elapsed_us"]
                   or not row["installed"] or not row["compile_ns"]
                   or row["cache_hits"] + row["reused"] > row["installed"] for row in rows)
            or any(sum(row[k] for row in rows) > stats[k] for k in counters)
            or enabled != any(row["cache_hits"] for row in rows[1:])):
        raise ValueError("invalid guest restore activity")
    return dict(first=rows[0], subsequent={
        **{k: compare.percentiles([r[k] for r in rows[1:]])
           for k in ("startup_us", "elapsed_us", "compile_ns")},
        **{k: sum(r[k] for r in rows[1:]) for k in ("installed", "reused", "cache_hits")},
    })


def restore_performance(binary, kernel, output, rounds=20):
    profiles = ["restore-jit", "restore-jit-cache"]
    runs = []
    with tempfile.TemporaryDirectory() as tmp:
        for i, profile in enumerate(profiles + profiles[::-1]):
            directory = Path(tmp).resolve() / str(i)
            directory.mkdir(mode=0o700)
            run = compare.execute(directory, [binary, kernel, directory, str(rounds), "1",
                                              profile, directory / "cache"])
            summary = restore_summary(run, profile, rounds)
            runs.append(dict(run=run, summary=summary))
            print(profile, json.dumps(summary), flush=True)
    (output / "restores.json").write_text(json.dumps(runs, indent=2))


def ninep_summary(report, rounds):
    """Check the complete order, including both ends of the size sweep."""
    expected = [(r, rev, n, op) for r in range(rounds) for rev in (False, True)
                for n in ((96, 16, 1) if rev else (1, 16, 96)) for op in ("metadata", "read", "write")]
    rows = report["samples"]
    if (report["bytes"] != 65536 or len(rows) != len(expected)
            or any(type(row["round"]) is not int or type(row["reverse"]) is not bool
                   or type(row["files"]) is not int or type(row["elapsed_us"]) is not int
                   or row["elapsed_us"] <= 0
                   or (row["round"], row["reverse"], row["files"], row["case"]) != key
                   for row, key in zip(rows, expected))):
        raise ValueError("invalid 9P measurements")
    return [dict(case=op, files=n, reverse=rev, us=compare.percentiles(
        row["elapsed_us"] for row in rows if (row["case"], row["files"], row["reverse"]) == (op, n, rev)))
        for rev in (False, True) for n in (1, 16, 96) for op in ("metadata", "read", "write")]


def ninep(binary, kernel, output):
    with tempfile.TemporaryDirectory() as tmp:
        env = dict(os.environ, CELLULE_UNKERNEL_CACHE=tmp)
        data = subprocess.check_output([binary, "stage", kernel, "20", "--ninep"],
                                       env=env, cwd=ROOT, timeout=1200)
    report = json.loads(data)
    report["summary"] = ninep_summary(report, 20)
    (output / "guest.json").write_text(json.dumps(report, indent=2))


def publication_timings(runs):
    """Separate transaction stalls from guest work without dropping slow commits."""
    result = {}
    for name, metric in (("fork", "fork_write_save_us"), ("reopen", "reopen_read_save_us")):
        index = compare.METRICS.index(metric)
        samples = [(row[index], writes[name]) for run in runs
                   for row, writes in zip(run["samples"], run["publications"])]
        # Capture, seal, publish and sync are disjoint periods. Subtract
        # them per command, never by subtracting unrelated percentiles.
        result[name] = {key: compare.percentiles(write[key] for _, write in samples)
                        for key in compare.PHASES}
        result[name]["outside_save_us"] = compare.percentiles(
            total - sum(write[key] for key in compare.PHASES) for total, write in samples)
    return result


def paired_performance(binary, baseline, kernel, output, rounds=60):
    """Four balanced pairs on one native runner. No shared compiler or guest state."""
    binaries = {"baseline": baseline, "candidate": binary}
    hashes = {name: digest(path) for name, path in binaries.items()}
    if hashes["baseline"] == hashes["candidate"]:
        raise ValueError("identical comparison binaries")
    affinity = sorted(os.sched_getaffinity(0))
    runs = {key: [] for key in binaries}
    order = ["baseline", "candidate", "candidate", "baseline",
             "candidate", "baseline", "baseline", "candidate"]
    with tempfile.TemporaryDirectory() as tmp:
        for i, name in enumerate(order):
            run = compare.measure(binaries[name], kernel, Path(tmp) / str(i), rounds, 1, "parallel-cached-jit")
            if "prepared_startup_us" not in run or sorted(os.sched_getaffinity(0)) != affinity:
                raise ValueError("missing startup samples or runner CPU assignment changed")
            runs[name].append(run)
    summaries = {name: compare.summarize(group) for name, group in runs.items()}

    def compare_pair(old, new):
        ratios = {"sustained_calls": new["sustained_shell"]["calls_per_second"] /
                  old["sustained_shell"]["calls_per_second"]}
        ratios["compile_ns"] = new["jit_cost"]["compile_ns"] / old["jit_cost"]["compile_ns"]
        for key in ("file_us", "prepared_startup_us", "reopen_read_save_us", "fork_write_save_us"):
            ratios[key] = new[key]["p95"] / old[key]["p95"]
        return ratios

    ratios = compare_pair(summaries["baseline"], summaries["candidate"])
    pairs = [compare_pair(compare.summarize([old]), compare.summarize([new]))
             for old, new in zip(runs["baseline"], runs["candidate"])]
    report = dict(binaries=hashes, affinity=affinity, order=order, rounds=rounds, runs=runs, summary=summaries,
                  candidate_over_baseline=ratios, pair_ratios=pairs,
                  publication_timings={name: publication_timings(group) for name, group in runs.items()})
    (output / "paired.json").write_text(json.dumps(report, indent=2))
    print(json.dumps(ratios), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("applications", "repository", "dependencies", "checkpoints", "staging",
                                        "mixed", "performance", "ninep", "paired"))
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path, help="new directory for JSON reports only")
    parser.add_argument("--bundle", type=Path, help="prepared dependencies or workspace image directory")
    parser.add_argument("--baseline", type=Path, help="native comparison binary for paired runs")
    parser.add_argument("--expect-arch", choices=ELF_MACHINES, required=True)
    parser.add_argument("--unrestricted", action="store_true",
                        help="mixed only: run five rounds with inherited CPU affinity and priority")
    counts = parser.add_mutually_exclusive_group()
    counts.add_argument("--commits", type=int, help="total commits split across 2, 8 and 16 vCPUs")
    counts.add_argument("--rounds", type=int, help="commits per guest CPU count or samples per paired process")
    args = parser.parse_args()
    if (args.suite in ("dependencies", "workspace")) != (args.bundle is not None):
        parser.error("dependencies and workspace require --bundle and other suites forbid it")
    if (args.suite == "paired") != (args.baseline is not None):
        parser.error("paired requires --baseline and other suites forbid it")
    if args.unrestricted and args.suite != "mixed":
        parser.error("--unrestricted requires mixed")
    if args.suite == "paired":
        if args.commits is not None or args.rounds not in (None, 60, 100):
            parser.error("paired accepts only --rounds 60 or 100")
        args.rounds = args.rounds or 60
    elif args.rounds is not None or args.commits is not None:
        if args.suite != "checkpoints":
            parser.error("commit counts apply only to checkpoints")
        try:
            allocation(args.rounds, args.commits)
        except ValueError as error:
            parser.error(str(error))
    else:
        args.rounds = 20
    binary = args.binary.resolve()
    require_native(binary, args.expect_arch)
    if args.suite != "checkpoints":
        kernel, expected = HERE / "unkernel.wasm", BASE_KERNEL
    else:
        kernel, expected = HERE / "smp.wasm", SMP_SHA256
    if digest(kernel) != expected:
        raise ValueError(f"unexpected {kernel.name} digest")
    if args.suite == "mixed" and digest(HERE / "smp.wasm") != SMP_SHA256:
        raise ValueError("unexpected smp.wasm digest")
    args.output.mkdir(mode=0o700, parents=True, exist_ok=False)
    (args.output / "host.json").write_text(json.dumps({
        "os": platform.system(), "arch": platform.machine(), "kernel_sha256": expected,
        "binary_sha256": digest(binary), "suite": args.suite,
        **({"smp_kernel_sha256": SMP_SHA256} if args.suite == "mixed" else {}),
    }, indent=2))
    if args.suite == "applications":
        applications.run(binary, kernel, args.output)
    elif args.suite == "repository":
        repository.run(binary, kernel, args.output)
    elif args.suite == "dependencies":
        dependencies.run(binary, kernel, args.output, args.bundle)
    elif args.suite == "workspace":
        workspace_ci.run(binary, kernel, args.output, args.bundle)
    elif args.suite == "paired":
        baseline = args.baseline.resolve()
        require_native(baseline, args.expect_arch)
        paired_performance(binary, baseline, kernel, args.output, args.rounds)
    elif args.suite == "ninep":
        ninep(binary, kernel, args.output)
    elif args.suite == "performance":
        performance(binary, kernel, args.output)
        restore_performance(binary, kernel, args.output)
    elif args.suite == "staging":
        staging(binary, kernel, args.output)
    elif args.suite == "mixed":
        suite = next(s for s in applications.SUITES if s.image == applications.NODE)
        with tempfile.TemporaryDirectory() as tmp:
            disk = Path(tmp).resolve() / "root.ext4"
            disk_hash = applications.prepare(suite, disk)
            mixed(binary, kernel, disk, disk_hash, args.output, unrestricted=args.unrestricted)
    else:
        checkpoints(binary, args.output, args.rounds, args.commits)


if __name__ == "__main__":
    main()
