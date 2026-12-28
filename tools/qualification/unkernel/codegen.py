# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""Compare portable kernel compiler profiles across real process restarts."""
import argparse
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import time

from compare import HERE, METRICS, digest, summarize


def check(report, profile, rounds, hit):
    rows = report["samples"]
    if (report["profile"] != profile or report["cache_hit"] is not hit
            or report["rewrite_hit"] is not hit or type(report["compile_us"]) is not int
            or report["compile_us"] <= 0):
        raise ValueError("unexpected profile, compilation time or cache reuse")
    if (not isinstance(rows, list) or len(rows) != rounds or
            any(not isinstance(row, list) or len(row) != len(METRICS)
                or any(type(v) is not int or v < 0 for v in row)
                or row[2] > row[3] for row in rows)):
        raise ValueError("invalid guest samples")


def measure(binary, kernel, root, profile, rounds, hit):
    # Only compiler files survive the restart. Guest state starts empty.
    cache = root / profile
    directory = root / (profile + ("-restart" if hit else "-first"))
    directory.mkdir()
    start = time.monotonic()
    args = [binary, kernel, directory, str(rounds), "1", profile, cache]
    with tempfile.TemporaryFile(dir=directory) as out:
        with subprocess.Popen(args, stdout=out) as process:
            _, status, usage = os.wait4(process.pid, 0)
            process.returncode = os.waitstatus_to_exitcode(status)
            if process.returncode:
                raise subprocess.CalledProcessError(process.returncode, args)
        elapsed = time.monotonic() - start
        out.seek(0)
        report = json.load(out)
    check(report, profile, rounds, hit)
    report.update(seconds=elapsed, cpu_seconds=usage.ru_utime + usage.ru_stime,
                  peak_rss_bytes=usage.ru_maxrss * (1 if sys.platform == "darwin" else 1024))
    report["summary"] = summarize([report])
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scratch", required=True, type=Path)
    parser.add_argument("--cellar", type=Path, default=Path("target/release/examples/unkernel-compare"))
    parser.add_argument("--rounds", type=int, choices=range(1, 101), default=20)
    args = parser.parse_args()
    kernel = HERE / "unkernel.wasm"
    binary = args.cellar.resolve(strict=True)
    with tempfile.TemporaryDirectory(dir=args.scratch.resolve(strict=True)) as tmp:
        root = Path(tmp)
        reports = [measure(binary, kernel, root, profile, args.rounds, hit)
                   for profile, hit in [("portable", False), ("serial", False),
                                        ("compute", False), ("compute", True),
                                        ("serial", True), ("portable", True)]]
    print(json.dumps(dict(host=platform.platform(), cpus=1, memory_mib=256,
                          kernel_sha256=digest(kernel), binary_sha256=digest(binary),
                          metrics=METRICS, runs=reports), indent=2))


if __name__ == "__main__":
    main()
