# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Compare portable kernel compiler profiles across real process restarts."""
import argparse
import json
from pathlib import Path
import platform
import tempfile

from compare import HERE, METRICS, digest, measure as run_host, summarize


def measure(binary, kernel, root, profile, rounds, hit):
    # Only compiler files survive the restart. Guest state starts empty.
    cache = root / profile
    directory = root / (profile + ("-restart" if hit else "-first"))
    report = run_host(binary, kernel, directory, rounds, 1, profile, cache=cache, hit=hit)
    report["summary"] = summarize([report])
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scratch", required=True, type=Path)
    parser.add_argument("--cellule", type=Path, default=Path("target/release/examples/unkernel-compare"))
    parser.add_argument("--rounds", type=int, choices=range(1, 101), default=20)
    args = parser.parse_args()
    kernel = HERE / "unkernel.wasm"
    binary = args.cellule.resolve(strict=True)
    with tempfile.TemporaryDirectory(dir=args.scratch.resolve(strict=True)) as tmp:
        root = Path(tmp)
        profiles = ("portable", "serial", "compute", "compact-compute", "parallel",
                    "parallel-compact-compute", "parallel-cached-jit",
                    "cached-jit", "cached-jit-fast", "cached-jit-chained")
        reports = [measure(binary, kernel, root, profile, args.rounds, hit)
                   for hit in (False, True)
                   for profile in (reversed(profiles) if hit else profiles)]
    print(json.dumps(dict(host=platform.platform(), cpus=1, memory_mib=256,
                          kernel_sha256=digest(kernel), binary_sha256=digest(binary),
                          metrics=METRICS, runs=reports), indent=2))


if __name__ == "__main__":
    main()
