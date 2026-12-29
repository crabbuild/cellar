# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""Compute same-runner changes for this integration branch only."""
import json
import os
from pathlib import Path
import statistics
import subprocess

from compare import METRICS, summarize


def comparison(baseline, candidate):
    for key in ("host", "cpus", "memory_mib", "reference", "reference_set", "kernel_sha256", "metrics"):
        if baseline[key] != candidate[key]:
            raise ValueError(f"mismatched {key}")
    if baseline["binaries"]["wasmkernel"] != candidate["binaries"]["wasmkernel"]:
        raise ValueError("changed reference binary")
    if baseline["binaries"]["cellar"] == candidate["binaries"]["cellar"]:
        raise ValueError("expected distinct Cellar builds")

    def values(report, name):
        runs = report["runs"][name]
        summary = summarize(runs)
        if len(runs) != 2 or summary["observations"] != 40 or summary != report["summary"][name]:
            raise ValueError(f"unexpected paired results for {name}")
        row = {key: summary[key] for key in ("mean_cpu_seconds", "mean_wall_seconds", "mean_peak_mib")}
        for metric in METRICS:
            for p in ("p50", "p95", "p99"):
                row[f"{metric}_{p}"] = summary[metric][p]
        if name != "wasmkernel":
            row["mean_cold_compile_us"] = statistics.mean(run["compile_us"] for run in runs)
        return row

    results = {}
    for name in ("cellar", "optimized", "compute", "wasmkernel"):
        before = values(baseline, name)
        after = values(candidate, name)
        results[name] = {metric: after[metric] / value for metric, value in before.items()}
    return results


if __name__ == "__main__":
    root = Path(os.environ["RUNNER_TEMP"])
    before = json.loads((root / "before.json").read_text())
    after = json.loads((root / "paired.json").read_text())
    base = subprocess.check_output(["git", "-C", "baseline", "rev-parse", "HEAD"], text=True).strip()
    print(json.dumps(dict(baseline=base, candidate=os.environ["GITHUB_SHA"],
                          candidate_over_baseline=comparison(before, after)), indent=2))
