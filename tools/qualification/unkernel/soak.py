# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Run one resident Linux host and verify its resource and RSS history."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import statistics
import subprocess
import tempfile


MINUTE = 60_000_000
MIB = 1 << 20


def verify(report, seconds, growth_mib):
    """Compare settled medians after warmup and at the end, before any final trim."""
    history = report["soak"]
    points = history["samples"]
    elapsed = history["elapsed_us"]
    usage = report["governor"]
    if not report["cache_hit"] or not report["rewrite_hit"]:
        raise ValueError("the warmed compiler or rewrite cache was missed")
    if (report["cells"], report["rounds"], report["warm_per_round"]) != (4, 3, 10):
        raise ValueError("unexpected workload")
    if (report["results"]["prepared"]["startup_us"]["n"] != 12
            or report["results"]["warm"]["provider_us"]["n"] != 120
            or usage["peak_checkpoint_bytes"] <= 0 or usage["sampled_cpu_ns"] <= 0):
        raise ValueError("incomplete guest exercise")
    if (history.get("verified_roundtrips") != 2 * report["cells"] * history["cycles"]
            or history.get("payload_bytes") != 65536 + 17
            or report["results"]["prepared"].get("verified_roundtrips") != 2 * report["cells"]):
        raise ValueError("incomplete binary round trips")
    if any(usage[k] != 0 for k in ("guests", "vcpus", "memory_bytes", "checkpoint_bytes",
                                    "cpu_interruptions", "refusals")):
        raise ValueError("unreleased or refused guest resources")
    if elapsed < seconds * 1_000_000 or history["cycles"] < 2:
        raise ValueError("incomplete resident run")
    if (len(points) < 2 or points[0]["cycle"] != 1 or points[-1]["cycle"] != history["cycles"]
            or points[-1]["elapsed_us"] != elapsed
            or points[0]["rss_bytes"] != history["first_settled_rss"]
            or points[-1]["rss_bytes"] != history["last_settled_rss"]):
        raise ValueError("missing endpoints")
    last_time = last_cycle = 0
    for sample in points:
        if (sample["cycle"] <= last_cycle or not 0 < sample["elapsed_us"] - last_time <= 2 * MINUTE
                or not 0 < sample["rss_bytes"] <= history["max_settled_rss"]):
            raise ValueError("invalid or interrupted sampling history")
        last_time, last_cycle = sample["elapsed_us"], sample["cycle"]

    # For a day, compare the second hour against the last. For shorter
    # qualification runs use the second and final quarters instead.
    span = min(60 * MINUTE, elapsed // 4)
    def median(start):
        window = [p["rss_bytes"] for p in points if start <= p["elapsed_us"] < start + span]
        if len(window) < max(2, span // MINUTE - 1):
            raise ValueError("insufficient settled samples")
        return statistics.median(window)

    early = median(span)
    late = median(elapsed - span + 1)
    return {
        "cycles": history["cycles"], "elapsed_us": elapsed, "samples": len(points),
        "window_us": span, "early_median_bytes": early, "late_median_bytes": late,
        "growth_mib": (late - early) / MIB, "max_growth_mib": growth_mib,
        "max_settled_rss_bytes": history["max_settled_rss"],
        "passed": late - early <= growth_mib * MIB,
    }


def run(binary, kernel, output, seconds, growth_mib):
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory(dir=output) as cache:
        env = dict(os.environ, CELLULE_UNKERNEL_TEMPLATES="1", CELLULE_UNKERNEL_GOVERNOR="1",
                   CELLULE_UNKERNEL_CACHE=cache, CELLULE_UNKERNEL_SOAK_SECONDS="0")
        env.pop("CELLULE_UNKERNEL_IMAGE", None)
        with (output / "warmup.json").open("xb") as warmup:
            subprocess.run([binary, "1", "1", "1", kernel], env=env, stdout=warmup, check=True)
        env["CELLULE_UNKERNEL_SOAK_SECONDS"] = str(seconds)
        with (output / "soak.json").open("xb") as data, (output / "progress.log").open("xb") as log:
            with subprocess.Popen([binary, "4", "3", "10", kernel], env=env,
                                  stdout=data, stderr=log) as process:
                manifest = {"pid": process.pid, "os": platform.system(), "arch": platform.machine(),
                            "binary_sha256": digest(binary), "kernel_sha256": digest(kernel),
                            "seconds": seconds, "max_growth_mib": growth_mib}
                (output / "host.json").write_text(json.dumps(manifest, indent=2))
                if process.wait() != 0:
                    raise RuntimeError(f"resident host failed, see {log.name}")
    summary = verify(json.loads((output / "soak.json").read_text()), seconds, growth_mib)
    (output / "summary.json").write_text(json.dumps(summary, indent=2))
    print(json.dumps(summary))
    if not summary["passed"]:
        raise RuntimeError("settled RSS exceeded the configured growth budget")


def digest(path):
    value = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(MIB), b""):
            value.update(chunk)
    return value.hexdigest()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path, help="new private evidence directory")
    parser.add_argument("--kernel", type=Path, default=Path(__file__).with_name("unkernel.wasm"))
    parser.add_argument("--seconds", type=int, default=86400)
    parser.add_argument("--max-growth-mib", type=int, required=True)
    args = parser.parse_args()
    if not 900 <= args.seconds <= 7 * 86400 or args.max_growth_mib < 0:
        parser.error("expected 15 minutes to 7 days and a nonnegative RSS budget")
    run(args.binary.resolve(), args.kernel.resolve(), args.output.resolve(), args.seconds, args.max_growth_mib)
