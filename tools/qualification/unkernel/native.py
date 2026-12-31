# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Run the native Linux application or multi-CPU checkpoint qualification."""

import argparse
import json
import os
from pathlib import Path
import platform
import subprocess
import tempfile

from . import applications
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


def checkpoints(binary, output, rounds):
    """Use independent processes over the same private state, never retry a failed save."""
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        key = root / "key"
        key.write_bytes(os.urandom(32))
        for cpus in CPU_COUNTS:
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
                print(f"{cpus} vCPUs: verified through generation {start + count}", flush=True)
    (output / "summary.json").write_text(json.dumps({
        "cpus": CPU_COUNTS, "per_topology": rounds, "verified_checkpoints": rounds * len(CPU_COUNTS),
    }, indent=2))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("suite", choices=("applications", "checkpoints"))
    parser.add_argument("binary", type=Path)
    parser.add_argument("output", type=Path, help="new directory for JSON reports only")
    parser.add_argument("--expect-arch", choices=ELF_MACHINES, required=True)
    parser.add_argument("--rounds", type=int, help="checkpoint commits per guest CPU count (20 by default)")
    args = parser.parse_args()
    if args.rounds is not None and (args.suite != "checkpoints" or not 2 <= args.rounds <= 10000):
        parser.error("expected 2 to 10000 rounds for the checkpoints suite only")
    binary = args.binary.resolve()
    require_native(binary, args.expect_arch)
    if args.suite == "applications":
        kernel, expected = HERE / "unkernel.wasm", BASE_KERNEL
    else:
        kernel, expected = HERE / "smp.wasm", SMP_SHA256
    if digest(kernel) != expected:
        raise ValueError(f"unexpected {kernel.name} digest")
    args.output.mkdir(mode=0o700, parents=True, exist_ok=False)
    (args.output / "host.json").write_text(json.dumps({
        "os": platform.system(), "arch": platform.machine(), "kernel_sha256": expected,
        "binary_sha256": digest(binary), "suite": args.suite,
    }, indent=2))
    if args.suite == "applications":
        applications.run(binary, kernel, args.output)
    else:
        checkpoints(binary, args.output, args.rounds or 20)


if __name__ == "__main__":
    main()
