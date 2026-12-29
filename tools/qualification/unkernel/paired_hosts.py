# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""One runner, four exact revisions, matched guests and independent caches."""

import json
from pathlib import Path
import platform
import sys
import tempfile

import codegen
import compare


def main():
    builds = Path(sys.argv[1]).resolve(strict=True)
    revisions = dict(line.split() for line in (builds / "heads").read_text().splitlines())
    kernel = compare.HERE / "unkernel.wasm"
    rounds = 20
    with tempfile.TemporaryDirectory(dir=builds) as temp:
        root = Path(temp)
        reference, images = compare.reference(root / "wk")
        order = ["main", "cpu", "ram", "wasmkernel", "combined", "portable", "main_compute", "combined_compute"]
        cold = {key: [] for key in order}
        cached = {key: [] for key in order if key != "wasmkernel"}
        binaries = {key: builds / ("combined" if key == "portable" else key.removesuffix("_compute"))
                    for key in order if key != "wasmkernel"}
        binaries["wasmkernel"] = reference
        hashes = {key: compare.digest(path) for key, path in binaries.items()}
        if len({hashes[k] for k in revisions}) != 4:
            raise ValueError("expected four independent Cellar binaries")
        for cycle, sequence in enumerate([order, list(reversed(order))]):
            for name in sequence:
                directory = root / f"{name}-{cycle}"
                if name == "wasmkernel":
                    cold[name].append(compare.measure(reference, images, directory, rounds, 1))
                    continue
                directory.mkdir()
                mode = "portable" if name == "portable" else ("compute" if name.endswith("_compute") else "serial")
                for hit, results in [(False, cold), (True, cached)]:
                    results[name].append(codegen.measure(binaries[name], kernel, directory, mode, rounds, hit))

        def summarize(measurements):
            summaries = {key: compare.summarize(runs) for key, runs in measurements.items()}
            for name, summary in summaries.items():
                if summary["observations"] != 40 or any(summary[m]["p50"] <= 0 for m in compare.METRICS):
                    raise ValueError(f"{name} invalid samples")
                if min(summary["mean_peak_mib"], summary["mean_cpu_seconds"]) <= 0:
                    raise ValueError(f"{name} invalid resource data")
            return summaries

        summary = summarize(cold)
        reuse = summarize(cached)
        rows = {n: compare.compare_profiles(summary["portable"], summary[n])
                for n in ("main", "cpu", "ram", "combined")}
        report = dict(host=platform.platform(), reference=compare.REVISION, revisions=revisions,
                      reference_set=compare.SET, kernel_sha256=compare.digest(kernel), binaries=hashes,
                      metrics=compare.METRICS, memory_mib=256, cpus=1, first=cold, restart=cached,
                      summary=summary, cached_summary=reuse, relative_to_wasmkernel=compare.relative_to_reference(
                              {"wasmkernel": summary["wasmkernel"], "cellar": summary["portable"],
                               "optimized": summary["combined"]}), optimized_over_portable=rows)
        print(json.dumps(report))


if __name__ == "__main__":
    main()
