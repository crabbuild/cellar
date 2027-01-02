# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Check the independent caller windows emitted by raft_named_load.rs."""

from itertools import product
import re

RUSTFS_CASE = "service_registration::sdk::readers::rustfs_independent_readers_verify_named_rpc_through_scale_and_fallback"
CALLS = 12
PATHS = ("Exact", "Named", "Generated")
WINDOW = re.compile(
    r"verified_service_window reader=(1|6) mode=(Active|TargetedOnly) path=(Exact|Named|Generated) "
    rf"providers=([134]) scheduled={CALLS} completed={CALLS} distribution=\[(\d+, \d+, \d+, \d+)\] "
    r"foreground_reads=(\d+) pin_head_pairs=(\d+) max_ms=(\d+)"
)


def observations(output):
    """Each phase joins both readers before changing path, mode or roster."""
    lines = [line for line in output.splitlines() if "verified_service_window" in line]
    phases = list(product((1, 4, 3), ("Active", "TargetedOnly"), PATHS))
    if len(lines) != 2 * len(phases):
        raise ValueError("Incomplete or repeated service windows")
    windows = []
    totals = {path: dict(scheduled=0, completed=0, foreground_reads=0, pin_head_pairs=0, max_ms=0)
              for path in PATHS}
    for index, (providers, mode, path) in enumerate(phases):
        readers = {"1", "6"}
        for line in lines[2 * index:2 * index + 2]:
            match = WINDOW.fullmatch(line)
            if not match:
                raise ValueError("Invalid or unfinished service window")
            reader, observed_mode, observed_path, count, hits, reads, pairs, elapsed = match.groups()
            if reader not in readers or (int(count), observed_mode, observed_path) != (providers, mode, path):
                raise ValueError("Duplicate reader or out-of-order service window")
            readers.remove(reader)
            distribution = list(map(int, hits.split(", ")))
            targets = 1 if path == "Exact" else providers
            if distribution != [CALLS // targets] * targets + [0] * (4 - targets):
                raise ValueError("Service distribution disagrees with the active roster")
            reads, pairs, elapsed = int(reads), int(pairs), int(elapsed)
            # Every call independently resolves and confirms. Only the first
            # two named choices can rebuild a page, adding up to two cuts each.
            max_pairs = 2 * CALLS + (0 if path == "Exact" else 4)
            if not 2 * CALLS <= pairs <= max_pairs or reads < 2 * pairs:
                raise ValueError("Inconsistent foreground service verification reads")
            windows.append(dict(reader=int(reader), mode=mode, path=path, providers=providers,
                                scheduled=CALLS, completed=CALLS, distribution=distribution,
                                foreground_reads=reads, pin_head_pairs=pairs, max_ms=elapsed))
            total = totals[path]
            for key in ("scheduled", "completed", "foreground_reads", "pin_head_pairs"):
                total[key] += windows[-1][key]
            total["max_ms"] = max(total["max_ms"], elapsed)
    return {"summary": totals, "windows": windows}
