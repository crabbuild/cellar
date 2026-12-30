# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Validate a completed policy_matrix log or JSONL file and print Markdown."""

import argparse
import json
from pathlib import Path
from statistics import median

POLICIES = ("Automatic", "LeaderPreferred", "FollowerPreferred",
            "NearestReplica", "LeastLoaded", "Adaptive")
WORKLOADS = ("Point", "Aggregate", "RoutedMixed")


def read_phases(path):
    phases = {}
    leaders = {}
    for line in path.read_text().splitlines():
        if line.startswith("ROUTING "):
            line = line[len("ROUTING "):]
        elif not line.startswith("{"):
            continue
        row = json.loads(line)
        rf, workload, policy, number = key = tuple(
            row[field] for field in ("rf", "workload", "policy", "round"))
        counts = (90, 10) if workload == "RoutedMixed" else (450, 0)
        if (rf not in (3, 5) or workload not in WORKLOADS or policy not in POLICIES
                or number not in range(1, 7) or key in phases
                or (row["reads"], row["writes"]) != counts
                or not 1 <= row["leader"] <= rf
                or leaders.setdefault(rf, row["leader"]) != row["leader"]
                or len(row["served"]) != rf or min(row["served"]) < 0
                or sum(row["served"]) != row["reads"] or row["elapsed_us"] <= 0):
            raise ValueError(f"invalid or duplicate phase {key}")
        for kind in ("read", "write"):
            times = row[kind + "_us"]
            if (len(times) != (3 if row[kind + "s"] else 0)
                    or sorted(times) != times
                    or any(t < 0 or t > row["elapsed_us"] for t in times)):
                raise ValueError(f"invalid {kind} percentiles in {key}")
        phases[key] = row
    if len(phases) != 2 * len(WORKLOADS) * len(POLICIES) * 6:
        raise ValueError(f"incomplete run with {len(phases)} phases")
    return phases


def rate(row):
    return (row["reads"] + row["writes"]) * 1_000_000 / row["elapsed_us"]


def summary(phases):
    for workload in WORKLOADS:
        print(f"\n### {workload if workload != 'RoutedMixed' else 'Mixed with delegated writes'}\n")
        mixed = workload == "RoutedMixed"
        columns = ["RF", "Policy", "Ops/s", "Paired Δ", "Read p50", "Read p95",
                   "Paired p95 Δ", "Read p99", "Followers"]
        if mixed:
            columns += ["Write p50", "Write p95"]
        print("| " + " | ".join(columns) + " |")
        print("|---|---|" + "---:|" * (len(columns) - 2))
        for rf in (3, 5):
            for policy in POLICIES:
                rows = [phases[rf, workload, policy, i] for i in range(1, 7)]
                if policy == "Automatic":
                    baseline = rows

                def change(metric):
                    if policy == "Automatic":
                        return "—"
                    return f"{median(metric(r) / metric(b) - 1 for r, b in zip(rows, baseline)):+.1%}"

                def latency(i, kind="read_us"):
                    return f"{median(row[kind][i] for row in rows) / 1000:.2f}"

                share = median(1 - r["served"][r["leader"] - 1] / r["reads"] for r in rows)
                values = [str(rf), policy, f"{median(map(rate, rows)):.1f}", change(rate),
                          latency(0), latency(1), change(lambda r: r["read_us"][1]),
                          latency(2), f"{share:.1%}"]
                if mixed:
                    values += [latency(0, "write_us"), latency(1, "write_us")]
                print("| " + " | ".join(values) + " |")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("path", type=Path)
    parser.add_argument("--jsonl", type=Path)
    args = parser.parse_args()
    phases = read_phases(args.path)
    if args.jsonl:
        args.jsonl.write_text("".join(json.dumps(r, separators=(",", ":")) + "\n"
                                      for r in phases.values()))
    summary(phases)
