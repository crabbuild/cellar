# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Validate raw trials and compare only paired observations."""

import argparse
import csv
import hashlib
import json
import math
from collections import defaultdict
from pathlib import Path
from statistics import median

SERVERS = ("n1", "n2", "n3")
CASES = [("serial", 1), ("hot", 16), ("direct", 24), ("routed", 24), ("read", 24)]


def schedule(cycles, suite, transport=None):
    """Rotate the hot owner and order, reversing order on alternate cycles."""
    if transport not in (None, "default", "http", "stream"):
        raise ValueError("invalid comparison transport")
    groups = [(transport or "http", ["baseline", "candidate", "cello"])]
    if transport == "default":
        groups = [("default", ["candidate", "cello"])]
    elif transport is None and suite == "full":
        groups.append(("default", ["candidate", "cello"]))
    plan = []
    for cycle in range(cycles):
        for rotation in range(3):
            for mode, group in groups:
                order = group[rotation % len(group) :] + group[: rotation % len(group)]
                if cycle % 2:
                    order.reverse()
                for engine in order:
                    plan.append(
                        {
                            "id": f"{cycle}-{rotation}-{mode}-{engine}",
                            "cycle": cycle,
                            "rotation": rotation,
                            "mode": mode,
                            "engine": engine,
                        }
                    )
    return plan


def ready(members):
    return set(members) == set(SERVERS) and all(
        m["state"] == "open"
        and sorted(m["ensemble"] or []) == sorted(set(SERVERS) - {node})
        for node, m in members.items()
    )


def require(ok, message):
    if not ok:
        raise ValueError(message)


def validate_guests(meta):
    for node in (*SERVERS, "n4"):
        guest = meta["guests"][node]
        require(
            guest["vcpus"] == 2
            and 3_600_000 <= guest["memory_kib"] <= 4 * 2**20
            and guest["disk_bytes"] == 20 * 2**30,
            f"unexpected resources on {node}",
        )


def validate_fleet(data, spec, meta):
    require(data["spec"] == spec, "wrong trial")
    paired = meta.get("paired_depth")
    if paired is not None:
        require(
            meta["suite"] == "services" and meta["transport"] == spec["mode"] == "stream"
            and type(paired) is int and paired in (1, 2, 4, 8)
            and meta.get("candidate_pipeline") is None,
            "invalid paired stream depth",
        )
    samples = data["samples"]
    require(samples, "no host samples")
    snapshots = [data["initial"], *(s["members"] for s in samples), data["end"]]
    require(all(ready(m) for m in snapshots), "unstable membership")
    for i, node in enumerate(SERVERS):
        epochs = {m[node]["epoch"] for m in snapshots}
        require(len(epochs) == 1 and None not in epochs, f"{node} epoch changed")
        require(
            any(m[node]["active"] or m[node]["may_have_fleet_acks"] for m in snapshots),
            f"{node} did not activate",
        )
        state = data["nodes"][node]
        require(
            state.get("paired_launch") == (None if paired is None else f"stream {paired}"),
            f"{node} paired launch mismatch",
        )
        if paired is not None and spec["engine"] != "cello":
            require(state.get("observed_pipeline") == paired, f"{node} observed pipeline mismatch")
        expected_depth = (
            meta.get("candidate_pipeline") if spec["engine"] == "candidate" else None
        )
        require(
            expected_depth in (None, 2, 4, 8)
            and state.get("pipeline") == expected_depth,
            f"{node} pipeline mismatch",
        )
        # The override is a request. Check the independently observed startup
        # value when available. Old binaries did not log their default depth.
        if "observed_pipeline" in state and spec["engine"] != "cello":
            observed = state["observed_pipeline"]
            if expected_depth is not None or (
                meta.get("transport") and observed is not None
            ):
                require(
                    observed == (paired or expected_depth or 4),
                    f"{node} observed pipeline mismatch",
                )
        if meta.get("transport") in ("http", "stream") and spec["engine"] != "cello":
            require(
                state.get("transport") == spec["mode"],
                f"{node} transport mismatch",
            )
            if spec["mode"] == "stream":
                require(expected_depth in (None, 4), "stream pipeline mismatch")
        if meta["suite"] != "services":
            require(state["owned"] == 32 + int(i == spec["rotation"]), f"{node} ownership")
        require(
            state["pressured"] is False and state["errors"] == 0, f"{node} unhealthy"
        )
        require(
            all(
                state["replica_kib"].get(other, 0) > 16
                for other in SERVERS
                if other != node
            ),
            f"{node} missing follower data",
        )


def validate(data, spec, meta):
    validate_fleet(data, spec, meta)
    cases = CASES[:1] if meta["suite"] == "serial" else CASES
    *phases, audit = data["rows"]
    primitive = meta.get("primitive", "kv")
    require(
        ("primitive" not in meta and "primitive" not in audit)
        or (primitive in ("kv", "sql") and audit.get("primitive") == primitive),
        "storage primitive mismatch",
    )
    expected = [(name, c, warm) for name, c in cases for warm in (True, False)]
    require(
        [(r["case"], r["clients"], r["warm"]) for r in phases] == expected,
        "wrong phases",
    )
    for row in phases:
        n = row["count"]
        elapsed = row["seconds"]
        require(
            n > 0
            and elapsed >= (1 if row["warm"] else meta["seconds"])
            and math.isclose(row["rps"], n / elapsed),
            "inconsistent throughput",
        )
        require(
            0
            < row["p50_ms"]
            <= row["p95_ms"]
            <= row["p99_ms"]
            <= row["max_ms"]
            < math.inf,
            "invalid latency",
        )
        require(
            len(row["by_owner"]) == 3
            and sum(row["by_owner"]) == n
            and min(row["by_owner"]) >= 0,
            "owner totals",
        )
        if row["case"] in ("serial", "hot"):
            require(row["by_owner"][spec["rotation"]] == n, "hot owner changed")
        else:
            require(min(row["by_owner"]) > 0, "missing owner")
        require(0 <= row["remote"] <= n, "invalid remote count")
        if row["case"] in ("routed", "read"):
            # Also validate historical clients with independent routing sequences.
            require(abs(row["remote"] - n * 2 / 3) <= min(64, n * 0.025), "routing mix")
        else:
            require(row["remote"] == 0, "unexpected forwarding")
    counts = audit["final_counts"]
    writes = sum(r["count"] for r in phases if r["case"] != "read")
    require(
        audit["verified_entities"] == len(counts) == 97
        and min(counts) >= 1
        and sum(counts) == 97 + writes,
        "write audit mismatch",
    )
    require(
        counts[-1]
        == 1 + sum(r["count"] for r in phases if r["case"] in ("serial", "hot")),
        "hot counter mismatch",
    )
    # A barrier may release multiple outputs. This application produces one
    # gated reply per write, including seeding and warm-up, and none on reads.
    if spec["engine"] != "cello":
        for i, node in enumerate(SERVERS):
            decisions = data["nodes"][node].get("decisions")
            if decisions is None:  # Earlier binaries lack the breakdown.
                continue
            gates = decisions["default"]
            fleet, bucket, unknown = (gates[k] for k in ("fleet", "bucket", "unknown"))
            expected = sum(counts[(i - spec["rotation"]) % 3 :: 3])
            require(
                fleet["accepted"] > 0
                and unknown["accepted"] == unknown["released_outputs"] == 0
                and all(
                    g["rejected"] == g["refused_outputs"] == 0
                    and 0 <= g["accepted"] <= g["released_outputs"]
                    for g in (fleet, bucket, unknown)
                )
                and fleet["released_outputs"] + bucket["released_outputs"] == expected,
                f"{node} proof mismatch",
            )
    return [row for row in phases if not row["warm"]]


def host(samples):
    total = sum(s["interval"] for s in samples)
    result = {
        k: sum(s[k] * s["interval"] for s in samples) / total
        for k in ("load1", "busy", "disk_mbps", "other_cores")
    }
    result["swapout_mib"] = samples[-1]["swapout_mib"]
    return result


def summarize(rows):
    groups = defaultdict(dict)
    for r in rows:
        key = (r["mode"], r["case"], r["cycle"], r["rotation"])
        groups[key][r["engine"]] = r
    pairs = defaultdict(list)
    for (mode, case, _, _), group in groups.items():
        for ref in ["cello"] if mode == "default" else ["baseline", "cello"]:
            pairs[mode, case, ref].append((group["candidate"], group[ref]))
    result = []
    for (mode, case, ref), trials in pairs.items():
        speed = [a["rps"] / b["rps"] for a, b in trials]
        summary = {
            "mode": mode,
            "case": case,
            "reference": ref,
            "pairs": len(speed),
            "candidate_rps": median(a["rps"] for a, b in trials),
            "reference_rps": median(b["rps"] for a, b in trials),
            "paired_rps_ratio": median(speed),
            "low": min(speed),
            "high": max(speed),
            "background_core_delta": median(
                a["other_cores"] - b["other_cores"] for a, b in trials
            ),
        }
        for percentile in ("p50", "p95", "p99"):
            field = percentile + "_ms"
            summary["candidate_" + field] = median(a[field] for a, _ in trials)
            summary["reference_" + field] = median(b[field] for _, b in trials)
            summary[f"paired_{percentile}_ratio"] = median(
                a[field] / b[field] for a, b in trials
            )
        summary["wins_rps_and_p99"] = sum(
            a["rps"] > b["rps"] and a["p99_ms"] < b["p99_ms"] for a, b in trials
        )
        result.append(summary)
    return result


def write_csv(path, rows):
    with path.open("w", newline="") as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def checksum(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def report(out):
    files = json.loads((out / "checksums.json").read_text())

    def read(name):
        path = out / name
        raw = path.read_bytes()
        require(hashlib.sha256(raw).hexdigest() == files[name], f"{name} changed")
        return json.loads(raw)

    meta = read("manifest.json")
    require(
        meta["suite"] in ("serial", "full")
        and meta["cycles"] >= 1
        and 1 <= meta["seconds"] <= 300,
        "bad settings",
    )
    require(
        meta["plan"] == schedule(meta["cycles"], meta["suite"], meta.get("transport")),
        "incomplete schedule",
    )
    validate_guests(meta)
    rows = []
    for spec in meta["plan"]:
        name = spec["id"] + ".json"
        data = read(name)
        try:
            phases = validate(data, spec, meta)
        except ValueError as error:
            raise ValueError(f"{name}: {error}") from error
        load = host(data["samples"])
        for row in phases:
            rows.append(
                dict(
                    **spec, **row, primitive=meta.get("primitive", "kv"),
                    rps_per_vcpu=row["rps"] / 6, **load
                )
            )
    summary = summarize(rows)
    for row in summary:
        row["primitive"] = meta.get("primitive", "kv")
    write_csv(out / "trials.csv", rows)
    write_csv(out / "summary.csv", summary)
    for row in summary:
        print(
            "{mode:7} {case:7} vs {reference:9} RPS {paired_rps_ratio:.3f}x "
            "[{low:.3f}, {high:.3f}] p99 {paired_p99_ratio:.3f}x "
            "both improved in {wins_rps_and_p99}/{pairs} pairs".format(**row)
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    report(parser.parse_args().out)
