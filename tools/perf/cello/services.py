#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Measure durable cell operations, queue deliveries and completed workflows."""

import argparse
import csv
import json
import math
import platform
import subprocess
import time
from pathlib import Path
from statistics import median

if __package__:
    from .analyze import SERVERS, checksum, host, require, validate_fleet, validate_guests
else:
    from analyze import SERVERS, checksum, host, require, validate_fleet, validate_guests

STORAGE = ("sql", "kv", "fs")
CELL_COUNTS = (96, 192, 384)
SERVICES = (*STORAGE, "queue", "workflow")
LATENCIES = ("p50_ms", "p95_ms", "p99_ms", "max_ms")


def plan(families, widths, rounds, transport="default"):
    require(transport in ("default", "http", "stream"), "invalid transport")
    for i in range(rounds):
        for j, family in enumerate(families):
            for width in widths if family in STORAGE else (1,):
                # Cello has no durable per-object filesystem API.
                engines = ["candidate"] if family == "fs" else ["candidate", "cello"]
                if (i + j) % 2:
                    engines.reverse()
                for engine in engines:
                    yield dict(
                        id=f"{i}-{width}-{engine}", cycle=i, rotation=i % 3,
                        engine=engine, primitive=family, width=width, mode=transport,
                    )


def check_proofs(node, decisions):
    require(isinstance(decisions, dict) and "default" in decisions,
            f"{node} missing durability evidence")
    gates = decisions["default"]
    require(
        gates["fleet"]["accepted"] > 0
        and gates["unknown"]["accepted"] == gates["unknown"]["released_outputs"] == 0
        and all(g["refused_outputs"] == g["rejected"] == 0 for g in gates.values()),
        f"{node} invalid fleet evidence",
    )
    return gates


def validate(data, spec, meta):
    validate_fleet(data, spec, meta)
    family = spec["primitive"]
    *phases, audit = data["rows"]
    storage = family in STORAGE
    width = 8 if family == "queue" else spec["width"]
    require(audit["primitive"] == family, "wrong service")
    if storage:
        cells = meta.get("cells", 96)
        require(type(cells) is int and cells in CELL_COUNTS
                and 1 <= meta["clients"] <= cells and cells % meta["clients"] == 0,
                "invalid storage client strides")
        per_node = cells // len(SERVERS)
        expected = [(phase, warm) for phase in ("write", "read") for warm in (True, False)]
        versions = audit["versions"]
        if meta.get("write_boundary"):
            require(data.get("write_versions") == versions
                    and set(data.get("write_decisions", {})) == set(SERVERS),
                    "missing or inconsistent write boundary")
        require(
            len(versions) == audit["verified"] == cells
            and all(type(n) is int and n >= 0 for n in versions)
            and sum(versions) == sum(r["requests"] for r in phases if r["phase"] == "write"),
            "wrong write totals",
        )
    else:
        expected = [("enqueue" if family == "queue" else "create", False)]
        require(
            phases[0]["requests"] == meta["jobs"]
            and audit["verified"] == width * meta["jobs"]
            and phases[0]["seconds"] <= audit["through_verification_s"] < math.inf,
            "unverified result",
        )
        if meta.get("verification_latency"):
            elapsed = audit["through_verification_s"] * 1000
            checked = audit["verification"]
            require(
                0 < checked["p50_ms"] <= checked["p95_ms"] <= checked["p99_ms"]
                <= checked["max_ms"] <= elapsed
                and all(checked[k] >= phases[0][k] for k in LATENCIES),
                "invalid verification latency",
            )
    require([(r["phase"], r["warm"]) for r in phases] == expected, "missing phase")
    for r in phases:
        duration = r["seconds"]
        require(
            0 < duration < math.inf and r["requests"] > 0
            and r["clients"] == meta["clients"] and r["width"] == width
            and math.isclose(r["rps"], r["requests"] / duration)
            and math.isclose(r["ops"], r["rps"] * width)
            and 0 < r["p50_ms"] <= r["p95_ms"] <= r["p99_ms"] <= r["max_ms"] < math.inf,
            "invalid measurement",
        )
        if storage:
            require(duration >= (1 if r["warm"] else meta["seconds"]), "short window")
    for i, node in enumerate(SERVERS):
        state = data["nodes"][node]
        if storage:
            require(state["owned"] == per_node, f"{node} incorrect storage ownership")
        if spec["engine"] == "cello":
            continue
        final = check_proofs(node, state["decisions"])
        if storage:
            # A checkpoint can advance SQLite's data_version during reads.
            # Never credit a later read barrier toward an earlier write.
            proved = final
            if meta.get("write_boundary"):
                proved = check_proofs(node, data["write_decisions"][node])
                require(all(final[k][field] >= proved[k][field] >= 0
                            for k in ("fleet", "bucket")
                            for field in ("accepted", "released_outputs")),
                        f"{node} durability counters regressed")
            writes = sum(versions[(i - spec["rotation"]) % 3 :: 3]) + per_node
            require(sum(proved[k]["released_outputs"] for k in ("fleet", "bucket")) == writes,
                    f"{node} write proof mismatch")
    return [r for r in phases if not r["warm"]], audit


def filename(spec):
    return spec["primitive"] + "-" + spec["id"] + ".json"


def check_target(rows, rounds, target):
    """Count only single-value operations on complete native storage windows."""
    passed = True
    for family in ("sql", "kv"):
        for phase in ("write", "read"):
            rates = [
                row["ops"] for row in rows
                if row["engine"] == "candidate" and row["primitive"] == family
                and row["phase"] == phase and row["operations_per_request"] == 1
            ]
            hits = sum(rate > target for rate in rates)
            print(f"{family} {phase} above {target:g} ops/s in {hits}/{rounds} windows")
            passed &= len(rates) == hits == rounds
    return passed


def compare_pairs(candidate, cello, rounds):
    """Compare matching rounds and identify each rate or latency shortfall."""
    pairs = candidate.keys() & cello.keys()
    if not pairs:
        return {}, ["no complete pairs"]
    rates = ["ops"]
    latencies = list(LATENCIES[:-1])
    example = candidate[min(pairs)]
    if example["verified_per_s"] != "":
        rates.append("verified_per_s")
        if example["verified_p99_ms"] != "":
            latencies.extend("verified_" + k for k in LATENCIES[:-1])
    ratios = {
        k: median(candidate[i][k] / cello[i][k] for i in pairs)
        for k in rates + latencies
    }
    missed = [] if len(pairs) == rounds else ["incomplete pairs"]
    missed.extend(k for k in rates if ratios[k] <= 1)
    missed.extend(k for k in latencies if ratios[k] >= 1)
    return ratios, missed


def report(out, target=None, require_lead=False):
    files = json.loads((out / "checksums.json").read_text())
    require(checksum(out / "manifest.json") == files["manifest.json"], "manifest checksum")
    meta = json.loads((out / "manifest.json").read_text())
    validate_guests(meta)
    schedule = list(plan(meta["families"], meta["widths"], meta["rounds"], meta["transport"]))
    require(meta["plan"] == schedule and meta["suite"] == "services", "wrong schedule")
    rows, failed = [], []
    for spec in schedule:
        name = filename(spec)
        require(checksum(out / name) == files[name], "trial checksum")
        data = json.loads((out / name).read_text())
        if "failure" in data:
            failed.append((name, data["failure"]))
            continue
        phases, audit = validate(data, spec, meta)
        read_releases = ""
        if (meta.get("write_boundary") and spec["engine"] == "candidate"
                and spec["primitive"] in STORAGE):
            read_releases = sum(
                data["nodes"][n]["decisions"]["default"][k]["released_outputs"]
                - data["write_decisions"][n]["default"][k]["released_outputs"]
                for n in SERVERS for k in ("fleet", "bucket")
            )
        for r in phases:
            wall = audit.get("through_verification_s")
            rows.append(dict(
                **spec, paired_depth=meta.get("paired_depth"),
                cells=meta.get("cells", 96) if spec["primitive"] in STORAGE else "",
                **{k: v for k, v in r.items() if k != "width"},
                operations_per_request=r["width"], verified=audit["verified"],
                read_releases=read_releases if r["phase"] == "read" else "",
                verified_per_s=audit["verified"] / wall if wall else "",
                **{"verified_" + k: audit.get("verification", {}).get(k, "") for k in LATENCIES},
                **host(data["samples"]),
            ))
    if rows:
        with (out / "services.csv").open("w", newline="") as stream:
            writer = csv.DictWriter(stream, list(rows[0]))
            writer.writeheader()
            writer.writerows(rows)
    # Retain every independent trial. Never treat missing counterparts as a win.
    for name, reason in failed:
        print(f"FAILED {name} {reason}")
    compared = 0
    led = True
    for family in meta["families"]:
        for width in meta["widths"] if family in STORAGE else (1,):
            group = [r for r in rows if r["primitive"] == family and r["width"] == width]
            for phase in dict.fromkeys(r["phase"] for r in group):
                count = group[0]["operations_per_request"]
                by_engine = {
                    e: {r["cycle"]: r for r in group if r["phase"] == phase and r["engine"] == e}
                    for e in ("candidate", "cello")
                }
                a, b = by_engine.values()
                pairs = a.keys() & b.keys()
                if family == "fs":
                    if a:
                        print("fs", phase, width, "Cellule only", round(median(r["ops"] for r in a.values()), 1), "ops/s")
                    continue
                ratios, missed = compare_pairs(a, b, meta["rounds"])
                compared += 1
                led &= not missed
                if not pairs:
                    print(f"{family} {phase} width={count} no complete pairs")
                    continue
                print(f"{family} {phase} width={count} {len(pairs)}/{meta['rounds']} pairs "
                      f"ops/s {median(a[i]['ops'] for i in pairs):.1f} / {median(b[i]['ops'] for i in pairs):.1f} "
                      f"ratio {ratios['ops']:.3f} p99 ratio {ratios['p99_ms']:.3f}")
                if "verified_per_s" in ratios:
                    print(f"  verified/s {median(a[i]['verified_per_s'] for i in pairs):.1f} / "
                          f"{median(b[i]['verified_per_s'] for i in pairs):.1f}")
                if missed:
                    print("  No Cellule lead on " + ", ".join(missed))
    met = target is None or check_target(rows, meta["rounds"], target)
    require(not failed, "service schedule has failed trials")
    require(met, "single-value SQL and KV target not met in every window")
    require(not require_lead or (compared and led), "paired service lead not demonstrated")


def save(path, value):
    path.write_text(json.dumps(value, indent=2) + "\n")


def failure_category(error):
    # Never copy the request, server error body or guest configuration into evidence.
    if isinstance(error, subprocess.CalledProcessError):
        if error.cmd[0] == "curl":
            return f"RustFS request failed (curl {error.returncode})"
        detail = error.stderr or ""
        for label in ("cell request limit reached", "NodeFenced", "DurabilityUnproven",
                      "no filesystem capability", "stale or missing data", "context deadline exceeded",
                      "missing delivery or workflow output", "truncate reclamation backlog is full",
                      "EOF"):
            if label in detail:
                return label
        return f"guest command failed (exit {error.returncode})"
    return type(error).__name__


def failed_trial(lab, spec, error, samples, health_signals):
    # A failed write may have committed. Preserve the samples collected so far
    # and only allowlisted node log categories. Never replay the request.
    bucket = f"fleet-{spec['primitive']}-{spec['id']}"
    for node in SERVERS:
        lab.guest(node, f"bash node.sh stop {bucket}")
    signals = {}
    for node in SERVERS:
        try:
            signals[node] = health_signals(lab, node, bucket)
        except (subprocess.CalledProcessError, json.JSONDecodeError):
            # A bucket creation or deployment failure can precede all logs.
            signals[node] = None
    return dict(spec=spec, failure=failure_category(error), samples=samples, health_signals=signals)


def run(args):
    from lab import ROOT, laboratory
    from run import health_signals, trial

    args.out.mkdir(parents=True)
    args.baseline = args.candidate_pipeline = None
    args.suite = "services"
    meta = {k: getattr(args, k) for k in (
        "suite", "transport", "paired_depth", "families", "clients", "cells", "widths", "rounds", "seconds", "jobs"
    )}
    meta["verification_latency"] = True
    meta["write_boundary"] = True
    meta["plan"] = list(plan(args.families, args.widths, args.rounds, args.transport))
    meta["host"] = platform.platform()
    meta["sources"] = {
        str(p.relative_to(ROOT)): checksum(p) for p in ROOT.rglob("*")
        if p.is_file() and p.suffix in {".go", ".rs", ".py", ".js", ".json", ".sh", ".yaml"}
    }
    with laboratory(args, meta, ROOT / "workloads") as lab:
        save(args.out / "manifest.json", meta)
        files = {"manifest.json": checksum(args.out / "manifest.json")}
        for spec in meta["plan"]:
            args.primitive, args.width = spec["primitive"], spec["width"]
            name = filename(spec)
            print(time.ctime(), name, flush=True)
            samples = []
            try:
                data = trial(lab, spec, args, samples=samples)
            except Exception as error:
                data = failed_trial(lab, spec, error, samples, health_signals)
                print("trial failed", data["failure"], flush=True)
            if "failure" not in data:
                try:
                    validate(data, spec, meta)
                except ValueError as error:
                    data["failure"] = str(error)
                    print("validation failed", error, flush=True)
            save(args.out / name, data)
            files[name] = checksum(args.out / name)
            save(args.out / "checksums.json", files)
    report(args.out, args.target, args.require_lead)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--report", action="store_true")
    parser.add_argument("--require-lead", action="store_true",
                        help="require higher paired rates and lower p50, p95 and p99 across comparable services")
    parser.add_argument("--target", type=int, help="require SQL and KV single-value reads and writes above this rate")
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--archives", type=Path)
    parser.add_argument("--transport", choices=("default", "http", "stream"), default="default")
    parser.add_argument("--paired-depth", type=int, choices=(1, 2, 4, 8),
                        help="set the same ordered stream pipeline depth on both engines")
    parser.add_argument("--families", nargs="+", choices=SERVICES, default=list(SERVICES))
    parser.add_argument("--widths", nargs="+", type=int, default=[1])
    parser.add_argument("--clients", type=int, default=24)
    parser.add_argument("--cells", type=int, choices=CELL_COUNTS, default=96,
                        help="number of independent storage cells, evenly split across owners")
    parser.add_argument("--jobs", type=int, default=48)
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--seconds", type=int, default=6)
    args = parser.parse_args()
    if args.target is not None and args.target <= 0:
        parser.error("--target must be positive")
    if args.paired_depth is not None and (args.report or args.transport != "stream"):
        parser.error("--paired-depth requires a new run with --transport stream")
    if args.report:
        report(args.out, args.target, args.require_lead)
    elif not args.candidate:
        parser.error("--candidate is required to run")
    elif not (1 <= args.clients <= args.cells and args.cells % args.clients == 0 and 1 <= args.jobs <= 1024
              and (set(args.families) <= set(STORAGE) or args.clients <= min(args.jobs, 96))
              and 1 <= args.seconds <= 300 and 1 <= args.rounds <= 100
              and len(set(args.widths)) == len(args.widths) and all(1 <= i <= 64 for i in args.widths)
              and len(set(args.families)) == len(args.families)):
        parser.error("check workload bounds, unique cases, clients dividing cells and producer clients <= min(jobs, 96)")
    else:
        run(args)
