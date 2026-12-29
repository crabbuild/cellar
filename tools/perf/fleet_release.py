#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Coordinate a pre-provisioned disposable Fleet lab using a pinned provider executable."""

import argparse
from collections import Counter
import hashlib
import json
import math
import os
from pathlib import Path
import re
import subprocess
import time

from faults import validate_snapshot
from fleet_matrix import checksum_tree
from fleet_witness import require, save, sha

CUTS = {
    "zone": ("zone_lost_during_writes", "bucket_fallback", "zone_restored"),
    "survivor": ("owner_and_follower_lost", "remaining_witness_read"),
    "withheld": ("all_witnesses_withheld", "startup_blocked", "history_preserved"),
    "bucket": ("all_local_disks_withheld", "restored_from_bucket"),
    "elastic": ("donor_reboot", "coordinator_killed", "terminal_receipts_checked"),
    "soak": ("independent_arrivals", "hot_skew", "sparse_wakeups", "growing_values",
             "alarms", "outbound_events", "store_stalled", "store_restored"),
}
LIMITS = ("p99_ms", "proof_p99_ms", "recovery_ms", "rss_bytes", "disk_bytes", "fds",
          "workers", "cost_per_write", "idle_cost_per_cell_hour", "fallback_fraction")
VIOLATIONS = ("lost_receipts", "duplicates", "stale_outputs", "premature_removals",
              "invalid_admissions", "exposure_violations", "pool_overruns", "leaked_charges",
              "unresolved_requests", "orphaned_obligations")


def number(value):
    return type(value) in (float, int) and math.isfinite(value) and value >= 0


def plan(spec):
    require(spec["version"] == 1 and spec["disposable"] is True, "disposable lab only")
    require(re.fullmatch(r"[A-Za-z0-9_-]{1,64}", spec["run"]), "invalid isolated run name")
    for key in ("provider", "reviewer", "platform", "storage", "network", "prices", "seed"):
        require(isinstance(spec[key], str) and spec[key].strip(), f"missing {key}")
    require(re.fullmatch("[0-9a-f]{64}", spec["adapter"]), "invalid provider digest")
    hosts = spec["hosts"]
    require(len(hosts) == 10 and len({h["id"] for h in hosts}) == 10
            and all(isinstance(h[k], str) and h[k].strip() for h in hosts for k in ("id", "zone"))
            and len({h["zone"] for h in hosts[:5]}) == 3
            and sorted(Counter(h["zone"] for h in hosts[:6]).values()) == [2, 2, 2]
            and len({h["zone"] for h in hosts}) == 3, "expected distinct hosts in three zones")
    for role in ("candidate", "reference"):
        build = spec[role]
        require(re.fullmatch("[0-9a-f]{40}", build["revision"]) and build["build"]
                and all(re.fullmatch("[0-9a-f]{64}", build[key]) for key in ("lock", "artifact")),
                "missing build identity")
    require(spec["candidate"]["artifact"] != spec["reference"]["artifact"], "identical binaries")
    require(type(spec["soak_seconds"]) is int and spec["soak_seconds"] >= 86400, "short soak")
    require(type(spec["deadline_ms"]) is int and spec["deadline_ms"] > 0, "invalid original deadline")
    for scenario in CUTS:
        limits = spec["objectives"][scenario]
        require(all(number(limits[key]) for key in (*LIMITS, "min_ops_s")), "invalid objectives")
        require(limits["fallback_fraction"] <= 1, "invalid fallback fraction")
    policy = spec["policy"]
    require(policy["minimum_followers"] == policy["target_followers"] == 2
            and policy["distinct_zones"] is True, "unsafe witness policy")
    # A placement label must resolve to a provisioned host and one unique
    # disk. Validate the same bounds as FleetDurabilityPolicy before launch.
    for key, maximum in (("revision", 2**64 - 1), ("max_rows", 1_000_000), ("max_bytes", 2**63 - 1),
                         ("max_age_ms", 86_400_000), ("observation_ms", 86_400_000)):
        require(type(policy.get(key)) is int and 0 < policy[key] <= maximum, f"invalid policy {key}")
    nodes = policy.get("nodes")
    require(isinstance(nodes, dict) and len(nodes) == len(hosts), "incomplete node map")
    zones = {h["id"]: h["zone"] for h in hosts}
    disks, placed = set(), set()
    for node, facts in nodes.items():
        require(all(isinstance(s, str) and re.fullmatch(r"[a-zA-Z0-9_.-]{1,255}", s)
                    for s in (node, facts.get("host"), facts.get("region"), facts.get("zone"))),
                "invalid topology label")
        host, disk = facts["host"], facts.get("disk")
        require(host not in placed and zones.get(host) == facts["zone"], "host or zone mismatch")
        require(isinstance(disk, str) and re.fullmatch("[0-9a-f]{32}", disk) and disk not in disks,
                "invalid or duplicate disk")
        placed.add(host)
        disks.add(disk)
    attempts = []
    for transport in ("http", "stream"):
        for scenario in CUTS:
            # The soak is an absolute gate. Only timed comparisons use
            # alternating pairs, each with a separate prefix.
            if scenario == "soak":
                attempts.append(dict(case=scenario, transport=transport, pair=0, role="candidate",
                                     prefix=f"{spec['run']}/{transport}/soak/0/candidate/"))
                continue
            for pair in range(3):
                roles = ("reference", "candidate")
                for role in roles[::-1] if pair % 2 else roles:
                    attempts.append(dict(case=scenario, transport=transport, pair=pair, role=role,
                                         prefix=f"{spec['run']}/{transport}/{scenario}/{pair}/{role}/"))
    return attempts


def check_placement(spec, case, report):
    zones = {h["id"]: h["zone"] for h in spec["hosts"]}
    expected = [5, 10, 5] if case == "elastic" else [6]
    require([len(step["active"]) for step in report["placement"]] == expected, "missing placement stage")
    for size, step in zip(expected, report["placement"]):
        active = set(step["active"])
        require(active == {h["id"] for h in spec["hosts"][:size]}, "unexpected active inventory")
        if size == 6:
            require(sorted(Counter(zones[n] for n in active).values()) == [2, 2, 2], "zone imbalance")
        require({row["owner"] for row in step["assignments"]} == active, "missing mixed roles")
        for row in step["assignments"]:
            group = [row["owner"], *row["followers"]]
            if case == "bucket":
                require(len(group) == 1, "bucket control has witnesses")
            else:
                require(len(group) == 3 and set(group) <= active and len({zones[n] for n in group}) == 3,
                        "invalid witness placement")


def check_ledger(rows, blocked):
    require(rows, "missing original client ledger")
    identities = set()
    cells = set()
    successes = 0
    for row in rows:
        require(row["cell"] and row["cell"] not in cells, "duplicated cell")
        cells.add(row["cell"])
        operations = row["issued"]
        require(operations, "empty cell history")
        for op in operations:
            key = row["cell"], op["operation_id"]
            require(key not in identities and key[1] and type(op["attempts"]) is int and op["attempts"] == 1,
                    "duplicate or replayed input")
            identities.add(key)
            require(hashlib.sha256(op["payload"].encode()).hexdigest() == op["sha256"], "input digest")
            for receipt in (op["ack"], op["upstream_ack"]):
                if receipt is not None:
                    require(receipt["sha256"] == op["sha256"] and type(receipt["ordinal"]) is int
                            and receipt["ordinal"] > 0, "invalid original receipt")
            require(not op["ack"] or not op["upstream_ack"] or op["ack"] == op["upstream_ack"],
                    "contradictory original receipts")
            successes += int(bool(op["ack"] or op["upstream_ack"]))
        if blocked:
            require(row["before"] is None and row["replayed"] is False and row.get("reconciled") is None,
                    "admitted destroyed history")
        else:
            require(row["audit_before_replay"] is True, "missing pre-replay evidence")
            validate_snapshot(operations, row["before"])
            validate_snapshot(operations, row["reconciled"], final=True)
            # A client timeout can leave an original receipt whose only
            # witness is the pre-replay read. Replays must preserve it too.
            for key, receipt in row["before"]["receipts"].items():
                require(row["reconciled"]["receipts"][key] == receipt,
                        "pre-replay receipt changed during reconciliation")
    require(successes > 0, "no original successes")
    return successes


def check(spec, attempt, folder, elapsed):
    report = json.loads((folder / "report.json").read_text())
    case = attempt["case"]
    require(report["attempt"] == attempt and report["build"] == spec[attempt["role"]]
            and report["seed"] == spec["seed"] and report["deadline_ms"] == spec["deadline_ms"]
            and report["policy"] == spec["policy"], "attempt identity mismatch")
    check_placement(spec, case, report)
    require(all(report["faults"].get(name) is True for name in CUTS[case]), "missing injection evidence")
    require(all(type(report[k]) is int and report[k] == 0 for k in VIOLATIONS), "safety violation")
    measured = report.get("measured_seconds")
    require(number(measured) and 0 < measured <= elapsed, "invalid measurement interval")
    if case == "soak":
        require(measured >= spec["soak_seconds"],
                "incomplete soak")
    for name in ("ledger", "samples", "faults", "shutdown"):
        path = folder / (name + ".json")
        require(not path.is_symlink() and path.stat().st_size > 2 and sha(path) == report["files"][name],
                "absent or changed raw evidence")
    shutdown = json.loads((folder / "shutdown.json").read_text())
    require(shutdown["joined"] is True and shutdown["preserved"] is True, "incomplete shutdown")
    witnesses = json.loads((folder / "faults.json").read_text())
    require(all(witnesses.get(k) for k in CUTS[case]), "missing fault traces")
    samples = json.loads((folder / "samples.json").read_text())
    require(isinstance(samples, list) and samples, "missing samples")
    for sample in samples:
        require(all(number(sample[key]) for key in LIMITS)
                and all(sample[key] <= report["metrics"][key]
                        for key in ("rss_bytes", "disk_bytes", "fds", "workers")),
                "invalid or understated resource samples")
    successes = check_ledger(json.loads((folder / "ledger.json").read_text()), case == "withheld")
    require(type(report["successes"]) is int and report["successes"] == successes,
            "wrong receipt denominator")
    metrics = report["metrics"]
    limits = spec["objectives"][case]
    require(number(metrics["ops_s"]) and math.isclose(metrics["ops_s"], successes / measured),
            "throughput differs from original receipts")
    require(all(number(metrics[k]) and metrics[k] <= limits[k] for k in LIMITS)
            and metrics["ops_s"] >= limits["min_ops_s"],
            "deployment objective missed")


def audit(spec, root, digest):
    """Replay every gate against the original inputs and independently retained index."""
    schedule = plan(spec)
    index = root / "sha256.json"
    require(not index.is_symlink() and sha(index) == digest, "unrecognized evidence index")
    require(not any(p.is_symlink() for p in root.rglob("*")), "linked evidence")
    require(json.loads(index.read_text()) == checksum_tree(root), "changed distributed evidence")
    require(json.loads((root / "manifest.json").read_text()) == spec
            and json.loads((root / "schedule.json").read_text()) == schedule, "campaign identity mismatch")
    for index, attempt in enumerate(schedule):
        folder = root / f"{index:03}"
        request = json.loads((folder / "input.json").read_text())
        verified = json.loads((folder / "verified.json").read_text())
        require(request == dict(spec=spec, attempt=attempt)
                and verified["report"] == sha(folder / "report.json")
                and number(verified["seconds"]), "changed attempt")
        check(spec, attempt, folder, verified["seconds"])
    return len(schedule)


def run(spec, adapter, root):
    attempts = plan(spec)
    require(sha(adapter) == spec["adapter"], "provider executable mismatch")
    root.mkdir(mode=0o700)
    save(root / "manifest.json", spec)
    save(root / "schedule.json", attempts)
    for index, attempt in enumerate(attempts):
        folder = root / f"{index:03}"
        folder.mkdir()
        request = dict(spec=spec, attempt=attempt)
        save(folder / "input.json", request)
        require(sha(adapter) == spec["adapter"], "provider executable changed")
        start = time.monotonic()
        try:
            with (folder / "run.log").open("xb") as log:
                subprocess.run([adapter, "exercise"], cwd=folder, check=True,
                               stdout=log, stderr=subprocess.STDOUT)
        finally:
            elapsed = time.monotonic() - start
            # Even a failed injection must preserve disks, stop admission
            # and collect the shutdown proof. There is no teardown action.
            require(sha(adapter) == spec["adapter"], "provider executable changed, preserve manually")
            with (folder / "stop.log").open("xb") as log:
                subprocess.run([adapter, "preserve"], cwd=folder, check=True,
                               stdout=log, stderr=subprocess.STDOUT)
        check(spec, attempt, folder, elapsed)
        save(folder / "verified.json", dict(seconds=elapsed, report=sha(folder / "report.json")))
    save(root / "sha256.json", checksum_tree(root))
    digest = sha(root / "sha256.json")
    count = audit(spec, root, digest)
    print(f"{count} attempts verified. Retain index SHA-256 {digest} separately. Review required.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifest", type=Path)
    parser.add_argument("--adapter", type=Path)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--audit", type=Path)
    parser.add_argument("--index-sha256")
    args = parser.parse_args()
    spec = json.loads(args.manifest.read_text())
    if args.audit or args.index_sha256 is not None:
        if not args.audit or not args.index_sha256 or args.adapter or args.output:
            parser.error("offline audit requires only --audit and --index-sha256")
        count = audit(spec, args.audit.resolve(), args.index_sha256)
        print(f"{count} attempts rechecked offline. Review required.")
    elif args.adapter is None and args.output is None:
        print(json.dumps(plan(spec), indent=2))
    elif args.adapter and args.output:
        os.umask(0o077)
        run(spec, args.adapter.resolve(), args.output.resolve())
    else:
        parser.error("--adapter and --output are required together")
