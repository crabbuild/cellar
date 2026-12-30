#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Cold interrupted Fleet fold, with intact and damaged progress hints."""

import argparse
import json
from pathlib import Path
import time

from fleet_cost import Meter
from fleet_witness import (Lab, Ledger, request, require, save, sha, store_request,
                           validate_snapshot, wait)


def exercise(lab, damage):
    lab.start()
    lab.proxy.meter = Meter()
    # The checkpoint cut belongs to node1. A Fleet owner's periodic
    # dead-leader sweep on node2 can claim it first under load. A Bucket
    # node still stores and serves real follower history, but cannot race
    # the recovering owner. Keep node1 in Fleet on every startup.
    lab.mode = "bucket"
    lab.launch("node2")
    lab.ready("node2")
    lab.mode = "fleet"
    lab.launch("node1")
    lab.ready("node1")
    wait("single witness", lambda: (lab.lease().get("log") or {}).get("ensemble") == ["node2"])
    ledger = Ledger(lab.root / "operations.json", 4, 1)

    def url(cell):
        return lab.url()[:-4] + f"{cell:04}"

    def audit(cell):
        state = json.loads(wait("restored cell", lambda: request(url(cell), timeout=10)))
        validate_snapshot([op for op in ledger.operations if op["cell"] == cell], state, final=True)
        return state

    phases = {}
    start = time.monotonic()

    def mark(name):
        phases[name] = round(time.monotonic() - start, 4)

    try:
        lab.proxy.hold = True
        for op in ledger.operations[:4]:
            require(ledger.attempt(op, url(op["cell"])), "unacknowledged warm write")
        require(not lab.coverage(), "unexpected fallback before crash")
        require(lab.state()["durability"]["decisions"]["default"]["fleet"]["accepted"] >= 4,
                "missing peer proofs before the checkpoint cut")
        mark("writes")
        if damage:
            lab.proxy.pause_renewal = True
            require(lab.proxy.renewal_entered.wait(12), "no in-flight owner renewal")
        lab.kill("node1")
        lab.proxy.pause_renewal = False
        mark("owner_dead")
        lab.proxy.recovery_trace = []
        if damage:
            lab.proxy.delay_list_ms = 50
        remaining = max(0, lab.lease()["expires_ms"] / 1000 - time.time())
        phases["remaining_lease_s"] = round(remaining, 4)
        lab.proxy.hold = False
        lab.proxy.pause_checkpoint = True
        lab.proxy.pause_upload = damage
        lab.launch("node1", fresh=True)
        if damage:
            wait("recovery upload", lab.proxy.upload_entered.is_set, 70)
            first_claim = lab.lease()["log"]["claimed_ms"]
            mark("upload_blocked")
            lab.proxy.release_renewal.set()
            require(wait("late owner CAS", lambda: lab.proxy.renewal_result) in (409, 412),
                    "older owner completion escaped the claim")
            wait("claim heartbeat during stalled uploads",
                 lambda: lab.lease()["log"]["claimed_ms"] > first_claim, 16)
            mark("refreshed")
            lab.proxy.release_upload.set()
        key = wait("committed checkpoint", lambda: lab.proxy.committed_checkpoint, 90)
        require((lab.lease().get("log") or {}).get("claimant") == "node1",
                "different node claimed recovery")
        mark("checkpoint")
        claim = next(t for phase, t in lab.proxy.recovery_trace if phase == "recovering")
        phases["claim"] = round(claim - start, 4)
        lab.kill("node1")
        lab.proxy.pause_checkpoint = False
        lab.proxy.release_checkpoint.set()
        mark("recoverer_dead")
        (lab.root / "node1-fresh").rename(lab.root / "interrupted")
        if damage:
            with store_request(lab.endpoint, f"{lab.bucket}/{key}", lab.access, lab.secret,
                               "PUT", b"damaged hint") as response:
                require(response.status == 200, "failed to damage hint")
        cut = len(lab.proxy.events)
        cold = time.monotonic()
        lab.launch("node1", fresh=True)
        phases["cold_restart"] = round(cold - start, 4)
        lab.ready("node1")
        mark("ready")
        # A background scan after the seal can race the readiness probe.
        # Keep charging all LISTs through readiness, but never let later
        # traffic satisfy the damaged-hint fold assertion.
        trace = list(lab.proxy.recovery_trace)
        seal = next(t for phase, t in trace if phase == "sealed" and t >= cold)
        phases["sealed"] = round(seal - start, 4)
        listings = [t for phase, t in trace if phase == "coverage" and t >= cold]
        phases["cold_coverage_lists"] = len(listings)
        phases["fold_coverage_lists"] = sum(t <= seal for t in listings)
        phases["post_seal_lists"] = sum(t > seal for t in listings)
        save(lab.root / "coverage-timing.json", dict(phases=phases, trace=[
            (phase, round(t-start, 4)) for phase, t in trace]))
        require(phases["fold_coverage_lists"] >= 4 if damage else phases["fold_coverage_lists"] == 0,
                "unexpected pre-seal coverage listing count")
        require(phases["cold_coverage_lists"] >= 4 if damage else phases["cold_coverage_lists"] == 0,
                "unexpected cold coverage listing count")
        reads = list(lab.proxy.events[cut:])
        require(any(e["method"] == "GET" and e["key"] == key for e in reads),
                "cold recovery missed checkpoint")
        save(lab.root / "cold-requests.json", reads)
        first = audit(0)
        mark("first_cell")
        save(lab.root / "pre-replay.json", [first] + [audit(i) for i in range(1, 4)])
        mark("active_set")
        require(ledger.attempt(ledger.operations[-1], url(0)), "successor write refused")
        audit(0)
        mark("verified_write")
        save(lab.root / "final.json", [audit(i) for i in range(4)])
        mark("audit")
        save(lab.root / "phases.json", dict(phases, damaged=damage, binary=sha(lab.binary)))
        print(json.dumps(phases))
    finally:
        save(lab.root / "store-cost.json", lab.proxy.meter.snapshot())
        ledger.save()
        ledger.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/cellule-perf-fault-cells"))
    parser.add_argument("--transport", choices=("http", "stream"), default="http")
    options = parser.parse_args()
    options.root.mkdir(mode=0o700)
    for damaged in (False, True):
        instance = Lab(options.root.resolve() / ("damaged" if damaged else "intact"),
                       options.binary.resolve(), "fleet", options.transport)
        try:
            exercise(instance, damaged)
        finally:
            instance.close()
