#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Drive protected placement through skew, slow service and oscillation."""

import argparse
import json
from pathlib import Path
import secrets
import time

from fleet_witness import Lab, Ledger, request, require, save, validate_snapshot, wait


def exercise(lab):
    lab.start()
    nodes = {name: dict(disk=secrets.token_hex(16), host=name, region="lab", zone=name)
             for name in ("node1", "node2", "node3", "node4", "node5")}
    policy = dict(revision=1, nodes=nodes, minimum_followers=2, target_followers=2,
                  distinct_zones=True, observation_ms=30000, max_bytes=256 << 20,
                  max_rows=100000, max_age_ms=30000)
    save(lab.root / "policy.json", policy)

    def start(name):
        lab.launch(name, policy=policy)
        lab.ready(name)

    def current():
        return lab.lease().get("log") or {}

    def sample():
        return lab.state()["durability"]["owner"]

    for node in ("node2", "node3", "node1"):
        start(node)
    wait("initial pair", lambda: current().get("ensemble") == ["node2", "node3"], 90)
    ledger = Ledger(lab.root / "operations.json", 1, 1)
    observations = []
    try:
        lab.proxy.hold = True
        require(ledger.attempt(ledger.operations[0], lab.url()), "missing first ACK")
        lab.proxy.hold = False
        wait("coverage", lambda: sample()["outstanding_rows"] == 0)
        for node in ("node4", "node5"):
            start(node)
        before = current()["epoch"]
        initial = sample()
        start_time = time.monotonic()
        while time.monotonic() - start_time < 90:
            disk = 499 + len(observations) % 2
            lab.proxy.pressure = {"nodes/node2.json": [disk, 0, 0, 0]}
            observations.append(dict(sample=sample(), disk=disk, epoch=current()["epoch"]))
            require(observations[-1]["epoch"] == before, "oscillation changed the ensemble")
            time.sleep(3)
        lab.proxy.pressure = {"nodes/node2.json": [9800, 8 << 20, 50000, 31],
                              "nodes/node3.json": [6700, 4 << 20, 10000, 17]}
        wait("lower peak pressure", lambda: current().get("ensemble") == ["node4", "node5"]
             and sample()["eligible"] == 2, 100)
        after = current()
        require(after["epoch"] == before + 1, "unexpected churn")
        require(sample()["assignment_changes"] == initial["assignment_changes"] + 1, "unreported change")
        lab.proxy.pressure = {"nodes/node4.json": [9999, 0, 80000, 31]}
        time.sleep(18)
        require(current()["epoch"] == after["epoch"], "cooldown ignored")
        lab.proxy.hold = True
        require(ledger.attempt(ledger.operations[1], lab.url()), "missing successor ACK")
        lab.proxy.hold = False
        state = json.loads(request(lab.url()))
        validate_snapshot(ledger.operations, state, final=True)
        observations.append(dict(sample=sample(), epoch=current()["epoch"]))
        save(lab.root / "receipts.json", state)
        print("One pressure move verified")
    finally:
        ledger.save()
        ledger.close()
        save(lab.root / "observations.json", observations)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/cellule-perf-fault-cells"))
    args = parser.parse_args()
    instance = Lab(args.root.resolve(), args.binary.resolve(), "fleet", "http")
    try:
        exercise(instance)
    finally:
        instance.close()
