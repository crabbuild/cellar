#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Hold counts equal, skew the advertised spool and compare dormancy under both planners."""

import argparse
import json
import math
from pathlib import Path
import secrets
import time

from fleet_witness import Lab, Ledger, request, require, save, validate_snapshot, wait


def exercise(lab, counts):
    lab.start()
    nodes = {name: dict(disk=secrets.token_hex(16), host=name, region="lab", zone=name)
             for name in ("node1", "node2")}
    policy = dict(revision=1, nodes=nodes, minimum_followers=1, target_followers=1,
                  distinct_zones=True, observation_ms=30000, max_bytes=256 << 20,
                  max_rows=100000, max_age_ms=30000)
    for node in nodes:
        lab.launch(node, policy=policy, rebalance=True)
        lab.ready(node)

    def url(i):
        node = "node1" if i < 2 else "node2"
        return f"http://{lab.ports[node][0]}/cells/{i:04}"

    ledger = Ledger(lab.root / "operations.json", 4, 1)
    try:
        for i, op in enumerate(ledger.operations[:4]):
            require(ledger.attempt(op, url(i)) and op["ack_node"] == ("node1" if i < 2 else "node2"),
                    "incorrect initial placement")

        def sample():
            return [lab.lease(node)["load"] for node in nodes]

        def check(i):
            state = json.loads(request(url(i), timeout=8))
            validate_snapshot([ledger.operations[i]], state, final=True)
            return state["node"]

        wait("two confirmed owners each", lambda: all(row["owned_cells"] == 2 for row in sample()))
        require(check(0) == "node1", "missing hot owner")
        lab.proxy.counts_only = counts
        lab.proxy.pressure = {"nodes/node1.json": [9400, 0, 0, 0]}
        latencies, snapshots = [], []
        start = time.monotonic()
        for i in range(100):
            before = time.monotonic()
            require(check(0) == "node1", "hot resident moved")
            latencies.append(round((time.monotonic() - before) * 1000, 2))
            if i % 4 == 0:
                snapshots.append([row["owned_cells"] for row in sample()])
            time.sleep(max(0, start + (i + 1) / 2 - time.monotonic()))
        owners = [check(i) for i in range(4)]
        result = dict(counts_only=counts, p99_ms=sorted(latencies)[math.ceil(len(latencies)*.99)-1],
                      owners=owners, samples=snapshots, residual_spool_bp=9400)
        save(lab.root / "balance.json", result)
        require(owners == ["node1", "node1" if counts else "node2", "node2", "node2"],
                "unexpected movement or missing adoption")
        log = (lab.root / "node1.log").read_text()
        if not counts:
            require(0 <= log.find("ownership_pressure_recommendation") < log.find("ownership_pressure_move")
                    and log.count("ownership_pressure_move") == 1, "missing shadow phase or churn")
        print(f"counts_only={counts} p99_ms={result['p99_ms']} verified all four receipts")
    finally:
        ledger.save()
        ledger.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/cellule-perf-fault-cells"))
    parser.add_argument("--counts-only", action="store_true")
    args = parser.parse_args()
    instance = Lab(args.root.resolve(), args.binary.resolve(), "fleet", "http")
    try:
        exercise(instance, args.counts_only)
    finally:
        instance.close()
