#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Exercise partial recruitment and map exhaustion in a disposable RustFS bucket."""

import argparse
import hashlib
import json
from pathlib import Path
import secrets

from fleet_witness import Lab, Ledger, request, require, save, store_request, validate_snapshot, wait


def exercise(lab):
    lab.start()
    nodes = {name: dict(disk=secrets.token_hex(16), host=name, region="lab", zone=name)
             for name in ("node1", "node2", "node3")}
    policy = dict(revision=1, nodes=nodes, minimum_followers=2, target_followers=2,
                  distinct_zones=True, observation_ms=30000, max_bytes=256 << 20,
                  max_rows=100000, max_age_ms=30000)
    save(lab.root / "policy.json", policy)

    def start(node):
        lab.launch(node, policy=policy)
        lab.ready(node)

    def key(node):
        return f"fleet/incoming/{nodes[node]['disk']}.json"

    def pending():
        state = json.loads(lab.get(key("node2")))
        return [r for r in state["incoming"].values() if r["owner"] == "node1"]

    start("node2")
    start("node3")
    # No owner can meet the two-follower minimum yet. Seed an otherwise
    # empty disk with synthetic outstanding requests from unreachable owners.
    full = json.loads(lab.get(key("node3")))
    require(full["revision"] == 1 and not full["incoming"], "fixture is not empty")
    for i in range(512):
        owner, disk, generation = f"absent{i}", secrets.token_hex(16), secrets.token_hex(16)
        guard, targets = secrets.token_hex(16), {"node3": nodes["node3"]["disk"]}
        body = [full["policy"], owner, disk, generation, 1, guard, targets]
        digest = hashlib.sha256(json.dumps(body, separators=(",", ":")).encode()).hexdigest()
        full["incoming"][digest] = dict(owner=owner, lineage=disk, generation=generation,
                                        epoch=1, binding=dict(guard=guard, targets=targets, intent=digest))
    full["revision"] += 512
    with store_request(lab.endpoint, f"{lab.bucket}/{key('node3')}", lab.access, lab.secret,
                       "PUT", json.dumps(full).encode()) as response:
        require(response.status == 200, "fixture installation failed")
    start("node1")
    wait("first grant", pending)
    require(not lab.lease().get("log"), "partial set published")
    ledger = Ledger(lab.root / "operations.json", 1, 1)
    try:
        require(ledger.attempt(ledger.operations[0], lab.url()), "bucket write refused")
        sample = lab.state()["durability"]
        require(sample["decisions"]["default"]["bucket"]["accepted"] == 1, "missing bucket proof")
        require(not lab.lease().get("log"), "one grant enabled a two-member assignment")
        validate_snapshot(ledger.operations, json.loads(request(lab.url())), final=True)
        lab.kill("node2")
        expired = lab.lease("node2")["expires_ms"]
        wait("no new grants", lambda: lab.lease()["load"]["sampled_ms"] > expired)
        # With the first receiver down, the last captured pending guard
        # must be displaced before its reservation can be released.
        expires = lab.lease()["expires_ms"]
        wait("new owner guard", lambda: lab.lease()["expires_ms"] > expires)
        lab.kill("node1")
        require(pending(), "unconfirmed reservation disappeared")
        start("node2")
        wait("restart reconciliation", lambda: not pending())
        require(json.loads(lab.get(key("node3"))) == full, "full map changed")
        save(lab.root / "result.json", dict(incoming=512, partial_released=True, bucket_accepted=1))
        print("Full receiver map preserved and partial grant reconciled")
    finally:
        ledger.save()
        ledger.close()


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
