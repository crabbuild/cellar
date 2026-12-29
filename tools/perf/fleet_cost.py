#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Count observed store attempts, including unsuccessful uploads, in disposable Fleet runs."""

import argparse
from collections import Counter, defaultdict
import hashlib
import json
from pathlib import Path
import secrets
import threading
import urllib.parse

from fleet_witness import Lab, require, save, sha, store_request


def family(method, key):
    if method == "DELETE" or method == "DELETE_BATCH":
        return "cleanup"
    if key.startswith("nodes/"):
        return "leases"
    if key.startswith(("fleet/incoming/", "owners/")) or key.endswith("/own.json") or key.startswith("fleet/commands/"):
        return "ownership"
    if "/recovered/" in key or (key.startswith("log/") and method == "GET"):
        return "recovery"
    if "/bundle/" in key:
        return "bundles"
    if key.startswith("cells/") and "/ltx/" in key:
        return "capture" if method == "PUT" else "recovery"
    return "discovery"


class Meter:
    """Count application-level repeats after transient failures separately from conflicts.

    Store clients do not expose a stable SDK retry ID. Only join a failed
    operation to its next attempt on the identical resource and query.
    """
    def __init__(self):
        self.lock = threading.Lock()
        self.pending = Counter()
        self.totals = defaultdict(Counter)

    def __call__(self, method, path, key, status, sent, received):
        query = urllib.parse.parse_qs(urllib.parse.urlsplit(path).query, keep_blank_values=True)
        if method == "GET" and not key:
            method, key = "LIST", query.get("prefix", [""])[0]
        if method == "POST" and "delete" in query:
            method = "DELETE_BATCH"
        identity = (method, path)
        with self.lock:
            counts = self.totals[family(method, key)]
            counts.update({method: 1, "sent": sent, "received": received})
            if self.pending[identity]:
                counts["retries"] += 1
                del self.pending[identity]
            if status in (408, 429) or status >= 500:
                self.pending[identity] = 1
            if status in (409, 412):
                counts["conflicts"] += 1
            if status >= 400:
                counts["failed"] += 1

    def snapshot(self):
        with self.lock:
            return {k: dict(v) for k, v in self.totals.items()}


def exercise(lab, expected, transient):
    lab.start()
    lab.proxy.meter = Meter()
    nodes = {name: dict(disk=secrets.token_hex(16), host=name, region="lab", zone=name)
             for name in ("node1", "node2")}
    policy = dict(revision=1, nodes=nodes, minimum_followers=1, target_followers=1,
                  distinct_zones=True, observation_ms=30000, max_bytes=256 << 20,
                  max_rows=100000, max_age_ms=30000)
    lab.launch("node1", policy=policy)
    lab.ready("node1")
    key = f"fleet/incoming/{nodes['node2']['disk']}.json"
    record = json.loads(lab.get(key))
    require(not record["incoming"], "expected empty registry")
    owner, disk, generation = "absent", secrets.token_hex(16), secrets.token_hex(16)
    for epoch in range(1, 33):
        guard, targets = secrets.token_hex(16), {"node2": nodes["node2"]["disk"]}
        body = [record["policy"], owner, disk, generation, epoch, guard, targets]
        digest = hashlib.sha256(json.dumps(body, separators=(",", ":")).encode()).hexdigest()
        record["incoming"][digest] = dict(owner=owner, lineage=disk, generation=generation,
                                          epoch=epoch, binding=dict(guard=guard, targets=targets, intent=digest))
    record["revision"] += 32
    with store_request(lab.endpoint, f"{lab.bucket}/{key}", lab.access, lab.secret,
                       "PUT", json.dumps(record).encode()) as response:
        require(response.status == 200, "fixture installation failed")
    if transient:
        lab.proxy.transient_read = "nodes/absent.json"
    lab.launch("node2", policy=policy)
    lab.ready("node2")
    actual = sum(e["method"] == "GET" and e["key"] == "nodes/absent.json" for e in lab.proxy.events)
    save(lab.root / "cost.json", dict(root_reads=actual, costs=lab.proxy.meter.snapshot(), binary=sha(lab.binary)))
    attempts = expected + int(transient)
    require(actual == attempts, f"expected {attempts} root reads, observed {actual}")
    require(lab.proxy.meter.snapshot()["leases"].get("retries", 0) == int(transient),
            "read retries did not reconcile")
    require(record["incoming"].items() <= json.loads(lab.get(key))["incoming"].items(),
            "unknown root erased an obligation")
    print(f"Verified root GET count {actual} and 32 retained obligations")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/cellule-perf-fault-cells"))
    parser.add_argument("--baseline", action="store_true")
    parser.add_argument("--transient", action="store_true")
    args = parser.parse_args()
    instance = Lab(args.root.resolve(), args.binary.resolve(), "fleet", "http")
    try:
        exercise(instance, 32 if args.baseline else 1, args.transient)
    finally:
        instance.close()
