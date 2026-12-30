#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Three-process Fleet recovery controls. Only creates isolated, local RustFS labs."""

import argparse
from collections import Counter, defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import platform
import secrets
import subprocess
import threading
import time

from faults import Ledger, LostResponse, validate_snapshot
from fleet_cost import Meter
from fleet_witness import Lab, StoreProxy, request, require, save, sha, wait
from run import shutdown_proof, validate_shutdown

NODES = ("node1", "node2", "node3")


class StoreTiming:
    """Bounded store-side observations. Never retain keys or signed request data."""
    def __init__(self):
        self.lock = threading.Lock()
        self.totals = defaultdict(Counter)
        self.slow = deque(maxlen=256)
        # A burst of data writes or fleet-wide lease GETs must not displace
        # the renewal history needed to explain a particular node's fence.
        self.lease_writes = {node: deque(maxlen=256) for node in NODES}

    def record(self, method, key, status, elapsed_ms):
        family = ("lease" if key.startswith("nodes/") else
                  "registry" if key.startswith("fleet/incoming/") else "other")
        completed_ms = time.time_ns() // 1_000_000
        with self.lock:
            if family == "lease" and method == "PUT":
                for node, history in self.lease_writes.items():
                    if key == f"nodes/{node}.json":
                        history.append(dict(completed_ms=completed_ms, status=status, elapsed_ms=elapsed_ms))
                        break
            stats = self.totals[family + "_" + method]
            stats["count"] += 1
            stats["max_ms"] = max(stats["max_ms"], elapsed_ms)
            if not status:
                stats["transport_errors"] += 1
            if elapsed_ms >= 250:
                stats["slow"] += 1
                self.slow.append(dict(completed_ms=completed_ms, family=family,
                                      method=method, status=status, elapsed_ms=elapsed_ms))

    def snapshot(self):
        with self.lock:
            return dict(totals={k: dict(v) for k, v in self.totals.items()}, slow=list(self.slow),
                        lease_writes={node: list(rows) for node, rows in self.lease_writes.items()})


class CampaignProxy(StoreProxy):
    """Reuse client connections without forwarding onto stale RustFS sockets."""
    protocol_version = "HTTP/1.1"

    def handle_one_request(self):
        self.raw_requestline = None
        try:
            super().handle_one_request()
        except ConnectionResetError:
            # A killed owner resets idle pooled sockets while we wait for
            # the next request line. Propagate any in-request error.
            if self.raw_requestline is not None:
                raise
            self.close_connection = True

    def exchange(self, key, data):
        started = time.monotonic_ns()
        status = None
        try:
            # RustFS can close an idle connection between client requests.
            # Forward once on a fresh socket, including conditional writes.
            result, body = super().exchange(key, data)
            status = result.status
            return result, body
        finally:
            elapsed = (time.monotonic_ns() - started) // 1_000_000
            self.server.timing.record(self.command, key, status, elapsed)


def policy_for_lab():
    nodes = {n: dict(disk=secrets.token_hex(16), host=n, region="lab", zone=n) for n in NODES}
    return dict(revision=1, nodes=nodes, minimum_followers=2, target_followers=2,
                distinct_zones=True, observation_ms=30000, max_bytes=256 << 20,
                max_rows=100000, max_age_ms=30000)


def state(lab, node):
    return json.loads(request("http://" + lab.ports[node][1] + "/state"))["durability"]


def stop(lab, node):
    request("http://" + lab.ports[node][1] + "/shutdown?handoff=preserve", method="POST")
    code = lab.nodes[node].wait(timeout=60)
    proof = shutdown_proof((lab.root / (node + ".log")).read_text())
    validate_shutdown(proof, code, "preserve")
    return proof


def check_owner(snapshot, owners):
    epoch, node = snapshot["epoch"], snapshot["node"]
    require(type(epoch) is int and epoch > 0 and node in NODES, "invalid owner observation")
    require(not owners or epoch >= max(owners), "owner epoch regressed")
    require(owners.setdefault(epoch, node) == node, "two owners served the same epoch")


def exercise(lab, cells, policy):
    lab.start()
    lab.proxy.meter = Meter()
    for node in NODES:
        lab.launch(node, policy=policy)
        lab.ready(node)
    if policy:
        for node in NODES:
            wait("two eligible witnesses", lambda: state(lab, node)["owner"]["eligible"] == 2, 90)
    ledger = Ledger(lab.root / "operations.json", cells, 1)
    warm = ledger.operations[:cells]
    lost, new = ledger.operations[cells:]
    by_cell = [[op] for op in warm]
    by_cell[0].extend([lost, new])
    owners = [{} for _ in warm]
    stages = {}
    start = time.monotonic()

    def mark(stage):
        stages[stage] = round(time.monotonic() - start, 4)

    def url(index, offset=0):
        node = NODES[(index + offset) % len(NODES)]
        return f"http://{lab.ports[node][0]}/cells/{index:04}"

    def submit(op):
        require(ledger.attempt(op, url(op["cell"])), "ambiguous warm write")

    def audit(index, offset):
        snapshot = json.loads(request(url(index, offset), timeout=20))
        validate_snapshot(by_cell[index], snapshot, final=True)
        check_owner(snapshot, owners[index])
        return snapshot

    def scan(stage, offset):
        with ThreadPoolExecutor(8) as pool:
            rows = list(pool.map(lambda i: audit(i, offset), range(cells)))
        mark(stage)
        save(lab.root / (stage + ".json"), rows)

    try:
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(submit, warm))
        require({op["ack_node"] for op in warm} == set(NODES), "missing mixed owners")
        with LostResponse(ledger, lost, url(0)) as proxy:
            require(not ledger.attempt(lost, proxy) and lost["upstream_ack"], "missing dropped response")
        mark("issued")
        samples = {n: state(lab, n) for n in NODES}
        save(lab.root / "before.json", samples)
        if lab.mode == "fleet":
            require(all(s["decisions"]["default"]["fleet"]["accepted"] > 0 for s in samples.values()),
                    "a Fleet owner never earned peer proof")
        else:
            require(all(s["decisions"]["default"]["bucket"]["accepted"] > 0 for s in samples.values()),
                    "missing bucket proof")
        audit(0, 0)
        # Bucket must recover even with every local directory withheld.
        # A Fleet cut keeps the two live witnesses and their original disks.
        killed = NODES if lab.mode == "bucket" else NODES[:1]
        for node in killed:
            lab.kill(node)
        mark("owner_dead")
        for node in killed:
            lab.launch(node, fresh=True, policy=policy)
        for node in killed:
            lab.ready(node)
        mark("ready")
        audit(0, 0)
        mark("first_read")
        scan("pre_replay", 0)
        require(ledger.attempt(lost, url(0, 1)), "reconciliation failed")
        require(ledger.attempt(new, url(0, 1)), "successor refused a new write")
        audit(0, 0)
        mark("verified_write")
        scan("final", 1)
        save(lab.root / "shutdown.json", {node: stop(lab, node) for node in NODES})
        mark("joined")
        for node in NODES:
            (lab.root / f"{node}.log").rename(lab.root / f"{node}-before-reload.log")
            lab.launch(node, fresh=node in killed, policy=policy)
        for node in NODES:
            lab.ready(node)
        scan("retained", 2)
        save(lab.root / "reloaded-shutdown.json", {node: stop(lab, node) for node in NODES})
        mark("rejoined")
        return dict(cells=cells, writes=cells+2, stages=stages)
    finally:
        ledger.save()
        ledger.close()
        save(lab.root / "cost.json", lab.proxy.meter.snapshot())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/cellule-perf-fault-cells"))
    parser.add_argument("--cells", type=int, default=128)
    parser.add_argument("--mode", choices=("protected", "fleet", "bucket"), required=True)
    parser.add_argument("--transport", choices=("http", "stream"), required=True)
    args = parser.parse_args()
    require(3 <= args.cells <= 10000, "expected 3 to 10000 cells")
    binary = args.binary.resolve()
    root = args.root.resolve()
    policy = policy_for_lab() if args.mode == "protected" else None
    lab = Lab(root, binary, "fleet" if policy else args.mode, args.transport, handler=CampaignProxy)
    # Scale runs need aggregate costs and tails, not a copy of every request.
    lab.proxy.events = None
    lab.proxy.timing = StoreTiming()
    manifest = dict(revision=subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip(),
                    mode=args.mode, transport=args.transport, cells=args.cells, policy=policy,
                    binary=sha(binary), driver=sha(Path(__file__)), platform=platform.platform(),
                    lock=sha(Path("Cargo.lock")), scope="local")
    save(root / "manifest.json", manifest)
    try:
        result = exercise(lab, args.cells, policy)
    finally:
        lab.close()
        save(root / "store-timing.json", lab.proxy.timing.snapshot())
    require(sha(binary) == manifest["binary"], "binary changed during exercise")
    save(root / "result.json", result)
    print(json.dumps(result))


if __name__ == "__main__":
    main()
