#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Exercise a protected Fleet deployment on disposable loopback storage."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import secrets
import time

from fleet_witness import Lab, Ledger, request, require, save, sha, validate_snapshot, wait
from run import shutdown_proof, validate_shutdown


def exercise(lab, trigger, fence, uncovered=False):
    # Three logical labels on one host test selection only.
    nodes = {name: dict(disk=secrets.token_hex(16), host=name, region="lab", zone=name)
             for name in ("node1", "node2", "node3")}
    policy = dict(revision=1, nodes=nodes, minimum_followers=2, target_followers=2,
                  distinct_zones=True, observation_ms=30000, max_bytes=900 if trigger == "Bytes" else 256 << 20,
                  max_rows=1 if trigger == "Rows" else 100000,
                  max_age_ms=1000 if trigger == "Age" else 30000)
    save(lab.root / "policy.json", policy)
    lab.start()
    for name in ("node2", "node1"):
        lab.launch(name, policy=policy)
        lab.ready(name)
    ledger = Ledger(lab.root / "operations.json", 1, 2)
    samples = {}

    def observe(key):
        sample = lab.state()["durability"]
        samples[key] = sample
        return sample["owner"]

    def decisions(key, source):
        return samples[key]["decisions"]["default"][source]["accepted"]

    try:
        require(ledger.attempt(ledger.operations[0], lab.url()), "undersupplied write failed")
        require(observe("short")["eligible"] == 0 and decisions("short", "bucket") == 1,
                "a single follower satisfied a two-follower policy")
        lab.launch("node3", policy=policy)
        lab.ready("node3")
        wait("two independent followers", lambda: observe("ready")["eligible"] == 2, 90)
        require(len({lab.lease(n)["profile"] for n in nodes}) == 1, "digest disagreement")
        lab.proxy.hold = True
        require(ledger.attempt(ledger.operations[1], lab.url()), "protected peer write failed")
        first = observe("first")
        require(first["outstanding_rows"] == 1 and first["outstanding_bytes"] > 0
                and decisions("first", "fleet") == 1, "missing first row or Fleet proof")
        if trigger == "Age":
            wait("age trip", lambda: observe("trip")["exposure_trip"] == trigger, 8)
        with ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(ledger.attempt, ledger.operations[2], lab.url())
            try:
                wait("exposure trip", lambda: observe("trip")["exposure_trip"] == trigger, 8)
                wait("direct upload refusal", lambda: any(e["denied"] and e["key"].startswith("cells/")
                                                        for e in lab.proxy.events), 8)
                time.sleep(.15)
                require(not pending.done() and observe("blocked")["eligible"] == 0
                        and decisions("blocked", "fleet") == 1, "uncovered output after trip")
            finally:
                lab.proxy.hold = False
            require(pending.result(), "bucket fallback did not recover")
        wait("coverage and automatic resumption", lambda: observe("resumed")["eligible"] == 2
             and samples["resumed"]["owner"]["outstanding_rows"] == 0)
        require(decisions("resumed", "bucket") == 2, "blocked wait lost its bucket requirement")
        lab.proxy.hold = True
        require(ledger.attempt(ledger.operations[3], lab.url()), "peer path did not resume")
        observe("final")
        require(decisions("final", "fleet") == 2, "missing resumed peer proof")
        require(len({s["generation"] for s in samples.values()}) == 1, "owner restarted")
        if uncovered:
            require(samples["final"]["owner"]["outstanding_rows"] > 0,
                    "authority cut requires uncovered peer evidence")
        else:
            lab.proxy.hold = False
        snapshot = json.loads(request(lab.url()))
        result = validate_snapshot(ledger.operations, snapshot, final=True)
        save(lab.root / "receipts.json", snapshot)
        if uncovered:
            require(observe("cut")["outstanding_rows"] > 0, "last peer write already drained")
            cut = len(lab.proxy.events)
            lab.proxy.blackout = True
    finally:
        lab.proxy.hold = False
        ledger.save()
        ledger.close()
        save(lab.root / "samples.json", samples)
    if fence:
        if not uncovered:
            wait("drain before authority outage", lambda: lab.state()["durability"]["owner"]["outstanding_rows"] == 0)
            cut = len(lab.proxy.events)
            lab.proxy.blackout = True
        for name, process in lab.nodes.items():
            code = process.wait(timeout=60)
            proof = shutdown_proof((lab.root / (name + ".log")).read_text())
            save(lab.root / (name + "-fence.json"), dict(code=code, proof=proof))
            require(code == 1 and proof["outcome"] == "fenced" and proof["fence_code"] == 3
                    and proof["reason"] == "node_lease_expired" and proof["caller_executors_alive"],
                    "expected an expired authority fence")
        # A protected node reads its own registry record before it writes its
        # lease, so an unreachable store already refuses that first request.
        registry = f"fleet/incoming/{nodes['node1']['disk']}.json"
        require(any(e["denied"] and (e["method"], e["key"]) in (("GET", registry), ("PUT", "nodes/node1.json"))
                    for e in lab.proxy.events[cut:]), "missing renewal refusal")
        lab.proxy.blackout = False
        order = ("node3", "node2", "node1") if uncovered else ("node2", "node3", "node1")
        for name in order:
            (lab.root / (name + ".log")).rename(lab.root / (name + "-fenced.log"))
            lab.launch(name, policy=policy)
            lab.ready(name)
        require(lab.state()["durability"]["generation"] != samples["final"]["generation"],
                "owner process generation did not change")
        recovered = json.loads(wait("receipt recovery", lambda: request(lab.url(), timeout=10)))
        validate_snapshot(ledger.operations, recovered, final=True)
        save(lab.root / "pre-replay.json", recovered)
    for name in ("node1", "node2", "node3"):
        request("http://" + lab.ports[name][1] + "/shutdown?handoff=preserve", method="POST")
        code = lab.nodes[name].wait(timeout=45)
        validate_shutdown(shutdown_proof((lab.root / (name + ".log")).read_text()), code, "preserve")
    return dict(result, trigger=trigger, fence=fence, uncovered=uncovered, transport=lab.transport, binary_sha256=sha(lab.binary))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/cellule-perf-fault-cells"))
    parser.add_argument("--transport", choices=("http", "stream"), required=True)
    parser.add_argument("--trigger", choices=("Rows", "Bytes", "Age"), required=True)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--uncovered", action="store_true", help="isolate before the last peer write drains")
    mode.add_argument("--fence", action="store_true", help="isolate the store after drainage and restart")
    args = parser.parse_args()
    lab = Lab(args.root.resolve(), args.binary.resolve(), "fleet", args.transport)
    try:
        result = exercise(lab, args.trigger, args.fence or args.uncovered, args.uncovered)
        save(lab.root / "result.json", result)
        print(json.dumps(result))
    finally:
        lab.close()
        save(lab.root / "store-requests.json", lab.proxy.events)


if __name__ == "__main__":
    main()
