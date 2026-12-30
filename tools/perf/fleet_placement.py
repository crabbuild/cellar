#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Check protected replacement and exclusion against live local Fleet leases."""

import argparse
import json
from pathlib import Path
import secrets

from fleet_witness import Lab, Ledger, request, require, save, sha, validate_snapshot, wait
from run import shutdown_proof, validate_shutdown


def exercise(lab):
    nodes = {name: dict(disk=secrets.token_hex(16), host=name, region="lab", zone=name)
             for name in ("node1", "node2", "node3", "node4", "node5", "node6")}
    nodes["node4"]["host"] = nodes["node1"]["host"]
    nodes["node5"]["zone"] = nodes["node1"]["zone"]
    policy = dict(revision=1, nodes=nodes, minimum_followers=2, target_followers=2,
                  distinct_zones=True, observation_ms=30000, max_bytes=256 << 20,
                  max_rows=100000, max_age_ms=30000)
    save(lab.root / "policy.json", policy)
    lab.start()

    def start(name):
        lab.launch(name, policy=policy)
        lab.ready(name)

    def sample():
        return lab.state()["durability"]

    def installed(expected):
        log = lab.lease().get("log") or {}
        return log if sorted(log.get("ensemble", [])) == expected and sample()["owner"]["eligible"] == 2 else None

    stages = {}
    ledger = Ledger(lab.root / "operations.json", 1, 2)

    def write(index, stage, source):
        before = sample()["decisions"]["default"]
        lab.proxy.hold = source == "fleet"
        try:
            require(ledger.attempt(ledger.operations[index], lab.url()), f"{stage} had no acknowledgement")
            stages[stage] = sample()
            after = stages[stage]["decisions"]["default"]
            for key in ("fleet", "bucket"):
                require(after[key]["accepted"] - before[key]["accepted"] == int(key == source),
                        f"unexpected proof during {stage}")
        finally:
            lab.proxy.hold = False

    try:
        for name in ("node2", "node3", "node1"):
            start(name)
        first = wait("initial assignment", lambda: installed(["node2", "node3"]), 90)
        write(0, "initial", "fleet")
        wait("covered first epoch", lambda: sample()["owner"]["outstanding_rows"] == 0)
        lab.kill("node2")
        wait("expired or quarantined follower", lambda: sample()["owner"]["eligible"] == 0)
        for name, index in (("node4", 1), ("node5", 2)):
            start(name)
            require(lab.lease(name)["profile"] == lab.lease()["profile"], "profile disagreement")
            write(index, name, "bucket")
            require(stages[name]["owner"]["eligible"] == 0, "shared failure domain counted")
        start("node6")
        successor = wait("independent replacement", lambda: installed(["node3", "node6"]), 90)
        require(successor["epoch"] > first["epoch"], "replacement reused its predecessor epoch")
        write(3, "repaired", "fleet")
        require(lab.lease()["log"]["may_have_fleet_acks"], "missing successor activation")
        require(len({s["generation"] for s in stages.values()}) == 1, "owner restarted")
        state = json.loads(request(lab.url()))
        result = validate_snapshot(ledger.operations, state, final=True)
        save(lab.root / "receipts.json", state)
    finally:
        ledger.save()
        ledger.close()
        save(lab.root / "samples.json", stages)
    for name in ("node1", "node3", "node4", "node5", "node6"):
        request("http://" + lab.ports[name][1] + "/shutdown?handoff=preserve", method="POST")
        code = lab.nodes[name].wait(timeout=45)
        validate_shutdown(shutdown_proof((lab.root / (name + ".log")).read_text()), code, "preserve")
    return dict(result, previous=first["epoch"], successor=successor["epoch"],
                transport=lab.transport, binary_sha256=sha(lab.binary))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/cellule-perf-fault-cells"))
    parser.add_argument("--transport", choices=("http", "stream"), required=True)
    args = parser.parse_args()
    lab = Lab(args.root.resolve(), args.binary.resolve(), "fleet", args.transport)
    try:
        result = exercise(lab)
        save(lab.root / "result.json", result)
        print(json.dumps(result))
    finally:
        lab.close()
        save(lab.root / "store-requests.json", lab.proxy.events)


if __name__ == "__main__":
    main()
