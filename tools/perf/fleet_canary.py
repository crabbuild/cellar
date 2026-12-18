#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Rehearse an interrupted protected rollout on a new loopback-only RustFS prefix."""

import argparse
import json
from pathlib import Path

from fleet_campaign import NODES, check_owner, policy_for_lab, state, stop
from fleet_witness import Lab, Ledger, require, request, save, sha, validate_snapshot, wait


def verify_capacity(sample, policy):
    owner = sample["owner"]
    require(sample["authoritative"] is True and owner["mode"] == "fleet"
            and owner["eligible"] == owner["minimum"] == owner["target"] == owner["distinct_domains"] == 2,
            "missing independent witnesses")
    require(owner["exposure_trip"] is None and owner["blocked_recovery_phase"] is None,
            "exposure or recovery blocked")
    # Exposure already includes reservations. reserved_bytes measures
    # transport memory and must not be added to the exposure total.
    for unit in ("rows", "bytes"):
        require(0 <= owner["outstanding_" + unit] <= policy["max_" + unit], "exposure limit exceeded")
    require(0 <= owner["oldest_ms"] <= policy["max_age_ms"], "uncovered debt too old")
    work = owner["work"]
    for pool in (work["bundle"], work["index"], work["scratch"], work["direct"]["windows"],
                 work["direct"]["streams"], work["follower"]["commit"], work["follower"]["spool"]):
        require(0 <= pool["bytes"] <= pool["peak"] <= pool["limit"], "resource budget exceeded")


def rehearse(lab):
    lab.start()
    policy = policy_for_lab()
    root = lab.root
    save(root / "manifest.json", dict(profile=policy, binary=sha(lab.binary),
                                      transport=lab.transport, scope="local-rehearsal"))
    ledger = Ledger(root / "operations.json", 1, 1)
    owners = {}

    def admit(stage):
        wait("two independent witnesses", lambda: state(lab, "node1")["owner"]["eligible"] == 2, 90)
        sample = state(lab, "node1")
        save(root / (stage + ".json"), sample)
        verify_capacity(sample, policy)
        return sample

    def audit(stage, count):
        rows = []
        for node in NODES:
            seen = json.loads(request("http://" + lab.ports[node][0] + "/cells/0000", timeout=20))
            validate_snapshot(ledger.operations[:count], seen, final=True)
            check_owner(seen, owners)
            rows.append(seen)
        require(len({(r["epoch"], r["node"]) for r in rows}) == 1, "ingresses disagree on owner")
        save(root / (stage + ".json"), rows)

    try:
        for node in ("node2", "node3", "node1"):
            lab.launch(node, policy=policy, rebalance=node == "node1")
            lab.ready(node)
        admit("initial")
        authority = lab.get("fleet/durability-v1.json")
        lab.proxy.hold = True
        require(ledger.attempt(ledger.operations[0], lab.url()), "initial write failed")
        before = state(lab, "node1")
        verify_capacity(before, policy)
        require(before["decisions"]["default"]["fleet"]["accepted"] > 0, "no peer credit")
        audit("original", 1)
        # Interrupt while only the witnesses have the tail. Stop issuing
        # requests and prove the replacement failed before installing a lease.
        previous = lab.lease()
        lab.kill("node1")
        lab.launch("node1", policy=dict(policy, revision=2))
        code = lab.nodes["node1"].wait(timeout=30)
        require(code != 0 and "conflicting Fleet durability authority" in (root / "node1.log").read_text(),
                "incompatible rollout did not refuse")
        require(lab.lease()["generation"] == previous["generation"]
                and lab.get("fleet/durability-v1.json") == authority, "authority changed on refusal")
        save(root / "stopped.json", dict(incompatible_exit=code, traffic="closed"))
        lab.proxy.hold = False
        # Same disks, deployment identity, policy and executable. Disable
        # optional balancing on the replacement. Never lower proof admission.
        lab.launch("node1", policy=policy, rebalance=False)
        lab.ready("node1")
        after = admit("restored")
        require(after["generation"] != before["generation"], "no new session")
        audit("pre-replay", 1)
        require(ledger.attempt(ledger.operations[0], lab.url()), "receipt replay failed")
        require(ledger.attempt(ledger.operations[1], lab.url()), "successor write failed")
        audit("verified", 2)
        verify_capacity(state(lab, "node1"), policy)
        require(lab.get("fleet/durability-v1.json") == authority, "unexpected profile migration")
        save(root / "shutdown.json", {node: stop(lab, node) for node in NODES})
        save(root / "result.json", dict(verified=True, distinct_writes=2, promotion=False))
    finally:
        lab.proxy.hold = False
        ledger.save()
        ledger.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/cellar-perf-fault-cells"))
    parser.add_argument("--transport", choices=("http", "stream"), required=True)
    args = parser.parse_args()
    lab = Lab(args.root.resolve(), args.binary.resolve(), "fleet", args.transport)
    try:
        rehearse(lab)
    finally:
        lab.close()
