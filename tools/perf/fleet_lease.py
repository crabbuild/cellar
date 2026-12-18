#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Exercise protected pre-write and submitted renewal timeouts against local RustFS."""

import argparse
import json
from pathlib import Path
import threading

from faults import Ledger, validate_snapshot
from fleet_campaign import NODES, policy_for_lab, state, stop
from fleet_witness import Lab, StoreProxy, request, require, save, wait


class RenewalProxy(StoreProxy):
    def exchange(self, key, data):
        cut = self.server.cut
        if cut is not None and (self.command, key) == cut[:2]:
            _, _, entered, release = cut
            if self.command == "PUT":
                self.server.candidate_expiry = json.loads(data)["expires_ms"]
            entered.set()
            require(release.wait(20), "controller did not release lease fault")
        return super().exchange(key, data)


def interrupt(lab, phase, method, key, outcome):
    log = lab.root / "node1.log"
    position = log.stat().st_size
    entered, release = threading.Event(), threading.Event()
    lab.proxy.cut = (method, key, entered, release)

    def evidence():
        require(lab.nodes["node1"].poll() is None, "owner stopped during renewal")
        with log.open("rb") as stream:
            stream.seek(position)
            lines = stream.read().decode().splitlines()
        fields = ('event="node_lease_attempt"', 'attempt="renew"', f'outcome="{outcome}"',
                  f'phase={phase}', 'attempt_bound_ms=', 'wait_elapsed_ms=')
        return next((line for line in lines if all(field in line for field in fields)), None)

    try:
        require(entered.wait(10), "no request at renewal fault")
        previous = lab.lease()
        line = wait("bounded renewal timeout", evidence, 8)
        threshold = previous["expires_ms"] if method == "GET" else lab.proxy.candidate_expiry
    finally:
        lab.proxy.cut = None
        release.set()

    def renewed():
        current = lab.lease()
        require(current["generation"] == previous["generation"], "unexpected replacement")
        # A delayed PUT can land after cancellation. Require a subsequent
        # renewal beyond that candidate, even if readback already proved it.
        return current["expires_ms"] > threshold and current["expires_ms"]

    expires = wait("same-generation renewal", renewed, 12)
    save(lab.root / (phase + ".json"), dict(attempt=line, threshold=threshold, renewed=expires))


def exercise(lab):
    lab.proxy.cut = None
    lab.start()
    policy = policy_for_lab()
    for node in ("node2", "node3", "node1"):
        lab.launch(node, policy=policy)
        lab.ready(node)
    wait("eligible witnesses", lambda: state(lab, "node1")["owner"]["eligible"] == 2, 90)
    ledger = Ledger(lab.root / "operations.json", 1, 0)
    try:
        first, last = ledger.operations
        require(ledger.attempt(first, lab.url()), "original write failed")
        before = state(lab, "node1")
        registry = "fleet/incoming/" + policy["nodes"]["node1"]["disk"] + ".json"
        interrupt(lab, "Registry", "GET", registry, "definite_failure")
        interrupt(lab, "Submitted", "PUT", "nodes/node1.json", "ambiguous")
        validate_snapshot([first], json.loads(request(lab.url())), final=True)
        lab.proxy.hold = True
        require(ledger.attempt(last, lab.url()), "post-renewal write failed")
        after = state(lab, "node1")
        require(before["generation"] == after["generation"] and after["authoritative"] is True
                and after["decisions"]["default"]["fleet"]["accepted"]
                > before["decisions"]["default"]["fleet"]["accepted"], "no new Fleet proof")
        validate_snapshot(ledger.operations, json.loads(request(lab.url())), final=True)
        lab.proxy.hold = False
        save(lab.root / "shutdown.json", {node: stop(lab, node) for node in NODES})
    finally:
        lab.proxy.hold = False
        ledger.save()
        ledger.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--binary", type=Path, required=True)
    parser.add_argument("--transport", choices=("http", "stream"), required=True)
    args = parser.parse_args()
    lab = Lab(args.root.resolve(), args.binary.resolve(), "fleet", args.transport, handler=RenewalProxy)
    try:
        exercise(lab)
    finally:
        lab.close()
