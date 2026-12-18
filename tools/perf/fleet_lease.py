#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Exercise protected pre-write and submitted renewal timeouts against local RustFS."""

import argparse
import json
from pathlib import Path
import threading

from faults import Ledger, validate_snapshot
from fleet_campaign import NODES, check_owner, policy_for_lab, state, stop
from fleet_witness import Lab, StoreProxy, request, require, save, wait
from run import shutdown_proof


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


def verify_expiry(code, proof, attempts):
    require(code == 1 and proof and proof["outcome"] == "fenced" and proof["fence_code"] == 3
            and proof["reason"] == "node_lease_expired" and proof["caller_executors_alive"] is True,
            "expected a watchdog fence after losing lease authority")
    require(len(attempts) >= 2 and 'phase=Submitted' in attempts[0]
            and 'outcome="ambiguous"' in attempts[0]
            and all('phase=Registry' in row and 'outcome="definite_failure"' in row
                    for row in attempts[1:]), "expected a submitted timeout followed by registry stalls")


def verify_late_write(late_status):
    require(late_status in (409, 412), "stale writer did not lose its conditional write")


def expire(lab, policy, registry):
    # Hold one open-session PUT across process replacement. Stall registry
    # reads on retry so that no newer PUT can race the delayed candidate.
    proxy = lab.proxy
    log = lab.root / "node1.log"
    start = log.stat().st_size
    entered, release = threading.Event(), threading.Event()
    proxy.pause_renewal = True
    try:
        require(proxy.renewal_entered.wait(10), "no protected renewal to delay")
        proxy.cut = ("GET", registry, entered, release)
        require(entered.wait(10), "no registry retry during lease outage")
        code = lab.nodes["node1"].wait(timeout=20)
        proof = shutdown_proof(log.read_text())
        with log.open("rb") as stream:
            stream.seek(start)
            attempts = [line for line in stream.read().decode().splitlines()
                        if 'event="node_lease_attempt"' in line and 'attempt="renew"' in line]
        save(lab.root / "expiry.json", dict(code=code, proof=proof, attempts=attempts))
        verify_expiry(code, proof, attempts)
        proxy.cut = None
        release.set()
        proxy.pause_renewal = proxy.hold = False
        log.rename(lab.root / "node1-fenced.log")
        lab.launch("node1", policy=policy)
        lab.ready("node1")
    finally:
        proxy.cut = None
        release.set()
        proxy.pause_renewal = False
        proxy.release_renewal.set()
    late = wait("delayed conditional write", lambda: proxy.renewal_result)
    save(lab.root / "late.json", dict(status=late))
    verify_late_write(late)


def exercise(lab, *, outage=False):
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
        if not outage:
            interrupt(lab, "Registry", "GET", registry, "definite_failure")
            interrupt(lab, "Submitted", "PUT", "nodes/node1.json", "ambiguous")
        validate_snapshot([first], json.loads(request(lab.url())), final=True)
        lab.proxy.hold = True
        require(ledger.attempt(last, lab.url()), "write with uploads blocked failed")
        after = state(lab, "node1")
        require(before["generation"] == after["generation"] and after["authoritative"] is True
                and after["decisions"]["default"]["fleet"]["accepted"]
                > before["decisions"]["default"]["fleet"]["accepted"], "no new Fleet proof")
        original = json.loads(request(lab.url()))
        validate_snapshot(ledger.operations, original, final=True)
        if outage:
            owners = {}
            check_owner(original, owners)
            require(original["node"] == "node1", "wrong owner at fault cut")
            expire(lab, policy, registry)
            restored = state(lab, "node1")
            require(restored["generation"] != before["generation"] and restored["authoritative"] is True
                    and lab.lease()["generation"] == restored["generation"], "replacement lost authority")
            recovered = json.loads(wait("recovered receipts", lambda: request(lab.url(), timeout=10)))
            validate_snapshot(ledger.operations, recovered, final=True)
            check_owner(recovered, owners)
            save(lab.root / "pre-replay.json", recovered)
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
    parser.add_argument("--outage", action="store_true", help="hold a lease write through expiry and replacement")
    args = parser.parse_args()
    lab = Lab(args.root.resolve(), args.binary.resolve(), "fleet", args.transport, handler=RenewalProxy)
    try:
        exercise(lab, outage=args.outage)
    finally:
        lab.close()
