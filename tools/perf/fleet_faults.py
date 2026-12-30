#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Protected Fleet data, peer and activation cuts with pre-replay receipt checks."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import secrets
import select
import socket
import socketserver
import threading
import time

from fleet_witness import Lab, Ledger, address, request, require, save, sha, validate_snapshot, wait
from run import shutdown_proof, validate_shutdown


class Relay(socketserver.BaseRequestHandler):
    """Relay opaque peer bytes. A partition also drops established streams."""

    def handle(self):
        try:
            with socket.create_connection(self.server.target, timeout=2) as peer:
                while not self.server.cut.is_set():
                    ready, _, _ = select.select([peer, self.request], [], [], .05)
                    for src in ready:
                        data = src.recv(65536)
                        if not data:
                            return
                        if src is peer and self.server.delay.is_set():
                            self.server.blocked.set()
                            if not self.server.resume.wait(15):
                                return
                        (self.request if src is peer else peer).sendall(data)
                self.server.dropped.set()
        except OSError:
            return


def exercise(lab, case, relay):
    nodes = {n: dict(disk=secrets.token_hex(16), host=n, region="lab", zone=n)
             for n in ("node1", "node2", "node3")}
    policy = dict(revision=1, nodes=nodes, minimum_followers=2, target_followers=2,
                  distinct_zones=True, observation_ms=30000, max_bytes=256 << 20,
                  max_rows=100000, max_age_ms=30000)
    save(lab.root / "policy.json", policy)
    lab.start()
    for name in ("node2", "node3", "node1"):
        advertise = "127.0.0.1:%d" % relay.server_address[1] if name == "node3" and case == "peer" else None
        lab.launch(name, policy=policy, advertise=advertise)
        lab.ready(name)

    samples = {}
    ledger = Ledger(lab.root / "operations.json", 1, 1)

    def sample(label):
        samples[label] = lab.state()["durability"]
        return samples[label]["owner"]

    def accepted(stage, source):
        return samples[stage]["decisions"]["default"][source]["accepted"]

    def write(index):
        require(ledger.attempt(ledger.operations[index], lab.url()), f"write {index} was ambiguous")

    try:
        wait("full protected assignment", lambda: sample("ready")["eligible"] == 2, 90)
        if case == "marker":
            lab.proxy.refuse_marker = lab.proxy.hold = True
            try:
                write(0)
                require(sample("refused")["marker"] is not True and accepted("refused", "fleet") == 0
                        and accepted("refused", "bucket") == 1, "activation failure earned peer credit")
                require(any(e["denied"] and e["key"] == "nodes/node1.json" for e in lab.proxy.events),
                        "activation was never attempted")
            finally:
                lab.proxy.refuse_marker = lab.proxy.hold = False
        elif case == "stale":
            original = lab.lease("node3")
            lab.proxy.stale_sample = "nodes/node3.json"
            wait("stale follower excluded", lambda: sample("stale")["eligible"] == 0)
            require(lab.proxy.stale_reads > 0, "no stale observation injected")
            write(0)
            sample("excluded")
            require(accepted("excluded", "bucket") == 1 and accepted("excluded", "fleet") == 0,
                    "stale observation earned peer proof")
            lab.proxy.stale_sample = None
            wait("fresh follower", lambda: sample("fresh")["eligible"] == 2, 90)
            require(original["generation"] == lab.lease("node3")["generation"],
                    "follower restarted during observation change")
            lab.proxy.hold = True
            write(1)
            sample("resumed")
            require(accepted("resumed", "fleet") == 1, "missing peer proof after refresh")
            lab.proxy.hold = False
        elif case == "peer":
            lab.proxy.hold = True
            relay.delay.set()
            with ThreadPoolExecutor(max_workers=1) as pool:
                pending = pool.submit(write, 0)
                try:
                    require(relay.blocked.wait(5), "second follower did not reach relay")
                    # A background peer probe can hit the relay before the application append.
                    # Require positive evidence of the protected round before testing its wait.
                    wait("append at delayed follower", lambda: sample("inflight")["in_flight_rounds"] > 0, 5)
                    time.sleep(.05)
                    require(not pending.done() and sample("slow")["in_flight_rounds"] > 0
                            and accepted("slow", "fleet") == accepted("slow", "bucket") == 0,
                            "write settled before the delayed follower replied")
                finally:
                    relay.delay.clear()
                    relay.resume.set()
                pending.result()
            sample("covered")
            require(accepted("covered", "fleet") == 1, "no peer proof after second follower")
            lab.proxy.hold = False
            wait("initial coverage", lambda: sample("drained")["outstanding_rows"] == 0)
            relay.cut.set()
            write(1)
            require(relay.dropped.wait(5), "peer link stayed open")
            sample("partition")
            require(accepted("partition", "bucket") == 1 and accepted("partition", "fleet") == 1,
                    "peer-only partition failed to fall back")
            relay.cut.clear()
            wait("peer repair", lambda: sample("repaired")["eligible"] == 2, 90)
            lab.proxy.hold = True
            write(2)
            sample("resumed")
            require(accepted("resumed", "fleet") == 2, "peer proof did not resume")
            lab.proxy.hold = False
        else:
            lab.proxy.pause_bundle = True
            write(0)
            require(lab.proxy.bundle_entered.wait(15), "no stalled bundle")
            write(1)
            current = sample("held")
            require(accepted("held", "fleet") == 2 and current["outstanding_rows"] > 0,
                    "stalled upload treated as durable")
            for name in ("bundle", "index"):
                charge = current["work"][name]
                require(0 < charge["bytes"] <= charge["peak"] <= charge["limit"], "invalid " + name)
            require(current["work"]["bundle"]["jobs"] == 1, "more than one bundle in flight")
            for name in ("node2", "node3"):
                remote = json.loads(request("http://" + lab.ports[name][1] + "/state"))["durability"]
                samples[name] = remote
                follower = remote["owner"]["work"]["follower"]
                commit, spool = follower["commit"], follower["spool"]
                require(0 < commit["peak"] <= commit["limit"] and commit["jobs"] == 0,
                        "missing follower buffer refund")
                require(0 < spool["bytes"] <= spool["peak"] <= spool["limit"]
                        and 0 < spool["files"] <= spool["file_limit"], "unfunded follower history")
            lease = lab.lease()
            wait("renewal while held", lambda: lab.lease()["expires_ms"] > lease["expires_ms"])
            lab.kill("node1")
            lab.proxy.pause_bundle = False
            lab.proxy.discard_bundle = True
            lab.proxy.release_bundle.set()
            (lab.root / "node1.log").rename(lab.root / "before-kill.log")
            lab.launch("node1", policy=policy)
            lab.ready("node1")
            sample("restart")
            require(samples["restart"]["generation"] != samples["held"]["generation"], "generation reused")
        snapshot = json.loads(wait("pre-replay receipts", lambda: request(lab.url(), timeout=10)))
        save(lab.root / "pre-replay.json", snapshot)
        result = validate_snapshot(ledger.operations, snapshot, final=True)
        def settled():
            owner = sample("final")
            work = owner["work"]
            pools = [work["scratch"], work["bundle"], *work["direct"].values()]
            return (owner["outstanding_rows"] == owner["reserved_bytes"] == owner["transport_jobs"] == 0
                    and all(p["bytes"] == p["jobs"] == 0 and p["peak"] <= p["limit"] for p in pools))

        wait("coverage and transient resource refunds", settled)
    finally:
        lab.proxy.hold = lab.proxy.refuse_marker = False
        lab.proxy.release_bundle.set()
        relay.resume.set()
        ledger.save()
        ledger.close()
        save(lab.root / "samples.json", samples)
    for name in ("node1", "node2", "node3"):
        request("http://" + lab.ports[name][1] + "/shutdown?handoff=preserve", method="POST")
        code = lab.nodes[name].wait(timeout=45)
        validate_shutdown(shutdown_proof((lab.root / (name + ".log")).read_text()), code, "preserve")
    return dict(result, case=case, transport=lab.transport, binary_sha256=sha(lab.binary))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/cellule-perf-fault-cells"))
    parser.add_argument("--transport", choices=("http", "stream"), required=True)
    parser.add_argument("--case", choices=("peer", "marker", "stall", "stale"), required=True)
    args = parser.parse_args()
    lab = Lab(args.root.resolve(), args.binary.resolve(), "fleet", args.transport)
    lab.ports["node3"] = address(), address()
    with socketserver.ThreadingTCPServer(("127.0.0.1", 0), Relay) as relay:
        relay.target = ("127.0.0.1", int(lab.ports["node3"][1].split(":")[1]))
        relay.cut, relay.dropped = threading.Event(), threading.Event()
        relay.blocked, relay.delay, relay.resume = threading.Event(), threading.Event(), threading.Event()
        thread = threading.Thread(target=relay.serve_forever)
        thread.start()
        try:
            result = exercise(lab, args.case, relay)
            save(lab.root / "result.json", result)
            print(json.dumps(result))
        finally:
            relay.cut.set()
            relay.resume.set()
            relay.shutdown()
            thread.join()
            lab.close()
            save(lab.root / "store-requests.json", lab.proxy.events)


if __name__ == "__main__":
    main()
