#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Exercise protected native command receipts through peer forwarding and cold takeover."""

import argparse
import concurrent.futures
import hashlib
import http.client
import http.server
import json
from pathlib import Path
import secrets
import socket
import threading
import urllib.error
import urllib.request

from fleet_cost import Meter
from fleet_witness import Lab, request, require, save, wait


def invoke(url, body):
    req = urllib.request.Request(url, json.dumps(body).encode(), {"Content-Type": "application/json"}, method="PUT")
    with urllib.request.urlopen(req, timeout=30) as response:
        return json.loads(response.read())


def dropped(url, body):
    """A separate upstream observes the receipt. The initiating client sees EOF."""
    answers = []

    class Proxy(http.server.BaseHTTPRequestHandler):
        def do_PUT(self):
            issued = json.loads(self.rfile.read(int(self.headers["Content-Length"])))
            try:
                answers.append(invoke(url, issued))
            except Exception as error:
                answers.append(error)
            self.close_connection = True
            self.connection.shutdown(socket.SHUT_RDWR)

        def log_message(self, *_):
            pass

    with http.server.HTTPServer(("127.0.0.1", 0), Proxy) as server:
        thread = threading.Thread(target=server.handle_request)
        thread.start()
        try:
            invoke(f"http://127.0.0.1:{server.server_port}", body)
            raise RuntimeError("reply was delivered")
        except http.client.RemoteDisconnected:
            pass
        finally:
            thread.join(timeout=35)
    require(len(answers) == 1, "missing upstream observation")
    if isinstance(answers[0], Exception):
        raise answers[0]
    return answers[0]


def refused(url, body):
    try:
        invoke(url, body)
    except urllib.error.HTTPError as error:
        require(error.code >= 400, "invalid error")
        return
    raise RuntimeError("unsupported command accepted")


def check_refusals(lab, peer, cycles):
    """Force Bucket on a lone owner and race each reset with its next read."""
    expected = {}
    resets = 0
    for i in range(cycles):
        operation = f"refusal-{i}"
        payload = f"value-{i}"
        command = dict(operation_id=operation, minimum="bucket", payload=payload)
        save(lab.root / f"issued-{i}.json", command)
        lab.proxy.owner_refused = False
        lab.proxy.reject_after_upload = True
        try:
            invoke(peer, command)
        except urllib.error.HTTPError as error:
            require(error.code >= 400 and lab.proxy.owner_refused, "missed post-upload ownership cut")
            resets += int(b"DurabilityUnproven" in error.read())
        else:
            raise RuntimeError("released an unverified response")
        # Never retry the first read or the mutation before the complete audit.
        snapshot = json.loads(request(lab.url()))
        expected[operation] = dict(sha256=hashlib.sha256(payload.encode()).hexdigest(), ordinal=i+1)
        require(snapshot["writes"] == i+1 and snapshot["receipts"] == expected, "lost original commit")
        replay = invoke(peer, dict(command, minimum="fleet"))["receipt"]
        require(replay == dict(result=expected[operation], minimum="bucket", replayed=True),
                "retry changed proof or result")
    require(resets > 0, "no actor reset witnessed")
    save(lab.root / "refusals.json", dict(cycles=cycles, resets=resets, receipts=expected))
    print(f"Verified {cycles} refused writes, {resets} reset responses and every first read")


def exercise(lab, unsupported, cycles=0):
    lab.start()
    lab.proxy.meter = Meter()
    command = dict(operation_id="original", payload="receipt-one", minimum="bucket")
    if unsupported:
        lab.launch("node1")
        lab.ready("node1")
        refused(lab.url(), command)
        require(json.loads(request(lab.url()))["writes"] == 0, "unsupported mutation ran")
        require(not any(e["key"].startswith("fleet/commands/") for e in lab.proxy.events),
                "unsupported path created intent")
        print("Unsupported path refused without mutation")
        return

    nodes = {name: dict(disk=secrets.token_hex(16), host=name, region="lab", zone=name)
             for name in ("node1", "node2")}
    policy = dict(revision=1, nodes=nodes, minimum_followers=1, target_followers=1,
                  distinct_zones=True, observation_ms=30000, max_bytes=256 << 20,
                  max_rows=100000, max_age_ms=30000)
    if cycles:
        lab.launch("node1", policy=policy)
        lab.ready("node1")
        require(json.loads(request(lab.url()))["writes"] == 0, "nonempty initial state")
        return check_refusals(lab, lab.url(), cycles)
    for node in ("node2", "node1"):
        lab.launch(node, policy=policy)
        lab.ready(node)
    wait("protected peer", lambda: lab.state()["durability"]["owner"]["eligible"] == 1)
    initial = json.loads(request(lab.url()))
    require(initial["node"] == "node1" and initial["writes"] == 0, "unexpected initial owner")
    peer = "http://" + lab.ports["node2"][0] + "/cells/0000"
    lab.proxy.pause_upload = lab.proxy.pause_bundle = True
    def peer_proofs():
        return lab.state()["durability"]["decisions"]["default"]["fleet"]["accepted"]

    initial_proofs = peer_proofs()
    start = len(lab.proxy.events)
    with concurrent.futures.ThreadPoolExecutor(1) as pool:
        future = pool.submit(dropped, peer, command)
        try:
            def paused():
                if future.done():
                    raise RuntimeError(f"early output {future.result()}")
                return lab.proxy.upload_entered.is_set()
            wait("per-cell upload", paused, 20)
            require(lab.lease()["log"]["may_have_fleet_acks"], "peer proof never activated")
            require(peer_proofs() > initial_proofs, "missing peer verdict before direct credit")
            require(not future.done(), "peer proof released a bucket receipt")
        finally:
            lab.proxy.release_upload.set()
            lab.proxy.release_bundle.set()
        original = future.result()
    expected = dict(sha256=hashlib.sha256(command["payload"].encode()).hexdigest(), ordinal=1)
    require(original == dict(node="node1", receipt=dict(result=expected, minimum="bucket", replayed=False)),
            "forwarding, proof or receipt mismatch")
    save(lab.root / "dropped.json", original)
    events = lab.proxy.events[start:]
    direct = next(i for i, e in enumerate(events) if e["method"] == "PUT" and "/ltx/" in e["key"]
                  and e["status"] == 200)
    require(any(e["method"] == "GET" and e["key"].endswith("/own.json") and e["status"] == 200
                for e in events[direct + 1:]), "owner not rechecked after upload")
    lab.kill("node1")
    lab.kill("node2")
    lab.proxy.pause_upload = lab.proxy.pause_bundle = False
    lab.launch("node1", fresh=True, policy=policy)

    def blocked():
        return any("predecessor recovery failed" in line and "no complete true witness" in line
                   for line in (lab.root / "node1.log").read_text().splitlines())

    wait("missing witness refusal", blocked, 75)
    require(lab.lease()["log"]["state"] != "sealed", "premature seal")
    lab.launch("node2", policy=policy)
    lab.ready("node2")
    lab.ready("node1")
    restored = json.loads(wait("recovered owner", lambda: request(lab.url(), timeout=10)))
    require(restored["receipts"] == {"original": expected} and restored["writes"] == 1
            and restored["epoch"] > initial["epoch"], "original receipt missing before replay")
    save(lab.root / "restored.json", restored)
    retry = invoke(peer, dict(command, minimum="fleet"))
    require(retry["receipt"] == dict(result=expected, minimum="bucket", replayed=True), "downgrade")
    second = dict(operation_id="upgrade", payload="receipt-two", minimum="fleet")
    weak = invoke(peer, second)["receipt"]
    strong = invoke(peer, dict(second, minimum="bucket"))["receipt"]
    require(weak["minimum"] == "fleet" and not weak["replayed"] and weak["result"]["ordinal"] == 2
            and strong == dict(result=weak["result"], minimum="bucket", replayed=True), "invalid upgrade")
    refused(peer, dict(command, payload="different"))
    final = json.loads(request(lab.url()))
    require(final["writes"] == 2 and final["receipts"] == {"original": expected, "upgrade": weak["result"]},
            "mutation repeated")
    save(lab.root / "final.json", final)
    lab.proxy.drop_command_binding = True
    lost = dict(command, operation_id="admission", payload="three")
    refused(peer, lost)
    require(lab.proxy.binding_lost, "did not intercept a successful admission")
    require(json.loads(request(lab.url()))["writes"] == 2, "ambiguous admission dispatched")
    third = invoke(peer, dict(lost, minimum="fleet"))["receipt"]
    require(third["minimum"] == "bucket" and third["result"]["ordinal"] == 3
            and not third["replayed"], "lost binding allowed downgrade")
    save(lab.root / "binding.json", third)
    before_refusal = len(lab.proxy.events)
    lab.proxy.reject_after_upload = True
    unverified = dict(command, operation_id="owner-read", payload="four")
    refused(peer, unverified)
    require(lab.proxy.owner_refused, "missing post-upload owner refusal")
    # Keep the first read as an availability assertion. If it fails,
    # preserve the store timeline and probe for recovery without replay.
    before_read = len(lab.proxy.events)
    try:
        observed = json.loads(request(lab.url()))
    except urllib.error.HTTPError as error:
        save(lab.root / "read-failure.json", dict(
            status=error.code, before_read=before_read - before_refusal,
            events=lab.proxy.events[before_refusal:]))
        recovered = json.loads(wait("read after refusal", lambda: request(lab.url()), timeout=15))
        save(lab.root / "after-read-failure.json", recovered)
        raise
    require(observed["writes"] == 4 and "owner-read" in observed["receipts"],
            "original commit missing before verification retry")
    fourth = invoke(peer, dict(unverified, minimum="fleet"))["receipt"]
    require(fourth == dict(minimum="bucket", result=observed["receipts"]["owner-read"], replayed=True),
            "verification retry repeated or weakened the command")
    save(lab.root / "reconciled.json", fourth)
    save(lab.root / "store-cost.json", lab.proxy.meter.snapshot())
    print("Verified forwarding, blocked recovery, replay, upgrade, lost admission and refused owner check")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/cellule-perf-fault-cells"))
    parser.add_argument("--transport", choices=("http", "stream"), default="http")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--unsupported", action="store_true")
    mode.add_argument("--reset-cycles", type=int, default=0)
    args = parser.parse_args()
    require(0 <= args.reset_cycles <= 4096, "invalid refusal count")
    instance = Lab(args.root.resolve(), args.binary.resolve(), "bucket" if args.unsupported else "fleet", args.transport)
    try:
        exercise(instance, args.unsupported, args.reset_cycles)
    finally:
        instance.close()
