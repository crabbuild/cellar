#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Check daemon profile admission and bucket-only witnesses on a fresh local store."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import subprocess

from fleet_witness import Lab, address, request, require, save, sha, store_request, wait


def start(lab, node, mode, policy, stage, rejection=None):
    public, internal = address(), address()
    lab.ports[node] = public, internal
    env = dict(PATH=os.environ["PATH"], CELLULE_NODE=node, CELLULE_TOKIO_THREADS="2",
               CELLULE_DURABILITY=mode, CELLULE_REBALANCE_INTERVAL_MS="0", RUST_LOG="warn",
               AWS_ACCESS_KEY_ID=lab.access, AWS_SECRET_ACCESS_KEY=lab.secret)
    if policy is not None:
        env["CELLULE_FLEET_POLICY"] = json.dumps(policy)
    log = lab.root / (stage + ".log")
    with log.open("wb") as out:
        process = subprocess.Popen(
            [lab.binary, "--listen", public, "--internal-listen", internal, "--advertise", internal,
             "--data-dir", lab.root / node, "--bucket", lab.bucket, "--region", "us-east-1",
             "--endpoint", lab.endpoint], env=env, cwd=lab.root, stdout=out, stderr=subprocess.STDOUT)
        lab.nodes[node] = process
    if rejection is None:
        lab.ready(node)
    else:
        require(process.wait(timeout=30) != 0 and rejection in log.read_text(),
                f"missing expected startup refusal for {stage}")


def exercise(lab):
    nodes = {name: dict(disk=secrets.token_hex(16), host=name, region="lab", zone=name)
             for name in ("node1", "node2", "node3")}
    for name, facts in nodes.items():
        directory = lab.root / name
        directory.mkdir()
        (directory / "fleet-disk").write_text(facts["disk"])
    policy = dict(revision=1, minimum_followers=2, target_followers=2, distinct_zones=True,
                  observation_ms=30000, max_rows=100000, max_bytes=256 << 20, max_age_ms=30000, nodes=nodes)
    save(lab.root / "policy.json", policy)
    start(lab, "node1", "fleet", policy, "unprovisioned", "missing Fleet durability authority")
    # Supply canonical bytes independently to the disposable bucket. A change
    # in the daemon's interpretation must fail the lease digest comparison.
    encoded = json.dumps(dict(incoming_reservations=True, policy=policy), separators=(",", ":")).encode()
    records = {"fleet/retiring.json": None}
    for node, facts in nodes.items():
        records[f"fleet/incoming/{facts['disk']}.json"] = dict(
            node=node, disk=facts["disk"], policy=hashlib.sha256(encoded).hexdigest(),
            revision=1, incoming={}, retirement=None)
    for name, value in records.items():
        with store_request(lab.endpoint, lab.bucket + "/" + name, lab.access, lab.secret,
                           "PUT", json.dumps(value).encode()) as response:
            require(response.status == 200, "could not initialize incoming registry")
    with store_request(lab.endpoint, lab.bucket + "/fleet/durability-v1.json",
                       lab.access, lab.secret, "PUT", encoded) as response:
        require(response.status == 200, "fixture failed to provision")
    mismatch = "conflicting Fleet durability authority"
    start(lab, "node1", "bucket", None, "missing", mismatch)
    start(lab, "node1", "bucket", dict(policy, revision=2), "mismatch", mismatch)
    for node in ("node2", "node3", "node1"):
        start(lab, node, "fleet" if node == "node1" else "bucket", policy, node)
        require(lab.lease(node)["profile"] == hashlib.sha256(encoded).hexdigest(), "lease digest mismatch")
    wait("two eligible followers", lambda: lab.state()["durability"]["owner"]["eligible"] == 2, 90)
    reply = json.loads(request("http://" + lab.ports["node1"][0] + "/counters/test", method="POST"))
    require(reply["count"] == 1, "counter failed")
    sample = lab.state()["durability"]
    save(lab.root / "sample.json", sample)
    require(sample["decisions"]["default"]["fleet"]["accepted"] == 1
            and lab.lease()["log"]["may_have_fleet_acks"], "no final Fleet decision")
    for node in ("node1", "node2", "node3"):
        request("http://" + lab.ports[node][1] + "/shutdown?handoff=preserve", method="POST")
        require(lab.nodes[node].wait(timeout=45) == 0, "preserve failed")
    return dict(refusals=3, bucket_only_followers=2, accepted=1, binary_sha256=sha(lab.binary))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/cellule-native-counter"))
    args = parser.parse_args()
    lab = Lab(args.root.resolve(), args.binary.resolve(), "fleet", "http")
    try:
        lab.start()
        result = exercise(lab)
        save(lab.root / "result.json", result)
        print(json.dumps(result))
    finally:
        lab.close()


if __name__ == "__main__":
    main()
