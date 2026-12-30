#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Retire a mutual witness through the dashboard and a local supervisor."""

import argparse
import base64
import json
import os
from pathlib import Path
import secrets
import signal
import time
import urllib.error
import subprocess
import sys

from fleet_witness import Lab, Ledger, address, request, require, save, store_request, validate_snapshot, wait


def recover_frozen(lab, policy, daemon, ledger):
    # Neither node has bucket coverage. Lose the serving processes and
    # recover node1 using only the signed recovery surface on node2.
    holder = lab.nodes.pop("node2")
    os.killpg(holder.pid, signal.SIGKILL)
    holder.wait(timeout=10)
    lab.kill("node1")
    original = lab.lease("node2")
    lab.proxy.hold = False
    wait("expired frozen lease", lambda: time.time() * 1000 > original["expires_ms"] + 1000)
    public, internal = lab.ports["node2"]
    env = dict(PATH=os.environ["PATH"], CELLULE_NODE="node2", CELLULE_TOKIO_THREADS="2",
               CELLULE_DURABILITY="bucket", CELLULE_REBALANCE_INTERVAL_MS="0",
               CELLULE_FLEET_POLICY=json.dumps(policy), CELLULE_FLEET_RECOVERY_ONLY="1",
               AWS_ACCESS_KEY_ID=lab.access, AWS_SECRET_ACCESS_KEY=lab.secret)
    with (lab.root / "recovery-only.log").open("wb") as log:
        directory = lab.root / "node2"
        process = subprocess.Popen(
            [sys.executable, Path(__file__).resolve().parents[1] / "fleet_retire.py",
             "run", lab.root / "supervisor", directory, daemon, "--listen", public,
             "--internal-listen", internal, "--advertise", internal, "--data-dir", directory,
             "--bucket", lab.bucket, "--region", "us-east-1", "--endpoint", lab.endpoint],
            env=env, cwd=lab.root, stdout=log, stderr=subprocess.STDOUT, start_new_session=True)
        lab.nodes["node2"] = process
        lab.supervised.add(process)

    def restricted():
        require(process.poll() is None, "recovery service exited early")
        try:
            request("http://" + internal + "/state", timeout=1)
        except urllib.error.HTTPError as error:
            return error.code == 503
        raise RuntimeError("frozen service admitted management requests")

    wait("signed recovery only", restricted)
    require(lab.lease("node2") == original, "recovery listener changed the retained root")
    lab.launch("node1", policy=policy)
    lab.ready("node1")
    state = json.loads(wait("recovered owner", lambda: request(lab.url(), timeout=10)))
    validate_snapshot([ledger.operations[0]], state, final=True)
    # A successor can CAS the dead session's folded log to recovering
    # and sealed. It must preserve every lease field and log binding.
    def sealed():
        after = lab.lease("node2")
        if (after.get("log") or {}).get("state") != "sealed":
            return False
        expected = dict(original, log=dict(original["log"], state="sealed",
                                           claimant=None, claimed_ms=None))
        require(after == expected, "dead recovery changed authority or binding")
        return True

    wait("dead owner sealed by successor", sealed, 90)
    save(lab.root / "recovered.json", state)
    print("Signed recovery served without restarting the frozen owner")


def exercise(lab, dashboard, recovery_daemon=None):
    lab.start()
    directory = lab.root / "supervisor"
    nodes = {name: dict(disk=secrets.token_hex(16), host=name, region="lab", zone=name)
             for name in ("node1", "node2", "node3")}
    policy = dict(revision=1, nodes=nodes, minimum_followers=1, target_followers=1,
                  distinct_zones=True, observation_ms=30000, max_bytes=256 << 20,
                  max_rows=100000, max_age_ms=30000)
    save(lab.root / "policy.json", policy)
    secret = json.dumps(dict(version=1, key=base64.b64decode(lab.peer).hex())).encode()
    with store_request(lab.endpoint, f"{lab.bucket}/fleet/peer-auth.json",
                       lab.access, lab.secret, "PUT", secret) as response:
        require(response.status == 200, "could not provision lab signing")
    for node in ("node1", "node2"):
        lab.launch(node, policy=policy, supervisor=directory if node == "node2" else None)
        lab.ready(node)
    wait("mutual ensemble", lambda: all((lab.lease(n).get("log") or {}).get("ensemble") == [other]
         for n, other in (("node1", "node2"), ("node2", "node1"))), 90)
    ledger = Ledger(lab.root / "operations.json", 2, 1)
    listen = address()
    config = lab.root / "console.json"
    save(config, dict(listen=listen, assets="assets", audit="audit.sqlite", origins=[],
                      fleets=[dict(id="lab", name="lab", environment="local", region="us-east-1",
                                   bucket=lab.bucket, endpoint=lab.endpoint, exclusion_directory=str(directory))],
                      users=[dict(id="operator", token_env="CELLULE_DASHBOARD_TOKEN",
                                  grants=dict(lab=["metadata_read", "fleet_retire"]))]))
    token = secrets.token_hex(32)
    env = dict(PATH=os.environ["PATH"], CELLULE_DASHBOARD_TOKEN=token)
    controller = None

    def launch():
        nonlocal controller
        with (lab.root / "console.log").open("ab") as log:
            controller = subprocess.Popen([dashboard, "--config", config], cwd=lab.root,
                                          env=dict(env, AWS_ACCESS_KEY_ID=lab.access,
                                                   AWS_SECRET_ACCESS_KEY=lab.secret),
                                          stdout=log, stderr=subprocess.STDOUT)

    def cli(action, *extra):
        result = subprocess.run([sys.executable, Path(__file__).resolve().parents[1] / "fleet_retire.py",
                                 action, "--fleet", "lab", "--endpoint", "http://" + listen,
                                 "--node", "node2", *extra], env=env, capture_output=True, timeout=70)
        if result.returncode:
            raise OSError(result.stderr.decode()[-240:])
        return json.loads(result.stdout)

    def restart():
        controller.kill()
        controller.wait()
        launch()
        return wait("controller", lambda: cli("status"))

    try:
        lab.proxy.hold = True
        for cell, node in enumerate(("node1", "node2")):
            url = f"http://{lab.ports[node][0]}/cells/{cell:04}"
            require(ledger.attempt(ledger.operations[cell], url), "missing witness ACK")
            require(lab.lease(node)["log"]["may_have_fleet_acks"], "missing activation")
        launch()
        before = wait("dashboard", lambda: cli("dry_run"))
        require(any(r["owner"] == "node1" for r in before["dependencies"]), "missing witness")
        guards = ["--disk", before["disk"], "--generation", before["generation"],
                  "--revision", str(before["revision"]), "--operation", secrets.token_hex(16)]
        frozen = cli("begin", *guards)
        require(frozen["step"] == "Frozen" and restart() == frozen, "lost freeze")
        require(cli("begin", *guards) == frozen, "lost reply changed freeze")
        require(cli("resume", *guards)["step"] == "Evacuating", "missing evacuation")
        restart()
        require(cli("resume", *guards)["blocked"] == "Incoming", "released only witness")
        if recovery_daemon:
            recover_frozen(lab, policy, recovery_daemon, ledger)
            require(not restart()["removable"], "unjoined disk authorized")
            return
        lab.proxy.hold = False
        lab.launch("node3", policy=policy)
        lab.ready("node3")
        wait("successor", lambda: (lab.lease().get("log") or {}).get("ensemble") == ["node3"], 90)
        wait("joined handoff", lambda: cli("resume", *guards)["step"] == "Drained", 150)
        require(lab.nodes["node2"].wait(timeout=20) == 0, "supervised process failed")
        restart()
        require(cli("resume", *guards)["blocked"] == "Exclusion", "missing deployment interlock")
        for _ in range(2):
            cli("exclude", "--directory", str(directory))
        lab.launch("node2", policy=policy, supervisor=directory)
        require(lab.nodes["node2"].wait(timeout=10) != 0 and
                "disk permanently excluded" in (lab.root / "node2.log").read_text(), "restart succeeded")
        require(cli("resume", *guards)["step"] == "Excluded", "missing exclusion")
        restart()
        receipt = cli("resume", *guards)
        require(receipt == restart() and receipt["removable"] and not receipt["dependencies"],
                "terminal receipt changed")
        save(lab.root / "receipt.json", receipt)
        for cell in (0, 1):
            url = lab.url()[:-4] + f"{cell:04}"
            state = json.loads(wait("successor receipt", lambda: request(url, timeout=10)))
            validate_snapshot([ledger.operations[cell]], state, final=True)
            save(lab.root / f"cell-{cell}.json", state)
        require(ledger.attempt(ledger.operations[-1], lab.url()), "successor did not serve")
        print("Retirement and successor receipts verified")
    finally:
        if controller:
            controller.kill()
            controller.wait()
        ledger.save()
        ledger.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/cellule-perf-fault-cells"))
    parser.add_argument("--dashboard", type=Path, default=Path("target/debug/cellule-dashboard"))
    parser.add_argument("--recovery-daemon", type=Path, help="test loss of both processes after freeze")
    args = parser.parse_args()
    instance = Lab(args.root.resolve(), args.binary.resolve(), "fleet", "http")
    try:
        exercise(instance, args.dashboard.resolve(), args.recovery_daemon.resolve() if args.recovery_daemon else None)
    finally:
        instance.close()
