#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Loopback development drill. Three independent voter processes, one RustFS.
No cloud accounts, Docker, existing stores or existing voter paths are used.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import secrets
import signal
import socket
import subprocess
import tempfile
import time

from primitive_lab import Development, free_ports, probe_bucket, request, require

ROOT = Path(__file__).resolve().parents[2]
BINARY = ROOT / "target/debug/cellule-perf-cell-group"
SLOTS = range(3)


def until(probe, description):
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        result = probe()
        if result is not None:
            return result
        time.sleep(.2)
    raise RuntimeError(f"timed out waiting for {description}")


def stop(process, crash=False):
    if process.poll() is not None:
        raise RuntimeError("process exited unexpectedly")
    if crash:
        process.kill()
    else:
        process.terminate()
    try:
        status = process.wait(timeout=30)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()
        raise
    require(status == (-signal.SIGKILL if crash else 0), f"unexpected process status {status}")


def exercise(root, mode, minimum):
    for port in [*range(7100, 7109), *range(8080, 8083)]:
        with socket.socket() as check:
            # The previous profile may still have sockets in TIME_WAIT.
            check.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            check.bind(("127.0.0.1", port))
            check.listen()
    port, = free_ports(1)
    keys = dict(access=secrets.token_hex(10), secret=secrets.token_hex(32), token=secrets.token_hex(32))
    env = {"PATH": os.environ["PATH"]}
    store_env = dict(env, RUSTFS_ACCESS_KEY=keys["access"], RUSTFS_SECRET_KEY=keys["secret"],
                     RUSTFS_CONSOLE_ENABLE="false", RUSTFS_OBS_LOGGER_LEVEL="error")
    address = f"127.0.0.1:{port}"
    data = root / "objects"
    data.mkdir()
    voters = {}
    with (root / "rustfs.log").open("wb") as log:
        store = subprocess.Popen(["rustfs", "server", "--address", address, str(data)],
                                 env=store_env, cwd=root, stdout=log, stderr=subprocess.STDOUT)
    try:
        endpoint = "http://" + address
        config = dict(keys, endpoint=endpoint, bucket=probe_bucket(endpoint, keys),
                      prefix="cellule-cg-dr-" + secrets.token_hex(12),
                      rooted=mode == "extents", facets=True, facet_minimum_s3=minimum == "s3",
                      fence_public=[0]*32, certificate=[], recovery=[],
                      peers=[[dict(host="127.0.0.1", disk=list(secrets.token_bytes(16)),
                                   process=list(secrets.token_bytes(16))) for _ in SLOTS] for _ in range(2)])
        path = root / "config.json"
        path.write_text(json.dumps(config))
        env.update(CELLULE_GROUP_CONFIG=str(path), CELLULE_GROUP_DATA=str(root))
        subprocess.run([BINARY], env=dict(env, CELLULE_GROUP_ACTION="init"), cwd=root,
                       timeout=60, check=True, capture_output=True)

        def launch(slot, retained=False):
            disk = root / f"voter-{slot}"
            disk.mkdir(exist_ok=retained)
            child = dict(env, CELLULE_GROUP_NODE=str(slot), CELLULE_GROUP_DATA=str(disk),
                         CELLULE_GROUP_RETAINED=str(retained).lower())
            with (root / f"voter-{slot}.log").open("ab") as log:
                voters[slot] = subprocess.Popen([BINARY], env=child, cwd=root,
                                                stdout=log, stderr=subprocess.STDOUT)

        def call(slot, **body):
            require(voters[slot].poll() is None, f"voter {slot} exited")
            status, value = request(f"http://127.0.0.1:{8080+slot}/control", keys["token"], body, timeout=25)
            return value if status == 200 else None

        def leader():
            for slot in voters:
                status = call(slot, action="status")
                if status and status["ready"] and status["leader"] == slot + 1:
                    return slot
            return None

        def check(slot, n):
            reply = call(slot, action="query", cell="alpha", stale=True)
            if not reply or reply["value"] < n:
                return None
            expected = [{"generation": i, "ledger": "|".join(f"{j}:{marker}" for j in range(1, n+1))}
                        for i, marker in [(1, "balance"), (2, "entries")]]
            if n == 2:
                expected[0]["ledger"] = "1:balance|2:upgraded"
            expected[0]["payload_bytes"] = 288 * 4096
            require(reply["value"] == n and reply["facets"] == expected, "child cut mismatch")
            return True

        def ready():
            slot = until(leader, "ready leader")
            require(call(slot, action="archive") == {"registered": True}, "archive registration failed")
            return slot

        def write(slot, sequence):
            action = dict(action="command", cell="alpha", sequence=sequence,
                          input=[2 if sequence == 1 else 4], s3=minimum == "s3",
                          retry_until_ms=int(time.time()*1000)+300000)
            reply = call(slot, **action)
            require(reply and reply["result"]["value"] == sequence and reply["minimum_s3"] == action["s3"]
                    and (reply["s3"] or not action["s3"]), f"missing proof for command {sequence}")
            return action, reply

        def verify_retry(slot, action, receipt):
            before = call(slot, action="status")["commands"]
            replay = call(slot, **action)
            require(replay and all(replay[key] == receipt[key]
                                   for key in ("result", "version", "minimum_s3", "s3")),
                    "retry changed the committed receipt or proof")
            require(call(slot, action="status")["commands"] == before, "retry executed the handler")

        for slot in SLOTS:
            launch(slot)
        original = ready()
        enrollment = call(original, action="enroll", cell="alpha")
        require(enrollment and enrollment["s3"], "enrollment lacks S3 proof")
        action, receipt = write(original, 1)
        stop(voters.pop(original), crash=True)
        successor = ready()
        require(successor != original, "leader did not change")
        until(lambda: check(successor, 1), "post-crash child")
        verify_retry(successor, action, receipt)
        second, upgraded = write(successor, 2)
        launch(original, retained=True)
        for slot in SLOTS:
            until(lambda: check(slot, 2), "replicated child")
        for slot in SLOTS:
            stop(voters.pop(slot), crash=True)
        for slot in SLOTS:
            launch(slot, retained=True)
        restarted = ready()
        verify_retry(restarted, second, upgraded)
        for slot in SLOTS:
            until(lambda: check(slot, 2), "recovered child")
        for slot in SLOTS:
            stop(voters.pop(slot))
        require(store.poll() is None, "RustFS exited")
        return dict(mode=mode, minimum=minimum, payload_bytes=288*4096,
                    killed_member=original+1, new_leader=successor+1, verified_retries=2, upgrade_verified=True,
                    restarted_voters=3, recovered_value=2, nested_generation=2)
    finally:
        for process in [*voters.values(), store]:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait()


def mixed(root):
    """Run the adapter matrix with disposable storage and in-process voters."""
    lab = Development(root / "mixed", {}, "rustfs", "development", {})
    try:
        store = lab.start_rustfs()
        env = dict(os.environ, AWS_ACCESS_KEY_ID=lab.secrets["access"],
                   AWS_SECRET_ACCESS_KEY=lab.secrets["secret"], AWS_EC2_METADATA_DISABLED="true",
                   CELLULE_CELL_GROUPS_RUSTFS_ENDPOINT=store["endpoint"],
                   CELLULE_CELL_GROUPS_RUSTFS_BUCKET=store["bucket"],
                   CELLULE_CELL_GROUPS_RUSTFS_PREFIX=store["prefix"], TMPDIR=str(root))
        case = "rustfs_mixed_facets_upgrade_across_all_three_runtimes"
        command = ["cargo", "test", "--locked", "-p", "cellule-rpc-qualification",
                   "--features", "full", "--test", "mixed_facets", "--", case,
                   "--exact", "--ignored", "--test-threads=1"]
        run = subprocess.run(command, cwd=ROOT, env=env, stdout=subprocess.PIPE, text=True)
        print(run.stdout, end="", flush=True)
        run.check_returncode()
        require(f"test {case} ... ok" in run.stdout.splitlines(), "mixed facet case did not run")
        require(lab.store.poll() is None, "RustFS exited")
    finally:
        lab.stop()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--mixed", action="store_true",
                        help="run mixed-language in-process groups instead of the native crash drill")
    args = parser.parse_args()
    os.umask(0o077)
    if args.mixed:
        with tempfile.TemporaryDirectory(dir=args.scratch.resolve()) as root:
            mixed(Path(root))
        return
    with BINARY.open("rb") as binary:
        digest = hashlib.file_digest(binary, "sha256").hexdigest()
    print(json.dumps(dict(binary_sha256=digest, platform="single-host development")), flush=True)
    for mode in ["materialized", "extents"]:
        for minimum in ["quorum", "s3"]:
            with tempfile.TemporaryDirectory(dir=args.scratch.resolve()) as root:
                print(json.dumps(exercise(Path(root), mode, minimum)), flush=True)


if __name__ == "__main__":
    main()
