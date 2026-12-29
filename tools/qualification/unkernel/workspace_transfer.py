# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Pass a synthetic fleet replica between native workspace test processes."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import sqlite3
import subprocess
import tempfile
import uuid

TEST = "workspaces::transfer::workspace_handoff"
ROOT = Path(__file__).resolve().parents[3]


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["export", "promote", "verify"])
    parser.add_argument("binary", type=Path)
    parser.add_argument("--source", type=Path)
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if bool(args.source) != (args.phase != "export") or bool(args.output) != (args.phase != "verify"):
        parser.error("export needs output, promote needs both paths and verify needs source")

    arch = {"arm64": "aarch64"}.get(platform.machine(), platform.machine())
    boot = Path("/proc/sys/kernel/random/boot_id")
    machine = {"arch": arch, "os": platform.system()}
    if machine["os"] == "Linux":
        machine["boot"] = str(uuid.UUID(boot.read_text().strip()))
    with tempfile.TemporaryDirectory() as directory:
        store = Path(directory) / "fleet.sqlite"
        fork = store.with_suffix(".fork")
        source = arch
        if args.source:
            manifest = json.loads((args.source / "receipt.json").read_text())
            prior = manifest["machine"]
            source = prior["arch"]
            if args.phase == "promote":
                if {arch, source} != {"aarch64", "x86_64"} or machine["boot"] == prior["boot"]:
                    raise RuntimeError("expected independent ARM64 and x86-64 Linux boots")
            elif machine == prior:
                raise RuntimeError("expected an independent verification host")
            replica = args.source / store.name
            if manifest["sha256"] != digest(replica):
                raise RuntimeError("replica checksum mismatch")
            shutil.copyfile(replica, store)
            transfer = args.source / fork.name
            if digest(transfer) != manifest["fork_sha256"]:
                raise RuntimeError("fork checksum mismatch")
            shutil.copyfile(transfer, fork)

        result = subprocess.run(
            [args.binary.resolve(), "--exact", TEST, "--ignored", "--nocapture"],
            cwd=ROOT, env={**os.environ, "CELLULE_WORKSPACE_FIXTURE": str(store),
                           "CELLULE_WORKSPACE_PHASE": args.phase, "CELLULE_WORKSPACE_FROM": source},
            stdout=subprocess.PIPE, text=True, timeout=600, check=True,
        )
        if "1 passed" not in result.stdout or not store.is_file():
            raise RuntimeError(f"workspace phase did not execute: {result.stdout}")
        if args.output:
            args.output.mkdir(mode=0o700)
            snapshot = args.output / store.name
            # Include committed WAL frames without moving any live node files.
            with sqlite3.connect(store) as db, sqlite3.connect(snapshot) as saved:
                db.backup(saved)
                if saved.execute("PRAGMA integrity_check").fetchall() != [("ok",)]:
                    raise RuntimeError("invalid replica backup")
            saved.close()
            db.close()
            shutil.copyfile(fork, args.output / fork.name)
            (args.output / "receipt.json").write_text(json.dumps({
                "machine": machine, "sha256": digest(snapshot), "fork_sha256": digest(fork),
            }))


if __name__ == "__main__":
    main()
