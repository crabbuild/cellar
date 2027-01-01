# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Exercise a local restart or transfer a synthetic test cell between Linux runners."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import tempfile
import uuid

ROOT = Path(__file__).resolve().parents[2]


def machine():
    boot = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
    return {"arch": platform.machine(), "boot": str(uuid.UUID(boot))}


def check(binary, kernel, parent, export=None, restore=None, peer=None, kwsnap_cpus=None):
    with tempfile.TemporaryDirectory(dir=parent) as directory:
        root = Path(directory).resolve()
        empty = root / "empty"
        empty.mkdir()
        key = root / "key"
        if export or restore:
            # Public fixture key, only for synthetic CI data. Never export a
            # deployment key, the runner environment or a Wasmtime cache.
            key.write_bytes(hashlib.sha256(b"unkernel-ci-fixture-v1").digest())
        else:
            key.write_bytes(os.urandom(32))
        other = root / "other-key"
        other.write_bytes(os.urandom(32))
        bundle = (export or restore or root).resolve()
        artifact = bundle / "state"
        cell = bundle / "cell"
        manifest = bundle / "fixture.json"

        def invoke(action, storage, path=artifact, secret=key, error=None):
            material = [] if action == "kwsnap-save" else [secret]
            topology = [str(kwsnap_cpus)] if kwsnap_cpus else []
            result = subprocess.run(
                [binary, "checkpoint", action, storage, path, *material, kernel, *topology],
                cwd=root, capture_output=True, timeout=300,
                env={"PATH": str(empty), "TMPDIR": str(root),
                     "CELLULE_UNKERNEL_CACHE": str(root / "cache")},
            )
            if error:
                if result.returncode == 0 or error not in result.stderr:
                    raise RuntimeError(f"expected {error!r}, got {result.stderr!r}")
                return
            if result.returncode:
                raise RuntimeError(result.stderr.decode(errors="replace"))
            return json.loads(result.stdout)

        if not restore:
            # Keep the raw file private and out of the uploaded transfer fixture.
            raw = root / "guest.kwsnap"
            digest = root / "trusted.digest"
            private = root / "exchange"
            marker = invoke("kwsnap-save", private, raw)
            if peer:
                # Only synthetic test state is handed to the reference. The
                # channel is a private directory and the digest is established
                # here for this one trusted, locally generated successor.
                successor = root / "returned.kwsnap"
                result = subprocess.run(
                    [peer, kernel, raw, successor], cwd=root, timeout=300,
                    env={"PATH": str(empty), "TMPDIR": str(root), "HOME": str(root)},
                    check=True, stdout=subprocess.PIPE,
                )
                observed = json.loads(result.stdout)
                if observed["original"] != marker:
                    raise RuntimeError("WasmKernel did not recover Cellule's process")
                new = observed["successor"]
                if (new["pid"] <= 1 or new["pid"] == marker["pid"] or
                        not uuid.UUID(new["marker"]).int or new["marker"] == marker["marker"]):
                    raise RuntimeError("expected a distinct process created in WasmKernel")
                marker, raw = new, successor
            with raw.open("rb") as stream:
                if stream.read(8) != b"KWSNAP1\n":
                    raise RuntimeError("invalid KWSNAP1 envelope")
                length = int.from_bytes(stream.read(4), "little")
                if not 0 < length <= 65536 or json.loads(stream.read(length)).get("cpus", 1) != (kwsnap_cpus or 1):
                    raise RuntimeError("wrong KWSNAP1 topology")
                stream.seek(0)
                pin = hashlib.sha256()
                for chunk in iter(lambda: stream.read(65536), b""):
                    pin.update(chunk)
            digest.write_bytes(pin.digest())
            invoke("kwsnap-resume", private, raw, other, error=b"KWSNAP1 digest mismatch")
            if invoke("kwsnap-resume", private, raw, digest) != marker:
                raise RuntimeError("KWSNAP1 lost the guest process")
            invoke("kwsnap-resume", private, raw, digest, error=b"consumed KWSNAP1 checkpoint")
            if peer:
                print("Live KWSNAP1 exchange passed in both directions. Rejected wrong digest and replay.")

        if kwsnap_cpus:
            print(f"KWSNAP1 preserved a live process on {kwsnap_cpus} vCPUs and rejected a wrong digest and replay.")
            return

        if restore:
            fixture = json.loads(manifest.read_text())
            source, destination = fixture["source"], machine()
            if source["boot"] == destination["boot"] or {
                source["arch"], destination["arch"]
            } != {"x86_64", "aarch64"}:
                raise RuntimeError("expected separate ARM64 and x86-64 Linux machines")
            print(f"Restoring {source['arch']} on {destination['arch']} with a distinct boot ID.")
            expected = fixture["process"]
        else:
            if export:
                bundle.mkdir(mode=0o700)
            expected = invoke("save", cell)
            if expected["pid"] <= 1 or uuid.UUID(expected["marker"]).int == 0 or not artifact.stat().st_size:
                raise RuntimeError("missing guest process or artifact")
            if export:
                manifest.write_text(json.dumps({"source": machine(), "process": expected}))
                print(f"Saved PID {expected['pid']} on {platform.machine()} after a clean shutdown.")
                return
            cell = cell.rename(root / "moved")

        tampered = bytearray(artifact.read_bytes())
        tampered[-1] ^= 1
        bad = root / "bad"
        bad.write_bytes(tampered)
        unknown = b"unknown or consumed checkpoint"
        invoke("resume", cell, bad, error=unknown)
        invoke("resume", root / "unrelated", error=unknown)
        invoke("resume", cell, secret=other, error=b"checkpoint authentication failed")
        if invoke("resume", cell) != expected:
            raise RuntimeError("Linux PID or process environment did not survive the transfer")
        invoke("resume", cell, error=unknown)
        print(f"Verified PID {expected['pid']} and marker from {artifact.stat().st_size} bytes. "
              "Rejected corruption, missing ticket, wrong key and replay.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug/examples/native-unkernel")
    parser.add_argument("--kernel", type=Path, default=ROOT / "tools/qualification/unkernel/unkernel.wasm")
    parser.add_argument("--scratch", type=Path)
    parser.add_argument("--kwsnap-cpus", type=int, choices=range(1, 17),
                        help="exercise KWSNAP1 only, using --kernel smp.wasm above one CPU")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--export", type=Path, help="create a synthetic CI fixture on a Linux runner")
    mode.add_argument("--restore", type=Path, help="consume a fixture on the opposite Linux architecture")
    mode.add_argument("--kwsnap-peer", type=Path, help="standalone pinned WasmKernel exchange adapter")
    args = parser.parse_args()
    if args.kwsnap_cpus and (args.export or args.restore):
        parser.error("--kwsnap-cpus cannot transfer portable checkpoints")
    check(args.binary.resolve(), args.kernel.resolve(), args.scratch, args.export, args.restore,
          args.kwsnap_peer.resolve() if args.kwsnap_peer else None, args.kwsnap_cpus)
