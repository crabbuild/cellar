# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""Move an encrypted Linux checkpoint and its cell between Rust processes."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[2]


def check(binary, kernel, parent):
    with tempfile.TemporaryDirectory(dir=parent) as directory:
        root = Path(directory).resolve()
        empty = root / "empty"
        empty.mkdir()
        key = root / "key"
        key.write_bytes(os.urandom(32))
        other = root / "other-key"
        other.write_bytes(os.urandom(32))
        artifact = root / "state"

        def invoke(action, cell, path=artifact, secret=key, error=None):
            result = subprocess.run(
                [binary, "checkpoint", action, cell, path, secret, kernel],
                cwd=root, capture_output=True, timeout=240,
                env={**os.environ, "PATH": str(empty), "CELLAR_UNKERNEL_CACHE": str(root / "cache")},
            )
            if error:
                if result.returncode == 0 or error not in result.stderr:
                    raise RuntimeError(f"expected {error!r}, got {result.stderr!r}")
                return
            if result.returncode:
                raise RuntimeError(result.stderr.decode(errors="replace"))
            return json.loads(result.stdout)["pid"]

        pid = invoke("save", "original")
        if pid <= 1 or artifact.stat().st_size == 0:
            raise RuntimeError("missing guest process or artifact")
        moved = root / "moved"
        (root / "original").rename(moved)
        tampered = bytearray(artifact.read_bytes())
        tampered[-1] ^= 1
        bad = root / "bad"
        bad.write_bytes(tampered)
        unknown = b"unknown or consumed checkpoint"
        invoke("resume", moved, bad, error=unknown)
        invoke("resume", "unrelated", error=unknown)
        invoke("resume", moved, secret=other, error=b"checkpoint authentication failed")
        if invoke("resume", moved) != pid:
            raise RuntimeError("sleep process did not survive the host restart")
        invoke("resume", moved, error=unknown)
        print(f"Resumed PID {pid} across hosts from {artifact.stat().st_size} bytes. "
              "Rejected corruption, missing ticket, wrong key and replay.")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug/examples/native-unkernel")
    parser.add_argument("--kernel", type=Path, default=ROOT / "tools/qualification/unkernel/unkernel.wasm")
    parser.add_argument("--scratch", type=Path)
    args = parser.parse_args()
    check(args.binary.resolve(), args.kernel.resolve(), args.scratch)
