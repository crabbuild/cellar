# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Deterministic workloads for the pinned ARM64 Python distribution."""

from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import time

from .pack_oci import pack


# Python 3.12 slim bookworm (guest) and Debian bookworm slim (native builder).
PYTHON = "python@sha256:632b142d1919e68b62ff253ce73cec78dc0ea7ae7809f096f50e36311ac3d0b2"
BUILDER = "debian@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c"


@dataclass(frozen=True)
class Case:
    name: str
    command: tuple
    stdout: str
    stderr: str = ""
    status: int = 0


SQLITE = """
import sqlite3
db = sqlite3.connect("ledger.db", timeout=0)
print(db.execute("pragma journal_mode=wal").fetchone()[0])
db.execute("create table ledger(id integer primary key, amount integer)")
db.executemany("insert into ledger values (?,?)", [(1, 73), (2, 29)])
db.commit()
reader = sqlite3.connect("ledger.db", timeout=0)
db.execute("update ledger set amount=0")
print(reader.execute("select sum(amount) from ledger").fetchone()[0])
db.rollback()
db.execute("insert into ledger values (3, -2)")
db.commit()
reader.close()
db.close()
db = sqlite3.connect("ledger.db")
print(db.execute("pragma integrity_check").fetchone()[0])
print(*db.execute("select count(*), sum(amount) from ledger").fetchone())
db.close()
"""

FILES = """
import mmap, os
from pathlib import Path
p = Path("nested/a b")
p.parent.mkdir()
p.write_bytes(b"old")
os.link(p, "original")
os.symlink(p, "latest")
with p.open("rb") as old, open("next", "w+b") as f:
    f.truncate(131073)
    with mmap.mmap(f.fileno(), 0) as pages:
        pages[65535:65538] = b"new"
        pages.flush()
    os.fsync(f.fileno())
    os.replace("next", p)
    print(old.read().decode(), Path("original").read_text())
data = Path("latest").read_bytes()
if data != bytes(65535) + b"new" + bytes(65535):
    raise RuntimeError("unexpected sparse file contents")
print(len(data), data[65535:65538].decode())
"""

PIPE = """
import hashlib, subprocess
data = bytes(range(256)) * 512 + b"end"
packed = subprocess.run(["gzip", "-n"], input=data, capture_output=True, check=True)
plain = subprocess.run(["gzip", "-dc"], input=packed.stdout, capture_output=True, check=True)
if packed.stderr or plain.stderr or len(packed.stdout) >= len(data):
    raise RuntimeError("unexpected gzip result")
print(hashlib.sha256(plain.stdout).hexdigest())
"""

ARCHIVE = """
mkdir src dest
printf 'pear,4\\napple,9\\npear,7\\n' >'src/order list'
tar -czf orders.tar.gz src
tar -xzf orders.tar.gz -C dest
cmp 'src/order list' 'dest/src/order list'
awk -F, '{ totals[$1] += $2 } END { for (k in totals) print k, totals[k] }' 'dest/src/order list' > totals
LC_ALL=C sort totals
"""

CASES = (
    Case("sqlite-wal", ("python3", "-I", "-c", SQLITE), "wal\n102\nok\n3 100\n"),
    Case("atomic-replace", ("python3", "-I", "-c", FILES), "old old\n131073 new\n"),
    Case("gzip-pipes", ("python3", "-I", "-c", PIPE),
         hashlib.sha256(bytes(range(256)) * 512 + b"end").hexdigest() + "\n"),
    Case("tar-awk-sort", ("/bin/sh", "-ec", ARCHIVE), "apple 9\npear 11\n"),
    Case("failure-status", ("/bin/sh", "-ec", "echo partial; echo rejected >&2; exit 23"),
         "partial\n", "rejected\n", 23),
)

# Leave this directory in place. Every subsequent guest must start clean.
LAUNCH = 'test "$(uname -m)" = aarch64; mkdir /tmp/compat; cd /tmp/compat; exec "$@"'


def check(case, records):
    expected = {"id": 1, "exit_code": case.status, "stdout": case.stdout, "stderr": case.stderr}
    if (records != [expected] or type(records[0]["id"]) is not int
            or type(records[0]["exit_code"]) is not int):
        raise ValueError(f"unexpected guest result for {case.name}")


def exercise(binary, kernel, disk, digest, output):
    """Use a new host process, cell directory and guest overlay for every case."""
    measurements = []
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        cache = root / "cache"
        cache.mkdir(mode=0o700)
        env = dict(os.environ, PATH=str(root), CELLULE_UNKERNEL_CACHE=str(cache))
        for order, cases in (("forward", CASES), ("reverse", reversed(CASES))):
            for case in cases:
                name = f"{order}-{case.name}"
                command = [binary, "oci", "run", name, kernel, disk, digest,
                           "/bin/sh", "-ec", LAUNCH, "compat", *case.command]
                started = time.monotonic_ns()
                try:
                    raw = subprocess.check_output(command, cwd=root, env=env, timeout=240)
                    elapsed = (time.monotonic_ns() - started) // 1000
                    check(case, json.loads(raw))
                except (ValueError, subprocess.SubprocessError) as error:
                    raise RuntimeError(f"application failed: {name}") from error
                measurements.append(dict(case=case.name, order=order, process_us=elapsed))
                print(f"{name} passed in {elapsed} us", flush=True)
                (output / "applications.json").write_text(json.dumps({
                    "image": PYTHON, "builder": BUILDER, "rootfs_sha256": digest,
                    "guest_arch": "aarch64", "measurements": measurements,
                    "complete": len(measurements) == 2 * len(CASES),
                }, indent=2))


def run(binary, kernel, output):
    subprocess.run(["docker", "pull", "--platform=linux/arm64", PYTHON], check=True, timeout=300)
    subprocess.run(["docker", "pull", BUILDER], check=True, timeout=300)
    with tempfile.TemporaryDirectory() as tmp:
        disk = Path(tmp).resolve() / "root.ext4"
        digest = pack(PYTHON, BUILDER, disk, 256)
        exercise(binary, kernel, disk, digest, output)
