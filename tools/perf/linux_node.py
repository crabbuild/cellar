# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""One private, ephemeral Linux benchmark node, controlled through SSH stdin."""

import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import sqlite3
import statistics
import tempfile
import time


def storage_probe(root):
    with tempfile.TemporaryDirectory(dir=root) as directory:
        db = sqlite3.connect(Path(directory) / "probe.sqlite", isolation_level=None)
        try:
            if db.execute("pragma journal_mode=WAL").fetchone()[0] != "wal":
                raise RuntimeError("SQLite WAL required")
            db.execute("pragma synchronous=FULL")
            db.execute("CREATE TABLE ticks(id INTEGER PRIMARY KEY, n INTEGER NOT NULL)")
            db.execute("INSERT INTO ticks VALUES(1,0)")
            samples = []
            for i in range(110):
                start = time.perf_counter_ns()
                result = db.execute("UPDATE ticks SET n=n+1 WHERE id=1 RETURNING n").fetchall()
                elapsed = (time.perf_counter_ns() - start) / 1e6
                if result != [(i + 1,)]:
                    raise RuntimeError("invalid probe counter")
                if i >= 10:
                    samples.append(elapsed)
        finally:
            db.close()
    p50, p99 = statistics.median(samples), sorted(samples)[98]
    return dict(sqlite=sqlite3.sqlite_version, load1=os.getloadavg()[0], samples_ms=samples,
                p50_ms=p50, p99_ms=p99, stable=p50 <= .65 and p99 <= 3)


def identity(path):
    value = Path(path).read_bytes().strip()
    if not value:
        raise RuntimeError("empty host identity")
    return hashlib.sha256(value).hexdigest()


def main():
    if platform.system() != "Linux":
        raise RuntimeError("Linux host required")
    os.umask(0o077)
    root = Path.home() / "cellar-lab"
    binary = root / "cellar-perf-cells"
    with binary.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha256").hexdigest()
    fs = subprocess.check_output(["findmnt", "-n", "-o", "FSTYPE", "-T", root], text=True).strip()
    if fs not in ("ext4", "xfs", "btrfs"):
        raise RuntimeError("dedicated persistent Linux volume required")
    print(json.dumps(dict(machine=identity("/etc/machine-id"), boot=identity("/proc/sys/kernel/random/boot_id"),
                          kernel=platform.release(), arch=platform.machine(), fs=fs, binary=digest,
                          cpus=len(os.sched_getaffinity(0)))), flush=True)
    config = sys.stdin.readline()
    if not config:
        return
    cfg = json.loads(config)
    directory = root / cfg["bucket"]
    directory.mkdir()
    env = dict(PATH=os.environ["PATH"], CELLAR_PERF_NODE=cfg["node"], CELLAR_PERF_PEER_KEY=cfg["peer"],
               CELLAR_PERF_DATA_DIR=str(directory / "disk"), CELLAR_PERF_THREADS="2", CELLAR_PERF_LOG_LEVEL="warn",
               CELLAR_PERF_DURABILITY="fleet", CELLAR_PERF_LOG_TRANSPORT="stream", CELLAR_PERF_TTL_MS=str(cfg["ttl"]),
               AWS_ACCESS_KEY_ID=cfg["access"], AWS_SECRET_ACCESS_KEY=cfg["secret"])
    with (directory / "node.log").open("xb") as log:
        proc = subprocess.Popen([binary, "--bucket", cfg["bucket"], "--endpoint", cfg["endpoint"],
                                 "--region", "us-east-1", "--listen", cfg["public"],
                                 "--internal-listen", cfg["internal"], "--advertise", cfg["internal"]],
                                cwd=directory, env=env, stdin=subprocess.DEVNULL, stdout=log, stderr=log)
        try:
            for command in sys.stdin:
                if command.strip() == "kill":
                    proc.kill()
                    print(proc.wait(timeout=10), flush=True)
                    return
                if command.strip() == "probe":
                    print(json.dumps(storage_probe(directory)), flush=True)
                if command.strip() == "status":
                    print(json.dumps(proc.poll()), flush=True)
        finally:
            proc.kill()
            proc.wait()


if __name__ == "__main__":
    main()
