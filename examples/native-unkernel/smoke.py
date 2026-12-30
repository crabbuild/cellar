# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Exercise the built CLI across independent host processes, without Node.js."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def check(binary, kernel, root):
    env = {**os.environ, "PATH": str(root)}
    env.pop("CELLULE_UNKERNEL_CACHE", None)

    def invoke(*args, data=b""):
        # Only guest operations and preparation get a kernel. The default path doesn't
        # exist in this working directory and PATH has no host executables.
        result = subprocess.run(
            [binary, *args],
            cwd=root,
            env=env,
            input=data,
            check=True,
            stdout=subprocess.PIPE,
            timeout=180,
        )
        return json.loads(result.stdout)

    rows = []
    for run_id in (1, 2):
        if run_id == 2:
            env["CELLULE_UNKERNEL_CACHE"] = str(root.resolve() / "cache")
            for hit in (False, True):
                result = invoke("prepare", kernel)
                if result != {"prepared": True, "already_cached": hit}:
                    raise RuntimeError(f"unexpected preparation result: {result!r}")
        expected = {
            "id": run_id,
            "stdout": "Linux\ntotal=55\n",
            "stderr": "processed 3 scores\n",
            "exit_code": 0,
        }
        result = invoke("run", "data", kernel)
        if result != [expected]:
            raise RuntimeError(f"unexpected Linux result: {result!r}")
        rows.insert(0, expected)
        history = invoke("history", "data")
        if history != rows:
            raise RuntimeError(f"unexpected SQLite history: {history!r}")

    logs = {"id": 1, "stdout": "errors=2 warnings=1\n", "stderr": "", "exit_code": 0}
    orders = {"id": 1, "stdout": "orders=3 total_cents=4298\n", "stderr": "", "exit_code": 0}
    failed = {"id": 2, "stdout": "", "stderr": "invalid cents on line 2\n", "exit_code": 2}
    for name, data, expected in [
        ("logs", b"INFO started\nWARN retry\nERROR timeout\nERROR rollback\n", logs),
        ("orders", b"1299\n2500\n499", orders),
        ("orders", b"1299\noops\n", failed),
    ]:
        result = invoke(name, "run", "data", kernel, data=data)
        if result != [expected]:
            raise RuntimeError(f"unexpected {name} result: {result!r}")
    for name, expected in [("logs", [logs]), ("orders", [failed, orders])]:
        result = invoke(name, "history", "data")
        if result != expected:
            raise RuntimeError(f"unexpected {name} history: {result!r}")
    key = "batch-42"
    expected = dict(state="completed", exit_code=0, stdout="orders=2 total_cents=25\n", stderr="")
    if invoke("orders", "status", key, "data") != {"state": "missing"}:
        raise RuntimeError("unexpected receipt before execution")
    for _ in range(2):
        if invoke("orders", "once", key, "data", kernel, data=b"10\n15") != expected:
            raise RuntimeError("unexpected durable result")
    if invoke("orders", "status", key, "data") != expected:
        raise RuntimeError("missing durable result across restart")
    if invoke("logs", "status", key, "data") != {"state": "missing"}:
        raise RuntimeError("receipt crossed cell boundary")
    for _ in range(2):
        result = invoke("volume", "once", "seed", "data", kernel)
        if result != dict(state="completed", exit_code=0, stdout="1\n", stderr=""):
            raise RuntimeError(f"unexpected volume receipt: {result!r}")
    result = invoke("volume", "run", "data", kernel)
    if result != [dict(id=1, exit_code=0, stdout="2\n", stderr="")]:
        raise RuntimeError(f"unexpected volume after restart: {result!r}")
    if invoke("history", "data") != rows:
        raise RuntimeError("other jobs changed the demo cell")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        check(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve(), Path(directory))
    print("Linux jobs, durable receipts and separate SQLite histories passed.")
