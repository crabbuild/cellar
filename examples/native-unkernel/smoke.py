# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""Exercise the built CLI across independent host processes, without Node.js."""

import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile


def check(binary, kernel, root):
    def invoke(*args):
        # Only the run command gets a kernel path. The default path doesn't
        # exist in this working directory and PATH has no host executables.
        result = subprocess.run(
            [binary, *args],
            cwd=root,
            env={**os.environ, "PATH": str(root)},
            check=True,
            stdout=subprocess.PIPE,
            timeout=180,
        )
        return json.loads(result.stdout)

    rows = []
    for run_id in (1, 2):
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


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as directory:
        check(Path(sys.argv[1]).resolve(), Path(sys.argv[2]).resolve(), Path(directory))
    print("Two disposable Linux runs and both SQLite history reads passed.")
