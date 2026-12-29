# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Capture the primitive image's build-bound Node runtime and application files."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys

from primitive_coverage import NODE_STORAGE_FILES, ROOT, sha


def capture(prefix, repository=ROOT):
    executable = prefix / "bin/node"
    app = prefix / "app"
    options = {key: value for key, value in os.environ.items() if key not in ("NODE_OPTIONS", "NODE_PATH")}
    identity = json.loads(subprocess.check_output([
        executable, "-p", "JSON.stringify({version:process.versions.node,platform:process.platform,arch:process.arch})",
    ], env=options))
    architecture = {"arm64": "aarch64", "x64": "x86_64"}[identity["arch"]]
    platform = {"linux": "unknown-linux-gnu", "darwin": "apple-darwin"}[identity["platform"]]
    if int(identity["version"].split(".")[0]) < 24:
        raise ValueError("The primitive voter needs Node 24 or newer")
    with executable.open("rb") as binary:
        executable_digest = hashlib.file_digest(binary, "sha256").hexdigest()
        executable_bytes = os.fstat(binary.fileno()).st_size
    files = {str(executable): {"sha256": executable_digest, "bytes": executable_bytes, "executable": True}}
    for name, source in NODE_STORAGE_FILES.items():
        contents = (repository / source).read_bytes()
        path = app / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(contents)
        path.chmod(0o644)
        files[str(path)] = {"sha256": sha(contents), "bytes": len(contents), "executable": False}
    return {"format": 1, "target": f"{architecture}-{platform}", **identity,
            "prefix": str(prefix), "executable": str(executable), "entry": str(app / "app.mjs"),
            "working_directory": str(app), "files": files}


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("Usage: primitive_node_inventory.py RUNTIME_PREFIX")
    print(json.dumps(capture(Path(sys.argv[1]).resolve()), sort_keys=True, separators=(",", ":")))
