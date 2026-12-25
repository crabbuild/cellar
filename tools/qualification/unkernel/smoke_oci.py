# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""Package a local linux/arm64 Debian image and run it without host executables."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

from pack_oci import pack


def check(binary, kernel, image, builder, parent):
    with tempfile.TemporaryDirectory(dir=parent) as directory:
        root = Path(directory)
        disk = root / "debian.ext4"
        digest = pack(image, builder, disk, 128)
        args = [binary.resolve(), "oci", "run", "data", kernel.resolve(), disk, digest]
        literal = 'a b; "$thing"'
        result = subprocess.run(
            [*args, "/bin/sh", "-ec", '. /etc/os-release; printf "%s\\n" "$ID" "$1"; uname -m',
             "test", literal],
            cwd=root, env={**os.environ, "PATH": directory}, check=True,
            stdout=subprocess.PIPE, timeout=180,
        )
        expected = {"id": 1, "exit_code": 0, "stdout": f"debian\n{literal}\naarch64\n", "stderr": ""}
        if json.loads(result.stdout) != [expected]:
            raise RuntimeError(f"unexpected OCI output: {result.stdout!r}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("kernel", type=Path)
    parser.add_argument("--image", default="debian:bookworm-slim")
    parser.add_argument("--builder", default="debian:bookworm-slim")
    parser.add_argument("--scratch", type=Path)
    args = parser.parse_args()
    check(args.binary, args.kernel, args.image, args.builder, args.scratch)
    print("Debian OCI packaging and native Rust guest execution passed.")
