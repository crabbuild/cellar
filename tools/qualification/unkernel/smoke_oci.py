# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""Package a local linux/arm64 Debian image and run it without host executables."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[3]


def check(cli, binary, kernel, image, builder, parent, pull=False):
    with tempfile.TemporaryDirectory(dir=parent) as directory:
        root = Path(directory).resolve()
        bundle = root / "debian"
        built = json.loads(subprocess.check_output(
            [cli, "image", "build", *(["--pull"] if pull else []), "--from", image, "--builder", builder, "--name", "debian",
             "--size-mib", "128", "--output", bundle, "--json"],
            cwd=root, timeout=600,
        ))
        if pull and built.get("registry_source") != image:
            raise RuntimeError("registry digest missing from published manifest")
        offline = {**os.environ, "PATH": str(root)}
        inspected = json.loads(subprocess.check_output(
            [cli, "image", "inspect", bundle, "--json"], cwd=root, env=offline, timeout=120,
        ))
        if built != inspected or Path(built["rootfs"]) != bundle / "root.ext4":
            raise RuntimeError(f"unexpected Debian bundle: {built!r}, {inspected!r}")
        args = [binary.resolve(), "oci", "run", "data", kernel.resolve(),
                built["rootfs"], built["sha256"]]
        literal = 'a b; "$thing"'
        result = subprocess.run(
            [*args, "/bin/sh", "-ec", '. /etc/os-release; printf "%s\\n" "$ID" "$1"; uname -m',
             "test", literal],
            cwd=root, env=offline, check=True,
            stdout=subprocess.PIPE, timeout=180,
        )
        expected = {"id": 1, "exit_code": 0, "stdout": f"debian\n{literal}\naarch64\n", "stderr": ""}
        if json.loads(result.stdout) != [expected]:
            raise RuntimeError(f"unexpected OCI output: {result.stdout!r}")

        # Build a second image with numeric IDs absent from /etc/passwd.
        context = root / "worker"
        context.mkdir()
        (context / "Dockerfile").write_text(
            "FROM debian:bookworm-slim\nUSER 12345:23456\nWORKDIR /tmp\nCMD [\"id\"]\n"
        )
        worker = json.loads(subprocess.check_output(
            [cli, "image", "build", context, "--builder", builder, "--name", "worker",
             "--size-mib", "128", "--json"],
            cwd=root, timeout=600,
        ))
        script = ('id -u; id -g; id -G; pwd; test ! -w /etc/passwd; '
                  'grep -Eq "^NoNewPrivs:[[:space:]]+1$" /proc/self/status')
        result = json.loads(subprocess.check_output(
            [binary.resolve(), "oci", "run", "worker-data", kernel.resolve(),
             worker["rootfs"], worker["sha256"], "/bin/sh", "-ec", script],
            cwd=root, env=offline, timeout=180,
        ))
        expected = {"id": 1, "exit_code": 0,
                    "stdout": "12345\n23456\n23456\n/tmp\n", "stderr": ""}
        if result != [expected]:
            raise RuntimeError(f"unexpected non-root execution: {result!r}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("kernel", type=Path)
    parser.add_argument("--cli", type=Path, default=ROOT / "target/debug/cellar")
    parser.add_argument("--pull", action="store_true")
    parser.add_argument("--image", default="debian:bookworm-slim")
    parser.add_argument("--builder", default="debian:bookworm-slim")
    parser.add_argument("--scratch", type=Path)
    args = parser.parse_args()
    check(args.cli.resolve(), args.binary, args.kernel, args.image, args.builder, args.scratch, args.pull)
    print("Debian root and non-root OCI execution passed.")
