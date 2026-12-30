# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Package ARM64 images and run their launchers with an empty host PATH."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[3]


# Exercise a dynamic interpreter, its native SQLite extension and a real
# file-backed transaction. Run twice to check that the overlay is disposable.
ORDERS = """
import csv, io, os, sqlite3, sys
path = '/tmp/orders.sqlite'
if os.path.exists(path):
    raise RuntimeError('unexpected state from a previous guest')
db = sqlite3.connect(path)
db.execute('create table orders (sku text, quantity integer)')
db.executemany('insert into orders values (?,?)', csv.reader(io.StringIO(sys.argv[1])))
db.commit()
db.close()
db = sqlite3.connect(path)
for sku, count in db.execute('select sku, sum(quantity) from orders group by sku order by sku'):
    print(sku, count)
db.close()
"""


def check(cli, binary, kernel, image, builder, parent, pull=False, alpine=None,
          ubuntu=None, python_image=None):
    with tempfile.TemporaryDirectory(dir=parent) as directory:
        root = Path(directory).resolve()
        rejected = root / "unpinned"
        refused = subprocess.run(
            [cli, "image", "build", "--pull", "--from", "docker.io/library/debian:bookworm-slim",
             "--name", "unpinned", "--output", rejected, "--json"],
            cwd=root, capture_output=True, timeout=30,
        )
        if not refused.returncode or b"pinned registry digest" not in refused.stderr or rejected.exists():
            raise RuntimeError("mutable registry reference was not rejected before publication")
        offline = {**os.environ, "PATH": str(root)}

        def package(name, reference, mib):
            bundle = root / name
            built = json.loads(subprocess.check_output(
                [cli, "image", "build", *(["--pull"] if pull else []), "--from", reference,
                 "--builder", builder, "--name", name, "--size-mib", str(mib),
                 "--output", bundle, "--json"], cwd=root, timeout=600,
            ))
            inspected = json.loads(subprocess.check_output(
                [cli, "image", "inspect", bundle, "--json"], cwd=root, env=offline, timeout=120,
            ))
            if (built != inspected or Path(built["rootfs"]) != bundle / "root.ext4"
                    or built["platform"] != "linux/arm64" or built["bytes"] != mib << 20
                    or (pull and built.get("registry_source") != reference)):
                raise RuntimeError(f"unexpected {name} image manifest")
            print("oci_image", json.dumps({k: built.get(k) for k in
                                          ("name", "platform", "registry_source", "sha256")}))
            return built

        built = package("debian", image, 128)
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

        # The bootstrap must never replace a distribution's own shell.
        refused = subprocess.run(
            [cli, "image", "build", "--from", image, "--builder", builder, "--name", "replace",
             "--bootstrap-kernel", kernel.resolve(), "--output", root / "replace", "--json"],
            cwd=root, capture_output=True, timeout=600,
        )
        if not refused.returncode or (root / "replace").exists():
            raise RuntimeError("bootstrap overwrote the base shell")

        # A scratch root has no shell for the kernel boot check. Install
        # only the verified bootstrap binary and preserve the original CMD.
        (context / "message").write_text("from scratch\n")
        (context / "Dockerfile").write_text(
            'FROM scratch\nCOPY message /message\n'
            'CMD ["/bin/sh", "-ec", "read value </message; echo $value"]\n'
        )
        scratch = json.loads(subprocess.check_output(
            [cli, "image", "build", context, "--builder", builder, "--name", "scratch",
             "--bootstrap-kernel", kernel.resolve(), "--size-mib", "32", "--json"],
            cwd=root, timeout=600,
        ))
        result = json.loads(subprocess.check_output(
            [binary.resolve(), "oci", "run", "scratch-data", kernel.resolve(),
             scratch["rootfs"], scratch["sha256"]], cwd=root, env=offline, timeout=180,
        ))
        expected["stdout"] = "from scratch\n"
        if result != [expected]:
            raise RuntimeError(f"unexpected scratch output: {result!r}")

        # Image defaults and explicit argv must both preserve the user, image
        # environment, entrypoint and working directory without shell expansion.
        cmd = ['id -u', 'id -g', 'id -G', 'pwd', 'echo "$CHECK"', 'echo "$1"']
        entry = ["/bin/sh", "-ec", "; ".join(cmd), "worker"]
        (context / "Dockerfile").write_text(
            "FROM debian:bookworm-slim\nWORKDIR /tmp\nUSER nobody\nENV CHECK=cellule\n"
            f"ENTRYPOINT {json.dumps(entry)}\n" + 'CMD ["image default"]\n'
        )
        named = json.loads(subprocess.check_output(
            [cli, "image", "build", context, "--builder", builder, "--name", "named",
             "--size-mib", "128", "--json"], cwd=root, timeout=600,
        ))
        for key, command, text in [("default", [], "image default"), ("override", [literal], literal)]:
            result = json.loads(subprocess.check_output(
                [binary.resolve(), "oci", "run", key, kernel.resolve(), named["rootfs"],
                 named["sha256"], *command], cwd=root, env=offline, timeout=180,
            ))
            expected["stdout"] = f"65534\n65534\n65534\n/tmp\ncellule\n{text}\n"
            if result != [expected]:
                raise RuntimeError(f"unexpected named user or entrypoint output: {result!r}")

        for distro, reference, mib in [("alpine", alpine, 64), ("ubuntu", ubuntu, 192)]:
            if not reference:
                continue
            built = package(distro, reference, mib)
            result = json.loads(subprocess.check_output(
                [binary.resolve(), "oci", "run", distro + "-data", kernel.resolve(),
                 built["rootfs"], built["sha256"], "/bin/sh", "-ec",
                 '. /etc/os-release; echo "$ID"; uname -m; printf abc | sha256sum'],
                cwd=root, env=offline, timeout=180,
            ))
            expected["stdout"] = (f"{distro}\naarch64\n"
                                  "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad  -\n")
            if result != [expected]:
                raise RuntimeError(f"unexpected {distro} output: {result!r}")

        if python_image:
            built = package("orders", python_image, 256)
            for run in ("initial", "clean"):
                result = json.loads(subprocess.check_output(
                    [binary.resolve(), "oci", "run", "orders-" + run, kernel.resolve(),
                     built["rootfs"], built["sha256"], "/usr/local/bin/python3", "-I",
                     "-c", ORDERS, 'coffee,3\n"tea, green",4\ncoffee,2\n'],
                    cwd=root, env=offline, timeout=240,
                ))
                expected["stdout"] = "coffee 5\ntea, green 4\n"
                if result != [expected]:
                    raise RuntimeError(f"unexpected Python SQLite output: {result!r}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", type=Path)
    parser.add_argument("kernel", type=Path)
    parser.add_argument("--cli", type=Path, default=ROOT / "target/debug/cellule")
    parser.add_argument("--pull", action="store_true")
    parser.add_argument("--image", default="debian:bookworm-slim")
    parser.add_argument("--alpine", help="also run this Alpine reference")
    parser.add_argument("--ubuntu", help="also run this Ubuntu reference")
    parser.add_argument("--python-image", help="run a Python and SQLite workload twice")
    parser.add_argument("--builder", default="debian:bookworm-slim")
    parser.add_argument("--scratch", type=Path)
    args = parser.parse_args()
    check(args.cli.resolve(), args.binary, args.kernel, args.image, args.builder, args.scratch,
          args.pull, args.alpine, args.ubuntu, args.python_image)
    print("OCI image identity, user and launcher checks passed.")
