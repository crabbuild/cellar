# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Disposable Apple Silicon lab. No shared guests, credentials or buckets."""

import base64
import ipaddress
import json
import os
import plistlib
import secrets
import shutil
import socket
import subprocess as sp
import tarfile
import tempfile
from contextlib import contextmanager
from pathlib import Path

from analyze import SERVERS, checksum

ROOT = Path(__file__).resolve().parent
GUESTS = (*SERVERS, "n4")
ARCHIVES = {
    "cello": (
        "https://github.com/ryuzcorp/cello/releases/download/v0.8.0/cello-0.8.0-linux-arm64.tar.gz",
        "5bea6ea233c6d24bce1b486ad065fe72f53c94cd99319930bcb15301b32e0310",
        "cello",
    ),
    "esbuild": (
        "https://registry.npmjs.org/@esbuild/linux-arm64/-/linux-arm64-0.28.2.tgz",
        "a96dbfa41d3ef5dbd1ef22b1c10d5187be9267e86093a870f06402a7ec931596",
        "package/bin/esbuild",
    ),
}


def command(*args, **kwargs):
    return sp.check_output(args, text=True, **kwargs).strip()


def prepare(home, args, workload=ROOT):
    builds = ["candidate"] if args.baseline is None else ["baseline", "candidate"]
    for name in builds:
        shutil.copyfile(getattr(args, name), home / name)
    for name, (url, sha, member) in ARCHIVES.items():
        path = (args.archives or home) / (
            "esbuild.tgz" if name == "esbuild" else Path(url).name
        )
        if not args.archives:
            command("curl", "-qfsSL", "--retry", "3", "-o", path, url)
        if checksum(path) != sha:
            raise ValueError(f"Bad checksum for {path}")
        with tarfile.open(path) as tar:
            (home / name).write_bytes(tar.extractfile(member).read())
    command(
        "go",
        "build",
        "-trimpath",
        "-o",
        home / "load",
        workload / "load.go",
        env=dict(os.environ, GOOS="linux", GOARCH="arm64", CGO_ENABLED="0"),
    )
    binaries = [*builds, "load", *ARCHIVES]
    for name in binaries:
        (home / name).chmod(0o700)
    return {name: checksum(home / name) for name in binaries}


def machines():
    return {
        int(row.split()[0])
        for row in command("ps", "-Axo", "pid=,comm=").splitlines()
        if row.endswith(
            "VirtualMachine.xpc/Contents/MacOS/com.apple.Virtualization.VirtualMachine"
        )
    }


class Lab:
    def __init__(self, home):
        self.home = home
        self.ips = {}
        self.access = secrets.token_hex(8)
        self.secret = secrets.token_hex(20)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            self.port = sock.getsockname()[1]

    def guest(self, node, script, **kwargs):
        return command(
            "ssh",
            "-F",
            self.home / node / "ssh.config",
            "lima-" + node,
            script,
            **kwargs,
        )

    def provision(self, hashes, workload=ROOT):
        specs = {}
        for node in GUESTS:
            ip, gateway, cpu, mem, disk, kernel = self.guest(
                node,
                """
                hostname -I | awk '{print $1}'
                getent ahostsv4 host.lima.internal | head -1 | awk '{print $1}'
                nproc
                awk '/MemTotal/{print $2}' /proc/meminfo
                lsblk -bndro SIZE /dev/vda
                uname -r
            """,
            ).split()
            self.ips[node] = str(ipaddress.IPv4Address(ip))
            gateway = ipaddress.IPv4Address(gateway)
            if (
                cpu != "2"
                or not 3_600_000 <= int(mem) <= 4194304
                or int(disk) != 20 * 2**30
            ):
                raise ValueError(
                    f"Unexpected guest resources on {node}: {cpu} {mem} {disk}"
                )
            specs[node] = {
                "vcpus": int(cpu),
                "memory_kib": int(mem),
                "disk_bytes": int(disk),
                "kernel": kernel,
            }
            if node == "n4":
                files = [self.home / "load"]
            else:
                keys = self.home / "keys"
                keys.write_text(self.keys + f"endpoint=http://{gateway}:{self.port}\n")
                keys.chmod(0o600)
                files = [
                    keys,
                    workload / "app",
                    ROOT / "node.sh",
                    *(self.home / b for b in hashes if b != "load"),
                ]
            command(
                "scp",
                "-q",
                "-F",
                self.home / node / "ssh.config",
                "-r",
                *files,
                "lima-" + node + ":",
            )
            for path in files:
                if (
                    path.name in hashes
                    and self.guest(node, "sha256sum " + path.name).split()[0]
                    != hashes[path.name]
                ):
                    raise ValueError(f"Transfer failed for {path.name}")
        if len(set(self.ips.values())) != len(GUESTS):
            raise ValueError("Expected four distinct guest addresses")
        return specs

    def s3(self, path, method="GET"):
        return command(
            "curl",
            "-qfs",
            "-m",
            "4",
            "-K",
            "-",
            "--aws-sigv4",
            "aws:amz:us-east-1:s3",
            "-X",
            method,
            f"http://127.0.0.1:{self.port}/{path}",
            input=f'user = "{self.access}:{self.secret}"\n',
        )

    def members(self, bucket):
        result = {}
        for node in SERVERS:
            data = json.loads(self.s3(f"{bucket}/nodes/{node}.json"))["log"]
            result[node] = {
                k: data.get(k)
                for k in ("state", "epoch", "ensemble", "active", "may_have_fleet_acks")
            }
        return result


@contextmanager
def laboratory(args, meta, workload=ROOT):
    with tempfile.TemporaryDirectory(prefix=".cf-", dir=Path.home()) as path:
        home = Path(path)
        device = command("df", "-P", home).splitlines()[-1].split()[0]
        disk = plistlib.loads(sp.check_output(["diskutil", "info", "-plist", device]))
        if not disk["Internal"] or not disk["SolidState"]:
            raise ValueError("Lima home must be on an internal SSD")
        meta["binaries"] = prepare(home, args, workload)
        meta["builds"] = {}
        for name in ("baseline", "candidate"):
            if name not in meta["binaries"]:
                continue
            info = Path(str(getattr(args, name)) + ".build")
            if info.exists():
                revision, binary_sha, cargo, rustc, linker = (
                    info.read_text().splitlines()
                )
                if binary_sha != meta["binaries"][name]:
                    raise ValueError(f"Build metadata mismatch for {name}")
                meta["builds"][name] = {
                    "revision": revision,
                    "cargo": cargo,
                    "rustc": rustc,
                    "linker": linker,
                }
        lab = Lab(home)
        lab.keys = f"""export AWS_ACCESS_KEY_ID={lab.access}
export AWS_SECRET_ACCESS_KEY={lab.secret}
export AWS_REGION=us-east-1
export CELLULE_PERF_PEER_KEY={base64.b64encode(secrets.token_bytes(32)).decode()}
export CELLO_OPERATOR_TOKEN={secrets.token_hex(32)}
"""
        env = dict(os.environ, LIMA_HOME=path)
        store = home / "_store"
        store.mkdir()
        before = machines()
        started = []
        with (
            (home / "store.log").open("w") as log,
            sp.Popen(
                ["rustfs", "server", store],
                stdout=log,
                stderr=sp.STDOUT,
                env=dict(
                    os.environ,
                    RUSTFS_ACCESS_KEY=lab.access,
                    RUSTFS_SECRET_KEY=lab.secret,
                    RUSTFS_ADDRESS=f"127.0.0.1:{lab.port}",
                    RUSTFS_CONSOLE_ENABLE="false",
                ),
            ) as server,
        ):
            try:
                for node in GUESTS:
                    print("Starting", node, flush=True)
                    started.append(node)
                    command(
                        "limactl",
                        "start",
                        "--tty=false",
                        "--name=" + node,
                        ROOT / "fleet.yaml",
                        env=env,
                    )
                guests = machines() - before
                if len(guests) != 4 or server.poll() is not None:
                    raise RuntimeError("Cannot identify benchmark VMs and store")
                lab.pids = guests | {server.pid}
                meta["guests"] = lab.provision(meta["binaries"], workload)
                yield lab
            finally:
                server.terminate()
                for node in reversed(started):
                    sp.run(["limactl", "delete", "--force", node], env=env, check=False)
                try:
                    server.wait(timeout=10)
                except sp.TimeoutExpired:
                    server.kill()
