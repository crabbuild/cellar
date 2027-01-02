# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Build a pinned read-only workspace image for trusted, offline Rust CI."""

import argparse
import base64
from contextlib import contextmanager
import hashlib
import json
from pathlib import Path
import subprocess
import tempfile
from urllib.request import urlopen

from tools.native_test_shards import EXCLUDED
from . import dependencies, pack_oci, repository as repo


# The full Bookworm image includes Git, make and the native toolchain for jemalloc.
RUST_IMAGE = "rust@sha256:93ce27a88655056a51dbdd8f5f2d7ddc071c7b0070fb288a37b5a285fc83971e"
BUILDER = "debian@sha256:faa19aad47c2bab02ff384beff2e98af8a452d6a089015a639b502e123d48979"
TOOLS = {
    "libd/libdeflate/libdeflate0_1.23-2_arm64.deb": "ddd23094f9608f2ff9ea2256df2e917e315524371a6a82cb9daa921557c5a595",
    "e/erofs-utils/erofs-utils_1.8.6-1_arm64.deb": "dee4655b1f46d6bda9bbc82e52e6dc60bcb98c3801ead160e32cb9f697030af9",
}
CHECK = ("cargo check --locked --offline --workspace --all-targets --all-features"
         + "".join(f" --exclude {name}" for name in EXCLUDED))
LTX = "--test extent_tree --test committed_image --test file_lock"
ENVIRONMENT = repo.ENVIRONMENT + """
export CARGO_INCREMENTAL=0
cd /opt/src
"""
WARM = "mkdir /opt/src\n" + ENVIRONMENT + f"""
tar xf /opt/source.tar
cargo build --locked --offline -j2 -p cellule-ltx {LTX}
cargo test --locked --offline -j2 -p cellule-container --lib --no-run
{CHECK} -j2
cargo clean --locked --offline -p cellule-xtask
"""
# Reuse the production launcher and staging checks. Only the filesystem
# encoder differs. The larger workspace does not fit the ordinary ext4 profile.
BUILD = """
set -eu
mkdir /work
for tool in /opt/*.deb; do dpkg-deb -x "$tool" /; done
""" + pack_oci.STAGE + """
mkfs.erofs --quiet -L kwroot -zlz4 disk root
"""


def snapshot():
    commit = repo.revision()
    source = repo.git("archive", "--format=tar", commit)
    lock = repo.git("show", f"{commit}:Cargo.lock")
    paths = repo.git("ls-tree", "-r", "-z", "--name-only", commit).split(b"\0")
    count = sum(p.endswith(b".rs") and not p.startswith(b"vendor/") for p in paths)
    metadata = json.loads(subprocess.check_output([
        "cargo", "metadata", "--offline", "--locked", "--no-deps", "--format-version=1",
    ], cwd=repo.ROOT))
    members = sorted(str(Path(p["manifest_path"]).parent.relative_to(repo.ROOT))
                     for p in metadata["packages"] if p["name"] not in EXCLUDED)
    if not members:
        raise ValueError("empty native workspace")
    return dict(commit=commit, members=members, source_sha256=repo.sha256(source), lock_sha256=repo.sha256(lock),
                rust=repo.RUST, image=RUST_IMAGE, builder=BUILDER, tools=TOOLS, rust_files=count,
                guest_arch="aarch64", nextest=repo.NEXTEST, nextest_sha256=repo.NEXTEST_SHA256), source


def tools():
    for path, digest in TOOLS.items():
        with urlopen("https://deb.debian.org/debian/pool/main/" + path, timeout=120) as response:
            data = response.read(1 << 20)
        if repo.sha256(data) != digest:
            raise ValueError(f"unexpected packaging tool digest for {path}")
        yield Path(path).name, data


@contextmanager
def container(image, *args):
    cid = subprocess.check_output([
        "docker", "create", "--network=none", "--platform=linux/arm64", "--pull=never", "-i",
        image, "/bin/sh", "-ec", *args,
    ], text=True).strip()
    try:
        yield cid
    finally:
        subprocess.run(["docker", "rm", "-fv", cid], check=True, stdout=subprocess.DEVNULL)


def pack(cid, disk):
    cfg, = json.loads(subprocess.check_output(["docker", "inspect", cid]))
    if cfg["State"]["Running"] or cfg["State"]["ExitCode"] != 0:
        raise ValueError("expected a successful stopped workspace builder")
    launcher = base64.b64encode(pack_oci.launcher(cfg["Config"]).encode()).decode()
    with container(BUILDER, BUILD, "pack", launcher, "0", "root", "0", "") as builder:
        repo.inject(builder, tools(), disk.parent)
        with subprocess.Popen(["docker", "export", cid], stdout=subprocess.PIPE) as source:
            with source.stdout:
                subprocess.run(["docker", "start", "-ai", builder], stdin=source.stdout,
                               check=True, timeout=1800)
            if source.wait() or subprocess.check_output(["docker", "wait", builder]).strip() != b"0":
                raise RuntimeError("workspace image packaging failed")
        subprocess.run(["docker", "cp", builder + ":/work/disk", disk], check=True)
    with disk.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def prepare(output):
    info, source = snapshot()
    for image in (RUST_IMAGE, BUILDER):
        subprocess.run(["docker", "pull", "--platform=linux/arm64", image], check=True, timeout=600)
    runner = repo.nextest()
    output.mkdir(mode=0o700, parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=output.parent) as tmp:
        registry = Path(tmp) / "registry"
        subprocess.run(["cargo", "vendor", "--quiet", "--locked", "--offline", "--versioned-dirs",
                        registry], cwd=repo.ROOT, stdout=subprocess.DEVNULL, check=True)
        with container(RUST_IMAGE, WARM, "warm", repo.RUST) as cid:
            repo.inject(cid, [("source.tar", source), ("cargo-nextest", runner),
                              (".cargo/config.toml", dependencies.CONFIG)], output)
            subprocess.run(["docker", "cp", registry, cid + ":/opt/registry"], check=True)
            subprocess.run(["docker", "start", "-a", cid], check=True, timeout=3600)
            info["rootfs_sha256"] = pack(cid, output / "root.erofs")
    (output / "inputs.json").write_text(json.dumps(info, indent=2))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    prepare(parser.parse_args().output.resolve())
