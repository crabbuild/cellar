# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Compile committed Cellule source and run Rust integration tests in disposable Linux guests."""

import hashlib
import io
import json
import os
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile
import time
from urllib.request import urlopen

from .applications import BUILDER
from .pack_oci import pack


ROOT = Path(__file__).resolve().parents[3]
CRATE = "crates/cellule-logic"
RUST = "1.98.1"
IMAGE = "rust@sha256:ff521445a372125ed4f76e1453a1f8098f2d05332d1601d30db1c1f62757e730"
NEXTEST = "0.9.155"
NEXTEST_SHA256 = "5465383920850ab756b0f60e7fabac597413be404d0dc06eb1019553d8f579e5"
TARGET = "startup_confirmation"
REQUIRED = {
    "preserve_retires_inflight_and_queued_confirmation_without_claiming_completion",
    "cancelled_caller_does_not_cancel_queued_startup_confirmation",
    "fence_retires_confirmation_and_ignores_late_owner_read",
    "late_inventory_cannot_restart_confirmation_after_teardown",
}


def sha256(data):
    return hashlib.sha256(data).hexdigest()


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT)


def package_lock(lock):
    # The standalone package has no dependencies. Cargo --locked rejects
    # unrelated workspace entries or a missing dependency in this projection.
    header, *packages = lock.split(b"[[package]]")
    matches = [p for p in packages if p.startswith(b'\nname = "cellule-logic"\n')]
    if len(matches) != 1 or not re.fullmatch(
            rb'\nname = "cellule-logic"\nversion = "[^"\n]+"\s*', matches[0]):
        raise ValueError("expected a single dependency-free cellule-logic lock entry")
    return header + b"[[package]]" + matches[0].rstrip() + b"\n"


def revision():
    # Never export the working directory, Git credentials, ignored files or
    # host build products. Resolve HEAD once so every input has one revision.
    commit = git("rev-parse", "HEAD").decode().strip()
    pin = git("show", f"{commit}:rust-toolchain.toml").decode()
    if f'channel = "{RUST}"' not in pin.splitlines():
        raise ValueError("update the pinned guest Rust image with the repository toolchain")
    return commit


def snapshot():
    commit = revision()
    tree = git("rev-parse", f"{commit}:{CRATE}").decode().strip()
    source = git("archive", "--format=tar", commit, CRATE)
    lock = package_lock(git("show", f"{commit}:Cargo.lock"))
    # This crate uses Cargo's automatic discovery of tests/*.rs. Require
    # each suite as well as the opt-in library tests to execute in Linux.
    with tarfile.open(fileobj=io.BytesIO(source)) as archive:
        suites = sorted(Path(item.name).stem for item in archive if item.isfile()
                        and Path(item.name).parent == Path(CRATE, "tests") and item.name.endswith(".rs"))
    if TARGET not in suites:
        raise ValueError("missing startup confirmation integration target")
    info = dict(commit=commit, crate=CRATE, tree=tree, source_sha256=sha256(source), suites=suites,
                lock_sha256=sha256(lock), rust=RUST, nextest=NEXTEST,
                nextest_sha256=NEXTEST_SHA256, image=IMAGE, builder=BUILDER,
                guest_arch="aarch64")
    return info, source, lock


def nextest():
    name = f"cargo-nextest-{NEXTEST}"
    url = f"https://github.com/nextest-rs/nextest/releases/download/{name}/{name}-aarch64-unknown-linux-gnu.tar.gz"
    with urlopen(url, timeout=120) as response:
        data = response.read(32 << 20)
    if sha256(data) != NEXTEST_SHA256:
        raise ValueError("unexpected nextest archive digest")
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        return archive.extractfile("cargo-nextest").read()


def pull_images():
    subprocess.run(["docker", "pull", BUILDER], check=True, timeout=300)
    subprocess.run(["docker", "pull", "--platform=linux/arm64", IMAGE], check=True, timeout=300)


def inject(container, inputs, directory):
    with tempfile.TemporaryFile(dir=directory) as bundle:
        with tarfile.open(fileobj=bundle, mode="w") as tar:
            for name, data in inputs:
                item = tarfile.TarInfo(name)
                item.mode = 0o755 if name == "cargo-nextest" else 0o644
                item.size = len(data)
                tar.addfile(item, io.BytesIO(data))
        bundle.seek(0)
        subprocess.run(["docker", "cp", "-", container + ":/opt/"], stdin=bundle, check=True)


def pack_container(container, disk, size):
    image = subprocess.check_output(["docker", "commit", container], text=True).strip()
    try:
        return pack(image, BUILDER, disk, size)
    finally:
        subprocess.run(["docker", "image", "rm", image], check=True, stdout=subprocess.DEVNULL)


def prepare(disk, source, lock):
    """Add the source archive and test runner to a stopped ARM64 image."""
    inputs = [("source.tar", source), ("Cargo.lock", lock), ("cargo-nextest", nextest())]
    pull_images()
    # No RUN instruction, emulation on the Docker host or host mount.
    container = subprocess.check_output([
        "docker", "create", "--network=none", "--platform=linux/arm64", "--pull=never", IMAGE,
    ], text=True).strip()
    try:
        inject(container, inputs, disk.parent)
        return pack_container(container, disk, 1024)
    finally:
        subprocess.run(["docker", "rm", "-v", container], check=True, stdout=subprocess.DEVNULL)


# These profile settings match the SDK workflow. Use the installed toolchain
# directly so neither Cargo nor rustup attempts to update the guest.
ENVIRONMENT = r"""
set -eu
export HOME=/tmp CARGO_HOME=/tmp/.cargo CARGO_NET_OFFLINE=true
export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export PATH=/opt:/usr/local/rustup/toolchains/$1-aarch64-unknown-linux-gnu/bin:$PATH
uname -sm
rustc -V
cargo -V
"""
SETUP = ENVIRONMENT + r"""
printf '%s  /opt/source.tar\n%s  /opt/Cargo.lock\n' "$2" "$3" | sha256sum -c -
mkdir /tmp/repository
cd /tmp/repository
tar xf /opt/source.tar
cd crates/cellule-logic
test ! -e target
cp /opt/Cargo.lock .
"""
CHECK = """
cargo check --locked --offline -j1 --lib
set -- target/debug/deps/libcellule_logic-*.rmeta
"""
TEST = """
cargo nextest --version
cargo nextest run --locked --offline --build-jobs 1 --test-threads 1 \\
    --color never --status-level pass --no-tests fail --lib --tests
set -- target/debug/deps/startup_confirmation-*
"""
# Do not report success on an empty build, a dep-info file, or stale output.
PROOF = """
for file do
    case "$file" in *.d) continue ;; esac
    test -s "$file"
    sha256sum "$file"
done
"""


def invocation(report, case):
    elapsed = report["invocation_us"]
    if type(elapsed) is not int or elapsed <= 0 or len(report["records"]) != 1:
        raise ValueError("expected one timed invocation")
    record, = report["records"]
    if type(record["id"]) is not int or record["id"] != 1:
        raise ValueError("expected a fresh cell")
    if type(record["exit_code"]) is not int or record["exit_code"] != 0:
        raise ValueError(f"{case} exited {record['exit_code']}: {record['stderr'][-2000:]}")
    return elapsed, record["stdout"].splitlines(), record["stderr"]


def passed_tests(stderr, expected, required):
    tests = re.findall(r"(?m)^ *PASS .* ([\w-]+(?:::\w+)? [\w:]+)$", stderr)
    binaries = {test.split()[0] for test in tests}
    summary = re.search(r"(?m)^ *Summary .* (\d+) tests run: (\d+) passed(?: \(\d+ slow\))?, 0 skipped$", stderr)
    if (binaries != expected or not required.issubset(tests)
            or len(set(tests)) != len(tests) or not summary
            or [int(x) for x in summary.groups()] != [len(tests)] * 2):
        raise ValueError(f"incomplete nextest execution: {stderr[-1500:]}")
    return tests


def validate(report, case, suites):
    elapsed, lines, stderr = invocation(report, case)
    if (len(lines) < 6 or lines[0] != "Linux aarch64"
            or not lines[1].startswith(f"rustc {RUST} (")
            or not lines[2].startswith(f"cargo {RUST} (")
            or lines[3:5] != ["/opt/source.tar: OK", "/opt/Cargo.lock: OK"]):
        raise ValueError(f"unexpected guest, toolchain or source: {lines[:5]}")
    if case == "check":
        filename = r"libcellule_logic-[0-9a-f]+\.rmeta"
        tests = []
    elif case == "test":
        filename = TARGET + "-[0-9a-f]+"
        expected = {"cellule-logic"} | {f"cellule-logic::{suite}" for suite in suites}
        required = {f"cellule-logic::{TARGET} {name}" for name in REQUIRED}
        if not lines[5].startswith(f"cargo-nextest {NEXTEST} ("):
            raise ValueError("unexpected nextest version")
        tests = passed_tests(stderr, expected, required)
    else:
        raise ValueError("unknown Rust CI case")
    proof = re.fullmatch(r"([0-9a-f]{64})  target/debug/deps/(" + filename + ")", lines[-1])
    if not proof:
        raise ValueError("missing compiled artifact digest")
    return dict(case=case, invocation_us=elapsed, artifact=proof[2],
                artifact_sha256=proof[1], passed=tests)


def launch(binary, kernel, disk, info, output, root, case, script, *, workspace=False):
    profile = "workspace-build" if workspace else "build"
    command = [binary, "oci", profile, root / case, kernel, disk, info["rootfs_sha256"],
               "/bin/sh", "-ec", script, "ci",
               RUST, info["source_sha256"], info["lock_sha256"]]
    print(f"Starting {case} in a fresh Linux guest", flush=True)
    started = time.monotonic_ns()
    raw = subprocess.check_output(command, cwd=root, timeout=3650 if workspace else 1950,
                                  env=dict(PATH=str(root), CELLULE_UNKERNEL_CACHE=str(root / "cache")))
    elapsed = (time.monotonic_ns() - started) // 1000
    report = json.loads(raw)
    (output / f"{case}.json").write_text(json.dumps(report, indent=2))
    return report, elapsed


def exercise(binary, kernel, disk, info, output):
    results = []
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        cache = root / "cache"
        cache.mkdir(mode=0o700)
        for case, script in (("check", CHECK), ("test", TEST)):
            report, elapsed = launch(binary, kernel, disk, info, output, root, case, SETUP + script + PROOF)
            result = validate(report, case, info["suites"])
            result["process_us"] = elapsed
            results.append(result)
            print(f"{case} passed in {elapsed} us", flush=True)
    (output / "summary.json").write_text(json.dumps(dict(**info, results=results), indent=2))


def run(binary, kernel, output):
    info, source, lock = snapshot()
    with tempfile.TemporaryDirectory() as tmp:
        disk = Path(tmp).resolve() / "root.ext4"
        info["rootfs_sha256"] = prepare(disk, source, lock)
        (output / "inputs.json").write_text(json.dumps(info, indent=2))
        exercise(binary, kernel, disk, info, output)
