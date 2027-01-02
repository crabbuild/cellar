# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Prepare an offline ARM64 Rust dependency image and test committed crates in unkernel."""

import argparse
import io
import json
from pathlib import Path
import re
import subprocess
import tarfile
import tempfile

from . import repository as repo


PACKAGES = ("cellule-native", "cellule-egress")
REGISTRY = "registry+https://github.com/rust-lang/crates.io-index"
CONFIG = b"""[source.crates-io]
replace-with = "vendored"
[source.vendored]
directory = "/opt/registry"
"""


def snapshot():
    commit = repo.revision()
    members = [f"crates/{name}" for name in PACKAGES]
    source = repo.git("archive", "--format=tar", commit, *members)
    lock = repo.git("show", f"{commit}:Cargo.lock")
    manifest = repo.git("show", f"{commit}:Cargo.toml")
    # Keep workspace dependency declarations, features and profiles intact.
    manifest, count = re.subn(rb"(?m)^members = \[.*\]$", b"members = " + json.dumps(members).encode(), manifest)
    if count != 1:
        raise ValueError("expected one workspace members list")
    files = {"Cargo.toml": manifest, "Cargo.lock": lock}
    suites = list(PACKAGES)
    with tarfile.open(fileobj=io.BytesIO(source)) as archive:
        for item in archive:
            if not item.isfile():
                continue
            path = Path(item.name)
            if path.is_absolute() or ".." in path.parts or "target" in path.parts:
                raise ValueError(f"unexpected build input {path}")
            if path.name == "Cargo.toml" and str(path.parent) in members:
                files[item.name] = archive.extractfile(item).read()
            elif path.suffix == ".rs":
                # Cargo needs targets to resolve features and dev-dependencies.
                # No repository Rust source or build output enters the warm build.
                files[item.name] = b""
                if path.parent.name == "tests" and str(path.parent.parent) in members:
                    suites.append(f"{path.parent.parent.name}::{path.stem}")
    info = dict(commit=commit, source_sha256=repo.sha256(source), workspace_lock_sha256=repo.sha256(lock),
                manifest_sha256=repo.sha256(manifest), suites=sorted(suites), guest_arch="aarch64",
                rust=repo.RUST, image=repo.IMAGE, builder=repo.BUILDER, nextest=repo.NEXTEST,
                nextest_sha256=repo.NEXTEST_SHA256)
    return info, source, files


def locked_registry(original, projection):
    # tomllib is only needed on the image builder (Python >= 3.11).
    import tomllib

    def entries(data):
        for item in tomllib.loads(data.decode())["package"]:
            yield item["name"], item["version"], item.get("source"), item.get("checksum")

    pinned = set(entries(original))
    registry = {}
    local = set()
    for entry in entries(projection):
        name, version, source, checksum = entry
        if entry not in pinned:
            raise ValueError(f"dependency outside committed lock: {name} {version}")
        if source is None:
            local.add(name)
        elif source == REGISTRY and re.fullmatch("[0-9a-f]{64}", checksum or ""):
            registry[f"{name}-{version}"] = checksum
        else:
            raise ValueError(f"unsupported dependency source for {name}")
    if local != set(PACKAGES) or not registry:
        raise ValueError("unexpected dependency projection")
    return registry


def vendor(directory, files):
    project = directory / "workspace"
    registry = directory / "registry"
    for name, data in files.items():
        path = project / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)
    # Cargo prunes unreachable lock entries in the temporary projection only.
    # Reject any new resolution before accepting the lock for offline builds.
    subprocess.run(["cargo", "metadata", "--format-version=1", "--offline"], cwd=project,
                   check=True, stdout=subprocess.DEVNULL)
    lock = (project / "Cargo.lock").read_bytes()
    expected = locked_registry(files["Cargo.lock"], lock)
    subprocess.run(["cargo", "vendor", "--quiet", "--offline", "--locked", "--versioned-dirs", registry],
                   cwd=project, check=True, stdout=subprocess.DEVNULL)
    if {path.name for path in registry.iterdir()} != expected.keys():
        raise ValueError("vendored package set differs from lock")
    for package, checksum in expected.items():
        checks = json.loads((registry / package / ".cargo-checksum.json").read_bytes())
        if checks["package"] != checksum:
            raise ValueError(f"checksum mismatch for {package}")
    files["Cargo.lock"] = lock
    files[".cargo/config.toml"] = CONFIG
    return registry, expected


# Only third-party outputs survive. Keep the Cargo paths identical across
# the native ARM64 builder and the guest to preserve dependency fingerprints.
WARM = repo.ENVIRONMENT + """
cd /opt/src
cargo build -j2 --offline --locked --workspace --lib --tests
cargo clean --offline --locked -p cellule-native -p cellule-egress
find target -iname '*cellule*' > /tmp/leftovers
test ! -s /tmp/leftovers
"""


def prepare(output):
    info, source, files = snapshot()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    with tempfile.TemporaryDirectory() as tmp:
        registry, packages = vendor(Path(tmp).resolve(), files)
        info.update(lock_sha256=repo.sha256(files["Cargo.lock"]), packages=packages)
        print(f"Preparing {len(packages)} locked registry packages", flush=True)
        repo.pull_images()
        runner = repo.nextest()
        cid = subprocess.check_output([
            "docker", "create", "--network=none", "--platform=linux/arm64", "--pull=never",
            repo.IMAGE, "/bin/sh", "-ec", WARM, "warm", repo.RUST,
        ], text=True).strip()
        try:
            repo.inject(cid, [(f"src/{key}", data) for key, data in files.items()], output)
            subprocess.run(["docker", "cp", registry, cid + ":/opt/registry"], check=True)
            subprocess.run(["docker", "start", "-a", cid], check=True, timeout=900)
            if subprocess.check_output(["docker", "wait", cid]).strip() != b"0":
                raise RuntimeError("dependency build failed")
            repo.inject(cid, [("source.tar", source), ("cargo-nextest", runner)], output)
            info["rootfs_sha256"] = repo.pack_container(cid, output / "root.ext4", 1792)
        finally:
            subprocess.run(["docker", "rm", "-fv", cid], check=True, stdout=subprocess.DEVNULL)
    (output / "inputs.json").write_text(json.dumps(info, indent=2))


TEST = repo.ENVIRONMENT + r"""
cd /opt/src
printf '%s  /opt/source.tar\n%s  Cargo.lock\n' "$2" "$3" | sha256sum -c -
tar xf /opt/source.tar
cargo nextest --version
cargo nextest run --locked --offline --build-jobs 1 --test-threads 1 \
    --color never --status-level pass --no-tests fail --workspace --lib --tests
for file in target/debug/deps/cellule_native-* target/debug/deps/cellule_egress-*; do
    if test -x "$file"; then sha256sum "$file"; fi
done
"""


def validate(report, suites):
    elapsed, lines, stderr = repo.invocation(report, "dependencies")
    if (len(lines) < 8 or lines[0] != "Linux aarch64"
            or not lines[1].startswith(f"rustc {repo.RUST} (")
            or not lines[2].startswith(f"cargo {repo.RUST} (")
            or lines[3:5] != ["/opt/source.tar: OK", "Cargo.lock: OK"]
            or not lines[5].startswith(f"cargo-nextest {repo.NEXTEST} (")):
        raise ValueError(f"unexpected guest toolchain, source or artifacts: {lines[:8]}")
    compiled = re.findall(r"(?m)^ *Compiling (\S+) ", stderr)
    if sorted(compiled) != sorted(PACKAGES):
        raise ValueError(f"expected only guest workspace builds, got {compiled}")
    artifacts = {}
    # nextest --version can include release, commit and host metadata.
    # The two executable digests must terminate the guest transcript.
    for name, line in zip(PACKAGES, lines[-2:]):
        target = name.replace("-", "_")
        match = re.fullmatch(r"([0-9a-f]{64})  target/debug/deps/(" + target + "-[0-9a-f]+)", line)
        if not match:
            raise ValueError(f"missing guest executable for {name}")
        artifacts[match[2]] = match[1]
    passed = repo.passed_tests(stderr, set(suites), {
        "cellule-egress control::tests::cancelled_waiter_does_not_cancel_entered_installation",
        "cellule-native clone::bytes_envelope::tests::malformed_envelopes_cannot_allocate_or_hide_unbounded_metadata",
    })
    return dict(invocation_us=elapsed, artifacts=artifacts, compiled=compiled, passed=passed)


def run(binary, kernel, output, bundle):
    info = json.loads((bundle / "inputs.json").read_bytes())
    expected, _, _ = snapshot()
    if any(info[key] != value for key, value in expected.items()):
        raise ValueError("dependency image does not match the checkout")
    (output / "inputs.json").write_text(json.dumps(info, indent=2))
    with tempfile.TemporaryDirectory() as tmp:
        root = Path(tmp).resolve()
        (root / "cache").mkdir(mode=0o700)
        report, elapsed = repo.launch(binary, kernel, (bundle / "root.ext4").resolve(), info,
                                      output, root, "dependencies", TEST)
        result = validate(report, info["suites"])
        result["process_us"] = elapsed
    (output / "summary.json").write_text(json.dumps(dict(**info, results=[result]), indent=2))
    print(f"Passed {len(result['passed'])} tests in {elapsed} us", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory for the guest image and manifest")
    prepare(parser.parse_args().output.resolve())
