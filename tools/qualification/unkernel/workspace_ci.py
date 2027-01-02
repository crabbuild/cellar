# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Run a cold tool build, native workspace check and concurrent guest tests."""

from concurrent.futures import ThreadPoolExecutor
import json
from pathlib import Path
import re
import tempfile
import time

from . import repository as repo, workspace_image as image


# Every process gets the same read-only disk. The owner file must be absent
# even on a replay and must retain its private value throughout the build.
START = image.ENVIRONMENT + r"""
printf '%s  /opt/source.tar\n%s  Cargo.lock\n' "$2" "$3" | sha256sum -c -
owner=/opt/src/.ci-owner
test ! -e "$owner"
"""
END = """
test "$(cat "$owner")" = "$job"
echo "retired $job"
"""
COLD = r"""
mkdir /opt/cold
cd /opt/cold
tar xf /opt/source.tar
test ! -e target
git init -q
git add -f -- '*.rs'
cargo build -j1 --offline --locked -p cellule-xtask
./target/debug/cellule-xtask layout
sha256sum target/debug/cellule-xtask
"""
# Keep verbose Cargo JSON inside the guest. Require a real artifact for
# every native workspace member, including test and example-only packages.
CHECK = image.CHECK + r""" -j1 --message-format=json-render-diagnostics > /tmp/check.json
grep -c '"reason":"compiler-artifact".*"fresh":true' /tmp/check.json
sed -n 's|^{"reason":"compiler-artifact".*"manifest_path":"/opt/src/\([^"]*\)/Cargo.toml".*|\1|p' /tmp/check.json > /tmp/paths
sort -u /tmp/paths
"""
# GNU ld can exceed 2 GiB just linking the default container tests.
# LLD's merge-section pass can also fault in this guest. Use single-threaded
# LLD at -O0 only for this link, leaving rustc and cached artifacts unchanged.
CONTAINER = r"""
# Remote-controller TLS tests bind 127.0.0.1. Do not attach a network device.
/run/kw-lower/bin/busybox ip link set lo up
export GCC_LD="$(rustc --print sysroot)/lib/rustlib/aarch64-unknown-linux-gnu/bin/gcc-ld"
test -x "$GCC_LD/ld.lld"
mkdir /tmp/toolchain
cat > /tmp/toolchain/cc <<'CC'
#!/bin/sh
exec /usr/bin/cc -B"$GCC_LD/" -fuse-ld=lld -Wl,--threads=1,-O0 "$@"
CC
chmod 755 /tmp/toolchain/cc
export PATH=/tmp/toolchain:$PATH
"""
TEST = r"""
cargo nextest --version
# Inventory the native builder's tests before removing its binaries. A
# partial in-guest build must not silently shrink the passing test set.
for name in $binaries; do
    suite=$package
    if test "$job" = ltx; then suite="$package::$name"; fi
    for file in target/debug/deps/"$name"-*; do
        if test -x "$file"; then
            "$file" --list --format terse > /tmp/inventory
            sed -n "s/^\(.*\): test\$/expected $suite \1/p" /tmp/inventory
        fi
    done
done
cargo clean --locked --offline -p "$package"
for name in $binaries; do
    for file in target/debug/deps/"$name"-*; do test ! -x "$file"; done
done
cargo nextest run --locked --offline --build-jobs 1 --test-threads 1 \
    --color never --status-level pass --no-tests fail -p "$package" $targets
for name in $binaries; do
    for file in target/debug/deps/"$name"-*; do
        if test -x "$file"; then sha256sum "$file"; fi
    done
done
"""
SUITES = {
    "ltx": ("cellule-ltx", image.LTX, ("extent_tree", "committed_image", "file_lock")),
    "container": ("cellule-container", "--lib", ("cellule_container",)),
}


def script(case):
    if case in SUITES:
        package, flags, binaries = SUITES[case]
        body = f"package={package}\ntargets='{flags}'\nbinaries='{' '.join(binaries)}'\n" + TEST
    else:
        body = {"cold": COLD, "check": CHECK}[case]
    if case == "container":
        body = CONTAINER + body
    return START + f"job={case}\necho $job > \"$owner\"\n" + body + END


def validate(report, case, info):
    elapsed, lines, stderr = repo.invocation(report, case)
    if (len(lines) < 7 or lines[0] != "Linux aarch64"
            or not lines[1].startswith(f"rustc {repo.RUST} (")
            or not lines[2].startswith(f"cargo {repo.RUST} (")
            or lines[3:5] != ["/opt/source.tar: OK", "Cargo.lock: OK"]
            or lines[-1] != f"retired {case}"):
        raise ValueError(f"unexpected {case} guest transcript: {lines[:7]}")
    output = lines[5:-1]
    compiled = re.findall(r"(?m)^ *Compiling (\S+) ", stderr)
    result = dict(case=case, invocation_us=elapsed, compiled=compiled)
    if case == "cold":
        expected = {"anyhow", "proc-macro2", "quote", "syn", "unicode-ident", "cellule-xtask"}
        if (not expected.issubset(compiled) or len(output) != 2
                or output[0] != f"Checked module layout for {info['rust_files']} Rust files"
                or not re.fullmatch("[0-9a-f]{64}  target/debug/cellule-xtask", output[1])):
            raise ValueError(f"missing cold build or layout proof: {compiled}, {output}")
        result.update(layout_files=info["rust_files"], artifact_sha256=output[1][:64])
    elif case == "check":
        if (not output[0].isdigit() or int(output[0]) == 0
                or not set(info["members"]).issubset(output[1:])
                or not re.search(r"(?m)^ *Checking cellule-xtask ", stderr)):
            raise ValueError(f"missing workspace artifacts or cache reuse: {output}")
        result.update(fresh_artifacts=int(output[0]), members=info["members"])
    else:
        package, _, binaries = SUITES[case]
        if compiled != [package] or not output[0].startswith(f"cargo-nextest {repo.NEXTEST} ("):
            raise ValueError(f"expected only {package} to compile in guest, got {compiled}")
        expected = ({f"{package}::{name}" for name in binaries} if case == "ltx" else {package})
        required = ({"cellule-ltx::committed_image bounded_image_digest_matches_sqlite_across_wal_lifecycles"}
                    if case == "ltx" else {"cellule-container tests::operation_names_are_unique_and_round_trip"})
        result["passed"] = repo.passed_tests(stderr, expected, required)
        inventory = [line.removeprefix("expected ") for line in output if line.startswith("expected ")]
        if sorted(inventory) != sorted(result["passed"]):
            raise ValueError(f"{package} test list differs from the native builder")
        artifacts = {}
        for name, line in zip(binaries, output[-len(binaries):]):
            match = re.fullmatch(r"([0-9a-f]{64})  target/debug/deps/(" + name + "-[0-9a-f]+)", line)
            if not match:
                raise ValueError(f"missing {name} executable")
            artifacts[match[2]] = match[1]
        if len(artifacts) != len(binaries):
            raise ValueError("missing compiled binaries")
        result["artifacts"] = artifacts
    return result


def wave(binary, kernel, disk, info, output, cases):
    def task(case):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            (root / "cache").mkdir(mode=0o700)
            report, elapsed = repo.launch(binary, kernel, disk, info, output, root, case, script(case),
                                          workspace=case == "container")
            return dict(validate(report, case, info), process_us=elapsed)

    start = time.monotonic_ns()
    with ThreadPoolExecutor(max_workers=2) as workers:
        results = list(workers.map(task, cases))
    wall_us = (time.monotonic_ns() - start) // 1000
    # Each invocation is fully contained in the wave. This lower bound
    # excludes coincident host startup and teardown from the concurrency proof.
    overlap = sum(result["invocation_us"] for result in results) - wall_us
    if overlap <= 0:
        raise ValueError("guest invocations did not measurably overlap")
    return dict(wall_us=wall_us, overlap_us=overlap, results=results)


def run(binary, kernel, output, bundle):
    info = json.loads((bundle / "inputs.json").read_bytes())
    expected, _ = image.snapshot()
    if any(info[key] != value for key, value in expected.items()):
        raise ValueError("workspace image does not match the checkout")
    (output / "inputs.json").write_text(json.dumps(info, indent=2))
    disk = (bundle / "root.erofs").resolve()
    waves = []
    for cases in (("ltx", "container"), ("cold", "check")):
        waves.append(wave(binary, kernel, disk, info, output, cases))
        print(f"{cases} passed with at least {waves[-1]['overlap_us']} us overlap", flush=True)
    (output / "summary.json").write_text(json.dumps(dict(**info, waves=waves), indent=2))
