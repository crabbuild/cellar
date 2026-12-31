# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Exercise native execution on an Apple Silicon host. No emulation fallback."""

import argparse
import hashlib
import json
import math
from pathlib import Path
import platform
import plistlib
import shutil
import subprocess
import tempfile
from urllib.request import urlopen

KERNEL = "https://github.com/Aditya1404Sal/wasmkernel/releases/download/kernels-d972500-d7.1-wkcpu.2-vdso.2-fence.1/smp.wasm"
SHA256 = "ffa97f46e8530b18dd949fd2c2df3ae2519d7ed8e3f4673e2ed754f82998db6c"


REVISION = "a408422b3b9c9a128c008f52723acf18e94e69fa"


def reference(root):
    head = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=root, text=True).strip()
    if head != REVISION:
        raise ValueError("expected the pinned WasmKernel checkout")
    subprocess.run(["git", "diff", "--quiet", "HEAD", "--"], cwd=root, check=True)
    example = root / "crates/wasmkernel-sandbox/examples/cellule_hvf.rs"
    example.parent.mkdir(exist_ok=True)
    source = Path(__file__).with_name("hvf_reference.rs").read_bytes()
    if example.is_symlink() or (example.exists() and example.read_bytes() != source):
        raise ValueError("unexpected existing reference adapter")
    if not example.exists():
        example.write_bytes(source)
    subprocess.run(["cargo", "+1.98.1", "build", "--release", "--locked", "-j1",
                    "-p", "wasmkernel-sandbox", "--example", "cellule_hvf"], cwd=root, check=True)
    return root / "target/release/examples/cellule_hvf"


def summarize(samples, rounds):
    if (not isinstance(samples, list) or len(samples) != rounds or
            not all(type(n) is int and n > 0 for n in samples)):
        raise ValueError("unexpected native timings")
    return {f"p{p}": sorted(samples)[math.ceil(p * rounds / 100) - 1] for p in (50, 95)}


def validate(report, rounds, expected_hit):
    """Validate every process, including the unmeasured cache primer."""
    durable = report["durable_syscall_exits"]
    if type(durable) is not int or durable <= 0:
        raise ValueError("expected native execution across workspace forks")
    exits = report["syscall_exits"]
    if (report["engine"] != "hvf" or not isinstance(exits, list) or len(exits) != rounds or
            not all(type(n) is int and n > 0 for n in exits)):
        raise ValueError("missing hardware exits")
    ninep = report.get("ninep")
    if (not isinstance(ninep, list) or len(ninep) != 3
            or any(not isinstance(row, dict) or row.get("case") != case
                   or any(type(row.get(field)) is not int or row[field] <= 0
                          for field in ("elapsed_us", "syscall_exits"))
                   for case, row in zip(("metadata", "read", "write"), ninep))):
        raise ValueError("incomplete hardware 9P exercise")
    live = report["live_reserved_bytes"]
    checkpoint = report["peak_checkpoint_bytes"]
    peak = report["peak_reserved_bytes"]
    if (report["cache_hit"] is not expected_hit or
            any(type(n) is not int for n in (live, checkpoint, peak)) or
            live != 288 << 20 or not 0 < checkpoint <= 128 << 20 or not live < peak <= 416 << 20):
        raise ValueError("unexpected compiled cache or reservation")
    summarize(report["boot_run_retire_us"], rounds)
    return report


def peer_samples(output, log, rounds):
    # This pin emits one selection event per machine. Require the prime
    # as well as every measured launch to use the native one-CPU backend.
    marker = b"[host] native lane: on (Hypervisor.framework, 1 CPU)"
    if log.splitlines().count(marker) != rounds + 1:
        raise ValueError("missing WasmKernel hardware execution evidence")
    return json.loads(output)


def campaign(cellule, peer, rounds):
    cold = validate(cellule(2), 2, False)
    # Both processes launch a new VM for every measured sample. The
    # reference adapter primes its own cache before starting the timer.
    first = validate(cellule(rounds), rounds, True)
    report = dict(first, uncached_probe_us=cold["boot_run_retire_us"], kernel_sha256=SHA256,
                  cpus=1, memory_mib=256, rounds_per_process=rounds)
    if peer is None:
        report["cellule_us"] = summarize(first["boot_run_retire_us"], rounds)
        return report

    samples = []
    for _ in range(2):
        batch = peer(rounds)
        summarize(batch, rounds)
        samples.extend(batch)
    last = validate(cellule(rounds), rounds, True)
    for key in ("boot_run_retire_us", "syscall_exits", "ninep"):
        report[key] = first[key] + last[key]
    for key in ("peak_checkpoint_bytes", "peak_reserved_bytes"):
        report[key] = max(first[key], last[key])
    report["durable_syscall_exits"] += last["durable_syscall_exits"]
    report["reference"] = REVISION
    report["order"] = ["cellule", "wasmkernel", "wasmkernel", "cellule"]
    report["wasmkernel_samples_us"] = samples
    report["cellule_us"] = summarize(report["boot_run_retire_us"], rounds * 2)
    report["wasmkernel_us"] = summarize(samples, rounds * 2)
    report["relative_to_wasmkernel"] = {
        key: value / report["wasmkernel_us"][key] for key, value in report["cellule_us"].items()
    }
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("example", type=Path)
    parser.add_argument("--kernel", type=Path, help="use a previously downloaded set R kernel")
    parser.add_argument("--rounds", type=int, choices=range(2, 51), default=2)
    parser.add_argument("--reference", type=Path, help="private pinned WasmKernel checkout")
    args = parser.parse_args()
    if platform.system() != "Darwin" or platform.machine() != "arm64":
        raise SystemExit("the HVF test requires Apple Silicon")
    with tempfile.TemporaryDirectory() as name:
        root = Path(name)
        if args.kernel:
            data = args.kernel.read_bytes()
        else:
            with urlopen(KERNEL, timeout=60) as response:
                data = response.read(16 << 20)
        if hashlib.sha256(data).hexdigest() != SHA256:
            raise ValueError("unexpected HVF kernel")
        kernel = root / "smp.wasm"
        kernel.write_bytes(data)
        binary = root / "unkernel-hvf"
        shutil.copy(args.example, binary)
        plist = root / "hvf.plist"
        plist.write_bytes(plistlib.dumps({"com.apple.security.hypervisor": True}))
        subprocess.run(["codesign", "--force", "--entitlements", plist, "-s", "-", binary], check=True)

        def run(rounds):
            return json.loads(subprocess.check_output(
                [binary, kernel, str(rounds), root / "cellule-cache"], timeout=240))

        peer = None
        if args.reference:
            other = root / "reference"
            shutil.copy(reference(args.reference.resolve()), other)
            subprocess.run(["codesign", "--force", "--entitlements", plist, "-s", "-", other], check=True)

            def peer(rounds):
                result = subprocess.run([other, kernel, root / "cache", str(rounds)],
                                        capture_output=True, check=True, timeout=240)
                return peer_samples(result.stdout, result.stderr, rounds)

        report = campaign(run, peer, args.rounds)
        report["cellule_sha256"] = hashlib.sha256(binary.read_bytes()).hexdigest()
        if args.reference:
            report["wasmkernel_sha256"] = hashlib.sha256(other.read_bytes()).hexdigest()
        print(json.dumps(report))


if __name__ == "__main__":
    main()
