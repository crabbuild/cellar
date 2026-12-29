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
    if len(samples) != rounds or not all(type(n) is int and n > 0 for n in samples):
        raise ValueError("unexpected native timings")
    return {f"p{p}": sorted(samples)[math.ceil(p * rounds / 100) - 1] for p in (50, 95)}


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

        def run(rounds, expected_hit):
            out = subprocess.check_output(
                [binary, kernel, str(rounds), root / "cellule-cache"], timeout=240)
            report = json.loads(out)
            durable = report["durable_syscall_exits"]
            if type(durable) is not int or durable <= 0:
                raise ValueError("expected native execution across workspace forks")
            exits = report["syscall_exits"]
            if (report["engine"] != "hvf" or len(exits) != rounds or
                    not all(type(n) is int and n > 0 for n in exits)):
                raise ValueError("missing hardware exits")
            live = report["live_reserved_bytes"]
            if (report["cache_hit"] is not expected_hit or live != 288 << 20 or
                    not 0 < report["peak_checkpoint_bytes"] <= 128 << 20 or
                    not live < report["peak_reserved_bytes"] <= 416 << 20):
                raise ValueError("unexpected compiled cache or reservation")
            return report

        # A fresh process must exercise the same hardware path on a cache hit.
        cold = run(2, False)
        report = run(args.rounds, True)
        report["uncached_probe_us"] = cold["boot_run_retire_us"]
        report["cellule_us"] = summarize(report["boot_run_retire_us"], args.rounds)
        if args.reference:
            other = root / "reference"
            shutil.copy(reference(args.reference.resolve()), other)
            subprocess.run(["codesign", "--force", "--entitlements", plist, "-s", "-", other], check=True)
            samples = json.loads(subprocess.check_output(
                [other, kernel, root / "cache", str(args.rounds)], timeout=240))
            report["reference"] = REVISION
            report["wasmkernel_samples_us"] = samples
            report["wasmkernel_us"] = summarize(samples, args.rounds)
        print(json.dumps(report))


if __name__ == "__main__":
    main()
