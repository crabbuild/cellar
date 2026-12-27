# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""Exercise native execution on an Apple Silicon host. No emulation fallback."""

import argparse
import hashlib
import json
from pathlib import Path
import platform
import plistlib
import shutil
import subprocess
import tempfile
from urllib.request import urlopen

KERNEL = "https://github.com/Aditya1404Sal/wasmkernel/releases/download/kernels-d972500-d7.1-wkcpu.2-vdso.2-fence.1/smp.wasm"
SHA256 = "ffa97f46e8530b18dd949fd2c2df3ae2519d7ed8e3f4673e2ed754f82998db6c"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("example", type=Path)
    parser.add_argument("--kernel", type=Path, help="use a previously downloaded set R kernel")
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
        report = json.loads(subprocess.check_output([binary, kernel], timeout=240))
        exits = report["syscall_exits"]
        if report["engine"] != "hvf" or len(exits) != 2 or not all(type(n) is int and n > 0 for n in exits):
            raise ValueError("missing hardware exits")
        print(json.dumps(report))


if __name__ == "__main__":
    main()
