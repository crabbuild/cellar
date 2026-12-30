# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Check real VM creation before starting a hardware qualification build."""

import argparse
import fcntl
import os
from pathlib import Path
import platform
import plistlib
import subprocess
import tempfile


def kvm():
    # linux/kvm.h, KVM_GET_API_VERSION and KVM_CREATE_VM with default type.
    with open("/dev/kvm", "rb+", buffering=0) as device:
        if fcntl.ioctl(device, 0xAE00, 0) != 12:
            raise RuntimeError("unsupported KVM API")
        vm = fcntl.ioctl(device, 0xAE01, 0)
        os.close(vm)


def hvf():
    # kern.hv_support alone does not establish VM or vCPU permissions.
    with tempfile.TemporaryDirectory() as directory:
        binary = Path(directory) / "probe"
        plist = binary.with_suffix(".plist")
        plist.write_bytes(plistlib.dumps({"com.apple.security.hypervisor": True}))
        source = Path(__file__).with_name("hv_probe.c")
        for command in [
            ["clang", "-framework", "Hypervisor", source, "-o", binary],
            ["codesign", "--force", "--entitlements", plist, "-s", "-", binary],
            [binary],
        ]:
            subprocess.run(command, check=True, timeout=30)


def require(backend):
    host = (platform.system(), platform.machine())
    expected, probe = {"hvf": (("Darwin", "arm64"), hvf),
                       "kvm": (("Linux", "aarch64"), kvm)}[backend]
    if host != expected:
        raise RuntimeError(f"{backend} requires {expected}, found {host}")
    probe()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("backend", choices=["hvf", "kvm"])
    args = parser.parse_args()
    try:
        require(args.backend)
    except (OSError, RuntimeError, subprocess.SubprocessError) as error:
        raise SystemExit(f"::error::Set CELLULE_{args.backend.upper()}_RUNNER to an "
                         f"eligible host. VM preflight failed. {error}") from error
