# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Fetch the pinned kernel and optional EROFS images. No Node.js, npm, or package scripts."""

import argparse
import base64
import hashlib
import io
import json
from pathlib import Path
import tarfile
from urllib.request import urlopen


DISTROS = {
    "alpine": (4046848, "562fe5903b78ff621cb06ba89c16a07a62eb951fbbad3a2873975a09541c28bc"),
    "debian": (77791232, "15c80aff5089bf6cbcd82964bcecafa1bea5086aa526170bcbd4974b947cdf78"),
}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--distros", action="store_true", help="also fetch Alpine and Debian")
    args = parser.parse_args()
    root = Path(__file__).resolve().parent
    lock = json.loads((root / "package-lock.json").read_text())
    package = lock["packages"]["node_modules/unkernel"]
    with urlopen(package["resolved"], timeout=60) as response:
        archive = response.read(32 * 1024 * 1024)
    actual = base64.b64encode(hashlib.sha512(archive).digest()).decode()
    if package["integrity"] != "sha512-" + actual:
        raise ValueError("unexpected unkernel package digest")
    with tarfile.open(fileobj=io.BytesIO(archive), mode="r:gz") as tar:
        with tar.extractfile("package/dist/unkernel.wasm") as kernel:
            data = kernel.read()
    target = root / "unkernel.wasm"
    target.write_bytes(data)
    print(f"{target.name}  sha256 {hashlib.sha256(data).hexdigest()}")

    if args.distros:
        release = "https://github.com/pithings/unkernel/releases/download/v" + package["version"]
        for name, (size, digest) in DISTROS.items():
            target = root / f"{name}.erofs"
            with urlopen(f"{release}/{target.name}", timeout=120) as response:
                data = response.read(size + 1)
            if len(data) != size or hashlib.sha256(data).hexdigest() != digest:
                raise ValueError(f"unexpected {name} image")
            target.write_bytes(data)
            print(f"{target.name}  sha256 {digest}")


if __name__ == "__main__":
    main()
