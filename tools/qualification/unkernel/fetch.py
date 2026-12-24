# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""Fetch the pinned kernel only. No Node.js, npm, or package scripts."""

import base64
import hashlib
import io
import json
from pathlib import Path
import tarfile
from urllib.request import urlopen


def main():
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


if __name__ == "__main__":
    main()
