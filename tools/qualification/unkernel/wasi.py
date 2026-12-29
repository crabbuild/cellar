# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Exercise Preview 1 fd_write inside a real disposable Linux guest."""

import argparse
import base64
import hashlib
import json
from pathlib import Path
import struct
import subprocess
import tempfile


def command():
    # All section and vector lengths in this small module fit a single LEB byte.
    def blob(data):
        if len(data) >= 128:
            raise ValueError("large WASI fixture")
        return bytes([len(data)]) + data

    module = bytearray(b"\0asm\x01\0\0\0")

    def section(tag, body):
        module.extend(bytes([tag]) + blob(body))

    section(1, bytes.fromhex("02 60 04 7f7f7f7f 01 7f 60 00 00"))
    section(2, b"\x01" + blob(b"wasi_snapshot_preview1") + blob(b"fd_write") + b"\0\0")
    section(3, b"\x01\x01")
    section(5, b"\x01\0\x01")
    section(7, b"\x02" + blob(b"memory") + b"\x02\0" + blob(b"_start") + b"\0\x01")
    # fd_write(stdout, iov=0, count=1, written=32), trap on nonzero errno.
    section(10, b"\x01" + blob(bytes.fromhex("00 4101 4100 4101 4120 1000 0440 00 0b 0b")))
    data = b"guest\0WASI\n"
    section(11, bytes.fromhex("01 00 4100 0b") + blob(struct.pack("<II", 8, len(data)) + data))
    return module, data


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("example", type=Path)
    parser.add_argument("kernel", type=Path)
    parser.add_argument("interpreter", type=Path)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as root:
        program = Path(root) / "sample.wasm"
        module, data = command()
        program.write_bytes(module)
        # Only for an interpreter just built from the pinned source in this test.
        digest = hashlib.sha256(args.interpreter.read_bytes()).hexdigest()
        output = subprocess.check_output(
            [args.example, args.kernel, args.interpreter, digest, program, "a b", "$HOME"],
            timeout=480,
        )
        record = json.loads(output)
        if record != {"exit": 0, "stdout": base64.b64encode(data).decode(), "stderr": ""}:
            raise ValueError(f"unexpected guest result {record}")
        print(output.decode().strip())


if __name__ == "__main__":
    main()
