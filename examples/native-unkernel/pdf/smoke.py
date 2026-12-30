# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Exercise the installed CLI, Poppler in unkernel, and durable Cellule receipts."""

import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

HERE = Path(__file__).resolve().parent
ROOT = HERE.parents[2]


def check(cli, binary, kernel, builder, scratch):
    with tempfile.TemporaryDirectory(dir=scratch) as directory:
        work = Path(directory).resolve()
        empty = work / "empty"
        empty.mkdir()

        def invoke(*args, data=b"", build=False, error=None):
            result = subprocess.run(
                args, cwd=work, input=data, capture_output=True, timeout=600 if build else 240,
                env=None if build else {**os.environ, "PATH": str(empty)},
            )
            if error is not None:
                if result.returncode == 0 or error not in result.stderr:
                    raise RuntimeError(f"expected {error!r} from {args}: {result!r}")
                return
            if result.returncode:
                raise RuntimeError(f"{args} failed: {result.stderr.decode(errors='replace')}")
            return json.loads(result.stdout)

        build = [cli, "image", "build", HERE / "Dockerfile", "--name", "pdf-worker",
                 "--size-mib", "192", "--builder", builder, "--json"]
        image = invoke(*build, build=True)
        bundle = work / ".cellule/images/pdf-worker"
        disk = bundle / "root.ext4"
        expected = {"format": 1, "platform": "linux/arm64", "filesystem": "ext4",
                    "name": "pdf-worker", "bytes": 192 * 1024 * 1024}
        if not expected.items() <= image.items() or work / image["rootfs"] != disk:
            raise RuntimeError(f"wrong image: {image}")
        invoke(*build, error=b"already exists")
        inspect = [cli, "image", "inspect", "pdf-worker", "--json"]
        if invoke(*inspect) != image:
            raise RuntimeError("named inspection disagrees with build")
        with disk.open("r+b") as stream:
            stream.seek(-1, os.SEEK_END)
            last = stream.read(1)
            stream.seek(-1, os.SEEK_END)
            stream.write(bytes([last[0] ^ 1]))
            stream.flush()
            invoke(*inspect, error=b"checksum mismatch")
            stream.seek(-1, os.SEEK_END)
            stream.write(last)
        if invoke(cli, "image", "inspect", bundle, "--json") != dict(image, rootfs=str(disk)):
            raise RuntimeError("directory inspection disagrees with build")
        print("Built and verified the image, rejected overwrite and corruption.", flush=True)

        pdf = (HERE / "invoice.pdf").read_bytes()
        once = [binary, "pdf", "once", "invoice-1042", "data", kernel]
        invoke(*once, data=b"invalid", error=b"expected a PDF")
        invoke(*once, data=pdf + bytes(1024 * 1024), error=b"input exceeds")
        receipt = invoke(*once, data=pdf)
        if (receipt["state"], receipt["exit_code"]) != ("completed", 0):
            raise RuntimeError(f"guest extraction failed: {receipt}")
        text = " ".join(receipt["stdout"].split())
        for item in ("Invoice 1042", "Juniper Studio", "USD 44.00"):
            if item not in text:
                raise RuntimeError(f"missing {item!r}: {receipt}")
        print(text, flush=True)
        if invoke(*once, bundle, data=pdf) != receipt:
            raise RuntimeError("retry changed the receipt")
        invoke(*once, data=pdf + b"\n", error=b"different inputs")
        invoice = HERE / "invoice.pdf"
        broken = work / "broken.pdf"
        broken.write_bytes(b"%PDF-1.4\n%%EOF\n")
        batch = invoke(binary, "pdf", "batch", "batch-data", kernel, bundle, invoice, broken, invoice)
        if len(batch) != 3 or len({row["id"] for row in batch}) != 3 or any(
            row["exit_code"] != 0 or row["stdout"] != receipt["stdout"] for row in batch[::2]
        ):
            raise RuntimeError(f"prepared PDF extraction failed: {batch}")
        if batch[1]["exit_code"] == 0 or batch[1]["stdout"] or not batch[1]["stderr"]:
            raise RuntimeError(f"broken PDF reused a previous guest result: {batch[1]}")
        bundle.rename(work / "offline")
        if invoke(binary, "pdf", "history", "batch-data") != batch[::-1]:
            raise RuntimeError("prepared PDF results missing after restart")
        if invoke(binary, "pdf", "status", "invoice-1042", "data") != receipt:
            raise RuntimeError("receipt missing after restart without kernel or disk")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cli", type=Path, default=ROOT / "target/debug/cellule")
    parser.add_argument("--binary", type=Path, default=ROOT / "target/debug/examples/native-unkernel")
    parser.add_argument("--kernel", type=Path, default=ROOT / "tools/qualification/unkernel/unkernel.wasm")
    parser.add_argument("--builder", default="debian:bookworm-slim")
    parser.add_argument("--scratch", type=Path)
    args = parser.parse_args()
    check(args.cli.resolve(), args.binary.resolve(), args.kernel.resolve(), args.builder, args.scratch)
    print("PDF extraction, isolated batch jobs, retry and offline recovery passed.")
