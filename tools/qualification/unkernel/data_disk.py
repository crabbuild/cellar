# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Create a sparse ext4 kwdata template from a fresh, host-owned filesystem."""

import argparse
import gzip
import hashlib
import errno
import os
from pathlib import Path
import struct
import subprocess
import tarfile
import tempfile

BLOCK = 4096
MAX_PAGES = 8192


def create(size, docker, work):
    image = work / "volume"
    mkfs = [
        "mke2fs", "-q", "-F", "-t", "ext4", "-L", "kwdata", "-b", str(BLOCK),
        "-E", "lazy_itable_init=1,lazy_journal_init=1,nodiscard", "-m", "0",
        "volume", str(size // BLOCK),
    ]
    if docker:
        # Preserve holes across the container boundary. Never unpack paths.
        with tempfile.TemporaryFile(dir=work) as output:
            subprocess.run([
                "docker", "run", "--rm", "--network", "none", "--read-only",
                "--tmpfs", "/work:size=512m", "-w", "/work", docker, "sh", "-ec",
                '"$@" >&2; e2fsck -fn volume >&2; tar --format=gnu -Scf - volume', "sh", *mkfs,
            ], stdout=output, check=True)
            output.seek(0)
            with tarfile.open(fileobj=output, mode="r:") as archive, image.open("xb") as dest:
                member = archive.next()
                if not member or member.size != size or not member.sparse or not member.isfile():
                    raise ValueError("expected a sparse regular disk")
                src = archive.extractfile(member)
                dest.truncate(size)
                for offset, length in member.sparse:
                    if not length:
                        continue
                    dest.seek(offset)
                    src.seek(offset)
                    while length:
                        data = src.read(min(1 << 20, length))
                        if not data:
                            raise ValueError("truncated sparse disk")
                        dest.write(data)
                        length -= len(data)
    else:
        subprocess.run(mkfs, cwd=work, check=True)
        subprocess.run(["e2fsck", "-fn", "volume"], cwd=work, check=True, stdout=subprocess.DEVNULL)
    return image


def pack(image, size):
    indices = bytearray()
    pages = bytearray()
    with image.open("rb", buffering=0) as source:
        if image.stat().st_size != size:
            raise ValueError("unexpected ext4 geometry")
        offset = 0
        while offset < size:
            try:
                start = os.lseek(source.fileno(), offset, os.SEEK_DATA)
            except OSError as exc:
                if exc.errno == errno.ENXIO:
                    break
                raise
            end = os.lseek(source.fileno(), start, os.SEEK_HOLE)
            offset = start - start % BLOCK
            source.seek(offset)
            while offset < end:
                page = source.read(BLOCK)
                if len(page) != BLOCK:
                    raise ValueError("short disk page")
                if page != bytes(BLOCK):
                    if len(pages) >= MAX_PAGES * BLOCK:
                        raise ValueError("too many allocated template pages")
                    indices.extend(struct.pack("<Q", offset // BLOCK))
                    pages.extend(page)
                offset += BLOCK
    header = struct.pack("<8sQII", b"KWSPARS1", size, BLOCK, len(indices) // 8)
    return gzip.compress(header + indices + pages, mtime=0)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("gib", type=int, choices=range(1, 33))
    parser.add_argument("output", type=Path)
    parser.add_argument("--docker", help="trusted local Linux image with e2fsprogs and GNU tar")
    args = parser.parse_args()
    size = args.gib << 30
    with tempfile.TemporaryDirectory() as directory:
        blob = pack(create(size, args.docker, Path(directory)), size)
    with args.output.open("xb") as output:
        output.write(blob)
    print(hashlib.sha256(blob).hexdigest())


if __name__ == "__main__":
    main()
