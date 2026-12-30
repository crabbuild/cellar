# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Compare follower batch and preallocated WAL barriers on a scratch volume.

A storage microbenchmark only. No Cellule data or on-disk format is consumed.
Both paths retain the independent synced and renamed end watermark.
"""

import argparse
from contextlib import nullcontext
import json
import os
import statistics
import struct
import tempfile
import time
import zlib
from pathlib import Path


def sync_file(path, data):
    with path.open("xb") as file:
        file.write(data)
        file.flush()
        os.fsync(file.fileno())


def record(sequence, size):
    body = struct.pack("<QQ", 7, sequence) + bytes([sequence % 251]) * (size - 20)
    return body + struct.pack("<I", zlib.crc32(body))


def check_log(root, count, size, wal):
    """Refuse a missing, torn or reordered record below the published end."""
    if (root / "state").read_bytes() != struct.pack("<QQ", 7, count):
        raise ValueError("unexpected published end")
    source = (root / "segment").open("rb") if wal else nullcontext()
    with source as reader:
        for seq in range(1, count + 1):
            data = reader.read(size) if wal else (root / f"{seq}.batch").read_bytes()
            if data != record(seq, size):
                raise ValueError(f"missing or inconsistent record {seq}")


def measure(root, count, size, wal):
    frames = [record(seq, size) for seq in range(1, count + 1)]
    samples = []
    directory = os.open(root, os.O_RDONLY | os.O_DIRECTORY)
    segment = None
    try:
        start = time.perf_counter_ns()
        if wal:
            # Write every byte, even on filesystems where truncate is sparse.
            # Leave one unused slot to check recovery against the watermark.
            segment = (root / "segment").open("xb", buffering=0)
            for _ in range(count + 1):
                if segment.write(bytes(size)) != size:
                    raise OSError("short segment initialization")
            os.fsync(segment.fileno())
            os.fsync(directory)
            segment.seek(0)
        ready = time.perf_counter_ns()
        for seq, data in enumerate(frames, 1):
            before = time.perf_counter_ns()
            if wal:
                if segment.write(data) != size:
                    raise OSError("short WAL append")
                os.fsync(segment.fileno())
            else:
                sync_file(root / f"{seq}.batch", data)
                os.fsync(directory)
            sync_file(root / "state.tmp", struct.pack("<QQ", 7, seq))
            os.replace(root / "state.tmp", root / "state")
            os.fsync(directory)
            samples.append((time.perf_counter_ns() - before) / 1000)
        end = time.perf_counter_ns()
    finally:
        if segment:
            segment.close()
        os.close(directory)
    check_log(root, count, size, wal)
    if wal:
        # A full-length segment is not evidence of a complete durable log.
        with (root / "segment").open("r+b") as file:
            file.seek((count - 1) * size)
            file.write(bytes(size))
        try:
            check_log(root, count, size, wal)
        except ValueError:
            pass
        else:
            raise AssertionError("accepted a hole below the published end")
    return dict(
        mode="wal" if wal else "batch", count=count, bytes=size,
        setup_us=round((ready - start) / 1000), elapsed_us=round((end - start) / 1000),
        file_syncs=2 * count + int(wal), dir_syncs=count + 1 if wal else 2 * count,
        p50_us=round(statistics.median(samples)), p95_us=round(sorted(samples)[(95 * count - 1) // 100]),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("directory", type=Path)
    parser.add_argument("--count", type=int, default=128)
    parser.add_argument("--rounds", type=int, default=4)
    options = parser.parse_args()
    if not 1 <= options.count <= 4096 or options.rounds < 1:
        parser.error("use 1..4096 records and at least one round")
    for size in (4096, 65536):
        for trial in range(options.rounds):
            for wal in (bool(trial % 2), not trial % 2):
                with tempfile.TemporaryDirectory(dir=options.directory) as root:
                    sample = measure(Path(root), options.count, size, wal)
                    print(json.dumps(dict(trial=trial, **sample)), flush=True)


if __name__ == "__main__":
    main()
