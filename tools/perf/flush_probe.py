# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
"""Sample each directory's flush latency until SIGTERM, then print a summary.

Usage: python3 tools/perf/flush_probe.py DIRECTORY...

Every 200 ms each directory gets a 4 KiB overwrite followed by fdatasync, so a
sample measures the disk's flush and not metadata journaling. CI runs it beside
live lease qualification to compare the runner's root disk with its local /mnt
disk. Linux only: it reads /proc/self/mountinfo and needs os.fdatasync.
"""

import os
import signal
import sys
import threading
import time
from datetime import datetime, timezone

INTERVAL_SECONDS = 0.2
BLOCK = 4096
BLOCKS = 8
LIMITS_MS = (50, 100, 333)
SLOWEST = 10


def label(directory):
    """Name the disk under `directory` by device number and mount."""
    device = os.stat(directory).st_dev
    key = f"{os.major(device)}:{os.minor(device)}"
    real = os.path.realpath(directory) + "/"
    mounts = []
    with open("/proc/self/mountinfo") as table:
        for line in table:
            fields = line.split()
            fstype, source = fields[fields.index("-") + 1:][:2]
            if fields[2] == key and real.startswith(fields[4].rstrip("/") + "/"):
                mounts.append((len(fields[4]), fields[4], fstype, source))
    _, mount, fstype, source = max(mounts, default=(0, "?", "?", "?"))
    return f"dev={key} mount={mount} fstype={fstype} source={source}"


def sample(directory, stop, samples):
    path = os.path.join(directory, f".flush-probe-{os.getpid()}")
    descriptor = os.open(path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o600)
    try:
        # Allocate every block first so each sample overwrites without growing.
        os.pwrite(descriptor, bytes(BLOCK * BLOCKS), 0)
        os.fsync(descriptor)
        index = 0
        while not stop.is_set():
            began = time.monotonic()
            os.pwrite(descriptor, os.urandom(BLOCK), (index % BLOCKS) * BLOCK)
            os.fdatasync(descriptor)
            elapsed = time.monotonic() - began
            samples.append((time.time(), elapsed * 1000))
            index += 1
            stop.wait(max(0.0, INTERVAL_SECONDS - elapsed))
    finally:
        os.close(descriptor)
        os.unlink(path)


def summary(directory, disk, samples):
    values = sorted(ms for _, ms in samples)
    if not values:
        return f"flush-probe dir={directory} {disk} samples=0"

    def quantile(fraction):
        return values[min(len(values) - 1, int(fraction * len(values)))]

    counts = " ".join(f"ge{limit}ms={sum(v >= limit for v in values)}" for limit in LIMITS_MS)
    lines = [f"flush-probe dir={directory} {disk} samples={len(values)} p50_ms={quantile(0.5):.2f} "
             f"p90_ms={quantile(0.9):.2f} p99_ms={quantile(0.99):.2f} max_ms={values[-1]:.2f} {counts}"]
    slowest = sorted(sorted(samples, key=lambda item: item[1])[-SLOWEST:])
    # UTC with a Z suffix, as in the node's trace timestamps.
    lines += [f"  slow {datetime.fromtimestamp(at, timezone.utc):%Y-%m-%dT%H:%M:%S.%f}"[:-3] + f"Z {ms:.1f} ms"
              for at, ms in slowest]
    return "\n".join(lines)


def main(directories):
    if not directories:
        sys.exit("usage: flush_probe.py DIRECTORY...")
    stop = threading.Event()
    for number in (signal.SIGTERM, signal.SIGINT):
        signal.signal(number, lambda *_: stop.set())
    disks = {directory: label(directory) for directory in directories}
    for directory in directories:
        print(f"flush-probe start dir={directory} {disks[directory]}", flush=True)
    samples = {directory: [] for directory in directories}
    threads = [threading.Thread(target=sample, args=(directory, stop, samples[directory]))
               for directory in directories]
    for thread in threads:
        thread.start()
    while not stop.is_set():
        stop.wait(1)
    for thread in threads:
        thread.join()
    for directory in directories:
        print(summary(directory, disks[directory], samples[directory]), flush=True)


if __name__ == "__main__":
    main(sys.argv[1:])
