#!/usr/bin/python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Discard the first successful synthetic upload reply after the real worker exits."""

import json
import os
from pathlib import Path
import subprocess
import sys

directory = Path(__file__).parent
worker = directory / "worker"
marker = directory / "discarded"
args = [worker, *sys.argv[1:]]
if marker.exists() or sys.argv[4] != "--session":
    os.execv(worker, args)

# The fixture uses buffered output. Check the end tag, successful command
# and attached checkpoint without writing any guest data to disk or logs.
with subprocess.Popen(args, stdout=subprocess.PIPE) as process:
    stream = process.stdout
    if stream.read(1) != b"\0":
        sys.exit(1)
    length = int.from_bytes(stream.read(4), "little")
    if not 0 < length <= 5 << 20:
        sys.exit(1)
    header = json.loads(stream.read(length))
    if header["result"]["exit_code"] != 0 or not stream.read(1):
        sys.exit(1)
    while stream.read(65536):
        pass
    if process.wait() != 0:
        sys.exit(1)
marker.touch(exist_ok=False)
# The parent receives EOF before the first byte and must discard this attempt.
