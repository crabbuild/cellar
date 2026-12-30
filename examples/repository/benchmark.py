#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Measure issue and pull request writes to one hot repository per run."""

import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import math
from pathlib import Path
import sys
import time
from uuid import uuid4

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from smoke import request


def measure(origin, route):
    def write(number):
        if number % 2:
            command = {"type": "open_pull_request", "title": "Pagination", "head": "topic", "base": "main"}
        else:
            command = {"type": "create_issue", "title": "Pagination"}
        start = time.perf_counter()
        result = request(origin, route, method="POST", data={"id": str(number), "command": command})
        return result["number"], (time.perf_counter() - start) * 1000

    with ThreadPoolExecutor(max_workers=4) as pool:
        assert sorted(number for number, _ in pool.map(write, range(20))) == list(range(1, 21))
        start = time.perf_counter()
        measured = list(pool.map(write, range(20, 220)))
        elapsed = time.perf_counter() - start
    assert sorted(number for number, _ in measured) == list(range(21, 221))
    latency = sorted(ms for _, ms in measured)
    return {
        "writes_per_s": round(len(latency) / elapsed, 2),
        **{f"p{p}_ms": round(latency[math.ceil(len(latency) * p / 100) - 1], 3) for p in (50, 95, 99)},
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("origin", help="running repository recipe on a private development host")
    args = parser.parse_args()
    prefix = uuid4().hex
    for run in range(1, 4):
        sample = measure(args.origin.rstrip("/"), f"/repos/hot-{prefix}-{run}/commands")
        print(json.dumps({"run": run, **sample}), flush=True)
