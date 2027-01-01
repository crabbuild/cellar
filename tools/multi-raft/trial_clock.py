# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Bound clock steps during a trial, including jumps that cancel before teardown."""

from contextlib import contextmanager
import json
from pathlib import Path
import select
import subprocess
import sys
import time

LIMIT_NS = 500_000_000


def sample():
    # Run on the same kernel as the workload. Taking the range, instead of
    # comparing only endpoints, catches a clock that jumps and then returns.
    prior = time.monotonic_ns()
    low = high = time.time_ns() - prior
    gap = 0
    count = 1
    print("ready", flush=True)
    while True:
        stopped = select.select([sys.stdin], [], [], 0.05)[0]
        now = time.monotonic_ns()
        offset = time.time_ns() - now
        gap = max(gap, now - prior)
        low, high = min(low, offset), max(high, offset)
        prior = now
        count += 1
        if stopped:
            if sys.stdin.readline() != "stop\n":
                raise RuntimeError("clock observer lost its controller")
            print(json.dumps(dict(samples=count, range_ns=high-low, gap_ns=gap)))
            return


@contextmanager
def observe(profile=None, *, env=None):
    """Collect evidence independently of the fixture's executor and its credentials."""
    command = [sys.executable, str(Path(__file__).resolve())]
    if profile:
        command = ["colima", "ssh", "--profile", profile, "--", "python3", "-c",
                   Path(__file__).read_text()]
    evidence = {}
    with subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                          text=True, env=env, cwd=Path.home()) as child:
        try:
            if not select.select([child.stdout], [], [], 15)[0] or child.stdout.readline() != "ready\n":
                raise RuntimeError("clock observer did not start")
            try:
                yield evidence
            finally:
                output, _ = child.communicate("stop\n", timeout=15)
                if child.returncode != 0:
                    raise RuntimeError("clock observer exited early")
                evidence.update(json.loads(output))
        finally:
            if child.poll() is None:
                child.kill()
                child.wait()


def verify(*observations, offset_ns=0):
    """Allow only the remaining skew budget after the host/guest bracket."""
    if not observations or type(offset_ns) is not int or offset_ns < 0:
        raise ValueError("Missing clock observations or offset")
    for obs in observations:
        if (any(type(obs.get(key)) is not int or obs[key] < 0
                for key in ("samples", "range_ns", "gap_ns"))
                or obs["samples"] < 2 or obs["gap_ns"] > LIMIT_NS):
            raise ValueError(f"Incomplete clock coverage {obs}")
    if offset_ns + sum(o["range_ns"] for o in observations) > LIMIT_NS:
        raise ValueError(f"Clock variation exceeded 500 ms with initial bound {offset_ns} ns {observations}")


if __name__ == "__main__":
    sample()
