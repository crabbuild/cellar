#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Run the opt-in, build-free Stop checks shared by Claude Code and Codex."""
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]


def check_turn(event):
    if event.get("stop_hook_active"):
        return {}

    for command in (
        ["git", "diff", "--check", "HEAD"],
        ["python3", "tools/docs/test_docs.py"],
        ["python3", "tools/docs/check.py"],
    ):
        # Never feed diff lines, file contents or tool output back into the prompt.
        try:
            result = subprocess.run(command, cwd=ROOT, timeout=10, stdin=subprocess.DEVNULL,
                                    stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            if result.returncode == 0:
                continue
            failure = f"exited with {result.returncode}"
        except subprocess.TimeoutExpired:
            failure = "timed out"
        except OSError:
            failure = "could not start"
        return {
            "decision": "block",
            "reason": f"Cellar check `{' '.join(command)}` {failure}. "
                      "Rerun it for details. Fix only failures caused by this task within "
                      "the agreed scope, then recheck. Report unrelated or blocked failures.",
        }
    return {}


if __name__ == "__main__":
    print(json.dumps(check_turn(json.load(sys.stdin))))
