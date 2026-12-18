#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Validate the ordered Fleet durability queue and list unblocked work."""
import argparse
import json
from pathlib import Path
import re

ROOT = Path(__file__).resolve().parent


def check(root):
    tasks = json.loads((root / "tasks.json").read_text())["tasks"]
    steps = re.findall(r"^### (FD-\d+) · (.+)$", (root / "implementation.md").read_text(), re.M)
    cases = re.findall(r"^\| (F\d+) \|", (root / "qualification.md").read_text(), re.M)
    if not steps or len({key for key, _ in steps}) != len(steps):
        raise ValueError("missing or repeated implementation headings")
    if [(t["id"], t["title"]) for t in tasks] != steps:
        raise ValueError("task IDs and titles must match implementation headings in order")
    if not cases or len(set(cases)) != len(cases):
        raise ValueError("missing or repeated acceptance case IDs")

    done, seen, assigned = set(), set(), set()
    ready = []
    for task in tasks:
        key = task["id"]
        status = task["status"]
        if status not in ("TODO", "IN_PROGRESS", "BLOCKED", "DONE"):
            raise ValueError(f"{key} has an unknown status")
        if not task["title"].strip() or not isinstance(task["owner"], str) or not task["owner"].strip():
            raise ValueError(f"{key} needs a title and owner")
        for field, allowed in (("depends_on", seen), ("cases", cases)):
            values = task[field]
            if (not isinstance(values, list) or len(set(values)) != len(values)
                    or not set(values).issubset(allowed)):
                raise ValueError(f"{key} has invalid {field} (dependencies must precede it)")
        if not task["cases"]:
            raise ValueError(f"{key} needs at least one acceptance case")
        assigned.update(task["cases"])
        reports = task["evidence"]
        if not isinstance(reports, list) or (status == "DONE" and not reports):
            raise ValueError(f"{key} needs an evidence list and a report when done")
        for report in reports:
            path = (root / report).resolve()
            if (Path(report).is_absolute() or root not in path.parents or not path.is_file()
                    or path.name in ("README.md", "implementation.md", "qualification.md")
                    or path.suffix != ".md" or not path.read_text().strip()):
                raise ValueError(f"{key} has an invalid evidence report {report}")
        if not set(task["depends_on"]).issubset(done):
            if status in ("IN_PROGRESS", "DONE"):
                raise ValueError(f"{key} has unfinished prerequisites")
        elif status == "TODO":
            ready.append(task)
        if status == "DONE":
            done.add(key)
        seen.add(key)
    if assigned != set(cases):
        raise ValueError(f"unassigned cases {sorted(set(cases) - assigned)}")
    return len(tasks), len(cases), ready


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("command", choices=("check", "ready"))
    args = parser.parse_args()
    try:
        count, case_count, pending = check(ROOT)
    except (KeyError, OSError, TypeError, ValueError) as error:
        parser.error(str(error))
    if args.command == "check":
        print(f"Validated {count} tasks and {case_count} cases. Runtime evidence was not audited.")
    elif not pending:
        print("No unblocked TODO tasks.")
    else:
        for item in pending:
            print(f"{item['id']}  {item['title']}  ({item['owner']})")
