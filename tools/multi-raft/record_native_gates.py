#!/usr/bin/env python3
# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""Reproduce scoped native cell-group gates without relying on missing prior records."""

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import platform
import re
import shlex
import shutil
import subprocess
import sys
import tempfile

from cell_groups import cargo_target_directory

ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("cell_group_plan", ROOT / "docs/design/multi-raft/cell-groups/plan.py")
plan = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(plan)
NATIVE = {f"CG-{n:02}" for n in (*range(1, 13), 14)}
# Targets using cell_group_managed_fixture.rs can invoke the Fleet operator.
MANAGED = {"CG-07", "CG-09", "CG-10", "CG-11", "CG-12"}


def git(*args):
    return subprocess.check_output(["git", *args], cwd=ROOT)


def clean_revision():
    plan.require(not git("status", "--porcelain"), "Native records require a clean checkout")
    return git("rev-parse", "HEAD").decode().strip()


def selection(manifest, requested):
    tasks = {task["id"]: task for task in manifest["tasks"]}
    selected = set(requested or NATIVE)
    plan.require(selected <= NATIVE, "External and release gates need their own deployment evidence")
    return [tasks[key] for key in plan.ordered(manifest["tasks"]) if key in selected]


def source_inputs(tasks, manifest, baseline, revision):
    paths = {baseline["anchors"][key]["path"] for task in tasks for key in task["anchors"]}
    paths.update(f'crates/cellar/tests/{task["test_target"]}.rs' for task in tasks)
    changed = git("diff", "--name-only", "--diff-filter=ACMRT", "-z",
                  manifest["planned_at"], revision, "--", *plan.RUNTIME_PATHS)
    paths.update(filter(None, changed.decode().split("\0")))
    inputs = []
    for name in sorted(paths):
        plan.within(ROOT, name)
        path = ROOT / name
        digest = (hashlib.sha256(os.fsencode(os.readlink(path))).hexdigest()
                  if path.is_symlink() else plan.digest(path))
        inputs.append({"path": name, "sha256": digest})
    return inputs


def test_binary(output, target):
    # Cargo prints a path relative to the checkout or an absolute path in
    # the shared build store. Refuse logs from a different test executable.
    paths = re.findall(r"^\s*Running [^\n]*?\(([^\n]+)\)\s*$", output, re.M)
    plan.require(len(paths) == 1 and re.fullmatch(re.escape(target) + r"-[0-9a-f]+(?:\.exe)?", Path(paths[0]).name),
                 f"Expected exactly one Cargo test binary for {target}")
    return ROOT / paths[0]


def retain_operator(directory, prior):
    # Cargo's shared build store and the checkout's CLI are distinct paths.
    # Freeze the operator built by --list before launching any managed case.
    source = cargo_target_directory(os.environ.copy()) / "debug" / "cellar"
    digest = plan.digest(source)
    if prior is None:
        retained = directory / "cellar"
        shutil.copy2(source, retained)
        prior = {"path": retained.relative_to(ROOT).as_posix(), "sha256": digest}
    plan.require(prior["sha256"] == digest, "Managed operator changed between targets")
    plan.artifact(ROOT, prior)
    return prior


def execute(command, directory, index, operator=None):
    print(shlex.join(command), flush=True)
    output = directory / f"command-{index:03}.log"
    # Cargo writes its executable path and the fixtures write crash diagnostics
    # to stderr. Keep them out of libtest's unfinished "test NAME ... ok" line.
    # Retain both streams, including on failure, without parsing or editing either.
    with output.open("xb") as log, tempfile.TemporaryFile(dir=directory) as stdout:
        env = os.environ.copy()
        env.pop("CELLAR_RAFT_OPERATOR_CLI", None)
        if operator is not None:
            env["CELLAR_RAFT_OPERATOR_CLI"] = str(plan.artifact(ROOT, operator))
        try:
            result = subprocess.run(command, cwd=ROOT, env=env, stdout=stdout, stderr=log)
        finally:
            stdout.seek(0)
            log.write(b"\n")
            shutil.copyfileobj(stdout, log)
    plan.require(result.returncode == 0, f"Command exited {result.returncode}, retained output at {output}")
    return {"argv": command, "exit_code": result.returncode, "output": output.relative_to(ROOT).as_posix(),
            "sha256": plan.digest(output)}


def run(tasks, manifest, baseline, profiles, host, name):
    revision = clean_revision()
    plan.require(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,99}", name), "Expected one fresh run name")
    directory = plan.within(ROOT, f".cellar/cell-groups-evidence/{name}")
    directory.mkdir(parents=True, exist_ok=False)
    inputs = source_inputs(tasks, manifest, baseline, revision)
    environment = platform.platform() + " " + subprocess.check_output(
        ["cargo", "+" + manifest["toolchain"], "-V"], cwd=ROOT, text=True).strip()
    cache = {}
    operator = None
    for task in tasks:
        records = []
        binary = None
        target = task["test_target"]
        prefix = plan.test_command(task, manifest["toolchain"], host)
        for command in plan.commands_for(task, manifest, host):
            key = tuple(command)
            if key not in cache:
                managed_case = task["id"] in MANAGED and command[:len(prefix)] == prefix and binary is not None
                cache[key] = execute(command, directory, len(cache), operator if managed_case else None)
            item = cache[key]
            records.append(item)
            if command[:len(prefix)] == prefix:
                output = (ROOT / item["output"]).read_text()
                path = test_binary(output, target)
                if command == prefix + ["--list"]:
                    binary = directory / path.name
                    shutil.copy2(path, binary)
                    executable = plan.digest(binary)
                    if task["id"] in MANAGED:
                        operator = retain_operator(directory, operator)
                else:
                    plan.require(binary and plan.digest(path) == executable, f"Test executable changed for {target}")
                    plan.check_exact_pass(output, command[len(prefix)])
        plan.require(binary is not None and plan.digest(binary) == executable, f"Missing retained {target}")
        plan.require(clean_revision() == revision, "Source revision changed while recording")
        record = {"format": 1, "task_id": task["id"], "source_revision": revision,
                  "retained_test_binary": binary.relative_to(ROOT).as_posix(),
                  "executable_sha256": executable, "environment": environment, "source_inputs": inputs,
                  "commands": records, "limitations": "Scoped native checks only. No deployment or release evidence."}
        if task["id"] in MANAGED:
            record["retained_operator_cli"] = operator
        plan.check_evidence(task, record, manifest, baseline, profiles, plan.digest(plan.PACKAGE / "profiles.json"), ROOT)
        destination = directory / (task["id"] + "-record.json")
        destination.write_text(json.dumps(record, indent=2) + "\n")
        print("Verified", destination, flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--task", action="append", choices=sorted(NATIVE), help="repeatable, defaults to all native gates")
    parser.add_argument("--record", metavar="RUN", help="execute and retain in a new run directory, otherwise preview")
    args = parser.parse_args()
    manifest, baseline, profiles, _ = plan.load()
    tasks = selection(manifest, args.task)
    plan.preflight(baseline, ROOT)
    host = plan.read_host_package((ROOT / plan.HOST_MANIFEST).read_bytes())
    if args.record is None:
        for task in tasks:
            print(task["id"])
            for command in plan.commands_for(task, manifest, host):
                print(shlex.join(command))
        return
    run(tasks, manifest, baseline, profiles, host, args.record)


if __name__ == "__main__":
    try:
        main()
    except (plan.PlanError, OSError, subprocess.CalledProcessError) as error:
        sys.exit(str(error))
