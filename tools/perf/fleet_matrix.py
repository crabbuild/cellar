#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Freeze and run the local part of the Fleet deployment campaign."""

import argparse
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import sys
import time

from fleet_witness import require, save, sha

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]


def scenarios(group):
    for transport in ("http", "stream"):
        flags = ["--transport", transport]
        if group == "regression":
            yield "reset-" + transport, "command", [*flags, "--reset-cycles", "70"]
            yield "command-" + transport, "command", flags
            for i in range(3):
                yield f"cold-{transport}-{i}", "recovery", flags
        elif group == "controls":
            for mode in ("protected", "fleet", "bucket"):
                yield f"{mode}-{transport}", "campaign", [*flags, "--mode", mode, "--cells", "128"]
        elif group == "renewal":
            yield "renewal-" + transport, "lease", flags
        elif group == "tail":
            yield "tail-" + transport, "lease", [*flags, "--tail"]
        elif group == "expiry":
            yield "expiry-" + transport, "lease", [*flags, "--outage"]
        elif group == "canary":
            yield "canary-" + transport, "canary", flags
        elif group == "scale":
            yield "scale-" + transport, "campaign", [*flags, "--mode", "protected", "--cells", "10000"]
        elif group == "faults":
            yield "witness-" + transport, "witness", [
                *flags, "--decisions", "--burst", "4", "--scenario",
                "bucket", "fleet", "retained", "withheld", "survivor", "corrupt"]
            # A store that refuses the marker refuses the lease that carries it.
            # Each write then waits up to two seconds for a bundle, so only a
            # few of them fit into the ten seconds of the last lease.
            yield "unmarked-" + transport, "witness", [
                *flags, "--decisions", "--burst", "1", "--scenario", "marker"]
            for fault in ("stall", "marker", "peer", "stale"):
                yield f"{fault}-{transport}", "faults", [*flags, "--case", fault]
            for trigger in ("Rows", "Bytes", "Age"):
                yield f"{trigger}-{transport}", "limits", [*flags, "--trigger", trigger]
            yield "partition-" + transport, "limits", [*flags, "--trigger", "Rows", "--uncovered"]
            yield "fence-" + transport, "limits", [*flags, "--trigger", "Age", "--fence"]
            yield "placement-" + transport, "placement", flags
    if group == "controls":
        yield "daemon", "daemon", []
    if group == "faults":
        for case in ("admission", "pressure", "balance", "cost", "retirement"):
            yield case, case, []
        yield "weighted", "balance", ["--counts-only"]
        yield "retry", "cost", ["--transient"]
        yield "unsupported", "command", ["--unsupported"]


def freeze(binaries, groups):
    scripts = {Path(__file__).resolve(), HERE / "fleet_witness.py", HERE / "fleet_cost.py",
               HERE / "faults.py", HERE / "run.py", HERE.parent / "fleet_retire.py"}
    if set(groups) & {"canary", "renewal", "expiry", "tail"}:
        scripts.add(HERE / "fleet_campaign.py")
    scripts.update(HERE / f"fleet_{script}.py" for group in groups for _, script, _ in scenarios(group))
    revision = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=REPO, text=True).strip()
    return dict(version=1, scope="local", groups=groups, revision=revision, platform=platform.platform(),
                lock=sha(REPO / "Cargo.lock"), python=platform.python_version(),
                drivers={str(f.relative_to(REPO)): sha(f) for f in sorted(scripts)},
                binaries={name: sha(path) for name, path in binaries.items()})


def checksum_tree(root):
    return {str(p.relative_to(root)): sha(p) for p in sorted(root.rglob("*"))
            if p.is_file() and not p.is_symlink() and p != root / "sha256.json"}


def audit(root):
    manifest = json.loads((root / "manifest.json").read_text())
    require(checksum_tree(root) == json.loads((root / "sha256.json").read_text()), "changed evidence")
    names = [name for group in manifest["groups"] for name, _, _ in scenarios(group)]
    results = json.loads((root / "attempts.json").read_text())
    require(names and len(set(names)) == len(names) and [row["name"] for row in results] == names, "missing or reordered attempts")
    require(all(row["status"] == 0 for row in results), "failed local attempts retained")
    return len(results)


def run(root, groups, binaries):
    root.mkdir(mode=0o700)
    manifest = freeze(binaries, groups)
    save(root / "manifest.json", manifest)
    attempts = []
    for group in groups:
        for name, script, args in scenarios(group):
            binary = binaries["daemon" if script == "daemon" else "cells"]
            cmd = [sys.executable, str(HERE / f"fleet_{script}.py"), str(root / name),
                   "--binary", str(binary), *args]
            if script == "retirement":
                cmd.extend(["--dashboard", str(binaries["dashboard"]),
                            "--recovery-daemon", str(binaries["daemon"])])
            require(freeze(binaries, groups) == manifest, "campaign inputs changed")
            start = time.monotonic()
            print(f"Starting {name}", flush=True)
            with (root / (name + ".log")).open("xb") as log:
                status = subprocess.run(cmd, cwd=REPO, stdout=log, stderr=subprocess.STDOUT).returncode
            row = dict(name=name, status=status, seconds=round(time.monotonic()-start, 3))
            attempts.append(row)
            save(root / (name + ".attempt.json"), row)
            print(f"{name} exit={status}", flush=True)
    require(freeze(binaries, groups) == manifest, "campaign inputs changed")
    save(root / "attempts.json", attempts)
    save(root / "sha256.json", checksum_tree(root))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path)
    parser.add_argument("--binary", type=Path, default=Path("target/debug/cellule-perf-fault-cells"))
    parser.add_argument("--daemon", type=Path, default=Path("target/debug/cellule-native-counter"))
    parser.add_argument("--dashboard", type=Path, default=Path("target/debug/cellule-dashboard"))
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--audit", action="store_true")
    mode.add_argument("--groups", choices=("regression", "controls", "scale", "faults", "canary", "renewal", "expiry", "tail"), nargs="+")
    args = parser.parse_args()
    root = args.root.resolve()
    if not args.audit:
        os.umask(0o077)
        require(len(set(args.groups)) == len(args.groups), "duplicate group")
        binaries = dict(cells=args.binary.resolve(), rustfs=Path(shutil.which("rustfs") or "rustfs"))
        if set(args.groups) & {"controls", "faults"}:
            binaries["daemon"] = args.daemon.resolve()
        if "faults" in args.groups:
            binaries["dashboard"] = args.dashboard.resolve()
        run(root, args.groups, binaries)
    print(f"{audit(root)} local checks passed. Independent deployment qualification remains separate.")


if __name__ == "__main__":
    main()
