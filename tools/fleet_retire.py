#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Authenticated protected Fleet retirement and isolated local supervisor."""

import argparse
import contextlib
import fcntl
import http.client
import json
import os
from pathlib import Path
import re
import subprocess
import tempfile
import urllib.parse


def require(ok, message):
    if not ok:
        raise ValueError(message)


def durable(path, body):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as output:
        output.write(body)
        output.flush()
        os.fsync(output.fileno())
    os.replace(output.name, path)
    directory = os.open(path.parent, os.O_RDONLY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


@contextlib.contextmanager
def lock(root, disk):
    require(re.fullmatch("[a-f0-9]{32}", disk), "invalid disk ID")
    root.mkdir(mode=0o700, exist_ok=True)
    with (root / f"{disk}.lock").open("a+b") as handle:
        fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield handle


def supervise(root, data, command):
    """Single foreground child. The child also holds the lock if we die."""
    disk = (data / "fleet-disk").read_text().strip()
    with lock(root, disk) as handle:
        require(not (root / f"{disk}.excluded").exists(), "disk permanently excluded")
        result = root / f"{disk}.exit"
        durable(result, b"running")
        child = subprocess.Popen(command, pass_fds=(handle.fileno(),))
        code = child.wait()
        if code == 0:
            durable(result, b"joined")
        return code


def exclude(root, status):
    """Forward-only exclusion for an isolated launcher controlling all starts."""
    disk = status["disk"]
    require(status["step"] in ("Drained", "Excluded", "Removable"), "drain unconfirmed")
    require(not status["dependencies"], "inbound reservations remain")
    operation = status["retirement"]
    require(operation["generation"] == status["generation"] and operation["stop_receipt"],
            "missing generation-specific handoff")
    digest = operation["digest"]
    require(re.fullmatch("[a-f0-9]{64}", digest), "invalid operation digest")
    with lock(root, disk):
        path = root / f"{disk}.excluded"
        require((root / f"{disk}.exit").read_bytes() == b"joined", "no clean supervised exit")
        if path.exists():
            require(path.read_bytes() == digest.encode(), "another operation excluded this disk")
        else:
            durable(path, digest.encode())


def call(args):
    endpoint = urllib.parse.urlsplit(args.endpoint)
    require(endpoint.scheme == "https" or (endpoint.scheme == "http" and endpoint.hostname in
            ("localhost", "127.0.0.1", "::1")), "use HTTPS or loopback")
    client = http.client.HTTPSConnection if endpoint.scheme == "https" else http.client.HTTPConnection
    connection = client(endpoint.hostname, endpoint.port, timeout=60)
    body = dict(action="status" if args.action == "exclude" else args.action)
    if args.action in ("begin", "resume"):
        require(all([args.operation, args.disk, args.generation, args.revision]), "supply all request guards")
        body.update(operation_id=args.operation, disk=args.disk, generation=args.generation,
                    expected_revision=args.revision)
    fleet, node = (urllib.parse.quote(part, safe="") for part in (args.fleet, args.node))
    try:
        connection.request("POST", f"/api/v1/fleets/{fleet}/nodes/{node}/retirement",
                           json.dumps(body), {"Content-Type": "application/json",
                           "Authorization": "Bearer " + os.environ["CELLULE_DASHBOARD_TOKEN"]})
        response = connection.getresponse()
        data = json.loads(response.read(1 << 20))
        require(response.status == 200 and "error" not in data, data.get("error", response.status))
        require(data["node"] == args.node, "wrong target")
        return data
    finally:
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    sub = parser.add_subparsers(dest="action", required=True)
    run = sub.add_parser("run")
    run.add_argument("directory", type=Path)
    run.add_argument("data", type=Path)
    run.add_argument("command", nargs=argparse.REMAINDER)
    for name in ("inspect", "dry_run", "status", "begin", "resume", "exclude"):
        action = sub.add_parser(name)
        for flag in ("endpoint", "fleet", "node"):
            action.add_argument("--" + flag, required=True)
        if name in ("begin", "resume"):
            for flag in ("operation", "disk", "generation"):
                action.add_argument("--" + flag, required=True)
            action.add_argument("--revision", type=int, required=True)
        if name == "exclude":
            action.add_argument("--directory", type=Path, required=True)
    args = parser.parse_args()
    if args.action == "run":
        require(args.command, "foreground child required")
        return supervise(args.directory, args.data, args.command)
    status = call(args)
    if args.action == "exclude":
        exclude(args.directory, status)
    print(json.dumps(status, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
