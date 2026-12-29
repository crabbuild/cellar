#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Kill a repository owner and recover its activity through a second native node."""

import argparse
from contextlib import contextmanager
from pathlib import Path
import signal
import subprocess
import sys
import tempfile

EXAMPLES = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(EXAMPLES))
from smoke import Host, eventually, private_project, request


@contextmanager
def node(binary, root, name, bucket):
    directory = root / name
    directory.mkdir()
    log = directory / "node.log"
    with log.open("wb") as output:
        process = subprocess.Popen(
            [str(binary), "--listen", "127.0.0.1:0", "--internal-listen", "127.0.0.1:0"],
            stdout=output, stderr=output, env={
                "CELLULE_NATIVE_FLEET": "1",
                "CELLULE_BUCKET": "cellule-dev",
                "CELLULE_INTERNAL_DEV_STORE": str(bucket),
                "CELLULE_TEST_DATA_DIR": str(directory / "runtime"),
                "CELLULE_NODE": name,
                "CELLULE_TTL_MS": "2000",
                "CELLULE_DURABILITY": "bucket",
                "CELLULE_REBALANCE_INTERVAL_MS": "0",
                "CELLULE_READY_FLEET_GATE_MS": "0",
                "CELLULE_TOKIO_THREADS": "2",
                "CELLULE_SHUTDOWN_TOTAL_MS": "8000",
                "RUST_LOG": "warn",
            },
        )

        def read_origin():
            for line in log.read_text(errors="replace").splitlines():
                if line.startswith("cellule listening on "):
                    return "http://" + line.split()[3]
            assert process.poll() is None, log.read_text(errors="replace")
            return None

        try:
            yield process, eventually(read_origin, bool, timeout=40)
        except BaseException:
            print(log.read_text(errors="replace"), file=sys.stderr)
            raise
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    assert process.wait(timeout=20) == 0, log.read_text(errors="replace")
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=20)
                    raise


def exercise(cellule, binary, root):
    # The development supervisor stages the native deployment and initializes a
    # unique bucket. It stops before either test node has admitted a repository.
    project = private_project(EXAMPLES / "repository/project.json", root)
    seed = Host(cellule, project, root)
    try:
        seed.ready()
    finally:
        seed.stop()
    bucket, = (root / ".cellule").glob("*/objects.sqlite3")

    commands = "/repos/alpha/commands"
    activity = "/repos/alpha/activity"
    issue = {"id": "original", "command": {"type": "create_issue", "title": "Survives takeover"}}
    with node(binary, root, "owner", bucket) as (owner, first):
        assert request(first, commands, method="POST", data=issue) == {"number": 1}
        before = request(first, activity)
        assert before["next_after"] == 1
        assert before["events"][0]["command_id"] == "original"

        with node(binary, root, "successor", bucket) as (_, second):
            owner.kill()
            assert owner.wait(timeout=10) == -signal.SIGKILL

            def recovered_activity():
                try:
                    return request(second, activity)
                except (AssertionError, OSError):
                    # Routing can refuse until the predecessor's lease expires.
                    return None

            assert eventually(recovered_activity, lambda page: page == before, timeout=40) == before
            assert request(second, commands, method="POST", data=issue) == {"number": 1}
            pull = {"id": "after", "command": {
                "type": "open_pull_request", "title": "After takeover", "head": "topic", "base": "main",
            }}
            assert request(second, commands, method="POST", data=pull) == {"number": 2}
            assert request(second, activity + "?after=1") == {"events": [{
                "sequence": 2, "command_id": "after", "kind": "pull_request_opened", "result": {"number": 2},
            }], "next_after": 2, "has_more": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cellule", type=Path, required=True)
    parser.add_argument("--binary", type=Path, required=True)
    args = parser.parse_args()
    with tempfile.TemporaryDirectory(prefix="cellule-repository-recovery-") as temporary:
        exercise(args.cellule.resolve(), args.binary.resolve(), Path(temporary))
    print("PASS repository activity and command receipt survived owner kill and bucket recovery")


if __name__ == "__main__":
    main()
