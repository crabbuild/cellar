#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Run mixed-language facet crash and load checks on three loopback voters."""
import argparse
import concurrent.futures
import contextlib
import hashlib
import http.client
import json
import os
from pathlib import Path
import select
import signal
import subprocess
import tempfile
import time
from urllib.parse import urlsplit

import facet_containers
from facet_process import ROOT, SLOTS, until
from primitive_lab import Development, free_ports, probe_bucket, require

CASES = {"rust": ("python", "javascript"), "python": ("javascript", "rust"),
         "javascript": ("rust", "python")}


def build():
    command = ["cargo", "test", "--locked", "-p", "cellule-rpc-qualification",
               "--features", "full", "--test", "mixed_facets", "--no-run",
               "--message-format=json-render-diagnostics"]
    run = subprocess.run(command, cwd=ROOT, text=True, stdout=subprocess.PIPE, check=True)
    artifacts = [json.loads(line) for line in run.stdout.splitlines()]
    binary, = [Path(item["executable"]) for item in artifacts
               if item["reason"] == "compiler-artifact" and item["target"]["name"] == "mixed_facets"
               and item["executable"]]
    return binary.resolve(strict=True)


class Voter:
    """Lifecycle messages travel on private pipes, separate from HTTP ingress."""

    def __init__(self, binary, root, env, config, container=None):
        self.member = config["slot"] + 1
        self.request_times = []
        self.container = container
        if container is not None:
            self.process = container.process
            return
        self.process = subprocess.Popen([binary, "--facet-voter", json.dumps(config)], cwd=root,
                                        env=env, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                        start_new_session=True, text=True)

    def receive(self, timeout):
        output = self.process.stdout
        require(select.select([output], [], [], timeout)[0], f"voter {self.member} timed out")
        line = output.readline()
        require(line, f"voter {self.member} exited unexpectedly")
        return json.loads(line)

    def started(self):
        hello = self.receive(60)
        self.url = urlsplit(hello["url"])
        require(hello["member"] == self.member and self.url.hostname == "127.0.0.1"
                and self.url.port, "unexpected voter identity or address")

    def send(self, command):
        self.process.stdin.write(command + "\n")
        self.process.stdin.flush()

    def status(self):
        self.send("status")
        return self.receive(10)

    def diagnostic(self):
        status = self.status()
        self.send("refusals")
        status["refusals"] = self.receive(10)
        return status

    def crash(self):
        if self.container is not None:
            self.container.crash()
            return
        # The supervised Node interpreter belongs to this same process group.
        os.killpg(self.process.pid, signal.SIGKILL)
        require(self.process.wait(timeout=15) == -signal.SIGKILL, "unexpected voter exit")

    def close(self):
        if self.container is not None:
            # The owning ExitStack removes the container and its processes.
            if self.process.poll() is None:
                self.process.terminate()
                self.process.wait(timeout=15)
        elif self.process.poll() is None:
            with contextlib.suppress(ProcessLookupError):
                os.killpg(self.process.pid, signal.SIGKILL)
            self.process.wait(timeout=15)
        self.process.stdin.close()
        self.process.stdout.close()

    def call(self, name, method):
        started = time.monotonic()
        if self.container is not None:
            status, body = self.container.call(self.url.port, method, name)
        else:
            status, body = self.http(name, method)
        elapsed_ms = round(1000 * (time.monotonic() - started))
        self.request_times.append(elapsed_ms)
        require(status == 200, f"{method} {name}: HTTP {status} after {elapsed_ms} ms {body[:1024]!r}")
        return json.loads(body)

    def http(self, name, method):
        connection = http.client.HTTPConnection(self.url.hostname, self.url.port, timeout=20)
        try:
            connection.request(method, "/" + name, body=b"")
            response = connection.getresponse()
            return response.status, response.read()
        finally:
            connection.close()


def diagnose(voters):
    # A diagnostic failure must not hide the first failed request.
    for voter in voters:
        with contextlib.suppress(Exception):
            print(f"Voter {voter.member}: {voter.diagnostic()}", flush=True)


def leader(voters):
    def elected():
        for voter in voters:
            status = voter.status()
            if status["ready"] and status["leader"] == voter.member:
                return voter
        return None
    current = until(elected, "a ready leader")
    # Let the baseline archive catch up to the election barrier. This is a
    # readiness observation only. Each mutation still needs its own proof.

    def baseline():
        status = current.status()
        if (status["ready"] and status["leader"] == current.member and
                status["applied_term"] == status["term"] and
                (status["archive"]["published"] or 0) >= status["committed"]):
            return status
        return None

    status = until(baseline, "baseline archive through the election barrier")
    caught_up(voters, current)
    print(f"Leader {current.member}: {status}", flush=True)
    return current


def caught_up(voters, current):
    position = current.status()["committed"]
    until(lambda: position if all(v.status()["applied"] >= position for v in voters) else None,
          f"all voters to apply index {position}")
    return position


def archive_drained(voters, position):
    """Observe each voter's verified head after load, independent of Raft apply."""
    def reached():
        for voter in voters:
            archive = voter.status()["archive"]
            require(archive and not archive["stopped"], "archive controller unavailable")
            if (archive["published"] or 0) < position:
                return None
        return True

    until(reached, f"all voters to observe archive through {position}")


def seed(voter, name, pair):
    result = voter.call(name, "POST")
    require(len(result) == 3 and result[:2] == list(pair) and type(result[2]) is int,
            f"unexpected nested Fetch result {result}")
    return result[2]


def delivered(voter, name, pair, due):
    deadline = time.monotonic() + 20
    # Each GET is also a replicated command. Avoid competing with delivery
    # until one second after the scheduled time.
    time.sleep(max(0, due / 1000 + 1 - time.time()))
    while True:
        state = voter.call(name, "GET")
        require(time.monotonic() < deadline, f"alarm result deadline exceeded on {name}")
        if state == [pair[1], 41, pair[1], False]:
            return int(time.time() * 1000) - due
        require(state == [pair[1], 41, None, True], f"unexpected alarm state {state}")
        time.sleep(2)


def reverse(voter, name, pair):
    require(voter.call(name, "PUT") == [pair[0], 41, pair[1], False],
            f"reverse upgrade lost state on {name}")


def load(voter, pair, rounds, parallel):
    def cycle(name):
        due = seed(voter, name, pair)
        delay = delivered(voter, name, pair, due)
        reverse(voter, name, pair)
        return delay

    with concurrent.futures.ThreadPoolExecutor(max_workers=parallel) as pool:
        # Submit only one batch at a time. No new writes after a failed batch.
        delays = []
        for batch in range(rounds):
            names = [f"load-{batch}-{slot}" for slot in range(parallel)]
            delays.extend(pool.map(cycle, names))
        return delays


@contextlib.contextmanager
def docker_rustfs(credentials):
    """Keep the S3 disk off the voters' filesystem on a local Docker VM."""
    from primitive_docker import RUSTFS_IMAGE

    port, = free_ports(1)
    endpoint = f"http://127.0.0.1:{port}"
    env = dict(os.environ, RUSTFS_ACCESS_KEY=credentials["access"],
               RUSTFS_SECRET_KEY=credentials["secret"])
    container = subprocess.check_output([
        "docker", "run", "--detach", "--rm", "--publish", f"127.0.0.1:{port}:9000",
        "--env", "RUSTFS_ACCESS_KEY", "--env", "RUSTFS_SECRET_KEY",
        "--env", "RUSTFS_CONSOLE_ENABLE=false", "--env", "RUSTFS_OBS_LOGGER_LEVEL=error",
        "--mount", "type=volume,destination=/data", RUSTFS_IMAGE, "/data",
    ], env=env, text=True).strip()
    try:
        yield dict(endpoint=endpoint, bucket=probe_bucket(endpoint, credentials), prefix="run",
                   container=container)
        running = subprocess.check_output(
            ["docker", "inspect", "--format", "{{.State.Running}}", container], text=True)
        require(running.strip() == "true", "RustFS exited")
    except BaseException as failure:
        # An exited --rm container can already be gone. Preserve the original
        # command outcome even if the cleanup request fails.
        try:
            subprocess.run(["docker", "stop", container], check=True, stdout=subprocess.DEVNULL)
        except (OSError, subprocess.SubprocessError) as error:
            failure.add_note(f"RustFS cleanup failed: {error}")
        raise
    else:
        subprocess.run(["docker", "stop", container], check=True, stdout=subprocess.DEVNULL)


def exercise(binary, root, backend, parent, rounds, parallel, operation_ms, profile=None,
             trace_archive=False, docker_store=False, image=None, background_ms=None):
    pair = CASES[parent]
    lab = Development(root / "store", {}, "rustfs", "development", {})
    with contextlib.ExitStack() as cleanup:
        docker_store = docker_store or image is not None
        cleanup.callback(lab.stop)
        store = (cleanup.enter_context(docker_rustfs(lab.secrets))
                 if docker_store else lab.start_rustfs())
        disks = facet_containers.disks(cleanup) if image else None
        env = {key: os.environ[key] for key in ("PATH", "HOME", "CELLULE_TEST_NODE_EXECUTABLE")
               if key in os.environ}
        if trace_archive:
            env["CELLULE_FACET_TRACE"] = "1"
        env.update(AWS_ACCESS_KEY_ID=lab.secrets["access"], AWS_SECRET_ACCESS_KEY=lab.secrets["secret"],
                   AWS_EC2_METADATA_DISABLED="true", CELLULE_CELL_GROUPS_RUSTFS_ENDPOINT=store["endpoint"],
                   CELLULE_CELL_GROUPS_RUSTFS_BUCKET=store["bucket"],
                   CELLULE_CELL_GROUPS_RUSTFS_PREFIX=store["prefix"], TMPDIR=str(root))

        def launch(resume):
            # The private container namespace has only RustFS on port 9000.
            first = 21000 if resume else 20000
            ports = list(range(first, first + 9)) if image else free_ports(9)
            peers = [ports[3*i:3*i+3] for i in SLOTS]
            voters = []
            for slot in SLOTS:
                config = dict(slot=slot, root=str(root), ports=peers, backend=backend,
                              parent=parent, resume=resume, operation_ms=operation_ms)
                if profile:
                    config["profile"] = profile
                if background_ms is not None:
                    config["background_ms"] = background_ms
                container = (facet_containers.Container(cleanup, image, store["container"],
                                                        disks[slot], env, config) if image else None)
                voter = Voter(binary, root, env, config, container)
                cleanup.callback(voter.close)
                voters.append(voter)
                if not resume and slot == 0:
                    voter.started()  # Provision exactly once before peers open the catalog.
            for voter in voters if resume else voters[1:]:
                voter.started()
            return voters

        voters = launch(False)
        try:
            original = leader(voters)
            due = seed(original, "crash", pair)
            original.crash()
            margin = due - int(time.time() * 1000)
            require(margin > 0, "leader survived until the alarm was due")
            voters.remove(original)
            successor = leader(voters)
            observed = delivered(successor, "crash", pair, due)
            committed = caught_up(voters, successor)
            for voter in voters:
                voter.crash()

            voters = launch(True)
            restarted = leader(voters)
            require(caught_up(voters, restarted) >= committed, "committed index regressed")
            require(restarted.call("crash", "GET") == [pair[1], 41, pair[1], False],
                    "restarted group lost the replacement's alarm result")
            reverse(restarted, "crash", pair)
            started = time.monotonic()
            delays = load(restarted, pair, rounds, parallel)
            load_ms = round((time.monotonic() - started) * 1000)
            final = caught_up(voters, restarted)
            archive_drained(voters, final)
            reports = [voter.diagnostic() for voter in voters]
        except Exception:
            # Include the successor and restart checks, where an HTTP error
            # can precede load. Never reissue a command for diagnostics.
            diagnose(voters)
            raise
        for voter in voters:
            voter.send("stop")
        for voter in voters:
            require(voter.process.wait(timeout=60) == 0, "incomplete voter shutdown")
        if not docker_store:
            require(lab.store.poll() is None, "RustFS exited")
        times = original.request_times + successor.request_times + restarted.request_times
        return dict(store="docker" if docker_store else "native", voter_image=image,
                    load_ms=load_ms, final_index=final, background_ms=background_ms,
                    archive_attempts=[report["archive"]["attempts"] for report in reports],
                    profile=profile or ("s3" if backend == "node" else "quorum"),
                    operation_ms=operation_ms, max_request_ms=max(times), requests=len(times),
                    over_5s=sum(t > 5000 for t in times), backend=backend, parent=parent, first=pair[0], replacement=pair[1],
                    killed=original.member, successor=successor.member, restarted=restarted.member,
                    killed_before_due_ms=margin, observed_after_due_ms=observed,
                    parallel=parallel, load_cycles=len(delays), max_load_observed_ms=max(delays, default=None),
                    post_restart_refusals=[report["refusals"] for report in reports])


def require_clean(result):
    """Qualify the observed latency and admission counters, even on HTTP 200."""
    require(result["over_5s"] == 0, "one or more requests exceeded five seconds")
    snapshots = result["post_restart_refusals"]
    require(len(snapshots) == len(SLOTS), "missing voter diagnostics")
    for member, snapshot in enumerate(snapshots, 1):
        require(snapshot["available"], f"voter {member} performance counters unavailable")
        require(not snapshot["counts"], f"voter {member} reported post-restart refusals")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scratch", type=Path, required=True)
    parser.add_argument("--backend", choices=("node", "v8"))
    parser.add_argument("--profile", choices=("s3", "quorum"),
                        help="force extents/S3 or materialized/quorum for either JavaScript backend")
    parser.add_argument("--require-clean", action="store_true",
                        help="fail on HTTP times over 5 s or missing/nonzero post-restart refusal counters")
    parser.add_argument("--trace-archive", action="store_true",
                        help="write archive stages and store operation timings to stderr")
    parser.add_argument("--docker-store", action="store_true",
                        help="run RustFS on a dedicated volume in a local Docker VM")
    parser.add_argument("--voter-image", help="run all voters and RustFS in Docker using this local voter image")
    parser.add_argument("--background-ms", type=int,
                        help="quiet archive interval in ms (10–60000, default uses host settings)")
    parser.add_argument("--parent", choices=CASES)
    parser.add_argument("--operation-ms", type=int, default=5000,
                        help="per-operation budget in ms (5000–20000, default 5000)")
    parser.add_argument("--rounds", type=int, default=2)
    parser.add_argument("--parallel", type=int, default=2)
    args = parser.parse_args()
    if args.background_ms is not None and not 10 <= args.background_ms <= 60000:
        parser.error("background-ms must be between 10 and 60000")
    if not 5000 <= args.operation_ms <= 20000:
        parser.error("operation-ms must be between 5000 and 20000")
    if not (1 <= args.parallel <= 4 and 0 <= args.rounds * args.parallel <= 63):
        parser.error("choose 1–4 concurrent clients and 0–63 additional cells per group")
    os.umask(0o077)
    image = facet_containers.image_id(args.voter_image) if args.voter_image else None
    binary = None if image else build()
    if binary:
        with binary.open("rb") as stream:
            print(json.dumps(dict(binary_sha256=hashlib.file_digest(stream, "sha256").hexdigest())), flush=True)
    for backend in [args.backend] if args.backend else ["v8", "node"]:
        for parent in [args.parent] if args.parent else CASES:
            print(f"Starting {backend} with {parent} parent", flush=True)
            with tempfile.TemporaryDirectory(dir=args.scratch.resolve()) as root:
                result = exercise(binary, Path(root), backend, parent, args.rounds, args.parallel,
                                  args.operation_ms, args.profile, args.trace_archive, args.docker_store,
                                  image, args.background_ms)
                print(json.dumps(result), flush=True)
                if args.require_clean:
                    require_clean(result)


if __name__ == "__main__":
    main()
