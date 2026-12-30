#!/usr/bin/env python3
# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Disposable local Fleet proof and recovery cuts using native processes and RustFS."""

import argparse
import base64
import hashlib
import io
import http.client
import http.server
import json
import math
import os
import platform
import re
from pathlib import Path
import secrets
import signal
import socket
import sys
import struct
import subprocess
import threading
import time
import urllib.error
import urllib.parse
import xml.etree.ElementTree as ET

from faults import Ledger, LostResponse, validate_snapshot
from run import create_bucket, request, shutdown_proof, store_request, validate_shutdown


def require(condition, reason):
    if not condition:
        raise RuntimeError(reason)


def save(path, value):
    with path.open("x") as stream:
        json.dump(value, stream, indent=2)
        stream.write("\n")
        stream.flush()
        os.fsync(stream.fileno())


def wait(label, probe, timeout=45):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            result = probe()
            if result:
                return result
        except (OSError, http.client.HTTPException):
            pass
        time.sleep(.15)
    raise RuntimeError(f"timeout waiting for {label}")


def address():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return "127.0.0.1:%d" % sock.getsockname()[1]


def replica(key):
    return key.startswith("log/") or (key.startswith("cells/") and "/ltx/" in key)


class StoreProxy(http.server.BaseHTTPRequestHandler):
    """Forward signed requests unmodified, except for selected data uploads."""

    def exchange(self, key, data):
        conn = http.client.HTTPConnection(self.server.backend, timeout=15)
        try:
            conn.request(self.command, self.path, data, dict(self.headers))
            result = conn.getresponse()
            return result, result.read()
        finally:
            conn.close()

    def forward(self):
        path = urllib.parse.unquote(urllib.parse.urlsplit(self.path).path)
        key = path.lstrip("/").partition("/")[2]
        deny = self.command == "PUT" and replica(key) and (
            self.server.hold or (self.server.cells_only and key.startswith("cells/")))
        size = int(self.headers.get("Content-Length", "0"))
        if self.headers.get("Transfer-Encoding") or not 0 <= size <= 16 << 20:
            self.send_error(400)
            return
        data = self.rfile.read(size)
        late_renewal = False
        if self.command == "PUT" and key == "nodes/node1.json" and self.server.pause_renewal:
            log = json.loads(data).get("log") or {}
            if log.get("state") == "open" and log.get("may_have_fleet_acks"):
                late_renewal = True
                self.server.renewal_entered.set()
                if not self.server.release_renewal.wait(60):
                    deny = True
        if (self.command == "PUT" and key.startswith("cells/") and replica(key)
                and self.server.pause_upload):
            self.server.upload_entered.set()
            if not self.server.release_upload.wait(35):
                deny = True
        if self.command == "PUT" and key == "nodes/node1.json" and self.server.refuse_marker:
            log = json.loads(data).get("log") or {}
            if log.get("may_have_fleet_acks") is True:
                deny = True
                # Make the direct path available only after the marker is refused.
                self.server.hold = False
        if self.command == "PUT" and "/bundle/" in key and self.server.pause_bundle:
            self.server.bundle_entered.set()
            if not self.server.release_bundle.wait(60):
                deny = True
            deny |= self.server.discard_bundle
        if self.server.blackout:
            deny = True
        if not key and self.command == "GET" and self.server.delay_list_ms:
            time.sleep(self.server.delay_list_ms / 1000)
        if deny:
            status, headers, body = 403, [], b""
        else:
            result, body = self.exchange(key, data)
            status, headers = result.status, result.getheaders()
        if self.server.reject_after_upload and self.command == "PUT" and "/ltx/" in key and status == 200:
            self.server.reject_after_upload = False
            self.server.reject_owner = True
        if self.server.reject_owner and self.command == "GET" and key.endswith("/own.json"):
            self.server.reject_owner = False
            self.server.owner_refused = True
            status, headers, body = 403, [], b""
        if self.command == "GET" and key == self.server.transient_read:
            self.server.transient_read = None
            status, headers, body = 503, [], b""
        if (self.server.drop_command_binding and self.command == "PUT"
                and key.startswith("fleet/commands/") and status == 200):
            # Storage committed the intent. Hide the reply from its writer.
            self.server.drop_command_binding = False
            self.server.binding_lost = True
            status, headers, body = 503, [], b""
        if self.server.recovery_trace is not None and status == 200:
            if self.command == "PUT" and key == "nodes/node1.json":
                state = (json.loads(data).get("log") or {}).get("state")
                if state in ("recovering", "sealed"):
                    self.server.recovery_trace.append((state, time.monotonic()))
            if self.command == "GET" and not key:
                query = urllib.parse.parse_qs(urllib.parse.urlsplit(self.path).query)
                prefix = query.get("prefix", [""])[0]
                if prefix.startswith("cells/") and "/ltx/" in prefix:
                    self.server.recovery_trace.append(("coverage", time.monotonic()))
        if late_renewal:
            self.server.renewal_result = status
        if self.command == "PUT" and "/recovered/" in key and status == 200 and self.server.pause_checkpoint:
            self.server.committed_checkpoint = key
            self.server.release_checkpoint.wait(30)
        if self.command == "GET" and key in self.server.pressure and status == 200:
            # Change only advisory receiver measurements on the way to the
            # reader. Never change a guard, binding or eligibility field.
            wire = json.loads(body)
            wire["load"]["follower_pressure"] = self.server.pressure[key]
            if self.server.counts_only:
                wire["load"].pop("owner_load", None)
            headers = [(name, value) for name, value in headers
                       if not name.lower().startswith(("x-amz-checksum", "content-md5"))]
            body = json.dumps(wire).encode()
        if self.command == "GET" and key == self.server.stale_sample and status == 200:
            # Alter only the sampled timestamp in the returned observation.
            # Do not mutate the signed PUT, lease expiry, disk or log epoch.
            wire = json.loads(body)
            wire["load"]["sampled_ms"] = 1
            body = json.dumps(wire, separators=(",", ":")).encode()
            headers = [(name, value) for name, value in headers
                       if not name.lower().startswith(("x-amz-checksum", "content-md5"))]
            self.server.stale_reads += 1
        if self.server.meter is not None:
            self.server.meter(self.command, self.path, key, status, len(data), len(body))
        if self.server.events is not None:
            self.server.events.append(dict(method=self.command, key=key, denied=deny, status=status))
        self.send_response_only(status)
        for name, value in headers:
            if name.lower() not in ("connection", "transfer-encoding", "content-length"):
                self.send_header(name, value)
        self.send_header("Content-Length", result.getheader("Content-Length", "0")
                         if self.command == "HEAD" and not deny else str(len(body)))
        self.end_headers()
        try:
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            # An intentionally killed node cannot consume a late response.
            self.close_connection = True

    do_GET = do_HEAD = do_PUT = do_DELETE = do_POST = forward

    def log_message(self, *_):
        pass


class Lab:
    def __init__(self, root, binary, mode, transport, *, handler=StoreProxy):
        self.transport = transport
        root.mkdir()
        self.root, self.binary, self.mode = root, binary, mode
        self.nodes, self.ports = {}, {}
        self.supervised = set()
        self.bucket = "witness-" + secrets.token_hex(6)
        self.access, self.secret = secrets.token_hex(10), secrets.token_hex(32)
        self.peer = base64.b64encode(secrets.token_bytes(32)).decode()
        self.backend = address()
        self.endpoint = "http://" + self.backend
        self.proxy = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
        # Join in-flight proxy requests before shutting down the backing
        # store, including requests abandoned by a killed process.
        self.proxy.daemon_threads = False
        self.proxy.backend, self.proxy.events, self.proxy.hold = self.backend, [], False
        self.proxy.pause_bundle = self.proxy.discard_bundle = False
        self.proxy.pause_upload = self.proxy.pause_renewal = False
        self.proxy.release_upload = threading.Event()
        self.proxy.upload_entered = threading.Event()
        self.proxy.renewal_entered = threading.Event()
        self.proxy.release_renewal = threading.Event()
        self.proxy.renewal_result = None
        self.proxy.pause_checkpoint = False
        self.proxy.committed_checkpoint = None
        self.proxy.release_checkpoint = threading.Event()
        self.proxy.bundle_entered = threading.Event()
        self.proxy.release_bundle = threading.Event()
        self.proxy.stale_sample, self.proxy.stale_reads = None, 0
        self.proxy.pressure = {}
        self.proxy.counts_only = False
        self.proxy.reject_after_upload = self.proxy.reject_owner = self.proxy.owner_refused = False
        self.proxy.transient_read = None
        self.proxy.drop_command_binding = False
        self.proxy.binding_lost = False
        self.proxy.meter = None
        self.proxy.delay_list_ms = 0
        self.proxy.recovery_trace = None
        self.proxy.blackout = False
        self.proxy.cells_only = False
        self.proxy.refuse_marker = False
        self.thread = threading.Thread(target=self.proxy.serve_forever)
        self.store = None

    def start(self):
        self.thread.start()
        data = self.root / "store"
        data.mkdir()
        env = dict(PATH=os.environ["PATH"], RUSTFS_ACCESS_KEY=self.access,
                   RUSTFS_SECRET_KEY=self.secret, RUSTFS_CONSOLE_ENABLE="false",
                   RUSTFS_OBS_LOGGER_LEVEL="error")
        self.store = subprocess.Popen(["rustfs", "server", "--address", self.backend, str(data)],
                                      env=env, cwd=self.root, stdout=subprocess.DEVNULL, stderr=subprocess.STDOUT)
        wait("RustFS", lambda: create_bucket(self.endpoint, self.bucket, self.access, self.secret) == 200)

    def get(self, key=""):
        name = self.bucket + ("/" + key if key else "")
        with store_request(self.endpoint, name, self.access, self.secret) as response:
            return response.read()

    def coverage(self):
        listing = ET.fromstring(self.get())
        require(listing.findtext("{*}IsTruncated") == "false", "truncated inventory")
        return {key: hashlib.sha256(self.get(key)).hexdigest()
                for row in listing.findall("{*}Contents")
                if replica(key := row.findtext("{*}Key"))}

    def lease(self, node="node1"):
        return json.loads(self.get(f"nodes/{node}.json"))

    def launch(self, node, fresh=False, policy=None, advertise=None, supervisor=None, rebalance=False):
        if node not in self.ports:
            self.ports[node] = address(), address()
        public, internal = self.ports[node]
        env = dict(PATH=os.environ["PATH"], CELLULE_PERF_DATA_DIR=str(self.root / (node + ("-fresh" if fresh else ""))),
                   CELLULE_PERF_NODE=node, CELLULE_PERF_PEER_KEY=self.peer, CELLULE_PERF_THREADS="2",
                   CELLULE_PERF_DURABILITY=self.mode, CELLULE_PERF_LOG_LEVEL="warn",
                   CELLULE_PERF_LOG_TRANSPORT=self.transport,
                   AWS_ACCESS_KEY_ID=self.access, AWS_SECRET_ACCESS_KEY=self.secret)
        if rebalance:
            env["CELLULE_PERF_REBALANCE"] = "true"
            env["CELLULE_PERF_LOG_LEVEL"] = "info"
        if policy is not None:
            path = Path(env["CELLULE_PERF_DATA_DIR"])
            token = path / "fleet-disk"
            if path.exists():
                require(token.read_text() == policy["nodes"][node]["disk"], "reused disk identity changed")
            else:
                path.mkdir()
                token.write_text(policy["nodes"][node]["disk"])
            env["CELLULE_PERF_FLEET_POLICY"] = json.dumps(policy)
        command = [self.binary, "--bucket", self.bucket, "--endpoint", f"http://127.0.0.1:{self.proxy.server_port}",
                   "--region", "us-east-1", "--listen", public, "--internal-listen", internal, "--advertise", advertise or internal]
        if supervisor:
            command = [sys.executable, Path(__file__).resolve().parents[1] / "fleet_retire.py",
                       "run", supervisor, env["CELLULE_PERF_DATA_DIR"], *command]
        with (self.root / (node + ".log")).open("ab") as log:
            self.nodes[node] = subprocess.Popen(command, env=env, cwd=self.root, stdout=log,
                                                start_new_session=bool(supervisor), stderr=subprocess.STDOUT)
        if supervisor:
            self.supervised.add(self.nodes[node])

    def ready(self, node):
        def probe():
            require(self.nodes[node].poll() is None, f"{node} exited during startup")
            return request("http://" + self.ports[node][0] + "/.well-known/cellule/health", timeout=1) or True
        wait(node, probe, 90)

    def kill(self, node):
        proc = self.nodes.pop(node)
        proc.kill()
        require(proc.wait(timeout=10) == -9, f"{node} did not die at the fault cut")

    def close(self):
        self.proxy.release_upload.set()
        self.proxy.release_renewal.set()
        self.proxy.release_checkpoint.set()
        self.proxy.release_bundle.set()
        for proc in self.nodes.values():
            if proc is not None:
                if proc in self.supervised and proc.poll() is None:
                    try:
                        os.killpg(proc.pid, signal.SIGKILL)
                    except ProcessLookupError:
                        pass
                proc.kill()
                proc.wait()
        self.proxy.shutdown()
        self.thread.join()
        self.proxy.server_close()
        if self.store is not None:
            self.store.kill()
            self.store.wait()

    def state(self):
        return json.loads(request("http://" + self.ports["node1"][1] + "/state"))

    def url(self):
        return "http://" + self.ports["node1"][0] + "/cells/0000"


SCENARIOS = ("bucket", "fleet", "retained", "withheld", "survivor", "corrupt")
HELD = ("retained", "withheld", "survivor")


def operations_from_journal(path):
    rows = iter(json.loads(line) for line in path.read_text().splitlines())
    plan = next(rows, {})
    require(plan.get("event") == "plan", "missing operation plan")
    operations = plan["operations"]
    require(len(operations) >= 3 and len({op["operation_id"] for op in operations}) == len(operations),
            "invalid operation set")
    for index, op in enumerate(operations):
        phase = ("warm", "lost-response")[index] if index < 2 else "burst"
        require(op["phase"] == phase and op["cell"] == 0 and op["attempts"] == 0
                and op["sha256"] == hashlib.sha256(op["payload"].encode()).hexdigest()
                and not any(op[k] for k in ("ack", "upstream_ack", "observed")), "invalid issued operation")
        lost = phase == "lost-response"
        events = ["attempt", "upstream_ack_response_dropped", "ambiguous"] if lost else ["attempt", "ack"]
        for name in events:
            row = next(rows, {})
            require(row.get("event") == name and row["operation_id"] == op["operation_id"],
                    "missing or reordered original receipt")
            if name in ("ack", "upstream_ack_response_dropped"):
                receipt = row.get("receipt")
                require(isinstance(receipt, dict) and receipt.get("sha256") == op["sha256"]
                        and type(receipt.get("ordinal")) is int and receipt["ordinal"] == index + 1,
                        "missing or invalid original receipt")
            if name == "attempt":
                require(row["attempt"] == 1, "unexpected replay")
                op["attempts"] = 1
            elif name == "ack":
                require(row["node"] == "node1", "unexpected owner")
                op["ack"] = row["receipt"]
            elif name == "upstream_ack_response_dropped":
                op["upstream_ack"] = row["receipt"]
    require(next(rows, None) is None, "unexpected client event before reconciliation")
    return operations


def disk_identity(path):
    stat = path.stat()
    return dict(device=stat.st_dev, inode=stat.st_ino)


def read_batch(raw):
    """Decode the bounded CLB1/CLE1 fixture and verify the disk checksum."""
    require(72 <= len(raw) <= 16 << 20 and hashlib.sha256(raw[:-32]).digest() == raw[-32:],
            "invalid follower checksum")
    payload = io.BytesIO(raw[:-32])

    def take(length):
        data = payload.read(length)
        require(len(data) == length, "short follower entry")
        return data

    def unpack(fmt):
        return struct.unpack(fmt, take(struct.calcsize(fmt)))

    magic, epoch, base, end, sealed, count = unpack("<4sQQQQI")
    require(magic == b"CLB1" and 1 <= count <= 4096 and base <= end - count and not sealed,
            "invalid follower header")
    rows = []
    for seq in range(end - count + 1, end + 1):
        magic, position, length = unpack("<4sQH")
        require(magic == b"CLE1" and position == seq, "invalid follower range")
        cell = take(length).decode()
        cell_epoch, txid, size = unpack("<QQI")
        rows.append(dict(seq=seq, cell=cell, epoch=cell_epoch, txid=txid,
                         sha256=hashlib.sha256(take(size)).hexdigest()))
    require(not payload.read(1), "trailing follower bytes")
    return epoch, rows


BLOCK = 4096
JOURNAL_LIMIT = 1 << 20
# The first copy of the records, the ends, the mark for the other file, the second copy.
JOURNAL_PARTS = (JOURNAL_LIMIT, JOURNAL_LIMIT + BLOCK, BLOCK, JOURNAL_LIMIT)
JOURNAL_NAMES = ("redo-a.log", "redo-b.log")
JOURNAL_FILES = {"state.json": 4096} | dict.fromkeys(JOURNAL_NAMES, sum(JOURNAL_PARTS))


def blank(size):
    return bytes([0xf5]) * size


def read_journal(root, leader, node, epoch, checkpoint):
    """Check a quiescent held-upload cut. Both copies and every end must agree.

    Only the end of the last record can still be missing, until a pause publishes it.
    """
    def bounded(name):
        path = root / name
        require(path.is_file() and path.stat().st_size <= JOURNAL_FILES[name], "missing or oversized journal file")
        return path.read_bytes()

    anchor = bounded("state.json")
    record = json.loads(anchor)
    state = record["state"]
    require(record["format"] == 1 and record["leader"] == leader and record["node"] == node
            and state == dict(fragment_epoch=epoch, base=0, end=checkpoint, sealed_to=0),
            "foreign follower checkpoint")
    digest = hashlib.sha256(b"cellule-follower-state\0" + struct.pack("<I", 1))
    for identity in (leader.encode(), node.encode()):
        digest.update(struct.pack("<I", len(identity)) + identity)
    digest.update(struct.pack("<4Q", epoch, 0, checkpoint, 0))
    start = record.get("journal")
    if start:
        chain = bytes(start["chain"])
        digest.update(b"chained-journal-1" + bytes([start["file"]]) + chain)
    require(digest.hexdigest() == record["checksum"], "invalid follower checkpoint checksum")
    if not start:
        require(not any((root / name).exists() for name in JOURNAL_NAMES), "unexpected journal at inactive cut")
        return []

    rows = []
    for name in (JOURNAL_NAMES[start["file"]], JOURNAL_NAMES[1 - start["file"]]):
        image = io.BytesIO(bounded(name))
        first, ends, mark, second = map(image.read, JOURNAL_PARTS)
        require(len(second) == JOURNAL_LIMIT and first == second, "inconsistent journal copies")
        ready = hashlib.sha256(b"next-file-ready-1" + chain).digest().ljust(BLOCK, blank(1))
        offset = 0
        while True:
            stamp = struct.pack("<QQ", checkpoint + len(rows), epoch) + chain
            stamp = (stamp + hashlib.sha256(stamp).digest()).ljust(BLOCK, blank(1))
            if offset == JOURNAL_LIMIT or first[offset] == 0xf5:
                break
            magic, size = struct.unpack_from("<4sI", first, offset)
            end = offset + 8 + size
            require(magic == b"CLJ1" and size + 41 <= JOURNAL_LIMIT // 4 and end + 33 <= len(first),
                    "invalid journal framing")
            body = first[offset + 8:end]
            chain = hashlib.sha256(chain + struct.pack("<Q", offset) + body).digest()
            require(first[end:end + 33] == chain + bytes([0xa5]), "invalid journal chain")
            term, batch = read_batch(body)
            require(term == epoch and batch[0]["seq"] == checkpoint + len(rows) + 1, "journal gap")
            rows.extend(batch)
            following = (end + 33 + BLOCK - 1) // BLOCK * BLOCK
            require(ends[offset:following] == stamp.ljust(following - offset, blank(1)),
                    "invalid journal publication")
            offset = following
        require(first[offset:] == blank(JOURNAL_LIMIT - offset)
                and ends[offset:offset + BLOCK] in (blank(BLOCK), stamp)
                and ends[offset + BLOCK:] == blank(JOURNAL_LIMIT - offset), "unaccounted journal suffix")
        require(mark in (blank(BLOCK), ready), "invalid journal mark")
        if mark != ready:
            break
    return rows


def archive(lab, node, lease):
    session = Path("peerlog/node1") / lease["lineage"] / lease["generation"]
    disk = lab.root / node
    target = lab.root / "archive" / node / session
    target.mkdir(parents=True)
    for path in (disk / session).glob("*.batch"):
        require(path.stat().st_size <= 16 << 20, "oversize test batch")
        (target / path.name).write_bytes(path.read_bytes())
    for name, limit in JOURNAL_FILES.items():
        path = disk / session / name
        if path.exists():
            require(path.stat().st_size <= limit, "oversize follower journal")
            (target / name).write_bytes(path.read_bytes())
    return dict(identity=disk_identity(disk), session=str(session), lineage=lab.lease(node)["lineage"])


def check_cut(case, cut, count):
    require(case in SCENARIOS or case == "marker", "unsupported failure cut")
    lease = cut["lease"]
    require(lease["node"] == "node1" and cut["original"]["node"] == "node1", "wrong owner")
    require(re.fullmatch("[0-9a-f]{32}", lease["lineage"]) and re.fullmatch("[0-9a-f]{64}", lease["generation"]),
            "invalid session identity")
    source = "bucket" if case in ("bucket", "marker") else "fleet"
    for key in ("started", "fleet", "bucket", "errors"):
        before, after = cut["before"][key], cut["after"][key]
        require(type(before) is int and type(after) is int and 0 <= before <= after, "invalid adapter sample")
    require(sum(cut["after"][k] - cut["before"][k] for k in ("fleet", "bucket")) == count,
            "impossible adapter totals")
    if case == "bucket":
        require(any("/ltx/" in k for k in cut["coverage"]), "missing bucket control")
    elif case == "marker":
        require(lease["log"]["state"] == "open" and lease["log"]["ensemble"] == ["node2"]
                and lease["log"]["may_have_fleet_acks"] is False, "marker unexpectedly published")
        writes = [r for r in cut["requests"] if r["method"] == "PUT"]
        require(any(r["key"] == "nodes/node1.json" and r["denied"] and r["status"] == 403 for r in writes),
                "no failed marker write")
        require(not cut["previous"] and any("/ltx/" in k or "/bundle/" in k for k in cut["coverage"]),
                "missing fallback coverage")
    else:
        require(lease["log"]["state"] == "open" and lease["log"]["ensemble"], "missing Fleet control")
        require(cut["after"]["fleet"] > cut["before"]["fleet"] and lease["log"]["may_have_fleet_acks"] is True,
                "missing Fleet proof")
    for field in ("started", "fleet", "bucket", "errors"):
        delta = cut["after"][field] - cut["before"][field]
        if case in ("fleet", "corrupt") and field in ("fleet", "bucket"):
            continue
        require(delta == (count if field in ("started", source) else 0), "unsupported adapter proof")
    if case in HELD:
        followers = ["node2", "node3"] if case == "survivor" else ["node2"]
        log = lease["log"]
        require(log["state"] == "open" and log["may_have_fleet_acks"] is True and log["epoch"] > 0
                and sorted(log["ensemble"]) == followers and sorted(cut["disks"]) == followers,
                "invalid installed ensemble or marker")
        require(not cut["previous"] and not cut["coverage"], "bucket contains replica evidence")
        denied = [r for r in cut["requests"] if r["method"] == "PUT" and replica(r["key"])]
        require(denied and all(r["denied"] and r["status"] == 403 for r in denied), "missing upload fault")
        prefix = f"log/node1/{lease['lineage']}/{lease['generation']}/bundle/"
        require(any(r["key"].startswith(prefix) for r in denied), "missing bundle fault")
        require(any(r["method"] == "PUT" and r["key"] == "nodes/node1.json" and r["status"] == 200
                    for r in cut["requests"]), "no successful lease write during fault")


def verify_disks(root, cut, count):
    lease = cut["lease"]
    session = f"peerlog/node1/{lease['lineage']}/{lease['generation']}"
    require(len({(d["identity"]["device"], d["identity"]["inode"]) for d in cut["disks"].values()})
            == len(cut["disks"]), "repeated follower disk")
    previous = None
    for node, disk in cut["disks"].items():
        require(re.fullmatch("[0-9a-f]{32}", disk["lineage"]) and disk["session"] == session
                and disk["identity"] == disk_identity(root / node),
                "follower session or disk changed")
        entries = []
        for path in (root / "archive" / node / session).glob("*.batch"):
            require(path.stat().st_size <= 16 << 20, "oversize archived batch")
            epoch, rows = read_batch(path.read_bytes())
            require(epoch == lease["log"]["epoch"] and path.name == f"{rows[0]['seq']}-{rows[-1]['seq']}.batch",
                    "foreign follower batch")
            entries.extend(rows)
        entries.sort(key=lambda row: row["seq"])
        entries.extend(read_journal(root / "archive" / node / session, session.removeprefix("peerlog/"),
                                    node, lease["log"]["epoch"], len(entries)))
        require(len(entries) >= count and len({r["cell"] for r in entries}) == 1
                and all(r["seq"] == i and r["epoch"] == cut["original"]["epoch"] for i, r in enumerate(entries, 1))
                and all(a["txid"] < b["txid"] for a, b in zip(entries, entries[1:])),
                "incomplete follower history")
        require(previous is None or previous == entries, "follower histories disagree")
        previous = entries


def issue(lab, case, burst):
    root = lab.root
    followers = ["node2", "node3"] if case == "survivor" else ["node2"]
    for node in followers + ["node1"]:
        lab.launch(node)
        lab.ready(node)
    if case != "bucket":
        wait("installed followers", lambda: sorted((lab.lease().get("log") or {}).get("ensemble", [])) == followers)
    lab.proxy.hold = case in HELD or case == "marker"
    lab.proxy.refuse_marker = case == "marker"
    lab.proxy.cells_only = case == "corrupt"
    start = len(lab.proxy.events)
    previous, before = lab.coverage(), lab.state()
    ledger = Ledger(root / "operations.json", 1, burst)
    elapsed = []
    try:
        for op in ledger.operations:
            if op["phase"] == "lost-response":
                with LostResponse(ledger, op, lab.url()) as proxy:
                    require(not ledger.attempt(op, proxy) and op["upstream_ack"], "no lost response")
            else:
                tick = time.monotonic()
                require(ledger.attempt(op, lab.url()), "missing ACK")
                if op["phase"] == "burst":
                    elapsed.append(time.monotonic() - tick)
        ledger.save()
    finally:
        ledger.close()
    if case in HELD:
        wait("denied bundle", lambda: any(e["denied"] and "/bundle/" in e["key"] for e in lab.proxy.events))
    if case == "corrupt":
        wait("retained bundle", lambda: any("/bundle/" in key for key in lab.coverage()))
    after = lab.state()
    original = json.loads(request(lab.url()))
    validate_snapshot(ledger.operations, original, final=True)
    lease = lab.lease()
    disks = {node: archive(lab, node, lease) for node in followers} if case in HELD else {}
    rss = {node: int(subprocess.check_output(["ps", "-p", str(p.pid), "-o", "rss="]))
           for node, p in lab.nodes.items()}
    cut = dict(case=case, lease=lease, previous=previous, coverage=lab.coverage(), disks=disks,
               original=original, before=before["output_proofs"], after=after["output_proofs"],
               samples=[before.get("durability"), after.get("durability")], rss_kib=rss, elapsed=elapsed,
               requests=lab.proxy.events[start:])
    save(root / "cut.json", cut)
    check_cut(case, cut, len(ledger.operations))
    verify_disks(root, cut, len(ledger.operations))
    return cut


def exercise(lab, case, burst):
    root = lab.root
    lab.start()
    cut = issue(lab, case, burst)
    start = time.monotonic()
    phases = {}

    def mark(name):
        phases[name] = round(time.monotonic() - start, 4)

    lab.kill("node1")
    mark("owner_dead")
    if case in ("withheld", "survivor"):
        lab.kill("node2")
        mark("node2_dead")
    lab.proxy.hold = lab.proxy.cells_only = lab.proxy.refuse_marker = False
    require(case not in HELD or not lab.coverage(), "unexpected upload at crash")
    if case == "corrupt":
        key = next(k for k in cut["coverage"] if "/bundle/" in k)
        body = lab.get(key)
        (root / "original.bundle").write_bytes(body)
        damaged = body[:-1] + bytes([body[-1] ^ 1])
        with store_request(lab.endpoint, f"{lab.bucket}/{key}", lab.access, lab.secret, "PUT", damaged) as response:
            require(response.status == 200, "failed to damage retained bundle")
        require(lab.get(key) == damaged, "retained bundle was not damaged")
        mark("corrupted")
    lab.launch("node1", fresh=True)
    mark("restart")
    if case in ("withheld", "corrupt"):
        for attempt in range(2 if case == "corrupt" else 1):
            def refusal():
                lines = (root / "node1.log").read_text().splitlines()
                reason = "no complete true witness" if case == "withheld" else "bundle"
                return len([line for line in lines if "predecessor recovery failed" in line and reason in line]) > attempt
            wait("explicit refusal", refusal, 60)
            mark(f"blocked_{attempt}")
            save(root / f"blocked-{attempt}.json", dict(lease=lab.lease(), coverage=lab.coverage()))
        if case == "corrupt":
            lab.kill("node1")
            mark("stopped_blocked")
            save(root / "phases.json", phases)
            return
        lab.launch("node2")
        lab.ready("node2")
        mark("restored")
    lab.ready("node1")
    mark("ready")
    save(root / "restart.json", lab.state().get("durability"))
    state = json.loads(wait("recovered cell", lambda: request(lab.url(), timeout=10)))
    save(root / "pre-replay.json", state)
    validate_snapshot(operations_from_journal(root / "operations.jsonl"), state, final=True)
    mark("verified")
    save(root / "successor.json", lab.lease())
    for node, proc in lab.nodes.items():
        request("http://" + lab.ports[node][1] + "/shutdown?handoff=preserve", method="POST")
        code = proc.wait(timeout=45)
        validate_shutdown(shutdown_proof((root / (node + ".log")).read_text()), code, "preserve")
    save(root / "phases.json", phases)


def check_decisions(cut, restart):
    first, last = cut["samples"]
    generation = cut["lease"]["generation"]
    require(first and last and first["generation"] == last["generation"] == generation
            and first["sampled_ms"] <= last["sampled_ms"] and last["authoritative"] is True,
            "missing or stale actor sample")
    owner = last["owner"]
    require(owner and owner["mode"] == ("bucket" if cut["case"] == "bucket" else "fleet")
            and owner["installed"] == len((cut["lease"].get("log") or {}).get("ensemble", [])),
            "owner does not match lease")
    for source in ("fleet", "bucket", "unknown"):
        start = first["decisions"]["default"][source]
        final = last["decisions"]["default"][source]
        expected = 0 if source == "unknown" else cut["after"][source] - cut["before"][source]
        require(final["accepted"] - start["accepted"] == expected
                and final["released_outputs"] - start["released_outputs"] == expected
                and final["rejected"] == start["rejected"] and final["refused_outputs"] == start["refused_outputs"],
                "serial workload decisions do not match adapter and receipt counts")
    if cut["case"] != "corrupt":
        require(restart and restart["generation"] != generation
                and all(v == 0 for row in restart["decisions"]["default"].values() for v in row.values()),
                "missing fresh process counters")


def audit(root, case, decisions=False):
    def read(name):
        return json.loads((root / (name + ".json")).read_text())

    cut, phases = read("cut"), read("phases")
    require(cut["case"] == case, "wrong case")
    operations = operations_from_journal(root / "operations.jsonl")
    check_cut(case, cut, len(operations))
    if decisions:
        check_decisions(cut, None if case == "corrupt" else read("restart"))
    verify_disks(root, cut, len(operations))
    validate_snapshot(operations, cut["original"], final=True)
    lease = cut["lease"]
    steps = ["owner_dead"]
    if case in ("withheld", "survivor"):
        steps.append("node2_dead")
    if case == "corrupt":
        steps.append("corrupted")
    steps.append("restart")
    log = (root / "node1.log").read_text()
    if case in ("withheld", "corrupt"):
        reason = "no complete true witness" if case == "withheld" else "verify retained recovery bundle"
        failures = [line for line in log.splitlines() if reason in line and lease["generation"] in line
                    and "predecessor recovery failed" in line]
        coverage = dict(cut["coverage"])
        if case == "corrupt":
            original = (root / "original.bundle").read_bytes()
            key = next(k for k, digest in coverage.items() if "/bundle/" in k
                       and digest == hashlib.sha256(original).hexdigest())
            coverage[key] = hashlib.sha256(original[:-1] + bytes([original[-1] ^ 1])).hexdigest()
        for i in range(2 if case == "corrupt" else 1):
            blocked = read(f"blocked-{i}")
            current = blocked["lease"]
            require(len(failures) > i and current["log"]["state"] == "recovering"
                    and all(current[k] == lease[k] for k in ("lineage", "generation"))
                    and all(current["log"][k] == lease["log"][k] for k in ("epoch", "ensemble", "may_have_fleet_acks"))
                    and blocked["coverage"] == coverage, "no proof of blocked recovery with retained history")
            steps.append(f"blocked_{i}")
        steps.append("stopped_blocked" if case == "corrupt" else "restored")
    if case != "corrupt":
        steps += ["ready", "verified"]
        state = read("pre-replay")
        require(read("successor")["generation"] != lease["generation"]
                and state["epoch"] > cut["original"]["epoch"], "no independent recovery")
        validate_snapshot(operations, state, final=True)
        validate_shutdown(shutdown_proof(log), 0, "preserve")
    else:
        require(log.count('"event":"embedded_node_started"') == 1, "admitted corrupt successor")
    require(list(phases) == steps and list(phases.values()) == sorted(phases.values()), "unsupported failure cut")
    elapsed = cut["elapsed"]
    require(len(elapsed) == len(operations) - 2 and all(t > 0 for t in elapsed), "missing timings")
    return dict(case=case, receipts=len(operations), phases_s=phases,
                burst_ops_s=round(len(elapsed) / sum(elapsed), 2),
                p99_ms=round(sorted(elapsed)[math.ceil(.99 * len(elapsed)) - 1] * 1000, 2),
                rss_kib=cut["rss_kib"], requests=len(cut["requests"]),
                denied=sum(e["denied"] for e in cut["requests"]),
                proofs={k: cut["after"][k] - cut["before"][k] for k in ("bucket", "fleet")})


def sha(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def checksums(root):
    paths = [p for p in root.iterdir() if p.is_file() and p.name != "checksums.json"]
    paths.extend(p for p in (root / "archive").rglob("*") if p.is_file())
    return {str(p.relative_to(root)): sha(p) for p in sorted(paths)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("root", type=Path, help="new private run directory, or existing evidence for --audit")
    parser.add_argument("--audit", action="store_true")
    parser.add_argument("--decisions", action="store_true", help="require FD-02 decision and restart evidence")
    parser.add_argument("--binary", type=Path, default=Path("target/debug/cellule-perf-fault-cells"))
    parser.add_argument("--burst", type=int, default=16)
    parser.add_argument("--transport", choices=("http", "stream"), default="http")
    parser.add_argument("--scenario", choices=(*SCENARIOS, "marker"), nargs="+")
    args = parser.parse_args()
    root = args.root.resolve()
    if not args.audit:
        args.scenario = args.scenario or SCENARIOS
        require(1 <= args.burst <= 128, "fixture requires 1-128 burst writes")
        require(len(set(args.scenario)) == len(args.scenario), "repeated scenario")
        root.mkdir(mode=0o700)
        with args.binary.open("rb") as binary:
            digest = hashlib.file_digest(binary, "sha256").hexdigest()
        save(root / "manifest.json", dict(cases=args.scenario, burst=args.burst, binary_sha256=digest,
                                         transport=args.transport, decisions=args.decisions,
                                         platform=platform.platform(), driver_sha256=sha(Path(__file__)),
                                         lock_sha256=sha(Path("Cargo.lock")),
                                         revision=subprocess.check_output(["git", "rev-parse", "HEAD"], text=True).strip()))
    manifest = json.loads((root / "manifest.json").read_text())
    cases = manifest["cases"]
    require(isinstance(cases, list) and cases and all(case in (*SCENARIOS, "marker") for case in cases)
            and len(set(cases)) == len(cases), "invalid scenario manifest")
    for case in args.scenario or cases:
        require(case in cases, "scenario absent from manifest")
        if not args.audit:
            lab = Lab(root / case, args.binary.resolve(), "bucket" if case == "bucket" else "fleet",
                      args.transport)
            try:
                exercise(lab, case, args.burst)
            finally:
                lab.close()
                save(lab.root / "store-requests.json", lab.proxy.events)
            save(lab.root / "checksums.json", checksums(lab.root))
        directory = root / case
        require(checksums(directory) == json.loads((directory / "checksums.json").read_text()),
                "changed witness evidence")
        if "transport" in manifest:
            for log in directory.glob("node*.log"):
                starts = [json.loads(line) for line in log.read_text().splitlines()
                          if line.startswith("{") and '"event":"embedded_node_started"' in line]
                require(starts and all(row.get("log_transport") == manifest["transport"] for row in starts),
                        "missing configured log transport")
        report = audit(directory, case, args.decisions or manifest.get("decisions", False))
        require(report["receipts"] == manifest["burst"] + 2, "workload differs from manifest")
        print(json.dumps(report), flush=True)


if __name__ == "__main__":
    main()
