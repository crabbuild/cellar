# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Private versioned RustFS and a loopback HTTP meter for Q0 only."""

from collections import Counter
from contextlib import contextmanager
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import os
from pathlib import Path
import secrets
import shutil
import socket
import subprocess
import threading
from urllib.parse import urlsplit

from store_probe import probe, version_inventory, wait_store_ready


@contextmanager
def rustfs(root):
    """Own the server, keys, bucket and data directory for one trial."""
    binary = shutil.which("rustfs")
    if not binary:
        raise ValueError("--rustfs requires the local RustFS executable")
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
    endpoint = f"http://127.0.0.1:{port}"
    bucket = "discovery-local-" + secrets.token_hex(10)
    access, secret = secrets.token_hex(8), secrets.token_hex(16)
    env = dict(PATH=os.environ["PATH"], HOME=root, RUSTFS_ACCESS_KEY=access,
               RUSTFS_SECRET_KEY=secret, RUSTFS_CONSOLE_ENABLE="false")
    data = Path(root) / "objects"
    data.mkdir()
    process = subprocess.Popen([binary, "server", "--address", f"127.0.0.1:{port}", data],
                               cwd=root, env=env, stdin=subprocess.DEVNULL,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_store_ready(endpoint)
        if process.poll() is not None:
            raise RuntimeError("private store failed to bind")
        probe(endpoint, bucket, access, secret, versioned=True)
        yield endpoint, bucket, access, secret
        if process.poll() is not None:
            raise RuntimeError("private store exited during trial")
    finally:
        process.terminate()
        try:
            process.wait(timeout=10)
        except subprocess.TimeoutExpired:
            process.kill()
            process.wait()


class Meter(BaseHTTPRequestHandler):
    """Forward the original signed Host. Record no headers, keys or bodies."""

    protocol_version = "HTTP/1.1"
    disable_nagle_algorithm = True
    timeout = 15

    def handle(self):
        try:
            super().handle()
        except ConnectionResetError:
            # The controller deliberately kills a provider with open sockets.
            self.close_connection = True

    def log_message(self, *args):
        pass

    def forward(self):
        request = urlsplit(self.path)
        if (request.netloc or request.scheme or self.headers.get("Transfer-Encoding")
                or request.path.split("/")[1:2] != [self.server.bucket]):
            self.send_error(400)
            return
        size = int(self.headers.get("Content-Length", "0"))
        if not 0 <= size <= 8 * 1024 * 1024:
            self.send_error(413)
            return
        conn = HTTPConnection("127.0.0.1", self.server.port, timeout=10)
        try:
            body = self.rfile.read(size)
            conn.request(self.command, self.path, body or None, dict(self.headers))
            reply = conn.getresponse()
            data = reply.read(8 * 1024 * 1024 + 1)
            if len(data) > 8 * 1024 * 1024:
                raise ValueError("provider reply too large")
            key = request.path.split("/", 2)[-1]
            directory = key.startswith("fleet/services-v1/")
            op = "LIST" if "list-type=" in request.query else self.command
            with self.server.lock:
                counts = self.server.counts
                counts[op] += 1
                counts["response_bytes"] += len(data)
                counts["request_bytes"] += size
                if reply.status >= 400:
                    counts[f"status_{reply.status}"] += 1
                if op == "PUT" and ("if-match" in self.headers or "if-none-match" in self.headers):
                    counts["conditional_puts"] += 1
                if key.startswith("nodes/") and op in ("GET", "HEAD"):
                    counts["lease_reads"] += 1
                if directory and op in ("GET", "HEAD"):
                    counts["directory_reads"] += 1
                if directory and op == "PUT" and 200 <= reply.status < 300:
                    counts["directory_versions"] += 1
                    counts["directory_bytes"] += size
            self.send_response_only(reply.status)
            for name, value in reply.getheaders():
                if name.lower() not in ("transfer-encoding", "connection", "content-length"):
                    self.send_header(name, value)
            length = reply.getheader("Content-Length", "0") if op == "HEAD" else str(len(data))
            self.send_header("Content-Length", length)
            self.end_headers()
            self.wfile.write(data)
        except (BrokenPipeError, ConnectionResetError):
            self.close_connection = True
        finally:
            conn.close()

    do_GET = do_HEAD = do_PUT = do_DELETE = do_POST = forward


@contextmanager
def local_store(root, evidence, enabled):
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(("DISCOVERY_LOCAL_", "AWS_"))}
    if not enabled:
        yield env, None
        return
    with rustfs(root) as (endpoint, bucket, access, secret):
        with ThreadingHTTPServer(("127.0.0.1", 0), Meter) as meter:
            meter.port, meter.bucket = urlsplit(endpoint).port, bucket
            meter.lock, meter.counts = threading.Lock(), Counter()
            thread = threading.Thread(target=meter.serve_forever)
            thread.start()
            try:
                yield dict(env, DISCOVERY_LOCAL_PORT=str(meter.server_port),
                           DISCOVERY_LOCAL_BUCKET=bucket, DISCOVERY_LOCAL_ACCESS=access,
                           DISCOVERY_LOCAL_SECRET=secret), meter
            finally:
                meter.shutdown()
                thread.join()
                evidence["provider"] = dict(meter.counts)
        evidence["versions"] = version_inventory(endpoint, bucket, access, secret,
                                                  "fleet/services-v1/")
