# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
"""Drive the installed CLI against a private native host and restart the process."""

import argparse
import base64
from contextlib import contextmanager
import hashlib
import http.client
import json
import os
from pathlib import Path
import secrets
import selectors
import signal
import ssl
import subprocess
import tempfile
from urllib.parse import urlsplit

ROOT = Path(__file__).resolve().parents[2]


@contextmanager
def serve(host, directory, env, *, crash=False):
    with subprocess.Popen(
        [host, directory], cwd=ROOT, stdout=subprocess.PIPE, text=True, env=env
    ) as process:
        expected_exit = 0
        try:
            with selectors.DefaultSelector() as poller:
                poller.register(process.stdout, selectors.EVENT_READ)
                if not poller.select(600):
                    raise TimeoutError("sandbox host did not start")
            url = process.stdout.readline().strip()
            scheme = "https" if "CELLULE_SANDBOX_TLS_BIND" in env else "http"
            if not url.startswith(f"{scheme}://127.0.0.1:"):
                raise RuntimeError(f"expected loopback endpoint, got {url!r}")
            yield url
            if crash:
                # Only kill our private fixture after the client received its
                # commit acknowledgement. No drain or checkpoint-on-stop.
                if process.poll() is not None:
                    raise RuntimeError("host exited before crash injection")
                process.kill()
                expected_exit = -signal.SIGKILL
        finally:
            if not expected_exit and process.poll() is None:
                process.send_signal(signal.SIGTERM if "CELLULE_SANDBOX_TOKEN_FILE" in env else signal.SIGINT)
            try:
                process.wait(timeout=60)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
                raise
            if process.returncode != expected_exit:
                raise RuntimeError(f"sandbox host exited with {process.returncode}")


def check_tls(host, directory, node, root, token, rotate, full):
    cert, key = root / "tls.crt", root / "tls.key"
    subprocess.run([
        "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
        "-subj", "/CN=localhost", "-addext", "subjectAltName=IP:127.0.0.1",
        "-keyout", key, "-out", cert,
    ], check=True, capture_output=True, timeout=15)
    context = ssl.create_default_context(cafile=str(cert))
    context.minimum_version = ssl.TLSVersion.TLSv1_3
    secure = dict(node, CELLULE_SANDBOX_TLS_BIND="127.0.0.1:0",
                  CELLULE_SANDBOX_TLS_CERT_FILE=str(cert), CELLULE_SANDBOX_TLS_KEY_FILE=str(key))
    with serve(host, directory, secure) as endpoint:
        url = urlsplit(endpoint)

        def request(status, credential, op="inspect", path=url.path):
            connection = http.client.HTTPSConnection(url.hostname, url.port, context=context, timeout=75)
            try:
                connection.connect()
                assert connection.sock.version() == "TLSv1.3"
                if credential is None:
                    connection.request("GET", "/healthz")
                else:
                    payload = json.dumps({"name": "main", "command": {"op": op}})
                    connection.request("POST", path, payload, {
                        "Authorization": f"Bearer {credential}", "Content-Type": "application/json",
                    })
                reply = connection.getresponse()
                body = reply.read()
                assert reply.status == status, (op, reply.status, status)
                if status == 200:
                    assert json.loads(body)["generation"] == 1
            finally:
                connection.close()

        request(204, None)
        request(200, token)
        request(401, token, path="/v1/other")
        replacement = secrets.token_hex(32)
        rotate(["inspect"], replacement)
        request(401, token)
        request(403, replacement, "destroy")
        request(200, replacement)
        (root / "grants").write_text("[")
        request(503, replacement)
        rotate(full)
        request(401, replacement)
        request(200, token)


def run(cli, host, root, worker):
    cache = root / "cache"
    cache.mkdir(mode=0o700)
    token = secrets.token_hex(32)
    env = dict(os.environ, CELLULE_SANDBOX_TOKEN=token)
    env.pop("CELLULE_SANDBOX_KEY", None)
    env.pop("CELLULE_SANDBOX_WORKER", None)
    node = dict(env, CELLULE_SANDBOX_KEY=secrets.token_hex(32), CELLULE_UNKERNEL_CACHE=str(cache))
    if worker:
        node["CELLULE_SANDBOX_WORKER"] = str(worker)
    service = host.name == "cellule-sandboxd"
    def rotate(permissions, credential=token):
        grant = {"subject": "alice", "cell": "project",
                 "token_sha256": hashlib.sha256(credential.encode()).hexdigest(),
                 "permissions": permissions}
        stage = root / "next-grants"
        stage.write_text(json.dumps([grant]))
        stage.replace(root / "grants")
    full = ["inspect", "create", "execute", "fork", "hibernate", "upload", "download", "destroy"]
    if service:
        assert worker
        rotate(full)
        node["CELLULE_SANDBOX_GRANTS_FILE"] = str(root / "grants")
    directory = root / "cells"
    data = bytes(range(256)) * 384
    source = root / "source"
    source.write_bytes(data)

    def call(*args, refused=False, authorized=True):
        result = subprocess.run(
            [cli, "sandbox", "--endpoint", url, *args], cwd=ROOT,
            capture_output=True, text=True, timeout=100,
            env=env if authorized else dict(env, CELLULE_SANDBOX_TOKEN="wrong"),
        )
        if refused:
            if result.returncode == 0:
                raise AssertionError(f"unexpected success for {args}")
            return None
        if result.returncode:
            raise RuntimeError(f"{args}: {result.stderr}")
        return json.loads(result.stdout)

    with serve(host, directory, node) as url:
        if probe := os.environ.get("CELLULE_COMPONENT_PROBE"):
            subprocess.run([probe, url], cwd=ROOT, env=env, check=True, timeout=120)
        call("create", "main", authorized=False, refused=True)
        first = call("create", "main")
        assert first["generation"] == 0
        call("create", "main", refused=True)
        if service:
            project = url
            url = project.removesuffix("project") + "other"
            call("create", "main", refused=True)
            url = project
            rotate(["inspect"])
            assert call("inspect", "main")["generation"] == 0
            call("destroy", "main", refused=True)
            call("exec", "main", "--", "true", refused=True)
            rotate(full)
        call("--epoch", str(first["epoch"] + 1), "destroy", "main", refused=True)
        uploaded = call("upload", "main", source, "/tmp/item")
        assert uploaded["generation"] == 1
        if worker:
            assert not uploaded["resident"]
        child = call("fork", "main", "branch")
        assert child["name"] == "branch"
        output = call("exec", "branch", "--", "sh", "-ec", "echo changed >/tmp/item; uname -s")
        assert output["result"]["exit_code"] == 0
        assert base64.b64decode(output["result"]["stdout_base64"]) == b"Linux\n"
        if worker:
            assert not output["resident"]
        failed = call("exec", "main", "--", "sh", "-ec", "echo discard >/tmp/item; exit 7")
        assert failed["generation"] == 1 and failed["result"]["exit_code"] == 7
        assert not call("hibernate", "main")["resident"]
    if service:
        check_tls(host, directory, node, root, token, rotate, full)
    if worker:
        # A missing executable must not silently route any guest work to
        # the host process. Metadata and the committed generation survive.
        unavailable = dict(node, CELLULE_SANDBOX_WORKER=str(root / "absent"))
        with serve(host, directory, unavailable) as url:
            call("exec", "main", "--", "true", refused=True)
            call("upload", "main", source, "/tmp/item", refused=True)
            call("download", "main", "/tmp/item", root / "lost", refused=True)
            assert not (root / "lost").exists()
            assert call("inspect", "main")["generation"] == 1
    for key in ("CELLULE_SANDBOX_TOKEN", "CELLULE_SANDBOX_KEY"):
        path = root / key
        path.write_text(node.pop(key) + "\n")
        path.chmod(0o600)
        node[key + "_FILE"] = str(path)
    node["CELLULE_SANDBOX_KERNEL"] = str(ROOT / "tools/qualification/unkernel/unkernel.wasm")
    with serve(host, directory, node) as url:
        assert call("inspect", "main")["generation"] == 1
        for name, expected in [("main", data), ("branch", b"changed\n")]:
            target = root / name
            before = call("inspect", name)["generation"]
            downloaded = call("download", name, "/tmp/item", target)
            assert downloaded["bytes"] == len(expected) and downloaded["generation"] == before
            assert call("inspect", name)["generation"] == before
            assert target.read_bytes() == expected
            call("download", name, "/tmp/item", source, refused=True)
            assert source.read_bytes() == data
            deleted = call("destroy", name)
            assert deleted["result"]["kind"] == "destroyed"
            call("inspect", name, refused=True)
    with serve(host, directory, node, crash=True) as url:
        call("create", "before-crash")
        assert call("upload", "before-crash", source, "/tmp/item")["generation"] == 1
        call("fork", "before-crash", "after-crash")
        saved = call("exec", "after-crash", "--", "sh", "-ec", "echo durable >>/tmp/item")
        assert saved["result"]["exit_code"] == 0
    with serve(host, directory, node) as url:
        recovered = call("inspect", "after-crash")
        assert recovered["generation"] == saved["generation"] and not recovered["resident"]
        assert call("inspect", "before-crash")["generation"] == 1
        for name, expected in [("before-crash", data), ("after-crash", data + b"durable\n")]:
            target = root / name
            assert call("download", name, "/tmp/item", target)["bytes"] == len(expected)
            assert target.read_bytes() == expected
            assert call("destroy", name)["result"]["kind"] == "destroyed"
    print("sandbox CLI passed authorization, epoch, binary transfer, fork, execution, restart, crash recovery and destroy")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--cli", type=Path, default=ROOT / "target/debug/cellule")
    parser.add_argument("--host", type=Path, default=ROOT / "target/debug/examples/unkernel-sandbox")
    parser.add_argument("--worker", type=Path, help="run in a fresh process per command and transfer")
    args = parser.parse_args()
    with tempfile.TemporaryDirectory() as temp:
        run(args.cli.resolve(), args.host.resolve(), Path(temp).resolve(), args.worker.resolve(strict=True) if args.worker else None)
