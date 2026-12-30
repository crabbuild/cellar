# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""Cellule gateway for Modal Sandboxes."""
import asyncio
import base64
import binascii
import hmac
import json
import math
import os
import re
from contextlib import aclosing

import modal
from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse, Response

APP_NAME = "cellule-sandbox-gateway"
PROFILE = "cellule-modal-python-v1"
ALLOW_INTERNET = False
SANDBOX_IMAGE = modal.Image.debian_slim(python_version="3.13")
GATEWAY_IMAGE = modal.Image.debian_slim(python_version="3.13").pip_install("fastapi==0.165.0")

app = modal.App(APP_NAME)

ROUTE_ID = re.compile(r"cellule-[0-9a-f]{32}")
PROOF = re.compile(r"[0-9a-f]{64}")
RESOURCE_ID = re.compile(r"sb-[a-zA-Z0-9-]{1,125}")
MAX_INPUT = 2 * 1024 * 1024
MAX_OUTPUT = 8 * 1024 * 1024 + 65536


class Refusal(Exception):
    def __init__(self, status, error):
        super().__init__(error)
        self.status = status
        self.error = error


def authenticated(request, secret):
    supplied = request.headers.get("authorization", "")
    return bool(secret) and len(supplied) <= 4103 and hmac.compare_digest(
        supplied.encode(), f"Bearer {secret}".encode(),
    )


async def body(request, limit):
    data = bytearray()
    async for chunk in request.stream():
        if len(chunk) > limit - len(data):
            raise ValueError("body limit exceeded")
        data.extend(chunk)
    value = json.loads(data)
    if not isinstance(value, dict):
        raise ValueError("expected an object")
    return value


def string_map(value):
    return isinstance(value, dict) and all(
        isinstance(v, str) and k and "=" not in k and "\0" not in k and "\0" not in v
        for k, v in value.items()
    )


def command(value):
    return isinstance(value, list) and bool(value) and bool(value[0]) and all(
        isinstance(arg, str) and "\0" not in arg for arg in value
    )


def bounded_integer(value, start, end):
    return type(value) is int and start <= value <= end


def start_options(value):
    labels = value["labels"]
    argv = value["entrypoint"]
    if (
        not string_map(value["env"])
        or not string_map(labels)
        or len(labels) > 8
        or any(k.startswith("cellule.") or len(k.encode()) > 40 or len(v.encode()) > 256
               for k, v in labels.items())
        or (argv is not None and not command(argv))
        or not bounded_integer(value["lifetime_seconds"], 1, 86400)
        or type(value["internet"]) is not bool
        or (value["internet"] and not ALLOW_INTERNET)
    ):
        raise ValueError("invalid start options")
    return (
        argv or ["/bin/sleep", "infinity"],
        {**labels},
        value["env"],
        value["lifetime_seconds"],
        value["internet"],
    )


def exec_options(value):
    argv = value["cmd"]
    cwd = value.get("cwd")
    env = value.get("env", {})
    combined = value.get("combined", False)
    if (
        not command(argv)
        or not string_map(env)
        or type(combined) is not bool
        or value.get("user") is not None
        or (cwd is not None and (not isinstance(cwd, str) or not cwd.startswith("/") or "\0" in cwd))
        or not bounded_integer(value["max_bytes"], 0, MAX_OUTPUT)
        or not bounded_integer(value["timeout_ms"], 1, 120000)
    ):
        raise ValueError("invalid command")
    return (argv, cwd, env, combined, value["max_bytes"], value["timeout_ms"],
            base64.b64decode(value.get("stdin", ""), validate=True))


class Gateway:
    def __init__(self, reservations):
        self.reservations = reservations

    @staticmethod
    def identity(sandbox, proof, state):
        return {"id": sandbox.object_id, "profile": PROFILE, "proof": proof, "state": state}

    async def start(self, name, proof, options):
        argv, labels, env, lifetime, internet = options
        record = {"proof": proof, "profile": PROFILE, "id": None}
        if not await self.reservations.put.aio(name, record, skip_if_exists=True):
            raise Refusal(409, "name_already_reserved")
        # Tags are part of the create call. A later invocation can recover the
        # owned sandbox by name if the create reply or Dict update is lost.
        sandbox = await modal.Sandbox.create.aio(
            *argv, image=SANDBOX_IMAGE, name=name,
            tags={**labels, "cellule.proof": proof, "cellule.profile": PROFILE, "cellule.name": name},
            env=env, timeout=lifetime, block_network=not internet,
        )
        await self.reservations.put.aio(name, {**record, "id": sandbox.object_id})
        return self.identity(sandbox, proof, "pending")

    async def resolve(self, name, proof, exact_id):
        record = await self.reservations.get.aio(name)
        if record is None and exact_id is None:
            raise Refusal(404, "unknown_sandbox")
        if record is not None and (
            record["proof"] != proof or record["profile"] != PROFILE
            or (exact_id is not None and record["id"] not in (None, exact_id))
        ):
            raise Refusal(409, "resource_mismatch")
        known_id = exact_id or (record and record["id"])
        try:
            if known_id:
                sandbox = await modal.Sandbox.from_id.aio(known_id)
            else:
                sandbox = await modal.Sandbox.from_name.aio(APP_NAME, name)
            tags = await sandbox.get_tags.aio()
        except modal.exception.NotFoundError:
            if not known_id:
                raise Refusal(409, "create_unresolved") from None
            raise Refusal(404, "unknown_sandbox") from None
        if (tags.get("cellule.proof"), tags.get("cellule.profile"), tags.get("cellule.name")) != (
            proof, PROFILE, name
        ):
            raise Refusal(409, "resource_mismatch")
        return sandbox

    async def inspect(self, sandbox, proof):
        if await sandbox.poll.aio() is not None:
            state = "destroyed"
        else:
            try:
                async with asyncio.timeout(2):
                    await sandbox.wait_until_ready.aio(timeout=1)
                state = "running"
            except (TimeoutError, modal.exception.TimeoutError):
                state = "pending"
            except modal.exception.ConflictError:
                if await sandbox.poll.aio() is None:
                    raise
                state = "destroyed"
        return self.identity(sandbox, proof, state)

    @staticmethod
    async def execute(sandbox, options):
        argv, cwd, env, combined, maximum, timeout_ms, stdin = options
        deadline = math.ceil(timeout_ms / 1000)
        stdout, stderr = bytearray(), bytearray()

        async def collect(stream, output):
            async with aclosing(aiter(stream)) as chunks:
                async for chunk in chunks:
                    if len(chunk) > maximum - len(stdout) - len(stderr):
                        raise ValueError("output limit exceeded")
                    output.extend(chunk)

        async def write(process):
            try:
                for offset in range(0, len(stdin), 65536):
                    process.stdin.write(stdin[offset:offset + 65536])
                    await process.stdin.drain.aio()
                process.stdin.write_eof()
                await process.stdin.drain.aio()
            except (BrokenPipeError, modal.exception.ConflictError, modal.exception.NotFoundError):
                if stdin:
                    raise
                # The process can exit before an empty stdin pipe is closed.
                # Its separately collected exit status still decides success.

        async with asyncio.timeout(timeout_ms / 1000):
            process = await sandbox.exec.aio(*argv, workdir=cwd, env=env, timeout=deadline, text=False)
            async with asyncio.TaskGroup() as group:
                group.create_task(write(process))
                group.create_task(collect(process.stdout, stdout))
                group.create_task(collect(process.stderr, stdout if combined else stderr))
                exit_code = group.create_task(process.wait.aio())
        code = exit_code.result()
        if not bounded_integer(code, 0, 255):
            raise ValueError("missing command exit status")
        return {
            "stdout": base64.b64encode(stdout).decode(),
            "stderr": base64.b64encode(stderr).decode(),
            "exit_code": code,
        }


def application(gateway, secret):
    api = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)

    @api.api_route("/v1/sandboxes/{name}", methods=["GET", "POST", "DELETE"])
    @api.post("/v1/sandboxes/{name}/exec")
    async def route(request: Request, name: str):
        if not authenticated(request, secret):
            return JSONResponse({"error": "unauthorized"}, status_code=401)
        profile = request.headers.get("x-cellule-profile")
        proof = request.headers.get("x-cellule-proof", "")
        exact_id = request.headers.get("x-cellule-resource")
        if profile != PROFILE:
            return JSONResponse({"error": "profile_mismatch"}, status_code=409)
        if not ROUTE_ID.fullmatch(name) or not PROOF.fullmatch(proof) or (
            exact_id is not None and not RESOURCE_ID.fullmatch(exact_id)
        ):
            return JSONResponse({"error": "invalid_identity"}, status_code=400)
        is_exec = request.url.path.endswith("/exec")
        try:
            if request.method == "POST":
                value = await body(request, MAX_INPUT if is_exec else 65536)
                options = exec_options(value) if is_exec else start_options(value)
                if (exact_id is None) == is_exec:
                    raise ValueError("invalid resource ID")
            elif request.method == "DELETE" and exact_id is None:
                raise ValueError("missing resource ID")
        except (ValueError, TypeError, KeyError, binascii.Error, RecursionError):
            return JSONResponse({"error": "invalid_input"}, status_code=400)
        try:
            if request.method == "POST" and not is_exec:
                return JSONResponse(await gateway.start(name, proof, options), status_code=201)
            sandbox = await gateway.resolve(name, proof, exact_id)
            if is_exec:
                return JSONResponse(await gateway.execute(sandbox, options))
            if request.method == "DELETE":
                await sandbox.terminate.aio()
                return Response(status_code=204)
            return JSONResponse(await gateway.inspect(sandbox, proof))
        except Refusal as error:
            return JSONResponse({"error": error.error}, status_code=error.status)
        except Exception:
            return JSONResponse({"error": "provider_outcome_unknown"}, status_code=502)

    return api


@app.function(image=GATEWAY_IMAGE, secrets=[modal.Secret.from_name("cellule-sandbox-gateway")], timeout=150)
@modal.asgi_app()
def gateway():
    reservations = modal.Dict.from_name(f"{APP_NAME}-{PROFILE}", create_if_missing=True)
    return application(Gateway(reservations), os.environ.get("CELLULE_GATEWAY_TOKEN"))
