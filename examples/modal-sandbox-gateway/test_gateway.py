# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import asyncio
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import httpx
import modal

from gateway import PROFILE, Gateway, application

NAME = "cellule-" + "1" * 32
PROOF = "2" * 64
RESOURCE = "sb-test"
START = {"labels": {}, "env": {}, "entrypoint": None, "internet": False, "lifetime_seconds": 300}
EXEC = {"cmd": ["/bin/echo", "example"], "max_bytes": 3, "stdin": "AP8=", "timeout_ms": 500}


def aio(fn):
    return SimpleNamespace(aio=fn)


class Reservations:
    def __init__(self):
        self.items = {}
        self.put = aio(self._put)
        self.get = aio(self._get)

    async def _put(self, key, value, skip_if_exists=False):
        if skip_if_exists and key in self.items:
            return False
        self.items[key] = value
        return True

    async def _get(self, key):
        return self.items.get(key)


class Stream:
    def __init__(self, value):
        self.value = value
        self.closed = False

    async def __aiter__(self):
        try:
            yield self.value
        finally:
            self.closed = True


class Process:
    def __init__(self):
        self.data = bytearray()
        self.eof = False
        self.stdout = Stream(b"\0\xff")
        self.stderr = Stream(b"x")
        self.stdin = SimpleNamespace(write=self.data.extend, write_eof=self.close, drain=aio(self.drain))
        self.wait = aio(self.exit)

    def close(self):
        self.eof = True

    async def drain(self):
        await asyncio.sleep(0)

    async def exit(self):
        return 7


class Provider:
    def __init__(self):
        self.tags = {}
        self.stopped = False
        self.created = False
        self.ready = False
        self.lost_reply = False
        self.process = None
        self.closed_stdin = False
        self.sandbox = SimpleNamespace(
            object_id=RESOURCE, get_tags=aio(self.get_tags), poll=aio(self.poll),
            wait_until_ready=aio(self.ready_status), terminate=aio(self.terminate), exec=aio(self.execute),
        )

    async def create(self, *argv, **options):
        assert not self.created
        assert argv == ("/bin/sleep", "infinity")
        assert options["block_network"] is True and options["timeout"] == 300
        assert options["name"] == NAME
        self.created = True
        self.tags = options["tags"]
        if self.lost_reply:
            raise RuntimeError("reply lost after create")
        return self.sandbox

    async def lookup(self, _, name):
        if name != NAME or not self.created:
            raise modal.exception.NotFoundError("sandbox not found")
        return self.sandbox

    async def exact(self, id_):
        if id_ != RESOURCE or not self.created:
            raise modal.exception.NotFoundError("sandbox ID not found")
        return self.sandbox

    async def get_tags(self):
        return self.tags

    async def poll(self):
        return 0 if self.stopped else None

    async def ready_status(self, *, timeout):
        assert timeout == 1
        if not self.ready:
            raise modal.exception.TimeoutError("still booting")

    async def terminate(self):
        self.stopped = True

    async def execute(self, *argv, **options):
        assert argv == ("/bin/echo", "example")
        assert options["text"] is False and options["timeout"] == 1
        self.process = Process()
        if self.closed_stdin:
            async def drain_closed():
                raise modal.exception.ConflictError("already closed")
            self.process.stdin.drain = aio(drain_closed)
        return self.process


class GatewayTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.api = Provider()
        methods = {"create": aio(self.api.create), "from_name": aio(self.api.lookup), "from_id": aio(self.api.exact)}
        for name, method in methods.items():
            patcher = patch.object(modal.Sandbox, name, method)
            patcher.start()
            self.addCleanup(patcher.stop)
        self.reservations = Reservations()
        self.http = httpx.AsyncClient(
            transport=httpx.ASGITransport(app=application(Gateway(self.reservations), "test-key")),
            base_url="http://test", headers={
                "Authorization": "Bearer test-key", "X-Cellule-Profile": PROFILE, "X-Cellule-Proof": PROOF,
            },
        )
        self.addAsyncCleanup(self.http.aclose)
        self.path = f"/v1/sandboxes/{NAME}"
        self.exact = {"X-Cellule-Resource": RESOURCE}

    async def test_lost_create_reconciles_original_id(self):
        self.api.lost_reply = True
        self.assertEqual((await self.http.post(self.path, json=START)).status_code, 502)
        self.assertEqual((await self.http.post(self.path, json=START)).status_code, 409)
        self.assertEqual((await self.http.get(self.path)).json()["state"], "pending")
        self.api.ready = True
        self.assertEqual((await self.http.get(self.path)).json(), {
            "id": RESOURCE, "state": "running", "proof": PROOF, "profile": PROFILE,
        })
        self.assertEqual((await self.http.delete(self.path, headers=self.exact)).status_code, 204)
        self.assertEqual((await self.http.get(self.path, headers=self.exact)).json()["state"], "destroyed")

    async def test_authentication_identity_and_output_limits(self):
        self.assertEqual((await self.http.post(self.path, json=START,
            headers={"Authorization": "Bearer wrong"})).status_code, 401)
        self.assertEqual((await self.http.post(self.path, json={**START, "internet": True})).status_code, 400)
        self.assertFalse(self.api.created)
        self.assertEqual((await self.http.post(self.path, json=START)).status_code, 201)
        command = f"{self.path}/exec"
        self.assertEqual((await self.http.post(command, json=EXEC)).status_code, 400)
        self.assertEqual((await self.http.post(command, json=EXEC,
            headers={"X-Cellule-Resource": "sb-unowned"})).status_code, 409)
        self.assertEqual((await self.http.post(command, json=EXEC, headers=self.exact)).json(),
            {"stdout": "AP8=", "stderr": "eA==", "exit_code": 7})
        self.assertEqual(self.api.process.data, b"\0\xff")
        self.assertTrue(self.api.process.eof)
        self.assertTrue(self.api.process.stdout.closed and self.api.process.stderr.closed)
        self.assertEqual((await self.http.post(command, json={**EXEC, "max_bytes": 2},
            headers=self.exact)).status_code, 502)


    async def test_fast_exit_can_close_empty_stdin(self):
        self.api.closed_stdin = True
        self.assertEqual((await self.http.post(self.path, json=START)).status_code, 201)
        command = f"{self.path}/exec"
        self.assertEqual((await self.http.post(command, json={**EXEC, "stdin": ""},
            headers=self.exact)).json()["exit_code"], 7)
        self.assertEqual((await self.http.post(command, json=EXEC, headers=self.exact)).status_code, 502)
