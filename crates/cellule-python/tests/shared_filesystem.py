# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

from base64 import b64encode
from dataclasses import asdict

from cellule import Request, Response, SDKError


STAGED = "/documents/staged"
PUBLISHED = "/documents/published"
PAYLOAD = bytes(range(256)) * 32 + b"\x00\xff\x80"
MTIME_NS = 1_700_000_000_123_456_789
retired_file = None


async def fetch(request, ctx):
    return await ctx.namespace("FILES").get_by_name("document").fetch(
        Request("http://file-probe" + request.path, request.method)
    )


async def snapshot(ctx):
    fs = ctx.fs
    metadata = await fs.stat(PUBLISHED)
    assert await fs.lstat(PUBLISHED) == metadata
    try:
        await fs.stat(STAGED)
    except SDKError as error:
        assert (error.code, error.errno, error.outcome) == ("Filesystem", "ENOENT", "not_committed")
    else:
        raise AssertionError("renamed file remains reachable under its old name")
    async with await fs.open(PUBLISHED) as file:
        assert await file.fstat() == metadata
        payload = await file.read_exact(metadata.size)
    assert payload == await fs.read_file(PUBLISHED)
    return {
        "scope": ctx.identity.scope,
        "file": asdict(metadata),
        "directory": asdict(await fs.stat("/documents")),
        "payload": b64encode(payload).decode(),
        "business": await ctx.storage.get_json("business"),
    }


class Files:
    async def fetch(self, request, ctx):
        global retired_file
        fs = ctx.fs
        if request.method == "POST" and request.path == "/publish":
            await fs.mkdir("/documents", 0o700)
            await ctx.storage.apply(
                filesystem_checks=[{"path": STAGED, "present": False}],
                filesystem_mutations=[
                    {"op": "write_file", "path": STAGED, "data_base64": b64encode(PAYLOAD).decode()}
                ],
                puts={"business": {"published": True, "bytes": len(PAYLOAD)}},
            )
            # Keep this descriptor across rename and then try it from the
            # successor invocation, after the original owner has stopped.
            retired_file = await fs.open(STAGED, access="read_write")
            inode = (await retired_file.fstat()).inode
            await retired_file.fchmod(0o640)
            await fs.rename(STAGED, PUBLISHED)
            await fs.utimens(PUBLISHED, MTIME_NS)
            assert await retired_file.fstat() == await fs.stat(PUBLISHED)
            await fs.sync()
            return Response.json({"original_inode": inode, "snapshot": await snapshot(ctx)})
        if request.method == "GET" and request.path == "/recover":
            assert retired_file is not None
            old_file, retired_file = retired_file, None
            try:
                await old_file.pwrite(b"stale descriptor must not mutate", 0)
            except SDKError as error:
                refusal = {"code": error.code, "outcome": error.outcome,
                           "operation": error.operation, "completed_bytes": error.completed_bytes}
            else:
                raise AssertionError("successor accepted an expired descriptor")
            return Response.json({"retired": refusal, "snapshot": await snapshot(ctx)})
        if request.method == "GET" and request.path == "/state":
            return Response.json(await snapshot(ctx))
        return Response(status=404)
