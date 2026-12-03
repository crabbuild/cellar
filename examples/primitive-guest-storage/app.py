# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import re

from cellar import Request, Response


MAX_SAFE_INTEGER = 2**53 - 1
MARKER = "storage-marker"


def counter_value(snapshot):
    if not snapshot.present:
        return 0
    if type(snapshot.value) is not int or abs(snapshot.value) > MAX_SAFE_INTEGER:
        raise ValueError("invalid stored counter")
    return snapshot.value


async def write_count(storage):
    result = await storage.sql("SELECT COUNT(*) FROM updates")
    return result["rows"][0][0]


def snapshot_value(snapshot):
    return {"present": snapshot.present, "value": snapshot.value}


async def readback(ctx):
    initial = ctx.initial_storage
    snapshots = await ctx.storage.read_json_many(["count", MARKER, MARKER])
    return Response.json({
        "initial": {key: snapshot_value(initial[key]) for key in ("count", MARKER)},
        "batch": {key: snapshot_value(snapshot) for key, snapshot in snapshots.items()},
        "marker": await ctx.storage.get_json(MARKER, "absent"),
    })


class StorageProbe:
    async def fetch(self, request, ctx):
        if request.path == "/storage":
            if request.method == "GET":
                return await readback(ctx)
            return Response.json({"error": "method not allowed"}, status=405)
        storage = ctx.storage
        if request.method == "GET":
            snapshot = await storage.read_json("count")
            return Response.json({
                "count": counter_value(snapshot),
                "writes": await write_count(storage),
            })
        if request.method != "POST":
            return Response.json({"error": "method not allowed"}, status=405)

        try:
            value = await request.json()
        except ValueError:
            return Response.json({"error": "invalid operation"}, status=400)
        if not isinstance(value, dict):
            return Response.json({"error": "invalid operation"}, status=400)
        operation, delta = value.get("id"), value.get("delta")
        if (
            not isinstance(operation, str)
            or not re.fullmatch(r"[a-z0-9-]{1,64}", operation)
            or type(delta) not in (int, float)
            or not 1 <= delta <= 100
            or int(delta) != delta
        ):
            return Response.json({"error": "invalid operation"}, status=400)
        delta = int(delta)

        key = f"operation/{operation}"
        recorded = await storage.read_json(key)
        if recorded.present:
            original = recorded.value
            if not isinstance(original, dict):
                raise ValueError("invalid stored operation")
            if original.get("delta") != delta:
                return Response.json({"error": "operation identity conflict"}, status=409)
            return Response.json(original["result"])

        snapshot = await storage.read_json("count")
        count = counter_value(snapshot) + delta
        if count > MAX_SAFE_INTEGER:
            return Response.json({"error": "counter is full"}, status=409)
        result = {"count": count, "writes": (await write_count(storage)) + 1}
        marker = ctx.initial_storage[MARKER]
        # The original response and SQL write share the invocation's committed root.
        await storage.apply(
            checks={"count": snapshot, key: recorded, MARKER: marker},
            puts={"count": count, key: {"delta": delta, "result": result}},
        )
        await storage.sql(
            "INSERT INTO updates (id, delta) VALUES (?, ?)", [operation, delta]
        )
        # The next original write retires the marker. Receipt replay returns
        # above, so it cannot recreate a marker a later operation deleted.
        if marker.present:
            await storage.delete(MARKER)
        else:
            await storage.put_json(MARKER, {"id": operation, "count": count})
        await storage.sync()
        return Response.json(result)


StoragePeer = StorageProbe


async def fetch(request, ctx):
    route = re.fullmatch(r"https?://[^/]+/(cells|peer-cells)/([a-z0-9-]{1,32})(/storage)?", request.url)
    if route is None:
        return Response.json({"error": "unknown cell route"}, status=404)
    group, name, path = route.groups()
    cell = ctx.namespace("PROBES" if group == "cells" else "PEERS").get_by_name(name)
    forwarded = Request(
        "http://storage-probe" + (path or "/"),
        method=request.method,
        body=request.body,
        headers=request.headers,
    )
    return await cell.fetch(forwarded)
