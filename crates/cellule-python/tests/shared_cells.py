# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""A counter cell on a shared group. It answers the routes of the shared
counter scenario that the JavaScript counter also serves."""

import asyncio
import threading

from cellule import Overloaded, Request, Response, SDKError


_held = None
_admission_lock = threading.Lock()
_admission_hold = None
_admission_visits = 0


def snapshot():
    with _admission_lock:
        return {"application_held": _admission_hold is not None, "target_visits": _admission_visits}


def release_admission():
    with _admission_lock:
        loop, event = _admission_hold
        loop.call_soon_threadsafe(event.set)


async def fetch(request, ctx):
    global _held, _admission_hold
    route = f"{request.method} {request.path}"
    if route == "GET /lifecycle/ready":
        return Response.json(_held is not None and not _held[0].done())
    if route == "POST /lifecycle/cancel":
        assert _held is not None
        return Response.json(_held[0].cancel())
    if route == "POST /lifecycle/try-retired-write":
        assert _held is not None and _held[0].cancelled()
        _, retired = _held
        _held = None
        try:
            await retired.storage.put_json("lifecycle-forbidden", True)
        except SDKError as error:
            return Response.json({"code": error.code, "outcome": error.outcome})
        raise AssertionError("retired context accepted a storage mutation")
    if route == "GET /admission-ready":
        return Response.json(True)
    if route == "GET /hold-application":
        event = asyncio.Event()
        with _admission_lock:
            assert _admission_hold is None
            _admission_hold = (asyncio.get_running_loop(), event)
        try:
            await event.wait()
        finally:
            with _admission_lock:
                _admission_hold = None
        return Response.json(True)
    if request.path == "/admission-target":
        target = ctx.namespace("COUNTERS").get_by_name("bob")
        path = "/admission-attempt" if request.method == "POST" else "/"
        try:
            return await target.fetch(Request("http://counter" + path, method=request.method))
        except Overloaded as error:
            return Response.json({"code": error.code, "outcome": error.outcome})
    return await ctx.namespace("COUNTERS").get_by_name("alice").fetch(
        Request("http://counter" + request.path, method=request.method))


class Counter:
    async def fetch(self, request, ctx):
        global _held, _admission_visits
        route = f"{request.method} {request.path}"
        if route == "POST /lifecycle/hold":
            assert _held is None
            await ctx.storage.put_json("lifecycle-checkpoint", "held")
            await ctx.storage.sync()
            _held = (asyncio.current_task(), ctx)
            await asyncio.Event().wait()
            raise AssertionError("held callback resumed without cancellation")
        if route == "POST /lifecycle/neighbor":
            checkpoint = await ctx.storage.get_json("lifecycle-checkpoint")
            assert checkpoint == "held"
            await ctx.storage.put_json("lifecycle-neighbor", "published")
            await ctx.storage.sync()
            return Response.json(checkpoint)
        if route == "GET /lifecycle/state":
            snapshots = await ctx.storage.read_json_many(
                ["lifecycle-checkpoint", "lifecycle-neighbor", "lifecycle-forbidden"])
            return Response.json({
                "checkpoint": snapshots["lifecycle-checkpoint"].value,
                "neighbor": snapshots["lifecycle-neighbor"].value,
                "forbidden_present": snapshots["lifecycle-forbidden"].present,
            })
        if route in ("POST /increment", "POST /admission-attempt"):
            if route == "POST /admission-attempt":
                with _admission_lock:
                    _admission_visits += 1
            # Captured before dispatch, in this command's turn on the leader.
            snapshot = ctx.initial_storage["count"]
            count = (snapshot.value if snapshot.present else 0) + 1
            await ctx.storage.apply(checks={"count": snapshot}, puts={"count": count})
            await ctx.storage.sync()
            return Response.json({"count": count})
        if route == "POST /alarm":
            await ctx.storage.apply(alarm_at_ms=await ctx.now_ms() + 100)
            return Response.json({"armed": True})
        if route == "POST /stream-closed":
            # The response receipt has no live downstream connection to await.
            try:
                await ctx._call("response.closed")
                return Response.json({"code": None})
            except SDKError as error:
                return Response.json({"code": error.code, "outcome": error.outcome})
        count = await ctx.storage.read_json("count")
        alarms = await ctx.storage.read_json("alarms")
        # The declarative initializer created this table at enrollment.
        visits = await ctx.storage.sql("SELECT count(*) AS n FROM visits")
        return Response.json({
            "count": count.value if count.present else 0,
            "alarms": alarms.value if alarms.present else 0,
            "initialized": len(visits["rows"]) == 1,
        })

    async def alarm(self, scheduled_ms, ctx):
        snapshot = await ctx.storage.read_json("alarms")
        await ctx.storage.apply(
            checks={"alarms": snapshot},
            puts={"alarms": (snapshot.value if snapshot.present else 0) + 1},
        )
