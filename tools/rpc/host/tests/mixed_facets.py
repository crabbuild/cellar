# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import json

from cellule import Request, Response, SDKError


async def fetch(request, ctx):
    try:
        name = request.url.rsplit("/", 1)[-1] or "alice"
        return await ctx.namespace("PARENTS").get_by_name(name).fetch(
            Request("http://parent/", method=request.method))
    except SDKError as error:
        return Response.json({"code": error.code, "outcome": error.outcome}, status=502)


class Parent:
    async def fetch(self, request, ctx):
        before, after = {"class": "JsLedger"}, {"class": "RustLedger"}
        if request.method == "POST":
            old = ctx.facets.get("ledger", before)
            nested = await old.rpc("seed", 41, "RustLedger")
            try:
                await old.rpc("rollback")
            except SDKError:
                pass
            else:
                raise AssertionError("rollback call succeeded")
            old = ctx.facets.get("ledger", before)
            if await old.rpc("inspect") != ["javascript", 41, None, True]:
                raise AssertionError("JavaScript rollback failed")
            await ctx.facets.upgrade("ledger", before, after)
            try:
                await old.rpc("inspect")
            except SDKError as error:
                if error.code != "FacetAborted":
                    raise
            else:
                raise AssertionError("old JavaScript handle still callable")
            return Response.json(nested)
        if request.method == "PUT":
            await ctx.facets.upgrade("ledger", after, before)
            return Response.json(await ctx.facets.get("ledger", before).rpc("inspect"))
        ledger = ctx.facets.get("ledger", after)
        response = await ledger.fetch(Request("http://child/"))
        if json.loads(response.body) != "rust":
            raise AssertionError("wrong replacement")
        return Response.json(await ledger.rpc("inspect"))


class PyLedger:
    async def fetch(self, request, ctx):
        return Response.json("python")

    async def facet_rpc(self, event, ctx):
        if event["method"] == "seed":
            value, target = event["args"]
            due = await ctx.now_ms() + 5000
            await ctx.storage.apply(puts={"n": value}, alarm_at_ms=due)
            nested = ctx.facets.get("nested", {"class": target})
            reply = await nested.fetch(Request("http://nested/"))
            return ["python", json.loads(reply.body), due]
        if event["method"] == "rollback":
            await ctx.storage.apply(puts={"n": 999}, delete_alarm=True)
            raise ValueError("rollback probe")
        if event["method"] == "inspect":
            return [
                "python",
                await ctx.storage.get_json("n"),
                await ctx.storage.get_json("alarm"),
                await ctx.storage.get_alarm() is not None,
            ]
        raise ValueError("unknown method")

    async def alarm(self, scheduled_ms, ctx):
        if await ctx.storage.get_json("alarm") is not None:
            raise AssertionError("duplicate alarm")
        await ctx.storage.put_json("alarm", "python")
