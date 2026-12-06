# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

"""A parent cell with a Ledger facet and a nested audit facet. It answers the
routes of the shared facet scenario that the JavaScript parent also serves."""

import json

from cellar import Request, Response, SDKError


LEDGER = {"class": "Ledger", "id": "account"}


async def call(facet, method, route):
    response = await facet.fetch(Request("http://facet" + route, method=method))
    if response.status != 200:
        raise AssertionError(f"facet status {response.status}")
    return json.loads(response.body)


async def counter(ctx, key):
    snapshot = await ctx.storage.read_json(key)
    value = (snapshot.value if snapshot.present else 0) + 1
    await ctx.storage.apply(checks={key: snapshot}, puts={key: value})
    return value


async def read(ctx, key):
    return await ctx.storage.get_json(key, 0)


async def fetch(request, ctx):
    return await ctx.namespace("PARENTS").get_by_name("alice").fetch(
        Request("http://parent" + request.path, method=request.method))


class Parent:
    async def fetch(self, request, ctx):
        route = f"{request.method} {request.path}"

        def ledger():
            return ctx.facets.get("ledger", LEDGER)

        if route == "POST /deposit":
            deposits = await counter(ctx, "deposits")
            child = await call(ledger(), "POST", "/add")
            return Response.json({"deposits": deposits, **child})
        if route == "POST /fail":
            code = None
            try:
                await call(ledger(), "POST", "/fail")
            except SDKError as error:
                code = error.code
            # The failed child wrote before raising; its writes rolled back.
            await ctx.facets.abort("ledger", "after failure")
            child = await call(ledger(), "GET", "/balance")
            return Response.json({"code": code, "balance": child["balance"]})
        if route == "POST /abort":
            old = ledger()
            await call(old, "GET", "/balance")
            await ctx.facets.abort("ledger", "retired")
            stale = None
            try:
                await call(old, "GET", "/balance")
            except SDKError as error:
                stale = error.code
            child = await call(ledger(), "GET", "/balance")
            return Response.json({"stale": stale, "balance": child["balance"]})
        if route == "POST /delete":
            async def startup():
                return {"class": "Ledger", "id": "scratch"}

            def scratch():
                return ctx.facets.get("scratch", startup)

            before = (await call(scratch(), "POST", "/add"))["balance"]
            await ctx.facets.delete("scratch")
            after = (await call(scratch(), "GET", "/balance"))["balance"]
            await ctx.facets.delete("scratch")
            return Response.json({"before": before, "after": after})
        if route == "POST /unknown":
            try:
                await call(ctx.facets.get("unknown", {"class": "Undeclared"}), "GET", "/")
            except SDKError as error:
                return Response.json({"code": error.code, "outcome": error.outcome})
            raise AssertionError("an undeclared facet class opened")
        child = await call(ledger(), "GET", "/balance")
        return Response.json({"deposits": await read(ctx, "deposits"), **child})


class Ledger:
    async def fetch(self, request, ctx):
        route = f"{request.method} {request.path}"

        def audit():
            return ctx.facets.get("audit", {"class": "Ledger", "id": "audit"})

        if route == "POST /add":
            balance = await counter(ctx, "balance")
            notes = (await call(audit(), "POST", "/note"))["notes"]
            return Response.json({"balance": balance, "notes": notes})
        if route == "POST /note":
            return Response.json({"notes": await counter(ctx, "notes")})
        if route == "GET /notes":
            return Response.json({"notes": await read(ctx, "notes")})
        if route == "POST /fail":
            await ctx.storage.put_json("balance", 1000)
            raise AssertionError("facet rollback probe")
        notes = (await call(audit(), "GET", "/notes"))["notes"]
        return Response.json({"balance": await read(ctx, "balance"), "notes": notes})
