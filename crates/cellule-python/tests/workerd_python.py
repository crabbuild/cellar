# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

from cellule import Response


async def fetch(request, ctx):
    return await ctx.namespace("COUNTERS").get_by_name(request.path[1:]).fetch(request)


class Counter:
    async def fetch(self, request, ctx):
        storage = ctx.storage
        if request.path == "/kv-roundtrip":
            before = await storage.get_json("probe", "missing")
            await storage.put_json("probe", {"version": 1, "values": [False, None, "雪"]})
            saved = await storage.get_json("probe")
            await storage.put_json("probe", 0)
            replaced = await storage.get_json("probe")
            await storage.delete("probe")
            return Response.json([before, saved, replaced, await storage.get_json("probe", "missing")])
        if request.path == "/sql-order":
            await storage.sql("CREATE TABLE items (id INTEGER PRIMARY KEY, value TEXT)")
            for row in [[2, None], [1, "a'b"]]:
                await storage.sql("INSERT INTO items VALUES (?, ?)", row)
            result = await storage.sql("SELECT id, value FROM items ORDER BY id")
            return Response.json(result["rows"])
        raise ValueError("unknown scenario")
