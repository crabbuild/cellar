# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

from cellule import Request, Response


async def fetch(request, ctx):
    return await ctx.namespace("PROBES").get_by_name("observer").fetch(
        Request("http://cron-probe" + request.path, request.method)
    )


class CronProbe:
    async def fetch(self, request, ctx):
        database = ctx.sql("DB")
        if request.method == "POST" and request.path == "/setup":
            await database.query(
                "CREATE TABLE effects (expression TEXT, occurrence INTEGER, "
                "PRIMARY KEY(expression, occurrence))"
            )
        elif request.method != "GET" or request.path != "/effects":
            return Response(status=404)
        return Response.json((await database.query(
            "SELECT expression, occurrence FROM effects ORDER BY expression, occurrence"
        ))["results"])


async def scheduled(event, ctx):
    await ctx.sql("DB").query("INSERT INTO effects VALUES (?, ?)",
                              [event.cron, event.scheduled_ms])
    await event.no_retry()
    raise RuntimeError("decline retry after committing the scheduled effect")
