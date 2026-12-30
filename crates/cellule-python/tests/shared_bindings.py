# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

from json import loads

from cellule import Request, Response


async def fetch(request, ctx):
    return await ctx.namespace("PROBES").get_by_name("source").fetch(
        Request("http://probe" + request.path, request.method)
    )


class BindingProbe:
    async def fetch(self, request, ctx):
        path = request.path
        db = ctx.sql("DB")
        if path == "/value":
            return Response.json({"value": 7})
        if path == "/chunk":
            return Response("chunk")
        if path in ("/setup", "/setup/deliveries"):
            if path == "/setup":
                await db.query("CREATE TABLE writes (id TEXT PRIMARY KEY)")
            await db.query("CREATE TABLE deliveries (id TEXT NOT NULL)")
            return Response.json({"ready": True})
        if path == "/children":
            child = ctx.namespace("PROBES").get_by_name("child")
            buffered = await child.fetch(Request("http://probe/value"))
            stream = await child.fetch_stream(Request("http://probe/chunk"))
            assert buffered.status == 200 and stream.status == 200
            body = bytearray()
            async for chunk in stream.chunks():
                body.extend(chunk)
            return Response.json({
                "buffered": loads(buffered.body)["value"],
                "streamed": body.decode(),
            })
        key = path.rsplit("/", 1)[-1]
        if path.startswith("/cron/"):
            return Response.json({"event": await ctx.kv("CACHE").get(f"cron/{key}")})
        if path.startswith("/only-queue/"):
            await ctx.queue("JOBS").send({"key": key})
            return Response.json({"queued": key})
        if path.startswith("/delivery-count/"):
            deliveries = await db.query("SELECT count(*) AS count FROM deliveries WHERE id = ?", [key])
            return Response.json({"delivered": int(deliveries["results"][0]["count"])})
        if path.startswith("/write/"):
            await db.query("INSERT INTO writes VALUES (?)", [key])
            await ctx.kv("CACHE").put(key, {"value": key})
            await ctx.queue("JOBS").send({"key": key})
            return Response.json({"queued": key})
        if path.startswith("/state/"):
            writes = await db.query("SELECT count(*) AS count FROM writes WHERE id = ?", [key])
            deliveries = await db.query("SELECT count(*) AS count FROM deliveries WHERE id = ?", [key])
            return Response.json({
                "writes": int(writes["results"][0]["count"]),
                "kv": await ctx.kv("CACHE").get(key),
                "delivered": int(deliveries["results"][0]["count"]),
            })
        raise ValueError("unexpected probe path")


async def queue(batch, ctx):
    for message in batch.messages:
        await ctx.sql("DB").query("INSERT INTO deliveries VALUES (?)", [message.body["key"]])
        await message.ack()


async def scheduled(event, ctx):
    await ctx.kv("CACHE").put(f"cron/{event.scheduled_ms}", {
        "expression": event.cron,
        "scheduled_ms": event.scheduled_ms,
    })
