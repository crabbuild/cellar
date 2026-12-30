# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import json

from cellule import Request, Response


async def fetch(request, ctx):
    _, name, action = request.path.split("/", 2)
    if name not in ("kept", "cancelled"):
        return Response(status=404)
    return await ctx.namespace("ALARMS").get_by_name(name).fetch(
        Request("http://alarm-probe/" + action, request.method)
    )


class AlarmProbe:
    async def fetch(self, request, ctx):
        storage = ctx.storage
        if request.method == "POST" and request.path.startswith("/arm/"):
            due = int(request.path.removeprefix("/arm/"))
            assert due > await ctx.now_ms()
            await storage.put_json("due", due)
            await storage.set_alarm(due)
            assert await storage.get_alarm() == due
            await storage.sync()
        elif request.method == "POST" and request.path == "/delete":
            assert await storage.get_alarm() == await storage.get_json("due")
            await storage.delete_alarm()
            assert await storage.get_alarm() is None
            await storage.sync()
        elif request.method != "GET" or request.path != "/state":
            return Response(status=404)
        return Response.json({
            "scope": ctx.identity.scope,
            "due": await storage.get_json("due"),
            "alarm": await storage.get_alarm(),
            "calls": await storage.get_json("calls", []),
            "completed": await storage.get_json("completed"),
        })

    async def alarm(self, scheduled_ms, ctx):
        storage = ctx.storage
        assert await storage.get_alarm() is None
        assert await storage.get_json("due") == scheduled_ms
        calls = await storage.read_json("calls")
        await storage.apply(
            checks={"calls": calls},
            puts={"calls": (calls.value if calls.present else []) + [scheduled_ms]},
        )
        await storage.sync()
        # Publish the already proven state to the test's independent observer.
        target = await ctx.var("ALARM_OBSERVER")
        event = json.dumps({"name": ctx.identity.name, "scope": ctx.identity.scope,
                            "scheduled_ms": scheduled_ms, "calls": await storage.get_json("calls")})
        reply = await ctx.fetch_stream(Request(
            target, "POST", event, [("content-type", "application/json")],
        ))
        assert reply.status == 204
        await reply.cancel()
        # Leave the final marker under the callback's completion proof.
        await storage.put_json("completed", scheduled_ms)
