# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

"""The streaming example's Room on a shared group. As in the example, the
stateless handler forwards every room request, upgrades included, with
fetch_stream, and the cell proves each counted message before its echo. The
scenario adds an attachment, an auto-response, a dialed session and the polled
endpoints that refuse; the JavaScript Room serves the same routes and frames."""

import re

from cellule import Response, UnsupportedCapability, WebSocketResponse


async def load(ctx, key, default):
    snapshot = await ctx.storage.read_json(key)
    return snapshot.value if snapshot.present else default


async def store(ctx, **puts):
    await ctx.storage.apply(puts=puts)


async def refused(attempt):
    try:
        await attempt
    except UnsupportedCapability as error:
        return error.outcome == "not_committed"
    return False


class Room:
    async def fetch(self, request, ctx):
        path = request.path
        if path.endswith("/sse-open"):
            session, response = await ctx.open_sse(["room"])
            await store(ctx, sse=session.id)
            await session.send("welcome")
            return response
        if path.endswith("/sse-send"):
            id = await load(ctx, "sse", None)
            sessions = await ctx.sse_sessions("room")
            if len(sessions) != 1 or sessions[0].id != id:
                raise RuntimeError("wrong SSE owner")
            session = ctx.sse_session(id)
            await session.send("after\nmove")
            await session.close()
            return Response.json(True)
        if path.endswith("/state"):
            return Response.json({
                "messages": await load(ctx, "messages", 0),
                "upgrades": await load(ctx, "upgrades", 0),
                "closes": await load(ctx, "closes", 0),
                "closed": await load(ctx, "closed", None),
            })
        if path.endswith("/dialed"):
            return Response.json({
                "opens": await load(ctx, "opens", 0),
                "opened": await load(ctx, "opened", None),
                "echoed": await load(ctx, "echoed", []),
            })
        if path.endswith("/polled"):
            # Shared cells use invocation delivery only. The facade offers no
            # polled accept, so the scenario sends that operation itself.
            socket = await ctx.websocket_pair()
            return Response.json({
                "accept": await refused(socket.accept()),
                "polled": await refused(ctx._call(
                    "websocket.accept", id=socket.id, hibernating=False, tags=[], polled=True)),
            })
        if path.endswith("/dial"):
            socket = await ctx.connect_websocket(await ctx.var("ECHO_URL"), ["echo.v1"])
            await store(ctx, dialed=socket.id)
            # Leaves with the open, after this command's writes are proven.
            await socket.send("cell hello")
            return Response.json({"dialed": (await socket.info())["protocol"]})
        if path.endswith("/dial-send"):
            await ctx.websocket(await load(ctx, "dialed", None)).send("after move")
            return Response.json({"sent": True})
        if path.endswith("/sync"):
            # A durable write orders after every earlier command's proof.
            await store(ctx, synced=await load(ctx, "synced", 0) + 1)
            await ctx.storage.sync()
            return Response.json({"synced": True})
        if path.endswith("/stamps"):
            # Each session's auto-response time as the leader knows it.
            stamps = {}
            for socket in await ctx.websockets("room"):
                stamps[socket.id] = await socket.auto_response_timestamp()
            return Response.json(stamps)
        await store(ctx, upgrades=await load(ctx, "upgrades", 0) + 1)
        socket = await ctx.websocket_pair()
        await socket.accept(hibernating=True, tags=["room"])
        await socket.set_attachment({"seen": 0})
        # Leaves only after this upgrade's writes are proven.
        await socket.send("welcome")
        return WebSocketResponse(socket)

    async def websocket_open(self, event, ctx):
        info = await ctx.websocket(event["id"]).info()
        await store(
            ctx,
            opens=await load(ctx, "opens", 0) + 1,
            opened=event["protocol"] if info["protocol"] == event["protocol"] else None,
        )

    async def websocket_message(self, event, ctx):
        text = event["data"]
        if not isinstance(text, str):
            raise TypeError("text frames only")
        if event["id"] == await load(ctx, "dialed", None):
            # The echo server's frames are recorded, never answered.
            await store(ctx, echoed=[*await load(ctx, "echoed", []), text])
            return
        socket = ctx.websocket(event["id"])
        if text == "auto":
            await ctx.set_websocket_auto_response(["ping", "pong"])
            await socket.send("auto-set")
        elif text == "count":
            await socket.send(f"sockets:{len(await ctx.websockets('room'))}")
        elif text == "tags":
            await socket.send("tags:" + ",".join(await socket.tags()))
        elif text == "broadcast":
            for peer in await ctx.websockets("room"):
                await peer.send("broadcast")
        elif text == "seen":
            seen = (await socket.get_attachment())["seen"] + 1
            await socket.set_attachment({"seen": seen})
            await socket.send(f"seen:{seen}")
        else:
            messages = await load(ctx, "messages", 0) + 1
            await store(ctx, messages=messages)
            await ctx.storage.sync()
            await socket.send(f"{messages}:{text}")

    async def websocket_close(self, event, ctx):
        await store(ctx, closes=await load(ctx, "closes", 0) + 1, closed=event["code"])


async def fetch(request, ctx):
    # The example's stateless handler: preserve the native live response so
    # upgrades cross the namespace hop.
    room = re.fullmatch(r"/rooms/([\w-]{1,64})/[\w-]+", request.path, flags=re.ASCII)
    if not room:
        return Response("Use /rooms/NAME/ROUTE", 404)
    return await ctx.namespace("ROOMS").get_by_name(room[1]).fetch_stream(request)
