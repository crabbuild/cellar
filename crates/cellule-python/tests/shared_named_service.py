# Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import asyncio

from cellule import Response


entered = 0
cancelled = 0
exited = 0
recovered = 0


async def fetch(request, ctx):
    global entered, cancelled, exited, recovered
    if request.path == "/state":
        return Response.json(dict(entered=entered, cancelled=cancelled, exited=exited,
                                  recovered=recovered))
    if request.path == "/hold":
        assert request.method == "POST"
        entered += 1
        try:
            await asyncio.Event().wait()
            raise AssertionError("held service unexpectedly resumed")
        except asyncio.CancelledError:
            cancelled += 1
            raise
        finally:
            exited += 1
    if request.path == "/recover":
        assert request.method == "PATCH"
        assert request.body == bytes([0, 255, 128, 42])
        assert [value for name, value in request.headers if name == "x-service"] == ["ordinary"]
        recovered += 1
        return Response(request.body, status=201, headers=[("x-provider", "cpython")])
    return Response(status=404)
