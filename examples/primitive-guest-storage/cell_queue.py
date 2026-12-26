# Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.


async def fetch(request, ctx):
    return await ctx.namespace("ACCOUNTS").get_by_name("one").fetch(request)
