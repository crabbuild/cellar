// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { request, response } from "./sdk.mjs";

export async function fetch(req, ctx) {
  const result = await ctx.cell("ACCOUNTS", "one").fetch(
    request(req.url, { method: req.method, headers: req.headers, body: req.body }),
  );
  return response(result.body, { status: result.status, headers: result.headers });
}
