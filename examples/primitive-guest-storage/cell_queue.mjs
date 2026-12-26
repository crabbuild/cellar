// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

export async function fetch(request, ctx) {
  return ctx.cell("ACCOUNTS", "one").fetch(request);
}
