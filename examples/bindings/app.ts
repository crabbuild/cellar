// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import {
  jsonResponse,
  request,
  response,
  type Cell,
  type CelluleError,
  type Context,
  type FetchOutput,
  type Request,
} from "@cellule/sdk";

// A lost response may follow a committed write. Only a definite conflict
// allows a handler to say the change was not applied.
function isConflict(error: unknown): boolean {
  const failure = error as CelluleError;
  return failure?.code === "Conflict" && failure.outcome === "not_committed";
}

/** Each selected cell gets its own durable count, regardless of binding alias. */
export class Counter implements Cell {
  async fetch(req: Request, ctx: Context): Promise<FetchOutput> {
    if (req.method !== "GET" && req.method !== "POST") {
      return jsonResponse({ error: "use GET or POST" }, { status: 405 });
    }

    const snapshot = await ctx.storage.read("count");
    let count = snapshot.present ? snapshot.value : 0;

    if (
      typeof count !== "number" ||
      !Number.isSafeInteger(count) ||
      count < 0
    ) {
      throw new Error("stored count is not a nonnegative safe integer");
    }

    if (req.method === "POST") {
      if (count === Number.MAX_SAFE_INTEGER) {
        return jsonResponse({ error: "counter limit" }, { status: 409 });
      }

      try {
        // Compare and update in one native transaction. An await between a
        // read and write must not allow concurrent callers to lose increments.
        await ctx.storage.apply({
          checks: { count: snapshot },
          puts: { count: count + 1 },
        });
      } catch (error) {
        if (isConflict(error)) {
          return jsonResponse(
            { error: "concurrent update; increment not applied" },
            { status: 409 },
          );
        }

        // A lost response may follow a committed write. Do not retry it here.
        throw error;
      }

      await ctx.storage.sync();
      count += 1;
    }

    if (!ctx.identity) {
      throw new Error("counter requires a cell identity");
    }

    return jsonResponse({
      class: ctx.identity.class,
      name: ctx.identity.name,
      scope: ctx.identity.scope,
      count,
    });
  }
}

// The implementation is shared; the configured class gives it separate state.
export class OtherCounter extends Counter {}

function pathOf(req: Request): string {
  return req.url.split("?")[0].replace(/^https?:\/\/[^/]+/, "");
}

export class Cart implements Cell {
  async fetch(req: Request, ctx: Context): Promise<FetchOutput> {
    const snapshot = await ctx.storage.read("items");
    const items = snapshot.present ? snapshot.value : { book: 0, mug: 0 };
    if (
      !items ||
      typeof items !== "object" ||
      Array.isArray(items) ||
      ![items.book, items.mug].every(
        (n) => typeof n === "number" && Number.isSafeInteger(n) && n >= 0,
      )
    ) {
      throw new Error("invalid cart quantities");
    }
    if (req.method === "GET") return jsonResponse(items);

    const item = pathOf(req).split("/").pop();
    if (item !== "book" && item !== "mug") {
      return jsonResponse({ error: "unknown item" }, { status: 404 });
    }
    const quantity = items[item];
    if (typeof quantity !== "number" || quantity === Number.MAX_SAFE_INTEGER) {
      return jsonResponse({ error: "cart limit" }, { status: 409 });
    }

    const updated = { ...items, [item]: quantity + 1 };
    try {
      await ctx.storage.apply({
        checks: { items: snapshot },
        puts: { items: updated },
      });
    } catch (error) {
      if (!isConflict(error)) throw error;
      return jsonResponse({ error: "cart changed" }, { status: 409 });
    }
    await ctx.storage.sync();
    return jsonResponse(updated);
  }
}

export const cells = { Counter, OtherCounter, Cart };

/** Resolve an application-approved binding name and forward to its named cell. */
export async function fetch(req: Request, ctx: Context): Promise<FetchOutput> {
  if (req.method !== "GET" && req.method !== "POST") {
    return jsonResponse({ error: "use GET or POST" }, { status: 405 });
  }

  const path = pathOf(req);
  const cart = /^\/carts\/([A-Za-z0-9_-]{1,64})(?:\/(book|mug))?$/.exec(path);
  if (cart && (req.method === "POST") === Boolean(cart[2])) {
    return forward(req, ctx, "CARTS", cart[1]);
  }
  const route = /^\/bindings\/([^/]+)\/([^/]*)$/.exec(path);

  if (!route) {
    return jsonResponse({ error: "unknown route" }, { status: 404 });
  }

  const [, binding, name] = route;

  if (!["COUNTERS", "COUNTER_ALIAS", "OTHER_COUNTERS"].includes(binding)) {
    return jsonResponse({ error: "unknown binding" }, { status: 404 });
  }

  if (!/^[A-Za-z0-9_-]{1,64}$/.test(name)) {
    return jsonResponse({ error: "invalid cell name" }, { status: 400 });
  }

  return forward(req, ctx, binding, name);
}

async function forward(
  req: Request,
  ctx: Context,
  binding: string,
  name: string,
) {
  const cell = ctx.cell(binding, name);
  const result = await cell.fetch(
    request(req.url, {
      method: req.method,
      headers: req.headers,
      body: req.body,
    }),
  );

  // Nested fetch returns decoded bytes; encode them as a handler response.
  return response(result.body, {
    status: result.status,
    headers: result.headers,
  });
}
