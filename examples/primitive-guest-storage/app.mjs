// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { jsonResponse, request, response } from "@cellar/sdk";

const CHECKPOINT = "lifecycle-checkpoint";
const NEIGHBOR = "lifecycle-neighbor";
const FORBIDDEN = "lifecycle-forbidden";
// The fixture marks a checkpoint on the process that owns the parked callback.
let parked = false;

/** @param {string} url */
function pathOf(url) {
  return url.replace(/^https?:\/\/[^/]+/, "");
}

/**
 * @param {string} operation
 * @param {import("@cellar/sdk").Context} ctx
 */
async function lifecycleCell(operation, { storage }) {
  switch (operation) {
    case "POST /lifecycle/hold": {
      const checkpoint = await storage.read(CHECKPOINT);
      if (checkpoint.present || parked)
        return jsonResponse({ error: "lifecycle checkpoint already used" }, { status: 409 });
      await storage.apply({ checks: { [CHECKPOINT]: checkpoint }, puts: { [CHECKPOINT]: "held" } });
      await storage.sync();
      parked = true;
      await new Promise(() => {});
      throw new Error("parked callback completed without cancellation");
    }
    case "POST /lifecycle/neighbor": {
      const checkpoint = await storage.read(CHECKPOINT);
      const neighbor = await storage.read(NEIGHBOR);
      if (checkpoint.value !== "held" || neighbor.present)
        return jsonResponse({ error: "expected a parked writer and no neighbor" }, { status: 409 });
      await storage.apply({
        checks: { [CHECKPOINT]: checkpoint, [NEIGHBOR]: neighbor },
        puts: { [NEIGHBOR]: "published" },
      });
      await storage.sync();
      return jsonResponse(checkpoint.value);
    }
    case "GET /lifecycle/state":
      return jsonResponse({
        checkpoint: (await storage.read(CHECKPOINT)).value,
        neighbor: (await storage.read(NEIGHBOR)).value,
        forbidden_present: (await storage.read(FORBIDDEN)).present,
      });
    default:
      return jsonResponse({ error: "unknown lifecycle operation" }, { status: 404 });
  }
}

/** @param {import("@cellar/sdk").Snapshot} snapshot */
function counterValue(snapshot) {
  if (!snapshot.present) return 0;
  if (typeof snapshot.value !== "number" || !Number.isSafeInteger(snapshot.value))
    throw new TypeError("invalid stored counter");
  return snapshot.value;
}

/** @param {import("@cellar/sdk").Context} ctx */
async function writeCount(ctx) {
  const { rows } = await ctx.storage.sql("SELECT COUNT(*) FROM updates");
  const count = rows[0]?.[0];
  if (typeof count !== "number" || !Number.isSafeInteger(count))
    throw new TypeError("invalid SQL write count");
  return count;
}

class StorageProbe {
  /**
   * @param {import("@cellar/sdk").Request} req
   * @param {import("@cellar/sdk").Context} ctx
   */
  async fetch(req, ctx) {
    const path = pathOf(req.url);
    if (path.startsWith("/lifecycle/")) return lifecycleCell(`${req.method} ${path}`, ctx);
    if (req.method === "GET") {
      const snapshot = await ctx.storage.read("count");
      return jsonResponse({ count: counterValue(snapshot), writes: await writeCount(ctx) });
    }
    if (req.method !== "POST")
      return jsonResponse({ error: "method not allowed" }, { status: 405 });

    let value;
    try {
      value = req.json();
    } catch {
      return jsonResponse({ error: "invalid operation" }, { status: 400 });
    }
    if (value === null || typeof value !== "object" || Array.isArray(value))
      return jsonResponse({ error: "invalid operation" }, { status: 400 });
    const { id, delta } = value;
    if (
      typeof id !== "string" ||
      !/^[a-z0-9-]{1,64}$/.test(id) ||
      typeof delta !== "number" ||
      !Number.isSafeInteger(delta) ||
      delta < 1 ||
      delta > 100
    )
      return jsonResponse({ error: "invalid operation" }, { status: 400 });

    const key = `operation/${id}`;
    const recorded = await ctx.storage.read(key);
    if (recorded.present) {
      const original = recorded.value;
      if (original === null || typeof original !== "object" || Array.isArray(original))
        throw new TypeError("invalid stored operation");
      if (original.delta !== delta)
        return jsonResponse({ error: "operation identity conflict" }, { status: 409 });
      return jsonResponse(original.result);
    }

    const snapshot = await ctx.storage.read("count");
    const result = { count: counterValue(snapshot) + delta, writes: (await writeCount(ctx)) + 1 };
    if (!Number.isSafeInteger(result.count))
      return jsonResponse({ error: "counter is full" }, { status: 409 });
    // The original response and SQL write share the invocation's committed root.
    await ctx.storage.apply({
      checks: { count: snapshot, [key]: recorded },
      puts: { count: result.count, [key]: { delta, result } },
    });
    await ctx.storage.sql("INSERT INTO updates (id, delta) VALUES (?, ?)", [id, delta]);
    await ctx.storage.sync();
    return jsonResponse(result);
  }
}

export const cells = { StorageProbe, StoragePeer: StorageProbe };

/**
 * @param {import("@cellar/sdk").Request} req
 * @param {import("@cellar/sdk").Context} ctx
 */
export async function fetch(req, ctx) {
  const path = pathOf(req.url);
  if (path === "/lifecycle/ready" && req.method === "GET") return jsonResponse(parked);
  if (path.startsWith("/lifecycle/")) return fetchCell(req, ctx, "PROBES", "one", path);
  const route = /^https?:\/\/[^/]+\/(cells|peer-cells)\/([a-z0-9-]{1,32})$/.exec(req.url);
  if (!route) return jsonResponse({ error: "unknown cell route" }, { status: 404 });
  const [, group, name] = route;
  return fetchCell(req, ctx, group === "cells" ? "PROBES" : "PEERS", name, "/");
}

/**
 * @param {import("@cellar/sdk").Request} req
 * @param {import("@cellar/sdk").Context} ctx
 * @param {string} binding
 * @param {string} name
 * @param {string} path
 */
async function fetchCell(req, ctx, binding, name, path) {
  const result = await ctx.cell(binding, name).fetch(
    request("http://storage-probe" + path, { method: req.method, headers: req.headers, body: req.body }),
  );
  return response(result.body, { status: result.status, headers: result.headers });
}
