// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { jsonResponse, request, response, streamResponse } from "@cellar/sdk";

const CHECKPOINT = "lifecycle-checkpoint";
const NEIGHBOR = "lifecycle-neighbor";
const FORBIDDEN = "lifecycle-forbidden";
const PROFILE = "lifecycle-profile";
// Keep the original handle to test that retirement revokes its authority.
/** @type {import("@cellar/sdk").Context["storage"] | undefined} */
let parkedStorage;
/** @type {(() => void) | undefined} */
let releaseProfile;

/** @param {string} url */
function pathOf(url) {
  return url.replace(/^https?:\/\/[^/]+/, "");
}

/** @param {import("@cellar/sdk").Json} result */
function sqlRows(result) {
  if (result === null || typeof result !== "object" || Array.isArray(result) || !Array.isArray(result.results))
    throw new TypeError("missing SQL result rows");
  return result.results;
}

/**
 * @param {string} path
 * @param {import("@cellar/sdk").Request} req
 * @param {import("@cellar/sdk").Context} ctx
 */
async function sqlBinding(path, req, ctx) {
  const database = ctx.sql("DB");
  if (req.method === "POST" && path === "/sql-retry/setup") {
    await database.query("CREATE TABLE guest_operations (id TEXT PRIMARY KEY, delta INTEGER, result INTEGER)");
    return jsonResponse({ ready: true });
  }
  if (req.method === "GET" && path === "/sql-retry/state") {
    return jsonResponse(sqlRows(await database.query("SELECT id, delta, result FROM guest_operations ORDER BY id")));
  }
  if (req.method !== "POST" || path !== "/sql-retry/write")
    return jsonResponse({ error: "unknown SQL operation" }, { status: 404 });
  let operation;
  try {
    operation = req.json();
  } catch {
    return jsonResponse({ error: "invalid SQL operation" }, { status: 400 });
  }
  if (operation === null || typeof operation !== "object" || Array.isArray(operation) ||
      typeof operation.id !== "string" || !/^[a-z0-9-]{1,64}$/.test(operation.id) ||
      typeof operation.delta !== "number" || !Number.isSafeInteger(operation.delta) ||
      operation.delta < 1 || operation.delta > 100)
    return jsonResponse({ error: "invalid SQL operation" }, { status: 400 });
  const { id, delta } = operation;
  const inserted = sqlRows(await database.query(
    "INSERT OR IGNORE INTO guest_operations SELECT ?, ?, COALESCE(SUM(delta), 0) + ? FROM guest_operations " +
      "RETURNING id, delta, result", [id, delta, delta],
  ));
  if (inserted.length === 1) return jsonResponse(inserted[0]);
  const [original] = sqlRows(await database.query("SELECT id, delta, result FROM guest_operations WHERE id=?", [id]));
  if (!original || typeof original !== "object" || Array.isArray(original) || original.delta !== delta)
    return jsonResponse({ error: "operation identity conflict" }, { status: 409 });
  return jsonResponse(original);
}

/**
 * @param {string} operation
 * @param {import("@cellar/sdk").Context} ctx
 */
async function lifecycleCell(operation, { storage }) {
  switch (operation) {
    case "POST /lifecycle/hold": {
      const checkpoint = await storage.read(CHECKPOINT);
      if (checkpoint.present || parkedStorage)
        return jsonResponse({ error: "lifecycle checkpoint already used" }, { status: 409 });
      await storage.apply({ checks: { [CHECKPOINT]: checkpoint }, puts: { [CHECKPOINT]: "held" } });
      await storage.sync();
      parkedStorage = storage;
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
    case "POST /lifecycle/profile": {
      const original = await storage.read(PROFILE);
      if (original.present) return jsonResponse({ error: "profile already used" }, { status: 409 });
      await storage.apply({ checks: { [PROFILE]: original }, puts: { [PROFILE]: "parked" } });
      await storage.sync();
      await new Promise((resolve) => {
        releaseProfile = () => resolve(undefined);
      });
      await storage.apply({ puts: { [PROFILE]: "resumed" } });
      return jsonResponse("resumed");
    }
    case "GET /lifecycle/profile":
      return jsonResponse((await storage.read(PROFILE)).value);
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

/** @param {import("@cellar/sdk").Request} req */
function counterOperation(req) {
  let value;
  try {
    value = req.json();
  } catch {
    return undefined;
  }
  if (value === null || typeof value !== "object" || Array.isArray(value)) return undefined;
  const { id, delta } = value;
  if (typeof id !== "string" || !/^[a-z0-9-]{1,64}$/.test(id) ||
      typeof delta !== "number" || !Number.isSafeInteger(delta) || delta < 1 || delta > 100)
    return undefined;
  return { id, delta };
}

/**
 * @param {import("@cellar/sdk").Request} req
 * @param {import("@cellar/sdk").Context} ctx
 * @param {boolean} streamed
 */
async function callPeer(req, ctx, streamed) {
  const operation = counterOperation(req);
  if (!operation) return jsonResponse({ error: "invalid operation" }, { status: 400 });
  const peer = ctx.cell("PEERS", "one");
  const child = request(`http://storage-peer/named-child/${streamed ? "stream" : "buffered"}`, {
    method: "POST",
    headers: [["content-type", "application/json"]],
    body: JSON.stringify(operation),
  });
  if (!streamed) {
    const result = await peer.fetch(child);
    return response(result.body, { status: result.status, headers: result.headers });
  }
  const result = await peer.fetchStream(child);
  const bytes = [];
  for await (const chunk of result.chunks()) {
    for (const byte of chunk) bytes.push(byte);
  }
  return response(new Uint8Array(bytes), { status: result.status, headers: result.headers });
}

/** @param {import("@cellar/sdk").Json} value @param {boolean} streamed */
function counterReply(value, streamed) {
  if (!streamed) return jsonResponse(value);
  const body = JSON.stringify(value);
  return streamResponse([body.slice(0, 1), body.slice(1)], {
    headers: [["content-type", "application/json"]],
  });
}

class StorageProbe {
  /**
   * @param {import("@cellar/sdk").Request} req
   * @param {import("@cellar/sdk").Context} ctx
   */
  async fetch(req, ctx) {
    const path = pathOf(req.url);
    if (path.startsWith("/sql-retry/")) return sqlBinding(path, req, ctx);
    if (path.startsWith("/lifecycle/")) return lifecycleCell(`${req.method} ${path}`, ctx);
    if (path === "/named-retry/buffered" || path === "/named-retry/stream")
      return callPeer(req, ctx, path === "/named-retry/stream");
    if (req.method === "GET") {
      const snapshot = await ctx.storage.read("count");
      return jsonResponse({ count: counterValue(snapshot), writes: await writeCount(ctx) });
    }
    if (req.method !== "POST")
      return jsonResponse({ error: "method not allowed" }, { status: 405 });

    const operation = counterOperation(req);
    if (!operation) return jsonResponse({ error: "invalid operation" }, { status: 400 });
    const { id, delta } = operation;
    const streamed = path === "/named-child/stream";

    const key = `operation/${id}`;
    const recorded = await ctx.storage.read(key);
    if (recorded.present) {
      const original = recorded.value;
      if (original === null || typeof original !== "object" || Array.isArray(original))
        throw new TypeError("invalid stored operation");
      if (original.delta !== delta)
        return jsonResponse({ error: "operation identity conflict" }, { status: 409 });
      return counterReply(original.result, streamed);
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
    return counterReply(result, streamed);
  }
}

export const cells = { StorageProbe, StoragePeer: StorageProbe };

/**
 * @param {import("@cellar/sdk").Request} req
 * @param {import("@cellar/sdk").Context} ctx
 */
export async function fetch(req, ctx) {
  const path = pathOf(req.url);
  if (path === "/lifecycle/ready" && req.method === "GET") return jsonResponse(parkedStorage !== undefined);
  if (path === "/lifecycle/profile-ready" && req.method === "GET") return jsonResponse(releaseProfile !== undefined);
  if (path === "/lifecycle/profile-release" && req.method === "POST") {
    const release = releaseProfile;
    releaseProfile = undefined;
    release?.();
    return jsonResponse(release !== undefined);
  }
  if (path === "/lifecycle/try-retired-write" && req.method === "POST") {
    const retired = parkedStorage;
    if (!retired) return jsonResponse({ error: "no parked callback" }, { status: 409 });
    parkedStorage = undefined;
    try {
      await retired.apply({ puts: { [FORBIDDEN]: true } });
    } catch (error) {
      if (error instanceof Error && "code" in error && typeof error.code === "string" &&
          "outcome" in error && typeof error.outcome === "string")
        return jsonResponse({ code: error.code, outcome: error.outcome });
      throw error;
    }
    throw new Error("retired callback accepted a storage mutation");
  }
  if (path === "/sql-retry/setup" || path === "/sql-retry/state")
    return sqlBinding(path, req, ctx);
  if (path === "/named-retry/buffered" || path === "/named-retry/stream") {
    if (req.method !== "POST") return jsonResponse({ error: "method not allowed" }, { status: 405 });
    return fetchCell(req, ctx, "PROBES", "one", path);
  }
  if (path.startsWith("/lifecycle/") || path.startsWith("/sql-retry/"))
    return fetchCell(req, ctx, "PROBES", "one", path);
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
