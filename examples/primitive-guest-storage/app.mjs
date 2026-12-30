// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { jsonResponse, request, response, streamResponse } from "@cellule/sdk";

const CHECKPOINT = "lifecycle-checkpoint";
const NEIGHBOR = "lifecycle-neighbor";
const FORBIDDEN = "lifecycle-forbidden";
const PROFILE = "lifecycle-profile";
const ALARM_PROBE = "alarm-probe";
const SQL_NEIGHBOR_PREFIX = "/sql-retry/neighbor/";
const QUEUE_PREFIX = "/queue-retry/";
const QUEUE_NEIGHBOR_PREFIX = "/queue-retry/neighbor/";
const QUEUE_PUBLISHED = "queue-retry/published";
const QUEUE_DELIVERIES = "queue-retry/deliveries";
const QUEUE_SETTLEMENTS = ["ack", "retry", "batch"];
// Each guest queue's publishing and recording cell owns the queue's binding.
/** @type {Record<string, string>} */
const QUEUE_BINDINGS = { one: "QUEUE", two: "QUEUE_NEIGHBOR" };
/** @type {Record<string, string>} */
const QUEUE_OWNERS = { "primitive-guest-q0": "one", "primitive-guest-q1": "two" };
// Keep the original handle to test that retirement revokes its authority.
/** @type {import("@cellule/sdk").Context["storage"] | undefined} */
let parkedStorage;
/** @type {(() => void) | undefined} */
let releaseProfile;

/** @param {string} url */
function pathOf(url) {
  return url.replace(/^https?:\/\/[^/]+/, "");
}

/** @param {import("@cellule/sdk").Json} result */
function sqlRows(result) {
  if (result === null || typeof result !== "object" || Array.isArray(result) || !Array.isArray(result.results))
    throw new TypeError("missing SQL result rows");
  return result.results;
}

/**
 * @param {string} path
 * @param {import("@cellule/sdk").Request} req
 * @param {import("@cellule/sdk").Context} ctx
 * @param {boolean} [neighbor]
 */
async function sqlBinding(path, req, ctx, neighbor = false) {
  const database = ctx.sql(neighbor ? "DB_NEIGHBOR" : "DB");
  const prefix = neighbor ? SQL_NEIGHBOR_PREFIX : "/sql-retry/";
  if (req.method === "POST" && path === prefix + "setup") {
    await database.query("CREATE TABLE guest_operations (id TEXT PRIMARY KEY, delta INTEGER, result INTEGER)");
    return jsonResponse({ ready: true });
  }
  if (req.method === "GET" && path === prefix + "state") {
    return jsonResponse(sqlRows(await database.query("SELECT id, delta, result FROM guest_operations ORDER BY id")));
  }
  if (req.method !== "POST" || path !== prefix + "write")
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
 * @param {import("@cellule/sdk").Snapshot} snapshot
 * @returns {import("@cellule/sdk").Json[]}
 */
function queueRecords(snapshot) {
  if (!snapshot.present) return [];
  if (!Array.isArray(snapshot.value)) throw new TypeError("invalid stored Queue retry records");
  return snapshot.value;
}

/** @param {import("@cellule/sdk").Json} batch */
function deliveryKeys(batch) {
  if (!Array.isArray(batch)) throw new TypeError("invalid Queue delivery batch");
  return batch.map((delivery) => {
    if (delivery === null || typeof delivery !== "object" || Array.isArray(delivery))
      throw new TypeError("invalid Queue delivery");
    const { message, id, attempts, timestamp_ms, decision } = delivery;
    return JSON.stringify([message, id, attempts, timestamp_ms, decision]);
  });
}

/**
 * The publishing and recording cell of one guest queue. A replayed publish
 * returns its record and never sends again. Publishes and delivery records
 * use separate keys, so a delivery can record while a publish is in flight.
 * @param {string} path
 * @param {import("@cellule/sdk").Request} req
 * @param {import("@cellule/sdk").Context} ctx
 */
async function queueCell(path, req, ctx) {
  const binding = QUEUE_BINDINGS[ctx.identity?.name ?? ""];
  if (!binding) return jsonResponse({ error: "unknown Queue retry cell" }, { status: 404 });
  const { storage } = ctx;
  const action = `${req.method} ${path.slice(QUEUE_PREFIX.length)}`;
  if (action === "GET state") {
    return jsonResponse({
      published: queueRecords(await storage.read(QUEUE_PUBLISHED)),
      deliveries: queueRecords(await storage.read(QUEUE_DELIVERIES)),
    });
  }
  const key = action === "POST publish" ? QUEUE_PUBLISHED
    : action === "POST deliveries" ? QUEUE_DELIVERIES : undefined;
  if (!key) return jsonResponse({ error: "unknown Queue operation" }, { status: 404 });
  let input;
  try {
    input = req.json();
  } catch {
    return jsonResponse({ error: "invalid Queue operation" }, { status: 400 });
  }
  const snapshot = await storage.read(key);
  const recorded = queueRecords(snapshot);
  /** @type {import("@cellule/sdk").Json} */
  let record;
  if (key === QUEUE_PUBLISHED) {
    if (input === null || typeof input !== "object" || Array.isArray(input) ||
        typeof input.id !== "string" || !/^[a-z0-9-]{1,64}$/.test(input.id) ||
        typeof input.settle !== "string" || !QUEUE_SETTLEMENTS.includes(input.settle))
      return jsonResponse({ error: "invalid Queue operation" }, { status: 400 });
    const { id, settle } = input;
    const original = recorded.find((published) =>
      published !== null && typeof published === "object" && !Array.isArray(published) && published.id === id);
    if (original !== undefined && original !== null && typeof original === "object" && !Array.isArray(original)) {
      if (original.settle !== settle)
        return jsonResponse({ error: "operation identity conflict" }, { status: 409 });
      return jsonResponse(original);
    }
    // The receipt observer rebuilds this exact body.
    await ctx.queue(binding).send({ id, settle });
    record = { id, settle };
  } else {
    // A redelivered callback records its batch once, keyed by the first member.
    const keys = deliveryKeys(input);
    if (keys.length === 0) return jsonResponse({ error: "invalid Queue delivery" }, { status: 400 });
    const original = recorded.find((batch) => deliveryKeys(batch)[0] === keys[0]);
    if (original !== undefined) {
      if (deliveryKeys(original).join("\n") !== keys.join("\n"))
        return jsonResponse({ error: "delivery identity conflict" }, { status: 409 });
      return jsonResponse(original);
    }
    record = input;
  }
  await storage.apply({ checks: { [key]: snapshot }, puts: { [key]: [...recorded, record] } });
  await storage.sync();
  return jsonResponse(record);
}

/**
 * @param {string} operation
 * @param {import("@cellule/sdk").Context} ctx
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

/** @param {import("@cellule/sdk").Context} ctx */
function alarmIdentity(ctx) {
  const identity = ctx.identity;
  if (!identity || (identity.name !== "one" && identity.name !== "two"))
    throw new Error("invalid alarm probe owner");
  return { name: identity.name, scope: identity.scope };
}

/** @param {unknown} value @returns {value is string} */
function validAlarmAttempt(value) {
  return typeof value === "string" && value.length === 32 && /^[a-f0-9]+$/.test(value);
}

/** @param {import("@cellule/sdk").Snapshot} snapshot */
function alarmRecord(snapshot) {
  if (!snapshot.present) return null;
  const value = snapshot.value;
  if (value === null || typeof value !== "object" || Array.isArray(value) ||
      !validAlarmAttempt(value.attempt) ||
      typeof value.due_ms !== "number" || !Number.isSafeInteger(value.due_ms) || value.due_ms <= 0 ||
      typeof value.deleted !== "boolean" ||
      !Array.isArray(value.fired) || value.fired.length > 1 ||
      (value.fired.length !== 0 && (value.deleted || value.fired[0] !== value.due_ms)) ||
      (value.completed !== null && (value.fired.length !== 1 || value.completed !== value.due_ms)))
    throw new Error("invalid stored alarm probe");
  return { attempt: value.attempt, due_ms: value.due_ms, deleted: value.deleted,
    fired: value.fired, completed: value.completed };
}

/**
 * @param {import("@cellule/sdk").Request} req
 * @param {import("@cellule/sdk").Context} ctx
 * @param {string} action
 */
async function alarmCommand(req, ctx, action) {
  if (req.method !== (action === "state" ? "GET" : "POST"))
    return jsonResponse({ error: "method not allowed" }, { status: 405 });
  const { storage } = ctx;
  const snapshot = await storage.read(ALARM_PROBE);
  let original = alarmRecord(snapshot);
  if (action !== "state") {
    let operation;
    try {
      operation = req.json();
    } catch {
      return jsonResponse({ error: "invalid alarm operation" }, { status: 400 });
    }
    if (operation === null || typeof operation !== "object" || Array.isArray(operation) ||
        !validAlarmAttempt(operation.attempt))
      return jsonResponse({ error: "invalid alarm operation" }, { status: 400 });
    const conflict = () => jsonResponse({ error: "alarm occurrence conflict" }, { status: 409 });
    if (action === "arm") {
      const { attempt, due_ms } = operation;
      if (typeof due_ms !== "number" || !Number.isSafeInteger(due_ms) || due_ms <= 0)
        return jsonResponse({ error: "invalid alarm deadline" }, { status: 400 });
      if (original) {
        if (original.attempt !== attempt || original.due_ms !== due_ms) return conflict();
      } else {
        if (due_ms <= await ctx.now())
          return jsonResponse({ error: "alarm deadline is not in the future" }, { status: 400 });
        original = { attempt, due_ms, deleted: false, fired: [], completed: null };
        await storage.apply({
          checks: { [ALARM_PROBE]: snapshot }, puts: { [ALARM_PROBE]: original }, alarm_at_ms: due_ms,
        });
        await storage.sync();
      }
    } else {
      if (!original || original.attempt !== operation.attempt || original.fired.length !== 0)
        return conflict();
      if (!original.deleted) {
        if (await storage.getAlarm() !== original.due_ms) return conflict();
        original = { ...original, deleted: true };
        await storage.apply({
          checks: { [ALARM_PROBE]: snapshot }, puts: { [ALARM_PROBE]: original }, delete_alarm: true,
        });
        await storage.sync();
      }
    }
  }
  return jsonResponse({
    ...alarmIdentity(ctx),
    attempt: original?.attempt ?? null,
    due_ms: original?.due_ms ?? null,
    alarm_at_ms: await storage.getAlarm(),
    fired: original?.fired ?? [],
    completed: original?.completed ?? null,
  });
}

/**
 * @param {import("@cellule/sdk").Alarm} event
 * @param {import("@cellule/sdk").Context} ctx
 */
async function completeAlarm(event, ctx) {
  const { scheduled_ms } = event;
  const identity = alarmIdentity(ctx);
  const { storage } = ctx;
  let snapshot = await storage.read(ALARM_PROBE);
  let original = alarmRecord(snapshot);
  if (!original || original.deleted || original.due_ms !== scheduled_ms || await storage.getAlarm() !== null)
    throw new Error("alarm probe received an unexpected occurrence");
  if (original.completed === scheduled_ms) return;

  const target = await ctx.variable("ALARM_OBSERVER");
  const token = await ctx.variable("ALARM_OBSERVER_TOKEN");
  if (typeof target !== "string" || /\s/.test(target) || !/^http:\/\/[^/?#]+\/[^#]+$/.test(target) ||
      typeof token !== "string" || token.length === 0 || /\s/.test(token))
    throw new Error("invalid alarm probe observer configuration");

  if (original.fired.length === 0) {
    original = { ...original, fired: [scheduled_ms] };
    await storage.apply({ checks: { [ALARM_PROBE]: snapshot }, puts: { [ALARM_PROBE]: original } });
    snapshot = await storage.read(ALARM_PROBE);
  }
  await storage.sync();
  const reply = await ctx.fetchStream(request(target, {
    method: "POST",
    headers: [["content-type", "application/json"], ["authorization", `Bearer ${token}`]],
    body: JSON.stringify({ ...identity, attempt: original.attempt, scheduled_ms }),
  }));
  try {
    if (reply.status !== 204) throw new Error("alarm probe observer refused the occurrence");
  } finally {
    await reply.cancel();
  }
  await storage.apply({
    checks: { [ALARM_PROBE]: snapshot },
    puts: { [ALARM_PROBE]: { ...original, completed: scheduled_ms } },
  });
}

/** @param {import("@cellule/sdk").Snapshot} snapshot */
function counterValue(snapshot) {
  if (!snapshot.present) return 0;
  if (typeof snapshot.value !== "number" || !Number.isSafeInteger(snapshot.value))
    throw new TypeError("invalid stored counter");
  return snapshot.value;
}

/** @param {import("@cellule/sdk").Context} ctx */
async function writeCount(ctx) {
  const { rows } = await ctx.storage.sql("SELECT COUNT(*) FROM updates");
  const count = rows[0]?.[0];
  if (typeof count !== "number" || !Number.isSafeInteger(count))
    throw new TypeError("invalid SQL write count");
  return count;
}

/** @param {import("@cellule/sdk").Request} req */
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
 * @param {import("@cellule/sdk").Request} req
 * @param {import("@cellule/sdk").Context} ctx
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

/** @param {import("@cellule/sdk").Json} value @param {boolean} streamed */
function counterReply(value, streamed) {
  if (!streamed) return jsonResponse(value);
  const body = JSON.stringify(value);
  return streamResponse([body.slice(0, 1), body.slice(1)], {
    headers: [["content-type", "application/json"]],
  });
}

class StorageProbe {
  /**
   * @param {import("@cellule/sdk").Request} req
   * @param {import("@cellule/sdk").Context} ctx
   */
  async fetch(req, ctx) {
    const path = pathOf(req.url);
    if (path.startsWith("/sql-retry/")) return sqlBinding(path, req, ctx);
    if (path.startsWith(QUEUE_PREFIX)) return queueCell(path, req, ctx);
    if (path.startsWith("/lifecycle/")) return lifecycleCell(`${req.method} ${path}`, ctx);
    const alarm = /^\/alarm-probe\/(arm|delete|state)$/.exec(path);
    if (alarm) return alarmCommand(req, ctx, alarm[1]);
    if (path === "/named-retry/buffered" || path === "/named-retry/stream")
      return callPeer(req, ctx, path === "/named-retry/stream");
    if (path === "/named-shutdown/hold") {
      if (req.method !== "POST") return jsonResponse({ error: "method not allowed" }, { status: 405 });
      // The receipt observer reconstructs this fixed child request.
      const child = request("http://storage-peer/lifecycle/hold", { method: "POST" });
      const result = await ctx.cell("PEERS", "one").fetch(child);
      return response(result.body, { status: result.status, headers: result.headers });
    }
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

  /** @param {import("@cellule/sdk").Alarm} event @param {import("@cellule/sdk").Context} ctx */
  async alarm(event, ctx) {
    await completeAlarm(event, ctx);
  }
}

export const cells = { StorageProbe, StoragePeer: StorageProbe };

/**
 * Record each delivered batch in its queue's cell, then settle it as the
 * publisher asked: per message, or the whole batch on its first and second
 * attempts. A failed record throws before any settlement.
 * @param {import("@cellule/sdk").QueueBatch} batch
 * @param {import("@cellule/sdk").Context} ctx
 */
export async function queue(batch, ctx) {
  const owner = QUEUE_OWNERS[batch.queue];
  if (!owner) throw new Error("unexpected guest Queue");
  const first = batch.messages.every(({ attempts }) => attempts === 1);
  const deliveries = batch.messages.map(({ id: message, attempts, timestamp_ms, body }) => {
    if (body === null || typeof body !== "object" || Array.isArray(body) || typeof body.id !== "string" ||
        typeof body.settle !== "string" || !QUEUE_SETTLEMENTS.includes(body.settle))
      throw new TypeError("invalid guest Queue message");
    const decision = body.settle === "batch" ? (first ? "retry-all" : "ack-all") : body.settle;
    return { message, id: body.id, attempts, timestamp_ms, decision };
  });
  const batchWide = deliveries.filter(({ decision }) => decision.endsWith("-all")).length;
  if (batchWide !== 0 && batchWide !== deliveries.length) throw new Error("mixed guest Queue settlement");
  const recorded = await ctx.cell("PROBES", owner).fetch(request("http://storage-probe/queue-retry/deliveries", {
    method: "POST",
    headers: [["content-type", "application/json"]],
    body: JSON.stringify(deliveries),
  }));
  if (recorded.status !== 200) throw new Error("guest Queue delivery was not recorded");
  if (batchWide !== 0) {
    await ctx.settle(first ? { retry: true, delay_seconds: 0 } : { retry: false });
    return;
  }
  for (const { message, decision } of deliveries)
    await ctx.settle(decision === "ack" ? { retry: false, id: message } : { retry: true, id: message, delay_seconds: 0 });
}

/**
 * @param {import("@cellule/sdk").Request} req
 * @param {import("@cellule/sdk").Context} ctx
 */
async function minorityProbe(req, ctx) {
  if (req.method !== "GET" && req.method !== "POST")
    return jsonResponse({ error: "method not allowed" }, { status: 405 });
  const mutation = req.method === "POST";
  const child = request("http://storage-probe/", {
    method: req.method,
    headers: mutation ? [["content-type", "application/json"]] : [],
    body: mutation ? JSON.stringify({ id: "minority-cut", delta: 17 }) : "",
  });
  const cell = ctx.cell("PROBES", "one");
  try {
    const result = await cell.fetch(child);
    return response(result.body, { status: result.status, headers: result.headers });
  } catch (error) {
    // The bridge preserves uncertainty. The driver verifies the physical cut.
    if (error instanceof Error && "code" in error && error.code === "Ambiguous" &&
        "outcome" in error && error.outcome === "unknown")
      return jsonResponse({ code: error.code, outcome: error.outcome }, { status: 503 });
    throw error;
  }
}

/**
 * @param {import("@cellule/sdk").Request} req
 * @param {import("@cellule/sdk").Context} ctx
 */
export async function fetch(req, ctx) {
  const path = pathOf(req.url);
  if (path === "/lifecycle/minority") return minorityProbe(req, ctx);
  if (path === "/lifecycle/admission-hold" || path === "/lifecycle/admission-ready") {
    if (req.method !== "GET") return jsonResponse({ error: "method not allowed" }, { status: 405 });
    if (path === "/lifecycle/admission-ready") return jsonResponse(true);
    await new Promise(() => {});
    throw new Error("admission hold completed without cancellation");
  }
  const alarm = /^\/alarm-probe\/(one|two)\/(arm|delete|state)$/.exec(path);
  if (alarm) return fetchCell(req, ctx, "PROBES", alarm[1], `/alarm-probe/${alarm[2]}`);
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
  if (path.startsWith(SQL_NEIGHBOR_PREFIX))
    return sqlBinding(path, req, ctx, true);
  if (path === "/named-retry/buffered" || path === "/named-retry/stream") {
    if (req.method !== "POST") return jsonResponse({ error: "method not allowed" }, { status: 405 });
    return fetchCell(req, ctx, "PROBES", "one", path);
  }
  const shutdown = /^\/named-shutdown\/(hold|state|neighbor)$/.exec(path);
  if (shutdown) {
    const action = shutdown[1];
    if (req.method !== (action === "state" ? "GET" : "POST"))
      return jsonResponse({ error: "method not allowed" }, { status: 405 });
    if (action === "hold") return fetchCell(req, ctx, "PROBES", "one", path);
    return fetchCell(req, ctx, "PEERS", "one", `/lifecycle/${action}`);
  }
  if (path.startsWith(QUEUE_NEIGHBOR_PREFIX))
    return fetchCell(req, ctx, "PROBES", "two", QUEUE_PREFIX + path.slice(QUEUE_NEIGHBOR_PREFIX.length));
  if (path.startsWith("/lifecycle/") || path.startsWith("/sql-retry/") || path.startsWith(QUEUE_PREFIX))
    return fetchCell(req, ctx, "PROBES", "one", path);
  const route = /^https?:\/\/[^/]+\/(cells|peer-cells)\/([a-z0-9-]{1,32})$/.exec(req.url);
  if (!route) return jsonResponse({ error: "unknown cell route" }, { status: 404 });
  const [, group, name] = route;
  return fetchCell(req, ctx, group === "cells" ? "PROBES" : "PEERS", name, "/");
}

/**
 * @param {import("@cellule/sdk").Request} req
 * @param {import("@cellule/sdk").Context} ctx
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
