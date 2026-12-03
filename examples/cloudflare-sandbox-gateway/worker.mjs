// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { DurableObject } from "cloudflare:workers";

const route = /^\/v1\/sandboxes\/(cellar-[a-f0-9]{32})(\/exec)?$/;
const maxInput = 2 * 1024 * 1024;
const maxOutput = 8 * 1024 * 1024 + 65536;
const maxLifetime = 21_600_000;
const text = new TextEncoder();

function failure(status, error) {
  return Response.json({ error }, { status });
}

async function authorized(request, secret) {
  if (!secret) return false;
  const supplied = request.headers.get("Authorization") ?? "";
  if (supplied.length > 4103) return false;
  const [actual, expected] = await Promise.all([
    crypto.subtle.digest("SHA-256", text.encode(supplied)),
    crypto.subtle.digest("SHA-256", text.encode(`Bearer ${secret}`)),
  ]);
  return crypto.subtle.timingSafeEqual(actual, expected);
}

export default {
  async fetch(request, env) {
    if (!(await authorized(request, env.CELLAR_GATEWAY_TOKEN))) {
      return failure(401, "unauthorized");
    }
    const match = route.exec(new URL(request.url).pathname);
    if (!match) return failure(404, "unknown_route");
    if (request.headers.get("X-Cellar-Profile") !== env.CELLAR_PROFILE) {
      return failure(409, "profile_mismatch");
    }
    if (!/^[a-f0-9]{64}$/.test(request.headers.get("X-Cellar-Proof") ?? "")) {
      return failure(400, "invalid_proof");
    }
    // Pass only protocol authority to the DO. The gateway token never enters
    // a sandbox, and direct DO access requires the private binding.
    const headers = new Headers({
      "X-Cellar-Profile": env.CELLAR_PROFILE,
      "X-Cellar-Proof": request.headers.get("X-Cellar-Proof"),
    });
    const stub = env.SANDBOXES.getByName(match[1]);
    return stub.fetch(new Request(request.url, {
      method: request.method,
      body: request.body,
      headers,
    }));
  },
};

async function readJson(request, limit) {
  if (!request.body) throw new Error("missing body");
  const reader = request.body.getReader();
  const decoder = new TextDecoder("utf-8", { fatal: true });
  let count = 0;
  let json = "";
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      count += value.byteLength;
      if (count > limit) throw new Error("body limit");
      json += decoder.decode(value, { stream: true });
    }
    return JSON.parse(json + decoder.decode());
  } finally {
    await reader.cancel().catch(() => {});
  }
}

function stringMap(value, validKey = (key) => key && !/[=\x00]/.test(key)) {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    && Object.entries(value).every(([key, entry]) =>
      validKey(key) && typeof entry === "string" && !entry.includes("\0"));
}

function argv(value) {
  return Array.isArray(value) && value.length > 0 && value[0]
    && value.every((arg) => typeof arg === "string" && !arg.includes("\0"));
}

function integer(value, min, max) {
  return Number.isInteger(value) && value >= min && value <= max;
}

function startOptions(input, env) {
  if (!input || !integer(input.lifetime_ms, 1000, maxLifetime) || !stringMap(input.env)
      || (input.entrypoint !== null && !argv(input.entrypoint))
      || typeof input.internet !== "boolean" || (input.internet && env.CELLAR_ALLOW_INTERNET !== "true")
      || !stringMap(input.labels, Boolean) || Object.keys(input.labels).length > 9
      || Object.entries(input.labels).some(([key, value]) => key === "cellar"
        || text.encode(key).length > 16 || text.encode(value).length > 64
        || /[\p{Cc}]/u.test(key + value))) {
    throw new Error("invalid start options");
  }
  return input;
}

function commandOptions(input) {
  if (!input || !argv(input.cmd) || !integer(input.max_bytes, 0, maxOutput)
      || !integer(input.timeout_ms, 1, 120_000)
      || (input.combined !== undefined && typeof input.combined !== "boolean")
      || (input.env !== undefined && !stringMap(input.env))
      || [input.cwd, input.user].some((value) =>
        value != null && (typeof value !== "string" || value.includes("\0")))
      || (input.stdin !== undefined && typeof input.stdin !== "string")) {
    throw new Error("invalid command options");
  }
  const stdin = input.stdin === undefined ? undefined : Uint8Array.fromBase64(input.stdin);
  return { ...input, stdin };
}

async function collect(stream, budget, signal) {
  if (!stream) return "";
  const reader = stream.getReader();
  const cancel = () => { void reader.cancel().catch(() => {}); };
  signal.addEventListener("abort", cancel, { once: true });
  if (signal.aborted) cancel();
  const chunks = [];
  let size = 0;
  try {
    while (true) {
      const { value, done } = await reader.read();
      if (done) break;
      budget.remaining -= value.byteLength;
      if (budget.remaining < 0) throw new Error("output limit");
      chunks.push(value);
      size += value.byteLength;
    }
  } finally {
    signal.removeEventListener("abort", cancel);
    cancel();
  }
  const output = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    output.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return output.toBase64();
}

export class SandboxGateway extends DurableObject {
  #tail = Promise.resolve();
  #executing = false;

  #serial(callback) {
    const result = this.#tail.then(callback);
    this.#tail = result.catch(() => {});
    return result;
  }

  #reply(record, state, status = 200) {
    return Response.json({ id: record.id, proof: record.proof, profile: record.profile, state }, { status });
  }

  async #probe(record) {
    const info = await this.ctx.container.inspect();
    if (info?.image && info.labels?.cellar !== record.proof) {
      throw new Error("container identity mismatch");
    }
    return info;
  }

  async #start(id, proof, profile, options) {
    // The name is single-use. Persist the alarm and reservation before starting
    // compute. If the Worker restarts, inspection can recover an accepted start.
    const record = { id, proof, profile, expires: Date.now() + options.lifetime_ms, phase: "starting" };
    if (await this.ctx.storage.get("binding")) return failure(409, "name_already_reserved");
    await this.ctx.storage.setAlarm(record.expires);
    await this.ctx.storage.put("binding", record);
    this.ctx.container.start({
      image: this.ctx.container.images.base,
      instance: this.env.CELLAR_INSTANCE_TYPE,
      enableInternet: options.internet,
      env: options.env,
      entrypoint: options.entrypoint ?? undefined,
      labels: { ...options.labels, cellar: proof },
    });
    await this.ctx.container.setInactivityTimeout(options.lifetime_ms);
    return this.#reply(record, "pending", 201);
  }

  async #state(record) {
    if (record.phase === "destroyed" || record.phase === "deleting") return record.phase;
    if (Date.now() >= record.expires) return "stopped";
    const info = await this.#probe(record);
    if (info?.image) {
      if (record.phase === "starting") {
        await this.ctx.storage.put("binding", { ...record, phase: "started" });
      }
      return "running";
    }
    return record.phase === "starting" ? "pending" : "stopped";
  }

  async #destroy(record) {
    if (record.phase === "destroyed") return;
    await this.#probe(record);
    // Keep an independent retry deadline for an explicit DELETE that loses its
    // reply. The alarm can retry a partially completed destruction.
    await this.ctx.storage.setAlarm(Date.now() + 30_000);
    await this.ctx.storage.put("binding", { ...record, phase: "deleting" });
    if (this.ctx.container.running || await this.#probe(record)) {
      await this.ctx.container.destroy();
    }
    if (await this.#probe(record)) throw new Error("container still exists");
    await this.ctx.storage.put("binding", { ...record, phase: "destroyed" });
    await this.ctx.storage.deleteAlarm();
  }

  async #exec(request, id, proof, profile, options) {
    const abort = new AbortController();
    const cancel = () => abort.abort(new Error("command interrupted"));
    const timer = setTimeout(cancel, options.timeout_ms);
    request.signal.addEventListener("abort", cancel, { once: true });
    if (request.signal.aborted) cancel();
    let admitted = false;
    let completed = false;
    try {
      const process = await this.#serial(async () => {
        const record = await this.ctx.storage.get("binding");
        if (this.#executing || !record || record.id !== id || record.proof !== proof
            || record.profile !== profile || await this.#state(record) !== "running"
            || abort.signal.aborted || Date.now() >= record.expires) return null;
        this.#executing = true;
        admitted = true;
        return this.ctx.container.exec(options.cmd, {
          cwd: options.cwd ?? undefined,
          user: options.user ?? undefined,
          env: options.env,
          stderr: options.combined ? "combined" : "pipe",
          stdin: options.stdin && new Blob([options.stdin]).stream(),
          signal: abort.signal,
        });
      });
      if (!process) return failure(409, "not_available");
      if (abort.signal.aborted) throw abort.signal.reason;
      const budget = { remaining: options.max_bytes };
      const [stdout, stderr, exitCode] = await Promise.race([
        Promise.all([
          collect(process.stdout, budget, abort.signal),
          collect(process.stderr, budget, abort.signal),
          process.exitCode,
        ]),
        new Promise((_, reject) => abort.signal.addEventListener("abort",
          () => reject(abort.signal.reason), { once: true })),
      ]);
      if (abort.signal.aborted || !Number.isSafeInteger(exitCode)) throw new Error("incomplete command");
      completed = true;
      return Response.json({ stdout, stderr, exit_code: exitCode });
    } finally {
      clearTimeout(timer);
      request.signal.removeEventListener("abort", cancel);
      if (!completed) cancel();
      if (admitted) this.#executing = false;
    }
  }

  async fetch(request) {
    const match = route.exec(new URL(request.url).pathname);
    if (!match) return failure(404, "unknown_route");
    const [, id, exec] = match;
    const proof = request.headers.get("X-Cellar-Proof");
    const profile = request.headers.get("X-Cellar-Profile");
    let options;
    try {
      if (request.method === "POST") {
        const input = await readJson(request, exec ? maxInput : 65536);
        options = exec ? commandOptions(input) : startOptions(input, this.env);
      }
    } catch {
      return failure(400, "invalid_input");
    }
    try {
      if (exec) {
        return request.method === "POST" ? await this.#exec(request, id, proof, profile, options)
          : failure(405, "unknown_operation");
      }
      return await this.#serial(async () => {
        if (request.method === "POST") return this.#start(id, proof, profile, options);
        const record = await this.ctx.storage.get("binding");
        if (!record) return failure(404, "unknown_sandbox");
        if (record.id !== id || record.proof !== proof || record.profile !== profile) {
          return failure(409, "resource_mismatch");
        }
        if (request.method === "GET") return this.#reply(record, await this.#state(record));
        if (request.method !== "DELETE") return failure(405, "unknown_operation");
        await this.#destroy(record);
        return new Response(null, { status: 204 });
      });
    } catch {
      return failure(502, "provider_outcome_unknown");
    }
  }

  async alarm() {
    return this.#serial(async () => {
      const record = await this.ctx.storage.get("binding");
      if (!record || record.phase === "destroyed") return;
      if (record.phase !== "deleting" && Date.now() < record.expires) {
        await this.ctx.storage.setAlarm(record.expires);
        return;
      }
      await this.#destroy(record);
    });
  }
}
