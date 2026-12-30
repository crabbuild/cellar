// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { DurableObject } from "cloudflare:workers";

const sandboxName = /^cellule-[a-f0-9]{32}$/;
const handleName = /^[a-f0-9]{32}$/;
const snapshotId = /^[\x21-\x7e]{1,256}$/;
const snapshotName = /^[A-Za-z0-9._-]{1,64}$/;
const maxInput = 2 * 1024 * 1024;
const maxControl = 65536;
const maxOutput = 8 * 1024 * 1024 + 65536;
const maxChunk = 1024 * 1024;
const maxLifetime = 21_600_000;
const maxHandles = 64;
const handleIdleMs = 120_000;
const maxPollMs = 10_000;
const text = new TextEncoder();
const processActions = new Set([
  "read_stdout", "read_stderr", "write", "close_stdin", "wait", "kill", "resize", "info", "release",
]);
const responseActions = new Set(["read", "cancel"]);
const portActions = new Set(["wait", "fetch"]);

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

// Lifecycle: /v1/sandboxes/{name}. Buffered work: /exec. Interactive work:
// /processes, /processes/{handle}/{action}, /ports/{port}/{action},
// /responses/{handle}/{action} and /snapshots.
function parseRoute(pathname) {
  const parts = pathname.split("/");
  if (parts.length < 4 || parts.length > 7 || parts[0] !== "" || parts[1] !== "v1"
      || parts[2] !== "sandboxes" || !sandboxName.test(parts[3])) return null;
  const [, , , id, kind, key, action] = parts;
  if (kind === undefined) return { id, kind: "sandbox" };
  if (key === undefined) {
    return ["exec", "processes", "snapshots"].includes(kind) ? { id, kind } : null;
  }
  if (action === undefined) return null;
  if (kind === "processes" && handleName.test(key) && processActions.has(action)) {
    return { id, kind: "process", key, action };
  }
  if (kind === "responses" && handleName.test(key) && responseActions.has(action)) {
    return { id, kind: "response", key, action };
  }
  if (kind === "ports" && /^[1-9][0-9]{0,4}$/.test(key) && Number(key) <= 65535
      && portActions.has(action)) {
    return { id, kind: "port", port: Number(key), action };
  }
  return null;
}

export default {
  async fetch(request, env) {
    if (!(await authorized(request, env.CELLULE_GATEWAY_TOKEN))) {
      return failure(401, "unauthorized");
    }
    const route = parseRoute(new URL(request.url).pathname);
    if (!route) return failure(404, "unknown_route");
    if (request.headers.get("X-Cellule-Profile") !== env.CELLULE_PROFILE) {
      return failure(409, "profile_mismatch");
    }
    if (!/^[a-f0-9]{64}$/.test(request.headers.get("X-Cellule-Proof") ?? "")) {
      return failure(400, "invalid_proof");
    }
    // Pass only protocol authority to the DO. The gateway token never enters
    // a sandbox, and direct DO access requires the private binding.
    const headers = new Headers({
      "X-Cellule-Profile": env.CELLULE_PROFILE,
      "X-Cellule-Proof": request.headers.get("X-Cellule-Proof"),
    });
    const stub = env.SANDBOXES.getByName(route.id);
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

function object(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function stringMap(value, validKey = (key) => key && !/[=\x00]/.test(key)) {
  return object(value)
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

function terminal(value) {
  return object(value) && Object.keys(value).length === 2
    && integer(value.cols, 1, 65535) && integer(value.rows, 1, 65535);
}

function base64(value, limit) {
  if (typeof value !== "string" || value.length > Math.ceil(limit / 3) * 4) {
    throw new Error("invalid bytes");
  }
  const bytes = Uint8Array.fromBase64(value);
  if (bytes.byteLength > limit) throw new Error("bytes exceed limit");
  return bytes;
}

function startOptions(input, env) {
  if (!object(input) || !integer(input.lifetime_ms, 1000, maxLifetime) || !stringMap(input.env)
      || (input.entrypoint !== null && !argv(input.entrypoint))
      || typeof input.internet !== "boolean" || (input.internet && env.CELLULE_ALLOW_INTERNET !== "true")
      || (input.snapshot != null && !(typeof input.snapshot === "string" && snapshotId.test(input.snapshot)))
      || !stringMap(input.labels, Boolean) || Object.keys(input.labels).length > 9
      || Object.entries(input.labels).some(([key, value]) => key === "cellule"
        || text.encode(key).length > 16 || text.encode(value).length > 64
        || /[\p{Cc}]/u.test(key + value))) {
    throw new Error("invalid start options");
  }
  return input;
}

function processOptions(input) {
  if (!object(input) || !argv(input.cmd)
      || (input.combined !== undefined && typeof input.combined !== "boolean")
      || (input.env !== undefined && !stringMap(input.env))
      || (input.pty != null && !terminal(input.pty))
      || [input.cwd, input.user].some((value) =>
        value != null && (typeof value !== "string" || value.includes("\0")))) {
    throw new Error("invalid process options");
  }
  return input;
}

function commandOptions(input) {
  processOptions(input);
  if (!integer(input.max_bytes, 0, maxOutput) || !integer(input.timeout_ms, 1, 120_000)
      || (input.stdin !== undefined && typeof input.stdin !== "string")) {
    throw new Error("invalid command options");
  }
  const stdin = input.stdin === undefined ? undefined : Uint8Array.fromBase64(input.stdin);
  return { ...input, stdin };
}

function pollOptions(input, chunked) {
  if (!object(input) || !integer(input.wait_ms, 0, maxPollMs)
      || (chunked && !integer(input.max_bytes, 1, maxChunk))) {
    throw new Error("invalid poll options");
  }
  return input;
}

function actionOptions(route, input) {
  switch (route.action) {
    case "read_stdout":
    case "read_stderr":
    case "read":
      return pollOptions(input, true);
    case "wait":
      return pollOptions(input, false);
    case "write":
      if (!object(input)) throw new Error("invalid write");
      return { data: base64(input.data, maxChunk) };
    case "kill":
      if (!object(input) || !integer(input.signal, 1, 64)) throw new Error("invalid signal");
      return input;
    case "resize":
      if (!terminal(input)) throw new Error("invalid terminal size");
      return input;
    case "fetch": {
      const request = input?.request;
      if (!object(input) || !object(request) || !integer(input.max_bytes, 0, maxChunk)
          || typeof input.stream !== "boolean" || typeof request.url !== "string"
          || typeof request.method !== "string" || !/^[A-Za-z]{1,16}$/.test(request.method)
          || !Array.isArray(request.headers) || request.headers.length > 128
          || !request.headers.every((pair) => Array.isArray(pair) && pair.length === 2
            && pair.every((part) => typeof part === "string"))) {
        throw new Error("invalid port request");
      }
      const url = new URL(request.url);
      if (!["http:", "https:", "ws:", "wss:"].includes(url.protocol)) throw new Error("invalid scheme");
      // Container ports speak plain HTTP, as with the native provider.
      url.protocol = "http:";
      return { ...input, url: url.href, body: base64(request.body, maxChunk) };
    }
    default:
      if (!object(input) || Object.keys(input).length !== 0) throw new Error("unexpected input");
      return input;
  }
}

function inputLimit(route) {
  if (route.kind === "exec") return maxInput;
  if (route.action === "write" || route.action === "fetch") return maxInput;
  return maxControl;
}

function validate(route, input, env) {
  switch (route.kind) {
    case "sandbox": return startOptions(input, env);
    case "exec": return commandOptions(input);
    case "processes": return processOptions(input);
    case "snapshots":
      if (!object(input) || (input.name != null
          && !(typeof input.name === "string" && snapshotName.test(input.name)))) {
        throw new Error("invalid snapshot options");
      }
      return input;
    default: return actionOptions(route, input);
  }
}

function concatenate(chunks, size) {
  const output = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    output.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return output;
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
  return concatenate(chunks, size).toBase64();
}

function delay(ms, signal) {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, ms);
    signal?.addEventListener("abort", () => { clearTimeout(timer); resolve(); }, { once: true });
  });
}

// A long-poll that expires keeps its pending reader.read() for the next pull,
// so no bytes are lost between requests. Pulls on one source never overlap.
function source(readable) {
  return { reader: readable?.getReader() ?? null, pending: null, done: !readable, read: null, busy: false };
}

// Cloudflare applies a requested terminal size shortly after the process
// starts, so a program that reads it at startup can see 0x0. A terminal
// command starts through /bin/sh, which waits up to about a second for the size
// and then replaces itself with the command: PID, signals and exit status
// belong to the command. Without stty the wait ends at once.
const terminalStart = 'n=0; while [ "$(stty size 2>/dev/null)" = "0 0" ] && [ "$n" -lt 100 ]; '
  + 'do n=$((n + 1)); sleep 0.01; done; exec "$@"';

function command(options) {
  return options.pty ? ["/bin/sh", "-c", terminalStart, "cellule-terminal", ...options.cmd] : options.cmd;
}

// No read is in flight on the handle and no request waits for its exit.
function idle(entry) {
  return !entry.waiting && ![entry.stdout, entry.stderr, entry.body].some((stream) => stream?.busy);
}

async function pull(stream, maxBytes, waitMs, signal) {
  const deadline = Date.now() + waitMs;
  while (true) {
    if (stream.pending?.byteLength) {
      const chunk = stream.pending.subarray(0, maxBytes);
      stream.pending = stream.pending.subarray(chunk.byteLength);
      return { data: chunk, eof: false };
    }
    if (stream.done) return { data: new Uint8Array(), eof: true };
    stream.read ??= stream.reader.read();
    const remaining = deadline - Date.now();
    const result = remaining <= 0 || signal.aborted ? undefined
      : await Promise.race([stream.read, delay(remaining, signal)]);
    if (result === undefined) return { data: new Uint8Array(), eof: false };
    stream.read = null;
    if (result.done) stream.done = true;
    else stream.pending = new Uint8Array(result.value);
  }
}

function headerPairs(headers) {
  return [...headers];
}

function randomHandle() {
  return crypto.getRandomValues(new Uint8Array(16)).toHex();
}

export class SandboxGateway extends DurableObject {
  #tail = Promise.resolve();
  #executing = false;
  #handles = new Map();

  #serial(callback) {
    const result = this.#tail.then(callback);
    this.#tail = result.catch(() => {});
    return result;
  }

  #reply(record, state, status = 200) {
    return Response.json({ id: record.id, proof: record.proof, profile: record.profile, state }, { status });
  }

  async #probe(record) {
    // inspect() is null unless a container runs. A snapshot restore reports
    // an empty image, so the label alone establishes identity.
    const info = await this.ctx.container.inspect();
    if (info && info.labels?.cellule !== record.proof) {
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
    const start = {
      instance: this.env.CELLULE_INSTANCE_TYPE,
      enableInternet: options.internet,
      env: options.env,
      entrypoint: options.entrypoint ?? undefined,
      labels: { ...options.labels, cellule: proof },
    };
    // A restore replaces the image; Cloudflare ties the snapshot to its image.
    if (options.snapshot) start.containerSnapshot = { id: options.snapshot };
    else start.image = this.ctx.container.images.base;
    try {
      this.ctx.container.start(start);
    } catch {
      // Synchronous refusal: nothing was allocated under this reservation.
      await this.ctx.storage.put("binding", { ...record, phase: "destroyed" });
      await this.ctx.storage.deleteAlarm();
      return failure(400, "invalid_input");
    }
    // A failed restore never becomes inspectable. Record the exit so the
    // reservation reports stopped instead of pending until its deadline.
    this.ctx.container.monitor().catch(() => {}).finally(() => this.#serial(async () => {
      const current = await this.ctx.storage.get("binding");
      if (current?.proof === proof && current.phase === "starting") {
        await this.ctx.storage.put("binding", { ...current, phase: "started" });
      }
    })).catch(() => {});
    await this.ctx.container.setInactivityTimeout(options.lifetime_ms);
    return this.#reply(record, "pending", 201);
  }

  async #state(record) {
    if (record.phase === "destroyed" || record.phase === "deleting") return record.phase;
    if (Date.now() >= record.expires) return "stopped";
    const info = await this.#probe(record);
    if (info) {
      if (record.phase === "starting") {
        await this.ctx.storage.put("binding", { ...record, phase: "started" });
      }
      return "running";
    }
    return record.phase === "starting" ? "pending" : "stopped";
  }

  async #admit(route, proof, profile) {
    const record = await this.ctx.storage.get("binding");
    if (!record || record.id !== route.id || record.proof !== proof || record.profile !== profile
        || Date.now() >= record.expires || await this.#state(record) !== "running") return null;
    return record;
  }

  async #destroy(record) {
    if (record.phase === "destroyed") return;
    await this.#probe(record);
    // Keep an independent retry deadline for an explicit DELETE that loses its
    // reply. The alarm can retry a partially completed destruction.
    await this.ctx.storage.setAlarm(Date.now() + 30_000);
    await this.ctx.storage.put("binding", { ...record, phase: "deleting" });
    this.#releaseAll();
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
        if (this.#executing || abort.signal.aborted
            || !await this.#admit({ id }, proof, profile)) return null;
        this.#executing = true;
        admitted = true;
        return this.ctx.container.exec(command(options), {
          cwd: options.cwd ?? undefined,
          user: options.user ?? undefined,
          env: options.env,
          // A terminal merges stderr into stdout and cannot take another value.
          ...(options.pty ? { pty: options.pty } : { stderr: options.combined ? "combined" : "pipe" }),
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

  // Interactive handles live in this generation's Durable Object only. They
  // never outlive the container and expire after a quiet period.
  #release(key) {
    const entry = this.#handles.get(key);
    if (!entry) return;
    this.#handles.delete(key);
    for (const stream of [entry.stdout, entry.stderr, entry.body]) {
      void stream?.reader?.cancel().catch(() => {});
    }
    void entry.stdin?.close().catch(() => {});
  }

  #releaseAll() {
    for (const key of [...this.#handles.keys()]) this.#release(key);
  }

  #reap() {
    const now = Date.now();
    for (const [key, entry] of this.#handles) {
      if (idle(entry) && now - entry.touched > handleIdleMs) this.#release(key);
    }
  }

  // Guests rarely release handles, and the gateway cannot observe the end of
  // the invocation that owned one. At capacity, an idle handle yields to a new
  // one: finished work first, then the least recently used. Native handles
  // close when their invocation ends, so the evicted ones are usually stale.
  #capacity() {
    this.#reap();
    if (this.#handles.size < maxHandles) return true;
    let victim = null;
    for (const [key, entry] of this.#handles) {
      if (!idle(entry)) continue;
      const finished = entry.kind === "process" ? entry.exit !== null : entry.body.done;
      const rank = (finished ? 0 : 1) * 2 ** 52 + entry.touched;
      if (!victim || rank < victim.rank) victim = { key, rank };
    }
    if (victim) this.#release(victim.key);
    return victim !== null;
  }

  #lookup(route, proof, kind) {
    const entry = this.#handles.get(route.key);
    if (!entry || entry.kind !== kind || entry.proof !== proof) return null;
    entry.touched = Date.now();
    return entry;
  }

  async #openProcess(route, proof, profile, options) {
    return this.#serial(async () => {
      if (!this.#capacity()) return failure(429, "handle_limit");
      if (!await this.#admit(route, proof, profile)) return failure(409, "not_available");
      const process = await this.ctx.container.exec(command(options), {
        cwd: options.cwd ?? undefined,
        user: options.user ?? undefined,
        env: options.env,
        stdin: "pipe",
        ...(options.pty ? { pty: options.pty } : { stderr: options.combined ? "combined" : "pipe" }),
      });
      const key = randomHandle();
      const entry = {
        kind: "process",
        proof,
        process,
        stdout: source(process.stdout),
        stderr: source(process.stderr),
        stdin: process.stdin?.getWriter() ?? null,
        exit: null,
        waiting: false,
        touched: Date.now(),
      };
      entry.exited = process.exitCode.then(
        (code) => { entry.exit = { code }; },
        () => { entry.exit = { failed: true }; },
      );
      this.#handles.set(key, entry);
      const pid = Number.isSafeInteger(process.pid) && process.pid >= 2 ? process.pid : null;
      return Response.json({ handle: key, pid, is_pty: process.isPty === true }, { status: 201 });
    });
  }

  async #read(entry, stream, options, signal) {
    if (stream.busy) return failure(409, "read_in_progress");
    stream.busy = true;
    try {
      const { data, eof } = await pull(stream, options.max_bytes, options.wait_ms, signal);
      return Response.json({ data: data.toBase64(), eof });
    } finally {
      stream.busy = false;
      entry.touched = Date.now();
    }
  }

  async #processAction(request, route, proof, options) {
    const entry = this.#lookup(route, proof, "process");
    if (!entry) return failure(404, "unknown_handle");
    switch (route.action) {
      case "read_stdout":
        return this.#read(entry, entry.stdout, options, request.signal);
      case "read_stderr":
        return this.#read(entry, entry.stderr, options, request.signal);
      case "write":
        if (!entry.stdin) return failure(409, "stdin_closed");
        await entry.stdin.write(options.data);
        return Response.json(null);
      case "close_stdin":
        if (entry.stdin) {
          const writer = entry.stdin;
          entry.stdin = null;
          // Closing after the process exits is not an error, as for native exec.
          await writer.close().catch(() => {});
        }
        return Response.json(null);
      case "wait": {
        if (!entry.exit && options.wait_ms > 0) {
          entry.waiting = true;
          try {
            await Promise.race([entry.exited, delay(options.wait_ms, request.signal)]);
          } finally {
            entry.waiting = false;
            entry.touched = Date.now();
          }
        }
        if (entry.exit?.failed) return failure(502, "process_outcome_unknown");
        return Response.json(entry.exit ? { exited: true, exit_code: entry.exit.code } : { exited: false });
      }
      case "kill":
        entry.process.kill(options.signal);
        return Response.json(null);
      case "resize":
        if (!entry.process.isPty) return failure(409, "not_a_terminal");
        entry.process.resize(options.cols, options.rows);
        return Response.json(null);
      case "info": {
        const pid = entry.process.pid;
        return Response.json({
          pid: Number.isSafeInteger(pid) && pid >= 2 ? pid : null,
          is_pty: entry.process.isPty === true,
        });
      }
      case "release":
        this.#release(route.key);
        return Response.json(null);
      default:
        return failure(404, "unknown_route");
    }
  }

  // True when a non-loopback IPv4 or IPv6 socket listens on the port. The
  // port proxy reaches the container over its network interface.
  async #listening(port) {
    const process = await this.ctx.container.exec(["cat", "/proc/net/tcp", "/proc/net/tcp6"], {
      stderr: "ignore",
    });
    const output = new TextDecoder().decode((await process.output()).stdout);
    return output.split("\n").some((line) => {
      const fields = line.trim().split(/\s+/);
      const [address, hex] = fields[1]?.split(":") ?? [];
      if (fields[3] !== "0A" || !hex || parseInt(hex, 16) !== port) return false;
      const loopback = address === "00000000000000000000000001000000"
        || (address.length === 8 && address.endsWith("7F"))
        || (address.length === 32 && address.startsWith("0000000000000000FFFF0000") && address.endsWith("7F"));
      return !loopback;
    });
  }

  async #port(request, route, proof, profile, options) {
    if (!await this.#serial(() => this.#admit(route, proof, profile))) {
      return failure(409, "not_available");
    }
    const port = this.ctx.container.getTcpPort(route.port);
    if (route.action === "wait") {
      // Cloudflare's port proxy accepts a TCP connection whether or not the
      // container listens, so readiness reads the container's socket table.
      const deadline = Date.now() + options.wait_ms;
      while (true) {
        if (await this.#listening(route.port)) return Response.json({ ready: true });
        if (Date.now() >= deadline || request.signal.aborted) return Response.json({ ready: false });
        await delay(Math.min(250, Math.max(0, deadline - Date.now())), request.signal);
      }
    }
    if (options.stream && !this.#capacity()) return failure(429, "handle_limit");
    const headers = new Headers();
    for (const [name, value] of options.request.headers) headers.append(name, value);
    const method = options.request.method.toUpperCase();
    const response = await port.fetch(new Request(options.url, {
      method,
      headers,
      body: options.body.byteLength ? options.body : undefined,
      redirect: "manual",
      signal: request.signal,
    }));
    const head = { status: response.status, headers: headerPairs(response.headers) };
    if (!options.stream) {
      const chunks = [];
      let size = 0;
      const reader = response.body?.getReader();
      try {
        while (reader) {
          const { value, done } = await reader.read();
          if (done) break;
          size += value.byteLength;
          if (size > options.max_bytes) return failure(502, "response_limit");
          chunks.push(value);
        }
      } finally {
        void reader?.cancel().catch(() => {});
      }
      return Response.json({ ...head, body: concatenate(chunks, size).toBase64() });
    }
    if (!response.body) return Response.json({ ...head, body: "", stream: null });
    const key = randomHandle();
    this.#handles.set(key, { kind: "response", proof, body: source(response.body), touched: Date.now() });
    return Response.json({ ...head, body: "", stream: key });
  }

  async #responseAction(request, route, proof, options) {
    const entry = this.#lookup(route, proof, "response");
    if (route.action === "cancel") {
      if (entry) this.#release(route.key);
      return Response.json(null);
    }
    if (!entry) return failure(404, "unknown_handle");
    const reply = await this.#read(entry, entry.body, options, request.signal);
    if (entry.body.done && !entry.body.pending?.byteLength) this.#release(route.key);
    return reply;
  }

  async #snapshot(route, proof, profile, options) {
    return this.#serial(async () => {
      if (!await this.#admit(route, proof, profile)) return failure(409, "not_available");
      const snapshot = await this.ctx.container.snapshotContainer(
        options.name ? { name: options.name } : {},
      );
      if (typeof snapshot?.id !== "string" || !snapshotId.test(snapshot.id)) {
        throw new Error("invalid snapshot reply");
      }
      return Response.json({
        id: snapshot.id,
        size: Number.isSafeInteger(snapshot.size) ? snapshot.size : null,
        name: snapshot.name ?? null,
      }, { status: 201 });
    });
  }

  async fetch(request) {
    const route = parseRoute(new URL(request.url).pathname);
    if (!route) return failure(404, "unknown_route");
    const proof = request.headers.get("X-Cellule-Proof");
    const profile = request.headers.get("X-Cellule-Profile");
    this.#reap();
    if (route.kind !== "sandbox" && request.method !== "POST") return failure(405, "unknown_operation");
    let options;
    try {
      if (request.method === "POST") options = validate(route, await readJson(request, inputLimit(route)), this.env);
    } catch {
      return failure(400, "invalid_input");
    }
    try {
      switch (route.kind) {
        case "exec":
          return await this.#exec(request, route.id, proof, profile, options);
        case "processes":
          return await this.#openProcess(route, proof, profile, options);
        case "process":
          return await this.#processAction(request, route, proof, options);
        case "port":
          return await this.#port(request, route, proof, profile, options);
        case "response":
          return await this.#responseAction(request, route, proof, options);
        case "snapshots":
          return await this.#snapshot(route, proof, profile, options);
        default:
          break;
      }
      return await this.#serial(async () => {
        if (request.method === "POST") return this.#start(route.id, proof, profile, options);
        const record = await this.ctx.storage.get("binding");
        if (!record) return failure(404, "unknown_sandbox");
        if (record.id !== route.id || record.proof !== proof || record.profile !== profile) {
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
