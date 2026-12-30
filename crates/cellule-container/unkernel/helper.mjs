// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

// One process, one disposable guest. Only the host supplies the SDK location.
// No host mounts, callbacks, data disk, environment inheritance or network backend.
import { createInterface } from "node:readline";
import { pathToFileURL } from "node:url";
import { readFileSync } from "node:fs";

const root = process.argv[1];
const pkg = JSON.parse(readFileSync(root + "/package.json", "utf8"));
if (pkg.name !== "unkernel" || pkg.version !== "0.3.0-261211-8c60aa6")
  throw Error("Unexpected unkernel version");
const { createKernel } = await import(pathToFileURL(root + "/dist/node.mjs"));
const encode = (data) => Buffer.from(data).toString("base64");
const decode = (text) => Buffer.from(text, "base64");
const send = (frame) => process.stdout.write(JSON.stringify(frame) + "\n");
const signals = { 1: "HUP", 2: "INT", 9: "KILL", 15: "TERM" };
const handles = new Map();
let opening = 0;
let vm, main, environment;
let ending = false;

function exitCode(end) {
  if (end.type === "exit") return end.code;
  if (end.type === "signal") return 128 + end.signal;
  throw Error("Lost guest process");
}

function finish(code) {
  if (ending) return;
  ending = true;
  vm.stop();
  process.stdout.write(JSON.stringify({ exit: code }) + "\n", () =>
    process.exit(0),
  );
}

async function start(options) {
  vm = await createKernel({ memoryMiB: Number(process.argv[2]) });
  vm.exited.then(() => {
    if (!ending) process.exit(1);
  });
  environment = Object.fromEntries(options.env ?? []);
  const [file, ...args] = options.entrypoint ?? ["sleep", "infinity"];
  main = await vm.spawn(file, args, {
    pty: false,
    user: "root",
    env: environment,
  });
  await Promise.all([
    main.stdin.close(),
    main.stdout.cancel(),
    main.stderr.cancel(),
  ]);
  // Report successful spawn even for an entrypoint that exits immediately.
  setImmediate(() => main.ended.then((end) => finish(exitCode(end))));
  return null;
}

function command(options) {
  const [file, ...args] =
    options.combined && !options.pty
      ? ["/bin/sh", "-c", 'exec "$@" 2>&1', "exec", ...options.cmd]
      : options.cmd;
  return [
    file,
    args,
    {
      user: options.user ?? "root",
      cwd: options.cwd ?? undefined,
      env: { ...environment, ...Object.fromEntries(options.env ?? []) },
      pty: !!options.pty,
      ...options.pty,
    },
  ];
}

async function output(input) {
  const child = await vm.spawn(...command(input.options));
  const chunks = [[], []];
  let budget = input.max_bytes;
  async function drain(stream, index) {
    for await (const bytes of stream) {
      budget -= bytes.byteLength;
      if (budget < 0) throw Error("Output limit");
      chunks[index].push(bytes);
    }
  }
  try {
    await Promise.all([
      child.stdin.close(),
      drain(child.stdout, 0),
      drain(child.stderr, 1),
    ]);
    return {
      stdout: encode(Buffer.concat(chunks[0])),
      stderr: encode(Buffer.concat(chunks[1])),
      exit_code: exitCode(await child.ended),
    };
  } catch (error) {
    child.kill("KILL");
    await child.close();
    throw error;
  }
}

// Positional parameters keep application paths out of the shell program.
async function files(op, input, limit) {
  const run = async (script, args, maxBuffer, data) => {
    const result = await vm.exec("/bin/sh", ["-ec", script, "file", ...args], {
      user: "root",
      input: data,
      encoding: "buffer",
      maxBuffer: Math.max(1, maxBuffer),
    });
    if (result.exitCode !== 0 || result.stdout.length > maxBuffer)
      throw Error("File operation failed");
    return result.stdout;
  };
  const path = input.path;
  if (op === "container.file.read") {
    return encode(
      await run(
        'test -f "$1" && test ! -L "$1" && cat "$1"',
        [path],
        input.max_bytes,
      ),
    );
  }
  if (op === "container.file.write") {
    await run(
      'test ! -L "$1"; if test -e "$1"; then test -f "$1"; fi; umask 077; cat > "$1"; chmod "$2" "$1"',
      [path, input.mode.toString(8)],
      1024,
      decode(input.data),
    );
    return null;
  }
  const list = op === "container.file.list";
  const stat =
    'stat -c "%f %s %Y" "$p"; printf "%s\\0" "$p"; if test -L "$p"; then readlink -n "$p"; fi; printf "\\0"';
  const script = list
    ? 'test -d "$1"; test ! -L "$1"; for p in "$1"/* "$1"/.[!.]* "$1"/..?*; do if test -e "$p" || test -L "$p"; then ' +
      stat +
      "; fi; done"
    : 'p="$1"; ' + stat;
  const bytes = await run(script, [path], 2 * limit + 8192);
  const parts = new TextDecoder("utf-8", { fatal: true })
    .decode(bytes)
    .split("\0");
  const entries = [];
  for (let i = 0; i < parts.length - 1; i += 2) {
    const newline = parts[i].indexOf("\n");
    const [mode, size, time] = parts[i].slice(0, newline).split(" ");
    const bits = parseInt(mode, 16);
    const name =
      parts[i]
        .slice(newline + 1)
        .split("/")
        .pop() || "/";
    const kind =
      { 8: "file", 4: "directory", 10: "symlink" }[bits >> 12] ?? "other";
    entries.push({
      name,
      kind,
      size: Number(size),
      mode: bits & 511,
      modified_ms: Number(time) * 1000,
      link_target: parts[i + 1] || null,
    });
    if (list && entries.length > input.max_entries) throw Error("Entry limit");
  }
  return list ? entries : entries[0];
}

async function fetchPort(input, limit) {
  const { request, port } = input;
  const url = new URL(request.url);
  // Construct the authority ourselves. Even a path starting with // stays a path.
  const response = await vm.fetch(
    "http://127.0.0.1:" + port + url.pathname + url.search,
    {
      method: request.method,
      headers: request.headers,
      redirect: "manual",
      body: request.body ? decode(request.body) : undefined,
    },
  );
  const chunks = [];
  if (response.body) {
    for await (const bytes of response.body) {
      limit -= bytes.byteLength;
      if (limit < 0) throw Error("HTTP body limit");
      chunks.push(bytes);
    }
  }
  return {
    status: response.status,
    headers: [...response.headers],
    body: encode(Buffer.concat(chunks)),
    stream: null,
  };
}

async function release(handle) {
  handles.delete(handle.id);
  handle.released.resolve({ type: "closed" });
  // Discard the rest of the pipes. Release does not request termination.
  await Promise.all([
    handle.out.cancel(),
    handle.err?.cancel(),
    handle.stdin?.close().catch(() => {}),
  ]);
}

async function read(reader, limit) {
  if (!reader) return "";
  const { value, done } = await reader.read();
  if (done) return "";
  if (value.byteLength > limit) throw Error("Pipe read limit");
  return encode(value);
}

async function execute({ op, input, session, limit, id }) {
  if (op === "container.start") return start(input.options);
  if (op === "container.signal") {
    main.kill(signals[input.signal]);
    return null;
  }
  if (op === "container.exec_output") return output(input);
  if (op.startsWith("container.file.")) return files(op, input, limit);
  if (op === "container.port.wait_ready") {
    const deadline = performance.now() + input.timeout_ms;
    for (;;) {
      const remaining = Math.ceil(deadline - performance.now());
      if (remaining <= 0) throw Error("Port readiness timeout");
      try {
        const socket = await vm.connect(input.port, { timeout: remaining });
        await socket.close();
        return null;
      } catch (error) {
        if (error.code !== "ECONNREFUSED" || performance.now() >= deadline)
          throw error;
        await new Promise((resolve) =>
          setTimeout(resolve, Math.min(20, deadline - performance.now())),
        );
      }
    }
  }
  if (op === "container.port.fetch" || op === "container.port.fetch_stream")
    return fetchPort(input, limit);
  if (op === "container.exec") {
    if (handles.size + opening >= 32) throw Error("Handle limit");
    // Other events may be admitted while the guest is starting the process.
    opening++;
    let child;
    try {
      child = await vm.spawn(...command(input.options));
    } finally {
      opening--;
    }
    const tty = !!input.options.pty;
    handles.set(id, {
      session,
      id,
      child,
      released: Promise.withResolvers(),
      tty,
      out: (tty ? child.output : child.stdout).getReader(),
      err: child.stderr?.getReader(),
      stdin: child.stdin?.getWriter(),
    });
    return id;
  }
  if (op === "retire") {
    for (const handle of handles.values())
      if (handle.session === session) await release(handle);
    return null;
  }
  const handle = handles.get(input.id);
  if (!handle || handle.session !== session) throw Error("Unknown handle");
  const { child, tty, stdin } = handle;
  switch (op) {
    case "container.exec.info":
      return { pid: child.pid, is_pty: tty };
    case "container.exec.read_stdout":
      return read(handle.out, limit);
    case "container.exec.read_stderr":
      return read(handle.err, limit);
    case "container.exec.write":
      if (tty) await child.write(decode(input.data));
      else await stdin.write(decode(input.data));
      break;
    case "container.exec.close_stdin":
      if (tty) await child.write("\x04");
      else await stdin.close();
      break;
    case "container.exec.wait":
      return exitCode(
        await Promise.race([child.ended, handle.released.promise]),
      );
    case "container.exec.kill":
      child.kill(signals[input.signal]);
      break;
    case "container.exec.resize":
      child.resize(input.cols, input.rows);
      break;
    case "container.release":
      await release(handle);
      break;
    default:
      throw Error("Unknown operation");
  }
  return null;
}

const lines = createInterface({ input: process.stdin });
lines.on("close", () => process.exit(1));
lines.on("line", (line) => {
  const message = JSON.parse(line);
  if (message.op === "retire") {
    execute(message).catch(() => process.exit(1));
    return;
  }
  execute(message).then(
    (value) => send({ id: message.id, value }),
    () => send({ id: message.id, failed: true }),
  );
});
