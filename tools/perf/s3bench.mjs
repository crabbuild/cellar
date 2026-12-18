// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

// Own the store, credentials and namespace. Inventory bypasses the meter.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { once } from "node:events";
import {
  mkdtempSync,
  mkdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { createServer } from "node:net";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { parseArgs } from "node:util";
import { proxy, summarize } from "./s3_proxy.mjs";

const { values } = parseArgs({
  options: {
    writes: { type: "string", default: "8" },
    "delay-ms": { type: "string", default: "0" },
    out: { type: "string" },
  },
});
const writes = Number(values.writes);
const delay = Number(values["delay-ms"]);
assert(
  Number.isSafeInteger(writes) && writes >= 2 && writes <= 10000,
  "expected 2 to 10000 writes",
);
assert(
  Number.isSafeInteger(delay) && delay >= 0 && delay <= 1000,
  "expected 0 to 1000 ms",
);
assert(values.out, "specify --out FILE");
const root = resolve(import.meta.dirname, "../..");
const bucket = "cellar-qualification";
const temp = mkdtempSync(join(tmpdir(), "cellar-s3bench-"));
const env = {
  PATH: process.env.PATH,
  HOME: temp,
  AWS_ACCESS_KEY_ID: randomBytes(12).toString("hex"),
  AWS_SECRET_ACCESS_KEY: randomBytes(20).toString("hex"),
  AWS_DEFAULT_REGION: "us-east-1",
  AWS_EC2_METADATA_DISABLED: "true",
  AWS_PAGER: "",
};
const host = "127.0.0.1";

async function benchmark(endpoint, phase) {
  const result = join(temp, phase + ".json");
  const child = spawn(
    "cargo",
    [
      "nextest",
      "run",
      "--locked",
      "--build-jobs",
      "2",
      "-p",
      "cellar-main",
      "--test",
      "native_node",
      "--run-ignored",
      "only",
      "--test-threads=1",
      "node_s3bench::measure_phase",
    ],
    {
      cwd: root,
      stdio: ["ignore", 2, 2],
      env: {
        ...process.env,
        ...env,
        HOME: process.env.HOME,
        AWS_SESSION_TOKEN: "",
        S3_ENDPOINT: endpoint,
        S3BENCH_PHASE: phase,
        S3BENCH_WRITES: String(writes),
        S3BENCH_RESULT: result,
      },
    },
  );
  const [code] = await once(child, "exit");
  assert.equal(code, 0, "failed phase " + phase);
  const outcome = JSON.parse(readFileSync(result, "utf8"));
  assert.equal(outcome.writes_ms.length, phase === "recovery" ? 0 : writes);
  assert(outcome.writes_ms.every((v) => Number.isFinite(v) && v >= 0));
  if (phase === "recovery") assert(Number.isFinite(outcome.recovery_read_ms));
  return outcome;
}

async function run() {
  const placeholder = createServer().listen(0, host);
  await once(placeholder, "listening");
  const address = host + ":" + placeholder.address().port;
  const endpoint = "http://" + address;
  placeholder.close();
  await once(placeholder, "close");
  const data = join(temp, "store");
  mkdirSync(data);
  const store = spawn("rustfs", ["server", "--address", address, data], {
    cwd: temp,
    stdio: "ignore",
    env: {
      PATH: env.PATH,
      HOME: temp,
      RUSTFS_CONSOLE_ENABLE: "false",
      RUSTFS_ACCESS_KEY: env.AWS_ACCESS_KEY_ID,
      RUSTFS_SECRET_KEY: env.AWS_SECRET_ACCESS_KEY,
    },
  });
  const stopped = once(store, "exit");
  function aws(...args) {
    return execFileSync(
      "aws",
      [
        "--endpoint-url",
        endpoint,
        "s3api",
        ...args,
        "--bucket",
        bucket,
        "--output",
        "json",
      ],
      { env, encoding: "utf8", timeout: 30000 },
    );
  }
  function inventory() {
    const sizes =
      JSON.parse(aws("list-objects-v2", "--query", "Contents[].Size")) ?? [];
    return {
      objects: sizes.length,
      bytes: sizes.reduce((sum, n) => sum + n, 0),
    };
  }
  try {
    await Promise.race([
      stopped.then(() => {
        throw Error("RustFS stopped at startup");
      }),
      (async () => {
        for (let n = 0; n < 100; n++) {
          const ready = await fetch(endpoint + "/health/ready", {
            signal: AbortSignal.timeout(1000),
          }).catch(() => null);
          if (ready?.ok) return;
          await sleep(100);
        }
        throw Error("RustFS readiness timeout");
      })(),
    ]);
    aws("create-bucket");
    const phases = {};
    let before = inventory();
    for (const phase of ["hot-cell", "recovery", "many-cell", "idle-return"]) {
      const relay = await proxy(Number(address.split(":")[1]), delay);
      let samples, rows;
      try {
        samples = await benchmark(relay.endpoint, phase);
      } finally {
        rows = await relay.close();
      }
      assert(rows.length, "benchmark bypassed S3 proxy");
      const after = inventory();
      phases[phase] = {
        ...summarize(rows, samples.writes_ms),
        recovery_read_ms: samples.recovery_read_ms,
        storage_before: before,
        storage_after: after,
        storage_delta_bytes: after.bytes - before.bytes,
      };
      before = after;
    }
    writeFileSync(
      values.out,
      JSON.stringify({ delay_ms: delay, phases }, null, 2) + "\n",
      { flag: "wx" },
    );
  } finally {
    store.kill();
    const timer = setTimeout(() => store.kill("SIGKILL"), 3000);
    try {
      await stopped;
    } finally {
      clearTimeout(timer);
    }
  }
}
try {
  await run();
} finally {
  rmSync(temp, { recursive: true, force: true });
}
