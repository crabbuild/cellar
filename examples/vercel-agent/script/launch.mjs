// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import { mkdir, open } from "node:fs/promises";
import { resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { setTimeout as delay } from "node:timers/promises";
import { createDemoServer } from "./server.mjs";
import { storeEnvironment } from "./store.mjs";

const host = process.env.CELLULE_AI_HOST;
if (!host)
  throw new Error(
    "Set CELLULE_AI_HOST to the development cellule-vercel-agent-example executable",
  );
const provider = process.env.CELLULE_AI_PROVIDER ?? "openai";
const model =
  provider === "fixture"
    ? "increment-three-v1"
    : (process.env.CELLULE_AI_MODEL ?? "gpt-6-luna");
if (provider === "openai" && !process.env.OPENAI_API_KEY)
  throw new Error(
    "Load OPENAI_API_KEY with node --env-file=/path/to/openai.env",
  );
const directory = resolve(
  process.env.CELLULE_AI_DEMO_DATA ?? ".cellule/vercel-chat",
);
const storage = storeEnvironment(directory);
await mkdir(directory, { recursive: true });
// Prevent two demo launchers from competing for this bucket or port.
const lock = await open(resolve(directory, "demo.lock"), "wx").catch(() => {
  throw new Error(
    "Demo directory is already in use. After an unclean launcher exit, remove demo.lock only after confirming its process stopped.",
  );
});
await lock.writeFile(String(process.pid));
let child,
  exited,
  backendUrl,
  url,
  observerToken = "",
  stopping = false,
  restarting = false;
const demo = createDemoServer({
  backend: () => backendUrl,
  token: () => observerToken,
  provider,
  model,
  directory,
  storage: {
    backend: storage.CELLULE_AI_STORE === "s3" ? "s3" : "local",
    bucket: storage.CELLULE_BUCKET,
    ...(storage.CELLULE_AI_STORE === "s3"
      ? { endpoint: storage.S3_ENDPOINT }
      : {}),
  },
  restart: async (reset) => {
    if (restarting) throw new Error("Restart already in progress");
    restarting = true;
    try {
      backendUrl = undefined;
      observerToken = randomUUID();
      reset();
      child?.kill("SIGKILL");
      await exited;
      await start();
    } finally {
      restarting = false;
    }
  },
});
async function start() {
  if (stopping) throw new Error("Demo is stopping");
  // Replacements start with empty local storage and recover from the same bucket.
  const generation = randomUUID();
  observerToken = randomUUID();
  let output = "",
    error;
  child = spawn(
    resolve(host),
    ["--listen", "127.0.0.1:0", "--internal-listen", "127.0.0.1:0"],
    {
      env: {
        ...storage,
        CELLULE_AI_PROVIDER: provider,
        CELLULE_AI_MODEL: model,
        CELLULE_NODE_ENTRY: fileURLToPath(
          new URL("../dist/app.js", import.meta.url),
        ),
        CELLULE_NODE_EXECUTABLE: process.execPath,
        CELLULE_NODE: `ai-demo-${generation}`,
        CELLULE_TEST_DATA_DIR: resolve(directory, generation),
        CELLULE_TOKIO_THREADS: "2",
        CELLULE_PLACEMENT_WEIGHT: "1",
        CELLULE_WAKER_TICK_MS: "250",
        CELLULE_REBALANCE_INTERVAL_MS: "0",
        CELLULE_HANDLER_BUDGET_S: "120",
        CELLULE_SHUTDOWN_TOTAL_MS: "8000",
        CELLULE_AI_EVENTS_URL: `${url}/internal/events`,
        CELLULE_AI_EVENTS_TOKEN: observerToken,
        CELLULE_AI_SERVICES_URL: url,
        CELLULE_AI_SERVICES_TOKEN: observerToken,
        RUST_LOG: "warn",
      },
      stdio: ["ignore", "pipe", "pipe"],
    },
  );
  exited = new Promise((resolve) => child.once("close", resolve));
  child.on("error", (e) => {
    error = e;
  });
  child.stdout.on("data", (bytes) => {
    output = (output + bytes).slice(-16000);
  });
  // Keep diagnostics local; never forward provider/host diagnostics to the browser.
  child.stderr.on("data", () => {});
  const deadline = Date.now() + 30000;
  while (Date.now() < deadline) {
    if (error || child.exitCode !== null)
      throw new Error("Worker failed to start");
    const address = /cellule listening on (\S+)/.exec(output)?.[1];
    if (address) {
      try {
        if (
          (
            await fetch(`http://${address}/.well-known/cellule/health`, {
              signal: AbortSignal.timeout(1000),
            })
          ).ok
        ) {
          backendUrl = `http://${address}`;
          return;
        }
      } catch {
        /* Wait for readiness. */
      }
    }
    await delay(100);
  }
  throw new Error("Worker readiness timed out");
}
async function stop() {
  if (stopping) return;
  stopping = true;
  await demo.close();
  child?.kill("SIGTERM");
  if (child) {
    await Promise.race([exited, delay(10000, undefined, { ref: false })]);
    if (child.pid && child.exitCode === null && child.signalCode === null) {
      child.kill("SIGKILL");
      await exited;
    }
  }
  await lock.close();
  const { unlink } = await import("node:fs/promises");
  await unlink(resolve(directory, "demo.lock"));
}
process.on("SIGINT", () => void stop());
process.on("SIGTERM", () => void stop());
try {
  await new Promise((resolve, reject) => {
    demo.server.once("error", reject);
    demo.server.listen(
      Number(process.env.CELLULE_AI_DEMO_PORT ?? 4318),
      "127.0.0.1",
      resolve,
    );
  });
  url = `http://127.0.0.1:${demo.server.address().port}`;
  await start();
  console.log(`Cellule AI chat: ${url} (${provider} / ${model})`);
} catch (error) {
  await stop();
  throw error;
}
