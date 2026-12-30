// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { createHash } from "node:crypto";
import { once } from "node:events";
import {
  mkdirSync,
  mkdtempSync,
  rmSync,
  readFileSync,
  writeFileSync,
} from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";

const root = import.meta.dirname;
const read = (file) => readFileSync(join(root, file), "utf8");
const json = (file) => JSON.parse(read(file));
const arch = process.arch === "x64" ? "64" : process.arch;
const binary = join(
  root,
  "node_modules/@cloudflare/workerd-" +
    process.platform +
    "-" +
    arch +
    "/bin/workerd",
);

export function validate(profiles, divergences, cases) {
  const supported = ["rust", "node", "python", "v8"];
  assert.deepEqual(Object.keys(cases).sort(), Object.keys(profiles).sort());
  for (const name of supported)
    assert(
      Object.values(profiles).some((list) => list.includes(name)),
      "empty profile " + name,
    );
  for (const [name, list] of Object.entries(profiles)) {
    assert.match(name, /^[a-z]+(-[a-z]+)*$/);
    assert(
      Array.isArray(list) &&
        list.length &&
        list.every((p) => supported.includes(p)),
    );
    assert.equal(new Set(list).size, list.length);
  }
  for (const [key, deviation] of Object.entries(divergences)) {
    const [profile, name] = key.split("/");
    assert(
      key === profile + "/" + name && profiles[name]?.includes(profile),
      key,
    );
    assert(
      typeof deviation.reason === "string" &&
        deviation.reason.trim() &&
        Object.hasOwn(deviation, "actual"),
      key,
    );
    assert.notDeepEqual(
      deviation.actual,
      cases[name],
      "stale divergence " + key,
    );
  }
}

async function capture(profiles) {
  const pin = json("package.json").devDependencies.workerd;
  assert.equal(json("node_modules/workerd/package.json").version, pin);
  const version = execFileSync(binary, ["--version"], {
    encoding: "utf8",
  }).trim();
  assert(
    version.includes(pin.slice(2, 10).replace(/^(....)(..)(..)$/, "$1-$2-$3")),
    version,
  );
  const digest = createHash("sha256")
    .update(read("cases.mjs"))
    .update(read("workerd.capnp"))
    .update(read("profiles.json"))
    .digest("hex");
  mkdirSync(join(root, "dist"), { recursive: true });
  const dir = mkdtempSync(join(root, "dist/data-"));
  const child = spawn(
    binary,
    [
      "serve",
      "workerd.capnp",
      "--control-fd=3",
      "--directory-path=data=" + dir,
    ],
    {
      cwd: root,
      stdio: ["ignore", "ignore", "inherit", "pipe"],
    },
  );
  const stopped = once(child, "exit");
  const lines = createInterface({ input: child.stdio[3] });
  try {
    const [line] = await Promise.race([
      once(lines, "line", { signal: AbortSignal.timeout(10000) }),
      stopped.then(() => {
        throw Error("workerd stopped before listening");
      }),
    ]);
    const { event, port } = JSON.parse(line);
    assert.equal(event, "listen");
    assert(Number.isInteger(port) && port > 0);
    const cases = {};
    for (const name of Object.keys(profiles)) {
      const result = await fetch("http://127.0.0.1:" + port + "/" + name, {
        signal: AbortSignal.timeout(10000),
        redirect: "error",
      });
      assert.equal(result.status, 200, name);
      cases[name] = await result.json();
    }
    return { pin, version, digest, cases };
  } finally {
    lines.close();
    child.kill();
    const timeout = setTimeout(() => child.kill("SIGKILL"), 2000);
    try {
      await stopped;
    } finally {
      clearTimeout(timeout);
      rmSync(dir, { recursive: true, force: true });
    }
  }
}

if (import.meta.main) {
  const args = process.argv.slice(2);
  assert(!args.length || (args.length === 1 && args[0] === "--record"));
  const profiles = json("profiles.json");
  const actual = await capture(profiles);
  validate(profiles, json("divergences.json"), actual.cases);
  if (args.length)
    writeFileSync(
      join(root, "reference.json"),
      JSON.stringify(actual, null, 2) + "\n",
    );
  else assert.deepEqual(actual, json("reference.json"));
  console.log(actual.pin, Object.keys(actual.cases).join(", "));
}
