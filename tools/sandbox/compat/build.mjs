// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { build } from "esbuild";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { resolve } from "node:path";
import { root, verify } from "./inventory.mjs";
await verify(
  JSON.parse(await readFile(resolve(root, "manifest.json"), "utf8")),
);
const output = resolve(root, "dist");
await mkdir(output, { recursive: true });
for (const [fixture, platform] of [
  ["lifetimes", "neutral"],
  ["storage", "neutral"],
  ["callbacks", "neutral"],
  ["rpc", "neutral"],
  ["container", "neutral"],
  ["module", "neutral"],
  ["container-module", "neutral"],
  ["container-lifecycle", "node"],
  ["sandbox", "node"],
  ["sandbox-module", "node"],
  ["sandbox-rpc", "node"],
  ["sandbox-preview", "node"],
  ["web-streams", "node"],
  ["web-writable", "node"],
  ["web-inputs", "node"],
  ["web-websocket", "node"],
  ["web-upgrade", "node"],
  ["web-messages", "node"],
  ["http-rpc", "node"],
]) {
  for (const format of platform === "node" ? ["esm"] : ["iife", "esm"]) {
    const result = await build({
      absWorkingDir: root,
      entryPoints: [`fixtures/${fixture}.mjs`],
      bundle: true,
      write: false,
      format,
      platform,
      globalName: format === "iife" ? "CelluleApp" : undefined,
      target: "es2023",
      metafile: true,
      plugins: [
        {
          name: "cellule-cloudflare-profile",
          setup(builder) {
            builder.onResolve({ filter: /^cloudflare:workers$/ }, () => ({
              path: resolve(
                root,
                "../../../packages/cellule-cloudflare/workers.js",
              ),
            }));
          },
        },
      ],
    });
    const name = `${fixture}.${format === "iife" ? "bundle.js" : "mjs"}`;
    await writeFile(resolve(output, name), result.outputFiles[0].contents);
    await writeFile(
      resolve(output, `${name}.inputs.json`),
      JSON.stringify(result.metafile, null, 2) + "\n",
    );
  }
}
