// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

import { build } from "esbuild";
import { resolve } from "node:path";
const root = import.meta.dirname;
for (const format of ["esm", "iife"]) {
  await build({
    absWorkingDir: root,
    entryPoints: ["cellar.mjs"],
    bundle: true,
    format,
    platform: "neutral",
    target: "es2023",
    globalName: format === "iife" ? "CellarApp" : undefined,
    alias: {
      "cloudflare:workers": resolve(
        root,
        "../../../packages/cellar-cloudflare/workers.js",
      ),
    },
    outfile: format === "esm" ? "dist/node.mjs" : "dist/embed.js",
  });
}
