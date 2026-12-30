// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { build } from "esbuild";
import { resolve } from "node:path";
const root = import.meta.dirname;
for (const format of ["esm", "iife"]) {
  await build({
    absWorkingDir: root,
    entryPoints: ["cellule.mjs"],
    bundle: true,
    format,
    platform: "neutral",
    target: "es2023",
    globalName: format === "iife" ? "CelluleApp" : undefined,
    alias: {
      "cloudflare:workers": resolve(
        root,
        "../../../packages/cellule-cloudflare/workers.js",
      ),
    },
    outfile: format === "esm" ? "dist/node.mjs" : "dist/embed.js",
  });
}
