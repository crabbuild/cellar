// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { readFileSync, writeFileSync } from "node:fs";
import { posix } from "node:path";
import { excerpts } from "../content/excerpts.ts";
import { diagramFiles } from "./diagram-references.ts";
import { entries } from "./inventory.ts";
import { signatureFiles } from "./signatures.ts";

// Keep GitHub's path filtering ahead of runner allocation. Discovery globs in
// the workflow cover new guides and optional projects. Derive the rest from
// the same declarations that the importer uses.
const workflow = "../../.github/workflows/docs-website.yml";
export const current = readFileSync(workflow, "utf8");
const section = /(^      # Imported sources\..*\n)(?:      - .*\n)*/m;
if (!section.test(current)) throw Error("Missing website input list");

export function matches(file: string, yaml = current) {
  const block = yaml.match(/^    paths:\n(?:      .*\n)+/m)?.[0];
  if (!block) throw Error("Missing website path filters");
  let included = false;
  for (const [, pattern] of block.matchAll(/^      - '?([^'\n]+)'?$/gm)) {
    const exclude = pattern.startsWith("!");
    if (posix.matchesGlob(file, exclude ? pattern.slice(1) : pattern)) {
      included = !exclude;
    }
  }
  return included;
}

const discovery = current.replace(section, "$1");
const inputs = new Set([
  ...entries.flatMap(({ source }) => (source ? [source] : [])),
  ...Object.values(excerpts).map(([path]) => path),
  ...signatureFiles,
  ...diagramFiles,
  // The read-authority diagram test checks the Rust decision directly.
  "crates/cellule/durability/raft/cell_groups/read_authority.rs",
]);
const paths = [...inputs]
  .filter((file) => !matches(file, discovery))
  .sort()
  .map((file) => {
    if (!/^[\w./-]+$/.test(file)) throw Error("Unexpected source path " + file);
    return "      - " + file + "\n";
  })
  .join("");
export const updated = current.replace(section, "$1" + paths);
if (import.meta.main && process.argv.includes("--write")) {
  writeFileSync(workflow, updated);
}
