// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { execFileSync } from "node:child_process";
import { readFileSync, readdirSync } from "node:fs";
import { join, resolve } from "node:path";
import {
  sections,
  href,
  type Item,
  type Scene,
  type Section,
} from "../lib/model.ts";
import { primitiveSource } from "./code.ts";
import { walkthrough } from "../content/exercises.ts";
import { signature } from "./signatures.ts";
import { introductions } from "../content/introductions.ts";
import { primitives } from "../content/primitives.ts";

export const root = resolve("../..");
export const tracked = new Set(
  execFileSync("git", ["ls-files"], {
    cwd: root,
    encoding: "utf8",
    maxBuffer: 8e6,
  })
    .trim()
    .split("\n"),
);
export const sha = execFileSync("git", ["rev-parse", "HEAD"], {
  encoding: "utf8",
}).trim();
const read = (p: string) => readFileSync(join(root, p), "utf8");
export const flows: Record<string, Scene> = JSON.parse(
  execFileSync("python3", ["scripts/flows.py"], { encoding: "utf8" }),
);
export type Entry = Item & { md: string; scene?: Scene };
const catalog = JSON.parse(read("docs/catalog.json"));
const entries: Entry[] = [];
export const sources = new Map<string, string>();
const used = new Set<string>();
function add(
  slug: string,
  options: Partial<Item> & { md?: string; scene?: Scene },
) {
  const section = (slug.split("/")[0] || "") as Section;
  if (!(section in sections) || used.has(slug) || !/^[a-z0-9/-]*$/.test(slug))
    throw Error("Invalid or duplicate path " + slug);
  used.add(slug);
  // Keep machine-local usernames from historical reports out of the site and search.
  const md = (
    options.md ?? (options.source ? read(options.source) : "")
  ).replace(/\/(?:Users|home)\/[\w.-]+\//g, "$HOME/");
  const title = (
    options.title ??
    md.match(/^# (.+)/m)?.[1] ??
    sections[section]
  ).replaceAll("`", "");
  const summary = options.summary ?? introductions[slug];
  if (!summary || summary.length > 160 || !/[.!?]$/.test(summary))
    throw Error("Write a short introduction for " + slug);
  entries.push({ ...options, slug, section, md, title, summary });
  if (options.source) sources.set(options.source, slug);
}

const routeMap = new Map(
  [
    ...readFileSync("README.md", "utf8").matchAll(
      /^\| ([\w/-]+) \| \[\d\d\]\(\.\.\/\.\.\/(docs\/[^)]+)\)/gm,
    ),
  ].map((m) => [m[2], m[1]]),
);
const paths: Record<string, string> = {
  "docs/README.md": "",
  "docs/adr/README.md": "design/decisions",
  "docs/design/README.md": "design",
};
const flowPages: Record<string, string> = {
  "build/calls": "routing",
  "build/transactions": "write",
  "operate/recovery": "recovery",
  "deploy/packaging": "deployment",
  "build/background-work": "async",
  "operate/runbooks": "shutdown",
};
const strip = (p: string) =>
  p
    .replace(/(\/README)?\.md$/, "")
    .toLowerCase()
    .replaceAll("_", "-");
if (catalog.schema_version !== 1 || routeMap.size !== 27)
  throw Error("Review catalog or guide mapping");
for (const doc of catalog.documents) {
  const p = "docs/" + doc.path;
  const slug =
    routeMap.get(p) ??
    paths[p] ??
    strip(doc.path)
      .replace(/^adr\//, "design/decisions/")
      .replace(/^templates\//, "contribute/templates/");
  const md = read(p);
  let kind = doc.category;
  let title = doc.title;
  if (slug === "start/quickstart") title = "Run your first cell";
  if (!slug) {
    sources.set(p, slug);
    continue;
  }
  if (doc.category === "Design") {
    const status = md.match(
      /^Status: \**(Implemented|Experimental|Proposed)\b/m,
    );
    if (status) kind = status[1];
  }
  const group = slug.startsWith("design/multi-raft")
    ? "Multi-Raft"
    : slug.startsWith("design/decisions")
      ? "Decisions"
      : slug.startsWith("design/")
        ? "Components"
        : undefined;
  add(slug, {
    source: p,
    md,
    title,
    kind,
    group,
    scene: flows[flowPages[slug]],
  });
}
for (const p of readdirSync("content", { recursive: true, encoding: "utf8" })
  .filter((p) => p.endsWith(".md"))
  .sort()) {
  const slug = p === "index.md" ? "" : strip(p).replace(/\/index$/, "");
  const source = "packages/docs/content/" + p;
  const md = read(source);
  add(slug, { source, md, kind: "Guide", summary: md.split("\n\n")[1].trim() });
}
for (const [id, scene] of Object.entries(flows)) {
  const guide = Object.keys(flowPages).find((s) => flowPages[s] === id)!;
  const md =
    scene.steps
      .map(
        (s) => "## " + s.label + "\n\n**" + s.actor + "** — " + s.description,
      )
      .join("\n\n") +
    "\n\n## " +
    scene.failure!.label +
    "\n\n" +
    scene.failure!.description +
    "\n\n[Read the full guide](" +
    href(guide) +
    ")";
  add("architecture/" + id + "-flow", {
    title: scene.name,
    kind: "Interactive flow",
    scene,
    md,
  });
}
const exampleGroups = new Map<string, string>();
for (const row of readFileSync("README.md", "utf8")
  .split("Example slugs |")[1]
  .split("\n")
  .filter((s) => s.startsWith("| "))) {
  for (const m of row.matchAll(/`([\w-]+)`/g))
    exampleGroups.set(m[1], row.split("|")[1].trim());
}
const recipes = JSON.parse(read("examples/catalog.json")).examples as {
  name: string;
  guide: string;
}[];
for (const x of recipes)
  if (!tracked.has("examples/" + x.guide)) throw Error(x.guide);
for (const p of [...tracked].sort()) {
  if (/^docs\/.*\.md$/.test(p) && !sources.has(p))
    throw Error("Unmapped guide " + p);
  if (/^examples\/[^/]+\/README.md$/.test(p)) {
    const name = p.split("/")[1],
      group = exampleGroups.get(name);
    if (!group) throw Error("Assign an example group to " + name);
    const tags = ["bindings", "streaming", "primitive-guest-storage"].includes(
      name,
    )
      ? ["Rust", "Python", "JS / TS"]
      : name.startsWith("python") || name === "modal-sandbox-gateway"
        ? ["Python"]
        : [
              "javascript",
              "node",
              "vercel-agent",
              "pi-agent",
              "filesystem-agent",
              "cloudflare-sandbox-gateway",
            ].includes(name)
          ? ["JS / TS"]
          : ["Rust"];
    if (
      [
        "container",
        "sandbox",
        "native-container",
        "distributed-fleet",
      ].includes(name)
    )
      tags.push("Container engine");
    if (/^(cloudflare|modal|vercel|ec2-)/.test(name)) tags.push("Cloud lab");
    if (
      name === "ec2-counter" ||
      name.startsWith("raft") ||
      name.startsWith("primitive-")
    )
      tags.push("Raft");
    if (name.startsWith("primitive-")) tags.push("Test harness");
    add("examples/" + name, {
      source: p,
      group,
      tags,
      kind: tags.includes("Test harness") ? "Test fixture" : "Example",
    });
  }
  if (
    p.startsWith("crates/") &&
    p.endsWith(".md") &&
    !p.endsWith(".crates.io.md")
  ) {
    add("reference/" + strip(p), {
      source: p,
      kind: "Crate guide",
      group: p.split("/")[1],
    });
  }
  if (/^tools\/.*\/README.md$/.test(p)) {
    add("reference/" + strip(p), {
      source: p,
      kind: "Tooling",
      group: "Tools",
    });
  }
}
add("examples", {
  source: "examples/README.md",
  title: "Example library",
});
for (const [slug, p] of Object.entries({
  "languages/typescript": "packages/cellule-sdk/README.md",
  "languages/cloudflare": "packages/cellule-cloudflare/README.md",
  "languages/r2": "packages/cellule-cloudflare/r2.md",
  "languages/previews": "packages/cellule-cloudflare/previews.md",
  "operate/console": "packages/console/README.md",
})) {
  add(slug, { source: p, kind: "Integration" });
}
const inventory = JSON.parse(
  read("tools/multi-raft/release/primitive-inventory.json"),
).entries as {
  id: string;
  symbols: string[];
  owners: string[];
  permission: string;
  proof: string;
  recovery: string;
  ordering: string;
}[];
const mapped = new Set<string>();
for (const [group, rows] of Object.entries(primitives)) {
  for (const [
    id,
    title,
    symbol,
    example,
    guide,
    action,
    situation,
    mechanism,
    boundary,
    key,
  ] of rows) {
    const { labels, markdown } = signature(id);
    const scene = {
      name: "How it works",
      steps: labels.map((label, i) => ({
        label,
        description: [situation, mechanism, boundary][i],
      })),
    };
    const extra = inventory.filter(
      (e) =>
        key &&
        ((id === "kv" && e.id.startsWith("kv-")) ||
          e.id === key ||
          e.id === "javascript-" + key ||
          e.id === "python-" + key),
    );
    const md = [
      ...walkthrough(id, primitiveSource(id, sha)),
      ...markdown,
      "## Failure and recovery",
      boundary,
      "## Explore the implementation",
      "- [Related example · " +
        example +
        "](" +
        href("examples/" + example) +
        ")\n- [Read the guide · " +
        (entries.find((e) => e.slug === guide)?.title ?? guide) +
        "](" +
        href(guide) +
        ")\n- [SDK reference](/docs/reference/sdk/) · [Configuration and limits](/docs/reference/configuration/)",
    ];
    if (extra.length) {
      md.push(
        "## Shared-group contract",
        "The [primitive inventory](/source/tools/multi-raft/release/primitive-inventory.json) lists coverage requirements. Check [primitives on shared groups](/docs/design/multi-raft/primitives/) and [production readiness](/docs/operate/readiness/) for current limits.",
      );
      for (const e of extra) {
        mapped.add(e.id);
        md.push(
          "### " +
            (e.id.startsWith("javascript-")
              ? "JavaScript"
              : e.id.startsWith("python-")
                ? "Python"
                : "Rust · " + e.id),
          ["Permission", "Proof", "Ordering", "Recovery"]
            .map((label, i) => {
              const rule = [e.permission, e.proof, e.ordering, e.recovery][i];
              const parts = rule.split("; ");
              if (parts.length === 1 || rule.split(/\s+/).length <= 26)
                return "- **" + label + "** — " + rule;
              return (
                "- **" +
                label +
                "**\n" +
                parts.map((part) => "  - " + part).join("\n")
              );
            })
            .join("\n"),
          e.symbols.map((s) => "`" + s + "`").join(" · "),
          e.owners.map((s) => "[" + s + "](/source/" + s + ")").join(" · "),
        );
      }
    }
    add("primitives/" + id, {
      title,
      summary: action,
      group,
      kind: "Primitive",
      tags: [symbol],
      md: md.join("\n\n"),
      scene,
    });
  }
}
for (const entry of inventory)
  if (!mapped.has(entry.id)) throw Error("Unmapped primitive " + entry.id);
for (const section of Object.keys(sections))
  if (!used.has(section))
    throw Error("Missing collection guide for " + section);
for (const slug of Object.keys(introductions))
  if (!used.has(slug)) throw Error("Stale introduction for " + slug);
export { entries };
