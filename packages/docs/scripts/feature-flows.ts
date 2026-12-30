// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import type { Flow } from "../content/diagrams.ts";
import { picture } from "./system-map.ts";
import { stamp, paper, lightEndpoints, tracePaint } from "./diagram-art.ts";

// Place the three irregular branch layouts with explicit connection ports.
type Node = [
  x: number,
  y: number,
  width: number,
  icon: string,
  tone?: "start" | "end" | "branch" | "warn",
];
type Path = [
  from: string,
  to: string,
  d: string,
  label?: [x: number, y: number],
];
type Drawing = { height: number; nodes: Record<string, Node>; paths: Path[] };
const drawings: Record<string, Drawing> = {
  order: {
    height: 464,
    nodes: {
      A: [160, 58, 248, "client", "start"],
      B: [160, 174, 248, "database"],
      C: [160, 290, 248, "storage"],
      E: [160, 406, 248, "verified", "end"],
      D: [464, 58, 248, "outbox"],
      F: [464, 174, 248, "stream"],
      G: [464, 290, 248, "inbox"],
      H: [464, 406, 248, "ack", "end"],
    },
    paths: [
      ["A", "B", "M160 88V144"],
      ["B", "C", "M160 204V260"],
      ["B", "D", "M284 174H298Q312 174 312 160V72Q312 58 326 58H340"],
      ["C", "E", "M160 320V376"],
      ["D", "F", "M464 88V144"],
      ["F", "G", "M464 204V260"],
      ["G", "H", "M464 320V376"],
    ],
  },
  placement: {
    height: 408,
    nodes: {
      A: [179, 57, 296, "application", "start"],
      C: [478, 57, 230, "network", "start"],
      B: [312, 211, 394, "directory"],
      D: [160, 350, 248, "server", "end"],
      E: [464, 350, 248, "server", "end"],
    },
    paths: [
      [
        "A",
        "B",
        "M97 87V142Q97 157 112 157H141Q156 157 156 172V181",
        [97, 119],
      ],
      ["A", "B", "M261 87V181", [261, 119]],
      ["C", "B", "M478 87V181", [478, 119]],
      ["B", "D", "M245 241V266Q245 281 230 281H175Q160 281 160 296V320"],
      ["B", "E", "M379 241V266Q379 281 394 281H449Q464 281 464 296V320"],
    ],
  },
  limits: {
    height: 500,
    nodes: {
      A: [312, 54, 266, "decision", "branch"],
      B: [160, 194, 252, "reject", "warn"],
      C: [464, 194, 264, "handler"],
      D: [464, 300, 264, "decision", "branch"],
      E: [160, 444, 252, "service", "end"],
      F: [464, 444, 264, "storage", "warn"],
    },
    paths: [
      [
        "A",
        "B",
        "M240 84V96Q240 109 227 109H173Q160 109 160 122V164",
        [160, 136],
      ],
      [
        "A",
        "C",
        "M384 84V96Q384 109 397 109H451Q464 109 464 122V164",
        [464, 136],
      ],
      ["C", "D", "M464 224V270"],
      ["D", "E", "M332 300H176Q160 300 160 316V414", [160, 367]],
      ["D", "F", "M464 330V414", [464, 367]],
    ],
  },
};

const skin = `
<style>
:root {--focus:var(--accent);--sheet:#f7faff;--ink:#122746;--card:#fff;--wire:#839ac0;--border:#a8bddd;--accent:#214fda;--blue:#e9f0ff;--teal:#08745e;--mint:#e6f7f1;--violet:#673fb5;--lavender:#f2eeff;--amber:#a15511;--cream:#fff4e5}
@media(prefers-color-scheme:dark){
 :root{--sheet:#112039;--ink:#edf4ff;--card:#1b3151;--wire:#829aba;--border:#546d96;--accent:#99bbff;--blue:#213e73;--teal:#7de5c9;--mint:#0f3b3a;--violet:#cbb3ff;--lavender:#342a54;--amber:#ffcb88;--cream:#48331f}
}
text{font-family:Arial,sans-serif;fill:var(--ink);font-weight:600}
.node {color:var(--accent);--fill:var(--card);--stroke:var(--border)}
.start {--fill:var(--blue);--stroke:var(--accent)}
.end {--fill:var(--mint);--stroke:var(--teal);color:var(--teal)}
.warn {--fill:var(--cream);--stroke:var(--amber);color:var(--amber)}
.branch {--fill:var(--lavender);--stroke:var(--violet);color:var(--violet)}
.node rect.box{fill:var(--fill);stroke:var(--stroke);stroke-width:1.3}
.link {color:var(--wire)}
.link path{stroke:currentColor;fill:none;stroke-width:2;marker-end:url(#arrow)}
.link text{fill:var(--ink)}
.link rect{stroke:var(--border);fill:var(--sheet)}
.link:target,svg:not(:has(.link:target)) #link-0 {color:var(--accent)}
:is(.link:target,svg:not(:has(.link:target)) #link-0) path{stroke-width:3;marker-end:url(#active)}
:is(.link:target,svg:not(:has(.link:target)) #link-0) rect{stroke:var(--accent);fill:var(--blue)}
:is(.link:target,svg:not(:has(.link:target)) #link-0) text{fill:var(--accent)}
</style>
<defs>
 <marker id="arrow" viewBox="0 0 10 10" markerWidth="10" markerHeight="10" refX="10" refY="5" orient="auto" markerUnits="userSpaceOnUse"><path d="M0 0L10 5L0 10Z" fill="var(--wire)"/></marker>
 <marker id="active" viewBox="0 0 10 10" markerWidth="12" markerHeight="12" refX="10" refY="5" orient="auto" markerUnits="userSpaceOnUse"><path d="M0 0L10 5L0 10Z" fill="var(--accent)"/></marker>
</defs>
<rect width="100%" height="100%" fill="var(--sheet)"/>`;
const escape = (text: string) =>
  text.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;");

// The phone layout keeps the vertical rhythm of the desktop drawing. Only
// connector coordinates scale horizontally. Labels wrap at word boundaries
// and the node padding replaces the decorative icon on narrow screens.
function lines(label: string, width: number) {
  if (label.length * 7.6 <= width - 14) return [label];
  const parts = label.split(" ");
  const choices = parts
    .slice(1)
    .map((_, i) => [
      parts.slice(0, i + 1).join(" "),
      parts.slice(i + 1).join(" "),
    ]);
  const balance = ([a, b]: string[]) => Math.abs(a.length - b.length);
  return choices.sort((a, b) => balance(a) - balance(b))[0] ?? [label];
}

export function drawFlow(
  title: string,
  flow: Flow,
  key: string,
  compact: boolean,
) {
  const width = compact ? 320 : 624;
  const scale = width / 624;
  const spec = drawings[key];
  if (!spec) throw Error("Unknown diagram layout " + key);
  if (flow.length !== spec.paths.length) throw Error("Review links in " + key);
  const labels = new Map<string, string>();
  const rows = flow.map(([from, to, detail]) => ({
    path: from + " → " + to,
    detail,
  }));
  const links = spec.paths.map(([from, to, d, label], i) => {
    const [a, b, detail, dir] = flow[i];
    if (dir || !!detail !== !!label)
      throw Error("Review branch " + i + " in " + key);
    for (const [id, name] of [
      [from, a],
      [to, b],
    ]) {
      if (!spec.nodes[id] || (labels.has(id) && labels.get(id) !== name))
        throw Error("Review edge " + i + " in " + key);
      labels.set(id, name);
    }
    let badge = "";
    if (label && detail) {
      const [cx, y] = label;
      const x = cx * scale;
      const width = Math.max(46, detail.length * 7.5 + (compact ? 14 : 24));
      badge = `<rect x="${x - width / 2}" y="${y - 14}" width="${width}" height="28" rx="14"/><text x="${x}" y="${y + 5}" text-anchor="middle" font-size="14">${escape(detail)}</text>`;
    }
    return `<g class="link" id="link-${i}" data-from="${from}" data-to="${to}"><path class="wire" d="${d}" transform="scale(${scale} 1)" vector-effect="non-scaling-stroke"/>${badge}</g>`;
  });
  const nodes = Object.entries(spec.nodes).map(
    ([id, [x, y, w, icon, tone]]) => {
      const name = labels.get(id);
      if (!name) throw Error("Missing " + key + " node " + id);
      const left = (x - w / 2) * scale;
      const caption = compact ? lines(name, w * scale) : [name];
      return `<g class="node ${tone ?? ""}" id="part-${id}" data-id="${id}">
      <rect class="box" x="${left}" y="${y - 30}" width="${w * scale}" height="60" rx="11"/>
      ${compact ? "" : `<rect class="chip" x="${left + 10}" y="${y - 16}" width="32" height="32" rx="9" style="--wash:var(--card)"/>` + stamp(icon, left + 26, y, 1.05)}
      ${caption.map((line, i) => `<text x="${x * scale + (compact ? 0 : 13)}" y="${y + (compact ? 5 : 6) + (i - (caption.length - 1) / 2) * 17}" text-anchor="middle" font-size="${compact ? 14 : 16}">${escape(line)}</text>`).join("")}
    </g>`;
    },
  );
  const active = spec.paths.map(([a, b], i) =>
    lightEndpoints(i, "part-" + a, "part-" + b),
  );
  const style = compact
    ? skin.replaceAll(
        /markerWidth="\d+" markerHeight="\d+"/g,
        'markerWidth="12" markerHeight="17" preserveAspectRatio="none"',
      )
    : skin;
  return {
    ...picture(
      title,
      rows,
      width,
      spec.height,
      style +
        paper +
        tracePaint +
        "<style>" +
        active.join("") +
        "</style>" +
        links.join("") +
        nodes.join(""),
    ),
    rows,
  };
}
