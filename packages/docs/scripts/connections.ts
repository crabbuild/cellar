// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import type { Flow } from "../content/diagrams.ts";
import type { Scene } from "../lib/model.ts";
import { escapeXml, picture, palette } from "./system-map.ts";
import { stamp, tracePaint, lightEndpoints } from "./diagram-art.ts";
import { drawFlow } from "./feature-flows.ts";

export function sceneFlow(scene: Scene): Flow {
  const result: Flow = scene.steps
    .slice(1)
    .map(({ label }, i) => [scene.steps[i].label, label]);
  result.push([scene.steps[scene.failAt!].label, scene.failure!.label]);
  return result;
}

// Estimate the bold Arial advances conservatively, including all-caps API
// names. Prefer a path, word or case boundary within long identifiers.
function split(value: string, space: number, size: number) {
  const lines: string[] = [];
  let line = "";
  const advance = (s: string) =>
    Array.from(s).reduce(
      (w, c) =>
        w +
        size *
          (/[ ilI.,:;!|']/u.test(c)
            ? 0.32
            : /[MW@%mw]/.test(c)
              ? 0.95
              : /[a-z0-9]/.test(c)
                ? 0.58
                : 0.73),
      0,
    );
  for (let part of value.split(/\s+/)) {
    if (line && advance(line + " " + part) <= space) {
      line += " " + part;
      continue;
    }
    if (line) lines.push(line);
    while (advance(part) > space) {
      let end = 1;
      while (end < part.length && advance(part.slice(0, end + 1)) <= space)
        end++;
      const edge = Array.from({ length: end }, (_, i) => end - i).find(
        (i) =>
          /[_./-]/.test(part[i - 1]) ||
          /[_./-]/.test(part[i]) ||
          /[a-z][A-Z]/.test(part.slice(i - 1, i + 1)),
      );
      const cut = edge && edge > 1 ? edge : end;
      lines.push(part.slice(0, cut));
      part = part.slice(cut);
    }
    line = part;
  }
  return [...lines, line];
}

function label(
  lines: string[],
  x: number,
  y: number,
  size: number,
  style = "",
) {
  return lines
    .map(
      (line, i) =>
        `<text class="${style}" text-anchor="middle" x="${x}" y="${y + (i - (lines.length - 1) / 2) * (size + 4) + size * 0.34}" font-size="${size}">${escapeXml(line)}</text>`,
    )
    .join("");
}

// Long branch names and cycles are easier to compare as independent
// transitions than as overlapping back edges. Each link gets its own row.
function connections(title: string, flow: Flow, compact: boolean) {
  const width = compact ? 320 : 688,
    margin = compact ? 12 : 24,
    gap = compact ? 32 : 184;
  const w = (width - margin * 2 - gap) / 2,
    size = compact ? 14 : 16;
  let y = margin;
  const rows = flow.map(([from, to, detail, dir]) => ({
    path: from + " " + (dir ?? "→") + " " + to,
    detail,
  }));
  const destinations = new Set(flow.map(([, to]) => to));
  const origins = new Set<string>();
  const body = flow
    .map(([from, to, detail, dir], i) => {
      const icon = compact ? 0 : 34;
      const a = split(from, w - icon - 16, size),
        b = split(to, w - icon - 16, size);
      const via = detail
        ? split(detail, compact ? width - 38 : gap - 20, 14)
        : [];
      const adjustment = compact && via.length ? via.length * 18 + 8 : 0;
      const h = Math.max(
        compact ? 48 : 62,
        Math.max(a.length, b.length) * (size + 4) + 20,
        compact ? 0 : via.length * 18 + 32,
      );
      const cy = y + adjustment + h / 2;
      const x = w + margin,
        uy = cy + (!compact && via.length ? via.length * 9 + 6 : 0);
      const panel = (
        lines: string[],
        left: number,
        source: string,
        tone: string,
      ) => {
        const origin = !destinations.has(source) && !origins.has(source);
        if (origin) origins.add(source);
        return `<g class="node ${tone}" data-id="${escapeXml(source)}"${origin ? ' data-origin="true"' : ""}>
      <rect class="box" x="${left}" y="${cy - h / 2}" width="${w}" height="${h}" rx="11"/>
      ${compact ? "" : stamp(source, left + 22, cy, 1.03)}
      ${label(lines, left + (w + icon) / 2, cy, size)}
    </g>`;
      };
      const row = `<g class="link" id="link-${i}">
      ${panel(a, margin, from, "data")}${panel(b, width - margin - w, to, "state")}
      ${label(via, width / 2, compact ? y + via.length * 9 : cy - 7, 14, "note")}
      <path class="wire" d="M${x + 3} ${uy}H${width - x - 3}" style="${dir === "↔" || dir === "←" ? "marker-start:url(#head);" : ""}${dir === "—" || dir === "←" ? "marker-end:none;" : ""}"/>
    </g>`;
      y += adjustment + h + (compact ? 13 : 18);
      return row;
    })
    .join("");
  const highlight = `<style>
 :is(.link:target,:root:not(:has(:target)) #link-0) .box{stroke:var(--focus);stroke-width:2;fill:var(--wash)}
 :is(.link:target,:root:not(:has(:target)) #link-0) .wire {stroke-width:2.6}
 :is(.link:target,:root:not(:has(:target)) #link-0) .node {color:var(--focus)}
 :is(.link:target,:root:not(:has(:target)) #link-0) text.note{fill:var(--focus);font-weight:600}
 </style>`;
  return {
    ...picture(
      title,
      rows,
      width,
      y - (compact ? 13 : 18) + margin,
      palette + highlight + body,
    ),
    rows,
  };
}
// A layered graph works for short progressions, forks and joins. If there
// is a cycle, a crossing, or a skipped level, use the transition view so
// edges cannot run through an unrelated node.
function levels(flow: Flow) {
  if (flow.some(([, , , dir]) => dir)) return;
  const ranks = new Map<string, number>();
  for (const [from, to] of flow) {
    ranks.set(from, 0);
    ranks.set(to, 0);
  }
  for (let i = 0; i < ranks.size; i++) {
    let changed = false;
    for (const [from, to] of flow) {
      if (ranks.get(to)! > ranks.get(from)!) continue;
      ranks.set(to, ranks.get(from)! + 1);
      changed = true;
    }
    if (!changed) break;
  }
  if (flow.some(([from, to]) => ranks.get(from)! + 1 !== ranks.get(to))) return;
  const tiers = Array.from(
    { length: Math.max(...ranks.values()) + 1 },
    () => [] as string[],
  );
  for (const [name, rank] of ranks) tiers[rank].push(name);
  if (tiers.some((t) => t.length > 3) || tiers.length > 7) return;
  for (let i = 1; i < tiers.length; i++) {
    const edges = flow.filter(([a]) => ranks.get(a) === i - 1);
    // Order siblings by parent, preserving the authored order of choices.
    tiers[i].sort(
      (a, b) =>
        tiers[i - 1].indexOf(edges.find((e) => e[1] === a)![0]) -
        tiers[i - 1].indexOf(edges.find((e) => e[1] === b)![0]),
    );
    if (edges.length > Math.max(tiers[i - 1].length, tiers[i].length)) return;
    for (const [a, b] of edges)
      for (const [c, d] of edges) {
        if (
          tiers[i - 1].indexOf(a) < tiers[i - 1].indexOf(c) &&
          tiers[i].indexOf(b) > tiers[i].indexOf(d)
        )
          return;
      }
  }
  return tiers;
}

function layered(
  title: string,
  flow: Flow,
  tiers: string[][],
  compact: boolean,
) {
  const width = compact ? 320 : 660,
    margin = compact ? 8 : 26,
    gap = compact ? 10 : 34;
  const font = compact ? 14 : 16;
  const parts = new Map<
    string,
    { x: number; top: number; bottom: number; id: number }
  >();
  const nodes: string[] = [],
    links: string[] = [],
    active: string[] = [];
  let y = margin;
  for (const [i, tier] of tiers.entries()) {
    const cell = (width - 2 * margin + gap) / tier.length;
    const w = Math.min(cell - gap, compact ? 226 : 324);
    const icon = !compact && tier.length < 3;
    const captions = tier.map((name) =>
      split(
        name,
        w - (icon ? 52 : compact && tier.length === 3 ? 12 : 16),
        font,
      ),
    );
    const h = Math.max(
      compact ? 48 : 62,
      Math.max(...captions.map((l) => l.length)) * (font + 4) + 22,
    );
    if (i) {
      const annotated = flow.some(([, to, via]) => tier.includes(to) && via);
      y += annotated ? 82 : compact ? 34 : 44;
    }
    tier.forEach((name, j) => {
      const x = width / 2 + (j - (tier.length - 1) / 2) * cell;
      const id = parts.size;
      parts.set(name, { x, top: y, bottom: y + h, id });
      const tone = name.endsWith("?")
        ? "control"
        : flow.some(([from]) => name === from)
          ? "data"
          : "state";
      nodes.push(`<g class="node ${tone}" id="n${id}" data-id="${escapeXml(name)}" ${!i ? 'data-origin="true"' : ""}>
      <rect class="box" x="${x - w / 2}" y="${y}" width="${w}" height="${h}" rx="11"/>
      ${icon ? stamp(name, x - w / 2 + 22, y + h / 2, 1.04) : ""}
      ${label(captions[j], x + (icon ? 16 : 0), y + h / 2, font)}
     </g>`);
    });
    y += h;
  }
  const badges: { left: number; right: number; y: number }[] = [];
  for (const [i, [from, to, via]] of flow.entries()) {
    const a = parts.get(from)!,
      b = parts.get(to)!;
    const direction = Math.sign(b.x - a.x);
    const join = flow.filter(([, dest]) => dest === to).length > 1;
    const fork = flow.filter(([src]) => src === from).length > 1;
    const start = a.x + (fork ? direction * (compact ? 18 : 36) : 0),
      end = b.x - (join ? direction * (compact ? 18 : 36) : 0);
    const mid = via
      ? join
        ? b.top - 20
        : a.bottom + 20
      : (a.bottom + b.top) / 2;
    const radius = Math.min(9, Math.abs(end - start) / 2);
    const d =
      start === end
        ? `M${start} ${a.bottom}V${b.top}`
        : `M${start} ${a.bottom}V${mid - radius}q0 ${radius} ${direction * radius} ${radius}H${end - direction * radius}q${direction * radius} 0 ${direction * radius} ${radius}V${b.top}`;
    let badge = "";
    if (via) {
      const cx = join ? start : end,
        cy = join ? a.bottom + 28 : b.top - 30;
      const w = Math.max(52, via.length * 8.4 + 20);
      if (
        cx - w / 2 < 4 ||
        cx + w / 2 > width - 4 ||
        badges.some(
          (b) =>
            Math.abs(b.y - cy) < 30 &&
            cx + w / 2 + 8 > b.left &&
            cx - w / 2 < b.right,
        )
      )
        return;
      badges.push({ left: cx - w / 2, right: cx + w / 2, y: cy });
      badge = `<rect class="box" x="${cx - w / 2}" y="${cy - 14}" width="${w}" height="28" rx="14"/>${label([via], cx, cy, 14, "note")}`;
    }
    links.push(
      `<g class="link" id="link-${i}" data-from="${escapeXml(from)}" data-to="${escapeXml(to)}"><path class="wire" d="${d}"/>${badge}</g>`,
    );
    active.push(lightEndpoints(i, "n" + a.id, "n" + b.id));
  }
  const rows = flow.map(([from, to, detail]) => ({
    path: from + " → " + to,
    detail,
  }));
  return {
    ...picture(
      title,
      rows,
      width,
      y + margin,
      palette +
        tracePaint +
        `<style>.node:not(.data) .box{stroke:currentColor;fill:var(--wash)}${active.join("")}</style>` +
        links.join("") +
        nodes.join(""),
    ),
    rows,
  };
}

export function flowFigure(title: string, flow: Flow, key?: string) {
  const tiers = key ? undefined : levels(flow);
  const draw = (compact: boolean) =>
    key
      ? drawFlow(title, flow, key, compact)
      : ((tiers && layered(title, flow, tiers, compact)) ??
        connections(title, flow, compact));
  const wide = draw(false);
  return {
    ...wide,
    compact: draw(true),
    title,
    smallest: 14,
    kind: "flow" as const,
  };
}
