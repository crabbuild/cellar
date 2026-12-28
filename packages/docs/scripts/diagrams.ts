// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import { drawFlow } from "./feature-flows.ts";
import { illustrate, glyph } from "./diagram-art.ts";
import type { DiagramReference } from "./diagram-references.ts";
import { load } from "cheerio";
import { renderMermaidSVG } from "beautiful-mermaid";
import type { Scene } from "../lib/model.ts";

type Row = { path: string; detail?: string };
type Illustration = {
  svg: string;
  width: number;
  height: number;
  smallest: number;
  title: string;
  original?: string;
  compact?: { width: number; svg: string };
  rows: Row[];
  kind: "sequence" | "flow" | "illustration";
};

// The five standalone offline explorers expect scripts. Rebuild their static
// equivalents from the same decisions so no inert controls reach the site.
export function flowSource(scene: Scene): string {
  const edges = scene.steps.map(
    ({ label }, i) =>
      (i ? "n" + (i - 1) + " --> " : "") + "n" + i + '["' + label + '"]',
  );
  edges.push("n" + scene.failAt + ' -.-> stop["' + scene.failure!.label + '"]');
  return ["flowchart TD", ...edges].join("\n");
}

export function render(code: string) {
  return renderMermaidSVG(code, {
    // SVG images cannot use the page's web fonts. Avoid the varying
    // system-ui metrics that let long transition labels touch adjacent edges.
    font: "Arial",
    bg: "#f6f8fc",
    fg: "#132341",
    accent: "#244fdb",
    border: "#7593c8",
    surface: "#ffffff",
    line: "#385dac",
    muted: "#354d72",
    padding: 18,
    layerSpacing: 24,
  })
    .replace(/@import url\([^)]+\);/g, "")
    .replace(
      "</style>",
      `
    .actor rect, .node[data-shape="rectangle"] rect {
      rx: 6px; ry: 6px; stroke-width: 1.1px;
    }
    .actor rect, .node[data-origin] rect {
      fill: var(--origin, #e6eeff); stroke: var(--accent);
    }
    .node text, .actor text { font-weight: 500; }
    .edge, .message line { stroke-width: 1.3px; stroke-linejoin: round; }
    .lifeline { stroke: var(--border); stroke-dasharray: 3 4; }
    .message[data-line-style="dashed"] line { stroke: var(--return, #096c58); }
    .edge-label rect { stroke: none; rx: 5px; ry: 5px; }
    .message text, .edge-label text {
      paint-order: stroke fill; stroke: var(--bg); stroke-width: 3px;
      stroke-linejoin: round;
    }
    @media (prefers-color-scheme: dark) {
      :root { --bg:#14243b!important; --fg:#eef5ff!important;
        --line:#97b2e4!important; --accent:#a5c3ff!important;
        --muted:#cfdef6!important; --surface:#21395f!important;
        --border:#7496d6!important; --origin:#193a70; --return:#78dec9; }
    }
  </style>`,
    );
}

// The offline illustrations have a fixed dark palette. Only map paints
// in our local copy, preserving labels, marker references and the original
// dark colors when an embedding document requests the dark scheme.
const lightPaint = new Map<string, string>();
for (const [light, paints] of [
  ["#f6f8fc", "0f172a 0d1729 101a2c 111c30 141f34"],
  ["#e1e9f7", "1e293b 182337 1c2639"],
  ["#e9efff", "15273b 143343 102d3e 112332 102b38 123343 1e3a5f"],
  ["#e1f5ee", "14392f 16313b 253027 102b2a 10352e"],
  ["#f0ebff", "302446 1d2039 1b2036 282244"],
  ["#fff2d9", "3d3020 2a271e 252820"],
  ["#ffe9ed", "3f1c2e 4c1528"],
  ["#132341", "f1f5f9 e2e8f0 f8fafc"],
  ["#354d72", "cbd5e1 ddd6fe"],
  ["#516687", "94a3b8 64748b 426176 41516a 53627a 334155 475569"],
  ["#143dbd", "22d3ee 60a5fa"],
  ["#086654", "34d399"],
  ["#6237ae", "a78bfa"],
  ["#904306", "fbbf24"],
  ["#ac2246", "fb7185"],
]) {
  for (const paint of paints.split(" ")) lightPaint.set(paint, light);
}
function themeIllustration(svg: string) {
  const rules = new Set<string>();
  const themed = svg.replace(
    /(fill|stroke|stop-color|background)(="|:\s*)#([a-f0-9]{6})\b/g,
    (match, property, separator, paint) => {
      const light = lightPaint.get(paint);
      if (!light) return match;
      rules.add("--p" + paint + ":" + light);
      return property + separator + "var(--p" + paint + ", #" + paint + ")";
    },
  );
  return themed.replace(
    "</svg>",
    "<style>text.label { stroke-width: 3px; } @media (prefers-color-scheme: light) { :root {" +
      [...rules].join(";") +
      "} }</style></svg>",
  );
}

export function describe(
  svg: string,
  name: string,
  featured?: string,
): Illustration {
  if (/<script|\son\w+=|<foreignObject/i.test(svg))
    throw Error("Unsupported SVG " + name);
  const $ = load(svg, { xml: true });
  const root = $("svg").first();
  const [, , width, height] = (root.attr("viewBox") || "")
    .split(/\s+/)
    .map(Number);
  const labels = new Map<string, string>();
  $(".node, .actor").each((_, node) => {
    const id = $(node).attr("data-id");
    if (id)
      labels.set(
        id,
        $(node).attr("data-label") || (id === "_start" ? "Start" : "End"),
      );
  });
  const label = (id: string) => {
    const value = labels.get(id);
    if (!value) throw Error("Missing endpoint " + id + " in " + name);
    return value;
  };
  const rows: Row[] = [];
  const destinations = new Set<string>();
  // Use the layout's actual endpoints and branch labels. Note and block
  // elements are painted in separate layers, so restore their reading order.
  $(".edge[data-from]").each((_, el) => {
    $(el).attr("id", "link-" + rows.length);
    const a = el.attribs;
    const start = a["data-arrow-start"] === "true";
    const end = a["data-arrow-end"] === "true";
    if (end) destinations.add(a["data-to"]);
    if (start) destinations.add(a["data-from"]);
    const arrow = start ? (end ? " ↔ " : " ← ") : end ? " → " : " — ";
    rows.push({
      path: label(a["data-from"]) + arrow + label(a["data-to"]),
      detail: a["data-label"],
    });
  });
  const messages = $(".message text, .note text, .block text").toArray();
  messages.sort((a, b) => Number($(a).attr("y")) - Number($(b).attr("y")));
  for (const el of messages) {
    const parent = $(el).parent();
    (parent.children("text").length > 1 ? $(el) : parent).attr(
      "id",
      "link-" + rows.length,
    );
    const detail = $(el).text().trim();
    const path = parent.hasClass("message")
      ? label(parent.attr("data-from")!) +
        " → " +
        label(parent.attr("data-to")!)
      : parent.hasClass("note")
        ? parent
            .attr("data-actors")!
            .split(",")
            .map((id) => label(id.trim()))
            .join(" · ")
        : "Branch";
    rows.push({ path, detail });
  }
  const authored = root
    .children("desc")
    .first()
    .text()
    .replace(/\s+/g, " ")
    .trim();
  const title = root.children("title").first().text() || name;
  if (authored) {
    for (const sentence of authored.split(/(?<=\.)\s+/))
      rows.push({ path: sentence });
  }
  if (!width || !height || !rows.length)
    throw Error("Incomplete diagram " + name);
  if (!authored) {
    $(".node[data-id]").each((_, node) => {
      if (!destinations.has(node.attribs["data-id"]))
        $(node).attr("data-origin", "true");
    });
    root.attr("role", "img").attr("aria-labelledby", "title desc");
    root.prepend('<title id="title"/><desc id="desc"/>');
    $("#title").text(title);
    $("#desc").text(
      rows
        .map(({ path, detail }) => (detail ? path + " · " + detail : path))
        .join(". "),
    );
  }
  let compact;
  if (featured) {
    const narrow = load($.xml(), { xml: true });
    drawFlow(narrow, featured, true);
    compact = {
      width: Number(narrow("svg").first().attr("width")),
      svg: narrow.xml(),
    };
    drawFlow($, featured, false);
  } else if (!authored) illustrate($, width, height, messages.length > 0);
  const sizes = $("text")
    .toArray()
    .map((el) => Number($(el).attr("font-size")))
    .filter(Boolean);
  return {
    compact,
    svg: authored ? themeIllustration($.xml()) : $.xml(),
    kind: authored ? "illustration" : messages.length ? "sequence" : "flow",
    width: authored ? Math.ceil(width) : Number(root.attr("width")),
    height: authored ? Math.ceil(height) : Number(root.attr("height")),
    smallest: Math.min(authored && !$(".lane").length ? 11 : 14, ...sizes),
    title,
    rows,
  };
}

const escape = (s: string) =>
  s.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll('"', "&quot;");

// Shared by hand-written walkthroughs and imported Markdown. Use phrasing
// elements so a standalone Markdown image remains valid inside a paragraph.
export function reader(
  src: string,
  image: Illustration,
  alt?: string,
  reference?: DiagramReference,
  compactSrc?: string,
) {
  const { width, height, smallest, title, rows, kind } = image;
  const first = rows[0];
  const description =
    alt || [title, first.path, first.detail].filter(Boolean).join(" · ");
  const lines = rows
    .map(
      ({ path, detail }, index) =>
        '<span role="listitem"' +
        (index === 0 ? ' aria-current="true"' : "") +
        '><span class="connection-icon" aria-hidden="true">' +
        glyph(path) +
        '</span><span><span class="connection-path">' +
        escape(path) +
        "</span>" +
        (detail
          ? '<span class="diagram-detail">' + escape(detail) + "</span>"
          : "") +
        "</span></span>",
    )
    .join("");
  // Avoid scaling a three-step sketch up to poster size. The cap still
  // gives a 10px label 14px at full width, above the text-view threshold.
  const maxHeight = Math.min(540, Math.ceil(height * 1.4));
  const unit =
    kind === "sequence" ? "message" : kind === "flow" ? "connection" : "path";
  return `<span class="diagram" data-kind="${kind}" data-min-font="${smallest}" style="--figure-height:${maxHeight}px">
    <a href="${escape(src)}" data-zoom aria-haspopup="dialog" aria-label="Enlarge diagram · ${escape(description)}">
      <span class="diagram-open">Enlarge <span aria-hidden="true">↗</span></span>
      <img loading="lazy" ${compactSrc && image.compact ? `data-compact="${escape(compactSrc)}" data-narrow="${image.compact.width}" data-wide="${width}"` : ""} src="${escape(src)}" alt="${escape(description)}" width="${width}" height="${height}">
    </a>
    <button type="button" data-switch hidden>Read as text</button>
    <span class="diagram-lines" role="list" aria-label="${escape(title)}" tabindex="0">${lines}</span>
    <span class="trace-bar" style="--progress:${100 / rows.length}%" ${rows.length > 1 ? "inert" : "hidden"}>
      <button type="button" data-hop="-1" aria-label="Previous ${unit}">←</button>
      <span aria-live="polite" aria-atomic="true">
        <span class="connection-index">1 / ${rows.length}</span>
        <span class="connection-copy">${escape(first.path)}${first.detail ? " · " + escape(first.detail) : ""}</span>
      </span>
      <button type="button" data-hop="1" aria-label="Next ${unit}">→</button>
    </span>
    ${
      reference || image.original
        ? `<span class="drawing-links">
      ${reference ? '<a data-reference href="' + escape(reference.link) + '">' + escape(reference.label) + " ↗</a>" : ""}
      ${image.original ? '<a href="' + escape(image.original) + '">Original drawing ↗</a>' : ""}
      </span>`
        : ""
    }
  </span>`;
}

// A long left-to-right chain can make the labels smaller than the surrounding
// code. Prefer a vertical layout when it increases the fitted type size.
export function layout(code: string, title: string, featured?: string) {
  const original = describe(render(code), title, featured);
  if (featured) return original;
  const vertical = code.replace(/^(\s*(?:graph|flowchart)\s+)LR\b/, "$1TD");
  if (vertical === code || original.width <= 3 * original.height)
    return original;
  const stacked = describe(render(vertical), title);
  if (JSON.stringify(original.rows) !== JSON.stringify(stacked.rows))
    throw Error("Reflow changed the connections in " + title);
  const font = (diagram: Illustration) =>
    diagram.smallest * Math.min(320 / diagram.width, 540 / diagram.height);
  return font(stacked) > font(original) ? stacked : original;
}
