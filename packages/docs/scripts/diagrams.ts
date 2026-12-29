// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import {
  ChevronLeft,
  ChevronRight,
  List,
  MoveHorizontal,
  Expand,
  Play,
  Pause,
  Workflow,
  type LucideIcon,
} from "lucide-react";
import { flowFigure } from "./connections.ts";
import { systemFigure } from "./system-map.ts";
import type { SystemMap } from "../content/systems.ts";
import type { Flow } from "../content/diagrams.ts";
import { illustrate, glyph } from "./diagram-art.ts";
import type { DiagramReference } from "./diagram-references.ts";
import { load } from "cheerio";
import { renderMermaidSVG } from "beautiful-mermaid";

type Row = { path: string; detail?: string };
export type Illustration = {
  system?: boolean;
  svg: string;
  width: number;
  height: number;
  smallest: number;
  title: string;
  original?: string;
  compact?: { width: number; height: number; svg: string };
  rows: Row[];
  kind: "sequence" | "flow" | "illustration";
};

export function render(code: string) {
  if (!/^sequenceDiagram\b/.test(code.trim()))
    throw Error("Mermaid is reserved for sequence diagrams");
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
  })
    .replace(/@import url\([^)]+\);/g, "")
    .replace(
      "</style>",
      `
    .actor rect {
      fill: var(--origin, #e6eeff); stroke: var(--accent);
    }
    .message line { stroke-width: 1.3px; stroke-linejoin: round; }
    .lifeline { stroke: var(--border); stroke-dasharray: 3 4; }
    .message[data-line-style="dashed"] line { stroke: var(--return, #096c58); }
    .message text {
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

export function describe(svg: string, name: string): Illustration {
  if (/<script|\son\w+=|<foreignObject/i.test(svg))
    throw Error("Unsupported SVG " + name);
  const $ = load(svg, { xml: true });
  const root = $("svg").first();
  const [, , width, height] = (root.attr("viewBox") || "")
    .split(/\s+/)
    .map(Number);
  const labels = new Map<string, string>();
  $(".actor").each((_, node) => {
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
  // Restore reading order across separate message, note and block layers.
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
    root.attr("role", "img").attr("aria-labelledby", "title desc");
    root.prepend('<title id="title"/><desc id="desc"/>');
    $("#title").text(title);
    $("#desc").text(
      rows
        .map(({ path, detail }) => (detail ? path + " · " + detail : path))
        .join(". "),
    );
  }
  if (!authored) illustrate($, width, height);
  const sizes = $("text")
    .toArray()
    .map((el) => Number($(el).attr("font-size")))
    .filter(Boolean);
  return {
    svg: authored ? themeIllustration($.xml()) : $.xml(),
    kind: authored ? "illustration" : "sequence",
    width: authored ? Math.ceil(width) : Number(root.attr("width")),
    height: authored ? Math.ceil(height) : Number(root.attr("height")),
    smallest: Math.min(authored && !$(".lane").length ? 11 : 14, ...sizes),
    title,
    rows,
  };
}

const escape = (s: string) =>
  s.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll('"', "&quot;");

const controlIcon = (icon: LucideIcon, size = 17) =>
  renderToStaticMarkup(
    createElement(icon, { size, "aria-hidden": true, strokeWidth: 1.9 }),
  );

// Keep the standalone SVG script-free. Project its actual node rectangles
// onto the HTML image, including the side gutters introduced by object-fit.
// A repeated node in a row diagram belongs only to that row.
function targets(
  drawing: Pick<Illustration, "svg" | "width" | "height">,
  maxHeight: number,
  layout: "wide" | "narrow",
) {
  const { svg, width, height } = drawing;
  const $ = load(svg, { xml: true });
  const links = $(".link").toArray();
  const percent = (value: number) => Number((value * 100).toFixed(3)) + "%";
  const buttons = $(".node[data-id]")
    .toArray()
    .map((el, i) => {
      const node = $(el),
        box = node.children(".box").first(),
        id = node.attr("data-id")!;
      const row = node.closest(".link").get(0);
      const indices = links.flatMap((link, index) => {
        const matches = row
          ? row === link
          : $(link).attr("data-from") === id || $(link).attr("data-to") === id;
        return matches ? [index] : [];
      });
      const label = node
        .children("text:not(.note)")
        .toArray()
        .map((n) => $(n).text())
        .join(" ");
      if (!indices.length || !box.length || !label)
        throw Error("Missing target for " + id);
      const edges = ["x", "y", "width", "height"].map((key, n) =>
        percent(Number(box.attr(key)) / (n % 2 ? height : width)),
      );
      const [x, y, w, h] = edges;
      return `<button type="button" tabindex="${i ? -1 : 0}" data-node="${indices.join(",")}" aria-label="Trace ${escape(label)}" style="left:${x};top:${y};width:${w};height:${h}"></button>`;
    });
  if (!buttons.length) return "";
  return `<span class="diagram-targets" role="group" aria-label="Select a component to trace its connections" data-layout="${layout}" style="max-width:${(maxHeight * width) / height}px">${buttons.join("")}</span>`;
}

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
        '><button type="button" data-pick="' +
        index +
        '" tabindex="' +
        (index === 0 ? 0 : -1) +
        '" disabled><span class="connection-icon" aria-hidden="true">' +
        glyph(path) +
        '</span><span><span class="connection-path">' +
        escape(path) +
        "</span>" +
        (detail
          ? '<span class="diagram-detail">' + escape(detail) + "</span>"
          : "") +
        "</span></button></span>",
    )
    .join("");
  // Prefer the compact layout. If even that won't fit, scroll within the
  // figure rather than shrinking labels below 12px in either dimension.
  const minWidth = Math.ceil(((image.compact?.width ?? width) * 12) / smallest);
  const maxHeight = image.compact
    ? Math.max(height, image.compact.height, 540)
    : Math.max(
        Math.ceil((height * 12) / smallest),
        Math.min(540, Math.ceil(height * 1.4)),
      );
  const unit =
    kind === "sequence" ? "message" : kind === "flow" ? "connection" : "path";
  const hotspots =
    kind === "flow" && rows.length > 1
      ? targets(image, maxHeight, "wide") +
        (image.compact ? targets(image.compact, maxHeight, "narrow") : "")
      : "";
  return `<span class="diagram" data-kind="${kind}"${image.system ? ' data-system="true"' : ""} data-min-font="${smallest}" style="--figure-min-width:${minWidth}px;--figure-height:${maxHeight}px">
    <span class="diagram-surface"><a href="${escape(src)}" data-zoom aria-haspopup="dialog" aria-label="Enlarge diagram · ${escape(description)}">
      ${controlIcon(Expand)} Enlarge</a>
      <span class="diagram-scroll" role="group" aria-label="${escape(title)}">
      <img loading="lazy" ${compactSrc && image.compact ? `data-compact="${escape(compactSrc)}" data-narrow="${image.compact.width}" data-wide="${width}" data-tall="${image.compact.height}" data-height="${height}"` : ""} src="${escape(src)}" alt="${escape(description)}" width="${width}" height="${height}">
      ${hotspots}</span></span>
    <span class="pan-hint">${controlIcon(MoveHorizontal, 16)} Scroll sideways to see more</span>
    ${hotspots ? '<span class="trace-hint">Select a component to trace its connections</span>' : ""}
    <button type="button" data-switch hidden>${controlIcon(List)}${controlIcon(Workflow)}<span>Read as text</span></button>
    <span class="diagram-lines" role="list" aria-label="${escape(title)}" tabindex="0">${lines}</span>
    <span class="trace-bar" style="--progress:${100 / rows.length}%" ${rows.length > 1 ? "inert" : "hidden"}>
      <span class="trace-caption" aria-live="polite" aria-atomic="true">
        <span class="connection-index">1 / ${rows.length}</span>
        <span class="connection-copy">${escape(first.path)}${first.detail && !image.system ? " · " + escape(first.detail) : ""}</span>
        ${image.system ? '<span class="connection-explanation">' + escape(first.detail ?? "") + "</span>" : ""}
      </span>
      <span class="trace-actions">
        <button type="button" data-hop="-1" aria-label="Previous ${unit}">${controlIcon(ChevronLeft, 20)}</button>
        <button type="button" data-play aria-label="Play diagram" title="Play diagram">${controlIcon(Play, 16)}${controlIcon(Pause, 16)}</button>
        <button type="button" data-hop="1" aria-label="Next ${unit}">${controlIcon(ChevronRight, 20)}</button>
      </span>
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

export function layout(
  source: string | Flow | SystemMap,
  title: string,
  featured?: string,
): Illustration {
  if (typeof source === "string") return describe(render(source), title);
  if (Array.isArray(source)) return flowFigure(title, source, featured);
  return systemFigure(source);
}
