// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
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
  rows: Row[];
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
    bg: "#f6f8fc",
    fg: "#132341",
    accent: "#244fdb",
    border: "#6585c1",
    surface: "#e9efff",
    line: "#496eb8",
    muted: "#354d72",
    padding: 18,
    layerSpacing: 24,
  })
    .replace(/@import url\([^)]+\);/g, "")
    .replace(
      "</style>",
      `
    .message text, .edge-label text {
      paint-order: stroke fill; stroke: var(--bg); stroke-width: 3px;
      stroke-linejoin: round;
    }
    @media (prefers-color-scheme: dark) {
      :root { --bg:#14243b!important; --fg:#eef5ff!important;
        --line:#97b2e4!important; --accent:#a5c3ff!important;
        --muted:#cfdef6!important; --surface:#21395f!important;
        --border:#7496d6!important; }
    }
  </style>`,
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
  // Use the layout's actual endpoints and branch labels. Note and block
  // elements are painted in separate layers, so restore their reading order.
  $(".edge[data-from]").each((_, el) => {
    const a = el.attribs;
    const start = a["data-arrow-start"] === "true";
    const end = a["data-arrow-end"] === "true";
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
  const sizes = $("text")
    .toArray()
    .map((el) => Number($(el).attr("font-size")))
    .filter(Boolean);
  return {
    svg: $.xml(),
    width: Math.ceil(width),
    height: Math.ceil(height),
    smallest: Math.min(authored ? 11 : 13, ...sizes),
    title,
    rows,
  };
}

const escape = (s: string) =>
  s.replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll('"', "&quot;");

// Shared by hand-written walkthroughs and imported Markdown. Use phrasing
// elements so a standalone Markdown image remains valid inside a paragraph.
export function reader(src: string, image: Illustration, alt?: string) {
  const { width, height, smallest, title, rows } = image;
  const first = rows[0];
  const description =
    alt || [title, first.path, first.detail].filter(Boolean).join(" · ");
  const lines = rows
    .map(
      ({ path, detail }) =>
        '<span role="listitem"><span>' +
        escape(path) +
        (detail
          ? '<span class="diagram-detail">' + escape(detail) + "</span>"
          : "") +
        "</span></span>",
    )
    .join("");
  return `<span class="diagram" data-min-font="${smallest}">
    <a href="${escape(src)}" data-zoom aria-haspopup="dialog" aria-label="Enlarge diagram · ${escape(description)}">
      <span class="diagram-open">Enlarge <span aria-hidden="true">↗</span></span>
      <img loading="lazy" src="${escape(src)}" alt="${escape(description)}" width="${width}" height="${height}">
    </a>
    <button type="button" data-switch hidden>Read as text</button>
    <span class="diagram-lines" role="list" aria-label="${escape(title)}" tabindex="0">${lines}</span>
  </span>`;
}

// A long left-to-right chain can make the labels smaller than the surrounding
// code. Prefer a vertical layout when it increases the fitted type size.
export function layout(code: string, title: string) {
  const original = describe(render(code), title);
  const vertical = code.replace(/^(\s*(?:graph|flowchart)\s+)LR\b/, "$1TD");
  if (vertical === code || original.width <= 3 * original.height)
    return original;
  const stacked = describe(render(vertical), title);
  if (JSON.stringify(original.rows) !== JSON.stringify(stacked.rows))
    throw Error("Reflow changed the connections in " + title);
  const font = (diagram: Illustration) =>
    diagram.smallest * Math.min(320 / diagram.width, 510 / diagram.height);
  return font(stacked) > font(original) ? stacked : original;
}
