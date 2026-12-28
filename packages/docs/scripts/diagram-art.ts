// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import { createElement } from "react";
import { renderToStaticMarkup } from "react-dom/server";
import type { Drawing } from "../content/architecture.ts";
import type { CheerioAPI } from "cheerio";
import {
  Archive,
  Blocks,
  Box,
  Braces,
  Check,
  CircleAlert,
  Clock3,
  Cloud,
  Database,
  File,
  GitBranch,
  HardDrive,
  Inbox,
  Layers,
  LockKeyhole,
  Network,
  Package,
  Radio,
  ReceiptText,
  Server,
  Terminal,
  User,
  type LucideIcon,
} from "lucide-react";

// Decorative glyphs never determine the endpoints, order or outcome.
const glyphs: [RegExp, LucideIcon][] = [
  [/sqlite|database|^db$|kv\b|sql\b|storage/i, Database],
  [/timeout|timer|lease|alarm|deadline|wait|sleep|delay|schedul/i, Clock3],
  [/receipt|checkpoint|cursor/i, ReceiptText],
  [/image|snapshot|archive|backup/i, Archive],
  [/bucket|object store|cloud|\bs3\b/i, Cloud],
  [/fence|auth|lock|epoch|proxy|permission|gate|policy/i, LockKeyhole],
  [/queue|inbox|outbox|batch|job/i, Inbox],
  [/binding|rout|directory|service|peer|network|dispatch/i, Network],
  [/caller|client|operator|browser|user/i, User],
  [/worker|host|server|node|machine|owner|leader|replica|follower/i, Server],
  [/process|sandbox|container|tool|cli\b|command|shell|exec/i, Terminal],
  [/log|disk|wal|ltx|volume/i, HardDrive],
  [/event|socket|stream|subscribe|producer|consumer|message/i, Radio],
  [/file|path|record|config|manifest/i, File],
  [/package|build|artifact|asset/i, Package],
  [/encode|decode|input|json|value|bytes/i, Braces],
  [/count$/i, Database],
  [/cell|counter|account|cart/i, Box],
  [/group|generation|history/i, Layers],
  [/decision|select|\?/i, GitBranch],
  [/fail|error|reject|refuse|conflict|denied|abort|unavailable/i, CircleAlert],
  [/commit|success|verified|ready|^ack$|finished|complete/i, Check],
];
const icons = new Map<LucideIcon, string>();
export function glyph(label: string) {
  const Icon = glyphs.find(([match]) => match.test(label))?.[1] ?? Blocks;
  if (!icons.has(Icon)) {
    const drawing = renderToStaticMarkup(
      createElement(Icon, { "aria-hidden": true, size: 18, strokeWidth: 1.8 }),
    );
    icons.set(Icon, drawing.replace(/ class="[^"]*"/g, ""));
  }
  return icons.get(Icon)!;
}

export function stamp(label: string, x: number, y: number, scale = 1) {
  return (
    '<g aria-hidden="true" transform="translate(' +
    x +
    " " +
    y +
    ") scale(" +
    scale +
    ')">' +
    glyph(label).replace("<svg ", '<svg x="-9" y="-9" ') +
    "</g>"
  );
}

export const paper = `
  <defs>
    <pattern id="grid" width="16" height="16" patternUnits="userSpaceOnUse">
      <circle cx="8" cy="8" r=".83" fill="var(--border)" opacity=".38"/>
    </pattern>
  </defs>
  <rect width="100%" height="100%" fill="url(#grid)"/>
`;

// Keep the renderer’s topology, including back edges, notes and branch boxes.
// Enlarge the geometry while keeping all label and icon aspect ratios intact.
export function illustrate(
  $: CheerioAPI,
  width: number,
  height: number,
  sequence: boolean,
) {
  const svg = $("svg").first();
  const sx = sequence ? 1.14 : 1.4,
    sy = sequence ? 1.08 : 1.23;
  const w = Math.ceil(width * sx),
    h = Math.ceil(height * sy);
  svg.attr({ width: String(w), height: String(h), viewBox: `0 0 ${w} ${h}` });
  const drawing = svg.children().not("defs,style,title,desc");
  const group = $('<g transform="scale(' + sx + " " + sy + ')"/>');
  svg.append(paper, group);
  drawing.appendTo(group);
  group.find("text").each((_, node) => {
    const text = $(node),
      size = Number(text.attr("font-size"));
    const x = Number(text.attr("x")),
      y = Number(text.attr("y"));
    if (!size || !Number.isFinite(x + y) || text.attr("transform")) return;
    const parent = text.parent();
    const box = parent.children("rect").first();
    const icon =
      parent.hasClass("node") &&
      box.length &&
      parent.children("text").length === 1 &&
      Number(box.attr("width")) >= 52;
    const next =
      icon || parent.hasClass("actor")
        ? 14
        : Math.max(size, sequence ? 13 : 12);
    text.attr({
      "font-size": String(next),
      transform: `translate(${x + (icon ? 10 / sx : 0)} ${y}) scale(${1 / sx} ${1 / sy}) translate(${-x} ${-y})`,
    });
    if (icon) {
      const left = Number(box.attr("x")) + 17 / sx;
      parent.append(
        '<g transform="translate(' +
          left +
          " " +
          y +
          ") scale(" +
          1 / sx +
          " " +
          1 / sy +
          ')">' +
          stamp(text.text(), 0, 0, 0.91) +
          "</g>",
      );
    }
    if (parent.hasClass("actor") && box.length) {
      const top = Number(box.attr("y"));
      parent.append(
        '<g transform="translate(' +
          x +
          " " +
          top +
          ") scale(" +
          1 / sx +
          " " +
          1 / sy +
          ')"><circle cy="-6" r="14" fill="var(--surface)" stroke="var(--border)"/>' +
          stamp(text.text(), 0, -6) +
          "</g>",
      );
    }
  });
  const origins = new Set(
    $(".edge")
      .toArray()
      .map((e) => e.attribs["data-from"]),
  );
  group.find(".node, .actor").each((_, node) => {
    const el = $(node);
    const id = el.attr("data-id")!;
    const leaf = !origins.has(id);
    el.attr(
      "data-tone",
      el.hasClass("actor") || el.attr("data-origin")
        ? "start"
        : el.attr("data-shape") === "diamond"
          ? "decision"
          : leaf
            ? "end"
            : "middle",
    );
  });
  svg.append(`<style>
    :root{--decision:#7041bc;--decision-bg:#f3edff;--end:#096957;--end-bg:#e5f7f0}
    [data-tone]{color:var(--accent)}
    [data-tone="end"]{color:var(--end)}
    [data-tone="decision"]{color:var(--decision)}
    .node rect,.actor rect {rx:8px;ry:8px;stroke-width:1}
    .node[data-tone="decision"] polygon {fill:var(--decision-bg);stroke:var(--decision)}
    .node[data-tone="end"] rect {stroke:var(--end);fill:var(--end-bg)}
    .actor text,.node text {fill:var(--fg);font-weight:600}
    .message text,.edge-label text{fill:var(--fg);stroke-width:4px}
    .message[data-line-style="dashed"] text {fill:var(--end)}
    text:target,.message:target text,.edge-label:target text {font-weight:700;fill:var(--accent)}
    .edge:target,.message:target line,.message:target path{stroke:var(--accent);stroke-width:2.2}
    .note:target rect,.block:target rect{stroke:var(--accent);stroke-width:2}
    @media(prefers-color-scheme:dark){:root{--decision:#c8afff;--decision-bg:#31274c;--end:#82e5cc;--end-bg:#123832}}
  </style>`);
}

// Three aligned columns keep parallel paths comparable. A row has no
// implicit dependency on the row above it.
export function architectureSvg(title: string, { columns, paths }: Drawing) {
  const encode = (value: string) =>
    value.replaceAll("&", "&amp;").replaceAll("<", "&lt;");
  const height = 60 + paths.length * 74;
  const column = (i: number) => 115 + 224 * i;
  return `<svg xmlns="http://www.w3.org/2000/svg" width="678" height="${height}" viewBox="0 0 678 ${height}" role="img" aria-labelledby="title desc">
    <title id="title">${encode(title)}</title><desc id="desc">${paths.map((row) => encode(row.join(" → "))).join(". ")}.</desc>
    <style>
    svg{--bg:#f6f8fc;--border:#9ab0d0;--text:#132341;--blue:#244fdb;--purple:#7144be;--green:#086654;--surface:#fff;background:var(--bg)}
    text{font-family:Arial,sans-serif;text-anchor:middle;fill:var(--text)}
    .lane:target rect{stroke-width:2;fill:color-mix(in srgb,currentColor 10%,var(--surface))}
    @media(prefers-color-scheme:dark){svg{--bg:#14243b;--border:#5e7699;--text:#eef5ff;--blue:#a5c3ff;--purple:#c5abff;--green:#7de1cd;--surface:#102036}}
    </style>${paper}
    ${columns.map((label, i) => `<text x="${column(i)}" y="31" font-weight="600" font-size="15">${encode(label)}</text>`).join("")}
    ${paths
      .map(
        (
          row,
          j,
        ) => `<g id="link-${j}" class="lane" transform="translate(0 ${78 + 74 * j})">
      <path d="M207 0h38l-6 -5m6 5-6 5M431 0h38l-6 -5m6 5-6 5" fill="none" stroke="var(--blue)" stroke-width="1.5"/>
      ${row
        .map(
          (
            label,
            i,
          ) => `<g transform="translate(${column(i)} 0)" color="var(--${["blue", "purple", "green"][i]})">
      <rect x="-92" y="-31" width="184" height="62" rx="10" fill="var(--surface)" stroke="currentColor" stroke-opacity=".55"/>
      ${stamp(label, 0, -10)}<text y="19" font-size="14">${encode(label)}</text></g>`,
        )
        .join("")}
    </g>`,
      )
      .join("")}</svg>`;
}
