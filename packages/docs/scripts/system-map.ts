// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import type { SystemMap, Part } from "../content/systems.ts";
import { stamp, paper } from "./diagram-art.ts";

export const escapeXml = (s: string) =>
  s
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;");
export const palette = `
<style>
:root{--sheet:#f7faff;--card:#fff;--text:#132a49;--note:#465f7d;--border:#b7c9e2;--wire:#7089ac;--focus:#1f50da;--ring:#97baff;--blue:#2053c9;--sky:#edf4ff;--purple:#6943af;--lilac:#f4f1fe;--teal:#057561;--mint:#eaf8f5;--warning:#9b5419}
@media(prefers-color-scheme:dark){
:root{--sheet:#0e1d33;--card:#182f4d;--text:#f2f6ff;--note:#bdd0e8;--border:#526d93;--wire:#90a6c5;--focus:#8fbdff;--ring:#3362ab;--blue:#95baff;--sky:#132a4c;--purple:#ceb7ff;--lilac:#282442;--teal:#7be5ca;--mint:#123531;--warning:#ffca8e}}
text{font-family:Arial,Helvetica,sans-serif;fill:var(--text);font-weight:600}
.control{color:var(--purple);--wash:var(--lilac)}
.data{color:var(--blue);--wash:var(--sky)}
.state{color:var(--teal);--wash:var(--mint)}
.panel{fill:var(--wash);stroke:currentColor;stroke-opacity:.21}
.heading{fill:currentColor;font-weight:bold;letter-spacing:.35px}
.box{fill:var(--card);stroke:var(--border);stroke-width:1.2}
.note{fill:var(--note);font-weight:400}
.wire{fill:none;stroke:var(--wire);stroke-width:1.8;marker-end:url(#head)}
.link:target .wire, :root:not(:has(:target)) #link-0 .wire{stroke:var(--focus);stroke-width:2.65;marker-end:url(#lit)}
.active{fill:var(--focus)}
</style>
<defs>
${["head", "lit"].map((id, i) => `<marker id="${id}" viewBox="0 0 10 10" markerWidth="9" markerHeight="9" refX="10" refY="5" orient="auto-start-reverse" markerUnits="userSpaceOnUse"><path d="M0 0L10 5L0 10Z" fill="var(--${i ? "focus" : "wire"})"/></marker>`).join("")}
</defs>
<rect width="100%" height="100%" fill="var(--sheet)"/>${paper}`;

export type Row = { path: string; detail?: string };
export function picture(
  title: string,
  rows: Row[],
  width: number,
  height: number,
  body: string,
) {
  if (!rows.length) throw Error("No connections in " + title);
  const desc = rows
    .map((r) => r.path + (r.detail ? " · " + r.detail : ""))
    .join(". ");
  return {
    width,
    height,
    svg: `<svg xmlns="http://www.w3.org/2000/svg" width="${width}" height="${height}" viewBox="0 0 ${width} ${height}" role="img" aria-labelledby="title desc"><title id="title">${escapeXml(title)}</title><desc id="desc">${escapeXml(desc)}</desc>${body}</svg>`,
  };
}
type Box = { x: number; y: number; w: number; h: number; part: Part };
// Place the elbow in the gutter between rows. Fan-out wires leave from
// distinct ports. A return wire passes around the entire row.
function connector(a: Box, b: Box, route?: string) {
  const side = route === "left" ? -1 : route === "right" ? 1 : 0;
  if (route === "return") {
    const direction = Math.sign(b.x - a.x);
    const y = a.y + a.h / 2;
    return `M${a.x} ${y}v12q0 10 ${direction * 10} 10H${b.x - direction * 10}q${direction * 10} 0 ${direction * 10} -10V${y}`;
  }
  if (a.y === b.y) {
    const s = Math.sign(b.x - a.x);
    return `M${a.x + (s * a.w) / 2} ${a.y}H${b.x - (s * b.w) / 2}`;
  }
  const s = Math.sign(b.y - a.y);
  const y = a.y + (s * a.h) / 2,
    end = b.y - (s * b.h) / 2;
  const x = a.x + side * Math.round(a.w * 0.21),
    to = b.x + side * Math.round(b.w * 0.21);
  if (x === to) return `M${x} ${y}V${end}`;
  const mid =
    Math.min(y, end) + Math.min(a.h === 88 ? 19 : 37, Math.abs(end - y) / 2);
  const u = Math.sign(to - x),
    r = Math.min(10, Math.abs(to - x) / 2);
  return `M${x} ${y}V${mid - s * r}q0 ${s * r} ${u * r} ${s * r}H${to - u * r}q${u * r} 0 ${u * r} ${s * r}V${end}`;
}

export function systemDrawing(spec: SystemMap, compact: boolean) {
  const width = compact ? 320 : 690,
    margin = compact ? 6 : 20,
    pad = compact ? 8 : 18;
  const gap = compact ? 16 : 38,
    h = compact ? 88 : 80;
  const boxes = new Map<string, Box>();
  const panels: string[] = [],
    nodes: string[] = [];
  let top = margin;
  for (const { title, rows, tone, alignRight, center } of spec.bands) {
    let y = top + (compact ? 45 : 51);
    for (const parts of rows) {
      const w =
        parts.length === 1
          ? compact
            ? 170
            : 244
          : Math.floor(
              (width - 2 * (margin + pad) - gap * (parts.length - 1)) /
                parts.length,
            );
      for (const [i, part] of parts.entries()) {
        const [id, label, detail, icon] = part;
        if (boxes.has(id)) throw Error("Duplicate component " + id);
        const x = width / 2 + (i - (parts.length - 1) / 2) * (w + gap),
          cy = y + h / 2;
        boxes.set(id, { x, y: cy, w, h, part });
        const words =
          compact && w < 110 && label.length > 8 && label.includes(" ")
            ? label.split(" ")
            : [label];
        const x0 = x - w / 2;
        nodes.push(`<g class="node ${tone}" id="part-${id}" data-id="${id}">
         <rect class="box" x="${x0}" y="${y}" width="${w}" height="${h}" rx="${compact ? 10 : 13}"/>
         ${compact ? stamp(icon, x, y + 23, 1.05) : `<rect x="${x0 + 13}" y="${cy - 17}" width="34" height="34" rx="10" fill="var(--wash)"/>${stamp(icon, x0 + 30, cy, 1.13)}`}
         ${words.map((t, j) => `<text x="${compact ? x : x0 + 58}" y="${compact ? y + 61 + (j - (words.length - 1) / 2) * 17 : cy - 4}" font-size="${compact ? 14 : 16}" text-anchor="${compact ? "middle" : "start"}">${escapeXml(t)}</text>`).join("")}
         ${compact ? "" : `<text class="note" x="${x0 + 58}" y="${cy + 18}" font-size="14">${escapeXml(detail)}</text>`}
       </g>`);
      }
      y += h + (compact ? 42 : 54);
    }
    const bottom =
      y -
      (compact ? 42 : 54) +
      pad +
      (spec.links.some(
        ([a, , , route]) =>
          route === "return" && rows.at(-1)?.some(([id]) => id === a),
      )
        ? 26
        : 0);
    panels.push(`<g class="${tone}"><rect class="panel" x="${margin}" y="${top}" width="${width - 2 * margin}" height="${bottom - top}" rx="17"/>
   <text class="heading" x="${center ? width / 2 : alignRight ? width - margin - pad : margin + pad}" y="${top + (compact ? 28 : 32)}" font-size="${compact ? 14 : 15}" text-anchor="${center ? "middle" : alignRight ? "end" : "start"}">${escapeXml(title)}</text></g>`);
    top = bottom + gap;
  }
  const styles: string[] = [],
    rows: Row[] = [];
  const paths = spec.links.map(([from, to, detail, route], i) => {
    const a = boxes.get(from),
      b = boxes.get(to);
    if (!a || !b)
      throw Error(
        "Unknown component in " + spec.title + " · " + from + " → " + to,
      );
    rows.push({ path: a.part[1] + " → " + b.part[1], detail });
    const active =
      `:root:has(#link-${i}:target)` +
      (i === 0 ? ",:root:not(:has(:target))" : "");
    styles.push(
      `:is(${active}) :is(#part-${from},#part-${to}) .box{stroke:var(--focus);stroke-width:2}:is(${active}) #part-${to} .box{fill:var(--sky)}`,
    );
    return `<g id="link-${i}" class="link" data-from="${from}" data-to="${to}"><path class="wire" d="${connector(a, b, route)}"/></g>`;
  });
  return {
    ...picture(
      spec.title,
      rows,
      width,
      top - gap + margin,
      palette +
        "<style>" +
        styles.join("") +
        "</style>" +
        panels.join("") +
        paths.join("") +
        nodes.join(""),
    ),
    rows,
  };
}
export function systemFigure(spec: SystemMap) {
  const wide = systemDrawing(spec, false),
    compact = systemDrawing(spec, true);
  return {
    ...wide,
    compact,
    title: spec.title,
    kind: "flow" as const,
    smallest: 14,
    system: true,
  };
}
