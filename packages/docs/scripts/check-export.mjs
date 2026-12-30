// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { load } from "cheerio";
import { readFileSync, existsSync, statSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { gzipSync } from "node:zlib";
import { href } from "../lib/model.ts";
const { pages, sha } = JSON.parse(
  readFileSync(".generated/index-data.json", "utf8"),
);
const routes = ["/", ...pages.map((p) => href(p.slug))];
const origin = process.env.SITE_ORIGIN || "https://cellule.dev";
const sitemap = readFileSync("out/sitemap.xml", "utf8");
const ids = new Map();
const errors = new Set();
const anchors = [];
const children = new Map();
const assets = new Set();
let max = 0;
let longestParagraph = 0;
const sizes = new Map();
const diagrams = new Map();
for (const route of routes) {
  const file = join("out", route, "index.html");
  if (!existsSync(file)) {
    errors.add("Missing HTML " + route);
    continue;
  }
  const html = readFileSync(file, "utf8");
  if (/\/(Users|home)\/[\w.-]+\//.test(html))
    errors.add("Local home directory in " + route);
  const $ = load(html);
  if ($('select, input[type="range"]').length)
    errors.add("Native picker on " + route);
  children.set(route, new Set());
  if (route.startsWith("/docs/")) {
    if (!$("article pre code").length)
      errors.add("Missing source or command example " + route);
    if (!$("#walkthrough").length) errors.add("Missing walkthrough " + route);
    const chapters = $("article > .doc-chapter");
    const first = chapters.first();
    if (
      /^\/docs\/examples\/.+/.test(route) &&
      !first.find(".topic-opening :is(pre, table)").length
    )
      errors.add(
        "Missing project setup or prerequisites before the walkthrough " +
          route,
      );
    if (
      /^\/docs\/primitives\/.+/.test(route) &&
      (!first.find("#how-to-use-it").length ||
        !first.find("#try-it-locally").length ||
        !$("#api-notes #troubleshooting").length)
    )
      errors.add("Missing SDK exercise or troubleshooting chapter " + route);
    if (
      /^\/docs\/(deploy|operate|contribute)\/.+/.test(route) &&
      !first.find(".review-list").length
    )
      errors.add("Missing review checklist " + route);
    if (
      /^\/docs\/reference\/.+/.test(route) &&
      $("#guide .guide-topic").length &&
      !first.find(".reference-index").length
    )
      errors.add("Missing reference lookup " + route);
    const outline = $(".outline-topics a[data-depth='2']");
    if (
      !chapters.length ||
      chapters.length !== outline.length ||
      chapters
        .toArray()
        .some(
          (chapter, i) =>
            outline.eq(i).attr("href") !== "#" + chapter.attribs.id,
        )
    )
      errors.add("Reading order differs from page outline " + route);
    if (
      $(
        "[data-view], .view-links, .source-tabs, .quick-choices, details.guide-topic",
      ).length
    )
      errors.add("A section is still behind a selector " + route);
    const slug =
      route.slice("/docs/".length, -1).replaceAll("/", "__") || "index";
    const { panels } = JSON.parse(
      readFileSync(".generated/" + slug + ".json", "utf8"),
    );
    const sources = $("#example-code .source-example");
    if (sources.length !== panels.length)
      errors.add("Incorrect inline sample count " + route);
    sources.each((index, node) => {
      const sample = $(node);
      if (
        sample.attr("id") !== "example-code-" + index ||
        !sample.find("pre code").text().trim() ||
        !sample.find("h2 a[href='#example-code-" + index + "']").length ||
        !sample.find(".codebar [data-copy]").length ||
        sample.find(".codebar a").attr("href") !== panels[index]?.link ||
        sample.find("h2").text() !== panels[index]?.label
      )
        errors.add("Incomplete inline code sample " + route + " #" + index);
    });
    const current = $(".side-links [aria-current]");
    if (
      current.length !== 1 ||
      current.attr("href") !== route ||
      current.closest("details:not([open])").length
    )
      errors.add("Missing or hidden sidebar destination " + route);
    if (
      $(".shortcuts a, .pagination a")
        .toArray()
        .some((link) => $(link).attr("href") === route)
    )
      errors.add("Navigation loops back to " + route);
  }
  $("figure > details").each((_, el) => {
    if (
      $(el).children("summary").text() === "Diagram source" &&
      !/^sequenceDiagram\b/.test($(el).find("code").text().trim())
    )
      errors.add("Only sequences may use Mermaid on " + route);
  });
  $('img[src^="/library/"][src$=".svg"]').each((_, element) => {
    const img = $(element);
    const src = img.attr("src");
    const alt = img.attr("alt")?.trim();
    const figure = img.closest(".diagram");
    if (
      !alt ||
      /^Diagram of /i.test(alt) ||
      !(Number(img.attr("width")) > 0) ||
      !(Number(img.attr("height")) > 0) ||
      figure.find("[data-zoom]").attr("href") !== src ||
      !figure.find("[data-switch]").length ||
      !figure
        .find("[data-reference]")
        .attr("href")
        ?.includes("/blob/" + sha + "/") ||
      figure.find("[data-hop]").length !== 2 ||
      !figure.find('[role="listitem"]').text().trim()
    )
      errors.add("Incomplete illustration " + src + " on " + route);
    const rows = figure.find('[role="listitem"]').length;
    if (diagrams.has(src) && diagrams.get(src) !== rows)
      errors.add("Inconsistent diagram steps " + src);
    diagrams.set(src, rows);
    const narrow = img.attr("data-compact");
    if (narrow) {
      if (
        !existsSync(join("out", narrow)) ||
        !(Number(img.attr("data-narrow")) > 0) ||
        img.attr("data-wide") !== img.attr("width")
      )
        errors.add("Incomplete compact diagram " + narrow);
      diagrams.set(narrow, rows);
      assets.add(narrow);
    }
  });
  if ($(".reading-more :is(h1,h2,h3,h4,h5,h6)[id]").length)
    errors.add("A section heading starts inside collapsed content " + route);
  if (
    $(
      ".guide-topic > summary, details .guide-topic, details .source-example, details .quick-project, .reading-block .code, .reading-more :is(.code, .diagram)",
    ).length
  )
    errors.add(
      "A topic, example or diagram is hidden inside a disclosure " + route,
    );
  $('input[type="checkbox"]').each((_, checkbox) => {
    if (
      !$(checkbox).attr("aria-label")?.trim() &&
      !$(checkbox).closest("label").length
    )
      errors.add("Missing checklist label " + route);
  });
  $(".article-content p").each((_, paragraph) => {
    const words = $(paragraph).text().trim().split(/\s+/).length;
    longestParagraph = Math.max(longestParagraph, words);
    if (words > 40)
      errors.add("Review a " + words + "-word paragraph on " + route);
  });
  if (
    $("h1").length !== 1 ||
    !$("main [data-visual]").length ||
    $("#__next_error__").length
  )
    errors.add("Missing page or visual " + route);
  if (/^\/docs\/(primitives|examples)\/[^/]+\/$/.test(route)) {
    if (
      route.startsWith("/docs/primitives/") &&
      !$(
        "#walkthrough :is(.concept, .guide-figure [data-zoom] + .diagram-scroll > img)",
      ).length
    )
      errors.add("Missing concept demo or diagram " + route);
    const sample = $("#example-code");
    if (route.startsWith("/docs/primitives/")) {
      const topic = $("#how-to-use-it").closest(".guide-topic");
      const excerpt = topic.find(".code pre").first().text().trim();
      if (
        !excerpt ||
        excerpt.split("\n").length > 9 ||
        !topic.find('a[href="#example-code-0"]').length
      )
        errors.add("Missing compact example on " + route);
    }
    if (
      !sample.find("pre code").text().trim() ||
      !/#L\d+-L\d+$/.test(sample.find(".codebar a").attr("href") ?? "")
    )
      errors.add("Missing source example or line link " + route);
    if (
      route.startsWith("/docs/primitives/") &&
      (!$("#try-it-locally").length || !$("#troubleshooting").length)
    )
      errors.add("Missing local exercise or troubleshooting " + route);
  }
  if (
    $("link[rel=canonical]").attr("href") !== origin + route ||
    !sitemap.includes("<loc>" + origin + route + "</loc>")
  )
    errors.add("Metadata " + route);
  const targets = $("[id]")
    .toArray()
    .map((n) => $(n).attr("id"));
  ids.set(route, new Set(targets));
  if (targets.length !== ids.get(route).size)
    errors.add("Duplicate ID " + route);
  $('a[href],img[src],script[src],link[rel="stylesheet"]').each((_, el) => {
    const ref = $(el).attr("src") || $(el).attr("href");
    const u = new URL(ref, origin + route);
    if (u.origin !== origin) {
      if (u.hostname === "github.com" && /%23L[0-9]+/.test(u.pathname))
        errors.add("Encoded line anchor " + ref);
      return;
    }
    if (el.tagName === "a") children.get(route).add(u.pathname);
    if (!u.pathname.includes(".") && u.pathname !== "/") {
      if (!routes.includes(u.pathname))
        errors.add("Missing route " + route + " -> " + ref);
    } else if (u.pathname !== "/") assets.add(u.pathname);
    if (u.hash && u.pathname.endsWith("/"))
      anchors.push([route, u.pathname, decodeURIComponent(u.hash.slice(1))]);
  });
  let total = 0;
  $("script[src]").each((_, el) => {
    const path = join("out", $(el).attr("src"));
    if (!sizes.has(path)) sizes.set(path, gzipSync(readFileSync(path)).length);
    total += sizes.get(path);
  });
  max = Math.max(max, total);
}
// Search can jump directly to every inline example. Check both directions so
// added or reordered samples cannot silently disappear from the index.
const samples = new Set();
for (const [path, targets] of ids)
  if (path !== "/")
    for (const id of targets)
      if (/^example-code-\d+$/.test(id)) samples.add(path + "#" + id);
const sampleCount = samples.size;
for (const file of readdirSync("out/search")) {
  if (!/-\d+\.json$/.test(file)) continue;
  const records = JSON.parse(readFileSync(join("out/search", file), "utf8"));
  for (const { url } of records) {
    const { pathname, hash } = new URL(url, origin);
    const targets = ids.get(pathname);
    if (!targets || (hash && !targets.has(decodeURIComponent(hash.slice(1)))))
      errors.add("Broken search destination " + url);
    if (url.includes("#example-code-") && !samples.delete(url))
      errors.add("Missing or duplicate search destination " + url);
  }
}
for (const url of samples) errors.add("Unindexed example " + url);
const reachable = new Set(["/"]);
for (const route of reachable)
  for (const next of children.get(route) ?? []) reachable.add(next);
for (const route of routes)
  if (!reachable.has(route)) errors.add("Unreachable page " + route);
for (const [route, target, id] of anchors)
  if (!ids.get(target)?.has(id))
    errors.add("Missing fragment " + route + " -> " + target + "#" + id);
for (const item of assets)
  if (!existsSync(join("out", item))) errors.add("Missing file " + item);
for (const file of readdirSync("out", { recursive: true }))
  if (
    statSync(join("out", file)).size > 25 * 1024 * 1024 ||
    /\.(log|pem|env|sqlite|map)$/.test(file)
  )
    errors.add("Unexpected output " + file);
for (const file of readdirSync("out/library").filter((name) =>
  name.endsWith(".svg"),
)) {
  const path = "/library/" + file;
  const $ = load(readFileSync(join("out", path), "utf8"), { xml: true });
  if (
    !diagrams.has(path) ||
    $("[id^=link-]").length !== diagrams.get(path) ||
    Array.from({ length: diagrams.get(path) }, (_, i) => i).some(
      (i) => $("#link-" + i).length !== 1,
    ) ||
    !$("svg > title").text().trim() ||
    !$("svg > desc").text().trim() ||
    $("script, foreignObject").length
  )
    errors.add("Unused or incomplete SVG " + path);
}
const search = gzipSync(readFileSync("out/search/index.json")).length;
console.log(
  routes.length +
    " pages, " +
    sampleCount +
    " searchable code examples, " +
    diagrams.size +
    " diagrams, " +
    anchors.length +
    " fragment links, " +
    assets.size +
    " linked assets. Longest article paragraph " +
    longestParagraph +
    " words. Largest initial scripts " +
    Math.round(max / 1024) +
    " KiB, default search " +
    Math.round(search / 1024) +
    " KiB gzip.",
);
if (max > 250 * 1024 || search > 750 * 1024) errors.add("Size budget exceeded");
if (errors.size) {
  console.error([...errors].slice(0, 55).join("\n"));
  throw Error(errors.size + " export errors");
}
