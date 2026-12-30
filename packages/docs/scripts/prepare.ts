// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import {
  mkdirSync,
  readFileSync,
  writeFileSync,
  rmSync,
  existsSync,
  statSync,
} from "node:fs";
import { dirname, join, normalize } from "node:path";
import { createHash } from "node:crypto";
import { load } from "cheerio";
import { unified } from "unified";
import parse from "remark-parse";
import gfm from "remark-gfm";
import rehype from "remark-rehype";
import slug from "rehype-slug";
import stringify from "rehype-stringify";
import { visit } from "unist-util-visit";
import { toString } from "hast-util-to-string";
import { createHighlighter } from "shiki";
import { describe, layout, reader } from "./diagrams.ts";
import { sceneFlow } from "./connections.ts";
import { systems } from "../content/systems.ts";
import { articleFlows } from "../content/article-flows.ts";
import { inlineFlows } from "../content/inline-flows.ts";
import { formatReading, groupTopics, expandable } from "./reading.ts";
import { projectCommands, quickstarts } from "./quickstarts.ts";
import { localizeGuide } from "./guide-languages.ts";
import { languages } from "../content/languages.ts";
import { panels, projectPanel, sourcePanel } from "./code.ts";
import { architecture } from "../content/architecture.ts";
import { referenceFor, type DiagramReference } from "./diagram-references.ts";
import { architectureSvg } from "./diagram-art.ts";
import { diagrams } from "../content/diagrams.ts";
import { learningTasks, tours, recipes } from "../content/paths.ts";
import {
  entries,
  flows,
  root,
  sha,
  sources,
  tracked,
  type Entry,
} from "./inventory.ts";
import {
  repo,
  href,
  sections,
  type Article,
  type Heading,
  type Step,
  type Scene,
  type SearchEntry,
} from "../lib/model.ts";

for (const dir of [".generated", "public/library", "public/search"]) {
  rmSync(dir, { recursive: true, force: true });
  mkdirSync(dir, { recursive: true });
}
const write = (file: string, data: unknown) =>
  writeFileSync(file, JSON.stringify(data));
const highlighting = {
  themes: { light: "github-light", dark: "github-dark-default" },
  // GitHub Light's orange has only 3.49:1 contrast on white.
  colorReplacements: { "github-light": { "#e36209": "#a84408" } },
} as const;
const highlighter = await createHighlighter({
  themes: Object.values(highlighting.themes),
  langs: [
    "rust",
    "bash",
    "ts",
    "js",
    "json",
    "python",
    "toml",
    "sql",
    "http",
    "yaml",
    "protobuf",
    "html",
    "diff",
    "css",
  ],
});
const processor = unified()
  .use(parse)
  .use(gfm)
  .use(rehype)
  .use(slug)
  .use(stringify);
const illustrations = new Map<string, ReturnType<typeof describe>>();
const copied = new Map<string, string>();
const search: SearchEntry[] = [];
const details: Record<string, SearchEntry[]> = {};
const links = new Set<string>();
function asset(name: string) {
  const existing = copied.get(name);
  if (existing) return existing;
  const dest = "/library/" + name.replaceAll("/", "-");
  if (
    !tracked.has(name) ||
    !/^([\w.-]+\/)+[\w.@-]+\.(svg|png|webp|jpg)$/.test(name)
  )
    throw Error("Unexpected image " + name);
  const data = readFileSync(join(root, name));
  if (name.endsWith(".svg")) {
    const flow = name.match(/^docs\/diagrams\/(\w+)-flow\.svg$/)?.[1];
    const scene = flow && flows[flow];
    const id = name.split("/").pop()!.slice(0, -4);
    const spec = architecture[id];
    const system = (
      {
        "decision-loop": systems["actor-loop"],
        "management-requests": systems.management,
        "event-delivery": systems.settlement,
        "fleet-topology": systems.network,
      } as Record<string, (typeof systems)[string]>
    )[id];
    const title =
      data.toString().match(/<title[^>]*>([^<]+)<\/title>/)?.[1] ?? name;
    if (!scene && !spec && !system)
      throw Error("Missing web drawing for " + name);
    const image = system
      ? layout(system, title)
      : scene
        ? layout(sceneFlow(scene), scene.name)
        : describe(architectureSvg(title, spec), title);
    image.original = repo + "/blob/" + sha + "/" + name;
    illustrations.set(dest, image);
    writeFileSync("public" + dest, image.svg);
  } else writeFileSync("public" + dest, data);
  copied.set(name, dest);
  return dest;
}
function target(raw: string, e: Entry, image = false): string {
  if (raw.startsWith("#")) return raw;
  // Published URLs in Markdown also need to work in a local static preview.
  if (raw.startsWith("https://cellule.dev/docs/"))
    return raw.slice("https://cellule.dev".length);
  if (/^(https?:|mailto:)/i.test(raw) && !image) return raw;
  if (/^[a-z]+:|^\/\//i.test(raw)) return "#";
  if (raw.startsWith("/docs/")) return raw;
  const [ref, fragment] = raw.split("#");
  const path = normalize(
    raw.startsWith("/source/")
      ? ref.slice(8)
      : join(dirname(e.source || ""), decodeURIComponent(ref)),
  ).replace(/\/$/, "");
  if (path.startsWith("..")) throw Error("Outside project " + path);
  if (image) return asset(path);
  const anchor = fragment ? "#" + fragment : "";
  const route = sources.get(path) ?? sources.get(path + "/README.md");
  if (route !== undefined) return href(route) + anchor;
  if (path === "docs/index.html") return "/docs/";
  if (/^docs\/diagrams\/([\w-]+)-flow.svg$/.test(path))
    return "/docs/architecture/" + path.split("/").pop()!.replace(".svg", "/");
  if (
    /^(docs\/diagrams|diagram|docs\/design\/.*?\/diagram)\//.test(path) &&
    /\.(svg|png)$/.test(path)
  )
    return asset(path) + anchor;
  const full = join(root, path);
  const isDir = existsSync(full) && statSync(full).isDirectory();
  if (!tracked.has(path) && !isDir) links.add(path);
  return (
    repo +
    "/" +
    (isDir ? "tree" : "blob") +
    "/" +
    sha +
    "/" +
    path.split("/").map(encodeURIComponent).join("/") +
    anchor
  );
}

const brief = (s: string, max = 245) => {
  const text = s.replace(/\s+/g, " ").trim();
  if (text.length <= max) return text;
  const sentence = text.slice(0, max).match(/^.{35,}?[.!?](?=\s)/);
  return sentence?.[0] ?? text.slice(0, max).replace(/\s+\S*$/, "") + "…";
};
// Short records with no section headings use an editorial outline instead.
const topics: Record<string, string[]> = {
  "reference/crates/cellule-container/resource-governor": [
    "Guest reservations",
    "Checkpoint memory",
    "CPU time",
    "Shared CPU budget",
  ],
  "reference/crates/cellule-container/docker": [
    "Backend",
    "Root filesystem",
    "Interactive exec",
    "Port relay",
  ],
  "reference/crates/cellule-container/modal": [
    "Gateway",
    "Host access",
    "Outbound policy",
    "Name reservation",
  ],
  "reference/tools/javascript": ["Install", "Format", "Style", "Tests"],
  "reference/tools/perf/cloudflare": [
    "Peer traffic",
    "Worker relay",
    "TCP options",
    "Tests",
  ],
  "reference/tools/xtask": ["Run", "Aliases", "File selection", "Declarations"],
};
function graph(
  e: Entry,
  steps: Step[],
  rows: Step[],
  paragraphs: Step[],
): Scene {
  if (e.scene) return e.scene;
  if (e.slug === e.section) {
    return {
      name: "Suggested path",
      steps: tours[e.section].map((slug) => {
        const target = entries.find((item) => item.slug === slug);
        if (!target) throw Error("Missing tour destination " + slug);
        return {
          label: e.section ? target.title : learningTasks[slug],
          description: target.summary,
          url: href(slug),
        };
      }),
    };
  }
  if (e.section === "examples") {
    const recipe = recipes[e.slug.slice(9)];
    if (!recipe) throw Error("Missing illustrated recipe " + e.slug);
    return {
      name: "Inside this example",
      steps: recipe.map((s) => {
        const [label, description] = s.split("|");
        return { label, description };
      }),
    };
  }
  if (steps.length >= 2) return { name: "Section explorer", steps };
  if (rows.length >= 2) return { name: "Key entries", steps: rows };
  const labels = topics[e.slug];
  const highlights = paragraphs
    .slice(0, 4)
    .map((step, i) => ({ ...step, label: labels?.[i] }));
  if (!labels || highlights.length < 2 || labels.length !== highlights.length)
    throw Error("Add an illustration for " + e.slug);
  return { name: "Key points", steps: highlights };
}
function storeDiagram(svg: string) {
  const name = createHash("sha256").update(svg).digest("hex").slice(0, 16);
  const src = "/library/" + name + ".svg";
  writeFileSync("public" + src, svg);
  return src;
}
function draw(
  code: Parameters<typeof layout>[0],
  title: string,
  reference?: DiagramReference,
  alt?: string,
  featured?: string,
) {
  const image = layout(code, title, featured);
  return reader(
    storeDiagram(image.svg),
    image,
    alt,
    reference,
    image.compact && storeDiagram(image.compact.svg),
  );
}
const startup = {
  bindings: projectCommands(entries, "bindings"),
  streaming: projectCommands(entries, "streaming"),
};

function codeBlock(code: string, language: string, encoded?: string) {
  const syntax =
    highlighter.getLoadedLanguages().includes(language) && code.length < 15000
      ? highlighter.codeToHtml(code, {
          lang: language,
          ...highlighting,
        })
      : '<pre tabindex="0"><code>' +
        (encoded ?? code.replaceAll("&", "&amp;").replaceAll("<", "&lt;")) +
        "</code></pre>";
  const label = languages.find((l) => l.syntax === language)?.name ?? language;
  return (
    '<div class="code" data-syntax="' +
    language.replace(/[^a-z0-9+-]/gi, "") +
    '" data-wrap="' +
    (language !== "text") +
    '"><div class="codebar"><span>' +
    label.replace(/[^a-z0-9+-]/gi, "") +
    '</span><button type="button" data-copy>Copy</button></div>' +
    syntax +
    "</div>"
  );
}

// Split the localized guide only after indexing. Each command, anchor and
// language variant must have exactly one home in the continuous article.
function extractOpening({ slug, section }: Entry, article: Article) {
  if (
    slug === section ||
    !["examples", "primitives", "build"].includes(section)
  )
    return;
  const { headings } = article;
  const $ = load(article.html, {}, false);
  const blocks = $.root().children();
  const topics = blocks.filter(".guide-topic");
  const first = topics.first();
  if (section === "primitives") {
    const split = headings.findIndex((h) => h.id === "troubleshooting");
    const boundary = topics.index(
      $("#troubleshooting").closest(".guide-topic"),
    );
    if (split < 1 || boundary < 1)
      throw Error("Missing primitive exercise in " + slug);
    const exercise = topics.slice(0, boundary);
    exercise.first().attr("data-visual", "example");
    article.opening = {
      id: "guide",
      title: "SDK guide",
      html: $.html(exercise),
      topics: headings.slice(0, split),
    };
    exercise.remove();
    article.headings = headings.slice(split);
  } else {
    // A comparison table is the starting point for guides about choosing
    // a storage API, integration or transport. Leave other guides intact.
    const project = section === "examples";
    if (!project && !first.children("h2").next().is(".table-wrap")) return;
    const heading = first.children("h2").first();
    const id = heading.attr("id");
    if (!id || id !== headings[0]?.id)
      throw Error("Missing opening heading in " + slug);
    // Keep prerequisites and warnings before the command. Diagrams in the
    // README introduction stay with the remaining project guide.
    const before = blocks
      .slice(0, project ? blocks.index(first) : 0)
      .not("figure");
    const lead = before.not("span").first().filter("p");
    const next = headings.findIndex((h, i) => i > 0 && h.depth === 2);
    const split = next < 0 ? headings.length : next;
    first.attr("data-visual", project ? "example" : "comparison");
    heading.remove();
    article.opening = {
      id,
      title: headings[0].title,
      lead: lead.html() ?? undefined,
      html: $.html(before.not(lead)) + $.html(first),
      topics: headings.slice(1, split),
    };
    before.remove();
    first.remove();
    article.headings = headings.slice(split);
  }
  article.html = $.html();
}

async function processPage(e: Entry) {
  const sourcePanels = panels(e, sha);
  const reference = referenceFor(e, sourcePanels);
  const headings: Heading[] = [],
    steps: Step[] = [];
  const rows: Step[] = [],
    paragraphs: Step[] = [];
  // The repository guide opens with a monospace diagram of the four layers.
  // Keep its table and source links alongside the responsive component map.
  const markdown =
    e.slug === "architecture/overview"
      ? e.md.replace(/```text\s+┌[\s\S]*?```/, "```diagram\ncomponents\n```")
      : e.md;
  const tree = processor.runSync(processor.parse(markdown));
  // The page header already displays the summary. Keep any remaining
  // introduction, including inline links and code, in the article.
  const lead = tree.children.find((node) => node.type === "element");
  if (
    e.source?.startsWith("packages/docs/content/") &&
    lead?.type === "element" &&
    lead.tagName === "h1"
  ) {
    const intro = tree.children.find(
      (node) => node.type === "element" && node !== lead,
    );
    if (intro?.type === "element" && intro.tagName === "p" && e.summary) {
      const first = intro.children[0];
      if (first?.type === "text" && first.value.startsWith(e.summary)) {
        first.value = first.value.slice(e.summary.length).trimStart();
        if (!first.value && intro.children.length === 1)
          tree.children.splice(tree.children.indexOf(intro), 1);
      }
    }
  }
  const tokens: string[] = [e.slug.split("/").pop()!, ...(e.tags ?? [])];
  let current: Heading | undefined;
  let section: Heading | undefined;
  let caption = e.title;
  const captions: string[] = [];
  const imported = [...(articleFlows[e.slug] ?? [])];
  let foundTitle = false;
  const body: SearchEntry[] = [];
  let part: SearchEntry = {
    url: href(e.slug),
    title: e.title,
    description: e.summary,
    section: sections[e.section],
    terms: "",
  };
  body.push(part);
  visit(tree, "element", (node, _index, parent) => {
    const attr = node.properties;
    if (
      node.tagName === "code" &&
      Array.isArray(attr.className) &&
      (attr.className.includes("language-mermaid") ||
        attr.className.includes("language-diagram"))
    )
      captions.push(caption);
    if (
      node.tagName === "input" &&
      attr.type === "checkbox" &&
      parent?.type === "element" &&
      parent.tagName === "li"
    )
      attr.ariaLabel = toString(parent).trim();
    if (node.tagName === "a" && typeof attr.href === "string")
      attr.href = target(attr.href, e);
    if (node.tagName === "img" && typeof attr.src === "string") {
      attr.src = target(attr.src, e, true);
      attr.loading = "lazy";
      attr.alt ||= e.title + " diagram";
    }
    if (/^h[1-6]$/.test(node.tagName)) {
      if (node.tagName === "h1" && !foundTitle) {
        foundTitle = true;
        node.tagName = "span";
        node.children = [];
        return;
      }
      if (node.tagName === "h1") node.tagName = "h2";
      const title = toString(node);
      current = { id: String(attr.id), title, depth: Number(node.tagName[1]) };
      caption = e.title + " · " + title;
      section = current.depth === 2 ? current : undefined;
      if (current.depth <= 3) headings.push(current);
      tokens.push(title);
      part = {
        url: href(e.slug) + "#" + attr.id,
        title,
        description: e.title,
        section: sections[e.section],
        terms: "",
      };
      body.push(part);
      node.children.push({
        type: "element",
        tagName: "a",
        properties: {
          href: "#" + attr.id,
          className: ["permalink"],
          ariaLabel: "Link to " + title,
        },
        children: [{ type: "text", value: "#" }],
      });
    }
    if (node.tagName === "tr" && rows.length < 5) {
      const cells = node.children
        .filter((el) => el.type === "element" && el.tagName === "td")
        .map((el) => toString(el));
      if (cells.length >= 2 && cells[0].length > 1)
        rows.push({
          label: brief(cells[0], 54),
          description: brief(cells.slice(1).join(" · ")),
        });
    }
    // A table cell or a command on its own is a misleading section preview.
    // Keep the heading link when the source has no short opening sentence.
    if (section && node.tagName === "p" && parent?.type === "root") {
      const text = toString(node).replace(/\s+/g, " ").trim();
      if (text) {
        const sentence = text.match(/^[A-Z0-9].{15,169}?[.!?](?=\s|$)/)?.[0];
        if (sentence) section.preview = sentence;
        section = undefined;
      }
    }
    if (node.tagName === "p" && paragraphs.length < 5) {
      const value = toString(node).trim();
      if (
        value.length >= 47 &&
        !/^(Purpose:|The map summarizes|Machine-readable qualification)/.test(
          value,
        )
      ) {
        paragraphs.push({
          label: "",
          description: brief(value),
        });
      }
    }
    if (["p", "li", "td", "pre", "blockquote"].includes(node.tagName)) {
      const text = toString(node);
      if (
        current &&
        text.trim().length > 30 &&
        current.depth === 2 &&
        steps.length < 6
      ) {
        steps.push({
          label: brief(current.title, 70),
          description: brief(text),
          url: "#" + current.id,
        });
        current = undefined;
      }
      if (!["li", "blockquote"].includes(node.tagName))
        part.terms += " " + text.replace(/\s+/g, " ");
    }
    if (
      node.tagName === "code" &&
      !attr.className &&
      toString(node).length < 70
    )
      tokens.push(toString(node));
  });
  // Design status is already shown below the page title. Retain every
  // resource link and any qualification notes alongside the guide.
  if (
    e.section === "design" &&
    ["Experimental", "Implemented", "Proposed"].includes(e.kind ?? "")
  ) {
    for (const node of tree.children) {
      if (node.type !== "element" || node.tagName !== "p") continue;
      const [label, kind, separator] = node.children;
      if (label?.type !== "text") continue;
      // The header already states the purpose. Keep any links in the original.
      if (label.value.startsWith("Purpose: ")) {
        if (node.children.length === 1 && !node.properties.id) {
          node.children = [];
          node.tagName = "span";
        } else label.value = label.value.slice(9);
      }
      if (
        label.value === "Status: " &&
        kind?.type === "element" &&
        toString(kind) === e.kind &&
        separator?.type === "text" &&
        separator.value.startsWith(" · ")
      ) {
        node.children.splice(0, 2);
        separator.value = separator.value.slice(3);
        node.properties.className = ["guide-resources"];
      }
      if (node.properties.className) break;
    }
  }
  formatReading(tree);
  groupTopics(tree);
  const html = processor
    .stringify(tree)
    .replace(/<img [^>]*src="([^"]+)"[^>]*>/g, (tag, src) => {
      const image = illustrations.get(src);
      return image
        ? reader(
            src,
            image,
            undefined,
            referenceFor(e, sourcePanels, src),
            image.compact && storeDiagram(image.compact.svg),
          )
        : tag;
    })
    .replace(
      /<pre><code(?: class="language-([^"]+)")?>([\s\S]*?)<\/code><\/pre>/g,
      (_, lang: string, encoded: string) => {
        const code = encoded
          .replaceAll("&#x3C;", "<")
          .replaceAll("&#x3E;", ">")
          .replaceAll("&#x26;", "&")
          .replaceAll("&lt;", "<")
          .replaceAll("&gt;", ">")
          .replaceAll("&amp;", "&")
          .trimEnd();
        if (lang === "diagram" || lang === "mermaid") {
          const title = captions.shift() ?? e.title;
          if (lang === "diagram") {
            const source = systems[code] ?? inlineFlows[code];
            if (!source) throw Error("Unknown SVG diagram " + code);
            return (
              "<figure>" +
              draw(
                source,
                title,
                referenceFor(e, sourcePanels, code),
                undefined,
                code === "order" ? code : undefined,
              ) +
              "</figure>"
            );
          }
          if (!code.trimStart().startsWith("sequenceDiagram")) {
            const flow = imported.shift();
            if (!flow) throw Error("Add a website SVG for " + title);
            const source = code
              .replaceAll(/<br\s*\/?>/gi, " ")
              .replaceAll(/\s+/g, " ");
            for (const label of flow.flat()) {
              if (
                label &&
                !["Start", "End", "↔", "←", "—"].includes(label) &&
                !source.includes(label)
              )
                throw Error("Review SVG for " + title + " · " + label);
            }
            return "<figure>" + draw(flow, title, reference) + "</figure>";
          }
          return (
            "<figure>" +
            draw(code, title, reference) +
            "<details><summary>Diagram source</summary><pre><code>" +
            encoded +
            "</code></pre></details></figure>"
          );
        }
        const language =
          (
            {
              sh: "bash",
              shell: "bash",
              typescript: "ts",
              javascript: "js",
              proto: "protobuf",
            } as Record<string, string>
          )[lang] ||
          lang ||
          "text";
        return codeBlock(code, language, encoded);
      },
    )
    .replace(
      /<table(?: data-rows="(\d+)")?>[\s\S]*?<\/table>/g,
      (table, rows) => {
        const block =
          '<div class="table-wrap" tabindex="0">' + table + "</div>";
        return rows ? expandable(block, rows + " rows") : block;
      },
    );
  if (imported.length) throw Error("Unused SVG for " + e.slug);
  const scene = graph(e, steps, rows, paragraphs);
  if (scene.name === "Section explorer") {
    for (const step of scene.steps) {
      const heading = headings.find((h) => step.url === "#" + h.id);
      if (heading) {
        step.label = heading.title;
        step.description = heading.preview ?? "";
      }
    }
  }
  function highlightPanel({ code, ...item }: ReturnType<typeof projectPanel>) {
    if (!tracked.has(item.path)) throw Error("Untracked example " + item.path);
    return {
      ...item,
      html: highlighter.codeToHtml(code, {
        lang: item.language,
        ...highlighting,
      }),
    };
  }
  const comparable = languages.every(({ syntax }) =>
    sourcePanels.some((p) => p.language === syntax),
  );
  const samples = sourcePanels.map((item, index) => {
    const { code } = item;
    const symbols = code.match(/\b[a-zA-Z_]\w+(?=\()/g) ?? [];
    tokens.push(...symbols);
    body.push({
      url: href(e.slug) + "#example-code-" + index,
      title: e.title + " · " + item.label,
      description: item.caption,
      section: sections[e.section],
      terms: code,
    });
    const sample = highlightPanel(item);
    if (!comparable) return sample;
    if (item.path === "docs/02-quickstart.md" && item.label === "Start") {
      const alternatives = Object.fromEntries(
        languages.slice(1).map((lang, index) => {
          const command = startup.bindings[index + 1];
          const variant = sourcePanel(
            "Start",
            [
              "examples/bindings/README.md",
              command,
              command,
              "Start the " +
                lang.name +
                " counter from the repository root. " +
                lang.needs,
            ],
            sha,
          );
          return [lang.syntax, highlightPanel(variant)];
        }),
      );
      return { ...sample, alternatives };
    }
    if (item.label !== "Config") return sample;
    // The alternate counter and socket handlers live in the multi-language
    // projects. Keep the original native manifest for Rust and its deep link.
    const directory = item.path.split("/")[1];
    const project =
      directory === "native-counter"
        ? "bindings"
        : directory === "wsecho"
          ? "streaming"
          : directory;
    if (project !== "bindings" && project !== "streaming") return sample;
    const alternatives = Object.fromEntries(
      languages.slice(1).map((lang) => {
        const path =
          "examples/" + project + "/project-" + lang.project + ".json";
        return [lang.syntax, highlightPanel(projectPanel(path, sha))];
      }),
    );
    return { ...sample, alternatives };
  });
  const article: Article = {
    html,
    headings,
    scene,
    panels: samples,
    diagramReference: reference,
  };
  if (!e.slug) {
    article.quickstarts = quickstarts(entries);
    for (const choice of article.quickstarts)
      body.push({
        url: href("") + "#quickstart-" + choice.id,
        title: "Quickstart · " + choice.title,
        description: choice.steps[0][0],
        section: sections.start,
        terms: choice.steps.flat().join(" "),
      });
  }
  const diagram = diagrams[e.slug];
  if (diagram) {
    const [caption, alt, code] = diagram;
    article.figure = {
      caption,
      html: draw(
        code,
        caption,
        reference,
        alt,
        e.slug === "primitives/limits"
          ? "limits"
          : e.slug === "start/overview"
            ? "placement"
            : undefined,
      ),
    };
  } else if (
    scene.name === "Section explorer" &&
    html.includes('class="diagram"') &&
    (["design", "languages", "build", "deploy", "contribute"].includes(
      e.section,
    ) ||
      /^reference\/(crates|tools)\//.test(e.slug) ||
      [
        "operate/observability",
        "operate/readiness",
        "operate/testing",
      ].includes(e.slug))
  ) {
    // Technical records already include a hand-authored figure. Present it
    // once, and keep a two-way link at its original place in the text.
    const $ = load(html, {}, false);
    const picture = $(".diagram").first();
    const topic = picture
      .closest(".guide-topic")
      .children("h2")
      .first()
      .clone();
    topic.find(".permalink").remove();
    const anchor = topic.attr("id") ?? "guide";
    const label = topic.text().trim() || "Read the guide";
    article.overview = { html: $.html(picture), anchor, label };
    picture.replaceWith(
      $('<a class="open-overview" href="#walkthrough"></a>').text(
        "View diagram →",
      ),
    );
    article.html = $.html();
  }
  article.html = localizeGuide(
    e.slug,
    article.html,
    sourcePanels,
    startup,
    codeBlock,
  );
  extractOpening(e, article);
  write(
    ".generated/" + (e.slug.replaceAll("/", "__") || "index") + ".json",
    article,
  );
  search.push({
    url: href(e.slug),
    title: e.title,
    section: sections[e.section],
    description: brief(e.summary, 200),
    terms: [...new Set(tokens)].join(" ").slice(0, 2100),
  });
  if (e.section === "primitives")
    for (const t of tokens)
      if (t.startsWith("cellule::sdk::")) part.terms += " " + t;
  (details[e.section || "start"] ??= []).push(...body);
}
for (const e of entries) {
  try {
    await processPage(e);
  } catch (error) {
    console.error(e.slug);
    throw error;
  }
}
highlighter.dispose();
const pages = entries.map(
  ({ slug, title, summary, kind, section, group, tags, source }) => ({
    slug,
    title,
    summary,
    kind,
    section,
    group,
    tags,
    source,
  }),
);
write(".generated/index-data.json", {
  pages,
  sha,
  bindingCommands: startup.bindings,
  streamingCommands: startup.streaming,
});
write("public/search/index.json", search);
for (const [id, records] of Object.entries(details)) {
  // Split the large engineering archive into bounded, independently fetchable files.
  let chunk: SearchEntry[] = [],
    bytes = 0,
    index = 0;
  for (const row of records) {
    if (bytes > 400000) {
      write("public/search/" + id + "-" + index + ".json", chunk);
      index++;
      bytes = 0;
      chunk = [];
    }
    chunk.push(row);
    bytes += row.terms.length;
  }
  write("public/search/" + id + "-" + index + ".json", chunk);
  write("public/search/" + id + ".json", index + 1);
}
console.log(
  pages.length +
    " pages, " +
    copied.size +
    " source illustrations, " +
    search.length +
    " search entries",
);
if (links.size)
  throw Error("Missing repository targets " + [...links].join(", "));
