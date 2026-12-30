// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { load } from "cheerio";
import { languages, type Language } from "../content/languages.ts";
import { readExcerpt } from "./code.ts";
import type { Excerpt } from "../content/excerpts.ts";

type Snippet = { label: string; code: string; language: string };
type Render = (code: string, syntax: string) => string;
type Sample = "cells" | "storage" | "streams" | "websocket";
const slots: Record<
  Sample,
  Record<Exclude<Language["syntax"], "rust">, Excerpt>
> = {
  cells: { python: "pyRoute", ts: "tsRoute", js: "jsRoute" },
  storage: { python: "pyUpdate", ts: "tsUpdate", js: "jsUpdate" },
  streams: { python: "pyStream", ts: "tsStream", js: "jsStream" },
  websocket: { python: "pySocket", ts: "tsSocket", js: "jsSocket" },
};
// Compact examples come from the same checked-in files as the full listings.
function sampleFor(task: Sample, syntax: Exclude<Language["syntax"], "rust">) {
  const { code } = readExcerpt(slots[task][syntax], "", "guide");
  const py = syntax === "python";
  const ranges = {
    cells: py
      ? ["namespace = ctx.namespace", "return await cell.fetch"]
      : ["const cell = ctx.cell", ");"],
    storage: py
      ? ["await ctx.storage.apply(", ")"]
      : ["await ctx.storage.apply(", "});"],
    streams: py
      ? ["async def progress", 'yield sse_event("complete"']
      : ["async function* progress", "}"],
    websocket: py
      ? ["snapshot = await ctx.storage", "await ctx.websocket("]
      : ["await ctx.storage.apply(", "await ctx.websocket("],
  };
  const [first, last] = ranges[task];
  const lines = code.split("\n");
  const start = lines.findIndex((l) => l.trimStart().startsWith(first));
  const end = lines.findIndex(
    (l, i) =>
      i >= start &&
      (last === "}" ? l === last : l.trimStart().startsWith(last)),
  );
  if (start < 0 || end < start || end - start >= 14)
    throw Error("Review " + task + " example in " + syntax);
  const sample = lines.slice(start, end + 1);
  const indent = Math.min(
    ...sample.filter((l) => l.trim()).map((l) => l.search(/\S/)),
  );
  return sample.map((l) => l.slice(indent)).join("\n");
}

const intros: Record<Sample, string> = {
  cells:
    "Validate the binding and name, then forward the request to the selected cell.",
  storage:
    "Read the count first. A checked batch applies the update only if the snapshot still matches.",
  streams:
    "Yield progress events as work completes. Each ID belongs to this response.",
  websocket:
    "In the room’s message callback, save the new count before echoing the frame.",
};
const tasks: Record<string, Sample> = {
  "concepts/cells": "cells",
  "examples/bindings": "cells",
  "primitives/cells": "cells",
  "primitives/storage": "storage",
  "primitives/streams": "streams",
  "primitives/websocket": "websocket",
  "examples/streaming": "streams",
};

// Use a template for each alternative so the static document has a single,
// copyable default. Never swap headings, bookmark targets or diagrams.
export function localizeGuide(
  slug: string,
  html: string,
  panels: Snippet[],
  commands: { bindings: string[]; streaming: string[] },
  render: Render,
) {
  const task = tasks[slug];
  // These guides place equivalent, independently authored snippets side by
  // side in the source. Only reorder contiguous examples of the same task.
  const pairs = [
    "build/streaming",
    "build/integrations",
    "design/filesystem",
    "design/language-runtimes",
  ].includes(slug);
  if (!task && !pairs) return html;
  const $ = load(html, {}, false);
  if (pairs) {
    const syntax = (el: ReturnType<typeof $>) => el.attr("data-syntax") ?? "";
    for (const el of $(".code").toArray()) {
      const first = $(el);
      if (first.parent().hasClass("code-pair")) continue;
      const blocks = first.add(first.nextUntil(":not(.code)"));
      const keys = blocks.toArray().map((node) => syntax($(node)));
      if (
        keys.length < 2 ||
        new Set(keys).size !== keys.length ||
        !keys.every((k) => languages.some((l) => l.syntax === k))
      )
        continue;
      blocks.each((i, node) => {
        $(node).attr("data-runtime", keys[i]).attr("data-rank", String(i));
      });
      blocks.wrapAll('<div class="code-pair"></div>');
    }
    return $.html();
  }
  const project =
    task === "cells" || task === "storage" ? "bindings" : "streaming";
  const isPrimitive = slug.startsWith("primitives/");
  const isExample = slug.startsWith("examples/");
  const topic = (key: string) => $("#" + key).closest(".guide-topic");
  function vary(
    block: ReturnType<typeof topic>,
    alternative: (lang: Language, index: number) => string,
  ) {
    if (!block.length || block.find("[id],.diagram").length)
      throw Error("Review language block " + slug);
    const shell = $('<div class="code-variants"></div>');
    block.first().before(shell);
    shell.append($('<div data-runtime="rust"></div>').append(block));
    languages.forEach((lang, index) => {
      if (lang.syntax !== "rust")
        shell.append(
          '<template data-runtime="' +
            lang.syntax +
            '">' +
            alternative(lang, index) +
            "</template>",
        );
    });
  }

  if (slug !== "examples/streaming") {
    const example = topic(
      isPrimitive
        ? "how-to-use-it"
        : isExample
          ? "the-key-code"
          : "find-a-cell",
    );
    const code = example
      .children(".code")
      .filter((_, el) => $(el).attr("data-syntax") === "rust")
      .first();
    const block = isPrimitive ? example.children("p,.code") : code;
    vary(block, ({ syntax }) => {
      if (syntax === "rust") throw Error("Expected an adapter");
      const index = panels.findIndex((p) => p.language === syntax);
      if (index < 0) throw Error("Missing " + syntax + " source for " + slug);
      const sample = render(sampleFor(task, syntax), syntax);
      return isPrimitive
        ? "<p>" +
            intros[task] +
            "</p>" +
            sample +
            '<p><a href="#example-code-' +
            index +
            '">View the full example</a></p>'
        : sample;
    });
  }
  const run = topic(
    isPrimitive
      ? "try-it-locally"
      : isExample
        ? "run-it"
        : "inspect-the-identity-mapping",
  );
  const start = run
    .children(".code")
    .filter((_, el) => $(el).attr("data-syntax") === "bash")
    .first();
  vary(
    isPrimitive ? start : start.prev("p").add(start),
    ({ needs }, index) =>
      "<p>" + needs + "</p>" + render(commands[project][index], "bash"),
  );
  if (task === "storage" || task === "websocket") {
    const request = run.children(".code").last();
    const socket = task === "websocket";
    const cmd = socket
      ? "node examples/streaming/check.mjs http://127.0.0.1:9876\ncurl http://127.0.0.1:9876/rooms/demo/state"
      : request
          .find("pre")
          .text()
          .replaceAll("/counters/", "/bindings/COUNTERS/");
    vary(request, () => render(cmd, "bash"));
    const result = run.children("h3").last().nextAll("p");
    vary(result, () =>
      socket
        ? "<p>Use Node.js 24 or later for the check. On a fresh run, the room echoes two messages and reports a count of 2.</p>"
        : "<p>On a fresh run, alpha has a count of 1 after the write. Beta has its own count of 0. Restart the same project to keep the data.</p>",
    );
  }
  return $.html();
}
