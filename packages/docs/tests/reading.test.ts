// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import assert from "node:assert/strict";
import test from "node:test";
import { unified } from "unified";
import parse from "remark-parse";
import gfm from "remark-gfm";
import rehype from "remark-rehype";
import slug from "rehype-slug";
import stringify from "rehype-stringify";
import { load } from "cheerio";
import { formatReading, groupTopics } from "../scripts/reading.ts";

const processor = unified()
  .use(parse)
  .use(gfm)
  .use(rehype)
  .use(slug)
  .use(stringify);
function format(markdown: string) {
  const tree = processor.runSync(processor.parse(markdown));
  formatReading(tree);
  return load(processor.stringify(tree));
}

test("compact articles keep inline code, prose, cross-references and headings intact", () => {
  const sentence =
    "Read the known receipt for [an order](#order) and check its saved input before issuing another request. ";
  const text = sentence.repeat(17) + "Use `a.b()`.";
  const $ = format(text + "\n\n## Order\n\n```sh\ncheck attempt\n```");
  assert.ok($("p").length > 3);
  assert.equal(
    $("p").text().trim(),
    text.replaceAll("[an order](#order)", "an order").replaceAll("`", ""),
  );
  assert.equal($('a[href="#order"]').length, 17);
  assert.equal($("p code").text(), "a.b()");
  assert.equal($(".reading-more").length, 1);
  assert.equal($(".reading-more [id],.reading-more pre").length, 0);
  assert.equal($("#order").text(), "Order");
  assert.equal($("pre code").text().trim(), "check attempt");
});

test("a long numbered list resumes at the right number and preserves nested entries", () => {
  const items = Array.from({ length: 15 }, (_, i) => i + 4 + ". item " + i);
  const $ = format(items.join("\n") + "\n    - subtask");
  assert.equal($("body > ol").attr("start"), "4");
  assert.equal($("details > ol").attr("start"), "10");
  assert.equal($("ol > li").length, 15);
  assert.equal($("details ol ul li").text(), "subtask");
});

test("guide sections keep headings and their permalinks in the reading flow", () => {
  const tree = processor.runSync(
    processor.parse("Intro\n\n## One\n\nText\n\n### Example\n\n## Two\n\nEnd"),
  );
  const first = tree.children.find(
    (n) => n.type === "element" && n.tagName === "h2",
  );
  assert(first?.type === "element");
  first.children.push({
    type: "element",
    tagName: "a",
    properties: { href: "#one" },
    children: [{ type: "text", value: "#" }],
  });
  formatReading(tree);
  groupTopics(tree);
  const $ = load(processor.stringify(tree));
  assert.equal($("body > p").text(), "Intro");
  assert.equal($(".guide-topic").length, 2);
  assert.equal($("section.guide-topic #example").length, 1);
  assert.equal($(".guide-topic > h2#one").text(), "One#");
  assert.equal($(".guide-topic > summary,details.guide-topic").length, 0);
  assert.equal($(".guide-topic > h2 > a").attr("href"), "#one");
  assert.equal($(".guide-topic:last-child p").text(), "End");
});

test("split at sentence boundaries across soft wraps and emphasis", () => {
  const s =
    "**Your original request may have succeeded even when its response never reached the caller.**\nRead the [saved receipt](#receipt) before sending a second request with the same identifier and input.";
  const $ = format(s);
  assert.equal($("p").length, 2);
  assert.equal($("p").first().find("strong").length, 1);
  assert.equal($("p").last().find("a").attr("href"), "#receipt");
  assert.equal(
    $("p").text().trim(),
    s
      .replaceAll("**", "")
      .replace("[saved receipt](#receipt)", "saved receipt"),
  );
});

test("a large opening figure stays separate from the first topic", () => {
  const tree = processor.runSync(
    processor.parse("![Flow](flow.svg)\n\n## One\n\nExample\n\n## Two\n\nDone"),
  );
  formatReading(tree);
  groupTopics(tree);
  const $ = load(processor.stringify(tree));
  assert.equal($("body > figure > img").attr("src"), "flow.svg");
  assert.equal($("figure + section.guide-topic #one").length, 1);
});

test("a diagram keeps its first comparison table visible", () => {
  const tree = processor.runSync(
    processor.parse(
      "![Commit](path.svg)\n\n## Storage\n\n| Where | Why |\n| --- | --- |\n| Cell | Atomic |\n\n## Setup\n\nRun",
    ),
  );
  formatReading(tree);
  groupTopics(tree);
  const $ = load(processor.stringify(tree));
  assert.equal($("figure + section.guide-topic table").length, 1);
  assert.equal($("section.guide-topic").length, 2);
});
