// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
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

test("a section keeps its headings, details and link outside the toggle", () => {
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
  assert.equal($(".guide-topic[open] #example").length, 1);
  assert.equal($(".guide-topic > summary #one").text(), "One");
  assert.equal($(".guide-topic > summary a").length, 0);
  assert.equal($(".guide-topic > a").attr("href"), "#one");
  assert.equal($(".guide-topic:not([open]) p").text(), "End");
});
