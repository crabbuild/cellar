// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import type { Element, ElementContent, Root } from "hast";
import { toString } from "hast-util-to-string";

const paragraphWords = 26;
const sentences = new Intl.Segmenter("en", { granularity: "sentence" });
const count = (text: string) => text.match(/\S+/g)?.length ?? 0;
function element(
  tagName: string,
  children: ElementContent[],
  className?: string,
): Element {
  return {
    type: "element",
    tagName,
    properties: className ? { className: [className] } : {},
    children,
  };
}
function disclosure(label: string, children: ElementContent[]) {
  return element(
    "details",
    [element("summary", [{ type: "text", value: label }]), ...children],
    "reading-more",
  );
}

// Work on the presentation tree after the original prose has been indexed.
// Split only at whitespace in text nodes. A link, emphasis or code span stays intact.
function paragraphs(node: Element): Element[] {
  const text = toString(node);
  if (
    count(text) <= paragraphWords ||
    node.children.some((n) => n.type === "element" && n.tagName === "img")
  )
    return [node];
  // Keep adjacent short sentences together, but start a fresh paragraph
  // before a long sentence. Never split a sentence at a comma or colon.
  const stops = new Set<number>();
  let pending = 0,
    sentenceCount = 0;
  // Soft wraps in Markdown are spaces, not sentence boundaries.
  for (const { segment, index } of sentences.segment(
    text.replace(/\s/g, " "),
  )) {
    const len = count(segment);
    if (pending && (pending + len > paragraphWords || sentenceCount === 2)) {
      stops.add(index);
      pending = 0;
      sentenceCount = 0;
    }
    pending += len;
    sentenceCount++;
  }
  const groups: Element[] = [];
  let children: ElementContent[] = [],
    offset = 0;
  const split = () => {
    if (children.length) groups.push(element("p", children));
    children = [];
  };
  for (const child of node.children) {
    if (stops.has(offset)) split();
    const value = toString(child);
    if (child.type === "text") {
      let from = 0;
      for (const match of value.matchAll(/\s+/g)) {
        const end = match.index + match[0].length;
        if (!stops.has(offset + end)) continue;
        children.push({ type: "text", value: value.slice(from, end) });
        split();
        from = end;
      }
      if (from < value.length)
        children.push({ type: "text", value: value.slice(from) });
    } else children.push(child);
    offset += value.length;
  }
  split();
  if (groups.length < 2) return [node];
  groups[0].properties = node.properties;
  return groups;
}

const blocks = new Set([
  "p",
  "ol",
  "ul",
  "blockquote",
  "pre",
  "table",
  "details",
  "div",
  "figure",
]);
function formatList(list: Element) {
  for (const item of list.children) {
    if (item.type !== "element" || item.tagName !== "li") continue;
    const start = item.children.findIndex(
      (n) => n.type === "element" && blocks.has(n.tagName),
    );
    const length = start === -1 ? item.children.length : start;
    const lead = element("p", item.children.slice(0, length));
    if (count(toString(lead)) > paragraphWords)
      item.children.splice(0, length, lead);
    format(item);
  }
  const items = list.children.filter(
    (c) => c.type === "element" && c.tagName === "li",
  );
  const dense = count(toString(list)) > 110;
  if (items.length <= (dense ? 5 : 9) || list.properties.id) return [list];
  const preview = dense ? 3 : 6;
  const rest = element(list.tagName, items.slice(preview));
  rest.properties = { ...list.properties };
  if (list.tagName === "ol")
    rest.properties.start = Number(list.properties.start ?? 1) + preview;
  list.children = items.slice(0, preview);
  return [
    list,
    disclosure("Remaining " + rest.children.length + " items", [rest]),
  ];
}

// Public SDK inventories can contain hundreds of symbols or linked source files.
function inventory(p: Element) {
  const entries = p.children.filter((n): n is Element => n.type === "element");
  if (
    entries.length < 7 ||
    !entries.every((n) => n.tagName === entries[0].tagName) ||
    !["a", "code"].includes(entries[0].tagName) ||
    p.children.some((n) => n.type === "text" && n.value.trim() !== "·")
  )
    return;
  const kind = entries[0].tagName === "code" ? "SDK symbols" : "source files";
  const label = entries.length + " " + kind;
  const filter = element("input", []);
  filter.properties = {
    type: "search",
    placeholder: "Filter " + kind,
    ariaLabel: "Filter " + kind,
    hidden: true,
  };
  const list = element(
    "ul",
    entries.map((n) => element("li", [n])),
  );
  list.properties = { tabIndex: 0, ariaLabel: kind };
  const group = disclosure(label, [filter, element("output", []), list]);
  group.properties.className = ["reading-more", "symbol-filter"];
  return group;
}

function format(parent: Root | Element) {
  const result: ElementContent[] = [];
  let prose: Element[] = [];
  function flush() {
    const total = prose.reduce((n, p) => n + count(toString(p)), 0);
    // Never put a heading, anchored paragraph, image or code block behind a fold.
    if (
      prose.length >= 4 &&
      total > 92 &&
      !prose.some((p) => p.properties.id)
    ) {
      const rest = prose.slice(2);
      result.push(...prose.slice(0, 2), disclosure("More details", rest));
    } else result.push(...prose);
    prose = [];
  }
  for (const n of parent.children) {
    if (
      n.type === "doctype" ||
      n.type === "mdxjsEsm" ||
      (n.type === "text" &&
        !n.value.trim() &&
        (parent.type === "root" || n.value.includes("\n")))
    )
      continue;
    // An image becomes an interactive figure after the Markdown pass.
    // Keep its transcript separate from article prose.
    if (
      n.type === "element" &&
      n.tagName === "p" &&
      n.children.length === 1 &&
      n.children[0].type === "element" &&
      n.children[0].tagName === "img"
    )
      n.tagName = "figure";
    if (n.type === "element" && n.tagName === "p" && toString(n).trim()) {
      const group = inventory(n);
      if (group) {
        flush();
        result.push(group);
        continue;
      }
      prose.push(...paragraphs(n));
      continue;
    }
    flush();
    if (n.type === "element") {
      if (n.tagName === "ul" || n.tagName === "ol") {
        result.push(...formatList(n));
        continue;
      }
      if (n.tagName === "blockquote") format(n);
      if (n.tagName === "table") {
        const body = n.children.find(
          (c) => c.type === "element" && c.tagName === "tbody",
        );
        if (body?.type === "element") {
          const rows = body.children.filter((c) => c.type === "element");
          for (const row of rows)
            if (row.type === "element")
              for (const td of row.children) {
                if (
                  td.type === "element" &&
                  count(toString(td)) > paragraphWords
                )
                  td.children = paragraphs(element("p", td.children));
              }
          if (
            rows.length > 8 ||
            (rows.length > 3 && count(toString(body)) > 120)
          )
            n.properties.dataRows = rows.length;
        }
      }
    }
    result.push(n);
  }
  flush();
  parent.children = result;
}

export function formatReading(tree: Root) {
  format(tree);
}

export function expandable(content: string, label: string) {
  return (
    '<div class="reading-block" data-expanded="false">' +
    content +
    '<button type="button" class="reading-expand" aria-expanded="false" hidden><span>Show all ' +
    label +
    "</span><span>Collapse</span></button></div>"
  );
}

// A topic starts at an actual top-level heading, never at a heading inside
// a quote or code example. Preserve the indexed headings and permalinks.
export function groupTopics(tree: Root) {
  const heading = (node: Root["children"][number]) =>
    node.type === "element" && node.tagName === "h2";
  if (tree.children.filter(heading).length < 2) return;
  let topic: Element | undefined;
  const children = tree.children;
  tree.children = [];
  for (const [index, child] of children.entries()) {
    if (child.type === "doctype" || child.type === "mdxjsEsm") {
      tree.children.push(child);
    } else if (child.type === "element" && heading(child)) {
      // A comparison table can be the key to the drawing above it. Keep
      // them together. Longer introductions start with closed topics.
      const next = children[index + 1];
      const comparison = next?.type === "element" && next.tagName === "table";
      const first =
        !topic &&
        count(toString(tree)) <= 34 &&
        tree.children.every(
          (n) =>
            n.type !== "element" ||
            ["span", "p"].includes(n.tagName) ||
            (comparison && n.tagName === "figure"),
        );
      topic = element("details", [element("summary", [child])], "guide-topic");
      // A link inside a summary creates nested interactive controls.
      const last = child.children.at(-1);
      if (
        last?.type === "element" &&
        last.tagName === "a" &&
        last.properties.href === "#" + child.properties.id
      ) {
        child.children.pop();
        topic.children.push(last);
      }
      topic.properties.open = first;
      tree.children.push(topic);
    } else if (topic) {
      topic.children.push(child);
    } else tree.children.push(child);
  }
}
