// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import type { Element, ElementContent, Root } from "hast";
import { toString } from "hast-util-to-string";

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
    count(text) <= 44 ||
    node.children.some((n) => n.type === "element" && n.tagName === "img")
  )
    return [node];
  const stops = new Set<number>();
  for (const s of sentences.segment(text))
    stops.add(s.index + s.segment.length);
  const groups: Element[] = [];
  let children: ElementContent[] = [],
    offset = 0,
    words = 0;
  for (const child of node.children) {
    const value = toString(child);
    if (child.type !== "text") {
      children.push(child);
      words += count(value);
    } else {
      let from = 0;
      for (const match of child.value.matchAll(/\S+\s*/g)) {
        words++;
        const end = match.index + match[0].length;
        if (!/\s$/.test(match[0]) || offset + end >= text.length) continue;
        const sentence = stops.has(offset + end);
        const clause = /[;:]\s+$/.test(match[0]);
        if ((sentence && words >= 19) || (clause && words >= 44)) {
          children.push({ type: "text", value: value.slice(from, end) });
          groups.push(element("p", children));
          children = [];
          words = 0;
          from = end;
        }
      }
      if (from < value.length)
        children.push({ type: "text", value: value.slice(from) });
    }
    offset += value.length;
  }
  if (!groups.length) return [node];
  if (words < 7 && count(toString(groups.at(-1)!)) <= 45)
    groups.at(-1)!.children.push(...children);
  else if (children.length) groups.push(element("p", children));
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
    if (count(toString(lead)) > 44) item.children.splice(0, length, lead);
    format(item);
  }
  const items = list.children.filter(
    (c) => c.type === "element" && c.tagName === "li",
  );
  if (items.length <= 10 || list.properties.id) return [list];
  const preview = 6;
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
      total > 160 &&
      !prose.some((p) => p.properties.id)
    ) {
      const rest = prose.slice(2);
      result.push(
        ...prose.slice(0, 2),
        disclosure("More details · " + rest.length + " paragraphs", rest),
      );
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
                if (td.type === "element" && count(toString(td)) > 60)
                  td.children = paragraphs(element("p", td.children));
              }
          if (rows.length > 10) n.properties.dataRows = rows.length;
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
  for (const child of children) {
    if (child.type === "doctype" || child.type === "mdxjsEsm") {
      tree.children.push(child);
    } else if (child.type === "element" && heading(child)) {
      // Give a short introduction a worked example. If it already contains
      // a diagram, commands or a table, start with the topic list instead.
      const first =
        !topic &&
        !tree.children.some(
          (n) => n.type === "element" && !["span", "p"].includes(n.tagName),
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
