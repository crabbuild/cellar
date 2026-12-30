// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import test from "node:test";
import assert from "node:assert/strict";
import { load } from "cheerio";
import { describe, render, reader, layout } from "../scripts/diagrams.ts";
import { readFileSync } from "node:fs";
import { diagrams } from "../content/diagrams.ts";
import { architecture } from "../content/architecture.ts";
import { architectureSvg } from "../scripts/diagram-art.ts";
import { sceneFlow } from "../scripts/connections.ts";
import { systems } from "../content/systems.ts";
import { inlineFlows } from "../content/inline-flows.ts";
import { flows } from "../scripts/inventory.ts";

test("message text preserves aliases, reply direction and intervening notes", () => {
  const diagram = describe(
    render(`sequenceDiagram
    participant A as Client
    participant B as Owner
    A->>B: Write
    Note over B: Verify publication
    B-->>A: Reply`),
    "Write",
  );
  assert.deepEqual(diagram.rows, [
    { path: "Client → Owner", detail: "Write" },
    { path: "Owner", detail: "Verify publication" },
    { path: "Owner → Client", detail: "Reply" },
  ]);
});

test("offline failure edges leave the same step as the interactive path", () => {
  for (const scene of Object.values(flows)) {
    const { rows } = layout(sceneFlow(scene), scene.name);
    assert.equal(rows.length, scene.steps.length);
    assert.equal(
      rows.at(-1)?.path,
      scene.steps[scene.failAt!].label + " → " + scene.failure!.label,
    );
  }
});

test("authored descriptions survive as text, including markup characters", () => {
  const source =
    '<svg viewBox="0 0 200 40"><title>Names &amp; values</title><desc>Use &lt;name&gt;. Read the result.</desc></svg>';
  const figure = describe(source, "Names");
  const $ = load(reader("/library/test.svg", figure));
  assert.equal($('[role="listitem"]').length, 2);
  assert.equal($('[role="listitem"]').first().text(), "Use <name>.");
  assert.equal($("name").length, 0);
  assert.throws(
    () => describe('<svg viewBox="0 0 200 40"></svg>', "Empty"),
    /Incomplete/,
  );
});

test("wide paths reflow without losing their branch labels", () => {
  const flow = layout(
    [
      ["Order", "Payment"],
      ["Payment", "Receipt", "Accepted"],
      ["Receipt", "Delivery"],
    ],
    "Order",
  );
  assert.ok(flow.compact && flow.compact.width < flow.width);
  assert.equal(flow.rows[1].detail, "Accepted");
  for (const svg of [flow.svg, flow.compact.svg]) {
    const $ = load(svg, { xml: true });
    assert.equal($("#link-1 text").text().includes("Accepted"), true);
    assert.equal($(".link").length, 3);
  }
  assert.throws(() => render("graph TD\nA --> B"), /reserved for sequence/);
});

test("only ordered exchanges use a numbered reading view", () => {
  const sequence = layout(
    "sequenceDiagram\nA->>B: Read\nB-->>A: Value",
    "Request",
  );
  const flow = layout(
    [
      ["Client", "Server"],
      ["Client", "Cache"],
    ],
    "Lookup",
  );
  assert.equal(
    load(reader("a.svg", sequence))(".diagram").attr("data-kind"),
    "sequence",
  );
  assert.equal(
    load(reader("b.svg", flow))(".diagram").attr("data-kind"),
    "flow",
  );
  const nodes = load(flow.svg, { xml: true });
  assert.deepEqual(
    nodes("[data-origin]")
      .map((_, node) => nodes(node).attr("data-id"))
      .get(),
    ["Client"],
  );
});

test("the web palette keeps authored arrows, labels and dark paints intact", () => {
  const image = describe(
    '<svg viewBox="0 0 100 50"><desc>Write</desc><text fill="#cbd5e1">Write #cbd5e1</text><path stroke="#22d3ee" marker-end="url(#cyan)"/></svg>',
    "Write",
  );
  const $ = load(image.svg, { xml: true });
  assert.equal($("text").text(), "Write #cbd5e1");
  assert.equal($("path").attr("marker-end"), "url(#cyan)");
  assert.match($("path").attr("stroke")!, /var\(.+, #22d3ee\)/);
  assert.match($("style").text(), /prefers-color-scheme: light/);
});

test("architecture drawings expose one selectable path per row", () => {
  for (const [name, drawing] of Object.entries(architecture)) {
    const diagram = describe(architectureSvg(name, drawing), name);
    const $ = load(diagram.svg, { xml: true });
    assert.equal(diagram.rows.length, drawing.paths.length, name);
    drawing.paths.forEach((path, i) => {
      assert.equal(diagram.rows[i].path, path.join(" → ") + ".");
      assert.deepEqual(
        $("#link-" + i + " text")
          .toArray()
          .map((node) => $(node).text()),
        path,
      );
    });
  }
});

test("binding aliases resolve to the same classes as the example manifest", () => {
  const manifest = JSON.parse(
    readFileSync("../../examples/bindings/project-rust.json", "utf8"),
  );
  const [caption, , code] = diagrams["examples/bindings"]!;
  const { rows } = layout(code, caption);
  for (const binding of manifest.primary.bindings) {
    assert.ok(
      rows.some(
        (row) => row.path === binding.name + " → " + binding.class_name,
      ),
      binding.name,
    );
  }
});

test("the read diagram covers the consistency choices in the decision code", () => {
  const source = readFileSync(
    "../../crates/cellule/durability/raft/cell_groups/read_authority.rs",
    "utf8",
  );
  const modes = source
    .split("pub enum CellReadConsistency {")[1]
    .split("\n}")[0];
  const variants = Array.from(modes.matchAll(/^    (\w+)/gm), (m) => m[1]);
  assert.deepEqual(
    architecture["cell-group-read-path"].paths.map((row) => row[0]),
    variants,
  );
});

test("compact flows preserve the authored branches and fit phone widths", () => {
  const order = inlineFlows.order;
  for (const [name, code] of [
    ["order", order],
    ["limits", diagrams["primitives/limits"]![2]],
    ["placement", diagrams["start/overview"]![2]],
  ] as const) {
    assert.ok(Array.isArray(code));
    const drawing = layout(code, name, name);
    const rows = code.map(([from, to, detail]) => ({
      path: from + " → " + to,
      detail,
    }));
    assert.deepEqual(drawing.rows, rows);
    assert.ok(drawing.compact);
    assert.ok((280 / drawing.compact.width) * drawing.smallest >= 12);
    for (const { svg, width } of [drawing, drawing.compact]) {
      const $ = load(svg, { xml: true });
      assert.equal($(".link").length, rows.length);
      rows.forEach((row, i) => {
        const link = $("#link-" + i);
        assert.equal(link.find("path").length, 1);
        assert.equal(link.find("text").text(), row.detail ?? "");
      });
      $("rect.box, .link rect").each((_, el) => {
        const x = Number(el.attribs.x),
          y = Number(el.attribs.y);
        assert.ok(x >= 8 && x + Number(el.attribs.width) <= width - 8);
        assert.ok(
          y >= 8 && y + Number(el.attribs.height) <= drawing.height - 8,
        );
      });
    }
  }
  assert.throws(
    () =>
      layout(
        order.map((row, i) => (i === 2 ? ["Confirm order", row[1]] : row)),
        "Changed order",
        "order",
      ),
    /Review edge/,
  );
});

test("system diagrams keep each connection, component and identifier in both layouts", () => {
  for (const spec of Object.values(systems)) {
    const drawing = layout(spec, spec.title);
    assert.ok(drawing.compact);
    assert.equal(drawing.rows.length, spec.links.length);
    for (const { svg } of [drawing, drawing.compact]) {
      const $ = load(svg, { xml: true });
      const boxes = $(".node");
      const names = new Set(boxes.map((_, n) => $(n).attr("data-id")).get());
      assert.equal(boxes.length, names.size);
      assert.equal(names.size, spec.bands.flatMap((b) => b.rows.flat()).length);
      const seen = new Set<string>();
      spec.links.forEach(([from, to, action], i) => {
        const step = $("#link-" + i);
        assert.equal(step.attr("data-from"), from);
        assert.equal(step.attr("data-to"), to);
        assert.ok(names.has(from) && names.has(to));
        seen.add(from);
        seen.add(to);
        assert.equal(drawing.rows[i].detail, action);
      });
      assert.deepEqual(seen, names);
    }
  }
});

test("interactive targets follow only connected edges in both SVG layouts", () => {
  for (const system of Object.values(systems)) {
    const image = layout(system, system.title);
    const $ = load(
      reader("/full.svg", image, undefined, undefined, "/compact.svg"),
    );
    const parts = system.bands.flatMap((band) => band.rows.flat());
    for (const size of ["wide", "narrow"]) {
      const buttons = $('[data-layout="' + size + '"] button');
      assert.equal(buttons.length, parts.length, system.title);
      buttons.each((i, button) => {
        const [id, label] = parts[i];
        const links = system.links.flatMap(([from, to], n) =>
          id === from || id === to ? [n] : [],
        );
        assert.equal($(button).attr("data-node"), links.join(","));
        assert.equal($(button).attr("aria-label"), "Trace " + label);
        assert.doesNotMatch($(button).attr("style")!, /NaN|Infinity/);
      });
    }
  }
});
