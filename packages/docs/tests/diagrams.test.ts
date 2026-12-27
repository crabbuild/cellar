// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import test from "node:test";
import assert from "node:assert/strict";
import { load } from "cheerio";
import {
  describe,
  render,
  reader,
  flowSource,
  layout,
} from "../scripts/diagrams.ts";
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
    const { rows } = describe(render(flowSource(scene)), scene.name);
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
  const code =
    "flowchart LR\nA[Order] --> B[Payment]\nB -->|Accepted| C[Receipt]\nC --> D[Delivery]";
  const original = describe(render(code), "Order");
  const stacked = layout(code, "Order");
  assert.ok(stacked.width < original.width);
  assert.deepEqual(stacked.rows, original.rows);
  assert.equal(stacked.rows[1].detail, "Accepted");
});
