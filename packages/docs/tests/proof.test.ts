// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import test from "node:test";
import assert from "node:assert/strict";
import { nodes, placements } from "../lib/placement.ts";
import { diagrams } from "../content/diagrams.ts";
import { majority, raftProof } from "../lib/proof.ts";
import { rank } from "../lib/search.ts";
import { excerpts, type Excerpt } from "../content/excerpts.ts";
import { exercises } from "../content/exercises.ts";
import { readExcerpt, panels } from "../scripts/code.ts";
import { spawnSync } from "node:child_process";
import { existsSync, readFileSync } from "node:fs";
import { cartSteps, languages } from "../content/languages.ts";
import { projectCommands, quickstarts } from "../scripts/quickstarts.ts";
import { entries } from "../scripts/inventory.ts";
import { primitives } from "../content/primitives.ts";
import { checkpoints } from "../content/checkpoints.ts";
import { navGroups, sections } from "../lib/model.ts";
import { tours, recipes } from "../content/paths.ts";

test("fixed membership majority and proof combinations", () => {
  assert.equal(majority(3), 2);
  assert.equal(majority(5), 3);
  for (const [total, min] of [
    [3, 2],
    [5, 3],
  ]) {
    for (let n = 0; n <= total; n++)
      for (const image of [false, true])
        for (const archive of [false, true]) {
          assert.equal(
            raftProof(total, n, image, archive, false).allowed,
            n >= min && image,
          );
          assert.equal(
            raftProof(total, n, image, archive, true).allowed,
            n >= min && image && archive,
          );
        }
  }
});
test("all recipes have their own three-stage visual and every primitive has a declaration", () => {
  const examples = entries.filter(
    (e) => e.section === "examples" && e.section !== e.slug,
  );
  assert.deepEqual(
    examples.map((e) => e.slug.slice(9)).sort(),
    Object.keys(recipes).sort(),
  );
  for (const r of Object.values(recipes))
    assert.equal(r.filter((s) => s.split("|")[1]?.length > 10).length, 3);
  const pages = entries.filter(
    (e) => e.section === "primitives" && e.section !== e.slug,
  );
  assert.equal(pages.length, Object.values(primitives).flat().length);
  for (const page of pages) assert.match(page.md, /pub (async )?fn /);
});
test("search resolves user vocabulary in the first three results", () => {
  const data = JSON.parse(readFileSync("public/search/index.json", "utf8"));
  const paths = {
    "tx.emit": "primitives/outbox",
    cell_kv: "primitives/cell-storage",
    wait_until: "primitives/background",
    "lost reply": "build/calls",
    "cellar install": "reference/cli",
    fenced: "operate/runbooks",
    quorum: "durability/quorum",
    "multi-raft": "architecture/multi-raft",
  };
  for (const [term, path] of Object.entries(paths)) {
    const urls = rank(data, term)
      .slice(0, 3)
      .map((r) => r.url);
    assert.ok(
      urls.includes("/docs/" + path + "/"),
      term + " returned " + urls.join(", "),
    );
  }
});

test("source examples resolve to the displayed lines and every project has code", () => {
  for (const id of Object.keys(excerpts) as Excerpt[]) {
    const panel = readExcerpt(id, id, "test");
    const range = panel.link.match(/#L(\d+)-L(\d+)$/);
    assert.ok(range, panel.path);
    const actual = readFileSync("../../" + panel.path, "utf8")
      .split("\n")
      .slice(Number(range[1]) - 1, Number(range[2]));
    assert.deepEqual(
      actual.map((line) => line.trimStart()),
      panel.code.split("\n").map((line) => line.trimStart()),
      panel.link,
    );
    assert.ok(panel.language && panel.caption, id);
  }
  for (const page of entries) {
    if (!["examples", "primitives"].includes(page.section)) continue;
    const samples = panels(page, "test");
    assert.ok(samples.length && samples[0].code.trim(), page.slug);
    assert.equal(
      new Set(samples.map((tab) => tab.label)).size,
      samples.length,
      page.slug,
    );
  }
});

test("quickstarts use runnable commands and the intended project", () => {
  const choices = quickstarts(entries);
  assert.equal(new Set(choices.map((x) => x.id)).size, choices.length);
  for (const { guide, steps } of choices) {
    const source = entries.find((e) => e.slug === guide)!.md;
    const project = steps[0][1].match(/dev (examples\/[\w/-]+\.json)/)?.[1];
    assert.ok(project && existsSync("../../" + project), guide);
    for (const [, code] of steps) {
      const syntax = spawnSync("sh", ["-n"], { input: code, encoding: "utf8" });
      assert.equal(syntax.status, 0, syntax.stderr);
      for (const line of code.split("\n"))
        assert.ok(source.includes(line), line);
    }
  }
  const retry = choices.find((x) => x.id === "retries")!;
  assert.ok(retry.steps[1][1].endsWith(retry.steps[2][1]));
});

test("local exercises select real fixtures and use valid shell syntax", () => {
  const pages = entries.filter((e) => e.slug.startsWith("primitives/"));
  assert.deepEqual(
    Object.keys(exercises).sort(),
    pages.map((e) => e.slug.split("/")[1]).sort(),
  );
  for (const e of entries) {
    if (!pages.includes(e) && !e.source?.startsWith("packages/docs/content/"))
      continue;
    for (const [, code] of e.md.matchAll(/^```sh\n([\s\S]*?)^```/gm)) {
      const syntax = spawnSync("sh", ["-n"], { input: code, encoding: "utf8" });
      assert.equal(syntax.status, 0, e.slug + " " + syntax.stderr);
      for (const [, path] of code.matchAll(/\bdev (examples\/[\w/-]+\.json)/g))
        assert.ok(existsSync("../../" + path), e.slug + " " + path);
      for (const [, pkg, target] of code.matchAll(
        /-p (cellar-[\w-]+) --test (\w+)/g,
      )) {
        const dir = pkg === "cellar-main" ? "cellar" : pkg;
        assert.ok(
          existsSync("../../crates/" + dir + "/tests/" + target + ".rs"),
          e.slug + " " + target,
        );
      }
    }
  }
});

test("each section offers a substantive guide alongside its directory", () => {
  for (const page of entries.filter((e) => e.slug === e.section)) {
    assert.match(page.md, /^## /m, page.slug);
    assert.ok(page.md.includes("]("), page.slug);
  }
});

test("each Raft group needs a majority of its own fixed voters", () => {
  const membership = [
    [0, 1, 2],
    [1, 2, 3],
    [2, 3, 4],
  ];
  for (let mask = 0; mask < 2 ** nodes.length; mask++) {
    const down = nodes.flatMap((_, i) => (mask & (1 << i) ? [i] : []));
    const view = placements(down);
    assert.equal(view.length, membership.length);
    view.forEach(({ quorum, voters, leader }, i) => {
      const remaining = membership[i].filter((n) => !down.includes(n));
      assert.deepEqual([...voters].sort(), remaining);
      assert.equal(quorum, remaining.length >= 2);
      if (quorum) assert.ok(leader !== null && remaining.includes(leader));
      else assert.equal(leader, null);
    });
  }
});

test("illustrations target real pages and cover distinct primitive contracts", () => {
  const routes = new Set(entries.map((e) => e.slug));
  const charts = new Set<string>();
  for (const [slug, diagram] of Object.entries(diagrams)) {
    assert.ok(routes.has(slug), slug);
    assert.ok(diagram, slug);
    assert.ok(diagram.every(Boolean), slug);
    if (slug.startsWith("primitives/")) {
      assert.ok(!charts.has(JSON.stringify(diagram[2])), slug);
      charts.add(JSON.stringify(diagram[2]));
    }
  }
});

test("each primitive starts with a short operation from the linked code tab", () => {
  for (const item of entries.filter((e) => e.slug.startsWith("primitives/"))) {
    const first = panels(item, "test")[0];
    const sample = item.md
      .split("## Try it locally")[0]
      .match(/```rust\n([\s\S]+?)\n```/);
    assert.ok(sample, item.slug);
    const compact = (s: string) =>
      s
        .split("\n")
        .map((l) => l.trim())
        .join("\n");
    assert.ok(sample[1].split("\n").length <= 9, item.slug);
    assert.ok(compact(first.code).includes(compact(sample[1])), item.slug);
    assert.match(item.md, /\(#example-code-0\)/);
  }
});

test("each language starts both documented projects with a checked-in configuration", () => {
  for (const projectName of ["bindings", "streaming"] as const) {
    const commands = projectCommands(entries, projectName);
    languages.forEach(({ project }, index) => {
      const file = "examples/" + projectName + "/project-" + project + ".json";
      assert.ok(JSON.parse(readFileSync("../../" + file, "utf8")).primary);
      assert.ok(commands[index].includes("dev " + file + " --no-watch"));
      const result = spawnSync("sh", ["-n"], {
        input: commands[index],
        encoding: "utf8",
      });
      assert.equal(result.status, 0, result.stderr);
    });
  }
});

test("each homepage language has matching handlers, primitives and a runnable project", () => {
  const commands = projectCommands(entries, "bindings");
  const samples = (slug: string) =>
    panels(
      entries.find((e) => e.slug === slug)!,
      "test",
    );
  const handlers = samples("languages");
  assert.deepEqual(
    handlers.map((p) => p.label),
    languages.map((l) => l.name),
  );
  languages.forEach(({ name, project, syntax }, index) => {
    const handler = handlers[index];
    assert.equal(handler.language, syntax);
    const guide = entries.find((e) => e.slug === "examples/bindings")!;
    const steps = cartSteps(languages[index], commands[index]);
    for (const [, command] of steps) {
      assert.ok(guide.md.includes(command));
      assert.equal(spawnSync("sh", ["-n"], { input: command }).status, 0);
    }
    for (const [slug, pattern] of [
      ["examples/bindings", /items/],
      ["primitives/cells", /namespace|CARTS/],
    ] as const) {
      const cart = samples(slug).find(
        (sample) => sample.label === "Cart · " + name,
      );
      assert.ok(cart);
      assert.equal(cart.language, syntax);
      assert.match(cart.code, pattern);
      assert.doesNotMatch(cart.code, /counter/i);
    }
    assert.equal(
      samples("languages/" + name.toLowerCase())[0].language,
      syntax,
    );
    for (const slug of [
      "primitives/cells",
      "primitives/streams",
      "primitives/websocket",
    ]) {
      assert.ok(
        samples(slug).some((p) => p.language === syntax),
        slug + " needs " + name,
      );
    }
    const file = "examples/bindings/project-" + project + ".json";
    const config = JSON.parse(readFileSync("../../" + file, "utf8"));
    assert.ok(config.primary.cells.includes("Cart"));
    assert.ok(
      config.primary.bindings.some(
        (b: { name: string; class_name: string }) =>
          b.name === "CARTS" && b.class_name === "Cart",
      ),
    );
    assert.ok(commands[index].includes("dev " + file + " --no-watch"));
    const syntaxCheck = spawnSync("sh", ["-n"], {
      input: commands[index],
      encoding: "utf8",
    });
    assert.equal(syntaxCheck.status, 0, syntaxCheck.stderr);
    const bindings = config.primary.bindings;
    for (const id of ["COUNTERS", "COUNTER_ALIAS"])
      assert.equal(
        bindings.find((b: { name: string }) => b.name === id)?.class_name,
        "Counter",
      );
  });
});

test("the reading paths cover every collection once and point to working examples", () => {
  assert.deepEqual(
    navGroups.flatMap(([, names]) => names).sort(),
    Object.keys(sections).sort(),
  );
  const pages = new Map(entries.map((item) => [item.slug, item]));
  for (const slugs of Object.values(tours)) {
    for (const slug of slugs) {
      const page = pages.get(slug);
      assert.ok(page, slug);
      assert.ok(panels(page, "test").length, slug);
    }
  }
  const topics = new Set<string>();
  for (const check of checkpoints) {
    assert.ok(check.answer.split(/\s+/).length <= 40, check.question);
    for (const slug of check.pages) {
      assert.ok(pages.has(slug) && !topics.has(slug), slug);
      topics.add(slug);
    }
  }
});
