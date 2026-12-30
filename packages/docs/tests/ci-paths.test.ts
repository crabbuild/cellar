// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import assert from "node:assert/strict";
import test from "node:test";
import { current, matches, updated } from "../scripts/ci-paths.ts";

test("website CI tracks the current source inventory", () => {
  assert.equal(
    current,
    updated,
    "Run npm run update:ci-paths in packages/docs",
  );
});

test("website CI covers published guides, imported code and new content", () => {
  for (const path of [
    ".github/workflows/docs-website.yml",
    "packages/docs/tests/website.spec.ts",
    "docs/design/new-guide.md",
    "diagram/cells.svg",
    "crates/cellule-container/workspaces.md",
    "crates/cellule-container/unkernel/governor/mod.rs",
    "crates/cellule-guest/lib.rs",
    "crates/cellule/application/storage/transaction.rs",
    "crates/cellule/runtime/policy.rs",
    "examples/new-example/README.md",
    "examples/native-counter/main.rs",
    "examples/native-counter/project.json",
    "packages/console/src/lib/api.ts",
    "tools/docs/build.py",
  ])
    assert.ok(matches(path), path);
});

test("website CI skips unrelated implementation and generated files", () => {
  for (const path of [
    "crates/cellule-container/tests/unkernel.rs",
    "crates/cellule-container/unkernel/wasm/input.rs",
    "crates/cellule-container/README.crates.io.md",
    "crates/cellule-logic/unrelated.rs",
    "examples/native-unkernel/compare.rs",
    "packages/console/CHANGELOG.md",
    "tools/docs/test_docs.py",
  ])
    assert.ok(!matches(path), path);
});
