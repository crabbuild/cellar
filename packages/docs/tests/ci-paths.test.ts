// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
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
    "crates/cellar-container/workspaces.md",
    "crates/cellar-container/unkernel/governor/mod.rs",
    "crates/cellar-guest/lib.rs",
    "crates/cellar/application/storage/transaction.rs",
    "crates/cellar/runtime/policy.rs",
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
    "crates/cellar-container/tests/unkernel.rs",
    "crates/cellar-container/unkernel/wasm/input.rs",
    "crates/cellar-container/README.crates.io.md",
    "crates/cellar-logic/unrelated.rs",
    "examples/native-unkernel/compare.rs",
    "packages/console/CHANGELOG.md",
    "tools/docs/test_docs.py",
  ])
    assert.ok(!matches(path), path);
});
