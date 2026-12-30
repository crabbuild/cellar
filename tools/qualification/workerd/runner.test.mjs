// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import assert from "node:assert/strict";
import test from "node:test";
import { validate } from "./runner.mjs";

const profiles = {
  shared: ["rust", "python", "v8", "node"],
  specific: ["node"],
};
const cases = { shared: [1], specific: [2] };

test("every profile participates and every case has a reference", () => {
  validate(profiles, {}, cases);
  for (const invalid of [
    { ...profiles, extra: ["rust"] },
    { ...profiles, specific: [] },
    { ...profiles, specific: ["node", "node"] },
    { ...profiles, specific: ["unknown"] },
    { ...profiles, shared: ["node"] },
    { shared: profiles.shared },
  ])
    assert.throws(() => validate(invalid, {}, cases));
});

test("deviations must be scoped, explained, and different from workerd", () => {
  const approved = { actual: [3], reason: "tracked semantic difference" };
  validate(profiles, { "node/specific": approved }, cases);
  for (const invalid of [
    { "rust/specific": approved },
    { "node/missing": approved },
    { "node/specific": { actual: [2], reason: "already fixed" } },
    { "node/specific": { actual: [4], reason: " " } },
    { "node/specific": { reason: "missing observation" } },
  ])
    assert.throws(() => validate(profiles, invalid, cases));
});
