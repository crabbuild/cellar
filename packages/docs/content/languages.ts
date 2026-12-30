// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import type { Quickstart } from "../lib/model.ts";

// Order matches the published #example-code-N links. These are the runtimes
// chosen by the bindings example, not restrictions on the SDKs.
export const languages = [
  {
    name: "Rust",
    syntax: "rust",
    runtime: "Native transaction",
    project: "rust",
    needs:
      "The repository’s Rust toolchain and native build tools are required.",
  },
  {
    name: "Python",
    syntax: "python",
    runtime: "Embedded CPython",
    project: "python",
    needs: "Use CPython 3.14 with a shared libpython and the Rust toolchain.",
  },
  {
    name: "TypeScript",
    syntax: "ts",
    runtime: "Compiled for embedded V8",
    project: "javascript",
    needs:
      "Use Node.js 24 or later, npm and the Rust toolchain to build the bundle.",
  },
  {
    name: "JavaScript",
    syntax: "js",
    runtime: "Node.js",
    project: "node",
    needs: "Use Node.js 24 or later, npm and the Rust toolchain.",
  },
] as const;
export type Language = (typeof languages)[number];

export function cartSteps(
  language: Language,
  start: string,
): Quickstart["steps"] {
  const origin = "http://127.0.0.1:9876/carts";
  return [
    [
      "Start the " + language.name + " cart from the repository root",
      start,
      language.needs + " Wait for the server to print ready.",
    ],
    [
      "Add a book and compare carts",
      `curl -fsS -w '\\n' -X POST ${origin}/42/book
curl -fsS ${origin}/43`,
      "Run in a second terminal. With fresh data, Maya has one book and Leo has none.",
    ],
    [
      "Restart and read Maya’s cart",
      `curl -fsS ${origin}/42`,
      'After repeating the first block, expect {"book":1,"mug":0}. Each POST adds another item.',
    ],
  ];
}

export function counterSteps(
  language: Language,
  start: string,
): Quickstart["steps"] {
  return [
    [
      "Start the " + language.name + " counter from the repository root",
      start,
      language.needs + " Wait for the server to print ready.",
    ],
    [
      "Write to alpha in a second terminal",
      "curl -sS -X POST http://127.0.0.1:9876/bindings/COUNTERS/alpha\ncurl -sS http://127.0.0.1:9876/bindings/COUNTERS/beta",
      "With fresh state, alpha returns a count of 1 and beta returns 0.",
    ],
    [
      "Restart the server and read alpha through its alias",
      "curl -sS http://127.0.0.1:9876/bindings/COUNTER_ALIAS/alpha",
      "Both bindings reach the same Counter cell. Its count is still 1.",
    ],
  ];
}
