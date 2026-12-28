// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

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
