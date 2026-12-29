// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.

// The reading map, scroll indicator and phone menu share fragment targets.
type Topic = [id: string, label: string];
export const walkthrough: { title: string; topics: Topic[] }[] = [
  {
    title: "Build a cell",
    topics: [
      ["cells", "Cell identity"],
      ["handlers", "Handlers"],
      ["quickstart", "Quickstart"],
    ],
  },
  {
    title: "Add behavior",
    topics: [
      ["recipes", "Primitives"],
      ["alarms", "Alarms"],
      ["connections", "WebSockets"],
    ],
  },
  {
    title: "Run a fleet",
    topics: [
      ["placement", "Placement"],
      ["fleet", "Multi-Raft"],
      ["durability", "Durability"],
    ],
  },
];

export const chapters: Topic[] = [
  ["overview", "Overview"],
  ...walkthrough.flatMap(({ topics }) => topics),
  ["use-cases", "Use cases"],
  ["guides", "Guides"],
];
