// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.

import { navGroups } from "../lib/model.ts";

// The reading map, scroll indicator and phone menu share fragment targets.
type Topic = [id: string, label: string];
export const walkthrough: { title: string; topics: Topic[] }[] = [
  {
    title: navGroups[0][0],
    topics: [
      ["cells", "Cell identity"],
      ["handlers", "Handlers"],
      ["quickstart", "Quickstart"],
    ],
  },
  {
    title: navGroups[1][0],
    topics: [
      ["recipes", "Primitives"],
      ["alarms", "Alarms"],
      ["connections", "WebSockets"],
    ],
  },
  {
    title: navGroups[2][0],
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
