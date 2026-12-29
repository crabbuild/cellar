// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import type { Quickstart } from "../lib/model.ts";
import { languages } from "../content/languages.ts";
import type { Entry } from "./inventory.ts";

// Use the commands developers see in the full guides. Fail the build if an
// example moves or changes the order of its commands.
function commands(entries: Entry[], slug: string, ...prefixes: string[]) {
  const article = entries.find((e) => e.slug === slug);
  if (!article) throw Error("Missing quickstart guide " + slug);
  const shell = [...article.md.matchAll(/^```sh\n([\s\S]*?)^```/gm)]
    .flatMap((match) => match[1].split(/(?<!\\)\n/))
    .filter((line) => line && !line.startsWith("#"));
  return prefixes.map((prefix, index) => {
    if (!shell[index]?.startsWith(prefix))
      throw Error(`Review command ${index + 1} in ${article.source}`);
    return shell[index];
  });
}

export function quickstarts(entries: Entry[]): Quickstart[] {
  const counter = "start/quickstart";
  const account = "examples/multi-tenant";
  const queue = "examples/queues";
  const stream = "examples/streaming";
  const [start, increment, other, read] = commands(
    entries,
    counter,
    "cargo run",
    "curl -sS -X POST",
    "curl -sS",
    "curl -sS",
  );
  const [serve, url, credit, replay] = commands(
    entries,
    account,
    "cargo run",
    "URL=",
    "curl",
    "curl",
  );
  const [worker, enqueue, delay, count] = commands(
    entries,
    queue,
    "cargo run",
    "curl",
    "sleep",
    "curl",
  );
  const [listen, events, check, state] = commands(
    entries,
    stream,
    "cargo run",
    "curl -N",
    "node",
    "curl",
  );
  return [
    {
      id: "counter",
      title: "Counter",
      guide: counter,
      steps: [
        [
          "Start the counter",
          start,
          "Run this from the repository root. The first build can take a few minutes.",
        ],
        [
          "Write to one cell and read another",
          increment + "\n" + other,
          "After startup, run these in a second terminal. On a fresh run, alpha returns 1 and beta returns 0.",
        ],
        [
          "Check what survives a restart",
          read,
          "Stop the server with Ctrl-C, then repeat step 1. Read alpha again. The count should still be 1.",
        ],
      ],
    },
    {
      id: "retries",
      title: "Safe retries",
      guide: account,
      steps: [
        [
          "Start the accounts app",
          serve,
          "Run this from the repository root. The example uses local test identities.",
        ],
        [
          "Credit the account",
          url + "\n" + credit,
          "When the server prints ready, open a second terminal. A fresh account receives 10 and stores a receipt for credit1.",
        ],
        [
          "Repeat the same request",
          replay,
          "Use the same terminal. The account returns its receipt and the balance stays at 10.",
        ],
      ],
    },
    {
      id: "queues",
      title: "Queues",
      guide: queue,
      steps: [
        [
          "Start the queue worker",
          worker,
          "Run this from the repository root. The example starts a producer and consumer together.",
        ],
        [
          "Send a job",
          enqueue,
          "When the server prints ready, open a second terminal. The consumer asks to retry the first delivery of job1.",
        ],
        [
          "Check the result",
          delay + "\n" + count,
          "Give the worker time to retry. On fresh state the count reaches 1. If it is still 0, repeat the read.",
        ],
      ],
    },
    {
      id: "streaming",
      title: "Streaming",
      guide: stream,
      steps: [
        [
          "Start the streaming app",
          listen,
          "Run this from the repository root. Use Node.js 24 or later for the final WebSocket check.",
        ],
        [
          "Watch the event stream",
          events,
          "When the server prints ready, open a second terminal. Expect three progress events followed by a done event.",
        ],
        [
          "Check a room’s WebSocket state",
          check + "\n" + state,
          "The test sends text and binary messages. On a fresh run the demo room reports two messages.",
        ],
      ],
    },
  ];
}

// Each command block includes the setup required by its language adapter.
export function projectCommands(
  entries: Entry[],
  projectName: "bindings" | "streaming",
) {
  const guide = entries.find((e) => e.slug === "examples/" + projectName);
  if (!guide) throw Error("Missing " + projectName + " guide");
  const scripts = Array.from(
    guide.md.matchAll(/^```sh\n([\s\S]*?)^```/gm),
    (m) => m[1].trim(),
  );
  return languages.map(({ project }) => {
    const file = "examples/" + projectName + "/project-" + project + ".json";
    const matches = scripts.filter((code) =>
      code.includes(" dev " + file + " --no-watch"),
    );
    if (matches.length !== 1)
      throw Error("Review startup instructions for " + file);
    return matches[0];
  });
}
