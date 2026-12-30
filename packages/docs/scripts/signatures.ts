// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { readFileSync } from "node:fs";
import { posix } from "node:path";

// Scope each excerpt to the exact facade containing the public declaration.
const signatures: Record<string, [string, string, string, string, string]> = {
  handlers: ["mod", "cell", "Registry", "Class factory", "Cell invocation"],
  cells: ["cells", "namespace", "Binding", "Named stub", "Cell owner"],
  consensus: ["mod", "raft_class", "Raft class", "Command log", "Receipt"],
  rpc: ["mod", "rpc_cell", "Arguments", "RPC dispatch", "Typed result"],
  service: ["service/mod", "service", "API worker", "Binding", "Service owner"],
  limits: [
    "../runtime/policy",
    "validate",
    "Host policy",
    "Admission",
    "Capacity limit",
  ],
  storage: ["mod", "storage", "Cell context", "SQLite", "Output gate"],
  transactions: [
    "storage/transaction",
    "transaction_sync",
    "Read state",
    "Atomic update",
    "Commit or roll back",
  ],
  "cell-storage": [
    "cell_storage",
    "cell_kv",
    "Class opt-in",
    "Local handles",
    "Shared commit",
  ],
  "event-log": [
    "event_log",
    "event_log",
    "Mutation",
    "Append record",
    "Read cursor",
  ],
  filesystem: ["mod", "fs", "Open file", "Write in cell", "Commit files"],
  sql: ["mod", "sql", "SQL binding", "Statement", "Rows and metadata"],
  kv: ["mod", "kv", "Namespace", "Key and value", "Expiry"],
  blob: ["mod", "blob", "Object key", "Upload bytes", "Verified object"],
  background: ["mod", "wait_until", "Request", "Retained work", "Drain"],
  alarms: ["storage/mod", "set_alarm", "Deadline", "Wake", "Receipt"],
  cron: ["cron/types", "no_retry", "Schedule", "Occurrence", "Retry policy"],
  queue: ["mod", "queue", "Producer", "Consumer", "Settlement"],
  "cell-queue": [
    "cell_queue",
    "cell_queue",
    "Enqueue",
    "Lease job",
    "Commit and acknowledge",
  ],
  "cell-workflow": [
    "cell_workflow",
    "cell_workflows",
    "Instance",
    "Transition",
    "Revision check",
  ],
  workflow: ["mod", "workflow", "Instance", "Journaled steps", "Compensation"],
  outbox: [
    "storage/outbox",
    "emit",
    "Source change",
    "Durable intent",
    "Delivery",
  ],
  "event-stream": [
    "event_stream/mod",
    "stream",
    "Typed event",
    "History",
    "Cursor",
  ],
  subscriptions: [
    "event_stream/subscription",
    "subscription",
    "Lease",
    "Inbox and sync",
    "Acknowledge",
  ],
  http: ["service/mod", "fetch", "Request", "Fetch", "Response"],
  events: ["events", "request_signal", "Event", "Abort signal", "Cleanup"],
  streams: ["streams", "http_byte_stream", "Producer", "Byte stream", "Reader"],
  websocket: [
    "websocket",
    "accept_hibernating",
    "Upgrade",
    "Socket owner",
    "Reconnect",
  ],
  sockets: ["sockets/mod", "connect", "Address", "Connection", "Close"],
  assets: ["mod", "assets", "Manifest", "Routing", "Fallback"],
  cache: ["mod", "caches", "Key", "Validation", "Miss"],
  "html-rewriter": [
    "html_rewriter/mod",
    "transform",
    "HTML input",
    "Transform",
    "Output stream",
  ],
  values: ["mod", "encode_rpc", "Owned value", "Codec", "Boundary"],
  loader: ["loader/mod", "load", "Registration", "Worker", "Quota"],
  facets: ["facets", "facets", "Parent", "Child class", "Lifecycle"],
  containers: [
    "containers/mod",
    "container",
    "Provider",
    "Process",
    "Reconciliation",
  ],
  sandbox: [
    "container_bindings",
    "open",
    "Profile",
    "Journal",
    "Provider boundary",
  ],
};
const sourcePath = (file: string) =>
  posix.normalize("crates/cellule/application/" + file + ".rs");
export const signatureFiles = Object.values(signatures).map(([file]) =>
  sourcePath(file),
);

export function signature(id: string) {
  const [file, fn, ...labels] = signatures[id];
  const path = sourcePath(file);
  const source = readFileSync("../../" + path, "utf8");
  const re = new RegExp(
    "^ *pub (?:async )?fn " + fn + "(?=[(<])[^{}]+?(?= *[{])",
    "gm",
  );
  const matches = Array.from(source.matchAll(re));
  if (matches.length === 0)
    throw Error("Missing Rust signature " + fn + " in " + path);
  const match = matches[0];
  const line = source.slice(0, match.index).split("\n").length;
  const fragment = match[0].replace(/^    /gm, "").trimEnd();
  const markdown = [
    "## SDK entry point",
    "Declaration excerpt from [" +
      path.split("/").slice(-2).join("/") +
      "](/source/" +
      path +
      "#L" +
      line +
      ").",
    "```rust\n" + fragment + "\n```",
  ];
  return { labels, markdown };
}
