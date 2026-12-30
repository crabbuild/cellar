// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { readFileSync, existsSync } from "node:fs";
import { excerpts, type Excerpt } from "../content/excerpts.ts";
import { languages } from "../content/languages.ts";
import { primitives } from "../content/primitives.ts";
import { repo, type Item } from "../lib/model.ts";

type Excerpts = Record<string, Excerpt>;
const counter: Excerpts = {
  Handler: "count",
  Routing: "route",
  Start: "start",
};
const bindings: Excerpts = {
  Rust: "aliases",
  Python: "pyRoute",
  TypeScript: "tsRoute",
};
const adapters: Excerpts = {
  Rust: "rustUpdate",
  Python: "pyUpdate",
  TypeScript: "tsUpdate",
  JavaScript: "jsUpdate",
};
const raft: Excerpts = {
  Command: "increment",
  Query: "query",
  Placement: "namespace",
  Enrollment: "enroll",
};
const events: Excerpts = {
  Schema: "schema",
  Emit: "order",
  Consume: "inbox",
  Acknowledge: "ack",
};
const ops: Excerpts = {
  Limits: "limits",
  Deadlines: "proof",
  Shutdown: "shutdown",
};
const fleet: Excerpts = { Proof: "sources", Fencing: "gate", Drill: "launch" };
const storage: Excerpts = { Transaction: "receipt", Isolation: "identity" };
const primitive: Record<string, Excerpts> = {
  handlers: { Register: "register", Invoke: "handler" },
  cells: bindings,
  consensus: raft,
  rpc: { Call: "rpc", Handler: "counter" },
  service: { Forward: "service", Route: "route" },
  limits: ops,
  storage: { Update: "count", Receipt: "receipt" },
  transactions: storage,
  "cell-storage": { Rollback: "localStores", Revision: "revision" },
  "event-log": { Append: "log" },
  filesystem: { Append: "file", Rollback: "localStores" },
  sql: { Guestbook: "sql" },
  kv: { List: "kv", Batch: "coverage" },
  blob: { Upload: "blob" },
  background: { Retain: "background", Shutdown: "shutdown" },
  alarms: { Schedule: "alarm", Handle: "wake" },
  cron: { Trigger: "cron", Deduplicate: "counter" },
  queue: { Send: "send", Consume: "consume", Deduplicate: "counter" },
  "cell-queue": { Enqueue: "queueJob" },
  "cell-workflow": { Transition: "revision", Rollback: "localStores" },
  workflow: { Step: "workflow" },
  outbox: { Publish: "order", Inbox: "inbox", Alternative: "outbox" },
  "event-stream": events,
  subscriptions: { Fetch: "subscription", Apply: "inbox", Acknowledge: "ack" },
  http: { Handler: "http", Body: "body" },
  events: { Disconnect: "abort", Lifetime: "background" },
  streams: { SSE: "stream", Echo: "body" },
  websocket: { Upgrade: "socket", Message: "message", Client: "client" },
  sockets: { Connect: "tcp" },
  assets: { Fetch: "asset" },
  cache: { Contract: "cache" },
  "html-rewriter": { Transform: "rewrite" },
  values: { Codecs: "values", HTTP: "web" },
  loader: { Load: "loader", Startup: "facet" },
  facets: { Child: "facet", Worker: "loader" },
  containers: { Startup: "container", Process: "exec" },
  sandbox: { Journal: "sandbox", Gateway: "gateway" },
};
export function primitiveSource(id: string, sha: string) {
  const [label, key] = Object.entries(primitive[id])[0];
  return readExcerpt(key, label, sha).code;
}
const examples: Record<string, Excerpts> = {
  "native-counter": counter,
  bindings,
  hello: primitive.http,
  counter: { Cell: "counter", RPC: "rpc" },
  router: { Forward: "router", Dispatch: "rpc" },
  "axum-counter": { Extract: "axum" },
  "multi-tenant": storage,
  "team-services": primitive.service,
  repository: { Transaction: "repository", History: "activity" },
  vectordb: { Index: "vector" },
  webapi: { Request: "web", Codecs: "values" },
  body: { Stream: "body" },
  "static-assets": primitive.assets,
  streaming: primitive.streams,
  "native-websocket": { Connect: "outbound" },
  wsecho: primitive.websocket,
  wsclient: { Client: "client", Server: "socket" },
  async: primitive.background,
  alarm: primitive.alarms,
  queues: primitive.queue,
  "transactional-outbox": { Schedule: "outbox", Sink: "counter" },
  "durable-streams": events,
  python: { Replay: "pythonReceipt", Update: "pyUpdate" },
  "python-fastapi": { Dependency: "fastapi" },
  javascript: { Counter: "javascript" },
  node: { Counter: "node" },
  "durable-agent": { Schedule: "agent" },
  "filesystem-agent": { Session: "fsAgent" },
  "pi-agent": { Route: "pi" },
  "python-agent": { Validate: "pyAgent" },
  "vercel-agent": { Forward: "vercel" },
  container: primitive.containers,
  "native-container": primitive.containers,
  "cloudflare-counter": { Forward: "cloud" },
  "cloudflare-sandbox-gateway": { Gateway: "gateway" },
  "modal-sandbox-gateway": { Decode: "modal" },
  "embedded-node": { Executors: "executors", ...ops },
  "ec2-counter": { Peer: "ec2Peer", Command: "increment" },
  "native-unkernel": { Request: "linuxJob" },
  "distributed-fleet": { Harness: "launch", Gate: "gate" },
  fleetcare: { Identity: "fleetcare", HTML: "rewrite", TCP: "tcp" },
  "raft-counter": raft,
  "raft-effects": { Histories: "effects" },
  "primitive-coverage": { Batch: "coverage" },
  "primitive-guest-storage": { Fixture: "guest" },
};
const guides: Record<string, Excerpts> = {
  "reference/cli": { Package: "buildCounter", Factory: "host" },
  "reference/crates/cellule-guest": {
    Limits: "guestLimits",
    Python: "pyUpdate",
    TypeScript: "tsUpdate",
  },
  "reference/crates/cellule-logic": {
    Events: "events",
    Authorization: "ownerCheck",
  },
  "reference/crates/cellule-ltx/reference/ltx-format": {
    Header: "ltxHeader",
    Snapshot: "ltxSnapshot",
  },
  "reference/crates/cellule-ltx": {
    Snapshot: "ltxSnapshot",
    Replication: "replicationLog",
  },
  "reference/crates/cellule-container/resource-governor": {
    Limits: "allocation",
  },
  "reference/crates/cellule-container": {
    Capabilities: "capabilities",
    Startup: "container",
  },
  "reference/crates/cellule-container/bindings": {
    Startup: "container",
    Process: "exec",
  },
  "reference/crates/cellule-container/unkernel": {
    Limits: "allocation",
    Request: "linuxJob",
  },
  "reference/crates/cellule/application": {
    Handler: "handler",
    Storage: "receipt",
    Alarm: "alarm",
  },
  "reference/crates/cellule/application/blob": { Upload: "blob" },
  "reference/crates/cellule/application/filesystem": {
    Append: "file",
    Rollback: "localStores",
  },
  "reference/crates/cellule-native": { Values: "values", HTTP: "web" },
  "reference/crates/cellule-python": { Counter: "pyUpdate", Routing: "pyRoute" },
  "reference/crates/cellule-javascript": { V8: "javascript", Node: "node" },
  "reference/crates/cellule-axum": { Extract: "axum" },
  "reference/crates/cellule-admin": { Operation: "consoleOperation" },
  "reference/crates/cellule": { Host: "host", Handler: "handler" },
  "reference/tools/multi-raft": {
    Command: "increment",
    Receipt: "testReceipt",
  },
  "reference/tools/multi-raft/release": {
    Proof: "commandPermit",
    Receipt: "testReceipt",
  },
  "reference/tools/perf/javascript": { V8: "javascript", Node: "node" },
  "reference/tools/python": { Handler: "pythonCounter" },
  "operate/console": { Route: "fleetPath", Operation: "consoleOperation" },
  "contribute/delivery": { Shutdown: "shutdown", Evidence: "testReceipt" },
  "contribute/templates/application-brief": {
    Identity: "identity",
    Transaction: "receipt",
  },
  "contribute/templates/service-contract": {
    Receipt: "receipt",
    Replay: "pythonReceipt",
  },
  "contribute/templates/release-checklist": {
    Package: "buildCounter",
    Evidence: "testReceipt",
  },
  "contribute/templates/incident-record": {
    Operation: "consoleOperation",
    Shutdown: "shutdown",
  },
  design: { Authority: "ownerCheck", Proof: "gate" },
  "design/decisions": { Factory: "host", Lifecycle: "shutdown" },
  "design/decisions/002-cell-authority-and-proof": {
    Authority: "ownerCheck",
    Proof: "gate",
  },
  "design/decisions/003-explicit-host-lifetimes": {
    Executors: "executors",
    Shutdown: "shutdown",
  },
  "design/decisions/004-embedded-python": {
    Invocation: "pythonCounter",
    Storage: "pyUpdate",
  },
  "design/decisions/005-embedded-javascript": {
    Counter: "javascript",
    Limits: "guestLimits",
  },
  "design/cloud-deployment": { Package: "buildCounter" },
  "design/containers": { Provider: "provider", Startup: "container" },
  "design/management-console": {
    Route: "fleetPath",
    Operation: "consoleOperation",
  },
  "design/multi-raft/fleet-control": { Snapshot: "snapshot" },
  "design/multi-raft/fleet-operations": {
    Snapshot: "snapshot",
    Inventory: "inventory",
  },
  "design/multi-raft/idle-state": { Version: "cellVersion" },
  "reference/crates/cellule-container/compatibility": {
    Capabilities: "capabilities",
    Provider: "provider",
  },
  "reference/crates/cellule-container/providers": {
    Provider: "provider",
    Capabilities: "capabilities",
  },
  "reference/crates/cellule-container/docker": { Options: "docker" },
  "reference/crates/cellule-container/protocol": {
    Names: "operations",
    Capabilities: "capabilities",
  },
  "reference/crates/cellule/application/consensus/group-protocol": {
    Command: "groupCommand",
  },
  "reference/crates/cellule/durability/raft": {
    Release: "stronger",
    Verify: "verify",
  },
  "reference/crates/cellule/durability/raft/archive/retention": {
    Validate: "descriptor",
  },
  "reference/crates/cellule/durability/raft/catalog-inventory": {
    Inventory: "inventory",
    Import: "importStatus",
  },
  "reference/crates/cellule/durability/raft/cell-groups": {
    Group: "groupCommand",
    Enroll: "enroll",
  },
  "reference/crates/cellule/durability/raft/fleet-catalog": {
    Snapshot: "snapshot",
    Declare: "declare",
  },
  "reference/crates/cellule/durability/raft/fleet-catalog/imports": {
    Progress: "importStatus",
    Inventory: "inventory",
  },
  "reference/crates/cellule/durability/raft/fleet-catalog/namespaces": {
    Declare: "declare",
    Snapshot: "snapshot",
  },
  "": { Handler: "count", Route: "route", Start: "start" },
  start: counter,
  "start/quickstart": { Start: "start", Route: "route", Handler: "handler" },
  "start/overview": counter,
  architecture: { Route: "route", Write: "count", Proof: "gate" },
  "architecture/overview": {
    Decision: "events",
    Effect: "gate",
    Shutdown: "shutdown",
  },
  "architecture/multi-raft": raft,
  "architecture/routing-flow": bindings,
  "architecture/write-flow": {
    Commit: "receipt",
    Proof: "gate",
    Deadline: "proof",
  },
  "architecture/recovery-flow": fleet,
  "architecture/deployment-flow": {
    Register: "register",
    Executors: "executors",
  },
  "architecture/async-flow": primitive.queue,
  "architecture/shutdown-flow": { Report: "shutdown", Pending: "background" },
  concepts: bindings,
  "concepts/cellularization": bindings,
  "concepts/cells": bindings,
  "concepts/modeling": { Identity: "identity", Receipt: "receipt" },
  "concepts/lifetimes": primitive.background,
  primitives: adapters,
  build: storage,
  "build/transactions": storage,
  "build/calls": primitive.rpc,
  "build/background-work": {
    Delay: "alarm",
    Schedule: "cron",
    Queue: "send",
    Workflow: "workflow",
  },
  "build/integrations": {
    Service: "service",
    Storage: "sql",
    Blob: "blob",
    TCP: "tcp",
  },
  "build/event-delivery": events,
  "build/streaming": { SSE: "stream", WebSocket: "socket", Client: "client" },
  languages: adapters,
  "languages/rust": {
    Counter: "rustCounter",
    Cell: "handler",
    Register: "host",
    Axum: "axum",
  },
  "languages/python": {
    Counter: "pythonCounter",
    Update: "pyUpdate",
    Retry: "pythonReceipt",
    FastAPI: "fastapi",
  },
  "languages/javascript": {
    Counter: "jsUpdate",
    V8: "javascript",
    Node: "node",
    Routing: "jsRoute",
  },
  "languages/typescript": {
    Routing: "tsRoute",
    Storage: "tsUpdate",
    Counter: "typedCounter",
  },
  durability: { Ordinary: "sources", Raft: "stronger" },
  "durability/local": counter,
  "durability/bucket": { Ownership: "gate", Timeout: "proof" },
  "durability/fleet": fleet,
  "durability/quorum": {
    Request: "command",
    Options: "options",
    Release: "stronger",
    Assert: "testReceipt",
  },
  "durability/s3": { Release: "stronger", Retry: "verify", Options: "options" },
  examples: { Request: "http", State: "count", Queue: "consume" },
  deploy: examples["embedded-node"],
  "deploy/first-deployment": { Host: "host", Verify: "shutdown" },
  "deploy/embedding": examples["embedded-node"],
  "deploy/packaging": { Assets: "asset", Register: "host" },
  "deploy/topology": fleet,
  "deploy/security": { Tenant: "identity", Bindings: "aliases" },
  operate: ops,
  "operate/runbooks": { Shutdown: "shutdown", Troubleshoot: "proof" },
  "operate/observability": { Deadline: "proof", Drain: "shutdown" },
  "operate/capacity": ops,
  "operate/recovery": { Fencing: "gate", Restart: "verify", Harness: "launch" },
  "operate/readiness": {
    Drain: "shutdown",
    Receipt: "testReceipt",
    Recovery: "verify",
  },
  "operate/testing": { Rollback: "localStores", Restart: "verify" },
  reference: { Register: "host", Routing: "route" },
  contribute: storage,
  "reference/glossary": { Proof: "sources", Receipt: "receipt" },
  "reference/sdk": {
    Registry: "register",
    Storage: "count",
    Service: "service",
  },
  "reference/configuration": ops,
  "design/fleet-durability": fleet,
  "design/event-delivery": events,
  "design/http-hosting": { Router: "axum", Handler: "handler" },
  "design/cell-primitives": {
    Transaction: "receipt",
    Alarm: "alarm",
    Queue: "queueJob",
  },
  "design/filesystem": primitive.filesystem,
  "design/multi-raft/primitives": {
    Alarm: "wake",
    Inbox: "inbox",
    Queue: "queueJob",
  },
  "design/multi-raft/recovery": { Enrollment: "enroll", Receipt: "verify" },
  "design/typed-rpc": { Call: "rpc", Handler: "counter" },
  "design/language-runtimes": adapters,
  "design/decisions/001-native-applications": {
    Register: "host",
    Handler: "handler",
  },
  "design/multi-raft": {
    ...raft,
    Consistency: "readOptions",
  },
  "design/multi-raft/cell-groups": {
    Placement: "namespace",
    Enrollment: "enroll",
    Queries: "query",
  },
};
const projectByPrimitive = new Map(
  Object.values(primitives)
    .flat()
    .map(([id, , , example]) => [id, example]),
);
const projects: Record<string, string> = {
  reference: "native-counter",
  "start/overview": "native-counter",
  "start/quickstart": "native-counter",
  "concepts/cellularization": "bindings",
  "concepts/cells": "bindings",
  "deploy/first-deployment": "native-counter",
  "deploy/packaging": "native-counter",
  "languages/rust": "native-counter",
  "languages/python": "python",
  "languages/javascript": "javascript",
  "durability/local": "native-counter",
};
const language: Record<string, string> = {
  rs: "rust",
  ts: "ts",
  py: "python",
  mjs: "js",
  js: "js",
  md: "bash",
  json: "json",
};
function panel(
  label: string,
  path: string,
  code: string,
  caption: string,
  sha: string,
  lines = "",
) {
  return {
    label,
    path,
    code,
    caption,
    link: repo + "/blob/" + sha + "/" + path + lines,
    language: language[path.split(".").pop()!],
  };
}

export function readExcerpt(id: Excerpt, label: string, sha: string) {
  return sourcePanel(label, excerpts[id], sha);
}

export function sourcePanel(
  label: string,
  [path, first, last, caption]: readonly [string, string, string, string],
  sha: string,
) {
  const source = "\n" + readFileSync("../../" + path, "utf8") + "\n";
  const begin = source.indexOf("\n" + first + "\n");
  const end = source.indexOf("\n" + last + "\n", begin);
  if (
    begin < 0 ||
    end < begin ||
    source.lastIndexOf("\n" + first + "\n") !== begin
  )
    throw Error("Review source markers for " + label + " in " + path);
  const lines = source.slice(begin + 1, end + last.length + 1).split("\n");
  const n = source.slice(0, begin).split("\n").length;
  const indent = Math.min(
    ...lines.filter((l) => l.trim()).map((l) => l.search(/\S/)),
  );
  return panel(
    label,
    path,
    lines.map((l) => l.slice(indent)).join("\n"),
    caption,
    sha,
    "#L" + n + "-L" + (n + lines.length - 1),
  );
}
export function projectPanel(path: string, sha: string) {
  const code = readFileSync("../../" + path, "utf8").trim();
  JSON.parse(code);
  return panel(
    "Config",
    path,
    code,
    "Checked-in project for " +
      path.split("/")[1] +
      ". Resolve paths from the directory containing this file.",
    sha,
  );
}

export function panels({ slug, section }: Item, sha: string) {
  const name = slug.split("/")[1];
  const selection =
    guides[slug] ??
    (section === "primitives"
      ? primitive[name]
      : section === "examples"
        ? (examples[name] ?? primitive[name])
        : undefined);
  if (!selection) {
    if (section === "primitives" || section === "examples")
      throw Error("Add a code example to " + slug);
    return [];
  }
  const result = Object.entries(selection).map(([label, id]) =>
    readExcerpt(id, label, sha),
  );
  const project =
    projects[slug] ??
    (section === "examples"
      ? name
      : section === "primitives"
        ? projectByPrimitive.get(name)
        : undefined);
  if (
    project &&
    !(
      section === "primitives" &&
      [
        "cache",
        "html-rewriter",
        "events",
        "sockets",
        "event-log",
        "cell-storage",
        "cell-workflow",
      ].includes(name)
    )
  ) {
    const path =
      "examples/" +
      project +
      (["streaming", "bindings"].includes(project)
        ? "/project-rust.json"
        : "/project.json");
    if (existsSync("../../" + path)) result.push(projectPanel(path, sha));
  }
  // Append to keep existing example and project-file bookmarks stable.
  if (
    [
      "",
      "start/overview",
      "start/quickstart",
      "examples/native-counter",
      "primitives/storage",
    ].includes(slug)
  ) {
    result.push(
      readExcerpt("pyUpdate", "Python", sha),
      readExcerpt("tsUpdate", "TypeScript", sha),
      readExcerpt("jsUpdate", "JavaScript", sha),
    );
  }
  if (selection === bindings)
    result.push(readExcerpt("jsRoute", "JavaScript", sha));
  if (slug === "examples/bindings" || slug === "primitives/cells") {
    const prefix = slug === "examples/bindings" ? "cart" : "routeCart";
    for (const { name } of languages)
      result.push(readExcerpt(`${prefix}${name}`, "Cart · " + name, sha));
  }
  if (selection === primitive.streams || slug === "build/streaming") {
    result.push(
      readExcerpt("pyStream", "Python SSE", sha),
      readExcerpt("tsStream", "TypeScript SSE", sha),
      readExcerpt("jsStream", "JavaScript SSE", sha),
    );
  }
  if (
    selection === primitive.websocket ||
    slug === "build/streaming" ||
    slug === "examples/streaming"
  ) {
    result.push(
      readExcerpt("pySocket", "Python WebSocket", sha),
      readExcerpt("tsSocket", "TypeScript WebSocket", sha),
      readExcerpt("jsSocket", "JavaScript WebSocket", sha),
    );
  }
  return result;
}
