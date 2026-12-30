// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { readingFlows } from "../content/reading-flows.ts";
import { repo } from "../lib/model.ts";
import { root, sha, tracked, type Entry } from "./inventory.ts";

// Use the example excerpt when the chart illustrates a code example. Architecture
// and reference records often need a lower-level implementation boundary.
type Reference = [file: string, marker?: string];
const app = "crates/cellar/application/";
const group = "crates/cellar/durability/raft/cell_groups/";
const gate: Reference = [
  "crates/cellar-logic/output_gate.rs",
  "fn durable_reached(",
];
const host: Reference = [
  "crates/cellar-axum/service.rs",
  "pub struct CellarService",
];
const fs: Reference = [app + "filesystem/mod.rs", "pub struct Filesystem"];
const js: Reference = ["crates/cellar-javascript/runtime/mod.rs"];
const python: Reference = ["crates/cellar-python/runtime/mod.rs"];
const admin: Reference = ["crates/cellar-admin/lib.rs", "pub struct Console"];
const actor: Reference = ["crates/cellar-logic/lib.rs", "pub fn on_event("];
const references: Record<string, Reference> = {
  "": [
    "examples/durable-streams/application.rs",
    "fn confirm(&self, context: &Context, event:",
  ],
  "start/overview": ["crates/cellar-logic/lib.rs", "fn begin_cold_route("],
  "primitives/cell-storage": [
    app + "storage/transaction.rs",
    "pub fn kv(&self) -> cell_storage::Result<cell_storage::Kv>",
  ],
  "primitives/limits": [
    "crates/cellar/runtime/invocation/context/mod.rs",
    "fn charge_subrequest(",
  ],
  "contribute/delivery": [".github/workflows/native-sdk.yml"],
  "design/multi-raft/gossip-discovery": [
    "crates/cellar/durability/raft/discovery/service.rs",
  ],
  architecture: ["crates/cellar-logic/lib.rs", "fn begin_cold_route("],
  "architecture/overview": actor,
  "architecture/multi-raft": [
    "crates/cellar-logic/raft_command.rs",
    "pub fn finish(",
  ],
  "concepts/cells": [
    "examples/bindings/project-rust.json",
    '"name": "COUNTER_ALIAS"',
  ],
  "deploy/packaging": ["crates/cellar/cli/deploy/mod.rs"],
  "examples/durable-streams": [
    "examples/durable-streams/application.rs",
    'if !tx.inbox("order-projection-v1")',
  ],
  "examples/durable-agent": [
    "examples/durable-agent/main.rs",
    'match job["stage"].as_str()',
  ],
  "examples/raft-counter": [
    "examples/raft-counter/main.rs",
    "groups: vec![RaftGroupAssignment",
  ],
  "primitives/workflow": [
    "examples/workflow/main.rs",
    'step.sleep("delivery-delay"',
  ],
  "examples/workflow": [
    "examples/workflow/main.rs",
    'step.sleep("delivery-delay"',
  ],
  "primitives/containers": [
    "examples/native-container/main.rs",
    ".wait_ready(",
  ],
  "examples/native-container": [
    "examples/native-container/main.rs",
    ".wait_ready(",
  ],
  "architecture/write-flow": gate,
  "architecture/routing-flow": ["crates/cellar/actor/mod.rs", "pub fn step("],
  "architecture/recovery-flow": ["crates/cellar/durability/log/mod.rs"],
  "architecture/async-flow": [
    app + "event_stream/subscription.rs",
    "pub async fn ack(&self, context: &Context, receipt:",
  ],
  "architecture/shutdown-flow": ["crates/cellar/node/lifecycle.rs"],
  "architecture/deployment-flow": ["crates/cellar/cli/deploy/mod.rs"],
  "concepts/cellularization": [
    group + "directory/mod.rs",
    "pub async fn lookup(",
  ],
  "build/transactions": [
    "examples/multi-tenant/main.rs",
    "let receipt_key = format!",
  ],
  "deploy/embedding": host,
  "deploy/topology": ["crates/cellar/durability/log/mod.rs"],
  "operate/recovery": ["crates/cellar/durability/log/mod.rs"],
  "operate/console": admin,
  "examples/raft-effects": [
    "examples/raft-effects/main.rs",
    "let retried=write(",
  ],
  "examples/transactional-outbox": [
    "examples/transactional-outbox/main.rs",
    "// Re-arm before egress",
  ],
  "build/event-delivery": [
    "examples/durable-streams/application.rs",
    'if !tx.inbox("order-projection-v1")',
  ],
  "primitives/consensus": [
    "crates/cellar-logic/raft_command.rs",
    "pub fn verify_receipt(",
  ],
  "operate/runbooks": ["crates/cellar/node/lifecycle.rs"],
  "durability/fleet": gate,
  "durability/bucket": gate,
  design: ["docs/design/README.md"],
  "design/decisions/002-cell-authority-and-proof": gate,
  "design/decisions/003-explicit-host-lifetimes": [
    "crates/cellar/node/lifecycle.rs",
  ],
  "design/decisions/004-embedded-python": python,
  "design/decisions/005-embedded-javascript": js,
  "design/cell-primitives": [app + "storage/mod.rs"],
  "design/containers": [
    "crates/cellar-container/lib.rs",
    "pub trait ProviderSession",
  ],
  "design/event-delivery": [
    app + "event_stream/subscription.rs",
    "pub async fn ack(&self, context: &Context, receipt:",
  ],
  "design/filesystem": fs,
  "design/fleet-durability": gate,
  "design/http-hosting": host,
  "design/language-runtimes": js,
  "design/management-console": admin,
  "design/multi-raft": [
    "crates/cellar-logic/raft_command.rs",
    "pub fn verify_receipt(",
  ],
  "design/multi-raft/cell-groups": [
    group + "read_authority.rs",
    "pub enum CellReadConsistency",
  ],
  "design/multi-raft/fleet-operations": [
    "crates/cellar/fleet/management/raft/nodes.rs",
  ],
  "design/multi-raft/idle-state": [group + "hibernate.rs"],
  "design/multi-raft/primitives": [
    app + "consensus/class.rs",
    "pub enum OperationKind",
  ],
  "design/multi-raft/recovery": [group + "recovery/mod.rs"],
  "design/shared-discovery": [
    "crates/cellar/durability/raft/fleet_catalog/discovery_services.rs",
    "pub async fn resolve_service(",
  ],
  "design/typed-rpc": [app + "rpc/client.rs", "pub fn call<Request, Response>"],
  "examples/axum-counter": host,
  "examples/bindings": [
    "examples/bindings/project-rust.json",
    '"name": "COUNTER_ALIAS"',
  ],
  "primitives/cells": [
    "examples/bindings/project-rust.json",
    '"name": "COUNTER_ALIAS"',
  ],
  "primitives/outbox": [
    "examples/durable-streams/application.rs",
    'if !tx.inbox("order-projection-v1")',
  ],
  "primitives/subscriptions": [
    app + "event_stream/subscription.rs",
    "pub async fn ack(&self, context: &Context, receipt:",
  ],
  "primitives/queue": ["examples/queues/main.rs", "message.ack()?"],
  "examples/queues": ["examples/queues/project.json", '"max_retries": 2'],
  "primitives/alarms": ["examples/alarm/main.rs", 'if tx.get_json("done")'],
  "primitives/transactions": [
    "examples/multi-tenant/main.rs",
    "let receipt_key = format!",
  ],
  "primitives/streams": [
    "examples/streaming/main.rs",
    "context.wait_until_byte_stream(",
  ],
  "reference/crates/cellar-admin": admin,
  "reference/crates/cellar-axum": host,
  "reference/crates/cellar-container": [
    "crates/cellar-container/lib.rs",
    "pub trait ProviderSession",
  ],
  "reference/crates/cellar-container/allocations": [
    app + "sandbox_catalog/mod.rs",
    "pub struct SandboxCatalog",
  ],
  "reference/crates/cellar-container/bindings": [app + "container_bindings.rs"],
  "reference/crates/cellar-container/controller": [
    app + "container_controller/mod.rs",
    "pub struct ExecutionController",
  ],
  "reference/crates/cellar-container/files": [
    "crates/cellar-container/files.rs",
  ],
  "reference/crates/cellar-container/modal": [
    "crates/cellar-container/modal.rs",
  ],
  "reference/crates/cellar-container/streams": [app + "containers/mod.rs"],
  "reference/crates/cellar-container/supervision": [
    app + "container_supervision/mod.rs",
    "pub enum MaintenanceAction",
  ],
  "reference/crates/cellar-egress": ["crates/cellar-egress/transport.rs"],
  "reference/crates/cellar-javascript": js,
  "reference/crates/cellar-logic": actor,
  "reference/crates/cellar-ltx": [
    "crates/cellar-ltx/src/wal.rs",
    "pub struct WalReader",
  ],
  "reference/crates/cellar-native": [
    "crates/cellar-native/cell_id.rs",
    "pub struct Namespace",
  ],
  "reference/crates/cellar-python": python,
  "reference/crates/cellar-python/runtime": python,
  "reference/crates/cellar": ["crates/cellar/lib.rs"],
  "reference/crates/cellar/application/blob": [
    app + "blob/mod.rs",
    "pub struct Multipart",
  ],
  "reference/crates/cellar/application/filesystem": fs,
  "reference/tools/cellar-recovery-tests": [
    "tools/cellar-recovery-tests/tests/native_raft_archive.rs",
  ],
  "reference/tools/cellar-rpc-codegen": ["tools/cellar-rpc-codegen/main.rs"],
  "reference/tools/javascript": ["tools/javascript/build.mjs"],
  "reference/tools/perf/cloudflare": ["tools/perf/cloudflare/peer.mjs"],
  "reference/tools/qualification/providers": [
    "tools/qualification/provider_contract.rs",
  ],
  "reference/tools/qualification/workerd": [
    "tools/qualification/workerd/runner.mjs",
  ],
  "reference/tools/rpc": ["tools/rpc/host/dispatch.rs"],
  "reference/tools/sandbox/cloudflare-v1": [
    "tools/sandbox/cloudflare-v1/fixture.mjs",
  ],
  "reference/tools/sandbox/compat": ["tools/sandbox/compat/inventory.mjs"],
  "reference/tools/sandbox/egress": ["tools/sandbox/egress/qualify.py"],
  "languages/cloudflare": [
    "packages/cellar-cloudflare/activation.js",
    "export function activateDurableObject(",
  ],
  "languages/previews": ["tools/sandbox/compat/fixtures/sandbox-preview.mjs"],
};

// Multi-topic pages need different source anchors for different drawings.
const byImage: Record<string, Reference> = {
  "actor-loop": actor,
  recovery: ["crates/cellar-logic/lib.rs", "fn begin_cold_route("],
  components: ["crates/cellar/actor/mod.rs", "pub fn step("],
  "raft-command": ["crates/cellar-logic/raft_command.rs", "pub fn finish("],
  "docs-diagrams-management-requests.svg": admin,
  "docs-diagrams-decision-loop.svg": actor,
  "docs-diagrams-event-delivery.svg": [
    app + "event_stream/subscription.rs",
    "pub async fn ack(&self, context: &Context, receipt:",
  ],
  "docs-diagrams-fleet-topology.svg": ["crates/cellar/fleet/ownership.rs"],
  "docs-diagrams-workspace-crates.svg": ["Cargo.toml"],
  "docs-diagrams-write-flow.svg": gate,
  "docs-diagrams-deployment-flow.svg": ["crates/cellar/cli/deploy/mod.rs"],
  "docs-diagrams-async-flow.svg": [
    app + "event_stream/subscription.rs",
    "pub async fn ack(&self, context: &Context, receipt:",
  ],
  "docs-design-multi-raft-diagrams-cell-group-write-path.svg": [
    "crates/cellar-logic/raft_command.rs",
    "pub fn finish(",
  ],
  "docs-design-multi-raft-diagrams-cell-group-architecture.svg": [
    group + "directory/mod.rs",
    "pub async fn lookup(",
  ],
  "docs-design-multi-raft-diagrams-cell-group-rationale.svg": [
    group + "apply/mod.rs",
  ],
  "docs-diagrams-native-primitives.svg": ["crates/cellar-native/lib.rs"],
  "diagram-cells.svg": [
    "examples/bindings/project-rust.json",
    '"name": "COUNTER_ALIAS"',
  ],
};
// Only references with a line marker read the contents of the linked file.
export const diagramFiles = [
  ...Object.values(references),
  ...Object.values(byImage),
].flatMap(([path, marker]) => (marker ? [path] : []));

export type DiagramReference = { link: string; label: string };
export function referenceFor(
  e: Entry,
  panels: { path: string; link: string }[],
  image?: string,
): DiagramReference | undefined {
  const proposed = /^Status: \*\*Proposed\*\*/m.test(e.md);
  let source: Reference | undefined =
    byImage[image?.split("/").pop() ?? ""] ?? references[e.slug];
  if (
    (proposed || (readingFlows[e.slug] && e.section !== "examples")) &&
    e.source
  )
    source = [e.source];
  const provider = e.slug.match(
    /^reference\/crates\/cellar-container\/(cloudflare|daytona|e2b|runloop|unkernel|vercel)$/,
  );
  if (provider) source = ["crates/cellar-container/" + provider[1] + "/mod.rs"];
  if (!source) {
    const panel = panels.find((p) => !p.path.endsWith(".md")) ?? panels[0];
    if (!panel) return;
    source = [panel.path];
  }
  const [path, marker] = source;
  if (!tracked.has(path)) throw Error("Untracked diagram source " + path);

  let link =
    panels.find((p) => p.path === path)?.link ??
    repo + "/blob/" + sha + "/" + path;
  if (marker) {
    const lines = readFileSync(join(root, path), "utf8").split("\n");
    const matches = lines.flatMap((line, i) =>
      line.includes(marker) ? [i + 1] : [],
    );
    if (matches.length !== 1)
      throw Error(
        "Review diagram source for " + e.slug + " · " + marker + " in " + path,
      );
    link = repo + "/blob/" + sha + "/" + path + "#L" + matches[0];
  }
  const short = path.split("/").slice(-2).join("/");
  return {
    link,
    label: proposed ? "Proposal" : path.endsWith(".md") ? "Reference" : short,
  };
}
