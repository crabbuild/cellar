// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import { readFileSync } from "node:fs";
import { join } from "node:path";
import { readingFlows } from "../content/reading-flows.ts";
import { repo } from "../lib/model.ts";
import { root, sha, tracked, type Entry } from "./inventory.ts";

// Use the example excerpt when the chart illustrates a code example. Architecture
// and reference records often need a lower-level implementation boundary.
type Reference = [file: string, marker?: string];
const app = "crates/cellule/application/";
const group = "crates/cellule/durability/raft/cell_groups/";
const gate: Reference = [
  "crates/cellule-logic/output_gate.rs",
  "fn durable_reached(",
];
const host: Reference = [
  "crates/cellule-axum/service.rs",
  "pub struct CelluleService",
];
const fs: Reference = [app + "filesystem/mod.rs", "pub struct Filesystem"];
const js: Reference = ["crates/cellule-javascript/runtime/mod.rs"];
const python: Reference = ["crates/cellule-python/runtime/mod.rs"];
const admin: Reference = ["crates/cellule-admin/lib.rs", "pub struct Console"];
const actor: Reference = ["crates/cellule-logic/lib.rs", "pub fn on_event("];
const references: Record<string, Reference> = {
  "": [
    "examples/durable-streams/application.rs",
    "fn confirm(&self, context: &Context, event:",
  ],
  "start/overview": ["crates/cellule-logic/lib.rs", "fn begin_cold_route("],
  "primitives/cell-storage": [
    app + "storage/transaction.rs",
    "pub fn kv(&self) -> cell_storage::Result<cell_storage::Kv>",
  ],
  "primitives/limits": [
    "crates/cellule/runtime/invocation/context/mod.rs",
    "fn charge_subrequest(",
  ],
  "contribute/delivery": [".github/workflows/native-sdk.yml"],
  "design/multi-raft/gossip-discovery": [
    "crates/cellule/durability/raft/discovery/service.rs",
  ],
  architecture: ["crates/cellule-logic/lib.rs", "fn begin_cold_route("],
  "architecture/overview": actor,
  "architecture/multi-raft": [
    "crates/cellule-logic/raft_command.rs",
    "pub fn finish(",
  ],
  "concepts/cells": [
    "examples/bindings/project-rust.json",
    '"name": "COUNTER_ALIAS"',
  ],
  "deploy/packaging": ["crates/cellule/cli/deploy/mod.rs"],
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
  "architecture/routing-flow": ["crates/cellule/actor/mod.rs", "pub fn step("],
  "architecture/recovery-flow": ["crates/cellule/durability/log/mod.rs"],
  "architecture/async-flow": [
    app + "event_stream/subscription.rs",
    "pub async fn ack(&self, context: &Context, receipt:",
  ],
  "architecture/shutdown-flow": ["crates/cellule/node/lifecycle.rs"],
  "architecture/deployment-flow": ["crates/cellule/cli/deploy/mod.rs"],
  "concepts/cellularization": [
    group + "directory/mod.rs",
    "pub async fn lookup(",
  ],
  "build/transactions": [
    "examples/multi-tenant/main.rs",
    "let receipt_key = format!",
  ],
  "deploy/embedding": host,
  "deploy/topology": ["crates/cellule/durability/log/mod.rs"],
  "operate/recovery": ["crates/cellule/durability/log/mod.rs"],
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
    "crates/cellule-logic/raft_command.rs",
    "pub fn verify_receipt(",
  ],
  "operate/runbooks": ["crates/cellule/node/lifecycle.rs"],
  "durability/fleet": gate,
  "durability/bucket": gate,
  design: ["docs/design/README.md"],
  "design/decisions/002-cell-authority-and-proof": gate,
  "design/decisions/003-explicit-host-lifetimes": [
    "crates/cellule/node/lifecycle.rs",
  ],
  "design/decisions/004-embedded-python": python,
  "design/decisions/005-embedded-javascript": js,
  "design/cell-primitives": [app + "storage/mod.rs"],
  "design/containers": [
    "crates/cellule-container/lib.rs",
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
    "crates/cellule-logic/raft_command.rs",
    "pub fn verify_receipt(",
  ],
  "design/multi-raft/cell-groups": [
    group + "read_authority.rs",
    "pub enum CellReadConsistency",
  ],
  "design/multi-raft/fleet-operations": [
    "crates/cellule/fleet/management/raft/nodes.rs",
  ],
  "design/multi-raft/idle-state": [group + "hibernate.rs"],
  "design/multi-raft/primitives": [
    app + "consensus/class.rs",
    "pub enum OperationKind",
  ],
  "design/multi-raft/recovery": [group + "recovery/mod.rs"],
  "design/shared-discovery": [
    "crates/cellule/durability/raft/fleet_catalog/discovery_services.rs",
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
  "reference/crates/cellule-admin": admin,
  "reference/crates/cellule-axum": host,
  "reference/crates/cellule-container": [
    "crates/cellule-container/lib.rs",
    "pub trait ProviderSession",
  ],
  "reference/crates/cellule-container/allocations": [
    app + "sandbox_catalog/mod.rs",
    "pub struct SandboxCatalog",
  ],
  "reference/crates/cellule-container/bindings": [app + "container_bindings.rs"],
  "reference/crates/cellule-container/controller": [
    app + "container_controller/mod.rs",
    "pub struct ExecutionController",
  ],
  "reference/crates/cellule-container/files": [
    "crates/cellule-container/files.rs",
  ],
  "reference/crates/cellule-container/modal": [
    "crates/cellule-container/modal.rs",
  ],
  "reference/crates/cellule-container/streams": [app + "containers/mod.rs"],
  "reference/crates/cellule-container/supervision": [
    app + "container_supervision/mod.rs",
    "pub enum MaintenanceAction",
  ],
  "reference/crates/cellule-egress": ["crates/cellule-egress/transport.rs"],
  "reference/crates/cellule-javascript": js,
  "reference/crates/cellule-logic": actor,
  "reference/crates/cellule-ltx": [
    "crates/cellule-ltx/src/wal.rs",
    "pub struct WalReader",
  ],
  "reference/crates/cellule-native": [
    "crates/cellule-native/cell_id.rs",
    "pub struct Namespace",
  ],
  "reference/crates/cellule-python": python,
  "reference/crates/cellule-python/runtime": python,
  "reference/crates/cellule": ["crates/cellule/lib.rs"],
  "reference/crates/cellule/application/blob": [
    app + "blob/mod.rs",
    "pub struct Multipart",
  ],
  "reference/crates/cellule/application/filesystem": fs,
  "reference/tools/cellule-recovery-tests": [
    "tools/cellule-recovery-tests/tests/native_raft_archive.rs",
  ],
  "reference/tools/cellule-rpc-codegen": ["tools/cellule-rpc-codegen/main.rs"],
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
    "packages/cellule-cloudflare/activation.js",
    "export function activateDurableObject(",
  ],
  "languages/previews": ["tools/sandbox/compat/fixtures/sandbox-preview.mjs"],
};

// Multi-topic pages need different source anchors for different drawings.
const byImage: Record<string, Reference> = {
  "actor-loop": actor,
  recovery: ["crates/cellule-logic/lib.rs", "fn begin_cold_route("],
  components: ["crates/cellule/actor/mod.rs", "pub fn step("],
  "raft-command": ["crates/cellule-logic/raft_command.rs", "pub fn finish("],
  "docs-diagrams-management-requests.svg": admin,
  "docs-diagrams-decision-loop.svg": actor,
  "docs-diagrams-event-delivery.svg": [
    app + "event_stream/subscription.rs",
    "pub async fn ack(&self, context: &Context, receipt:",
  ],
  "docs-diagrams-fleet-topology.svg": ["crates/cellule/fleet/ownership.rs"],
  "docs-diagrams-workspace-crates.svg": ["Cargo.toml"],
  "docs-diagrams-write-flow.svg": gate,
  "docs-diagrams-deployment-flow.svg": ["crates/cellule/cli/deploy/mod.rs"],
  "docs-diagrams-async-flow.svg": [
    app + "event_stream/subscription.rs",
    "pub async fn ack(&self, context: &Context, receipt:",
  ],
  "docs-design-multi-raft-diagrams-cell-group-write-path.svg": [
    "crates/cellule-logic/raft_command.rs",
    "pub fn finish(",
  ],
  "docs-design-multi-raft-diagrams-cell-group-architecture.svg": [
    group + "directory/mod.rs",
    "pub async fn lookup(",
  ],
  "docs-design-multi-raft-diagrams-cell-group-rationale.svg": [
    group + "apply/mod.rs",
  ],
  "docs-diagrams-native-primitives.svg": ["crates/cellule-native/lib.rs"],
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
    /^reference\/crates\/cellule-container\/(cloudflare|daytona|e2b|runloop|unkernel|vercel)$/,
  );
  if (provider) source = ["crates/cellule-container/" + provider[1] + "/mod.rs"];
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
