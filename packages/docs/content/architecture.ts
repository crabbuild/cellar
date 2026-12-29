// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
// A compact web drawing sits alongside each repository illustration. Each
// tuple is an independent path. Do not imply ordering between alternatives.
export type Path = [string, string, string];
export type Drawing = { columns: Path; paths: Path[] };
export const architecture: Record<string, Drawing> = {
  cells: {
    columns: ["Binding", "Cell name", "Private SQLite"],
    paths: [
      ["COUNTERS", "Counter · alice", "Alice’s count"],
      ["COUNTERS", "Counter · bob", "Bob’s count"],
      ["COUNTER_ALIAS", "Counter · alice", "Alice’s count"],
      ["OTHER_COUNTERS", "OtherCounter · alice", "Separate count"],
    ],
  },
  "workspace-crates": {
    columns: ["Integration", "Boundary", "Responsibility"],
    paths: [
      ["cellule-axum", "IngressHandle", "Cellule host"],
      ["cellule-admin", "Management API", "Owner operation"],
      ["Cellule host", "cellule-logic", "State + effects"],
      ["Cellule host", "cellule-native", "Owned values"],
      ["Cellule host", "cellule-ltx", "WAL replication"],
    ],
  },
  "sdk-lifetimes": {
    columns: ["Lifetime", "Owns", "Ends with"],
    paths: [
      ["Node", "Execution domain", "Close and join"],
      ["Generation A", "Old invocations", "Drain old work"],
      ["Event on A", "wait_until", "Work finishes"],
      ["Generation B", "New invocations", "Its own drain"],
    ],
  },
  "transaction-boundaries": {
    columns: ["Boundary", "Operation", "Guarantee"],
    paths: [
      ["Cell transaction", "State + receipt", "Atomic commit"],
      ["Same transaction", "Outbox intent", "Atomic with state"],
      ["SQL binding", "Remote SQL", "Separate commit"],
      ["External service", "HTTP request", "Reconcile outcome"],
    ],
  },
  "hosting-modes": {
    columns: ["HTTP entry", "Dispatch", "Destination"],
    paths: [
      ["Cellule listener", "Host routing", "Application"],
      ["Axum router", "CelluleService", "IngressHandle"],
      ["IngressHandle", "Host routing", "Application"],
      ["Named cell", "Current owner", "Output gate"],
    ],
  },
  "team-delivery": {
    columns: ["Stage", "Check", "Handoff"],
    paths: [
      ["Domain contract", "Cell boundary", "Implementation"],
      ["Implementation", "Failure cases", "Qualification"],
      ["Qualification", "Release gates", "Staged rollout"],
      ["Live traffic", "Observe outcomes", "Review contract"],
    ],
  },
  "filesystem-contract": {
    columns: ["Handle", "Action", "Boundary"],
    paths: [
      ["Context", "Open cell file", "Invocation"],
      ["tx.fs", "File + receipt", "SQLite transaction"],
      ["Committed data", "Storage sync", "Durability proof"],
      ["Pending output", "Output gate", "Release after proof"],
    ],
  },
  "language-invocations": {
    columns: ["Invocation", "Adapter", "Handler"],
    paths: [
      ["Native Rust", "SDK dispatch", "Cell handler"],
      ["Python", "CPython bridge", "Python handler"],
      ["JavaScript", "V8 adapter", "Bundled handler"],
      ["Node.js", "Node bridge", "Node handler"],
      ["Host call", "Event context", "Output gate"],
    ],
  },
  "cell-group-architecture": {
    columns: ["Range directory", "Leader", "Other voters"],
    paths: [
      ["Cart · alpha → G1", "G1 on A", "B and C"],
      ["Cart · beta → G1", "G1 on A", "B and C"],
      ["Room · 7 → G2", "G2 on B", "A and C"],
    ],
  },
  "consensus-contract": {
    columns: ["Requirement", "Evidence", "Release"],
    paths: [
      ["Current term", "Majority on disk", "Log commit"],
      ["Apply entry", "Publish image", "Queryable"],
      ["Quorum", "Image + receipt", "Reply permitted"],
      ["S3", "Quorum + archive", "Reply permitted"],
    ],
  },
  "cell-group-rationale": {
    columns: ["Scope", "Shared work", "Isolation"],
    paths: [
      ["One node", "Workers and I/O", "Many groups"],
      ["One group", "Leader + voter log", "Ordered entries"],
      ["Cell alpha", "Group log", "Alpha’s SQLite"],
      ["Cell beta", "Group log", "Beta’s SQLite"],
    ],
  },
  "cell-group-write-path": {
    columns: ["Component", "Action", "Product"],
    paths: [
      ["Group leader", "Private SQLite", "LTX proposal"],
      ["Voters", "Persist entry", "Majority commit"],
      ["Replica", "Apply cell update", "Publish image"],
      ["Leader", "Verify receipt", "Check durability"],
      ["Output gate", "Validate authority", "Reply permit"],
    ],
  },
  "cell-group-read-path": {
    columns: ["Read mode", "Admission", "Image selection"],
    paths: [
      ["Stale", "Eligible replica", "Local commit"],
      ["RecentSource", "Bound source age", "Source image"],
      ["AtLeast", "Validate lineage", "Minimum sequence"],
      ["Linearizable", "Leader barrier", "Apply through it"],
      ["LinearizableAfter", "Wait for advance", "Then strong read"],
    ],
  },
  "fleet-lifecycle": {
    columns: ["Owner", "Decision", "Evidence"],
    paths: [
      ["Fleet catalog", "Conditional write", "Placement intent"],
      ["Raft group", "Membership change", "Committed config"],
      ["Node", "Stop exact process", "Join tasks"],
      ["Returning node", "Check retained data", "Resume or recover"],
    ],
  },
  "typed-rpc-contract": {
    columns: ["Boundary", "Operation", "Result"],
    paths: [
      ["Protobuf service", "Code generation", "Client + handlers"],
      ["Generated client", "Bind cell name", "Encode request"],
      ["Owning host", "Digest + method", "Validate input"],
      ["Registered handler", "Typed response", "Output gate"],
      ["Caller", "Decode reply", "Result or failure"],
    ],
  },
  "ltx-replication": {
    columns: ["Input", "Operation", "Output"],
    paths: [
      ["SQLite WAL", "Capture pages", "L0 LTX segments"],
      ["Segments", "Replica storage", "Files or bundles"],
      ["LTX history", "Compact pages", "Snapshot"],
      ["Snapshot + tail", "Restore", "SQLite image"],
      ["Cellule host", "Ownership + proof", "Release output"],
    ],
  },
  "native-primitives": {
    columns: ["Caller", "Native work", "Result"],
    paths: [
      ["Structured value", "Clone codec", "Owned bytes"],
      ["Encoded bytes", "Validate + decode", "Owned value"],
      ["Request", "Web primitives", "Headers + body"],
      ["Cellule host", "Event admission", "Bounded lifetime"],
    ],
  },
};
