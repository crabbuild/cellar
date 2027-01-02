// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import type { Flow } from "./diagrams.ts";

// Small, independent technical records use the same interactive SVG reader as
// the architecture guides. The source document is linked beside each drawing.
type ReadingFlow = [title: string, description: string, links: Flow];
export const readingFlows: Record<string, ReadingFlow> = {
  "languages/rust": [
    "From a registered factory to a cell",
    "The executable registers a factory. A named request reaches the cell handler through the host.",
    [
      ["Rust application", "Register factory"],
      ["Register factory", "Native host"],
      ["Named request", "Native host"],
      ["Native host", "Cell handler"],
      ["Cell handler", "SQLite transaction"],
    ],
  ],
  "languages/python": [
    "Who owns the invocation?",
    "Embedded Python uses the current invocation to reach native storage. The host retains ownership of the cell.",
    [
      ["Native host", "Python handler"],
      ["Python handler", "Invocation context"],
      ["Invocation context", "Native storage"],
      ["Native storage", "Cell SQLite"],
    ],
  ],
  "languages/javascript": [
    "One handler, two runtime choices",
    "Choose one JavaScript adapter. Both backends use the native host for cell operations.",
    [
      ["Handler module", "Embedded V8"],
      ["Handler module", "Node.js process"],
      ["Embedded V8", "Native operations"],
      ["Node.js process", "Native operations"],
      ["Native operations", "Cell storage"],
    ],
  ],
  "languages/r2": [
    "Resolve a bucket by binding",
    "The host maps BACKUPS to a bucket. The Worker supplies an object key on each read or write.",
    [
      ["Worker", "BACKUPS"],
      ["Host configuration", "BACKUPS"],
      ["BACKUPS", "Cellule bucket"],
      ["Cellule bucket", "Object key"],
    ],
  ],
  "reference/sdk": [
    "Start with the invocation",
    "A handler uses its context for cell storage, named calls and scheduled work.",
    [
      ["Invocation", "Handler"],
      ["Handler", "Context"],
      ["Context", "Storage"],
      ["Context", "Bindings"],
      ["Context", "Alarm"],
    ],
  ],
  "reference/cli": [
    "Choose a command by task",
    "Develop a project locally or operate a node. Check the specific command’s flags before running it.",
    [
      ["cellule", "Application"],
      ["cellule", "Node"],
      ["Application", "Local development"],
      ["Application", "Packaging"],
      ["Node", "Start node"],
    ],
  ],
  "operate/console": [
    "Trace a management operation",
    "The console talks to the management API. Use the recorded outcome to check what a change did.",
    [
      ["Browser console", "Management API"],
      ["Management API", "Inspect nodes"],
      ["Management API", "Submit change"],
      ["Submit change", "Operation record"],
      ["Operation record", "Check outcome"],
    ],
  ],
  "design/decisions": [
    "Record an architecture choice",
    "Compare the alternatives against the context and record what changes for the system.",
    [
      ["Context", "Alternatives"],
      ["Alternatives", "Decision"],
      ["Decision", "Consequences"],
    ],
  ],
  "design/decisions/001-native-applications": [
    "What ships in the application?",
    "The native executable includes the application factory. The host uses it when starting the application.",
    [
      ["Handler code", "Application factory"],
      ["Application factory", "Native executable"],
      ["Cellule host", "Native executable"],
      ["Native executable", "Running application"],
    ],
  ],
  "contribute/documentation": [
    "Check a documentation change",
    "Write the example against the implementation, regenerate the catalog and check links before review.",
    [
      ["Implementation", "Example"],
      ["Example", "Guide"],
      ["Guide", "Regenerate catalog"],
      ["Regenerate catalog", "Check links"],
    ],
  ],
  "contribute/templates/application-brief": [
    "Define the boundary first",
    "The workload determines which changes belong together and how much load or downtime the design must tolerate.",
    [
      ["Workload", "Cell identity"],
      ["Workload", "Load target"],
      ["Cell identity", "Invariants"],
      ["Load target", "Recovery target"],
      ["Invariants", "Delivery plan"],
      ["Recovery target", "Delivery plan"],
    ],
  ],
  "contribute/templates/service-contract": [
    "Define both outcomes of a call",
    "For a mutation, document both the normal reply and what the caller can do after losing that reply.",
    [
      ["Address and method", "Command ID"],
      ["Command ID", "Known result"],
      ["Command ID", "Reply lost"],
      ["Known result", "Use result"],
      ["Reply lost", "Check retry rules"],
    ],
  ],
  "contribute/templates/release-checklist": [
    "Tie the decision to one artifact",
    "Check the verification results and rollback procedure for the exact version under review.",
    [
      ["Artifact identity", "Gate results"],
      ["Artifact identity", "Rollback plan"],
      ["Gate results", "Release decision"],
      ["Rollback plan", "Release decision"],
    ],
  ],
  "contribute/templates/incident-record": [
    "Collect evidence before resuming",
    "Relate the affected cells to what the host reported. Preserve evidence and record how you verified recovery.",
    [
      ["Affected cells", "Incident scope"],
      ["Host reports", "Incident scope"],
      ["Incident scope", "Preserve evidence"],
      ["Preserve evidence", "Verify recovery"],
      ["Verify recovery", "Resume decision"],
    ],
  ],
  "reference/crates/cellule-guest": [
    "Follow an operation into the host",
    "An adapter translates a guest call into owned values. The native bridge checks arguments and bounds the reply.",
    [
      ["Guest SDK", "Language adapter"],
      ["Language adapter", "cellule-guest", "Name and values"],
      ["cellule-guest", "Native SDK"],
      ["Native SDK", "Bounded reply"],
    ],
  ],
  "reference/crates/cellule-ltx/reference/ltx-format": [
    "Read one LTX file in order",
    "The header describes a transaction range. The page index locates page data. The trailer closes the file.",
    [
      ["Header", "Changed pages"],
      ["Changed pages", "Page index"],
      ["Page index", "Trailer"],
    ],
  ],
  "reference/crates/cellule/application": [
    "What a cell can reach",
    "The invocation gives a handler access to cell state, bound services and background work.",
    [
      ["Named call", "Cell handler"],
      ["Cell handler", "Context"],
      ["Context", "Cell storage"],
      ["Context", "Service call"],
      ["Context", "Later work"],
    ],
  ],
  "reference/crates/cellule/application/consensus/group-protocol": [
    "Identify one cell in a shared log",
    "A group orders commands for multiple cells. Decode the target before applying a command to its database.",
    [
      ["Group entry", "Decode command"],
      ["Decode command", "Cell identity"],
      ["Cell identity", "Target database"],
      ["Target database", "New cell image"],
    ],
  ],
  "reference/crates/cellule/durability/raft/fleet-catalog/namespaces": [
    "Compare two views of the fleet",
    "Check registered namespaces against the group inventory to find a missing assignment.",
    [
      ["Namespaces", "Compare coverage"],
      ["Group inventory", "Compare coverage"],
      ["Compare coverage", "Covered ranges"],
      ["Compare coverage", "Missing ranges"],
    ],
  ],
  "reference/crates/cellule-container/compatibility": [
    "Choose a compatible provider",
    "Match the requested operations and image to a provider, then check ownership for the operation.",
    [
      ["Image format", "Provider support"],
      ["Operations", "Provider support"],
      ["Provider support", "Check ownership"],
      ["Check ownership", "Run operation"],
    ],
  ],
  "reference/crates/cellule-container/managed-sandboxes": [
    "Separate the launcher from the worker",
    "Operator configuration selects the binaries used to launch a confined worker for the guest.",
    [
      ["Operator policy", "Namespace launcher"],
      ["Namespace launcher", "Confined worker"],
      ["Confined worker", "Guest process"],
    ],
  ],
  "reference/crates/cellule-container/resource-governor": [
    "Account for both resources before boot",
    "Check the provider and cell limits together. A resident guest still holds capacity when it is idle.",
    [
      ["Guest RAM", "Reserve capacity"],
      ["vCPU workers", "Reserve capacity"],
      ["Reserve capacity", "Boot guest", "Admitted"],
      ["Reserve capacity", "Refuse boot", "Over limit"],
    ],
  ],
  "reference/crates/cellule-container/workspaces": [
    "Reuse a committed workspace",
    "A committed workspace can seed a fork or restore a guest after the cell changes owners.",
    [
      ["Guest changes", "Commit workspace"],
      ["Commit workspace", "SQLite state"],
      ["SQLite state", "Fork workspace"],
      ["SQLite state", "Restore on owner"],
    ],
  ],
  "reference/tools/multi-raft": [
    "Exercise a shared group",
    "Run the selected case on a prepared fleet. Inspect the history and recovery evidence after the fault.",
    [
      ["VM image", "Test fleet"],
      ["Object store", "Test fleet"],
      ["Test fleet", "Inject fault"],
      ["Inject fault", "Check recovery"],
    ],
  ],
  "reference/tools/multi-raft/discovery-agent": [
    "Verify calls across a failure",
    "Match scheduled calls with caller outcomes and independent provider receipts in each discovery mode.",
    [
      ["Request schedule", "Fleet callers"],
      ["Fleet callers", "Service providers"],
      ["Fleet callers", "Call outcomes"],
      ["Service providers", "Handler receipts"],
      ["Call outcomes", "Evidence check"],
      ["Handler receipts", "Evidence check"],
    ],
  ],
  "reference/tools/multi-raft/release": [
    "Review evidence for one release",
    "Match the candidate to the required case results and verify the evidence before qualification.",
    [
      ["Release candidate", "Required cases"],
      ["Required cases", "Run evidence"],
      ["Run evidence", "Verify results"],
      ["Verify results", "Release review"],
    ],
  ],
  "reference/tools/perf": [
    "Separate baseline and fault runs",
    "Measure a workload under normal conditions and repeat it with the chosen fault. Keep the workload and fleet comparable.",
    [
      ["Local fleet", "Workload"],
      ["Workload", "Baseline run"],
      ["Workload", "Fault run"],
      ["Baseline run", "Compare results"],
      ["Fault run", "Compare results"],
    ],
  ],
  "reference/tools/perf/cello": [
    "Hold the transaction constant",
    "Use the same counter and payload to compare native Rust and JavaScript.",
    [
      ["256-byte transaction", "Rust counter"],
      ["256-byte transaction", "JS counter"],
      ["Rust counter", "Compare runs"],
      ["JS counter", "Compare runs"],
    ],
  ],
  "reference/tools/perf/javascript": [
    "Measure the adapter boundary",
    "Run the same TypeScript workload through each runtime before comparing the cost of host calls.",
    [
      ["TypeScript workload", "V8 adapter"],
      ["TypeScript workload", "Node.js adapter"],
      ["V8 adapter", "Host calls"],
      ["Node.js adapter", "Host calls"],
    ],
  ],
  "reference/tools/python": [
    "Verify the packaged interpreter",
    "Package the application and interpreter together. Exercise the resulting environment under supervision.",
    [
      ["Application", "Package"],
      ["Interpreter", "Package"],
      ["Package", "Supervised process"],
      ["Supervised process", "Adapter checks"],
    ],
  ],
  "reference/tools/sandbox/e2b": [
    "Check the E2B API boundary",
    "Use the reviewed definitions to check the E2B provider before changing API versions.",
    [
      ["API definitions", "Compatibility test"],
      ["E2B provider", "Compatibility test"],
      ["Compatibility test", "Review differences"],
    ],
  ],
  "reference/tools/sandbox/vercel": [
    "Check the Vercel Sandbox protocol",
    "Compare the expected protocol with the client sources pinned by this tool.",
    [
      ["Pinned SDK", "Protocol check"],
      ["Provider contract", "Protocol check"],
      ["Protocol check", "Review differences"],
    ],
  ],
  "reference/tools/xtask": [
    "Check a Rust change",
    "Format the code and check module placement before sending the change for review.",
    [
      ["Changed files", "cargo format"],
      ["Changed files", "cargo check-layout"],
      ["cargo format", "Review diff"],
      ["cargo check-layout", "Review diff"],
    ],
  ],
  "examples/body": [
    "Choose how to read the request",
    "Bound a buffered body or let the reader pull chunks from a stream. Stop producing output on cancellation.",
    [
      ["Request body", "Bounded buffer"],
      ["Request body", "Read chunks"],
      ["Bounded buffer", "Buffered reply"],
      ["Read chunks", "Streamed reply"],
    ],
  ],
  "examples/counter": [
    "Read and update the same name",
    "POST applies a change in the named cell. GET reads the saved count without incrementing it.",
    [
      ["Counter name", "Resolve cell"],
      ["Resolve cell", "Read count", "GET"],
      ["Resolve cell", "Increment", "POST"],
      ["Increment", "Commit count"],
      ["Read count", "Return value"],
      ["Commit count", "Return value"],
    ],
  ],
  "examples/ec2-counter": [
    "Grow the fleet, then drain it",
    "The EC2 exercise verifies acknowledged writes after resizing. It uses paid resources that need cleanup.",
    [
      ["Five nodes", "Expand to ten"],
      ["Expand to ten", "Drain extra nodes"],
      ["Drain extra nodes", "Verify writes"],
      ["Verify writes", "Remove resources"],
    ],
  ],
  "examples/embedded-node": [
    "The application controls the node",
    "The host supplies resources at startup, supervises the node and inspects the shutdown report.",
    [
      ["Listeners", "Embedded node"],
      ["Executors", "Embedded node"],
      ["Embedded node", "Serve requests"],
      ["Serve requests", "Drain work"],
      ["Drain work", "Shutdown report"],
    ],
  ],
  "examples/hello": [
    "Follow a stateless request",
    "The host dispatches the request to a compiled handler. The response needs no cell or database.",
    [
      ["HTTP client", "Local listener"],
      ["Local listener", "Request handler"],
      ["Request handler", "Response body"],
    ],
  ],
  "examples/native-counter": [
    "Two names, two SQLite databases",
    "A write to alpha leaves beta unchanged. Read alpha again after restarting with the same data directory.",
    [
      ["COUNTERS", "Cell alpha", "POST alpha"],
      ["COUNTERS", "Cell beta", "GET beta"],
      ["Cell alpha", "Increment count"],
      ["Cell beta", "Read count"],
      ["Increment count", "Alpha SQLite"],
      ["Read count", "Beta SQLite"],
    ],
  ],
  "examples/native-unkernel": [
    "Read job history without another guest",
    "The job runs in a fresh Linux guest. Its cell retains the exit code and output for later requests.",
    [
      ["Run job", "Linux guest"],
      ["Linux guest", "Exit and output"],
      ["Exit and output", "Cell SQLite"],
      ["History request", "Cell SQLite"],
      ["Cell SQLite", "Saved record"],
    ],
  ],
  "examples/primitive-coverage": [
    "Compare the same operation across entry points",
    "The test calls the chosen binding from a registered class and checks the resulting evidence.",
    [
      ["SDK", "Raft class"],
      ["Native", "Raft class"],
      ["Axum", "Raft class"],
      ["Raft class", "Bound service"],
      ["Bound service", "Check outcome"],
    ],
  ],
  "examples/primitive-guest-storage": [
    "Check saved state after a leader change",
    "An operation ID ties the increment to its SQL row. The test changes leaders and checks how a repeated ID behaves.",
    [
      ["Guest operation", "Operation ID"],
      ["Operation ID", "Stored count"],
      ["Operation ID", "SQL row"],
      ["Stored count", "Transfer leadership"],
      ["SQL row", "Transfer leadership"],
      ["Transfer leadership", "Check repeat ID"],
    ],
  ],
  "examples/router": [
    "Route a business key",
    "The URL supplies the name. The binding resolves the namespace so the call reaches the current owner.",
    [
      ["URL path", "Cell name"],
      ["Binding", "Namespace"],
      ["Cell name", "Cell identity"],
      ["Namespace", "Cell identity"],
      ["Cell identity", "Current owner"],
    ],
  ],
  "examples/sql": [
    "Bind data before executing the statement",
    "The SQL binding receives a parameterized insert. A later query reads the saved rows.",
    [
      ["SQL statement", "Bound insert"],
      ["Parameters", "Bound insert"],
      ["Bound insert", "Database"],
      ["Database", "Query rows"],
    ],
  ],
  "examples/vectordb": [
    "Find the nearest color",
    "A cell stores three RGB vectors in a sqlite-vec index. The query supplies the target color.",
    [
      ["RGB palette", "Vector index"],
      ["Vector index", "Nearest match"],
      ["Query RGB", "Nearest match"],
      ["Nearest match", "Color result"],
    ],
  ],
  "examples/webapi": [
    "Inspect the parts of a request",
    "The native handler parses the URL, works with headers and computes a digest.",
    [
      ["HTTP request", "Owned values"],
      ["Owned values", "URL"],
      ["Owned values", "Headers"],
      ["Owned values", "Digest input"],
    ],
  ],
  "examples/wsclient": [
    "Choose the peer before exchanging frames",
    "The handshake can target a bound cell or the outbound peer. Both paths exchange frames and close the connection.",
    [
      ["Socket client", "Bound cell"],
      ["Socket client", "Outbound peer"],
      ["Bound cell", "Exchange frames"],
      ["Outbound peer", "Exchange frames"],
      ["Exchange frames", "Close socket"],
    ],
  ],
};
