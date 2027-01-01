// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import type { Flow } from "./diagrams.ts";

// Web versions of figures in shared repository guides. The order here
// matches the non-sequence illustrations in each article. The build checks
// the labels against the source before replacing the original code block.
export const articleFlows: Record<string, Flow[]> = {
  "concepts/modeling": [
    [
      ["Two pieces of data", "Must they agree after every commit?"],
      ["Must they agree after every commit?", "Separate cells", "No"],
      [
        "Must they agree after every commit?",
        "Can one owner handle all of their traffic?",
        "Yes",
      ],
      ["Can one owner handle all of their traffic?", "Same cell", "Yes"],
      [
        "Can one owner handle all of their traffic?",
        "Relax the rule, then split",
        "No",
      ],
      ["Relax the rule, then split", "Separate cells"],
      ["Separate cells", "Coordinate with calls, events or a workflow"],
    ],
  ],
  "build/calls": [
    [
      ["A call reaches any node", "Who owns the cell?"],
      ["Who owns the cell?", "Run it here", "This node"],
      ["Who owns the cell?", "Forward it to the owner", "Another live node"],
      [
        "Who owns the cell?",
        "A node with room claims the next epoch and restores the state",
        "Nobody",
      ],
      [
        "Who owns the cell?",
        "Recover that node's acknowledged writes",
        "A node whose lease expired",
      ],
      [
        "Recover that node's acknowledged writes",
        "A node with room claims the next epoch and restores the state",
      ],
      [
        "A node with room claims the next epoch and restores the state",
        "The new owner runs it",
      ],
    ],
  ],
  "build/background-work": [
    [
      ["Start", "Ready", "send"],
      ["Ready", "Leased", "deliver in a batch"],
      ["Leased", "End", "acknowledged"],
      ["Leased", "Ready", "retry, handler error or expired lease"],
      ["Leased", "DeadLetter", "retries exhausted"],
      ["Leased", "Deleted", "retries exhausted, no dead-letter queue"],
      ["DeadLetter", "Ready", "redrive"],
    ],
  ],
  "build/integrations": [
    [
      ["Your handler", "Earlier writes are durable"],
      ["Earlier writes are durable", "Outside: HTTP, Blob, WebSocket, TCP"],
      ["Earlier writes are durable", "The cell's own container"],
      ["Your handler", "Private child cell: a facet"],
    ],
  ],
  "deploy/embedding": [
    [
      ["Start", "Starting", "Node start"],
      ["Starting", "Serving", "recovered and listening"],
      ["Starting", "End", "refused, with an error"],
      ["Serving", "Draining", "your stop future ends"],
      ["Draining", "Stopped", "report returned"],
      ["Serving", "Fenced", "lease lost"],
      ["Serving", "Failed", "a component failed"],
      ["Stopped", "End"],
      ["Fenced", "End"],
      ["Failed", "End"],
    ],
  ],
  "reference/configuration": [
    [
      ["Flags", "Command-line boundary"],
      ["CELLULE_* variables", "Command-line boundary"],
      ["Command-line boundary", "NodeConfig and NodeServices"],
      ["Your Rust code", "NodeConfig and NodeServices"],
      ["NodeConfig and NodeServices", "Valid?"],
      ["Valid?", "The node starts", "Yes"],
      ["Valid?", "Startup is refused", "No"],
    ],
  ],
  "deploy/packaging": [
    [
      ["The pointer changed", "Name and version registered here?"],
      [
        "Name and version registered here?",
        "This exact executable declared?",
        "Yes",
      ],
      [
        "Name and version registered here?",
        "Keep serving the current version and log the failure",
        "No",
      ],
      [
        "This exact executable declared?",
        "Adopt in place, without a restart",
        "Yes",
      ],
      [
        "This exact executable declared?",
        "Keep serving the current version and log the failure",
        "No",
      ],
    ],
  ],
  "deploy/security": [
    [
      ["Clients", "Your proxy, TLS"],
      ["Your proxy, TLS", "Public listener"],
      ["Public listener", "Your handler: who is calling, and may they?"],
      ["Your handler: who is calling, and may they?", "Cells"],
      ["Operators", "Internal listener, private network"],
      ["Other nodes", "Internal listener, private network", "signed"],
      ["Internal listener, private network", "Cells"],
      ["Cells", "Object store"],
    ],
  ],
  "operate/capacity": [
    [
      ["Application slot", "Cell slot"],
      ["Cell slot", "Cell in memory?"],
      ["Cell in memory?", "Activation slot, then restore", "No"],
      ["Cell in memory?", "Handler and SQLite", "Yes"],
      ["Activation slot, then restore", "Handler and SQLite"],
      ["Handler and SQLite", "Durability proof"],
      ["Durability proof", "Reply"],
    ],
  ],
  "operate/testing": [
    [
      ["Pure decisions", "Cells in one process"],
      ["Cells in one process", "Real nodes and storage"],
      ["Real nodes and storage", "Fleets, faults and load"],
    ],
  ],
  "operate/readiness": [
    [
      ["Check what is experimental", "Prove each area"],
      ["Prove each area", "Break things on purpose"],
      ["Break things on purpose", "Decide, and write it down"],
      ["Decide, and write it down", "Prove each area", "Something changed"],
    ],
  ],
  "reference/glossary": [
    [
      ["Start", "Unowned"],
      ["Unowned", "Resident", "claim with a new epoch, restore state"],
      ["Resident", "Dormant", "evict from memory"],
      ["Dormant", "Resident", "next event"],
      ["Dormant", "Unowned", "release ownership"],
      ["Resident", "Unowned", "handoff"],
      ["Resident", "Fenced", "node loses its lease"],
      ["Dormant", "Fenced", "node loses its lease"],
    ],
  ],
  "build/streaming": [
    [
      ["Start", "Active", "accept_hibernating"],
      ["Active", "Hibernating", "The cell is idle and leaves memory"],
      ["Hibernating", "Active", "A message arrives with a new Context"],
      ["Active", "End", "The connection closes"],
      ["Hibernating", "End", "The connection closes"],
    ],
  ],
  "design/decisions/004-embedded-python": [
    [
      ["Event", "Rust invocation: epoch, deadline, proof"],
      [
        "Rust invocation: epoch, deadline, proof",
        "One asyncio loop: app.py",
        "Copied values",
      ],
      [
        "One asyncio loop: app.py",
        "Rust invocation: epoch, deadline, proof",
        "SDK request",
      ],
      ["Rust invocation: epoch, deadline, proof", "Native SDK and SQLite"],
    ],
  ],
  "design/decisions/005-embedded-javascript": [
    [
      ["TypeScript or JavaScript", "Needs Node APIs?"],
      ["Needs Node APIs?", "Bundle into the executable and run in V8", "No"],
      [
        "Needs Node APIs?",
        "Ship the modules and run in a Node child process",
        "Yes",
      ],
      ["Bundle into the executable and run in V8", "Original Rust invocation"],
      [
        "Ship the modules and run in a Node child process",
        "Original Rust invocation",
      ],
    ],
  ],
  design: [
    [
      [
        "Entry points: HTTP, RPC, languages",
        "Cell primitives: files, events, containers",
      ],
      [
        "Cell primitives: files, events, containers",
        "Durability: bucket, fleet or quorum",
      ],
      [
        "Durability: bucket, fleet or quorum",
        "Fleet: placement, recovery, console",
      ],
    ],
  ],
  "design/cell-primitives": [
    [
      ["Your handler", "This cell: state, files, alarm, outbox"],
      ["Your handler", "Live resources: facets, containers, sockets"],
      ["Your handler", "Other cells: KV, SQL, queues, workflows"],
      ["Your handler", "Outside: Blob, HTTP services"],
      ["This cell: state, files, alarm, outbox", "One transaction, one proof"],
      [
        "Other cells: KV, SQL, queues, workflows",
        "Separate commit: send a business key",
      ],
      ["Outside: Blob, HTTP services", "Separate commit: send a business key"],
      [
        "Live resources: facets, containers, sockets",
        "Run beside the cell, on its owner",
      ],
    ],
  ],
  "design/cloud-deployment": [
    [
      ["Application: waiting and running jobs", "Pool controller"],
      ["Pool controller", "One machine group", "Absolute size"],
      ["One machine group", "Execution nodes: sandboxes"],
      [
        "Serving nodes: business cells, fixed size",
        "Execution nodes: sandboxes",
        "Start a job",
      ],
      ["Execution nodes: sandboxes", "Pool controller", "Free slots"],
    ],
  ],
  "design/containers": [
    [
      ["Your cell: Rust, Python, TypeScript", "Session"],
      ["Host: provider, image, credentials, policy", "Session"],
      ["Session", "Local engine on the owner node"],
      ["Session", "Hosted sandbox service"],
      ["Session", "Fenced controller"],
    ],
    [
      ["Start", "No container"],
      ["No container", "Running", "start"],
      ["Running", "No container", "exit or destroy"],
      ["Running", "Unattended", "the cell leaves memory"],
      ["Unattended", "Running", "the cell wakes on this node"],
      ["Unattended", "No container", "idle for too long"],
    ],
    [
      ["Save the intent", "Wait for its proof"],
      ["Wait for its proof", "Create, tagged with a unique ID"],
      ["Create, tagged with a unique ID", "Save the result", "Reply"],
      ["Create, tagged with a unique ID", "Look for the tag", "No reply"],
      ["Look for the tag", "Save the result", "Found"],
      ["Look for the tag", "Keep the reservation", "Not found"],
    ],
  ],
  "design/event-delivery": [
    [
      ["Start", "Waiting"],
      ["Waiting", "Leased", "next"],
      ["Leased", "Leased", "the same fetch ID returns the same batch"],
      ["Leased", "Waiting", "ack moves the checkpoint"],
      ["Leased", "Waiting", "retry or expiry keeps the checkpoint"],
      ["Waiting", "Expired", "unread history was removed"],
      ["Expired", "Waiting", "reset"],
    ],
  ],
  "design/fleet-durability": [
    [
      ["Append", "Write two copies of the record, and the end before it"],
      [
        "Write two copies of the record, and the end before it",
        "Sync the file once",
      ],
      ["Sync the file once", "Confirm"],
      ["Confirm", "After a pause: publish the last end"],
      [
        "Confirm",
        "After a full file: move its rows to a batch, blank it for its next turn",
      ],
    ],
    [
      ["Start", "Bucket proofs", "node starts"],
      [
        "Bucket proofs",
        "Fleet proofs",
        "backlog uploaded, new followers recorded",
      ],
      ["Fleet proofs", "Bucket proofs", "any follower fails"],
    ],
  ],
  "design/http-hosting": [
    [
      ["ingress.close_admission()", "Signal the Axum server"],
      ["Signal the Axum server", "node.shutdown(mode)"],
      ["node.shutdown(mode)", "NodeOutcome"],
      ["NodeOutcome", "Check every ShutdownReport phase", "Stopped"],
      ["NodeOutcome", "No graceful durability proof", "Any other outcome"],
    ],
  ],
  "design/multi-raft/cell-groups": [
    [
      ["Start", "Prepared", "reserve the new groups"],
      ["Prepared", "Cancelled", "cancel"],
      ["Prepared", "Sealed", "old groups stop serving"],
      ["Sealed", "Installed", "new voters hold the data"],
      ["Installed", "Published", "archive verified, routes changed"],
      ["Published", "Active", "new groups serve"],
      ["Active", "Retired", "old groups are removed"],
    ],
  ],
  "design/multi-raft/discovery-operations": [
    [
      ["Start", "Targeted"],
      ["Targeted", "Joining", "Authorized generation"],
      ["Joining", "Active", "Foca Active"],
      ["Active", "Joining", "Idle and seed retry"],
      ["Active", "Targeted", "Defunct or overload"],
      ["Joining", "Targeted", "Budget exhausted"],
      ["Targeted", "Fenced", "Local boot superseded"],
      ["Joining", "Fenced", "Local boot superseded"],
      ["Active", "Fenced", "Local boot superseded"],
      ["Fenced", "End"],
    ],
  ],
  "design/multi-raft/fleet-control": [
    [
      ["Foca hints", "Bounded inspection queue"],
      ["Catalog and range roots", "Compare policy with verified state"],
      ["Bounded inspection queue", "Fresh group and host observations"],
      [
        "Fresh group and host observations",
        "Compare policy with verified state",
      ],
      ["Compare policy with verified state", "Admit one exact action"],
      ["Admit one exact action", "Raft group or platform owner"],
      ["Raft group or platform owner", "Journal receipt or unknown result"],
      ["Journal receipt or unknown result", "Catalog and range roots"],
    ],
    [
      ["Repair", "Blocked", "A second loss breaks quorum"],
      ["Blocked", "Repair", "Original quorum returns safely"],
      ["Blocked", "Escalated", "Conditional takeover in the same slot"],
      ["Escalated", "Held", "Archive and capacity verified"],
      ["Held", "Fenced", "Permanent platform fence"],
      ["Fenced", "Restoring", "Seed and publish replacements"],
      ["Restoring", "Reconciling", "New majority proves activation"],
      ["Reconciling", "Complete", "Original obligations settled"],
    ],
  ],
  "design/multi-raft/fleet-operations": [
    [
      ["Start", "Registered", "nodes add"],
      ["Registered", "Ready", "qualify"],
      ["Ready", "Active", "activate"],
      ["Active", "RestartPending", "prepare-maintenance"],
      ["RestartPending", "Active", "resume-maintenance"],
      ["Active", "Draining", "evacuate"],
      ["Draining", "Finalizing", "prepare-removal"],
      ["Finalizing", "Removed", "stop, then remove"],
      ["RestartPending", "Ready", "cancel"],
      ["Draining", "Ready", "cancel"],
      ["Finalizing", "Ready", "cancel"],
    ],
  ],
  "design/multi-raft/gossip-discovery": [
    [
      ["Fleet catalog", "Directory owner", "Authorized boots"],
      ["Directory owner", "Cellule adapter", "Verified local partition"],
      ["Foca state machine", "Cellule adapter", undefined, "↔"],
      ["Cellule adapter", "Private discovery sessions", undefined, "↔"],
      ["Cellule adapter", "Directory owner", "Refresh hints"],
      ["Storage pin and process view", "Directory owner"],
      ["Directory owner", "Raft transport", "Verified endpoint"],
      ["Range router", "Directory owner", "Resolve voter IDs"],
      ["Range router", "Raft group", "Verify membership"],
      ["Raft transport", "Raft group"],
    ],
  ],
  "design/multi-raft/idle-state": [
    [
      ["Start", "Serving"],
      ["Serving", "Negotiating", "you park the group"],
      ["Negotiating", "Parked", "every voter stored the certificate"],
      ["Negotiating", "Serving", "a voter is missing, or work arrives"],
      ["Parked", "Electing", "a request, a due alarm, or a restarted voter"],
      ["Electing", "Serving", "a majority accepts a new term"],
    ],
  ],
  "design/multi-raft/quorum-operations": [
    [
      ["Check authoritative evidence", "Trust current?"],
      [
        "Trust current?",
        "Restore catalog access and block new authority",
        "Unknown",
      ],
      ["Trust current?", "Majority verified?", "Yes"],
      ["Majority verified?", "Discovery impaired?", "Yes"],
      ["Discovery impaired?", "Use targeted lookup and diagnose Foca", "Yes"],
      ["Discovery impaired?", "Check placement and archive coverage", "No"],
      ["Majority verified?", "Inspect owners and network paths", "Unknown"],
      ["Majority verified?", "Restore an original voter if safe", "Lost"],
      [
        "Restore an original voter if safe",
        "Escalate and review archive loss",
        "Permanent loss",
      ],
    ],
  ],
  "design/multi-raft/recovery": [
    [
      [
        "1. Hold one archive, and check every object in it",
        "2. Save the recovery request",
      ],
      [
        "2. Save the recovery request",
        "3. Fence: your platform proves that no old voter can ever run again",
      ],
      [
        "3. Fence: your platform proves that no old voter can ever run again",
        "4. Copy the data to new voters on empty disks",
      ],
      [
        "4. Copy the data to new voters on empty disks",
        "5. Point the directory at the new group",
      ],
      [
        "5. Point the directory at the new group",
        "6. A majority of new voters commits the start",
      ],
      [
        "6. A majority of new voters commits the start",
        "7. Serve, and retire the old group",
      ],
    ],
  ],
  "design/shared-discovery": [
    [
      ["Embedded Foca", "Bounded refresh queue", "Local hints"],
      ["Bounded refresh queue", "Resolver and verified page cache"],
      [
        "Application or host",
        "Resolver and verified page cache",
        "Service name or peer ID",
      ],
      ["Resolver and verified page cache", "S3 publication and availability"],
      ["Resolver and verified page cache", "Fleet lease and signed peer proof"],
      [
        "Resolver and verified page cache",
        "Managed boot, storage pin and process",
      ],
      [
        "S3 publication and availability",
        "Verify identity and readiness on the connection",
      ],
      [
        "Fleet lease and signed peer proof",
        "Verify identity and readiness on the connection",
      ],
      [
        "Managed boot, storage pin and process",
        "Verify identity and readiness on the connection",
      ],
      [
        "Verify identity and readiness on the connection",
        "Application or host",
      ],
    ],
  ],
  "reference/crates/cellule-container": [
    [
      ["Rust", "Ownership and durability checks"],
      ["Python", "Ownership and durability checks"],
      ["TypeScript", "Ownership and durability checks"],
      ["Ownership and durability checks", "Docker or Podman on the node"],
      ["Ownership and durability checks", "Hosted sandbox service"],
      ["Ownership and durability checks", "Your own provider"],
    ],
  ],
  "reference/crates/cellule-container/allocations": [
    [
      ["Your cell", "Durable catalog"],
      ["Durable catalog", "build-123"],
      ["Durable catalog", "preview-7"],
      ["build-123", "Sandbox cell and its container"],
      ["preview-7", "Sandbox cell and its container"],
    ],
    [
      ["Start", "reserved", "start"],
      ["reserved", "ready", "Container confirmed"],
      ["reserved", "deleting", "destroy or retire"],
      ["ready", "deleting", "destroy or retire"],
      ["deleting", "deleted", "Container is gone"],
      ["deleted", "reserved", "start, next generation"],
    ],
  ],
  "reference/crates/cellule-container/cloudflare": [
    [
      ["Cell", "Cellule host"],
      ["Cellule host", "Your Worker gateway", "HTTPS and bearer secret"],
      ["Your Worker gateway", "Durable Object, one per generation"],
      ["Durable Object, one per generation", "Linux container"],
    ],
  ],
  "reference/crates/cellule-container/daytona": [
    [
      ["Cell", "Cellule host"],
      ["Cellule host", "Daytona management API", "Create, inspect, delete"],
      ["Cellule host", "Daytona toolbox API", "Commands and files"],
      ["Daytona management API", "Linux sandbox"],
      ["Daytona toolbox API", "Linux sandbox"],
    ],
  ],
  "reference/crates/cellule-container/docker": [
    [
      ["Fleet bucket", "Owner node", "Verified image archive"],
      ["Cell", "Owner node"],
      ["Owner node", "Docker or Podman", "Engine API, Unix socket"],
      ["Docker or Podman", "The cell's container"],
      ["The cell's container", "nftables fence", "Public addresses only"],
    ],
  ],
  "reference/crates/cellule-container/e2b": [
    [
      ["Cell", "Cellule host"],
      ["Cellule host", "E2B control API", "Create, inspect, delete"],
      ["Cellule host", "envd inside the sandbox", "Commands and files"],
      ["E2B control API", "Linux sandbox"],
      ["envd inside the sandbox", "Linux sandbox"],
    ],
  ],
  "reference/crates/cellule-container/files": [
    [
      ["Application", "/workspace/input.csv", "write_file"],
      ["/workspace/input.csv", "Command in the container"],
      ["Command in the container", "/workspace/report.json"],
      ["/workspace/report.json", "Application", "read_file"],
    ],
  ],
  "reference/crates/cellule-container/modal": [
    [
      ["Cell", "Cellule host"],
      ["Cellule host", "Your Modal gateway function", "HTTPS and bearer secret"],
      ["Your Modal gateway function", "Modal Dict reservation"],
      ["Your Modal gateway function", "Modal Sandbox"],
    ],
  ],
  "reference/crates/cellule-container/supervision": [
    [
      ["Start", "Reserved", "start"],
      ["Reserved", "Running", "Provider confirms"],
      ["Running", "Running", "Inspect on schedule"],
      ["Running", "Deleting", "Lifetime or idle limit"],
      ["Reserved", "Deleting", "Lifetime reached"],
      ["Deleting", "Deleting", "Still visible, retry"],
      ["Deleting", "Retired", "Resource is gone"],
      ["Retired", "End"],
    ],
  ],
  "reference/crates/cellule-container/unkernel": [
    [
      ["Cell and durable storage", "Invocation session"],
      ["Invocation session", "Rust provider"],
      ["Rust provider", "Wasmtime in the Rust host"],
      ["Rust provider", "Supervised Node process"],
      ["Wasmtime in the Rust host", "Linux in WebAssembly and BusyBox"],
      ["Supervised Node process", "Linux in WebAssembly and BusyBox"],
    ],
  ],
  "reference/crates/cellule-container/vercel": [
    [
      ["Cell", "Cellule host"],
      ["Cellule host", "Vercel API", "HTTPS and access token"],
      ["Vercel API", "Python helper in the sandbox"],
      [
        "Python helper in the sandbox",
        "Vercel API",
        "Binary output as text frames",
      ],
    ],
  ],
  "reference/crates/cellule-egress": [
    [
      ["Container engine", "Your handler", "A rule matches"],
      ["Network helper", "Container engine", "Private pipe", "↔"],
      ["Network helper", "Internet, if allowed", "No rule matches"],
      ["Application container", "Network helper"],
    ],
  ],
  "reference/crates/cellule-javascript": [
    [
      ["app.ts", "app.bundle.js"],
      ["app.bundle.js", "V8 thread in the host"],
      ["app.ts", "dist/*.js and node_modules"],
      ["dist/*.js and node_modules", "Node child process"],
      ["V8 thread in the host", "Original Rust invocation"],
      ["Node child process", "Original Rust invocation"],
      ["Original Rust invocation", "Cell storage and output gate"],
    ],
  ],
  "reference/crates/cellule-python": [
    [
      ["CPython and wheels", "cellule build", "capture"],
      ["cellule build", "cellule deploy"],
      ["cellule deploy", "cellule install"],
      ["cellule install", "Host checks every file"],
    ],
  ],
  "reference/crates/cellule/application/blob": [
    [
      ["Start", "Open", "create"],
      ["Open", "Open", "upload or replace a part"],
      ["Open", "Published", "complete with every receipt"],
      ["Open", "Aborted", "abort"],
      ["Open", "Expired", "deadline passes"],
      ["Published", "End", "readers see the whole object"],
      ["Aborted", "End", "the old object stays"],
      ["Expired", "End", "the old object stays"],
    ],
  ],
  "reference/crates/cellule/application/filesystem": [
    [
      ["Start", "Open", "open or opendir"],
      ["Open", "Open", "read, write, seek"],
      ["Open", "Closed", "close"],
      ["Open", "Expired", "the invocation or transaction ends"],
      ["Closed", "End"],
      ["Expired", "End"],
    ],
  ],
  "reference/crates/cellule/durability/raft/archive/retention": [
    [
      ["Start", "Reserved generation", "commit a reserve intent"],
      ["Reserved generation", "Referenced root", "commit a bind intent"],
      ["Reserved generation", "Unprotected", "abort"],
      ["Referenced root", "Referenced root", "clone, select"],
      [
        "Referenced root",
        "Unprotected",
        "last reference released, root not selected",
      ],
    ],
  ],
  "reference/crates/cellule/durability/raft/catalog-inventory": [
    [
      ["Start", "Open", "standalone namespace"],
      ["End", "Owned", "created by a fleet"],
      ["Open", "Open", "admit a group"],
      ["Open", "Open, recovered", "claim a zero-quorum recovery"],
      ["Open", "Freezing", "begin an import"],
      ["Freezing", "Frozen", "bind the range directory"],
      ["Frozen", "Importing", "a fleet claims the exact set"],
      ["Importing", "Adopted", "every group is accounted for"],
    ],
  ],
  "reference/crates/cellule/durability/raft/cell-groups": [
    [
      ["Entry", "Publish in memory"],
      ["Publish in memory", "Write files"],
      ["Write files", "Sync files"],
      ["Sync files", "Store the root"],
      ["Store the root", "Collect"],
    ],
  ],
  "reference/crates/cellule/durability/raft/fleet-catalog/imports": [
    [
      ["Start", "Preparing", "freeze, then begin"],
      ["Preparing", "Inventory", "claim the namespace"],
      ["Inventory", "Coverage", "every group is recorded"],
      ["Coverage", "Handoff", "every live group has proved its quorum"],
      ["Handoff", "Complete", "the fleet owns new births"],
    ],
  ],
  "examples/bindings": [
    [
      ["CARTS", "Class Cart"],
      ["Class Cart", "Cell 42"],
      ["Class Cart", "Cell 43"],
      ["COUNTERS", "Class Counter"],
      ["COUNTER_ALIAS", "Class Counter"],
      ["OTHER_COUNTERS", "Class OtherCounter"],
      ["Class Counter", "Cell demo"],
      ["Class Counter", "Cell beta"],
      ["Class OtherCounter", "Cell demo"],
    ],
  ],
  "examples/cloudflare-sandbox-gateway": [
    [
      ["Cellule host", "Gateway Worker", "HTTPS and bearer secret"],
      ["Gateway Worker", "Durable Object, one per sandbox"],
      ["Durable Object, one per sandbox", "Linux container"],
      [
        "Durable Object, one per sandbox",
        "Alarm that destroys it at its deadline",
      ],
    ],
  ],
  "examples/container": [
    [
      ["/sandboxes/alice/...", "Cell: alice"],
      ["/sandboxes/bob/...", "Cell: bob"],
      ["Cell: alice", "alice's container, port 8080"],
      ["Cell: bob", "bob's container, port 8080"],
    ],
  ],
  "examples/durable-agent": [
    [
      ["Start", "count", "POST saves the job and sets an alarm"],
      ["count", "report", "Alarm counts the words and sets the next alarm"],
      ["report", "complete", "Alarm writes the summary"],
      ["complete", "End"],
    ],
  ],
  "examples/fleetcare": [
    [
      ["Client", "Work order book"],
      ["Work order book", "Dispatch workflow", "order event"],
      ["Dispatch workflow", "Inventory", "reserve, then consume"],
      ["Dispatch workflow", "Technician service", "HTTP"],
      ["Dispatch workflow", "Work order book", "new status"],
      ["Device", "SQL reports", "queue"],
      ["Work order book", "SQL reports", "queue"],
      ["Inventory", "SQL reports", "queue"],
    ],
  ],
  "examples/javascript": [
    [
      ["app.ts and zod", "app.bundle.js", "npm run build"],
      ["app.bundle.js", "Rust executable with V8", "cargo build"],
      ["curl /alice", "Rust executable with V8"],
      ["Rust executable with V8", "Counter cell: alice"],
    ],
  ],
  "examples/modal-sandbox-gateway": [
    [
      ["Cellule host", "Gateway function", "HTTPS and bearer secret"],
      ["Gateway function", "Modal Dict, one reservation per name"],
      ["Gateway function", "Modal Sandbox"],
    ],
  ],
  "examples/native-websocket": [
    [
      ["curl /bind/worker", "Handler acts as the client"],
      ["curl /bind/cell", "Handler acts as the client"],
      [
        "Handler acts as the client",
        "Application endpoint",
        "Open for one invocation",
        "↔",
      ],
      [
        "Handler acts as the client",
        "EchoRoom cell",
        "Open while the cell sleeps",
        "↔",
      ],
    ],
  ],
  "examples/node": [
    [
      ["Client", "Rust host: cells, storage, durability"],
      [
        "Rust host: cells, storage, durability",
        "Node.js: app.ts and node_modules",
        "Authenticated local connection",
        "↔",
      ],
    ],
  ],
  "examples/python": [
    [
      ["Client", "app.py: fetch", "/counters/demo"],
      ["Client", "gateway.rs", "/native-counters/demo"],
      ["app.py: fetch", "app.py: Counter cell"],
      ["gateway.rs", "app.py: Counter cell"],
      ["app.py: fetch", "KV, SQL and queue"],
      ["KV, SQL and queue", "app.py: queue", "Jobs"],
      ["Cron, every minute", "app.py: scheduled"],
    ],
  ],
  "examples/repository": [
    [
      ["Client", "Handler reads the repository name"],
      ["Handler reads the repository name", "Cell alpha", "/repos/alpha"],
      ["Handler reads the repository name", "Cell beta", "/repos/beta"],
      ["Cell alpha", "Items, boards, activity, receipts"],
      ["Cell beta", "Items, boards, activity, receipts"],
    ],
  ],
  "examples/streaming": [
    [
      ["Browser", "Application", "GET /events"],
      ["Browser", "Application", "WebSocket /ws", "↔"],
      ["Browser", "Application", "WebSocket /rooms/demo/ws", "↔"],
      ["Application", "Room cell: demo", "Forwards the connection", "↔"],
    ],
  ],
  "reference/tools/cellule-rpc-codegen": [
    [
      ["counter.proto", "Descriptor set", "protoc"],
      ["Descriptor set", "contracts.binpb and rpc.json", "cellule-rpc-codegen"],
      ["contracts.binpb and rpc.json", "Rust"],
      ["contracts.binpb and rpc.json", "Python"],
      ["contracts.binpb and rpc.json", "TypeScript, JavaScript"],
    ],
  ],
  "reference/tools/javascript": [
    [
      ["TypeScript", "build.mjs"],
      ["build.mjs", "One bundle"],
      ["One bundle", "Executable with V8"],
      ["TypeScript", "node-build.mjs"],
      ["node-build.mjs", "Modules in dist"],
      ["Modules in dist", "node-package.mjs"],
      ["node-package.mjs", "Runtime directory for Node"],
    ],
  ],
  "reference/tools/qualification/providers": [
    [
      ["Provider test", "Cellule provider"],
      ["Cellule provider", "Local stand-in for the service"],
      ["Local stand-in for the service", "Recorder removes IDs and values"],
      ["Recorder removes IDs and values", "Compare with the .jsonl file"],
    ],
  ],
  "reference/tools/qualification/workerd": [
    [
      ["cases.mjs", "workerd"],
      ["cases.mjs", "Cellule on Node.js and embedded V8"],
      ["Equivalent Rust and Python programs", "Cellule"],
      ["workerd", "reference.json"],
      ["Cellule on Node.js and embedded V8", "Compare"],
      ["Cellule", "Compare"],
      ["reference.json", "Compare"],
    ],
  ],
  "reference/tools/rpc": [
    [
      ["counter.proto", "Rust"],
      ["counter.proto", "Python"],
      ["counter.proto", "V8"],
      ["counter.proto", "Node.js"],
      ["Rust", "Suite runs every caller and provider pair"],
      ["Python", "Suite runs every caller and provider pair"],
      ["V8", "Suite runs every caller and provider pair"],
      ["Node.js", "Suite runs every caller and provider pair"],
      ["Suite runs every caller and provider pair", "JSON report"],
      ["JSON report", "Auditor script"],
    ],
  ],
  "reference/tools/sandbox/cloudflare-v1": [
    [
      ["Rust test", "Cellule host and Node.js"],
      ["Cellule host and Node.js", "Published Sandbox SDK"],
      ["Published Sandbox SDK", "Native container exec"],
      ["Native container exec", "sandbox-shim in the container"],
      [
        "sandbox-shim in the container",
        "Network helper",
        "Backups and intercepted HTTPS",
      ],
      ["Network helper", "Cellule host and Node.js"],
    ],
  ],
  "reference/tools/sandbox/compat": [
    [
      ["Pinned packages, examples and image", "inventory.mjs verifies them"],
      ["inventory.mjs verifies them", "build.mjs bundles the fixtures"],
      [
        "build.mjs bundles the fixtures",
        "Native tests with a local engine stand-in",
      ],
      ["build.mjs bundles the fixtures", "Opt-in test with the real image"],
    ],
  ],
  "reference/tools/sandbox/egress": [
    [
      ["qualify.py", "1. Kernel checks"],
      ["qualify.py", "2. Helper checks"],
      ["qualify.py", "3. Retirement checks"],
      ["qualify.py", "4. Engine checks"],
      ["1. Kernel checks", "Peer container on a private network"],
      ["2. Helper checks", "Peer container on a private network"],
      ["4. Engine checks", "Application and helper containers"],
    ],
  ],
  "languages/typescript": [
    [
      ["Client", "Your fetch handler"],
      [
        "Your fetch handler",
        "Counter cell: alice",
        "ctx.cell('COUNTERS', 'alice')",
      ],
      ["Counter cell: alice", "Its own SQLite database", "ctx.storage"],
      ["Its own SQLite database", "Output gate", "Durability proof"],
      ["Output gate", "Client"],
    ],
  ],
};
