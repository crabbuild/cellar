// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
// Rendered to static SVG by the content build. Share only where an example
// demonstrates the same contract as its primitive.
import { readingFlows } from "./reading-flows.ts";
import { systems, type SystemMap } from "./systems.ts";
export type Connection = [
  from: string,
  to: string,
  label?: string,
  direction?: "↔" | "←" | "—",
];
export type Flow = Connection[];
export type Sequence = `sequenceDiagram${string}`;
type Diagram = [
  caption: string,
  alt: string,
  source: Sequence | Flow | SystemMap,
];
const guides: Record<string, Diagram> = {
  architecture: [
    systems.runtime.title,
    "Ownership and liveness govern admission. The owner runs the handler and holds the response until a proof covers the write.",
    systems.runtime,
  ],
  "primitives/cell-queue": [
    "One cell owns both the job and its result",
    "The order and job commit together. Expiring a lease permits another attempt. Acknowledgement commits with the invoice.",
    [
      ["Order transaction", "Pending job", "enqueue_at"],
      ["Pending job", "Lease pending job"],
      ["Lease pending job", "Pending job", "Lease expires"],
      ["Lease pending job", "Save invoice and acknowledge"],
    ],
  ],
  "primitives/handlers": [
    "How an event reaches application code",
    "The runtime creates the cell from its factory and passes invocation and context to the handler.",
    `sequenceDiagram
 Runtime->>Factory: Create registered class
 Factory-->>Runtime: Cell instance
 Runtime->>Cell: invoke · Context + Invocation
 Cell-->>Runtime: Output`,
  ],
  "primitives/cells": [
    "How a binding reaches a named cell",
    "CARTS selects Cart. Each cart name gets its own SQLite database. COUNTERS and COUNTER_ALIAS share Counter, while OTHER_COUNTERS selects a separate class.",
    [
      ["CARTS", "Cart"],
      ["Cart", "Cart · 42", "get_by_name"],
      ["Cart", "Cart · 43", "get_by_name"],
      ["COUNTERS", "Counter"],
      ["COUNTER_ALIAS", "Counter"],
      ["OTHER_COUNTERS", "OtherCounter"],
      ["Counter", "Counter · demo", "get_by_name"],
      ["OtherCounter", "OtherCounter · demo", "get_by_name"],
      ["Counter · demo", "Shared count"],
      ["OtherCounter · demo", "Separate count"],
    ],
  ],
  "primitives/consensus": [
    "Commands change state. Queries pin a version.",
    "A command updates a private image. A reply requires publication and a matching receipt. A query runs against the version its read policy admits.",
    [
      ["Command ID + input", "on_command"],
      ["on_command", "Propose private changes"],
      ["Propose private changes", "Commit and apply", "Majority"],
      ["Commit and apply", "Publish cell version"],
      ["Publish cell version", "Check receipt and proof"],
      ["Query + read policy", "Check read authority"],
      ["Check read authority", "Pin admitted image"],
      ["Pin admitted image", "on_query"],
    ],
  ],
  "primitives/rpc": [
    "POST /rpc/alpha · counter example",
    "The endpoint calls increment with an empty argument array. The owner updates count in one SQLite transaction. The reply waits at the output gate before returning as JSON.",
    `sequenceDiagram
 Caller->>Router: POST /rpc/alpha
 Router->>Owner: COUNTERS · alpha
 Owner->>Counter: increment with []
 Counter->>SQLite: Read and add one
 SQLite-->>Counter: Commit count
 Counter-->>Owner: RPC result
 Owner-->>Router: After output gate
 Router-->>Caller: JSON count`,
  ],
  "primitives/service": [
    "How LEDGER forwards a request",
    "The API passes the HTTP request to the ledger service. Its counter handler resolves the cell and returns the HTTP response through the API.",
    `sequenceDiagram
 Client->>API: POST /counters/alpha
 API->>Ledger: LEDGER.fetch
 Ledger->>Counter: COUNTERS · alpha
 Counter->>Counter: Commit increment
 Counter-->>Ledger: HTTP count
 Ledger-->>API: Forward response
 API-->>Client: Return HTTP`,
  ],
  "primitives/limits": [
    "Where work meets a limit",
    "Host admission gates the invocation. Nested work can hit its own budget after a local change.",
    [
      ["Request admitted?", "Overload", "No"],
      ["Request admitted?", "Handler changes state", "Yes"],
      ["Handler changes state", "Subrequest budget?"],
      ["Subrequest budget?", "Call service", "Available"],
      ["Subrequest budget?", "Check saved changes", "Exhausted"],
    ],
  ],
  "primitives/storage": [
    "One activation owns the handle",
    "Key and SQL operations through local storage share the activation’s SQLite database.",
    [
      ["Active cell", "Storage handle", "context.storage"],
      ["Storage handle", "JSON values", "get_json"],
      ["Storage handle", "SQL rows", "sql"],
      ["JSON values", "Cell SQLite"],
      ["SQL rows", "Cell SQLite"],
    ],
  ],
  "primitives/cell-storage": [
    "Which writes share a transaction?",
    "The cell transaction covers opted-in local KV and SQL. Bound storage has a separate owner.",
    systems.storage,
  ],
  "primitives/event-log": [
    "Reading within retained history",
    "A valid cursor returns a bounded page and continuation. An expired cursor requires resynchronization.",
    [
      ["Opaque cursor", "Inside retained history?", "event_log"],
      ["Inside retained history?", "Read one page", "Yes"],
      ["Read one page", "Next cursor"],
      ["Inside retained history?", "Resync from state", "No"],
    ],
  ],
  "primitives/filesystem": [
    "Files and records in one commit",
    "A transaction updates the file and its metadata together. Failure rolls back participating changes.",
    `sequenceDiagram
 Handler->>Transaction: Increment entries
 Handler->>Transaction: Append via tx.fs
 Handler->>Transaction: Save receipt
 Transaction->>SQLite: Commit together
 SQLite-->>Handler: Local commit
 Handler->>SQLite: Sync before reply`,
  ],
  "primitives/sql": [
    "Choose a statement contract",
    "Bind parameters before running the statement. A result limit does not turn a write into a read.",
    [
      ["Query and parameters", "Intent"],
      ["Intent", "prepare_read_only", "Read only"],
      ["Intent", "Prepare write", "Mutation"],
      ["prepare_read_only", "Bind and read rows"],
      ["Prepare write", "Execute statement", "bind_json"],
      ["Execute statement", "Check rows and metadata"],
    ],
  ],
  "primitives/kv": [
    "Listing keys before expiry",
    "Paged reads continue from an opaque cursor. A key may expire between requests.",
    `sequenceDiagram
 App->>KV: Put bytes, metadata and TTL
 App->>KV: List prefix with limit
 KV-->>App: Keys and continuation
 KV->>KV: Key expires
 App->>KV: Read that key
 KV-->>App: Missing`,
  ],
  "primitives/blob": [
    "Reference only a verified upload",
    "Upload the bytes and verify the object before saving its identity in the cell.",
    `sequenceDiagram
 App->>Bucket: Upload parts
 Bucket-->>App: Object metadata
 App->>Bucket: Verify object
 Bucket-->>App: Verified identity
 App->>Cell: Store object reference`,
  ],
  "primitives/background": [
    "A reply can precede completion",
    "An event tracks wait_until work after the response. A process failure can interrupt it.",
    [
      ["Handler", "Reply to caller"],
      ["Handler", "Tracked future", "wait_until"],
      ["Tracked future", "Process survives?"],
      ["Process survives?", "Finish and drain", "Yes"],
      ["Process survives?", "Work can be lost", "No"],
    ],
  ],
  "primitives/cron": [
    "One increment per scheduled occurrence",
    "The handler combines the cron expression and scheduled time. A retry sends the same key to the cron-ticks cell.",
    [
      ["Invocation · Scheduled", "cron + scheduled_ms"],
      ["cron + scheduled_ms", "Counter · cron-ticks", "increment_once"],
      ["Counter · cron-ticks", "Key recorded?"],
      ["Key recorded?", "Keep current count", "Yes"],
      ["Key recorded?", "Commit key and count", "No"],
    ],
  ],
  "primitives/cell-workflow": [
    "A revision protects the transition",
    "Matching revisions permit the change. A conflict requires rereading before making a new decision.",
    `sequenceDiagram
 Worker->>Cell: Read instance
 Cell-->>Worker: Revision 7
 Peer->>Cell: Advance from 7 to 8
 Worker->>Cell: Transition expecting 7
 Cell-->>Worker: Revision conflict
 Worker->>Cell: Reread before deciding`,
  ],
  "primitives/workflow": [
    "Resume from the journal",
    "A report checkpoints progress and waits durably. A resumed run reuses the completed step.",
    [
      ["Start", "Started"],
      ["Started", "Checkpointed", "prepare-report"],
      ["Checkpointed", "Waiting", "delivery-delay"],
      ["Waiting", "Publishing", "publish-report"],
      ["Publishing", "Complete", "Save result"],
      ["Complete", "End"],
    ],
  ],
  "primitives/event-stream": [
    "Subscribers advance independently",
    "Two subscribers track their own positions. An inspection read leaves both unchanged.",
    [
      ["Source transaction", "Typed event stream", "emit"],
      ["Typed event stream", "Subscriber A"],
      ["Typed event stream", "Subscriber B"],
      ["Typed event stream", "Inspect page"],
      ["Subscriber A", "Through event 8"],
      ["Subscriber B", "Through event 5"],
      ["Inspect page", "No settlement"],
    ],
  ],
  "primitives/subscriptions": [
    "What makes a batch safe to acknowledge?",
    "The subscriber saves the effect with its inbox receipt, syncs storage and acknowledges the leased batch.",
    `sequenceDiagram
 Consumer->>Stream: next · lease records
 Stream-->>Consumer: Batch and lease
 Consumer->>Storage: tx.inbox · accept record
 Storage->>Storage: Project only fresh orders
 Consumer->>Storage: db.sync
 Storage-->>Consumer: Durability proof
 Consumer->>Stream: batch.ack
 Stream->>Stream: Advance checkpoint`,
  ],
  "primitives/http": [
    "Bound both sides of a fetch",
    "Check method and body size on ingress. Outbound policy and deadlines also cover response consumption.",
    [
      ["HTTP request", "Method allowed?"],
      ["Method allowed?", "Reject", "No"],
      ["Method allowed?", "Read bounded body", "Yes"],
      ["Read bounded body", "Fetch under policy"],
      ["Fetch under policy", "Consume or cancel body"],
    ],
  ],
  "primitives/events": [
    "What cancellation releases",
    "The abort signal cancels pending readers and work. A prior commit still needs reconciliation.",
    [
      ["Disconnect", "Request abort signal"],
      ["Timeout", "Request abort signal"],
      ["Request abort signal", "Cancel readers"],
      ["Request abort signal", "Stop pending work"],
      ["Request abort signal", "Check prior writes"],
    ],
  ],
  "primitives/websocket": [
    "Connection and cell lifetimes",
    "A connection upgrades, exchanges frames and can hibernate. On reconnect the client resumes from durable state.",
    [
      ["Start", "Open", "websocket_pair"],
      ["Open", "Hibernating", "Idle after accept_hibernating"],
      ["Hibernating", "Open", "Message"],
      ["Open", "Closed", "Disconnect"],
      ["Closed", "Open", "Reconnect"],
    ],
  ],
  "primitives/sockets": [
    "Two directions on one connection",
    "A local write and a peer acknowledgement are separate events. A read can continue after sending ends.",
    `sequenceDiagram
 Client->>Peer: connect
 Peer-->>Client: Socket opened
 Client->>Peer: Write bytes
 Client->>Peer: Finish sending
 Peer-->>Client: Read response
 Peer-->>Client: End of stream`,
  ],
  "primitives/assets": [
    "Which handler serves a path?",
    "An asset-first example serves manifest matches directly. On a miss, the worker can choose a fallback.",
    [
      ["Asset-first route", "Manifest match?"],
      ["Manifest match?", "Static asset", "Yes"],
      ["Manifest match?", "Worker route", "No"],
      ["Worker route", "ASSETS binding", "fetch"],
      ["Worker route", "Dynamic response"],
    ],
  ],
  "primitives/cache": [
    "A cache put drains the response",
    "A put validates and consumes the body. A later miss requires a fresh origin response.",
    `sequenceDiagram
 App->>Cache: Open named cache
 App->>Cache: Put response
 Cache->>Cache: Validate and drain body
 Cache-->>App: Success
 App->>Cache: match_request
 Cache-->>App: Miss
 App->>Origin: Fetch fresh response`,
  ],
  "primitives/html-rewriter": [
    "Backpressure across an HTML transform",
    "Decoding and selector handlers process the response incrementally. A slow reader slows input.",
    `sequenceDiagram
 Origin->>Rewriter: HTML chunk
 Rewriter->>Rewriter: Match element selector
 Rewriter->>Rewriter: set_attribute
 Rewriter->>Reader: Rewritten output
 Reader-->>Rewriter: Capacity available
 Rewriter-->>Origin: Read next chunk`,
  ],
  "primitives/values": [
    "What crosses a codec boundary?",
    "Encoded data crosses the boundary. The receiver validates sizes and decodes new owned values.",
    [
      ["Value", "Encode"],
      ["Encode", "Bytes"],
      ["Bytes", "Valid?"],
      ["Valid?", "Owned value", "Yes"],
      ["Valid?", "Typed error", "No"],
    ],
  ],
  "primitives/loader": [
    "Inputs to a worker instance",
    "The host supplies compiled code, selected bindings and startup properties within its loader budget.",
    [
      ["Compiled worker", "Host loader"],
      ["Allowed bindings", "Host loader"],
      ["Startup properties", "Host loader"],
      ["Host loader", "Worker instance", "load"],
      ["Worker instance", "Resolve cell_class"],
    ],
  ],
  "primitives/facets": [
    "A parent owns its children",
    "The same parent can host different child identities. Each facet is tied to that parent’s lifecycle.",
    [
      ["Parent cell", "Child alpha", "facets.get"],
      ["Parent cell", "Child beta", "facets.get"],
      ["Registered class", "Child alpha"],
      ["Registered class", "Child beta"],
    ],
  ],
  "primitives/containers": [
    "Forward traffic after readiness",
    "The provider starts a workload. The caller waits for a ready port before forwarding traffic.",
    `sequenceDiagram
 Cell->>Cell: Lock and check running
 Cell->>Provider: Start if stopped
 Provider->>Process: Launch
 Cell->>Provider: wait_ready · 20 s limit
 Process-->>Provider: Port 8080 ready
 Provider-->>Cell: Ready
 Cell->>Process: Forward request`,
  ],
  "primitives/sandbox": [
    "Match work to a provider",
    "A workload needs a compatible provider. Execution stays separate from the cell journal.",
    [
      ["Process and file needs", "Provider supports both?"],
      ["Network requirements", "Provider supports both?"],
      ["Provider supports both?", "Reject workload", "No"],
      ["Provider supports both?", "Run bounded work", "Yes"],
      ["Run bounded work", "Journal result in cell"],
    ],
  ],
  "start/overview": [
    "From application code to a fleet",
    "A stable name resolves through placement to the serving node. Different cells can run on different nodes.",
    [
      ["Application", "Resolve cell", "Cart 42"],
      ["Application", "Resolve cell", "Cart 91"],
      ["Control plane", "Resolve cell", "Placement"],
      ["Resolve cell", "Cart 42 on node A"],
      ["Resolve cell", "Cart 91 on node B"],
    ],
  ],
  "concepts/modeling": [
    "Reserve inventory across orders",
    "Two orders ask the same stock cell to check and reserve inventory. Each order records its result independently.",
    `sequenceDiagram
 OrderA->>Stock: Reserve last item
 Stock->>Stock: Check and commit
 Stock-->>OrderA: Reserved
 OrderB->>Stock: Reserve same item
 Stock-->>OrderB: Out of stock`,
  ],
  "architecture/overview": [
    "How the actor releases a bucket-backed write",
    "The actor sends a durability event to on_event. The core requests an ownership check. The adapter verifies the same node and epoch before the core permits release.",
    `sequenceDiagram
 Actor->>Core: DurableReached
 Core-->>Actor: VerifyOwnership
 Actor->>Store: Read owner record
 Store-->>Actor: Node and epoch
 Actor->>Core: OwnershipVerified
 Core-->>Actor: Release held output`,
  ],
  "build/event-delivery": [
    "Two local transactions and a delivery",
    "The source commits an order with its outbox. A subscriber commits its own projection and receipt before settlement.",
    systems.delivery,
  ],
  "build/streaming": [
    "Choose a response channel",
    "One-way progress can use HTTP server-sent events. Bidirectional sessions can upgrade to WebSocket.",
    [
      ["Communication pattern", "HTTP stream", "One way"],
      ["HTTP stream", "Progress events", "Await writes"],
      ["Communication pattern", "WebSocket upgrade", "Two way"],
      ["WebSocket upgrade", "Exchange frames", "Accept socket"],
    ],
  ],
  "deploy/first-deployment": [
    "Prove a release before sending traffic",
    "A package moves from a local run through staging. A failed readiness or write check stops promotion.",
    [
      ["Run locally", "Build package"],
      ["Build package", "Install in staging"],
      ["Install in staging", "Ready?"],
      ["Ready?", "Hold rollout", "No"],
      ["Ready?", "Write and read back?", "Yes"],
      ["Write and read back?", "Hold rollout", "No"],
      ["Write and read back?", "Review for promotion", "Yes"],
    ],
  ],
  "deploy/topology": [
    "Separate application and fleet traffic",
    "The public route enters the application. The nodes exchange internal traffic and share a configured storage backend.",
    systems.topology,
  ],
  "examples/raft-counter": [
    "Two counters share one log",
    "One leader orders both counters and replicates to two followers. Each counter retains a separate image and receipt history.",
    [
      ["Counter one", "Group leader"],
      ["Counter two", "Group leader"],
      ["Group leader", "Follower 1", "Replicate log"],
      ["Group leader", "Follower 2", "Replicate log"],
      ["Group leader", "Commit group entry", "2 of 3 voters"],
      ["Commit group entry", "Apply to target cell"],
      ["Apply to target cell", "Publish image and receipt"],
    ],
  ],
  "examples/raft-effects": [
    "A retry after leader replacement",
    "The client retries Emit with the same identity and delta. It checks the saved S3 receipt and uses strong reads to verify one delivery of seven.",
    `sequenceDiagram
 Client->>Leader: Emit +7 · command 2
 Leader-->>Client: S3 receipt
 Leader->>Leader: Shut down
 Client->>Successor: Retry +7 · command 2
 Successor-->>Client: Same ID and result
 Client->>Successor: Linearizable read
 Successor-->>Client: One settled effect
 Client->>Receiver: Linearizable read
 Receiver-->>Client: Total is 7`,
  ],
  "examples/durable-agent": [
    "How a job survives between alarms",
    "The first alarm counts words and schedules another wake-up. The next alarm saves a summary. Each step updates the same job record.",
    `sequenceDiagram
 Client->>Cell: Submit text
 Cell->>Storage: Save count stage + alarm
 Alarm->>Cell: Wake in count stage
 Cell->>Storage: Save words + report stage
 Cell->>Alarm: Schedule next wake
 Alarm->>Cell: Wake in report stage
 Cell->>Storage: Save summary · complete`,
  ],
  "examples/transactional-outbox": [
    "Recover a send interrupted by a crash",
    "A pending SQL row and its alarm commit together. A crash after send can repeat the same job ID. The consumer must deduplicate it.",
    [
      ["Order + pending row", "Alarm handler", "tx.set_alarm"],
      ["Alarm handler", "Rearm and read up to 20"],
      ["Rearm and read up to 20", "Send to JOBS", "Stable job ID"],
      ["Send to JOBS", "Alarm handler", "Crash before update"],
      ["Send to JOBS", "Mark order sent", "Success"],
      ["Mark order sent", "Pending rows?"],
      ["Pending rows?", "Delete alarm", "No"],
      ["Pending rows?", "Alarm handler", "Yes"],
    ],
  ],
  "examples/distributed-fleet": [
    "What the failure drill compares",
    "After retiring the owner and recovering, the client checks the restored values against acknowledged writes.",
    `sequenceDiagram
 Client->>Owner: Mutate cell
 Owner-->>Client: Success
 Client->>Client: Record acknowledged value
 Replacement->>Replacement: Recover required history
 Client->>Replacement: Read same cell
 Replacement-->>Client: Compare with ledger`,
  ],
  "examples/repository": [
    "Commit issue activity with its receipt",
    "A fresh operation records the issue and activity together. A retry checks the saved input.",
    [
      ["Repository command", "Known ID?", "Hash normalized input"],
      ["Known ID?", "Issue, activity and receipt", "New"],
      ["Known ID?", "Same input?", "Known"],
      ["Same input?", "Reuse result", "Yes"],
      ["Same input?", "Conflict", "No"],
    ],
  ],
  "design/multi-raft/cell-groups": [
    "What shares a failure boundary?",
    "The group orders multiple logical cells. Each cell keeps its own image, versions and receipts.",
    [
      ["Shared Raft log", "Cell alpha"],
      ["Shared Raft log", "Cell beta"],
      ["Cell alpha", "Alpha image and receipts", "Version A"],
      ["Cell beta", "Beta image and receipts", "Version B"],
    ],
  ],
  "design/multi-raft": [
    "Independent replication groups",
    "Two overlapping groups share node B. Each group needs its own majority for a new command.",
    [
      ["Group 1 · 2 of 3", "Node A"],
      ["Group 1 · 2 of 3", "Node B"],
      ["Group 1 · 2 of 3", "Node C"],
      ["Group 2 · 2 of 3", "Node B"],
      ["Group 2 · 2 of 3", "Node D"],
      ["Group 2 · 2 of 3", "Node E"],
    ],
  ],
};

export const diagrams: Partial<Record<string, Diagram>> = {
  ...guides,
  ...readingFlows,
  "examples/bindings": guides["primitives/cells"],
  "examples/rpc": guides["primitives/rpc"],
  "examples/team-services": guides["primitives/service"],
  "examples/filesystem": guides["primitives/filesystem"],
  "examples/kv": guides["primitives/kv"],
  "examples/blob": guides["primitives/blob"],
  "examples/async": guides["primitives/background"],
  "examples/cron": guides["primitives/cron"],
  "examples/workflow": guides["primitives/workflow"],
  "examples/wsecho": guides["primitives/websocket"],
  "examples/static-assets": guides["primitives/assets"],
  "examples/facets": guides["primitives/facets"],
  "examples/native-container": guides["primitives/containers"],
  "examples/sandbox": guides["primitives/sandbox"],
};
