// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
// Rendered to static SVG by the content build. Share only where an example
// demonstrates the same contract as its primitive.
type Diagram = [caption: string, alt: string, source: string];
const guides: Record<string, Diagram> = {
  "primitives/cell-queue": [
    "One cell owns both the job and its result",
    "The order and job commit together. Expiring a lease permits another attempt. Acknowledgement commits with the invoice.",
    `graph TD
 A[Confirm order and enqueue] --> B[Pending job]
 B --> C[Lease to owning cell]
 C -->|Lease expires| B
 C --> D[Save invoice and acknowledge]`,
  ],
  "primitives/handlers": [
    "How an event reaches application code",
    "The runtime creates the cell from its factory and passes invocation and context to the handler.",
    `sequenceDiagram
 Runtime->>Factory: Activate named cell
 Factory-->>Runtime: Cell instance
 Runtime->>Cell: Context and invocation
 Cell-->>Runtime: Output`,
  ],
  "primitives/cells": [
    "When bindings share a name",
    "Two bindings to the same class resolve cart 42 together. A separate class has a different cell.",
    `graph LR
 A[CARTS] --> C[Cart class]
 B[CART_ALIAS] --> C
 C --> D[Cart 42]
 E[ROOMS] --> F[Room class]
 F --> G[Room 42]`,
  ],
  "primitives/consensus": [
    "Commands change state. Queries pin a version.",
    "A command replicates a private change before publication. A query reads an admitted version.",
    `graph TD
 A[Ready leader] -->|Command| B[Private image]
 B --> C[Commit in group]
 C --> D[Publish state and receipt]
 A -->|Query| E[Pin admitted version]
 E --> F[Read result]`,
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
    "Two services, two owners",
    "The API resolves its ledger binding and calls the owning service. A retry uses the original request identity.",
    `sequenceDiagram
 Client->>API: Credit with request ID
 API->>Ledger: Call through binding
 Ledger->>Ledger: Commit and save receipt
 Ledger-->>API: Result
 API-->>Client: Reply`,
  ],
  "primitives/limits": [
    "Where work meets a limit",
    "Host admission gates the invocation. Nested work can hit its own budget after a local change.",
    `graph TD
 A{Request admitted?} -->|No| B[Overload]
 A -->|Yes| C[Handler changes state]
 C --> D{Subrequest budget?}
 D -->|Available| E[Call service]
 D -->|Exhausted| F[Check saved changes]`,
  ],
  "primitives/storage": [
    "One activation owns the handle",
    "Key and SQL operations through local storage share the activation’s SQLite database.",
    `graph TD
 A[Active cell] --> B[Storage handle]
 B --> C[JSON and clone values]
 B --> D[SQL rows]
 C --> E[(Cell SQLite)]
 D --> E`,
  ],
  "primitives/cell-storage": [
    "Which writes share a transaction?",
    "The cell transaction covers opted-in local KV and SQL. Bound storage has a separate owner.",
    `graph TD
 H[Handler] --> T[Cell transaction]
 T --> A[Local KV]
 T --> B[Local SQL]
 A --> C[(Cell SQLite)]
 B --> C
 H --> D[Binding]
 D --> E[(External database)]`,
  ],
  "primitives/event-log": [
    "Reading within retained history",
    "A valid cursor returns a bounded page and continuation. An expired cursor requires resynchronization.",
    `graph TD
 A[Opaque cursor] --> B{Inside retained history?}
 B -->|Yes| C[Read one page]
 C --> D[Next cursor]
 B -->|No| E[Resync from state]`,
  ],
  "primitives/filesystem": [
    "Files and records in one commit",
    "A transaction updates the file and its metadata together. Failure rolls back participating changes.",
    `sequenceDiagram
 Handler->>Transaction: Update record
 Handler->>Transaction: Write file with tx.fs
 Transaction->>SQLite: Commit both changes
 SQLite-->>Handler: Local result`,
  ],
  "primitives/sql": [
    "Choose a statement contract",
    "Bind parameters before running the statement. A result limit does not turn a write into a read.",
    `graph TD
 Q[Query and parameters] --> R{Intent}
 R -->|Read only| S[prepare_read_only]
 R -->|Mutation| W[Prepare write]
 S --> A[Bind and read rows]
 W --> B[Bind and execute]
 B --> C[Check rows and metadata]`,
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
    `graph TD
 A[Handler] --> B[Reply to caller]
 A --> C[Tracked future]
 C --> D{Process survives?}
 D -->|Yes| E[Finish and drain]
 D -->|No| F[Work can be lost]`,
  ],
  "primitives/cron": [
    "One receipt per scheduled period",
    "The scheduled time supplies the period key. An existing key allows a duplicate trigger to skip work.",
    `graph TD
 A[Scheduled time] --> B[Derive period key]
 B --> C{Already processed?}
 C -->|Yes| D[Reuse receipt]
 C -->|No| E[Commit job and receipt]`,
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
    `stateDiagram-v2
 [*] --> Started
 Started --> Checkpointed: Save report
 Checkpointed --> Waiting: Durable wait
 Waiting --> Publishing: Resume
 Publishing --> Complete: Save result
 Complete --> [*]`,
  ],
  "primitives/event-stream": [
    "Subscribers advance independently",
    "Two subscribers track their own positions. An inspection read leaves both unchanged.",
    `graph TD
 E[Typed event stream] --> S[Subscriber A]
 E --> T[Subscriber B]
 E --> U[Inspect page]
 S --> A[Through event 8]
 T --> B[Through event 5]
 U --> C[No settlement]`,
  ],
  "primitives/subscriptions": [
    "What makes a batch safe to acknowledge?",
    "The subscriber saves the effect with its inbox receipt, syncs storage and acknowledges the leased batch.",
    `sequenceDiagram
 Consumer->>Stream: Acquire batch
 Stream-->>Consumer: Batch and lease
 Consumer->>Storage: Save effect and inbox
 Consumer->>Storage: Sync
 Storage-->>Consumer: Proof
 Consumer->>Stream: Acknowledge this batch`,
  ],
  "primitives/http": [
    "Bound both sides of a fetch",
    "Check method and body size on ingress. Outbound policy and deadlines also cover response consumption.",
    `graph TD
 A[HTTP request] --> B{Method allowed?}
 B -->|No| C[Reject]
 B -->|Yes| D[Read bounded body]
 D --> E[Fetch under policy]
 E --> F[Consume or cancel body]`,
  ],
  "primitives/events": [
    "What cancellation releases",
    "The abort signal cancels pending readers and work. A prior commit still needs reconciliation.",
    `graph TD
 A[Disconnect] --> C[Abort signal]
 B[Timeout] --> C
 C --> D[Cancel readers]
 C --> E[Stop pending work]
 C --> F[Check prior writes]`,
  ],
  "primitives/websocket": [
    "Connection and cell lifetimes",
    "A connection upgrades, exchanges frames and can hibernate. On reconnect the client resumes from durable state.",
    `stateDiagram-v2
 [*] --> Open: Upgrade
 Open --> Hibernating: Idle
 Hibernating --> Open: Message
 Open --> Closed: Disconnect
 Closed --> Open: Reconnect`,
  ],
  "primitives/sockets": [
    "Two directions on one connection",
    "A local write and a peer acknowledgement are separate events. A read can continue after sending ends.",
    `sequenceDiagram
 Client->>Peer: Open socket
 Client->>Peer: Write bytes
 Client->>Peer: Finish sending
 Peer-->>Client: Read response
 Peer-->>Client: End of stream`,
  ],
  "primitives/assets": [
    "Which handler serves a path?",
    "An asset-first example serves manifest matches directly. On a miss, the worker can choose a fallback.",
    `graph TD
 A[Asset-first route] --> B{Manifest match?}
 B -->|Yes| C[Static asset]
 B -->|No| D[Worker route]
 D --> E[Asset binding]
 D --> F[Dynamic response]`,
  ],
  "primitives/cache": [
    "A cache put drains the response",
    "A put validates and consumes the body. A later miss requires a fresh origin response.",
    `sequenceDiagram
 App->>Cache: Put response
 Cache->>Cache: Validate and drain body
 Cache-->>App: Success
 App->>Cache: Match
 Cache-->>App: Miss
 App->>Origin: Fetch fresh response`,
  ],
  "primitives/html-rewriter": [
    "Backpressure across an HTML transform",
    "Decoding and selector handlers process the response incrementally. A slow reader slows input.",
    `sequenceDiagram
 Origin->>Rewriter: HTML chunk
 Rewriter->>Rewriter: Decode and apply selectors
 Rewriter->>Reader: Rewritten output
 Reader-->>Rewriter: Capacity available
 Rewriter-->>Origin: Read next chunk`,
  ],
  "primitives/values": [
    "What crosses a codec boundary?",
    "Encoded data crosses the boundary. The receiver validates sizes and decodes new owned values.",
    `graph LR
 A[Value] --> B[Encode]
 B --> C[Bytes]
 C --> D{Valid?}
 D -->|Yes| E[Owned value]
 D -->|No| F[Typed error]`,
  ],
  "primitives/loader": [
    "Inputs to a worker instance",
    "The host supplies compiled code, selected bindings and startup properties within its loader budget.",
    `graph TD
 A[Compiled worker] --> D[Host loader]
 B[Allowed bindings] --> D
 C[Startup properties] --> D
 D --> E[Worker instance]`,
  ],
  "primitives/facets": [
    "A parent owns its children",
    "The same parent can host different child identities. Each facet is tied to that parent’s lifecycle.",
    `graph TD
 A[Parent cell] -->|Owns| B[Child alpha]
 A -->|Owns| C[Child beta]
 D[Registered class] --> B
 D --> C`,
  ],
  "primitives/containers": [
    "Forward traffic after readiness",
    "The provider starts a workload. The caller waits for a ready port before forwarding traffic.",
    `sequenceDiagram
 Cell->>Provider: Start workload
 Provider->>Process: Launch
 Process-->>Provider: Port ready
 Provider-->>Cell: Ready
 Cell->>Process: Forward request`,
  ],
  "primitives/sandbox": [
    "Match work to a provider",
    "A workload needs a compatible provider. Execution stays separate from the cell journal.",
    `graph TD
 A[Process and file needs] --> C{Provider supports both?}
 B[Network requirements] --> C
 C -->|No| D[Reject workload]
 C -->|Yes| E[Run bounded work]
 E --> F[Journal result in cell]`,
  ],
  "start/overview": [
    "From application code to a fleet",
    "A stable name resolves through placement to the serving node. Different cells can run on different nodes.",
    `graph TD
 A[Application] -->|Cart 42| B[Resolve cell]
 A -->|Cart 91| B
 C[Control plane] -->|Placement| B
 B --> D[Cart 42 on node A]
 B --> E[Cart 91 on node B]`,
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
    `graph TD
 A[Order transaction] --> B[Order and receipt]
 A --> C[Outbox]
 C --> D[Stream batch]
 D --> E[Subscriber transaction]
 E --> F[Projection and inbox]
 F --> G[Sync and acknowledge]`,
  ],
  "build/streaming": [
    "Choose a response channel",
    "One-way progress can use HTTP server-sent events. Bidirectional sessions can upgrade to WebSocket.",
    `graph TD
 A{Communication pattern} -->|One way| B[HTTP stream]
 B --> C[Progress events]
 A -->|Two way| D[WebSocket upgrade]
 D --> E[Exchange frames]`,
  ],
  "deploy/first-deployment": [
    "Prove a release before sending traffic",
    "A package moves from a local run through staging. A failed readiness or write check stops promotion.",
    `graph TD
 L[Run locally] --> A[Build package]
 A --> B[Install in staging]
 B --> C{Ready?}
 C -->|No| D[Hold rollout]
 C -->|Yes| E{Write and read back?}
 E -->|No| D
 E -->|Yes| F[Review for promotion]`,
  ],
  "deploy/topology": [
    "Separate application and fleet traffic",
    "The public route enters the application. The nodes exchange internal traffic and share a configured storage backend.",
    `graph TD
 P[Public ingress] --> A[Application on A]
 P --> B[Application on B]
 A <-->|Fleet traffic| B
 A --> C[(Recovery storage)]
 B --> C`,
  ],
  "examples/raft-counter": [
    "Two counters share one log",
    "One leader orders both counters and replicates to two followers. Each counter retains a separate image and receipt history.",
    `graph TD
 A[Counter one] --> L[Group leader]
 B[Counter two] --> L
 L -->|Replicate log| C[Follower 1]
 L -->|Replicate log| D[Follower 2]
 L -->|After commit| E[Publish affected cell]`,
  ],
  "examples/raft-effects": [
    "A retry after leader replacement",
    "The receiver saves a receipt with its effect and can return it when the replacement retries.",
    `sequenceDiagram
 Leader->>Leader: Commit effect intent
 Leader->>Receiver: Signed request
 Receiver->>Receiver: Save effect and receipt
 Replacement->>Receiver: Retry same identity
 Receiver-->>Replacement: Saved result`,
  ],
  "examples/durable-agent": [
    "Resume an interrupted decision",
    "An alarm wakes the agent. Its checkpoint determines which bounded action remains.",
    `stateDiagram-v2
 [*] --> Decide
 Decide --> Execute: Pick operation
 Execute --> Checkpoint: Save progress
 Checkpoint --> Waiting: Schedule alarm
 Waiting --> Decide: Wake and resume
 Checkpoint --> Complete: Goal reached`,
  ],
  "examples/transactional-outbox": [
    "The application owns the publication loop",
    "A transaction saves an order and obligation. The application publishes through a queue and the receiver deduplicates.",
    `graph TD
 A[Order transaction] --> B[Order saved]
 A --> C[Pending obligation]
 C --> D[Publication loop]
 D --> E[Queue]
 E --> F[Consumer receipt]`,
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
    `graph TD
 A[Repository command] --> B{Known ID?}
 B -->|New| C[Issue, activity and receipt]
 B -->|Known| D{Same input?}
 D -->|Yes| E[Reuse result]
 D -->|No| F[Conflict]`,
  ],
  "design/multi-raft/cell-groups": [
    "What shares a failure boundary?",
    "The group orders multiple logical cells. Each cell keeps its own image, versions and receipts.",
    `graph TD
 A[Shared Raft log] --> B[Cell alpha]
 A --> C[Cell beta]
 B --> D[Alpha image and receipts]
 C --> E[Beta image and receipts]`,
  ],
  "design/multi-raft": [
    "Independent replication groups",
    "Two overlapping groups share node B. Each group needs its own majority for a new command.",
    `graph TD
 G[Group 1] --> A[Node A]
 G --> B[Node B]
 G --> C[Node C]
 H[Group 2] --> B
 H --> D[Node D]
 H --> E[Node E]`,
  ],
};

export const diagrams: Partial<Record<string, Diagram>> = {
  ...guides,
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
