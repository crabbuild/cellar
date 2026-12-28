// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
// Rendered to static SVG by the content build. Share only where an example
// demonstrates the same contract as its primitive.
type Diagram = [caption: string, alt: string, source: string];
const guides: Record<string, Diagram> = {
  "primitives/cell-queue": [
    "One cell owns both the job and its result",
    "The order and job commit together. Expiring a lease permits another attempt. Acknowledgement commits with the invoice.",
    `graph TD
 A[Order transaction] -->|enqueue_at| B[Pending job]
 B --> C[Lease pending job]
 C -->|Lease expires| B
 C --> D[Save invoice and acknowledge]`,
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
    "Two aliases, one counter",
    "COUNTERS and COUNTER_ALIAS share the Counter named demo. OTHER_COUNTERS resolves demo in a separate class with its own SQLite count.",
    `graph TD
 A[COUNTERS] --> C[Counter]
 B[COUNTER_ALIAS] --> C
 E[OTHER_COUNTERS] --> F[OtherCounter]
 C -->|get_by_name| D[Counter · demo]
 F -->|get_by_name| G[OtherCounter · demo]
 D --> H[(Shared count)]
 G --> I[(Separate count)]`,
  ],
  "primitives/consensus": [
    "Commands change state. Queries pin a version.",
    "A command updates a private image. A reply requires publication and a matching receipt. A query runs against the version its read policy admits.",
    `graph TD
 A[Command ID + input] --> B[on_command]
 B --> C[Propose private changes]
 C -->|Majority| D[Commit and apply]
 D --> E[Publish cell version]
 E --> F[Check receipt and proof]
 Q[Query + read policy] --> R[Check read authority]
 R --> S[Pin admitted image]
 S --> T[on_query]`,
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
 A[Active cell] -->|context.storage| B[Storage handle]
 B -->|get_json| C[JSON values]
 B -->|sql| D[SQL rows]
 C --> E[(Cell SQLite)]
 D --> E`,
  ],
  "primitives/cell-storage": [
    "Which writes share a transaction?",
    "The cell transaction covers opted-in local KV and SQL. Bound storage has a separate owner.",
    `graph TD
 H[Handler] --> T[Cell transaction]
 T -->|tx.kv| A[Local KV]
 T -->|tx.sql| B[Local SQL]
 T -->|tx.fs| F[Local files]
 F --> C
 A --> C[(Cell SQLite)]
 B --> C
 H --> D[Binding]
 D --> E[(External database)]`,
  ],
  "primitives/event-log": [
    "Reading within retained history",
    "A valid cursor returns a bounded page and continuation. An expired cursor requires resynchronization.",
    `graph TD
 A[Opaque cursor] -->|event_log| B{Inside retained history?}
 B -->|Yes| C[Read one page]
 C --> D[Next cursor]
 B -->|No| E[Resync from state]`,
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
    `graph TD
 Q[Query and parameters] --> R{Intent}
 R -->|Read only| S[prepare_read_only]
 R -->|Mutation| W[Prepare write]
 S --> A[Bind and read rows]
 W -->|bind_json| B[Execute statement]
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
 A -->|wait_until| C[Tracked future]
 C --> D{Process survives?}
 D -->|Yes| E[Finish and drain]
 D -->|No| F[Work can be lost]`,
  ],
  "primitives/cron": [
    "One increment per scheduled occurrence",
    "The handler combines the cron expression and scheduled time. A retry sends the same key to the cron-ticks cell.",
    `graph TD
 A[Invocation · Scheduled] --> B[cron + scheduled_ms]
 B -->|increment_once| C[Counter · cron-ticks]
 C --> D{Key recorded?}
 D -->|Yes| E[Keep current count]
 D -->|No| F[Commit key and count]`,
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
 Started --> Checkpointed: prepare-report
 Checkpointed --> Waiting: delivery-delay
 Waiting --> Publishing: publish-report
 Publishing --> Complete: Save result
 Complete --> [*]`,
  ],
  "primitives/event-stream": [
    "Subscribers advance independently",
    "Two subscribers track their own positions. An inspection read leaves both unchanged.",
    `graph TD
 D[Source transaction] -->|emit| E[Typed event stream]
 E --> S[Subscriber A]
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
 A[Disconnect] --> C[Request abort signal]
 B[Timeout] --> C
 C --> D[Cancel readers]
 C --> E[Stop pending work]
 C --> F[Check prior writes]`,
  ],
  "primitives/websocket": [
    "Connection and cell lifetimes",
    "A connection upgrades, exchanges frames and can hibernate. On reconnect the client resumes from durable state.",
    `stateDiagram-v2
 [*] --> Open: websocket_pair
 Open --> Hibernating: Idle after accept_hibernating
 Hibernating --> Open: Message
 Open --> Closed: Disconnect
 Closed --> Open: Reconnect`,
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
    `graph TD
 A[Asset-first route] --> B{Manifest match?}
 B -->|Yes| C[Static asset]
 B -->|No| D[Worker route]
 D -->|fetch| E[ASSETS binding]
 D --> F[Dynamic response]`,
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
 D -->|load| E[Worker instance]
 E --> F[Resolve cell_class]`,
  ],
  "primitives/facets": [
    "A parent owns its children",
    "The same parent can host different child identities. Each facet is tied to that parent’s lifecycle.",
    `graph TD
 A[Parent cell] -->|facets.get| B[Child alpha]
 A -->|facets.get| C[Child beta]
 D[Registered class] --> B
 D --> C`,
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
 C -->|Dispatch| D[Event stream]
 D -->|Batch lease| E[Subscriber transaction]
 E --> F[Projection and inbox]
 F --> G[Prove with db.sync]
 G -->|batch.ack| H[Advance checkpoint]`,
  ],
  "build/streaming": [
    "Choose a response channel",
    "One-way progress can use HTTP server-sent events. Bidirectional sessions can upgrade to WebSocket.",
    `graph TD
 A{Communication pattern} -->|One way| B[HTTP stream]
 B -->|Await writes| C[Progress events]
 A -->|Two way| D[WebSocket upgrade]
 D -->|Accept socket| E[Exchange frames]`,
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
 L -->|2 of 3 voters| E[Commit group entry]
 E --> F[Apply to target cell]
 F --> G[Publish image and receipt]`,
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
    `graph TD
 A[Order + pending row] -->|tx.set_alarm| B[Alarm handler]
 B --> C[Rearm and read up to 20]
 C -->|Stable job ID| D[Send to JOBS]
 D -->|Crash before update| B
 D -->|Success| E[Mark order sent]
 E --> F{Pending rows?}
 F -->|No| G[Delete alarm]
 F -->|Yes| B`,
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
 A[Repository command] -->|Hash normalized input| B{Known ID?}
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
 B -->|Version A| D[Alpha image and receipts]
 C -->|Version B| E[Beta image and receipts]`,
  ],
  "design/multi-raft": [
    "Independent replication groups",
    "Two overlapping groups share node B. Each group needs its own majority for a new command.",
    `graph TD
 G[Group 1 · 2 of 3] --> A[Node A]
 G --> B[Node B]
 G --> C[Node C]
 H[Group 2 · 2 of 3] --> B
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
