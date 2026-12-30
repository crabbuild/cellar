// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
import type { Section } from "../lib/model.ts";

export const learningTasks: Record<string, string> = {
  "concepts/cells": "Name a cell",
  "primitives/handlers": "Write a handler",
  "start/quickstart": "Run a counter",
  "build/transactions": "Save changes",
  "primitives/alarms": "Schedule an alarm",
  "primitives/websocket": "Open a socket",
  "concepts/cellularization": "Place a cell",
  "architecture/multi-raft": "Replicate a write",
  "operate/recovery": "Recover a node",
};

// A short, ordered tour at the top of every collection.
export const tours: Record<Section, string[]> = {
  "": Object.keys(learningTasks),
  start: ["start/overview", "start/quickstart", "examples/native-counter"],
  concepts: [
    "concepts/cellularization",
    "concepts/cells",
    "concepts/modeling",
    "concepts/lifetimes",
  ],
  architecture: [
    "architecture/routing-flow",
    "architecture/write-flow",
    "architecture/multi-raft",
    "architecture/recovery-flow",
  ],
  build: [
    "build/calls",
    "build/transactions",
    "build/background-work",
    "build/event-delivery",
  ],
  durability: [
    "durability/local",
    "durability/bucket",
    "durability/fleet",
    "durability/quorum",
    "durability/s3",
  ],
  primitives: [
    "primitives/handlers",
    "primitives/cells",
    "primitives/storage",
    "primitives/outbox",
    "primitives/subscriptions",
  ],
  languages: [
    "languages/rust",
    "languages/python",
    "languages/javascript",
    "languages/typescript",
  ],
  examples: [
    "examples/native-counter",
    "examples/bindings",
    "examples/repository",
    "examples/raft-counter",
  ],
  deploy: [
    "deploy/embedding",
    "deploy/topology",
    "deploy/security",
    "deploy/packaging",
    "deploy/first-deployment",
  ],
  operate: [
    "operate/observability",
    "operate/runbooks",
    "operate/recovery",
    "operate/readiness",
  ],
  reference: [
    "reference/sdk",
    "reference/cli",
    "reference/configuration",
    "reference/glossary",
  ],
  design: [
    "design/decisions",
    "design/multi-raft",
    "design/multi-raft/cell-groups",
    "design/multi-raft/recovery",
  ],
  contribute: [
    "contribute/templates/application-brief",
    "contribute/templates/service-contract",
    "contribute/templates/release-checklist",
    "contribute/templates/incident-record",
  ],
};

// Diagrams describe the application path rather than the order of README sections.
export const recipes: Record<string, [string, string, string]> = {
  alarm: [
    "Deadline|Schedule an absolute time alongside the pending work.",
    "Wake|The owner receives the alarm invocation.",
    "Receipt|Record the effect with its occurrence ID so a repeat can find it.",
  ],
  async: [
    "HTTP reply|Return while the event retains a short task.",
    "wait_until|The driver owns the timer and storage sync.",
    "Drain|Graceful stop waits for the event. A crash can lose unfinished work.",
  ],
  "axum-counter": [
    "Shared registry|Register the counter handlers once.",
    "HTTP host|Choose native Cellule ingress or the application-owned Axum router.",
    "Counter|Both hosts call the same named cell and can expose the OpenAPI definition.",
  ],
  bindings: [
    "Binding|Resolve COUNTERS and COUNTER_ALIAS.",
    "Shared name|Increment demo and read it through the alias.",
    "Other class|The same name under OTHER_COUNTERS starts with separate state.",
  ],
  blob: [
    "Upload|Stream object bytes to the bound bucket.",
    "Object|Keep the key and metadata for later requests.",
    "Read|Check the requested bytes or range and handle a missing object.",
  ],
  body: [
    "Request|Receive bytes from an HTTP client.",
    "Body|Choose bounded buffering or a streaming path.",
    "Echo|Let reader demand regulate output and handle cancellation.",
  ],
  "cloudflare-counter": [
    "Client|Issue a named counter request from the browser.",
    "Container|The Cloudflare lab runs a native SQLite counter.",
    "R2|Observe the storage path and browser latency trace. This is a cloud workload.",
  ],
  "cloudflare-sandbox-gateway": [
    "Gateway|The Worker accepts authenticated provider requests.",
    "Generation|A Durable Object owns a Container generation.",
    "Retire|Keep the deadline and retirement record with that generation.",
  ],
  container: [
    "Cell|Acquire the container under the invoking cell.",
    "Process|Start the Rust workload and wait for readiness.",
    "Forward|Send the request through its port. Account for startup and exit failures.",
  ],
  counter: [
    "Name|Route the counter name to its cell.",
    "Increment|Apply the state change to the local SQLite database.",
    "Read|Fetch the same name and compare a different counter.",
  ],
  cron: [
    "Schedule|Wait for a scheduled minute.",
    "Occurrence|Derive a repeatable identity for the work.",
    "Deduplicate|Handle the occurrence once within the business transaction.",
  ],
  "ec2-counter": [
    "Prepare|Use a private AWS network and a new S3 bucket. This lab incurs charges.",
    "Resize|Grow from five nodes to ten, then drain the extra nodes.",
    "Verify|Check acknowledged increments on every replica and remove all resources.",
  ],
  "native-unkernel": [
    "Launch|Start an embedded node and run a job in a fresh Linux guest.",
    "Record|Save the exit code and output in the named cell.",
    "Recover|Read the job history from SQLite without booting the guest again.",
  ],
  "distributed-fleet": [
    "Three nodes|Start the isolated RustFS exercise.",
    "Handoff|Retire an owner and recover its required history.",
    "Verify|Compare every acknowledged value against the client ledger.",
  ],
  "durable-agent": [
    "Tool request|Select a bounded native operation.",
    "Checkpoint|Store the decision and progress in the cell.",
    "Wake|Use alarms to resume from the retained checkpoint.",
  ],
  "durable-streams": [
    "Source|Commit the business value and stream intent together.",
    "Stream|The subscription acquires a leased batch.",
    "Consumer|Prove the inbox receipt and local effect before acknowledging.",
  ],
  "embedded-node": [
    "Host|Supply listeners, clients and executors.",
    "Node|Start and supervise the runtime inside the application.",
    "Stop|Wait for shutdown and inspect the returned evidence.",
  ],
  facets: [
    "Parent|A business cell selects the child identity.",
    "Class|Resolve the loaded class and start a child facet.",
    "Lifetime|Observe cancellation and ownership through the parent.",
  ],
  filesystem: [
    "Notebook|Choose one named cell.",
    "Append|Update notes and related state together.",
    "Replay|Use a receipt to reconcile the same command without adding text twice.",
  ],
  "filesystem-agent": [
    "Session|Give each agent session its own cell.",
    "File tools|Run bounded file operations through that session.",
    "Resume|Inspect the retained files when continuing a turn.",
  ],
  fleetcare: [
    "Service request|Represent a field-service workload.",
    "Operations|Inspect application state through the management surfaces.",
    "Exercise|Compare behavior during the documented recovery and load drills.",
  ],
  hello: [
    "Request|Call the local HTTP endpoint.",
    "Handler|Run the compiled stateless handler.",
    "Response|Check the body before introducing persistent state.",
  ],
  javascript: [
    "TypeScript|Use npm validation in a persistent counter class.",
    "Bundle|Type-check and build the JavaScript bundle.",
    "Native host|The compiled Rust executable runs the embedded application.",
  ],
  kv: [
    "Key|Select a key within the bound namespace.",
    "Value|Write bounded bytes with metadata and a TTL.",
    "List|Inspect the page and continuation cursor before expiry.",
  ],
  "modal-sandbox-gateway": [
    "Control|A Modal function owns the gateway secret.",
    "Reserve|A named Dict retains allocation reservations.",
    "Sandbox|A separate Linux sandbox runs the workload until retirement or expiry.",
  ],
  "multi-tenant": [
    "Identity|Authenticate the tenant before selecting the account.",
    "Account|Commit a mutation with a receipt and input digest.",
    "Retry|Replay matching requests and reject incompatible input.",
  ],
  "native-container": [
    "Name|Route to the process-owning cell.",
    "Process|Start the native HTTP process in isolation.",
    "Tool|Run the fixed command and inspect bounded output.",
  ],
  "native-counter": [
    "POST alpha|Resolve alpha in the COUNTERS namespace.",
    "SQLite|Read count, add one and store the new value.",
    "GET beta|A separate cell still has its own count. Restart and read alpha again.",
  ],
  "native-websocket": [
    "Upgrade|Accept a WebSocket request.",
    "Owner|Compare a socket retained by an event with a cell-owned socket.",
    "Disconnect|Check which resources end when the connection closes.",
  ],
  node: [
    "Module|Import the application and Node dependencies.",
    "Runtime|An actual Node process runs beside the Rust host.",
    "Artifact|Verify the runtime and native modules when installing the service.",
  ],
  "pi-agent": [
    "Decision|Run a TypeScript agent turn.",
    "Receipt|Checkpoint the model decision and atomic tool receipts.",
    "Resume|An alarm can continue the loop from durable state.",
  ],
  "primitive-coverage": [
    "Probe|A registered Raft class calls the selected binding.",
    "Service|SQL, KV or Queue executes under the configured group.",
    "Evidence|The harness compares outcomes across SDK, native and Axum paths.",
  ],
  "primitive-guest-storage": [
    "Runtime|Select Node, embedded V8 or CPython.",
    "Storage|Record a checked increment and SQL row for an operation ID.",
    "Transfer|Read the two cells after leadership changes and verify repeat IDs.",
  ],
  python: [
    "Request|Run a Python handler through the embedded adapter.",
    "Cell|Keep persistent state in the owning SQLite cell.",
    "Wake|Inspect the alarm path and its runtime requirements.",
  ],
  "python-agent": [
    "Agent|Run a PydanticAI interaction.",
    "Notebook|Keep model history and notebook data in cells.",
    "Continue|Check recovery and restart behavior before packaging the runtime.",
  ],
  "python-fastapi": [
    "Route|Validate the order draft through FastAPI.",
    "Receipt|Keep creation and duplicate detection in durable state.",
    "Install|Ship the verified Python environment with the application.",
  ],
  queues: [
    "Send|Put a job on the bound queue.",
    "Settle|The consumer acknowledges success or requests retry.",
    "Dead letter|Inspect failed deliveries separately and deduplicate completed effects.",
  ],
  "raft-counter": [
    "Two cells|Counter one and two retain separate databases.",
    "One group|Three voters replicate both histories. Only the leader runs the increment.",
    "Proof|Choose quorum or S3 and reconcile repeats with the same command ID.",
  ],
  "raft-effects": [
    "Producer|Commit SQL and signed outbox intent.",
    "Receiver|Apply the effect with its durable receipt.",
    "Failover|Retry on the replacement and verify one receiver mutation.",
  ],
  repository: [
    "Repository|Resolve a single repository name.",
    "Transaction|Update the issue or pull request with its activity and receipt.",
    "Response|Read back the same operation ID or reject a conflicting input.",
  ],
  router: [
    "URL|Extract the business name.",
    "Namespace|Resolve its logical cell identity.",
    "Owner|Route to the current authoritative activation.",
  ],
  rpc: [
    "Caller|POST selects increment. GET selects get. Both send an empty argument array.",
    "Stub|The COUNTERS binding resolves the name and directs the call to the owner.",
    "Result|Convert the structured count to JSON. If the reply is lost, check the count before another increment.",
  ],
  sandbox: [
    "Cell|Select the fixed Rust tool.",
    "Exec|Run it under the cell-owned container.",
    "Result|Check exit status, stdout and stderr within the declared limits.",
  ],
  sql: [
    "Bind|Prepare SQL with parameters.",
    "Execute|Insert rows in the bound database.",
    "Query|Read persisted data with the same binding.",
  ],
  "static-assets": [
    "Build|Package the website and application together.",
    "Route|Match an asset path or run the worker.",
    "Fetch|Use the explicit binding for an application-selected asset.",
  ],
  streaming: [
    "Producer|Generate progress events in the selected language.",
    "Transport|Compare an SSE response with a WebSocket upgrade.",
    "Restart|Verify the persisted count survives the connection.",
  ],
  "team-services": [
    "Gateway|Receive an API request.",
    "Service|Resolve the ledger through a declared binding.",
    "Ledger|Keep ledger state behind the owning service contract.",
  ],
  "transactional-outbox": [
    "Order|Record the order and publication obligation atomically.",
    "Wake|The application publication loop sends work through a queue.",
    "Consumer|Deduplicate effects across repeated delivery.",
  ],
  vectordb: [
    "Palette|Seed three RGB vectors in one cell.",
    "Index|The cell owns a sqlite-vec index.",
    "Nearest color|Query the closest vector to the input components.",
  ],
  "vercel-agent": [
    "Conversation|Start a turn through the chat interface.",
    "Tools|The AI SDK agent runs its tool loop.",
    "State|Inspect the durable session across requests.",
  ],
  webapi: [
    "URL|Parse the request into owned values.",
    "Headers|Read and build headers using the native APIs.",
    "Digest|Compute a SHA-256 value using Rust.",
  ],
  workflow: [
    "Create|Start a report instance with structured input.",
    "Steps|Checkpoint the report and wait durably.",
    "Publish|Use a repeatable Blob identity for the external effect.",
  ],
  wsclient: [
    "Client|Initiate a socket handshake.",
    "Upgrade|Use a bound cell or the configured outbound peer.",
    "Exchange|Send and receive frames before closing the connection.",
  ],
  wsecho: [
    "Room|Accept a connection into a named cell.",
    "Echo|Handle text and binary messages.",
    "Hibernate|Observe message counts in persistent state across activations.",
  ],
};
