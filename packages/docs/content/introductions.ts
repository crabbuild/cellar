// Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
// One task or guarantee per route. The header, directory and search share this copy.
export const introductions: Record<string, string> = {
  "architecture/async-flow":
    "Watch a consumer prove its effect before it advances the subscription checkpoint.",
  "architecture/deployment-flow":
    "Follow one build from the compiler to a running node and interrupt the rollout at a failed check.",
  "architecture/overview":
    "Follow a write from the SDK through the host and decision core to the proof that releases the reply.",
  "architecture/recovery-flow":
    "Step through the checks that keep a restarting node out of service until it can recover safely.",
  "architecture/routing-flow":
    "Follow one business name from ingress to its current owner and see how a stale route fails.",
  "architecture/shutdown-flow":
    "Stop admitting requests, drain active cells and inspect what remains if the deadline expires.",
  "architecture/write-flow":
    "Trace the gap between committing to SQLite and releasing a successful response.",
  "build/background-work":
    "Match a deadline, a backlog or a multi-step task to a scheduling primitive and its retry rules.",
  "build/calls":
    "Route a call to the current owner and decide what to check if the reply never arrives.",
  "build/event-delivery":
    "Record an event with a business change and follow it through delivery, deduplication and acknowledgement.",
  "build/integrations":
    "Connect a handler to an external service, a blob, a socket or a container and track who owns each resource.",
  "build/streaming":
    "Choose between a streaming response, server-sent events and a two-way WebSocket.",
  "build/transactions":
    "Choose a storage API, commit related changes together and plan how existing cells pick up a new schema.",
  "concepts/lifetimes":
    "See which resources a handler can keep after it replies and which it must release when the invocation ends.",
  "concepts/modeling":
    "Choose which records need to change together, then give each group a name that spreads work across cells.",
  "contribute/delivery":
    "Assign owners to a service contract and coordinate a compatible change across teams.",
  "contribute/documentation":
    "Write a short guide, regenerate its catalog entry and catch broken links before review.",
  "contribute/templates/application-brief":
    "Capture the workload, the invariants it must preserve and the recovery target for the application.",
  "contribute/templates/incident-record":
    "Record what failed, which cells were affected and how you verified recovery.",
  "contribute/templates/release-checklist":
    "Tie the release decision to an exact artifact, its verification results and a rollback plan.",
  "contribute/templates/service-contract":
    "Describe how callers identify a cell, invoke a method and recover from an uncertain outcome.",
  "deploy/embedding":
    "Start Cellule inside your process and collect the shutdown result before your host exits.",
  "deploy/packaging":
    "Take one native executable from verification through rollout and keep a known version ready for rollback.",
  "deploy/security":
    "Trace where a request crosses a trust boundary and where to check the caller’s tenant and permissions.",
  "deploy/topology":
    "Place replicas across failure domains and check which outages your fleet can survive.",
  design:
    "Find a design by subsystem and compare its intended guarantees with the implementation.",
  "design/cell-primitives":
    "See how storage, messaging and background work share one cell’s authority and lifetime.",
  "design/cloud-deployment":
    "Follow a machine from a capacity request to safe removal from the fleet.",
  "design/containers":
    "See how a cell manages a sandbox while the host chooses the container provider.",
  "design/decisions":
    "Find the reasoning behind an architecture choice or record a new decision.",
  "design/decisions/001-native-applications":
    "The application factory ships in the executable. See how that choice shapes packaging and startup.",
  "design/decisions/002-cell-authority-and-proof":
    "Only the current owner may act for a cell. A successful write reply also requires proof of durability.",
  "design/decisions/003-explicit-host-lifetimes":
    "A host supplies its policies at startup and gets an explicit account of how shutdown ended.",
  "design/decisions/004-embedded-python":
    "Trace how trusted Python code calls into the native host and inherits the invocation’s limits.",
  "design/decisions/005-embedded-javascript":
    "Compare how embedded V8 and Node.js execute handlers through the native SDK.",
  "design/event-delivery":
    "Trace an event from the source transaction to a consumer receipt and a durable checkpoint.",
  "design/filesystem":
    "Follow a file change through the same transaction as a business update.",
  "design/discovery-contracts":
    "See which records authorize a connection, how to recover an interrupted registration and when a cached endpoint expires.",
  "design/fleet-durability":
    "See which follower writes must finish before a reply and which uploads can finish afterward.",
  "design/http-hosting":
    "Compare Cellule’s HTTP listener with an application-owned Axum server that forwards requests to the same runtime.",
  "design/language-runtimes":
    "Follow Python, V8 and Node.js calls through a native invocation with common limits and cancellation.",
  "design/management-console":
    "Trace a browser action through the permission check, operation record and request to the owner.",
  "design/mounted-filesystem":
    "See how a program inside a container can open a cell’s files through an operating system mount.",
  "design/multi-raft":
    "Trace a write through majority commit and local publication, then compare the extra proof required in S3 mode.",
  "design/multi-raft/cell-groups":
    "Several cells can share a leader and a log while keeping separate databases. Follow one entry to its target cell.",
  "design/multi-raft/discovery-operations":
    "Recover peer discovery after a restart, handle overload and rotate credentials while Raft continues serving traffic.",
  "design/multi-raft/discovery-scale":
    "Choose discovery partitions and find verified services without keeping a connection to every node.",
  "design/multi-raft/fleet-control":
    "Follow a repair or removal through a second failure and see which operations can safely resume.",
  "design/multi-raft/fleet-operations":
    "Change fleet membership while preserving a voting majority in every affected group.",
  "design/multi-raft/fleet-scale":
    "Trace how the fleet places three-voter groups across hosts and finds their members as the fleet grows.",
  "design/multi-raft/gossip-discovery":
    "See how Foca locates peers, the catalog authorizes each boot and Raft determines who can vote.",
  "design/multi-raft/idle-state":
    "Compare the cost of an idle cell with an idle group and see how a parked group wakes up.",
  "design/multi-raft/primitives":
    "Check what a new leader needs to resume alarms, queues, streams, workflows and connections.",
  "design/multi-raft/quorum-operations":
    "Tell a discovery failure from a loss of quorum, roll out compatible changes and resume an interrupted recovery.",
  "design/multi-raft/recovery":
    "Distinguish a repair the remaining voters can complete from a restore after permanent loss of a majority.",
  "design/multi-raft/service-listeners":
    "Discover other applications through Foca without joining the fleet as a storage host.",
  "design/shared-discovery":
    "Trace how the proposed resolver would verify a service after it restarts at the same address.",
  "design/typed-rpc":
    "Define a method in Protobuf and follow a call from a generated client to a named cell.",
  examples:
    "Find a project by task or runtime, inspect its code and follow its own setup instructions.",
  "examples/alarm":
    "Set a deadline, advance the clock and see when a restarted cell can receive its alarm.",
  "examples/async":
    "Send a response while a short, tracked task finishes in the same cell.",
  "examples/axum-counter":
    "Serve the same counter through two HTTP hosts and compare their shared OpenAPI contract.",
  "examples/bindings":
    "Compare how Rust, JavaScript, TypeScript and Python resolve the same binding to a named cell.",
  "examples/blob":
    "Write, retrieve and delete a bucket object from a handler that runs outside a cell.",
  "examples/body":
    "Set a size limit for collecting a request or pass the bytes through as a stream.",
  "examples/cloudflare-counter":
    "Keep a counter on one Cloudflare Container and check its value across requests.",
  "examples/cloudflare-sandbox-gateway":
    "Connect Cellule to a Worker that starts and manages Cloudflare Containers.",
  "examples/container":
    "Forward a request to an HTTP server running inside the selected cell’s container.",
  "examples/counter":
    "Increment one name in a transaction and read a second name to verify isolation.",
  "examples/cron":
    "Deliver a scheduled occurrence twice and check that the counter advances only once.",
  "examples/distributed-fleet":
    "Stop a node during writes and compare recovered state with the replies clients recorded.",
  "examples/durable-agent":
    "Checkpoint a job one step at a time and use an alarm to resume after a crash.",
  "examples/durable-streams":
    "Publish an order event with its confirmation and use a receipt to keep the consumer’s total accurate on redelivery.",
  "examples/ec2-counter":
    "Grow an EC2 fleet from five to ten nodes, shrink it again and check acknowledged writes across twenty counters.",
  "examples/embedded-node":
    "Start a node with your own listeners and runtimes and stop it with your application’s shutdown signal.",
  "examples/facets":
    "Attach a private child to a parent cell and keep the child’s code and database separate.",
  "examples/filesystem":
    "Append to a file and commit its counter and receipt in the same transaction.",
  "examples/filesystem-agent":
    "Resume a session after a crash and check the receipt before repeating a file edit.",
  "examples/fleetcare":
    "Follow a device report into a customer work order and the workflow that reserves parts.",
  "examples/hello": "Answer one HTTP request with a single Rust function.",
  "examples/javascript":
    "Bundle an npm dependency and TypeScript counter into a Rust executable that runs V8.",
  "examples/kv":
    "Share values through a namespace, set an expiry and page through the remaining keys.",
  "examples/modal-sandbox-gateway":
    "Deploy the Modal app that handles sandbox requests from Cellule.",
  "examples/multi-tenant":
    "Verify the tenant before deriving an account name, then retry a credit with the same command ID.",
  "examples/native-container":
    "Start a separate container for each named cell on its first request.",
  "examples/native-counter":
    "Open one Rust file to see the counter, routes, assets and executable entry point together.",
  "examples/native-unkernel":
    "Run a Linux command in Wasmtime and save its output to the calling cell’s database.",
  "examples/native-websocket":
    "Compare a connection tied to one Rust handler with a socket the cell can keep across hibernation.",
  "examples/node":
    "Use a native addon or a Node.js API from a TypeScript cell.",
  "examples/pi-agent":
    "Restart an interrupted agent and see how saved progress determines its next task.",
  "examples/primitive-coverage":
    "Exercise SQL, key-value storage, queues and event streams across three Raft voters.",
  "examples/primitive-guest-storage":
    "Compare the same replicated counter in JavaScript and Python on a three-voter group.",
  "examples/python":
    "Route HTTP requests, alarms, queue jobs and scheduled events into a single Python module.",
  "examples/python-agent":
    "Resume a PydanticAI run from the progress the Python cell saved before a crash.",
  "examples/python-fastapi":
    "Handle an order in FastAPI and store its state in a cell.",
  "examples/queues":
    "Send a job, retry a failed delivery and check how the consumer handles duplicates.",
  "examples/raft-counter":
    "Write a counter through one of three nodes and read the change through another.",
  "examples/raft-effects":
    "Stop the sending leader during delivery and check that the receiving cell applies the effect once.",
  "examples/repository":
    "Keep issues, pull requests, boards and activity in a database dedicated to one repository.",
  "examples/router":
    "Extract a name from the URL and forward the request to that cell.",
  "examples/rpc":
    "Invoke a method on a named cell and inspect its structured arguments and return value.",
  "examples/sandbox":
    "Start a tool in a cell-owned container and collect its output and exit status.",
  "examples/sql":
    "Bind query parameters to read and write rows shared by several handlers.",
  "examples/static-assets":
    "Bundle files into the executable and decide when a request should reach application code.",
  "examples/streaming":
    "Compare streaming events and WebSocket echoes across Rust, Python, JavaScript and TypeScript.",
  "examples/team-services":
    "Call another team’s service through a declared binding while packaging both applications together.",
  "examples/transactional-outbox":
    "Save an order and its pending event atomically so a dispatcher can resume publication.",
  "examples/vectordb":
    "Query the nearest vectors using SQL inside one cell’s database.",
  "examples/vercel-agent":
    "Resume an interrupted browser chat with the Vercel AI SDK and a durable agent.",
  "examples/webapi":
    "Parse a URL and construct headers with SDK types, then pass a value to a Rust hashing library.",
  "examples/workflow":
    "Split report generation into named steps so the workflow can track progress.",
  "examples/wsclient":
    "Connect a handler to a WebSocket served by a cell or an external server.",
  "examples/wsecho":
    "Let a room leave memory while its WebSocket connections stay open for the next message.",
  "languages/cloudflare":
    "Prepare the Node.js and Rust toolchains and run a Workers application through Cellule’s compatibility layer.",
  "languages/previews":
    "Expose a service running in a sandbox through the preview helpers in the Cloudflare SDK.",
  "languages/r2":
    "Use an R2 binding to upload an object, read it back and delete it.",
  "languages/typescript":
    "Define handlers and durable cells in JavaScript or TypeScript using the Cellule SDK.",
  "operate/capacity":
    "Measure contention at the busiest cells before adding workers or machines.",
  "operate/console":
    "Inspect nodes in the browser and follow a management operation through its recorded outcome.",
  "operate/observability":
    "Use probes, logs and traces to distinguish a healthy process from a node ready for traffic.",
  "operate/readiness":
    "Gather evidence for a specific build, workload and failure model before rolling it out.",
  "operate/recovery":
    "Identify which writes a failure puts at risk and run a restore drill before admitting traffic.",
  "operate/runbooks":
    "Check node health, drain traffic for maintenance and investigate a node that has lost authority.",
  "operate/testing":
    "Match a change to its test suite and reproduce the checks that CI runs.",
  "reference/cli": "Choose a command family and check which flags it accepts.",
  "reference/configuration":
    "Find the flag, environment variable or Rust policy that controls a node.",
  "reference/crates/cellule":
    "Register a Rust cell, supply its bindings and start the host that runs it.",
  "reference/crates/cellule-admin":
    "Inspect fleet state in the console and trace an authenticated management request to its owner.",
  "reference/crates/cellule-axum":
    "Route Axum requests into Cellule from a built-in listener or a server your application already runs.",
  "reference/crates/cellule-container":
    "Start, use and stop a cell-owned sandbox through the same API across supported languages.",
  "reference/crates/cellule-container/allocations":
    "Give each build or user session a separate sandbox under the same cell.",
  "reference/crates/cellule-container/bindings":
    "Bind multiple providers to one cell and reconcile an operation when a provider loses the reply.",
  "reference/crates/cellule-container/cloudflare":
    "Deploy a Worker gateway that connects a cell to its hosted Cloudflare Container.",
  "reference/crates/cellule-container/compatibility":
    "Compare provider capabilities, image requirements and the ownership checks each backend enforces.",
  "reference/crates/cellule-container/controller":
    "Check group ownership at the controller so a former leader can no longer manage containers.",
  "reference/crates/cellule-container/daytona":
    "Choose the limits for a Daytona command and exchange files with the sandbox.",
  "reference/crates/cellule-container/docker":
    "Launch the cell’s container on its current node using Docker or Podman.",
  "reference/crates/cellule-container/e2b":
    "Send work to an E2B sandbox and retrieve the resulting files within the configured limits.",
  "reference/crates/cellule-container/files":
    "Stage input files in a running container and copy the results back into the application.",
  "reference/crates/cellule-container/managed-sandboxes":
    "Set up the namespace launcher and worker so the operator controls which binaries can start a guest.",
  "reference/crates/cellule-container/modal":
    "Connect a cell to Modal through a gateway and bound the commands it can run.",
  "reference/crates/cellule-container/providers":
    "Implement the provider contract for a new backend and declare the operations it supports.",
  "reference/crates/cellule-container/resource-governor":
    "Reserve guest memory and vCPU capacity together before starting a Linux guest.",
  "reference/crates/cellule-container/runloop":
    "Run a command in a network-isolated Devbox and move data through the file API.",
  "reference/crates/cellule-container/streams":
    "Follow process output, reach a port inside the container or handle its outgoing HTTP requests.",
  "reference/crates/cellule-container/supervision":
    "Reclaim hosted sandboxes even after the request, application or node that started them has gone away.",
  "reference/crates/cellule-container/unkernel":
    "Give a root cell a temporary shell and filesystem for a single Linux guest.",
  "reference/crates/cellule-container/vercel":
    "Execute a bounded task in a Vercel Sandbox and read back the files it produced.",
  "reference/crates/cellule-container/workspaces":
    "Commit a Linux workspace, fork it or restore it from SQLite when the owner changes.",
  "reference/crates/cellule-egress":
    "Route outbound HTTP from a container to an application handler that supplies the response.",
  "reference/crates/cellule-guest":
    "Look up the native operations shared by the Python, V8 and Node.js adapters.",
  "reference/crates/cellule-javascript":
    "Compare the embedded V8 and supervised Node.js paths for running JavaScript and TypeScript handlers.",
  "reference/crates/cellule-logic":
    "Follow an event into the decision core and inspect the state changes and effects it returns.",
  "reference/crates/cellule-ltx":
    "Capture changes from a live SQLite database and reconstruct its state from a replica.",
  "reference/crates/cellule-ltx/reference/ltx-format":
    "Locate the header, page data and trailer in a version 3 LTX file and see how files fit into a bundle.",
  "reference/crates/cellule-native":
    "Find the owned values, codecs and web types used to pass data between the host and its adapters.",
  "reference/crates/cellule-python":
    "Implement a Python cell and connect its handlers to the native runtime.",
  "reference/crates/cellule-python/runtime":
    "Follow a call across the CPython bridge before changing how the host manages the interpreter.",
  "reference/crates/cellule/application":
    "Choose the storage, bindings and background tasks a handler needs for one invocation.",
  "reference/crates/cellule/application/blob":
    "Write a large object to a bucket and use its key to read it from another handler.",
  "reference/crates/cellule/application/consensus/group-protocol":
    "Inspect how an entry identifies the target cell when several databases share a Raft log.",
  "reference/crates/cellule/application/filesystem":
    "Open and update files inside a single cell’s storage boundary.",
  "reference/crates/cellule/durability/raft":
    "Trace a group from leader election through replication, local publication and archiving on a shared node.",
  "reference/crates/cellule/durability/raft/archive/retention":
    "Track which immutable roots still have readers so collection can preserve the extents they reference.",
  "reference/crates/cellule/durability/raft/catalog-inventory":
    "Check a namespace’s group list for gaps before the fleet admits an import.",
  "reference/crates/cellule/durability/raft/cell-groups":
    "Follow one cell’s update into a newly published version of the shared group.",
  "reference/crates/cellule/durability/raft/fleet-catalog":
    "Look up the fleet’s nodes and group placements and check which change the catalog can admit next.",
  "reference/crates/cellule/durability/raft/fleet-catalog/imports":
    "Bring an existing namespace into a fleet and account for each of its groups.",
  "reference/crates/cellule/durability/raft/fleet-catalog/namespaces":
    "Compare the registered namespaces with the group inventory to catch omissions.",
  "reference/glossary":
    "Look up the meaning of a Cellule term as you read the guides.",
  "reference/sdk":
    "Find the public SDK entry point for a task and jump to its implementation.",
  "reference/tools/cellule-recovery-tests":
    "Run focused tests for archive restoration, installation and process recovery on Raft cells.",
  "reference/tools/cellule-rpc-codegen":
    "Turn a Protobuf service into typed clients, handler interfaces and registration code.",
  "reference/tools/javascript":
    "Check a JavaScript or TypeScript project and bundle its entry point for a native host.",
  "reference/tools/multi-raft":
    "Check how shared groups respond to lost leaders, disk faults and unavailable object storage.",
  "reference/tools/multi-raft/discovery-agent":
    "Compare discovery modes on one machine and check RPC receipts when a service drains, loses connectivity or restarts.",
  "reference/tools/multi-raft/release":
    "Identify the evidence required before qualifying a release that uses shared Raft groups.",
  "reference/tools/perf":
    "Choose a workload or failure scenario and run it against local virtual machines.",
  "reference/tools/perf/cello":
    "Compare the same counter and 256-byte transaction across native Rust and JavaScript implementations.",
  "reference/tools/perf/cloudflare":
    "Connect peers running in separate Cloudflare Containers through a relay.",
  "reference/tools/perf/javascript":
    "Measure the cost of crossing the host boundary with the same TypeScript workload on V8 and Node.js.",
  "reference/tools/python":
    "Package the interpreter beside the application, supervise its process and measure adapter overhead.",
  "reference/tools/qualification/providers":
    "Review the exact requests a provider receives and spot protocol changes in a diff.",
  "reference/tools/qualification/workerd":
    "Run identical programs on Cellule and workerd and compare the JSON each returns.",
  "reference/tools/rpc":
    "Check a typed call across four runtimes, then repeat it with a failed peer or interrupted handler.",
  "reference/tools/sandbox/cloudflare-v1":
    "Run the published Cloudflare Sandbox SDK 1.x package against Cellule and inspect compatibility results.",
  "reference/tools/sandbox/compat":
    "Test the Workers compatibility layer with published Containers and Sandbox 0.12 packages.",
  "reference/tools/sandbox/e2b":
    "Verify that the E2B provider still targets the reviewed version of the API definitions.",
  "reference/tools/sandbox/egress":
    "Exercise outbound HTTP interception on Linux with the kernel, firewall and Docker engine in the request path.",
  "reference/tools/sandbox/vercel":
    "Compare the provider’s expected protocol with the pinned Vercel Sandbox client sources.",
  "reference/tools/xtask":
    "Format a Rust change and check the placement of its modules and test files.",
  "start/overview":
    "A cell gives one business object a stable name and its own SQLite database. Start with the objects in your application.",
  "start/quickstart":
    "Send a request to a named counter, restart the process and read the same value back.",
};
