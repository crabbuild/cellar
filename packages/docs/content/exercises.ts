// Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
// Exercises run in a checkout. Each one pairs a success case with a failure or boundary.
type Exercise = {
  project?: string;
  command?: string;
  prerequisite?: string;
  requests?: string;
  expect: string;
  investigate: string;
  design: string;
};
const url = "http://127.0.0.1:9876";
const get = (path: string) => "curl -sS -i " + url + path;
const post = (path: string, body?: string) =>
  "curl -sS -i -X POST " +
  (body ? "-H 'Content-Type: application/json' -d '" + body + "' " : "") +
  url +
  path;
const put = (path: string, data: string) =>
  "curl -sS -i -X PUT --data-binary '" + data + "' " + url + path;
const calls = (...lines: string[]) => lines.join("\n");
const test = (name: string, pkg = "cellar-main") =>
  "cargo nextest run --locked -p " +
  pkg +
  " --test " +
  name +
  " --test-threads=1";
const native = "cargo run --locked -p cellar-main --bin ";
const tenantPost = (delta: number) =>
  post(
    "/tenants/acme/accounts/main",
    JSON.stringify({ id: "credit1", delta }),
  ).replace("-X POST", "-X POST -H 'Authorization: Bearer local-acme'");
const aliases = calls(
  post("/bindings/COUNTERS/demo"),
  get("/bindings/COUNTER_ALIAS/demo"),
  get("/bindings/OTHER_COUNTERS/demo"),
);
const streamStart =
  native +
  "cellar-example-streams -- examples/.cellar/streams-walkthrough 9876";
const confirm = post("/orders/a?amount_cents=1200");
const facet = calls(
  post("/facets/demo"),
  get("/facets/demo"),
  get("/facets/another"),
);
const bindings = "bindings/project-rust";
const fixture =
  "Install cargo-nextest and the pinned Rust toolchain. This integration target supplies its own fixture. Run it from the repository root.";
export const exercises: Record<string, Exercise> = {
  handlers: {
    project: bindings,
    requests: aliases,
    design:
      "The entrypoint receives HTTP traffic before a particular counter exists. Its factory gives the host a way to construct an activated Counter on demand. Registering the same implementation under two class names creates two independent sets of names. Request-local values belong in the handler. Keep durable counters in storage because the runtime can evict an idle activation.",
    expect:
      "On fresh state the first two responses report count 1. The last reports 0. Compare the returned identity fields. The first two requests use aliases for the same class and name.",
    investigate:
      "Try GET /bindings/UNKNOWN/demo. The gateway rejects the alias before routing. If an approved name fails instead, compare the spelling of the registration, the class and the project binding. Rebuild after changing factories.",
  },
  cells: {
    project: bindings,
    requests: aliases,
    design:
      "A service may rename a public binding without moving its cells. The namespace target and business name determine which object the caller reaches. Use an allowlist at ingress and derive tenant identity from the authenticated principal. Only then resolve the cell. Cache a logical name when appropriate, never a host address as the permanent owner.",
    expect:
      "COUNTERS/demo and COUNTER_ALIAS/demo return the same count and cell identity. OTHER_COUNTERS/demo starts at zero even though its final path component is identical.",
    investigate:
      "Replace demo with a name containing a period. The sample returns 400 under its application naming rule. If the two aliases unexpectedly diverge, compare their target classes in Config before investigating replication.",
  },
  consensus: {
    command:
      'cargo build --locked -p cellar-main --bin cellar-raft-counter\nwork=$(mktemp -d)\npython3 examples/raft-counter/smoke.py target/debug/cellar-raft-counter "$work/drill"',
    prerequisite:
      "The process drill needs Python 3 and free loopback ports 9901–9903 and 9911–9913. Use the project toolchain and run from the checkout root. The new directory retains test disks and a local bearer token.",
    design:
      "Register initialization, command and query contracts with distinct digests. The leader receives a stable client identity and sequence, normalizes the input and executes the command against private state. A query observes a published version. The fixture uses fixed digest bytes for demonstration. In a real release, bind the digest to the reviewed operation contract and retain compatibility with stored receipts.",
    expect:
      "The drill verifies both HTTP hosts, keeps the original business result across restart, rejects a token from the wrong cell and upgrades a retained command to archive coverage.",
    investigate:
      "If a reply vanishes after submission, save the original client ID, sequence, delta and deadline. Reconcile those values before allocating another sequence. A GET of the current total cannot identify which command contributed to it.",
  },
  rpc: {
    project: "rpc",
    requests: calls(
      post("/rpc/alpha"),
      get("/rpc/alpha"),
      get("/counters/alpha"),
    ),
    design:
      "A structured call supplies a method and a value. This example uses an empty argument array and restricts the method choice to increment or get. A typed RPC deployment additionally registers the method descriptors and checks input and output contracts. Preserve business IDs across transport retries in either model.",
    expect:
      "All three calls return count 1 on a new counter. The last call uses HTTP to read the value that the first RPC wrote.",
    investigate:
      "A second POST invokes increment again. For retryable work, compare the increment_once operation used by the queue consumer. A caller must persist the original operation ID before dispatch and compare the original input on replay.",
  },
  service: {
    project: "team-services",
    requests: calls(
      post("/counters/alpha"),
      get("/counters/alpha"),
      get("/counters/beta"),
    ),
    design:
      "The team API owns the public endpoint. Its LEDGER binding selects a second script in the same deployment graph. That script owns COUNTERS and decides how to turn an HTTP path into a cell name. Keep this separation when two teams need different public routes or independent implementation ownership.",
    expect:
      "The API reads alpha as 1 and beta as 0. Inspect Config to find the primary script, the target service and the cohosted ledger’s namespace.",
    investigate:
      "If dispatch fails, first confirm that both scripts were registered and the service name matches the deployment. If the service returns a business failure, preserve its status and response instead of automatically sending a second mutation.",
  },
  limits: {
    command:
      native +
      "cellar-example-embedded -- examples/.cellar/embedded-walkthrough",
    requests: calls(post("/counters/alpha"), get("/counters/alpha")),
    design:
      "Separate the number of active HTTP requests from the number allowed to enter each cell. A high global ceiling can still overload one popular name. A small per-cell limit protects other names, while a handler budget bounds time spent on a single invocation. The explicit values shown here are an example for one host.",
    expect:
      "Wait for the embedded listener, then check the POST and GET agree. Stop with Ctrl-C and inspect the joined drain report. All three drain flags must be true and the pending dispatch count must reach zero.",
    investigate:
      "Measure a single hot key and many independent keys separately. Record rejection counts and latency before increasing concurrency. A handler timeout following a write requires reconciliation, even when the process exits cleanly.",
  },
  storage: {
    project: "native-counter",
    requests: calls(
      post("/counters/alpha"),
      get("/counters/alpha"),
      get("/counters/beta"),
    ),
    design:
      "Use one key for a small aggregate and SQL when you need indexed queries across rows in the same cell. The example treats an absent count as zero. For a typed business record, distinguish absence from malformed data and fail the operation when a stored value cannot be decoded. Keep a schema version alongside data that evolves.",
    expect:
      "The first two requests return count 1, the last returns 0. Stop and restart the same command, then repeat only the GET requests. Reopening the same directory preserves both counts.",
    investigate:
      "Check the project path and the cell name if a count appears to reset. This simple increment has no request ledger. If the POST times out, submitting another POST may increment twice. Use the receipt example for retryable updates.",
  },
  transactions: {
    project: "multi-tenant",
    requests: calls(tenantPost(10), tenantPost(10), tenantPost(11)),
    design:
      "The account stores the balance and the original response under a receipt key in one synchronous transaction. Check the key before touching the balance and compare the original delta. An equal request can return its earlier result even after the current balance has changed. Keep receipts at least as long as callers can retry.",
    expect:
      "On a fresh account the first request credits 10. The second returns the original receipt with balance 10. The third reuses the ID with a different delta and returns HTTP 409. The bearer string is the local tutorial identity.",
    investigate:
      "Use a new operation ID for a legitimate second credit. If two equal retries produce different balances, check whether receipt lookup and balance update share the same transaction and whether the request resolved to the same tenant and account.",
  },
  "cell-storage": {
    command: test("native_cell_storage"),
    design:
      "Enable the required capabilities on the class before resolving a store. An invocation handle belongs to the outer scope. Inside storage.tx, reacquire each handle from tx. This lets the runtime distinguish a write in the active savepoint from an escaped reference to an older scope.",
    expect:
      "The fixture inserts an issue, changes KV, writes a file and creates a workflow, then explicitly returns an error. The assertions require all four writes to be absent afterward. The following successful branch verifies persistence.",
    investigate:
      "CapabilityMissing indicates a registration problem. WrongTransaction indicates that a valid handle came from the wrong scope. Resolve fresh handles inside each nested callback and keep them out of retained futures.",
  },
  "event-log": {
    command: test("native_event_log"),
    design:
      "Use the local log when history belongs to one cell. Store the business mutation and its event in the same transaction. Page through the log with the returned cursor and a positive bounded limit. For independent delivery, subscriptions or processing by another owner, choose a durable stream.",
    expect:
      "In the fixture, one commits at sequence 1. A child appends a record at 2 and then rolls back. The parent can still commit two at 2 and tri at 3. A writer retained after the transaction is refused.",
    investigate:
      "The fixture sets a deliberately small payload limit. A PayloadTooLarge error should lead to a smaller record or an application reference to a separately verified object. An invalid limit requires a corrected read request.",
  },
  filesystem: {
    project: "filesystem",
    requests: calls(
      post("/notebooks/alpha", '{"id":"first","text":"hello Rust"}'),
      post("/notebooks/alpha", '{"id":"first","text":"hello Rust"}'),
      get("/notebooks/alpha"),
    ),
    design:
      "Open the file through the active transaction, append the encoded bytes and read metadata before closing the descriptor. Store the receipt in the same transaction. The synchronization call follows the transaction because durability can require asynchronous work after the local update finishes.",
    expect:
      "Both POSTs return the same first receipt. The file contains one line, 11 bytes including its newline, and the entry counter is 1. The sample bounds each notebook to 128 entries.",
    investigate:
      "Change the text while reusing first to exercise the input conflict. If the response is lost after sync, use the original ID and text so the receipt lookup can return the previous result without appending a second line.",
  },
  sql: {
    project: "sql",
    requests: calls(
      post("/sql", '{"message":"hello Rust"}'),
      get("/sql"),
      post("/sql", '{"message":""}'),
    ),
    design:
      "The guestbook is a bound database with its own owner. Bind the message as a parameter and keep ordering and row limits in the statement. This example orders by descending ID and returns at most 100 rows. For deeper pagination, carry the last seen ID into the next bounded query.",
    expect:
      "The valid POST and GET return the inserted message with its generated ID. The empty message fails validation with HTTP 400. Another successful insert appears at the front of the list.",
    investigate:
      "Two independent inserts with the same text create two rows. If the application accepts retries, enforce a unique business operation key and retain the result in the database that performs the insert.",
  },
  kv: {
    project: "kv",
    requests: calls(put("/kv/demo", "hello KV"), get("/kv/demo"), get("/kv")),
    design:
      "A KV binding is useful when many callers need the same lookup, such as a tenant setting. The example assigns a 60-second expiration. Read the value in the expected representation and handle a missing key on every request. Listings return names and continuation state independently of value reads.",
    expect:
      "The PUT reports the TTL, GET returns hello KV and the listing includes demo. When complete is false, URL-encode the returned cursor and pass it back to the same listing endpoint.",
    investigate:
      "After expiration a missing key is normal. If reads appear to cross environments, inspect the binding ID in Config. Use cell-local KV for data that must change atomically with a cell’s SQL rows.",
  },
  blob: {
    project: "blob",
    requests: calls(
      put("/blobs/demo", "hello Blob"),
      get("/blobs/demo"),
      get("/blobs/missing"),
    ),
    design:
      "The object key locates bytes in the bucket. Store a version or ETag with the business reference when the reader must retrieve a particular upload. Use a unique staging key per attempt, verify the result and then record it in the owning cell. Large transfers should stream instead of collecting the complete body in memory.",
    expect:
      "The sample uploads ten bytes, reports object metadata and returns exactly hello Blob. The last GET should return 404 on a fresh store.",
    investigate:
      "If upload succeeds but the cell transaction fails, the bytes may remain orphaned. Reconcile the intended key and version against the cell record before retrying or expiring a staging upload.",
  },
  background: {
    project: "async",
    requests: calls(post("/async/demo"), "sleep 1", get("/async/demo")),
    design:
      "Retain only the data and authority the future needs. The response can leave while the future is pending, so the immediate response cannot report its eventual outcome. The event driver tracks completion during a graceful drain. Choose an alarm or a queue if the work has to resume after an abrupt exit.",
    expect:
      "The POST may report 0 or 1 depending on scheduling. The later GET should eventually show completed equal to 1 on a fresh name. Read again if the delayed task is still running.",
    investigate:
      "A counter that stays unchanged after a crash is compatible with event-owned work. A second POST schedules another task. Persist a separate durable intent when losing the first attempt would violate an application invariant.",
  },
  alarms: {
    project: "alarm",
    requests: calls(post("/alarms/demo"), "sleep 1", get("/alarms/demo")),
    design:
      "The example commits pending state with an absolute wake-up time roughly 500 ms ahead. When the alarm arrives, the handler compares the job ID with the last completed ID. It writes the effect and that ID in one transaction.",
    expect:
      "POST normally shows pending. Poll GET until the status becomes fired and the alarm is null. A delayed wake is possible under load. Read the saved status before deciding to schedule another occurrence.",
    investigate:
      "Deleting an alarm removes the pending wake. If the business record also needs cancellation, update it in the same transaction. A handler already in progress may still need to check the current job generation.",
  },
  cron: {
    project: "cron",
    requests: calls(get("/cron"), "sleep 65", get("/cron")),
    design:
      "The trigger belongs to the application schedule. The handler sends a derived key to a specific cell and that cell performs the business mutation. Deriving the key from the scheduled instant makes a delayed retry refer to the original period.",
    expect:
      "The count should increase across a minute boundary. A positive first value is possible if the process started just before the boundary. GET reads the durable counter and does not trigger another schedule.",
    investigate:
      "Include the schedule identity as well as time in a deduplication key. Two schedules can legitimately fire at the same instant. Track skipped periods explicitly when a business process requires a complete calendar.",
  },
  queue: {
    project: "queues",
    requests: calls(
      post("/queues", '{"id":"job1","retry_once":true}'),
      "sleep 5",
      get("/counters/queue-effects"),
      post("/queues", '{"id":"job1"}'),
      get("/queues"),
    ),
    design:
      "The producer accepts work before the consumer performs it. Pass the stable job ID to the effect owner and wait for its durable result before acknowledging the message. A crash between effect and acknowledgement can deliver the same job again. The owner’s receipt protects the business effect.",
    expect:
      "Each enqueue returns HTTP 202. The first job retries once and eventually increments the sink to 1. Once both deliveries settle the count remains 1 and the source backlog drops to zero.",
    investigate:
      "Inspect /queues/dead when a poison message exhausts its retry budget. Track the oldest waiting job along with backlog size. A zero source backlog can mean either successful processing or movement to the dead-letter queue.",
  },
  "cell-queue": {
    command: test("native_node") + " -E 'test(recovers_unsettled_claim)'",
    design:
      "Use a cell queue when the same cell owns the job and its result. In an automatic queue, acknowledge the delivery receipt explicitly. In a manual queue, pop the job in the transaction that saves the result. A rollback restores the job.",
    expect:
      "The Fleet and Bucket tests restart with an unsettled claim and verify that the cell can resume delivery.",
    investigate:
      "Returning Done alone leaves the job leased. Check the retry deadline and inspect dead letters if the attempt limit has been reached.",
  },
  "cell-workflow": {
    command: test("native_cell_storage"),
    design:
      "A cell-local workflow stores application state and a revision inside the cell. A callback presents the revision it observed. A transition succeeds only when the stored revision still matches. Store any associated rows or files in that same transaction. Arrange an alarm when a future deadline needs to wake the cell.",
    expect:
      "The fixture cancels merge:1 and attempts completion with the old revision. That stale completion must raise RevisionConflict. The test also covers removing a terminal instance, recreating its name and advancing work on an alarm.",
    investigate:
      "After a conflict, reread the active revision and evaluate whether the proposed transition still makes sense. Replacing the revision blindly can apply an obsolete completion to a newly created instance.",
  },
  workflow: {
    project: "workflow",
    requests: calls(
      post("/workflows/report1", '{"title":"Cellar report"}'),
      get("/workflows/report1"),
      get("/blobs/report-report1"),
    ),
    design:
      "Give the workflow a stable instance ID and every replayable step a stable name. The report first records structured input, then produces bytes and delivers them to object storage. Keep external effects idempotent under the same workflow and step identity, including after a timeout.",
    expect:
      "Creation returns 202 with report1. Poll the status until Complete before reading the Blob. A GET that races the producer may initially find no object.",
    investigate:
      "If a report is stuck, inspect its instance and last recorded step before creating another ID. Renaming a step in a deployment can change how an in-flight instance matches its history. Plan that transition alongside your schema changes.",
  },
  outbox: {
    command: streamStart,
    requests: calls(
      confirm,
      confirm,
      post("/orders/a?amount_cents=1300"),
      get("/orders/a"),
      get("/events"),
    ),
    design:
      "Resolve the typed stream before opening the transaction. Commit the order and tx.emit together so either both persist or both roll back. The caller sees the result of accepting the order. Publication and projection each have their own progress. The Alternative tab shows the older SQL and alarm recipe, which implements delivery itself.",
    expect:
      "On fresh data the first POST creates the order with HTTP 201. A repeat returns duplicate with HTTP 200. A changed amount returns conflict with HTTP 409. Poll the order until pending_rows reaches zero and verify the event appears in history.",
    investigate:
      "If the order exists but the projection is stale, separate the source backlog, stream history and consumer checkpoint. Retain the same identity during reconciliation. The example covers one private bucket-backed node and the event implementation is still under development.",
  },
  "event-stream": {
    command: streamStart,
    requests: calls(confirm, get("/events"), get("/subscription")),
    design:
      "Declare the event family, schema version and business key in the producer and consumer. A cursor represents a position in a particular history. Persist the cursor only after processing the corresponding records. A subscription is appropriate when several workers coordinate a checkpoint and ownership of outstanding batches.",
    expect:
      "Poll /events until the order appears. Read the cursor from the response and pass it back as the cursor query parameter, URL-encoded. Reading history alone leaves the projection subscription untouched.",
    investigate:
      "Handle CursorExpired as a recovery decision. Rebuild from a trusted snapshot or replay from a documented starting point. Silently jumping to the latest record would hide a gap. Confirm the resource incarnation and retention policy before resuming.",
  },
  subscriptions: {
    command: streamStart,
    requests: calls(
      confirm,
      get("/events"),
      "# Wait until order a appears in /events before continuing.",
      post("/projection/retry"),
      get("/subscription"),
      post("/projection/process"),
      get("/projection"),
    ),
    design:
      "A subscription grants a batch for processing. For each record the consumer checks a stable inbox name and applies the effect only on first acceptance. It synchronizes receipts and effects before advancing the remote checkpoint. Preserve an explicit fetch ID when a fetch response can disappear.",
    expect:
      "The retry path applies one fresh effect while leaving the checkpoint at zero. Processing the delivered record again acknowledges it with zero fresh effects. The final projection contains one order totaling 1200 cents. Repeat empty polls if publication is still pending.",
    investigate:
      "Stop between retry and process, restart on the same directory and read the projection before processing again. If the count doubles, inspect whether the inbox and effect shared a transaction, whether sync completed and whether the consumer changed its inbox name.",
  },
  http: {
    project: "hello",
    requests: calls(get("/hello"), post("/hello")),
    design:
      "Accept the expected HTTP methods before consuming a request body or opening storage. Convert application errors into deliberate status codes at ingress. For large responses, choose a streaming body with explicit cancellation instead of building the entire response as one value.",
    expect:
      "GET returns 200 and a JSON greeting with hello set to Cellar and language set to Rust. POST returns 405 and a description of the allowed method.",
    investigate:
      "The /health path also returns the greeting. That proves the stateless handler can run. To check recovery, use a separate named-cell read with a known expected version and verify that the intended instance is serving.",
  },
  events: {
    command: test("native_events"),
    design:
      "Listen for cancellation while the event owns the request. A disconnected client can stop waiting while a routed operation is completing. Release readers, timers and pending work belonging to the request. Keep any durable outcome queryable under an application ID beyond the connection lifetime.",
    expect:
      "The fixture observes the incoming signal during disconnect, checks its event target and abort reason and verifies lifecycle cleanup. It also exercises background work and timer retirement.",
    investigate:
      "A request signal can be absent outside an incoming request. The example uses expect inside a test with a known signal. Application code should handle absence explicitly and avoid retaining the old context for another invocation.",
  },
  streams: {
    project: "streaming/project-rust",
    requests: "curl -N " + url + "/events",
    design:
      "Construct the readable and writable ends first. Return the readable body to the caller while the retained producer writes progress records. Each awaited write gives the reader a chance to catch up. End every SSE event with a blank line and finish the writer after the final event.",
    expect:
      "The terminal shows progress events with IDs followed by a done event carrying complete. The -N option disables curl output buffering so you can see the boundaries as they arrive.",
    investigate:
      "If output appears all at once, compare direct loopback delivery with delivery through the proxy. Check intermediary buffering and response compression. On disconnect, only resume from an ID if the server has a retained history for it.",
  },
  websocket: {
    project: "wsecho",
    requests: calls(
      get("/wsclient"),
      get("/rooms/client/state"),
      get("/rooms/demo"),
    ),
    design:
      "Accept the server half of a pair and return the client half as the upgrade response. Hibernating handlers receive message events with a socket ID. Resolve the socket in the active invocation. Put room membership or message history in durable storage if the application promises to recover it.",
    expect:
      "The client helper receives native Rust hello. The state endpoint reports one message after a single successful exchange on fresh data. An ordinary GET without upgrade headers to the other room returns 426.",
    investigate:
      "An accepted upgrade does not prove a later frame reached its destination. For reliable chat, assign sequence numbers, retain messages and let clients present the last processed position on reconnect.",
  },
  sockets: {
    command: test("native_sockets"),
    design:
      "Decide whether the protocol starts in TLS or upgrades later. Check the host’s egress policy and limit addresses to intended destinations. The code panel shows the start of a private FleetCare diagnostic. The integration target below supplies its own test peers and does not need the illustrated rustfs hostname.",
    expect:
      "The test covers connection leases, policy checks, half-close and event cleanup. Treat a successful open, an accepted write and an application reply as distinct outcomes.",
    investigate:
      "A peer may read the request and close before returning a reply. Close or release both stream directions and use a protocol-level identity for an uncertain mutation. Keep reads bounded when a peer never sends its final frame.",
  },
  assets: {
    project: "static-assets",
    requests: calls(get("/"), get("/assets-binding/index.html")),
    design:
      "The project declares where files are staged and which routes enter the worker first. The explicit binding path lets application code choose the asset after routing. Use this for a route that needs application logic before returning a file. Keep API paths outside broad SPA fallbacks.",
    expect:
      "Compare the bodies of the root request and the explicit binding request. Both reach the packaged index. Inspect the Content-Type before wiring a client that expects JSON on a neighboring API route.",
    investigate:
      "A successful status with an HTML body on an API route often indicates the fallback handled the request. Compare the configured path precedence, the compiled route and the staged manifest. Changing a source asset requires repackaging it.",
  },
  cache: {
    command: test("native_assets_cache"),
    design:
      "The current Cache API is a compatibility surface. A valid put consumes the response body, match_request returns None and delete reports false. Use a fresh response for the caller after a body has been drained. Budget for an origin fetch on every request. Store business data in a real storage primitive.",
    expect:
      "The compatibility test exercises request validation, response body ownership and the always-miss behavior. A successful put followed by a miss is the expected result for this implementation.",
    investigate:
      "Inspect the method, response status, Vary header and body state when put fails. The implementation refuses non-GET keys, a 206 partial response, Vary containing an asterisk and an already used body. If the application requires actual reuse, supply it at a separate cache layer.",
  },
  "html-rewriter": {
    command: test("native_html_rewriter"),
    design:
      "Select the elements to transform before passing a response into the rewriter. In FleetCare the main selector updates an attribute. The small diagnostic reads the final text for comparison. For a live page, forward the transformed body incrementally and keep all handler state within the event.",
    expect:
      "The example expects a main element with data-tenant set to 0. The integration target exercises the transformation directly, including input that arrives in separate chunks.",
    investigate:
      "Check whether the selector matches the tokenized input and whether the original body has already been consumed. Avoid propagating a fixed Content-Length after a size-changing transformation. A late stream failure can leave the client with only a prefix.",
  },
  values: {
    project: "webapi",
    requests: calls(get("/webapi"), get("/webapi?sample=one")),
    design:
      "Choose a representation that can express the value the recipient needs. JSON is useful for interoperable request bodies. A structured clone carries richer data across a supported boundary. Keep raw bytes intact for hashes, binary payloads and protocol checks. Compute digests over the agreed bytes before any text transcoding.",
    expect:
      "The HTTP tab produces a pathname of /webapi, the x-example value rust and a SHA-256 digest of the fixed cellar bytes. The query parameter does not alter the pathname. The Codecs tab shows a separate compression round trip.",
    investigate:
      "If a digest changes, compare the exact byte lengths, encoding, trailing newline and normalization rules on both sides. A decompressor may expand a small input considerably, so apply a decoded size budget as well as an input limit.",
  },
  loader: {
    project: "facets",
    requests: facet,
    design:
      "The worker loader receives already compiled Rust code with registered factories. Explicit startup policy controls the available outbound authority. The example loads the Leaf class without outbound access and passes it to a named facet. A root can decide which entrypoints to grant to each child.",
    expect:
      "The first POST starts a child and increments its count. The following reads report 1 for demo and 0 for another. The two roots can use the same worker implementation while keeping distinct child state.",
    investigate:
      "Check the WORKERS binding, the registered class name and the requested startup properties if initialization fails. Separate a missing registration from a quota refusal. Repeatedly creating new worker identities can consume the loader budget.",
  },
  facets: {
    project: "facets",
    requests: facet,
    design:
      "Choose a stable parent and child name before writing data. A facet named counter under demo belongs to that parent. The same child name under another resolves to separate storage. The startup closure constructs the worker on demand. Persist the state required to reopen a child after eviction.",
    expect:
      "A fresh demo reports 1 twice. Another reports 0. Stop the host, restart the same project without resetting local state and read demo again. Its previous count should still be present.",
    investigate:
      "Verify the root name, child name and selected class if state appears to move. Renaming the parent changes the scope being addressed. Plan child cleanup alongside the parent’s lifecycle and inspect shared-group qualification before selecting a backend.",
  },
  containers: {
    project: "native-container",
    prerequisite:
      "Use a running Linux Docker or Podman engine with the socket, image build and network prerequisites in the [native container guide](/docs/examples/native-container/). This exercise builds images and starts real containers.",
    requests: calls(
      get("/sandboxes/alice/hello"),
      get("/sandboxes/bob/hello"),
      post("/sandboxes/alice/exec"),
      get("/sandboxes/alice/exec"),
    ),
    design:
      "Serialize the cold start, check whether the workload is already running and wait for the declared port. Only then forward traffic. The Process tab runs one fixed application tool with bounded output. Keep durable job identity in cell storage because replacing a process can discard its local disk.",
    expect:
      "Alice and Bob report distinct identities. The fixed POST tool returns an exit code and captured streams. GET on the exec endpoint returns 405. Stop the host cleanly to release managed processes.",
    investigate:
      "For a startup timeout, check the engine, image, listening port and readiness report before requesting a new process. For an uncertain execution, inspect the existing job and its recorded result before deciding whether another run is safe.",
  },
  sandbox: {
    command: test("supervision", "cellar-container"),
    design:
      "Choose a provider using the capabilities the workload actually uses. A binding record associates a provider resource with an application generation. Serialize lifecycle work against that record. Before applying maintenance, compare the stored checkpoint so a delayed action cannot silently change the replacement generation.",
    expect:
      "The local supervision fixtures check uncertain operations, background retirement and replacement generations. They exercise provider lifecycle behavior without asking you to create a hosted sandbox.",
    investigate:
      "Keep the node journal and the original provider identity if a response is lost. Inspect the provider through its supported reconciliation path. Record an unresolved obligation when the backend is absent. A mock provider test cannot qualify hosted volume recovery or isolation.",
  },
};
const fence = (text: string) => "\x60\x60\x60sh\n" + text + "\n\x60\x60\x60";
export function walkthrough(id: string) {
  const x = exercises[id];
  if (!x) throw Error("Missing exercise for " + id);
  const project = x.project?.includes("/") ? x.project : x.project + "/project";
  const command =
    x.command ??
    native + "cellar -- dev examples/" + project + ".json --no-watch";
  const start =
    x.prerequisite ??
    (command.startsWith("cargo nextest")
      ? fixture
      : "From the repository root, use the [quickstart toolchain](/docs/start/quickstart/#1-run-the-counter). Start one example at a time on port 9876. The expected values assume fresh local state. A restart reuses existing data.");
  return [
    "## How to use it",
    x.design,
    "## Try it locally",
    start,
    fence(command),
    ...(x.requests
      ? [
          "Wait for the listener to be ready. In a second terminal, run the following requests.",
          fence(x.requests),
        ]
      : []),
    "### Expected behavior",
    x.expect,
    "## Troubleshooting",
    x.investigate,
  ];
}
