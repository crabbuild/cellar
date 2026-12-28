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
  lines: [first: string, last: string];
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
      "Register one factory under two class names. Each class gets its own namespace.",
    lines: ['.cell("Counter"', '.cell("OtherCounter"'],
    expect:
      "On fresh state the first two responses report count 1. The last reports 0. Compare the returned identity fields. The first two requests use aliases for the same class and name.",
    investigate:
      "Try GET /bindings/UNKNOWN/demo. The gateway rejects the alias before routing. If an approved name fails instead, compare the spelling of the registration, the class and the project binding. Rebuild after changing factories.",
  },
  cells: {
    project: bindings,
    requests: aliases,
    design:
      "Validate the binding and name first. Then resolve the cell and forward the request to its owner.",
    lines: ["let namespace = context.namespace", "Ok(Output::Http(cell.fetch"],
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
      "The group leader runs the command on a private image. Read the current value there before applying the delta.",
    lines: ["let value: i64", ".query_row("],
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
      "Call the named counter with a method and structured arguments. The router selects `increment` for POST and `get` for GET.",
    lines: ["let value = context", ".await?;"],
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
      "Forward the request through `LEDGER`. The ledger service owns the counter binding.",
    lines: ["Ok(Output::Http(", "))"],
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
      "Set separate limits for the host and each cell. Bound the time a handler can spend on one invocation.",
    lines: [
      "config.runtime.max_stateless_requests",
      "config.runtime.handler_budget",
    ],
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
      "Read the count from this cell’s storage. A new counter starts at zero.",
    lines: ["let storage = context.storage", ".unwrap_or(0);"],
    expect:
      "The first two requests return count 1, the last returns 0. Stop and restart the same command, then repeat only the GET requests. Reopening the same directory preserves both counts.",
    investigate:
      "Check the project path and the cell name if a count appears to reset. This simple increment has no request ledger. If the POST times out, submitting another POST may increment twice. Use the receipt example for retryable updates.",
  },
  transactions: {
    project: "multi-tenant",
    requests: calls(tenantPost(10), tenantPost(10), tenantPost(11)),
    design:
      "Check the request ID and delta first. For a new credit, save the balance and receipt in the same transaction.",
    lines: ['tx.put_json("balance"', "tx.put_json(&receipt_key"],
    expect:
      "On a fresh account the first request credits 10. The second returns the original receipt with balance 10. The third reuses the ID with a different delta and returns HTTP 409. The bearer string is the local tutorial identity.",
    investigate:
      "Use a new operation ID for a legitimate second credit. If two equal retries produce different balances, check whether receipt lookup and balance update share the same transaction and whether the request resolved to the same tenant and account.",
  },
  "cell-storage": {
    command: test("native_cell_storage"),
    design:
      "Open each store through the transaction. A rollback discards all four changes.",
    lines: ["tx.kv()?.put_json", "tx.workflow()?.create"],
    expect:
      "The fixture inserts an issue, changes KV, writes a file and creates a workflow, then explicitly returns an error. The assertions require all four writes to be absent afterward. The following successful branch verifies persistence.",
    investigate:
      "CapabilityMissing indicates a registration problem. WrongTransaction indicates that a valid handle came from the wrong scope. Resolve fresh handles inside each nested callback and keep them out of retained futures.",
  },
  "event-log": {
    command: test("native_event_log"),
    design:
      "Write the business record and the log entry together. Use the returned cursor for the next page.",
    lines: ["let writer = tx.event_log", "let cursor = writer.read"],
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
      "Append through the transaction’s file handle. Read the metadata before closing the file and saving the receipt.",
    lines: ["file.write_all", "file.close"],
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
      "Pass the guestbook message as a parameter. The bound database commits independently of the calling cell.",
    lines: ["database", ".await?;"],
    expect:
      "The valid POST and GET return the inserted message with its generated ID. The empty message fails validation with HTTP 400. Another successful insert appears at the front of the list.",
    investigate:
      "Two independent inserts with the same text create two rows. If the application accepts retries, enforce a unique business operation key and retain the result in the database that performs the insert.",
  },
  kv: {
    project: "kv",
    requests: calls(put("/kv/demo", "hello KV"), get("/kv/demo"), get("/kv")),
    design:
      "Read a page of keys and pass its cursor to the next request. A key can expire between requests.",
    lines: ["let cursor = url", ".map("],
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
      "Upload the request body to the bucket. Keep the returned version or ETag when the record must identify a specific upload.",
    lines: ["let bytes = support::bytes", ".await?;"],
    expect:
      "The sample uploads ten bytes, reports object metadata and returns exactly hello Blob. The last GET should return 404 on a fresh store.",
    investigate:
      "If upload succeeds but the cell transaction fails, the bytes may remain orphaned. Reconcile the intended key and version against the cell record before retrying or expiring a staging upload.",
  },
  background: {
    project: "async",
    requests: calls(post("/async/demo"), "sleep 1", get("/async/demo")),
    design:
      "Inside `wait_until`, use the retained context to read the completion count. A process failure can interrupt this work.",
    lines: ["let storage = background", ".unwrap_or(0);"],
    expect:
      "The POST may report 0 or 1 depending on scheduling. The later GET should eventually show completed equal to 1 on a fresh name. Read again if the delayed task is still running.",
    investigate:
      "A counter that stays unchanged after a crash is compatible with event-owned work. A second POST schedules another task. Persist a separate durable intent when losing the first attempt would violate an application invariant.",
  },
  alarms: {
    project: "alarm",
    requests: calls(post("/alarms/demo"), "sleep 1", get("/alarms/demo")),
    design:
      "Save the job number, pending state and deadline together. The alarm handler uses the job number to detect repeat delivery.",
    lines: ['tx.put_json("job"', "tx.set_alarm"],
    expect:
      "POST normally shows pending. Poll GET until the status becomes fired and the alarm is null. A delayed wake is possible under load. Read the saved status before deciding to schedule another occurrence.",
    investigate:
      "Deleting an alarm removes the pending wake. If the business record also needs cancellation, update it in the same transaction. A handler already in progress may still need to check the current job generation.",
  },
  cron: {
    project: "cron",
    requests: calls(get("/cron"), "sleep 65", get("/cron")),
    design:
      "Combine the cron expression and scheduled time into one key. A retry sends that same key to `increment_once`.",
    lines: ["let args =", ");"],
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
      "Send a job with a stable ID. The producer can return 202 before the consumer applies the effect.",
    lines: ["producer", ".await?;"],
    expect:
      "Each enqueue returns HTTP 202. The first job retries once and eventually increments the sink to 1. Once both deliveries settle the count remains 1 and the source backlog drops to zero.",
    investigate:
      "Inspect /queues/dead when a poison message exhausts its retry budget. Track the oldest waiting job along with backlog size. A zero source backlog can mean either successful processing or movement to the dead-letter queue.",
  },
  "cell-queue": {
    command: test("native_node") + " -E 'test(recovers_unsettled_claim)'",
    design:
      "Enqueue the job inside the transaction that changes the cell’s state. The same cell owns the result.",
    lines: ["let job = tx", ".enqueue_at"],
    expect:
      "The Fleet and Bucket tests restart with an unsettled claim and verify that the cell can resume delivery.",
    investigate:
      "Returning Done alone leaves the job leased. Check the retry deadline and inspect dead letters if the attempt limit has been reached.",
  },
  "cell-workflow": {
    command: test("native_cell_storage"),
    design:
      "Pass the revision you read. Once this transition succeeds, a competing update using the old revision will fail.",
    lines: ["let cancelled =", ")?;"],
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
      "Give the report step a stable name so a resumed workflow can reuse its recorded result.",
    lines: ["let prepared = step", ".await?;"],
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
      "Save the order and emit the event in one transaction. The dispatcher can publish it after commit.",
    lines: ['tx.put_json("order"', "tx.emit"],
    expect:
      "On fresh data the first POST creates the order with HTTP 201. A repeat returns duplicate with HTTP 200. A changed amount returns conflict with HTTP 409. Poll the order until pending_rows reaches zero and verify the event appears in history.",
    investigate:
      "If the order exists but the projection is stale, separate the source backlog, stream history and consumer checkpoint. Retain the same identity during reconciliation. The example covers one private bucket-backed node and the event implementation is still under development.",
  },
  "event-stream": {
    command: streamStart,
    requests: calls(confirm, get("/events"), get("/subscription")),
    design:
      "Define the event payload. Give the event family a version and use the order ID as its key.",
    lines: ["struct OrderConfirmed", "}"],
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
      "Limit the batch by record count and bytes. Save and sync each effect with its inbox receipt before acknowledging the batch.",
    lines: ["let options = BatchOptions", "};"],
    expect:
      "The retry path applies one fresh effect while leaving the checkpoint at zero. Processing the delivered record again acknowledges it with zero fresh effects. The final projection contains one order totaling 1200 cents. Repeat empty polls if publication is still pending.",
    investigate:
      "Stop between retry and process, restart on the same directory and read the projection before processing again. If the count doubles, inspect whether the inbox and effect shared a transaction, whether sync completed and whether the consumer changed its inbox name.",
  },
  http: {
    project: "hello",
    requests: calls(get("/hello"), post("/hello")),
    design:
      "Reject unsupported methods before processing the request. This handler accepts only GET.",
    lines: ["support::method(", "support::method("],
    expect:
      "GET returns 200 and a JSON greeting with hello set to Cellar and language set to Rust. POST returns 405 and a description of the allowed method.",
    investigate:
      "The /health path also returns the greeting. That proves the stateless handler can run. To check recovery, use a separate named-cell read with a known expected version and verify that the intended instance is serving.",
  },
  events: {
    command: test("native_events"),
    design:
      "Read the request’s abort signal to detect a disconnect. Reconcile any writes that may already have committed.",
    lines: ["let signal = owner", ".expect("],
    expect:
      "The fixture observes the incoming signal during disconnect, checks its event target and abort reason and verifies lifecycle cleanup. It also exercises background work and timer retirement.",
    investigate:
      "A request signal can be absent outside an incoming request. The example uses expect inside a test with a known signal. Application code should handle absence explicitly and avoid retaining the old context for another invocation.",
  },
  streams: {
    project: "streaming/project-rust",
    requests: "curl -N " + url + "/events",
    design:
      "Create a response stream and hand the writer to its producer. Await each write so a slow reader can limit production.",
    lines: ["let pipe =", "let producer ="],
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
      "Accept the server socket for hibernation before returning the client socket in the upgrade response.",
    lines: ["let pair =", "))"],
    expect:
      "The client helper receives native Rust hello. The state endpoint reports one message after a single successful exchange on fresh data. An ordinary GET without upgrade headers to the other room returns 426.",
    investigate:
      "An accepted upgrade does not prove a later frame reached its destination. For reliable chat, assign sequence numbers, retain messages and let clients present the last processed position on reconnect.",
  },
  sockets: {
    command: test("native_sockets"),
    design:
      "Open the connection and wait for it to be ready before writing bytes.",
    lines: ["let socket =", "socket.opened"],
    expect:
      "The test covers connection leases, policy checks, half-close and event cleanup. Treat a successful open, an accepted write and an application reply as distinct outcomes.",
    investigate:
      "A peer may read the request and close before returning a reply. Close or release both stream directions and use a protocol-level identity for an uncertain mutation. Keep reads bounded when a peer never sends its final frame.",
  },
  assets: {
    project: "static-assets",
    requests: calls(get("/"), get("/assets-binding/index.html")),
    design:
      "Rewrite the URL to the root path, then fetch it through the `ASSETS` binding.",
    lines: ["url.set_path", "))"],
    expect:
      "Compare the bodies of the root request and the explicit binding request. Both reach the packaged index. Inspect the Content-Type before wiring a client that expects JSON on a neighboring API route.",
    investigate:
      "A successful status with an HTML body on an API route often indicates the fallback handled the request. Compare the configured path precedence, the compiled route and the staged manifest. Changing a source asset requires repackaging it.",
  },
  cache: {
    command: test("native_assets_cache"),
    design:
      "A cache put consumes the response body. Keep a separate copy if the client also needs it.",
    lines: ["let cache = context.caches", ".await?;"],
    expect:
      "The compatibility test exercises request validation, response body ownership and the always-miss behavior. A successful put followed by a miss is the expected result for this implementation.",
    investigate:
      "Inspect the method, response status, Vary header and body state when put fails. The implementation refuses non-GET keys, a 206 partial response, Vary containing an asterisk and an already used body. If the application requires actual reuse, supply it at a separate cache layer.",
  },
  "html-rewriter": {
    command: test("native_html_rewriter"),
    design:
      "Register a selector for `main`. The handler sets a tenant attribute as the HTML passes through the transform.",
    lines: ["let rewriter =", ");"],
    expect:
      "The example expects a main element with data-tenant set to 0. The integration target exercises the transformation directly, including input that arrives in separate chunks.",
    investigate:
      "Check whether the selector matches the tokenized input and whether the original body has already been consumed. Avoid propagating a fixed Content-Length after a size-changing transformation. A late stream failure can leave the client with only a prefix.",
  },
  values: {
    project: "webapi",
    requests: calls(get("/webapi"), get("/webapi?sample=one")),
    design:
      "Compress the bytes with gzip and verify that decompression restores the original value.",
    lines: ["let compressed =", ");"],
    expect:
      "The HTTP example produces a pathname of /webapi, the x-example value rust and a SHA-256 digest of the fixed cellar bytes. The query parameter does not alter the pathname. The Codecs example shows a separate compression round trip.",
    investigate:
      "If a digest changes, compare the exact byte lengths, encoding, trailing newline and normalization rules on both sides. A decompressor may expand a small input considerably, so apply a decoded size budget as well as an input limit.",
  },
  loader: {
    project: "facets",
    requests: facet,
    design:
      "Set outbound permissions before loading the compiled worker. This example denies outbound access.",
    lines: ["let mut code =", "let worker ="],
    expect:
      "The first POST starts a child and increments its count. The following reads report 1 for demo and 0 for another. The two roots can use the same worker implementation while keeping distinct child state.",
    investigate:
      "Check the WORKERS binding, the registered class name and the requested startup properties if initialization fails. Separate a missing registration from a quota refusal. Repeatedly creating new worker identities can consume the loader budget.",
  },
  facets: {
    project: "facets",
    requests: facet,
    design:
      "Inside the parent’s startup closure, load the worker and select the class that will serve the child.",
    lines: ["let worker =", "Ok(Startup::new"],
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
      "Wait for port 8080 before forwarding the request. The example allows 20 seconds for startup.",
    lines: ["container.start(", ".await?;"],
    expect:
      "Alice and Bob report distinct identities. The fixed POST tool returns an exit code and captured streams. GET on the exec endpoint returns 405. Stop the host cleanly to release managed processes.",
    investigate:
      "For a startup timeout, check the engine, image, listening port and readiness report before requesting a new process. For an uncertain execution, inspect the existing job and its recorded result before deciding whether another run is safe.",
  },
  sandbox: {
    command: test("supervision", "cellar-container"),
    design:
      "Check the stored provider identity before running maintenance. A stale checkpoint must stop the operation.",
    lines: ["let journal =", ");"],
    expect:
      "The local supervision fixtures check uncertain operations, background retirement and replacement generations. They exercise provider lifecycle behavior without asking you to create a hosted sandbox.",
    investigate:
      "Keep the node journal and the original provider identity if a response is lost. Inspect the provider through its supported reconciliation path. Record an unresolved obligation when the backend is absent. A mock provider test cannot qualify hosted volume recovery or isolation.",
  },
};
const fence = (text: string) => "\x60\x60\x60sh\n" + text + "\n\x60\x60\x60";
export function walkthrough(id: string, source: string) {
  const x = exercises[id];
  if (!x) throw Error("Missing exercise for " + id);
  // The guide shows a single operation from the same example as the full source excerpt.
  const [first, last] = x.lines;
  const lines = source.split("\n");
  const start = lines.findIndex((s) => s.trimStart().startsWith(first));
  const end = lines.findIndex(
    (s, i) => i >= start && s.trimStart().startsWith(last),
  );
  if (
    start < 0 ||
    end < start ||
    end - start >= 9 ||
    lines.filter((s) => s.trimStart().startsWith(first)).length !== 1
  )
    throw Error("Review guide excerpt for " + id);
  const sample = lines.slice(start, end + 1);
  const indent = Math.min(
    ...sample.filter((s) => s.trim()).map((s) => s.search(/\S/)),
  );
  const project = x.project?.includes("/") ? x.project : x.project + "/project";
  const command =
    x.command ??
    native + "cellar -- dev examples/" + project + ".json --no-watch";
  const setup =
    x.prerequisite ??
    (command.startsWith("cargo nextest")
      ? fixture
      : "Use the [quickstart toolchain](/docs/start/quickstart/#1-run-the-counter) from the repository root. Start one example on port 9876.\n\nCounts assume fresh state. A restart keeps the data.");
  return [
    "## How to use it",
    x.design,
    "```rust\n" + sample.map((s) => s.slice(indent)).join("\n") + "\n```",
    "[View the full example](#example-code-0)",
    "## Try it locally",
    setup,
    fence(command),
    ...(x.requests
      ? [
          "When the listener is ready, open another terminal.",
          fence(x.requests),
        ]
      : []),
    "### Expected behavior",
    x.expect,
    "## Troubleshooting",
    x.investigate,
  ];
}
