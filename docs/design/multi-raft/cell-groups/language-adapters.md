<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# JavaScript and Python cells on shared groups

Purpose: Define how JavaScript and Python cells are declared, admitted, executed and qualified on shared-group Raft durability.

Status: design for CG17-07 and formal cases 1, 10, 13 and 19, proposed on
2026-12-01. The user accepted every recommendation the same day; see
[Decisions](#decisions). Increments 1 to 3 are implemented; see
[increment 1](#increment-1-status), [increment 2](#increment-2-status) and
[increment 3](#increment-3-status). JavaScript and Python cells, including
their paths of the [WebSocket design](websocket-sessions.md), run on shared
groups. The
[2026-12-01 audit](remaining-work.md#audit-on-main-4135487d6--2026-12-01)
schedules JavaScript cells after the work already started that day. No
increment below qualifies a formal case or a complete primitive family.
References are `path:line` at `main` revision `cc89421a0`. Statements marked
*inferred* follow from reading the code and are not yet covered by a test.

## Summary

- **Gap.** Both language adapters implement only `Application` and `Cell`.
  Neither overrides `Application::resolve_raft_class`, whose default refuses
  with `UnsupportedFactory` (`crates/cellar/application/mod.rs:226-240`). The
  host therefore never builds a Raft definition for a language class.
- **Mechanism.** Each adapter composes a `Registry` that owns its shared
  classes. `Registry::raft_cell` binds a factory that calls the adapter's
  existing cell constructor, and the adapter delegates Raft resolution and
  configuration admission to that Registry. No new `cellar` API is needed.
- **Behavior.** Guest SDK operations already run inside the original native
  invocation and call the Rust APIs that Rust cells call, so most of them
  inherit shared-group behavior. The adapters add the declaration, a marker for
  shared cells, a few refusals and a typed refusal code.
- **Order.** The JavaScript WebSocket path comes first, on V8 and Node. Python
  follows through the same increments.

## Current state

1. Neither adapter has a Raft hook. JavaScript implements `Application` at
   `crates/cellar-javascript/application.rs:1028-1134`, and Python at
   `crates/cellar-python/application.rs:686-790`. The JavaScript guide places
   JavaScript-authored Raft commands outside the adapter's contract
   (`crates/cellar-javascript/README.md:70-71`).
2. `RaftClass::with_cell_factory` is `pub(in crate::application)`
   (`crates/cellar/application/consensus/class.rs:1413-1429`). The public
   `Registry::raft_cell` calls it (`crates/cellar/application/mod.rs:483-491`).
   Its factory type, `Fn(Context, &CellIdentity) -> Result<Arc<dyn Cell>>`
   (`mod.rs:279`), is the shape of both adapters' `create_cell`.
3. A shared class serves only after configuration admission installs its
   digest. See [configuration admission](#configuration-admission-and-the-route).
4. Guest operations run in the original native invocation
   (`crates/cellar-guest/README.md:52-55`) and call ordinary SDK methods
   (`crates/cellar-guest/operations.rs:284-481`,
   `crates/cellar-guest/transport.rs:302-617`). Those methods already branch on
   a shared context, for example `WebSocketPair::new`
   (`crates/cellar/application/websocket.rs:136-151`) and `Storage::sync`
   (`crates/cellar/application/storage/mod.rs:796-806`).
5. The coverage expander creates cell-group Raft cells only for the `native`
   feature. `python` and `javascript` appear only in Fleet and bucket
   compatibility cells (`tools/multi-raft/primitive_coverage.py:264-293`). As
   written, CG-17 acceptance requires no language cell on a shared group.

## Declaration

A deployment declares a language shared class in two places: the compiled
host, which is the Rust `main` that builds the adapter's `Source`, and the
deployment configuration.

### Compiled declaration

The accepted adapter API (decision 1) adds one declaration per shared class.
The class's events must already be registered:

```rust
// Accepted on 2026-12-01 and implemented in increment 1. Python's Source
// takes the same declaration.
let source = Source::new(include_str!("app.bundle.js"), "app.ts")
    .events([EventKind::Fetch])
    .cell_events("Room", [
        EventKind::Fetch,
        EventKind::Alarm,
        EventKind::WebSocketMessage,
        EventKind::WebSocketClose,
    ])
    .shared_cell("Room", SharedCell {
        schema_version: 1,
        schema_digest: ROOM_SCHEMA, // nonzero, owned by the application
        initializer: include_str!("room.sql").into(),
    })?;
```

The application owns `schema_version` and `schema_digest`, as it does with
`RaftClass::new` (`class.rs:517-528`), and changes them when its SQL schema or
stored formats change. Neither authorizes a migration (`class.rs:487-489`).
Everything else is derived from registrations that the adapter already
validates, so the Raft definition cannot disagree with the handlers.

### Derived Raft definition

The adapter makes these calls in this order:

| Step | Registration | Raft definition | Reason |
| --- | --- | --- | --- |
| 1 | `shared_cell(class, …)` | `RaftClass::new(class, schema_version, contract digest)` | The [contract digest](#schema-identity-and-code-digest) binds the adapter |
| 2 | Initializer SQL | `.initializer(sha256("cellar-language-initializer-1" ‖ sql), \|_, tx\| tx.execute_batch(sql))` | Enrollment requires an initializer (`crates/cellar/durability/raft/cell_groups/dispatch/enrollment.rs:208-210`). `CommandTransaction::execute_batch` is public (`crates/cellar/storage/sqlite/command.rs:73-77`). |
| 3 | `EventKind::Fetch` | `.cell_fetch(sha256("cellar-language-cell-fetch-1"))` | Buffered fetch commands (`class.rs:1244-1259`) |
| 4 | `EventKind::Alarm` or any WebSocket event | `.durable_callbacks()` | Alarms and session leases use this scheduler (`class.rs:1194-1208`, `1276-1281`) |
| 5 | Any WebSocket event | `.cell_websockets()` | Shared sessions; needs steps 3 and 4 (`class.rs:1261-1294`) |
| 6 | `Source::filesystem(class, policy)` | `.filesystem(policy)` | Installs durable callbacks only if step 4 did not; a second `durable_callbacks` call would refuse (`class.rs:680-698`, `1199-1205`) |
| 7 | The class's factory | `Registry::raft_cell` | Binds the factory; the filesystem must precede it (`class.rs:689-691`) |
| 8 | Typed RPC services and consumer contracts | `Registry::rpc_service`, `Registry::rpc_contract` | `configured_rpc` adds one command per method (`class.rs:1603-1632`); both catalogs keep the same codec limits |

The adapter cannot read a class's capabilities back: `has_websockets` and
`has_native_callbacks` are crate-private (`class.rs:1296`, `2132`). It derives
every call from its own registrations instead. Any `RegistrationError` refuses
runtime startup.

### Schema identity and code digest

`RaftClass::new` hashes the class name, version and supplied digest
(`class.rs:607-652`). `bind_command_manifest` then folds in the initializer
digest, every command digest, the filesystem policy, the fetch and WebSocket
markers, the system commands and the admitted configuration digest
(`class.rs:2453-2589`). Each namespace stores that schema digest, and
`resolve_raft_namespace` compares it (`mod.rs:242-254`). It also binds images
and archives (`crates/cellar/durability/raft/group_host/resources.rs:248-259`),
so changing it requires a fresh namespace.

The adapter passes a contract digest to `RaftClass::new`:

```text
sha256("cellar-language-shared-class-1"
       ‖ backend         "javascript-v8" | "javascript-node" | "python"
       ‖ bridge format   1, under the format-1 hard-cutover rule
       ‖ schema_digest)
```

The backend term requires the same parent runtime on every voter. A
[mixed-language facet](facets.md#mixing-rust-python-and-javascript) can run in a
different adapter on that voter. Its registered backend and handler contract
also enter the parent manifest, so the same child providers must be available
after a leader move. The event set needs no term of its own: each event maps to a
command or system command that the manifest already binds.

`Registry::raft_workflow` also binds compiled code. Its digest "must change
with its code or replay contract" (`mod.rs:540-565`), because Workflow replays
code across leaders. Ordinary shared cells replay nothing. The leader executes
once, followers apply bytes (`class.rs:1194-1198`), and retries return receipts
instead of rerunning code
([shared execution](qualification.md#shared-execution-and-proof-contract)).

Unlike Rust, the adapter can compute a code digest: the bundle bytes for V8,
the packaged inventory hash for Node
(`crates/cellar-javascript/runtime/node/package.rs:11-27`), and for Python the
source, its distribution pins and the verified inventory
(`crates/cellar-python/runtime/inventory.rs:14-21`). Decision 2 leaves that
digest out of the voting identity for ordinary cells, as Rust cells do, and
requires it for any future JavaScript or Python Workflow.

### Initializer

The initializer runs once per cell, in a private SQL transaction, under the
framework callback guard (`class.rs:713-770`). It is synchronous and runs on a
shared SQL worker, so it cannot call into a language runtime without blocking
that worker. The accepted form (decision 3) is declarative: SQL text run
with `execute_batch`, whose content digest is the initializer digest. The
built-in Queue service already digests its schema text this way
(`crates/cellar/application/consensus/native_services.rs:128-134`). A class
without a schema declares empty SQL, because enrollment still needs an
initializer.

### Deployment configuration

The deployment names the class in `do_classes` and its bindings, as it would
for a Rust cell. Its namespace is provisioned in Raft mode with the configured
class's schema digest, a minimum durability and an image storage form
(`crates/cellar/durability/raft/catalog.rs:143-154`). Provisioning resolves that
digest through the compiled application
(`crates/cellar/node/native.rs:383-445`), and refuses when
`supports_cell(class)` is true (`native.rs:436-439`). The composed adapter
therefore reports Fleet classes only from `supports_cell`.

### Declaration-time refusals

`Source::validate` refuses these before the runtime starts:

| Declaration | Reason |
| --- | --- |
| Any WebSocket event without `WebSocketClose` | Lease work calls the close callback for each lost session and requires `Output::Done` (`crates/cellar/application/consensus/native_cell.rs:1004-1043`). The adapter refuses an unregistered event (`crates/cellar-javascript/application.rs:545-548`), so a lost row would never be removed (*inferred*). |
| `workers_lifetimes` or `workers_http_streams` on a Source with shared classes | Both run work through `Context::wait_until`, which refuses on a shared context outside Workflow turns (`mod.rs:1112-1121`; `crates/cellar-javascript/lifetime.rs:21-40`; `crates/cellar-guest/transport.rs:138-141`) |
| Untyped `EventKind::CellRpc` on a shared class | A shared class declares each operation in advance (`class.rs:1221-1242`). A catch-all method has no equivalent. |
| `WorkerRpc`, `Queue` or `Scheduled` handlers on a shared class | Application-level events; no command in the [derived definition](#derived-raft-definition) carries them to a cell |
| Fleet and shared classes in one Source | A Registry holding a shared class admits every deployment in shared mode (`mod.rs:508-516`), and shared mode requires each class a deployment names to be a Raft cell class (`mod.rs:587-622`). The Fleet classes could never serve. |
| Sandbox execution classes on a Source with shared classes | The adapters serve them through `Application::sandbox_executor`, not as Raft cell classes (`crates/cellar-javascript/application.rs:1029-1034`), so shared mode refuses them as it refuses Fleet classes |
| A class name that `RaftClass::new` refuses | Reserved names and invalid scopes (`class.rs:517-528`, `2619-2624`) |

## Mechanism

### Composed Registry (accepted)

At runtime start, after `Source::validate`, the adapter builds one `Registry`:

```rust
// Sketch of `crates/cellar-guest/shared.rs` and the adapters' constructors.
// `Proxy` holds the existing runtime, Source and session registry, so the
// Registry and its factories form no reference cycle.
let mut registry = Registry::new({
    let proxy = proxy.clone();
    // Raft Queue consumers and cron call the application handler.
    move |context, invocation| proxy.clone().invoke(context, invocation)
});
for (class, shared) in source.shared_classes() {
    let proxy = proxy.clone();
    registry = registry.raft_cell(
        shared.definition(class, backend)?,
        move |context, identity| proxy.create_shared_cell(context, identity),
    )?;
}
// Mirror the typed RPC services of shared classes and every consumer contract.
```

`create_shared_cell` is today's `create_cell`, except that it marks the cell
as shared. Its invocations use that marker to refuse the operations listed
under [other bridge APIs](#other-bridge-apis). Language constructors take no
SDK context (`crates/cellar-javascript/README.md:138-139`), so the constructor
critical sections that `Factory::create` records stay empty
(`native_cell.rs:44-53`).

The adapter's `Application` implementation routes each hook:

| Hook | Composed behavior |
| --- | --- |
| `uses_raft_primitives` | `Application::uses_raft_primitives(&registry)`. Call the trait method; the inherent method of the same name is private (`mod.rs:508`). |
| `raft_event_definitions`, `resolve_raft_class` | Delegated. `resolve_raft_namespace` keeps its default, which calls `resolve_raft_class` (`mod.rs:242-254`). |
| `validate_configuration`, `validate_deployment` | The adapter's checks (`crates/cellar-javascript/application.rs:1040-1066`), extended to accept shared classes, then the Registry's, which install the configuration |
| `supports_cell`, `create_cell` | Fleet classes only. The native worker refuses Fleet execution of a class that resolves to a Raft definition (`crates/cellar/runtime/workers/native/mod.rs:958-968`). |
| `rpc_catalog` | The Source's catalog, which the mirror copies |
| `invoke` | Unchanged; stateless invocations stay on the native worker |

The core already composes applications this way. The container supervision
wrapper delegates every hook, including `uses_raft_primitives` and
`raft_event_definitions`
(`crates/cellar/application/container_supervision/registry.rs:248-330`).
`AxumApplication` delegated configuration and Raft resolution, but not
`uses_raft_primitives` (`crates/cellar-axum/application.rs:61-131`); increment
2 adds that delegation (see [risks](#risks)).

The composition is sound because the factory signature, admission, digests,
built-in services and cron all run on the Registry's own code paths. Its
caveats are those the table handles: delegate `uses_raft_primitives`, mirror the
RPC catalog, forward Queue and cron batches, keep `supports_cell` for Fleet
classes and avoid reference cycles.

### New public binding API (not chosen)

The alternative exposes enough of `cellar` for an adapter to build its own
definitions: a public cell factory on `RaftClass` and public configuration
admission (`AdmittedCellConfiguration` and `configured_rpc`). A larger variant
moves admission out of `Registry` into the host, so that every `Application`
that declares Raft classes is admitted the same way.

| Concern | Composed Registry | New public API |
| --- | --- | --- |
| New `cellar` API | None | Factory binding and admission types become public contracts |
| Admission policy | One path, `Registry::prepare_raft` (`mod.rs:569-684`) | The adapter repeats the shared-mode class checks, built-in services, cron and installation, or the host takes them over |
| Built-in SQL, KV, Queue and Workflow services and cron | Reused (`mod.rs:646-680`, `750-781`) | Exposed or duplicated |
| Partial delegation, such as Axum's | Unchanged | Host-owned admission would remove it |
| Size | Two adapter changes | A cross-cutting core change |

Decision, accepted on 2026-12-01: compose a Registry. Reconsider host-owned
admission only if a third adapter needs the same delegation.

### Configuration admission and the route

1. The host constructs the application and calls `validate_deployment`
   (`crates/cellar/node/native.rs:530-546`), or `validate_configuration` when
   it provisions a namespace (`native.rs:396-435`).
2. `prepare_raft` requires every class the deployment names, apart from
   built-in services, to be a Raft cell class with a factory
   (`mod.rs:587-622`). It builds an `AdmittedCellConfiguration` from the
   options, services and assets, and takes its digest (`mod.rs:631-640`). Each
   class is then configured: `configured_rpc` adds the generated RPC commands,
   and `configured_cell` rebinds the factory with the configuration
   (`class.rs:1557-1632`). The resulting `NativeCellFactory` holds
   `configuration: Some(digest)` (`native_cell.rs:398-554`). Built-in services
   are added (`mod.rs:646-680`), and the result is installed once
   (`mod.rs:686-700`, `792-795`).
3. `resolve_raft_class` now returns configured classes (`mod.rs:799-820`). The
   native worker requires native ingress and the configuration digest for each
   Raft cell class, and records the digest for stateless routing
   (`crates/cellar/runtime/workers/native/mod.rs:245-264`;
   `crates/cellar/application/consensus/native_ingress.rs:82-88`).
4. The digest becomes the cell's `route` (`native_cell.rs:923-933`). A dialed
   session refuses without it
   (`crates/cellar/application/websocket_shared.rs:489-493`). Since #255, a
   prober `Lease` wake also returns without effect when the route is missing
   (`crates/cellar/application/websocket_shared/prober.rs:229-240` at
   `61cbc1aee`).
5. The schema digest binds the configuration digest (`class.rs:2535-2543`), so
   one namespace serves one admitted configuration.

Without delegated admission, `resolve_raft_class` returns the unconfigured
class (`mod.rs:808-810`), and the native worker refuses it with
`ContractMismatch`.

The Registry installs one configuration and refuses a different digest
(`mod.rs:686-700`). The adapters' host examples return the same application
from every factory call (`crates/cellar-javascript/README.md:283-289`), so a
language host pins its deployment until restart. Raft-enabled daemons already
do (`crates/cellar/node/native.rs:122-123`).

## API mapping

The tables name each API as JavaScript, then Python where it differs. Rust
behavior and its owning design are authoritative; this section records how the
bridges reach it.

### WebSockets

A WebSocket class needs `cell_fetch`, `durable_callbacks` and
`cell_websockets`, all derived from its events. Behavior follows the
[session design](websocket-sessions.md).

| API | Guest operation | Shared-group behavior |
| --- | --- | --- |
| `ctx.websocketPair()`; `ctx.websocket_pair()` | `websocket.pair` | Allocates a shared session id. Without `cell_websockets` it refuses with `UnsupportedCapability` (`websocket.rs:136-151`; `websocket_shared.rs:102-112`, `132-142`). |
| `socket.accept({hibernating: true, tags})`; `accept(hibernating=True, tags=…)` | `websocket.accept` | Stages the session row, naming the ingress owner. Allowed only in an upgrade fetch (`websocket.rs:355-362`; `websocket_shared.rs:157-189`). |
| `socket.accept()`, `accept({polled: true})`; `accept()` | `websocket.accept` | Refuses with `UnsupportedCapability`: activation-pinned and polled endpoints (`websocket.rs:252-262`, `307-352`). Both facades default to `hibernating: false` (`crates/cellar-javascript/runtime/runner.js:1516-1523`; `crates/cellar-python/python/cellar.py:261-262`). |
| Return `webSocketResponse(socket)`; `WebSocketResponse(socket)` | Completion `{websocket}` | A 101 receipt holding the session id and headers (`transport.rs:279-290`; `websocket.rs:591-610`; `native_fetch.rs:167-180`) |
| `webSocketResponse(socket, {run})`; `WebSocketResponse(socket, run=…)` | `response.upgrade`, `websocket.next` | Refuses. `next` refuses with `UnsupportedCapability` (`websocket.rs:531-535`), and the early head reaches `wait_until`, which refuses (`transport.rs:147-156`). The marker should refuse `response.upgrade` itself. |
| `socket.send(data)`, `socket.close(code, reason)` | `websocket.send`, `websocket.close` | Staged, then released only after the invocation's proof. At most 512 KiB per invocation; more refuses with `Overloaded` (`websocket.rs:398-435`; `websocket_shared.rs:191-208`). |
| `setAttachment`, `getAttachment`; `set_attachment`, `get_attachment` | `websocket.attachment.*` | The replicated row, at most 16 KiB, in the invocation's transaction (`websocket.rs:437-462`) |
| `socket.tags()` | `websocket.tags` | Read from the replicated row (`websocket.rs:464-479`) |
| `ctx.websockets(tag)`, `ctx.websocket(id)` | `websocket.list` | Live rows, wherever their owners are (`websocket.rs:960-995`) |
| `setWebSocketAutoResponse`, `getWebSocketAutoResponse`; snake case in Python | `websocket.auto_response*` | The replicated pair (`websocket.rs:1012-1046`; `websocket_shared.rs:225-255`) |
| `socket.autoResponseTimestamp()` | `websocket.auto_response_timestamp` | The owner's reported value (`websocket_shared.rs:257-270`) |
| `ctx.connectWebSocket(url, protocols)`; `connect_websocket` | `websocket.connect` | Proves the invocation's writes, then dials from the leader process, which owns the session. Needs the route (`websocket.rs:858-873`; `websocket_shared.rs:482-498`). |
| `ctx.acceptWebSocket(response)`; `accept_websocket(response)` | `websocket.from_response` | Refuses with `UnsupportedCapability` (`websocket.rs:643-648`) |
| `websocket_open`, `websocket_message`, `websocket_close` handlers | Framework commands | Run on the cell's current leader (`native_cell.rs:893-922`) |
| A stateless handler returning `ctx.cell(b, n).fetchStream(req)`; `fetch_stream` | `cell.fetch_stream`, `{forward}` | Forwards the upgrade. The stateless handler is not a shared context, and the retained response keeps its upgrade (`transport.rs:249-271`, `338-360`). `cell.fetch` refuses upgrades (`crates/cellar-guest/values.rs:113-116`). |

### Storage, SQL and KV

| API | Guest operation | Shared-group behavior |
| --- | --- | --- |
| `ctx.storage.read`; `read`, `read_many`, `initial_storage` | `storage.read`, `storage.read_many` | Reads the private image (`storage/mod.rs:695-697`) |
| `ctx.storage.apply(batch)` | `storage.apply` | One synchronous private transaction with checks, puts, deletes and an optional alarm (`crates/cellar-guest/storage.rs:87-133`). Alarms need durable callbacks (`storage/mod.rs:300-313`). |
| `ctx.storage.sync()` | `storage.sync` | An owned checkpoint at the namespace minimum (`storage/mod.rs:796-806`) |
| `ctx.storage.sql(sql, params)` | `storage.sql` | SQL on the private image (`storage/mod.rs:809-811`) |
| `ctx.storage.getAlarm()` | `alarm.get` | The replicated alarm (`storage/mod.rs:836-842`) |
| `ctx.fs` | `filesystem.*` | The policy declared on the Raft class (`class.rs:680-698`). Family qualification belongs to case 27. |
| `ctx.kv(binding)`, `ctx.sql(binding)` | `kv.*`, `sql.query` | The Raft KV and SQL services, when declared (`crates/cellar-guest/operations.rs:364-427`; `mod.rs:646-657`; [named bindings](named-bindings.md)) |

### Fetch, cell calls and RPC

| API | Guest operation | Shared-group behavior |
| --- | --- | --- |
| A buffered fetch handler | `cell_fetch` command | The response is part of the receipt. The result limit bounds its size, 64 KiB by default (`crates/cellar/durability/raft/execution/mod.rs:81`), rather than the bridge's 1 MiB `max_body_bytes`. A larger body fails with `Overloaded`. |
| `streamResponse`; `StreamingResponse` | `response.start`, `response.write`, `response.finish` | The producer stays inside the shared invocation. The host drains the finite body into the command receipt within the result bound and original deadline. Public response bytes wait for the selected durability proof. |
| `ctx.openSse(tags)`; `ctx.open_sse(tags)` | `sse.open`, `sse.list`, `sse.send`, `sse.close` | Enable `Source::shared_cell_sse` on a shared class with Fetch and `websocket_close`. Return the response from a GET that accepts `text/event-stream`. The native ingress owns the transport. Later invocations can reacquire a session ID or list by tag, then send or close after their own proof. |
| `ctx.fetchStream(req)`; `fetch_stream` | `http.fetch_stream` | Outbound I/O after the invocation's source checkpoint ([shared execution facts](auxiliary-apis.md#shared-execution-facts)). Read the body inside the invocation; returning it is a streamed response. |
| `ctx.cell(b, n).fetch(req)`; `fetchStream(req)`; Python `get_by_name(n).fetch(req)` and `fetch_stream(req)` | `cell.fetch`, `cell.fetch_stream` | Both forms use the shared binding identity and receive the proof-backed child response. The streamed reader consumes the finite response inside the parent invocation. |
| Generated typed RPC clients | `cell.call` | A binding call within the parent's deadline (`crates/cellar/application/rpc/budget.rs:22-37`) |
| Typed RPC provider methods | `Invocation::CellRpc` | One generated command per method, checked against the mirrored catalog (`class.rs:1603-1632`; `crates/cellar-javascript/application.rs:460-481`) |

A streamed Fetch or object read reserves one invocation-owned response slot
before it calls the backend. The reservation counts against the same limit as
published responses and releases on failure, cancellation or a missing object.
A pending chunk read keeps the published slot charged. Cancelling the
response retires its forwarding capability and wakes the reader. A completed
read returns its stream to the invocation only if the slot still exists.
A failed or dropped read releases its slot and consumer.

### Alarms, queues and cron

| API | Shared-group behavior |
| --- | --- |
| Cell `alarm` handler | Durable callback work. The claim is proven before the handler runs, delivery is at least once, and failures back off (`native_cell.rs:609-666`, `1052-1150`). |
| `ctx.queue(b).send`; `queue(b).send` | The Raft Queue service, when declared (`operations.rs:428-439`; `mod.rs:658-663`) |
| Application `queue(batch, ctx)` and `settle` | Raft Queue consumers call the Registry's application handler (`native_services.rs:121-170`), which forwards to the adapter |
| Application `scheduled` and `noRetry` | Raft cron calls the same handler (`mod.rs:750-781`) |

An application without shared cells can select Raft SQL, KV, Queue and cron for
stateless handlers with the JavaScript or Python `Source::raft_primitives()`
builder. The composed Registry validates the configured services and the
deployment names their Raft namespaces. A `SharedCell` declaration already
selects the same service adapters.

Queue and cron keep their configured callback deadlines. A dependent mutating
binding call pins its deadline to the earlier of the source deadline, any
shorter explicit call deadline and the routing layer's one-minute ceiling.
Target resolution, enrollment, submission and same-identity retries share
that deadline.

### Other bridge APIs

These refuse on shared cells. The shared marker lets the adapter refuse them
with `UnsupportedCapability` before any effect:

| API | Reason |
| --- | --- |
| The Workers profile: `workers.callback.*`, `workers.rpc*`, `workers.r2.*`, `workers.container.*` and result-session delegates | Built on `wait_until` and Fleet lifetimes. `workers.callback.begin` schedules the block or transaction before it calls `wait_until` (`crates/cellar-javascript/callbacks/mod.rs:189-193`), so on a shared context the joined work already exists when the call fails. The synchronous pump blocks its polling thread inside `transaction_sync` for up to `turn_timeout` (`crates/cellar-javascript/callbacks/synchronous.rs:142-158`); on a shared group, that thread is a shared SQL worker. |
| `ctx.container`, `ctx.sandboxes` | Shared guest classes use explicitly registered named Docker slots through `ctx.containers`. The default Container and sandbox facades require their own shared owners. |
| Untyped cell RPC and capability-bearing RPC values | Leased capabilities need their own session adapter (`class.rs:1221-1222`) |

Variables, the clock and other stateless reads work unchanged.

### Typed refusal envelope

Rust refuses these APIs with `CommandFailure::UnsupportedCapability`, but the
guest envelope has no case for `CommandFailure`. It reports an unrecognized
error as `HostError/unknown` for a known read and `Ambiguous/unknown` otherwise
(`crates/cellar-guest/failure.rs:182-199`). A refused `websocket.accept`
therefore reaches the application as an ambiguous mutation.

Decision 4 adopts a fixed mapping. A native `UnsupportedCapability` from an
invocation-local operation (`websocket.*`, `response.*`, `storage.*`,
`alarm.*` and `request.body.*`) becomes its own code with outcome
`not_committed`, as does `Overloaded` from WebSocket session allocation and
staging (`websocket.pair`, `websocket.send` and `websocket.close`). Every other
failure of a dial or a checkpoint keeps its classification, because they can
fail after their effect began; their `UnsupportedCapability` refusals come
before it (`websocket.rs:858-867`; `websocket_shared.rs:489-493`;
`crates/cellar/application/storage/transaction.rs:417-423`). Binding
operations keep their classification too, because a child's refusal can
follow committed work. Adapter refusals of the operations in
[other bridge APIs](#other-bridge-apis) use a dedicated marker that always
reports `UnsupportedCapability/not_committed`. A dial from a class that does
not handle `websocket_open` refuses the same way, because the dialed session's
first event is an open
([cell-dialed sessions](websocket-sessions.md#cell-dialed-sessions)).

## Execution model

**Leader and followers.** Only the leader's process runs V8, Node or CPython for
a shared command. Followers apply the committed image and never run callbacks
(`class.rs:1194-1198`). Every voter still needs the same compiled declaration,
for the schema digest, and a running runtime, because any voter can become
leader. One engine thread or event loop per process serves every cell that the
process leads (`crates/cellar-javascript/README.md:50`;
`crates/cellar-python/python/runner.py:3`).

**Polling.** A language invocation is a Rust future, the adapter's `run_inner`,
which the shared SQL owner polls inside the command's turn
(`crates/cellar/durability/raft/execution/cell_rpc.rs:131-151`). The runtime
runs on its own thread. The Rust side sends it messages with non-blocking
`try_send` (`crates/cellar-javascript/runtime/mod.rs:209-211`, `239-262`;
`crates/cellar-python/runtime/mod.rs:302-335`), so the asynchronous bridge never
waits for guest code on a shared SQL worker. The Workers synchronous pump does
wait, which is one reason it refuses.

**Writer parking.** An invocation holds the cell writer while it runs. It can
park only after a proven checkpoint, with no unproven private writes and no open
transaction, and only when every active framework task is proven external I/O
(`cell_rpc.rs:93-97`; `crates/cellar/storage/sqlite/command.rs:362-393`;
`storage/mod.rs:71-77`). A language invocation waiting for its runtime has no
framework task. Before its first proven checkpoint, it keeps the writer while
guest code computes. After that checkpoint it is parkable, and the SQL owner
parks it when no wake is pending
(`crates/cellar/durability/raft/host_sql/cell_groups/suspended_rpc.rs:1029-1035`;
`rpc_resume.rs:20-47`). Another invocation of the same cell may then commit,
and later Storage calls read the latest committed image
([cursor ownership](qualification.md#storage-sql-cursor-ownership)). A
read-modify-write across `sync()` therefore needs a checked batch, which refuses
with `Conflict/not_committed`. Rust cells follow the same rule: a proven SDK
wait releases their writer too
([shared execution](qualification.md#shared-execution-and-proof-contract)).

**Framework tasks.** The bridge's pending operations belong to the root future
and are not framework tasks. The Rust APIs those operations call may schedule
framework tasks: binding and HTTP I/O enter through `RaftDispatch` after the
source checkpoint, and `Storage::transaction` and `block_concurrency_while` run
as [joined work](auxiliary-apis.md#increment-1-joined-invocation-work). These
tasks join before the receipt even when the bridge drops its future, and a
failed task fails the command.

**No guest code in replicated SQL callbacks.** `storage.apply` and
`storage.sql` execute marshalled values in Rust, and the initializer is
declarative SQL. SDK network effects happen only after the source proof.
Guest-native I/O bypasses these gates: Node's network and file APIs, and
Python's sockets, are outside Cellar's guarantees
(`crates/cellar-javascript/README.md:239-241`). On a shared group, such I/O can
reveal private writes that never commit, for example from a leader whose term
ends.

**Deadlines.** A shared command keeps its original deadline, which the SQL owner
checks before polling a suspended invocation (`suspended_rpc.rs:869-873`).
Expiry ends the command and drops the root future. The bridge's `Lifetime` then
revokes the invocation's authority
(`crates/cellar-javascript/application.rs:550-553`, `1019-1026`), and pending
guest promises settle with `ContextExpired/unknown`
(`crates/cellar-javascript/README.md:492-498`). The V8 turn budget and the Node
heartbeat bound liveness, not request time
(`crates/cellar-javascript/README.md:567-571`). Typed RPC budgets derive from
the parent's deadline (`budget.rs:22-37`).

**Cancellation and leader loss.** A stale fence aborts staged WebSocket output
and closes the targeted sessions with 1012
([two-phase delivery](websocket-sessions.md#outbound-frames-two-phase-delivery)).
Committed checkpoints survive, an unfinished receipt stays ambiguous, and retry
admission never reruns the factory or handler
([shared execution](qualification.md#shared-execution-and-proof-contract)).
Guest code that keeps running after revocation can no longer call the SDK.

**Joined shutdown.** JavaScript bootstrap returns from its host closure, after
the node and its Raft owners have joined, and only then stops and joins the
engine (`crates/cellar-javascript/runtime/mod.rs:497-527`). Python's runner
keeps the interpreter serving until the host thread finishes, then joins that
thread (`crates/cellar-python/runtime/mod.rs:686-723`). In both adapters, the
runtime outlives every shared owner that can poll it.

**Capacity.** JavaScript and Python return `ApplicationOverloaded` when their
invocation budget is full. Native HTTP ingress maps a propagated adapter
refusal to 503 and reports an unknown mutation outcome. The caller may have
committed a checkpoint before a nested invocation is refused. Shared-group
saturation, cancellation and reuse of the released capacity still need runtime
qualification. The JavaScript limits of 64 invocations and 4,096 retained objects
(`crates/cellar-javascript/README.md:556`) must be sized against the number of
cells a process leads.

## Increments

Increments 1 to 5 land with owning unit tests and native RF3 tests in both image
forms and both minima. None qualifies a formal case.

1. **Declaration and admission.** The `SharedCell` declaration for V8, Node and
   Python; the composed Registry, its factories and full delegation; the RPC
   catalog mirror and the forwarded application handler; the shared marker,
   declaration-time refusals and the typed refusal envelope. Tests check the
   derived manifests and digests, configured admission, provisioning through
   `namespace_class`, and a JavaScript counter cell that uses storage, `sync`
   and an alarm through native ingress across a leader move.
2. **JavaScript WebSocket path.** The streaming example's `Room` as a shared
   class, on V8 and Node, through native ingress and through the Axum
   `CellarService` ingress. The scenario follows
   `shared_group_websocket_sessions_survive_leader_moves` and its Axum variant
   (`crates/cellar/tests/native_cell_groups_primitives.rs:438-455`): upgrades on
   any node, attachments, tags and auto-responses, frames across leader moves
   and leader loss, owner loss with 1006 close callbacks, a dialed session
   across a leader move, and typed refusals of polled endpoints. The real
   RustFS profile follows.
3. **Python parity.** Increments 1 and 2 for Python, plus `cell_initial_reads`.
4. **Bindings, RPC and services.** Typed RPC providers and clients, `cell.fetch`
   and `fetchStream`, SQL, KV and Queue bindings, and Raft Queue consumers and
   cron through the forwarded handler, in both languages.
5. **Lifecycle.** Guest handlers held across deadline expiry, cancellation,
   capacity saturation, leader loss and joined shutdown, as CG17-08 requires.
   Measure parks and resumes per invocation (risk 1), and verify JavaScript's
   typed overload refusal through shared-group ingress.
6. **Coverage and runner.** The requirement change chosen under decision 6,
   language inventory entries, and JavaScript and Python application packages
   for the [runner](primitive-runner.md#components), where the application is
   the package that the native voter loads.

### Increment 1 status

Implemented on branch `claude/cg17-js-shared-cells`:

- `crates/cellar-guest/shared.rs` derives each class's `RaftClass` from its
  `SharedCell` and registered events, in the order of the
  [derived definition](#derived-raft-definition), and composes the Registry
  with the forwarded application handler and the mirrored RPC catalog. It also
  names the operations that the shared marker refuses.
- Both adapters take `Source::shared_cell`, refuse the
  [declarations](#declaration-time-refusals) that shared groups cannot serve,
  delegate the Raft hooks to the composed Registry, and mark each shared cell's
  invocations. V8, Node and Python pass their own backend into the contract
  digest.
- `crates/cellar-guest/failure.rs` maps refusals as the
  [typed refusal envelope](#typed-refusal-envelope) describes, and the Python
  facade adds `cellar.UnsupportedCapability`.

Tests: the `shared` unit tests in `cellar-guest` cover the derived
definitions, digests, declaration refusals, configured admission and the RPC
mirror. Each adapter's `application` tests cover registration and
declaration-time refusals; V8's also cover Registry delegation and the public
checks of managed provisioning (`crates/cellar/node/native.rs:383-445`).
The native RF3 test `crates/cellar-javascript/tests/shared_cells.rs` runs a V8
counter cell on three voters in one process, in both image forms and both
minima: increments through every node's ingress, the declarative initializer, a
typed refusal, and an alarm before and after a leader move.

Not covered yet: the Node and Python runtimes on a shared group (their
declarations share V8's checks; Python's RF3 is increment 3), a managed
namespace provisioned by the native voter command, process loss and real
RustFS.

### Increment 2 status

Implemented on branch `claude/cg17-js-websockets`:

- `crates/cellar-javascript/tests/shared_websockets.rs` runs the streaming
  example's `Room` as a shared class. As in the example, the stateless handler
  forwards every room request, upgrades included, with `fetchStream`, and the
  cell accepts hibernating, tagged sessions and proves each counted message
  before its echo. The example's own host stays a Fleet host: a shared class
  needs a Raft voter host, which increment 6 packages for the runner.
- The scenario follows `crates/cellar/tests/support/cell_group_websocket.rs`.
  Sessions upgrade through a follower's and the leader's ingress and use an
  attachment, tags, an auto-response pair and broadcasts to local and remote
  owners. `accept()` and `accept({polled: true})` refuse with
  `UnsupportedCapability/not_committed`, and the cell dials an external
  server. After a leader move, attachments, broadcasts, the pair, two renewal
  rounds of auto-response times and the dialed session keep working. The test
  then stops the leader's voter while it owns a session: frames continue under
  the re-elected leader, the lost session receives its 1006 close callback,
  and a reconnect lists only live sessions.
- Variants: V8 and Node through native ingress, and V8 through an Axum router
  that mounts `CellarService` (`Node::start_external`), each in both image
  forms and both minima. The `rustfs_` variants of the two native ones form
  the `javascript-websockets` suite of `tools/multi-raft/cell_groups.py`,
  which now builds an adapter crate's test target.
- `crates/cellar-javascript/tests/support/shared_cluster.rs` takes the class,
  binding, variables, store and ingress, and stops voters.
- `AxumApplication` delegates `uses_raft_primitives` and
  `raft_event_definitions` ([risk 9](#risks)).

Every variant passed in all four configurations, on the local store and on
real RustFS; the
[progress record](progress.md#cg-17-javascript-websocket-sessions-language-adapters-increment-2)
has the earlier runs. The `javascript-axum-websockets` suite now exercises
the same Room through the ordinary Axum `CellarService` for V8 and Node
at hosted materialized Quorum. Both passed on owned RustFS with host
`004aacbdc`. They retained the surviving sessions and metadata across the
leader move and delivered a 1006 close for the stopped owner. The remaining
Axum profiles, independent process loss, owner partitions and the CG17-08
lifecycle matrix still need evidence.

### Increment 3 status

Implemented on branch `claude/cg17-python-shared-cells`:

- Python reuses increment 1's declaration, refusals and typed errors
  unchanged. Increment 3 qualifies them with CPython 3.14 and adds the Python
  scenarios.
- `crates/cellar-python/tests/shared_cells.rs` runs a Python `Counter` through
  the shared counter scenario. Its increments use `cell_initial_reads`: the
  adapter captures the declared keys in the command's turn on the leader, from
  the cell's private image (`crates/cellar-python/read_batch.rs:27-35`), and a
  checked write against that snapshot would refuse a stale capture. Its early
  response head refuses with `UnsupportedCapability/not_committed`.
- `crates/cellar-python/tests/shared_websockets.rs` runs a Python `Room`, the
  streaming example's Python `Room` with the scenario's routes, through
  increment 2's session scenario. The Python facade has no polled accept, so
  the `Room` sends that operation directly.
- CPython starts once per process (`crates/cellar-python/runtime/mod.rs:541`),
  so both targets use `harness = false`, and one application serves each
  configuration's cluster in turn: the four configurations share one admitted
  deployment. `shared_websockets` follows libtest's command line for
  `--list`, `--ignored` and exact selection, so its `rustfs_` case runs as the
  `python-websockets` suite of `tools/multi-raft/cell_groups.py`.
- The JavaScript tests and the Python tests share one scenario module each:
  `tests/support/shared_counter.rs` and `tests/support/shared_sessions.rs` in
  `cellar-javascript`.

The `python-axum-websockets` RustFS suite uses the same Python `Room` through
the ordinary Axum `CellarService` at materialized Quorum. It passed on host
`004aacbdc`. The surviving owner retained frames, tags, attachment and
auto-response state across a leader move and the later leader stop. The
stopped owner's session produced a 1006 close event. A new connection and
the typed polled refusal remained available. The three voters share a host
process. The remaining Axum profiles, independent process loss, owner
partitions and the CG17-08 lifecycle matrix still need evidence.

### Increment 4 development fixtures

`shared_bindings` exercises buffered and streamed child fetch, SQL, KV and Queue
bindings, and forwarded Queue and cron handlers. The guest, SQL, KV, Queue and
cron namespaces each have their own RF3 group. One voter reads the completed
cron history entry and another serves the guest-written value for that exact
occurrence through native ingress.

The packaged named-cell probe uses the guest `StorageProbe` and `StoragePeer`
classes in separate groups. It loses both successful public replies, reads the
original child receipts at the namespace minimum and verifies their results
again after a later peer write. Changed input under either child ID must
return `CommandConflict`. The public replay also returns the original values
and keeps the peer's write count unchanged. The diagnostic selects any of the
16 named retry deployment shapes with `--probe guest-named-retry` and
`--runtime Node`, `V8` or `CPython`. Independent RustFS runs remain due.

Hosted Node reproduced the finite stream refusal at `response.start`. The
shared guest bridge now admits the producer's start, write and finish calls.
The finite two-chunk response passed on Node 24.13.1, bundled V8 and CPython
3.14.6 with a dropped public HTTP reply, a higher-term target leader, and one
committed write for each original input. The hosted Node receipt observer
found lane zero sequences one and two. Both result hashes survived the
leadership transfer and a later write, and both changed-input lookups returned
`CommandConflict`. These runs used materialized Quorum and the development
store with freshly built guest and runtime adapters and a host based on
`21d729087`.

The `python-cron-leader` RustFS suite stops the hosted cron group's leader
before the due minute at materialized Quorum. The successor carries the
same occurrence into a higher term. An ordinary CPython scheduled handler
commits one occurrence-keyed SQL result, calls `Scheduled.no_retry`, and
then fails. The suite observes one terminal attempt and the next minute's
alarm. This passed on local RustFS with host `004aacbdc`. It uses three
voters in one process.

The `python-alarm-leader` suite arms two CPython cells for the same deadline
through public storage calls, deletes one alarm, and stops the group leader
before that deadline. An independent observer sees the surviving callback's
first committed checkpoint before any new application ingress. The public
read then verifies the callback's completion marker and the other cell's
deleted alarm. The hosted materialized Quorum test passed with owned RustFS
and the development store on host `004aacbdc`.

#### Packaged storage retry batches

With the [Docker runner](primitive-runner.md#components), select
`--entry javascript-cell-storage --scenario retry` and use
`--node-storage-retry` or `--v8-storage-retry`. For CPython use
`--entry python-cell-storage --scenario retry --python-storage-retry`.
Each selection covers all 16 supported profiles across namespace modes,
image forms, durability minima and occupancies. Repeat `--only` for a
subset. The runner stages the selected runtime package once and keeps a
separate report and private state for each execution. It checks that the
lab has no live runner containers between profiles. Use distinct report
roots for Node and V8, which share the JavaScript inventory rows.

#### Exact guest named Fetch retry

Select `--guest-named-retry Node`, `V8` or `CPython` with
`--platform docker`. For Node and V8 the execution names start with
`javascript-named-cell-bindings-retry-`. For CPython use
`python-named-cell-bindings-retry-`. Append `umq1`, `umq2`, `ueq1` or `ueq2`
for the materialized and extent-backed unmanaged Quorum profiles with one
or two cells per group. The managed equivalents are `mmq1`, `mmq2`,
`meq1` and `meq2`. Replace the `q` with `s` to select S3. Repeat
`--only` to run selected profiles serially with one staged package. Build the pinned runtime image with
`QUALIFICATION_SQL_REPLY_LOSS=1`, the same compile gate as the SQL child
probe. Both features exercise the public named Fetch SDK.

The driver holds the source and target on distinct leaders. It drops one
committed authenticated child reply for buffered Fetch and one for finite
streamed Fetch. Each original public request must succeed with the result
proved by the source's receipt recovery. The third voter compares the
exact committed result for lane-zero sequences one and two, then checks
both original receipts after a later write. Changed input under either
identity must return `CommandConflict`. The independent verifier requires
one loss and recovery per symbol, three distinct voter roles, the same
source lane and terms across both calls, and the final peer state.
The two-cell driver verifies distinct public writes in the additional source
and peer cells after both cuts. It checks the original groups and occupancy on
all three voters before and after the cuts. Managed runs use the live member
and process generation observed for each group's leader. The arm binds those
identities to the same command and result on both participating voters.
Node passed both cuts at the
one-cell materialized profile on Docker and RustFS at `a3f603f2b`.
The 19.9-second attempt joined all three voters with exit zero. The
source-pinned independent verifier checked two ledger records, two groups
and four fault events for that JavaScript inventory cell. CPython passed
both cuts across all 16 profiles at `56ba4c1e3`. Each run checked two
ledger records, two groups and four fault events. Every voter exited zero
without restarting. The first one-cell unmanaged materialized Quorum
attempt stopped before voter startup after Docker reported a metadata I/O
error. A fresh execution after the lab restarted verified both receipts
in 23.1 seconds. The remaining JavaScript combinations still need evidence.

#### Exact guest SQL retry

The case 26 runner now accepts `--guest-sql-retry Node`, `V8` or
`CPython` with `--platform docker`. Execution names start with
`javascript-sql-binding-retry-` for Node or V8 and
`python-sql-binding-retry-` for CPython. Append `umq1`, `umq2`, `ueq1` or
`ueq2` for the materialized and extent-backed unmanaged Quorum profiles
with one or two cells per group. Use `mmq1`, `mmq2`, `meq1` or `meq2`
for the managed equivalents. Replace the `q` with `s` to select S3.
Repeat `--only` to run selected profiles serially with one staged runtime
package. Build the pinned qualification
image with `QUALIFICATION_SQL_REPLY_LOSS=1`.

The original public SQL operation must recover the exact framework child
after the target drops its committed reply. The verifier ties both witnesses
to the original lane-zero identity, the participating voter processes and
the exact durable result. Readback on the third voter checks the SQL rows
after recovery and a later write. At occupancy two, public writes seed a
second source cell and a second database in the SQL group. The independent
voter reads those writes after recovery, and all three report the original
histories and occupancy. Node and bundled V8 passed at `df736fd19`
on three independent Docker voters and RustFS. The 26.0 and 18.6 second
runs each proved the original child sequence across two separate groups and
joined all three voters with exit zero. The independent verifier reported
one ledger record per run. Both runs cover the same JavaScript inventory
cell. The CPython build at the same revision stopped during inventory capture
because `_tkinter` could not load `libtk8.6.so`. The shared Python build and
runtime layer now installs the missing library. Inventory capture passed at
`a3f603f2b`, but the SQL and named Fetch runs stopped at provisioning because
the captured `StorageProbe` descriptor omitted its registered alarm handler.
The descriptor now declares both Fetch and Alarm in voter registration order.
At `56ba4c1e3`, the pinned Linux/aarch64 Docker image captured 1,564
CPython package files. All 16 CPython SQL retry profiles passed on
three independent Docker voters with RustFS. Each run verified one exact
child result, two fault events and two groups. Every voter exited zero
without restarting.

For SQL and named Fetch at S3, the qualification transport records the
held archive cut at the dropped command reply and at the flushed receipt
reply. The origin hashes its authenticated receipt token, and the driver
matches it to the target's receipt. A third voter holds and restores a
covering archive in fresh local storage. It uses the receipt reader to
check the original child identity, S3 minimum, input and exact result from
the restored SQLite image. The report verifier checks both witnesses and
the restored cut against the original cell and RF3 deployment. At
`56ba4c1e3`, both CPython drivers passed this check in all eight S3 profiles
per binding. The full CPython retry matrix kept the original public
deadlines. The reports cover 32 retry cells in the partial inventory.
Formal CG-17 acceptance still requires the complete source-bound matrix.

#### Exact guest Queue retry

The case 4 runner accepts `--guest-queue-retry Node`, `V8` or `CPython`
with `--platform docker`. Execution names start with
`javascript-queue-retry-` for Node or V8 and `python-queue-retry-` for
CPython, with the SQL driver's 16 profile suffixes. Build the pinned image
with `QUALIFICATION_SQL_REPLY_LOSS=0`. The Queue driver needs no
qualification transport.

The packaged application publishes through `Context.queue()` and consumes
its own queue in batches of two, with one retry and a dead-letter target. A
cohosted native deployment owns the dead-letter queue, so the voters report
separate probe, Queue and dead-letter histories. The driver drops the reply
to the original publish. A replay through another voter must return the
recorded publish without sending again, and changed input under the same
application key returns a conflict. Two voters read the exact
`__queueSend` receipt of the source's first lane from the rebuilt input.
They check its broker reply and result digest, and the same lane with other
input returns `CommandConflict`. The guest acknowledges the original and
retries a second message until it is dead-lettered; its second delivery
shares a batch with a filler that the guest acknowledges. It then retries a
pair with `retry_all` and acknowledges it with `ack_all`. Each batch fills
when its second member becomes ready, so the 60-second batch timeout never
dispatches one (`broker.rs:246-250`, `486-489`). The second message
completes the original's batch, and one settlement readies each retried
pair (`broker.rs:877-921`). The driver sends the filler only after the
broker commits the first retry. The broker leases by visibility time, then
sequence (`broker.rs:437-439`), and its clock never rewinds
(`clock.rs:29-45`), so the filler comes second. Pinned operator reads
of the source and dead-letter brokers must match every delivery the guest
recorded. The dead letter must keep its message ID, payload, content type
and source provenance. At occupancy two, a neighbor queue exhausts a second
pair into the second dead-letter queue. The independent verifier keys these
checks on the Queue contract that guest and native entries share. At
`28875f213`, all 16 Node and 16 CPython cells passed on Docker
([evidence](progress.md#guest-queue-retry-cells-of-case-4)).

#### Packaged alarm owner loss

The packaged Node, bundled V8 and CPython storage applications now arm two
ordinary alarms and delete one through their public routes. The retained
callback proves its fired occurrence before sending an authenticated observer
notification, then records completion. The hosted RF3 fixture checks both
original cell histories and verifies the exact callback before post-stop
application ingress. All three hosted runs passed at materialized Quorum
using the development store and a host based on `21d729087`.

For independent voters, run
`tools/multi-raft/primitive_guest_lifecycle_probe.py --alarm-leader`
with `--runtime Node`, `V8` or `CPython` and the verified image and lab
paths. Build that image with `QUALIFICATION_SQL_REPLY_LOSS=0`, the default
for the alarm probe. This diagnostic uses unmanaged materialized Quorum and
two cells per group. It kills the ready owner before the due time and verifies
the process cut in Docker's timestamped journal. An authenticated observer
identifies the successor by TCP peer address and records the exact expected
callback before the driver resumes public ingress. The diagnostic also checks
cancellation, both occupied groups and joined shutdown.

CPython passed the independent Docker and RustFS alarm probe at `56ba4c1e3`.
Docker confirmed the original owner's SIGKILL 8,752 ms before the due time.
The higher-term successor retained the original prefix and was ready
7,156 ms before the due time. The independent observer recorded exactly
one callback, 599 ms after the original due time. The deleted occurrence
stayed absent, both peer histories matched, and the surviving voters
exited zero. The Node and V8 physical runs remain due.

`node_shared_queue_isolated_extents_s3`,
`javascript_shared_queue_isolated_extents_s3` and
`python_shared_queue_isolated_extents_s3` select the Queue round with
extent images and an S3 minimum. They use the public guest Queue binding and
verify forwarded delivery through two public SQL reads, terminal broker
settlement and an empty dead-letter queue. All three probes passed on the
`004aacbdc` host with the development object store. The `javascript-queue-s3`
and `python-queue-s3` RustFS suites select the same hosted extent/S3 cases
against owned RustFS. All three passed within the existing deadlines.
Select each ignored CPython fixture by its exact test name because the
interpreter initializes once per executable. Independent voter process
faults and the compound bindings runs still need evidence.

`shared_typed_rpc` uses the existing generated Counter clients and provider
registrations. It checks exact i64 values, replays the business receipt after
moving provider leadership, verifies a changed delta conflicts with the
original operation ID, and reads the count through a separate ingress.
Build the JavaScript bundles and install the pinned Python protobuf distribution
using the [named RPC fixture instructions](../../../../tools/rpc/README.md).

The `javascript-bindings`, `python-bindings`, `javascript-typed-rpc` and
`python-typed-rpc` RustFS suites select the V8, Node and CPython fixtures in
both image forms and at both namespace minima. The full hosted Node binding
test on local RustFS passed both Quorum configurations on host `004aacbdc`.
Both S3 configurations stopped on the first combined write before leader
transfer. The remaining binding and generated RPC configurations still need
evidence.

Select `node_axum_shared_dependent_typed_rpc_preserves_target_receipt_extents_s3`
from the `shared_typed_rpc` target for the hosted extent/S3 diagnostic.
The `javascript-dependent-typed-rpc-s3` suite selects the corresponding
check against isolated RustFS. Both opt-in tests exercise two independent
Raft histories through Axum.
They verify the wide integer result through a higher-term provider, reply
replay after a later mutation, and conflict for changed input under the
original operation ID. The hosted Node 24.13.1 test passed in 14.782 seconds
with the development store. On isolated RustFS 1.0.0-rc.1, the first run
returned `Ambiguous/unknown` from a dependent increment. The traced
repeat returned `DeadlineExceeded/unknown` on the initial provider read
before dependent dispatch. Both runs kept the original deadlines. The
trace recorded archive cuts taking more than five seconds from capture
to publication. The provider's foreground archive took 9.23 seconds
from launch to publication. The instrumented repeat passed the full
Node 24.13.1 case in 34.506 seconds on isolated RustFS with the same
request limits. Its 14 provider foreground publications took
440–1,091 ms each, with a 532 ms median. These runs show intermittent
latency. Set
`RUST_LOG=cellar::raft::archive_store=trace,cellar::raft::group_archive=debug`
when rerunning the focused test to record immutable creates and reads
and registry operations alongside each archive cut.

### Increment 5 development fixtures

The hosted V8 materialized Quorum fixture parks a shared-cell handler after
`storage.sync()`. A second writer publishes to that cell while the first
callback stays pending. A higher term retires the old callback and releases
its bridge admission. A retained context refuses the next mutation, and the
successor reads both committed writes. The hosted CPython fixture exercises
the same writer handoff and revokes a cancelled handler's retained context.
Packaged Node, V8 and CPython also passed independent local voter loss on
RustFS at unmanaged materialized Quorum. The owner died with its reply
pending. The higher-term successor preserved both writes in the original
cell and read back the second group's unchanged value. Docker custody and
the full lifecycle matrix remain due.

The hosted `python-guest-deadline` suite exercised the five-second public
ingress deadline at materialized Quorum on owned RustFS with host
`004aacbdc`. A parked CPython callback returned the sanitized HTTP 500
after 5.004 seconds while the same owner remained ready in the same term.
The guest task joined and bridge admission drained. A retained context
refused a write with `ContextExpired/not_committed`. Both committed markers
survived and a fresh same-cell write and read succeeded. All three voters
shared one host process.

The opt-in case `python_counter_refuses_overload_and_reuses_shared_capacity`
in `shared_cells` passed in 13.05 seconds on hosted materialized Quorum
with the development store. With three admission permits it verified a
typed refusal before a follower-routed target entered Python, HTTP 503
when all permits were held, and fresh public admission after cancelling a
parked invocation. Both committed markers remained readable, the retired
context refused mutation, and the runtime and bridge joined. Invoke the
standalone target with
`--ignored --exact python_counter_refuses_overload_and_reuses_shared_capacity`.

The hosted `javascript-guest-deadline` suite ran the same native ingress
fault on owned RustFS at materialized Quorum. Bundled V8 and packaged
Node returned the sanitized HTTP 500 after 5.006 and 5.007 seconds.
Their captured Storage handles returned `ContextMismatch/not_committed`.
Both committed writes survived. A fresh write and read succeeded with
the original leader and term, and the runtime and bridge joined.

The `python-filesystem-leader` and `javascript-filesystem-leader` suites
exercise ordinary filesystem and Storage APIs through Axum for CPython,
V8 and Node. Each commits a checked file and application state, renames
the open inode, and then stops the leader. Both surviving ingresses return
identical file bytes, inode, stat fields and application state. The retired
descriptor refuses a write with zero bytes completed. All three hosted
materialized Quorum cases passed with owned RustFS and the development
store on host `004aacbdc`.

The packaged `--named-shutdown` diagnostic first fills three guest
invocation permits through stateless public HTTP requests. The next request
must return HTTP 503 with the application overload header and typed
failure. The driver closes one held connection, observes its permit release
while the other two clients stay connected, then closes and joins the
remaining clients. It verifies that all ingress permits and retained bytes
are released within five seconds and admits a fresh request.

The diagnostic then uses the normal named Fetch SDK to park a target after
one explicit storage sync. The driver records the lane-zero child identity,
stops the selected target cleanly, and restarts the same voter and disk.
The restarted ingress must return the exact `Interrupted` receipt at the
configured minimum and refuse changed input. A new writer and an independent
read verify the checkpoint and unchanged original enrollment. The Docker
journal must record the clean stop, retained restart and final joins. Use
`tools/multi-raft/primitive_guest_lifecycle_probe.py --named-shutdown`
with the runtime and an image built with `QUALIFICATION_SQL_REPLY_LOSS=1`.
The CPython unmanaged materialized Quorum run at `56ba4c1e3` observed the
parked child on Docker and RustFS. Native shutdown reached its 6,250 ms
pre-drain limit with one public request and three application events still
active. The owner exited with status 1 before the retained restart. The
clean-stop and receipt checks remain open.

The packaged `--standby-admission` diagnostic measures a fourth managed
voter with the same read-only guest package as the initial voters. It starts
that exact container, verifies the running executable and empty boot, and
qualifies and activates the host through the fleet CLI with measured disk
and cgroup usage. It reads back the original guest state in both groups
and checks that all four voter processes join shutdown. Use
`tools/multi-raft/primitive_guest_lifecycle_probe.py --standby-admission`
with a packaged storage voter image. CPython passed on four independent
Docker voters with RustFS at `8d6cf7f42`, in managed materialized Quorum.

The separate `--managed-leader` diagnostic adds the five-fault schedule
for Node, V8 and CPython. It commits a parked guest checkpoint and a
neighboring write, kills the leader, and reads both groups in the higher
term. It then stops a second voter and calls the ordinary guest Fetch
read and mutation from the remaining voter. The typed HTTP 503 preserves
the unknown outcome. The recovered counter verifies the minority
mutation left the original state intact. The original cohort catches up
before the fleet operator installs the measured standby in both groups.
The runner replays each exact reservation, checks the joined membership,
then stops and restarts the same standby container and disk. It requires
a fresh authenticated boot, unchanged membership, both committed states,
and replay of the original peer write. The Docker journal verifies both
SIGKILLs, retained boots and final joins. Use the same storage voter
image and runtime options as the standby diagnostic. CPython passed all five
cuts at `8d6cf7f42` in both managed materialized Quorum and managed extent S3,
within the original deadlines. Both runs verified the exact membership of
each group after replacement and restart. The full language matrix remains
open.

### Increment 6 status

On main `2b2b9a7`, the inventory lists nine entries per language and
`check-catalog` counts 592 JavaScript and 592 Python cells, as decision 6
requires. The runner plans every one of them, and it stages packaged Node,
V8 and CPython voters. Runnable drivers cover only the `retry` scenario of
`cell-storage`, `sql-binding` and `named-cell-bindings` in each language:
96 cells, about 8 percent. The other 1,088 cells have no driver.

| Scenario | Cells | Entries | Driven |
| --- | --- | --- | --- |
| `retry` | 288 | All nine | 96 |
| `leader` | 288 | All nine | 0 |
| `shutdown` | 288 | All nine | 0 |
| `movement` | 128 | Cell storage, alarms and cron, filesystem, WebSocket | 0 |
| `archive` | 96 | Cell storage, alarms and cron, filesystem | 0 |
| `disaster` | 96 | Cell storage, alarms and cron, filesystem | 0 |

The `leader` drivers come first. Their five faults match the
`--managed-leader` guest diagnostic in
[the lifecycle probe](../../../../tools/multi-raft/primitive_guest_lifecycle_probe.py),
and case 14's [fault schedule](../../../../crates/cellar/tests/support/cell_group_primitive_leader.rs)
is independent of the family driver. Guest executions therefore join that
schedule, as case 26 already dispatches guest SQL. The `shutdown` drivers
follow from the packaged named-shutdown diagnostic. No driver result is
evidence until it runs on the Docker platform.

The first leader driver serves `javascript-cell-storage` and
`python-cell-storage` on managed deployments, 16 cells across both
languages. `primitive_runner.py run --guest-storage-leader {Node,V8,CPython}`
selects it on Docker. Case 14 sends those executions to the
[guest storage leader driver](../../../../crates/cellar/tests/support/cell_group_primitive_guest_storage_leader.rs),
which runs the shared schedule unchanged. Guest voters already serve its
group transfer, membership, origin grant and replacement controls. Their
observations now also name each group's namespace, group and incarnation.
The driver loses the original write's reply at the scheduled leader and reads
the commit through another voter. It requires the typed `Ambiguous`
refusal from the minority for both a read and a mutation. After the retained
restart it writes, replays the original identity and checks a changed-input
conflict through the joined standby. The final state shows that the
minority's mutation never applied. Python cells also record the initial,
batch, marker, put and delete readbacks.

The 16 unmanaged storage leader cells remain open: the shared schedule
replaces voters through the managed operator, and native SQL and KV leader
cells have the same gap. This driver has not yet run on the Docker platform.

## Qualification

- **Native RF3.** Three voters, two groups per node and at least two cells per
  group (case 13), in materialized and extent images and Quorum and S3 minima,
  with managed namespaces before unmanaged ones. Decision 7 places the harness:
  V8 and CPython must stay out of the `cellar` crate's build, and the managed
  fixture lives in that crate's tests.
- **Real RustFS.** `rustfs_` variants that require isolated real RustFS, as the
  Rust WebSocket tests have (`native_cell_groups_primitives.rs:450-455`).
  Acceptance then runs on the runner's Docker platform. By user decision on
  2026-12-01, qualification runs on the development Mac, one campaign at a
  time ([audit](remaining-work.md#audit-on-main-4135487d6--2026-12-01)), so
  language profiles queue behind the existing campaigns.
- **JavaScript WebSocket path.** Increment 2's scenario on V8 and Node, through
  native and Axum ingress, leader moves and leader process loss, in every image
  form and minimum. Case 10 also needs the CG17-08 lifecycle matrix and a
  complete ledger.
- **Python parity.** The same scenarios with a Python `Room` and counter.
- **Coverage ledger.** The inventory and verifier schedule 1,120 Raft cells
  per language. The original 592 are joined by 528
  [cross-family cells](primitive-runner.md#cross-family-schedules).
  Filesystem needs 192 cells, storage and alarms/cron 160 each, SQL and
  Queue 128 each, named calls 112, and WebSockets, KV and HTTP/RPC 80 each.
  Each run must reconcile
  the declared guest-facing symbols on the `sdk` path, with evidence from the
  matching feature package. The catalog pins the SDK declaration and facade
  hashes to the report's source inputs. The runner can plan these deployments.
  Building the guest application packages, exercising V8 and Node and CPython
  in the physical lab, and producing the ledgers remain open.

## Risks

1. **A park per guest step.** After a proven checkpoint, each gap in which
   guest code computes between SDK calls is a parkable pending poll, so the
   owner parks the writer and later resumes it. A handler that makes several
   calls after `sync()` may pay a park and resume for each (*inferred*; measured
   in increment 5). A Rust handler continues in the same poll after its
   checkpoint.
2. **Refusals read as ambiguous.** Typed Rust refusals reach applications as
   `Ambiguous/unknown` today, so an application cannot tell a refused operation
   from one that may have committed.
3. **Response size.** Shared fetch bodies are bounded by the 64 KiB default
   result limit, while the bridge advertises 1 MiB. Applications that pass on
   Fleet can fail on shared groups.
4. **Workers profile paths.** `workers.callback.begin` schedules joined work
   before it is refused, and the synchronous pump blocks its polling thread.
   Both must refuse before scheduling anything.
5. **Missing close handlers.** A WebSocket class without `WebSocketClose` would
   leave lost sessions in place (*inferred*). Declaration validation must
   prevent it.
6. **Guest-native I/O.** Node and Python I/O outside the SDK bypasses source
   proofs and fences. In trusted runtimes, documentation is the only control.
7. **Blast radius.** A runaway V8 turn terminates the isolate, and a blocked
   Node worker stops the application
   (`crates/cellar-javascript/README.md:567-571`). The voter process then
   stops, and every group it leads changes leader. The V8 budget is wall
   time: in increment 1's first RF3 run on a swapping host, a 100 ms stall
   with 1.3 ms of engine CPU exceeded the default `turn_timeout` and stopped
   the runtime. The RF3 test now uses 2 s, as the other native tests do.
8. **Coverage.** Until decision 6's requirement change lands, CG-17 can be
   accepted with no language cell on a shared group.
9. **Sibling delegation.** `AxumApplication` did not delegate
   `uses_raft_primitives`. Its default resolves the EventStream class
   (`mod.rs:171-176`), so an Axum application whose delegate has shared cells
   but owns no stream reported false. The flag routes stateless EventStream calls
   (`native_ingress.rs:19-24`); the effect on such calls is *inferred*.
   Increment 2 delegates `uses_raft_primitives` and `raft_event_definitions`,
   with a unit test. The `CellarService` ingress that increment 2 qualifies
   mounts a node's embedded ingress and does not wrap the application, so it
   never depended on this delegation.

## Decisions

The user accepted every recommendation below on 2026-12-01. Each entry keeps
the options that were considered.

1. **Declaration surface.** Options: (a) an adapter `SharedCell` declaration
   from which the adapter derives the Raft class, as above; (b) a caller-built
   `RaftClass`, passed to the Source through a builder closure; (c) a new
   `Application` hook in `cellar`. **Accepted: (a).** It is an adapter-crate
   API, keeps the Raft class consistent with the registered handlers, and needs
   no `cellar` change. (b) cannot check that consistency, because class
   capabilities are crate-private. Each adapter composes an internal Registry;
   no new `cellar` API is added.
2. **Code digest.** Options: (a) bind the adapter contract only: backend,
   bridge format, initializer and the commands derived from events; (b) also
   bind the code digest, as `raft_workflow` does, so that every code change
   needs a fresh namespace, since no schema change protocol exists (case 29).
   **Accepted: (a) for ordinary cells.** A code change keeps its namespace, as
   with Rust cells. Any future JavaScript or Python Workflow binds its code
   digest, as in (b).
3. **Initializer.** Options: (a) declarative SQL, digested by content; (b) a
   Rust closure with an explicit digest, as `RaftClass::initializer` takes;
   (c) a guest initializer. **Accepted: (a).** (c) is refused, because it would
   block a shared SQL worker on the runtime.
4. **Refusal codes.** **Accepted:** invocation-local `UnsupportedCapability`
   and staging `Overloaded` are reported with their own codes and outcome
   `not_committed`, in `cellar-guest`, `@cellar/sdk` and the Python facade.
   This changes errors that existing applications observe.
5. **Workers profile.** Options: refuse it on shared classes, or move callbacks
   and lifetimes onto joined framework work. **Accepted: refuse** until the
   Cloudflare profile has its own shared-group design.
6. **Coverage scope.** Counts are for both languages together. Options: (a) new
   language inventory entries with language symbols, on the full matrix: 1,600
   cells; (b) the same entries on `retry`, `leader` and `shutdown` only: 864
   cells; (c) language features stay in Fleet and bucket compatibility, and
   shared-group language support is recorded as outside CG-17. **Accepted: the
   hybrid, 1,184 cells:** (a) for WebSockets, cell storage, alarms and the
   filesystem, where the bridge adds its own code, and (b) for the bindings it
   only forwards. With one public path per language entry, the runner's default
   batching makes each cell its own execution. At the runner's assumed three to
   five minutes per execution ([capacity](primitive-runner.md#capacity)), 1,184
   executions take about 59 to 99 hours on the single serial host.
7. **RF3 harness.** Options: (a) a harness in the adapter crates, built on the
   public node and Raft startup APIs, as `examples/raft-counter/main.rs` is;
   (b) a shared test-support crate extracted from the managed fixture; (c) the
   runner only. **Accepted: (a) for development, and (c) for acceptance.**
8. **Bridge limits.** The adapter cannot see the Raft host's limits when it
   validates a deployment, because `validate_shared_host` is crate-private
   (`class.rs:1006-1115`). Options: (a) keep typed runtime refusals and
   document the effective limits; (b) add a host hook that exposes those limits
   to applications, which is a new public API. **Accepted: (a)**, with case 1's
   deployment bounds tracked separately.
