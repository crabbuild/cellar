<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Facet images on shared groups

Purpose: Define compound cell images, execution ownership and recovery for nested facet databases.

Registered commands, committed queries and native shared-group
[`Context::facets`](primitive-acceptance-cases.md#12-primitives_stateless_bindings_and_ephemeral_resources)
use the same durable child databases.

Fleet facets use separate SQLite databases, have nested names and own their
activation lifecycle. The shared-group command selects one durable cell image
before it enters. The selected image must cover each reachable facet database
and its generation. A directory of local databases beside the cell image
would leave archives, movement and cold recovery unable to verify that closure.

## Image layout

The primary SQLite image contains a protected directory of serialized,
standalone child databases. A key holds the complete parent-relative path as
length-delimited UTF-8 segments, with a maximum of three segments of 256 bytes
each. One durable allocator in the parent image assigns each new child a
generation. Deletion preserves the allocator so a recreated name receives a
new generation.

The materialized image digest and the immutable extent root both commit to
the directory and child bytes through the parent SQLite pages. Each directory
row also binds the exact path, generation and image bytes to a digest. Apply
and recovery check the directory, ancestor closure and child SQLite health
before publishing the image. The directory allows 64 children, 2 MiB per
child and 8 MiB of child images per parent, within the existing parent image
and command limits. Count the full SQLite file, including indexes, startup
properties and free pages, against the child limit. The revised directory
constraint and guest deployment digests require a fresh cutover from the
earlier development format. Existing directories with the 1 MiB constraint
fail schema verification. There is no automatic conversion.

## Mutation and custody

Registered commands use `CommandTransaction::with_facet_database` to work on
a private child connection. A successful callback updates the directory in
the open parent transaction. `delete_facet_subtree` stages a subtree deletion
in the same transaction. The parent transaction commits child changes,
primary changes and the invocation receipt through one Raft data entry.
`QueryContext::read_facet_database` reads the exact child generation from the
same pinned committed image as the parent query.

Declare factories on the parent `RaftClass` with `facet_class`. Factory
names and schema digests enter the parent deployment digest. A child
generation stores its factory name, startup identity and encoded props with a
digest that binds all three to the registered factory schema. Existing
digest-only children acquire the values when next opened with matching startup.
The current parent activation owns the in-memory child instances and their
handles. A new leader reconstructs instances through the same admitted
factory and must match the persisted startup binding.

The parent polls Fetch and RPC callbacks under its original
deadline. One active child branch may descend through three levels. Each
child has a separate private SQLite connection and a parent savepoint that
covers its subtree's writes. A failed child discards its private copy and
rolls back staged descendant changes. The parent can observe the error and
continue within the same command. `abort` retires the runtime subtree while
keeping its durable images. `delete` stages the subtree tombstone in the
parent transaction and refuses while that subtree has an active call.

Child SQL, KV and synchronous storage transactions use the child database.
Fetch consumes owned request streams before entering the child savepoint.
The child drains response streams inside its savepoint before returning. Both
directions share the invocation's original deadline and result byte bound.
Stream failure rolls back the child and its descendants. A local RPC lease
stays usable within the original parent invocation and is revoked when that
invocation ends or the child retires. The shared network RPC receipt still
requires an owned, serializable value.

Declare `durable_callbacks` on the parent to enable child alarms. The child
stages alarm edits in its private SQL transaction. The parent stores the
installation, exact child generation and original durability minimum beside
the child image. The Raft scheduler discovers the earliest alarm from the
image, proves its claim, and reopens the child with the saved factory identity
and props. Deleting a subtree removes its pending alarms in the same
transaction. Aborting an activation preserves the alarms. A replacement alarm
has its own installation identity, so completing an older claim leaves the
replacement in place.

`Storage::sync()` inside an existing facet can prove a child-only
checkpoint under the original invocation ID, deadline and durability minimum.
The parent writer must be clean since the start of its current transaction.
The checkpoint commits the exact child generation and its alarm edit with an
unfinished parent receipt. Later failure leaves this checkpoint durable and
rolls back later child and parent writes. Initial creation, open storage
transactions and pending stream producers still join the parent transaction.
To prove the entire image, call parent
`Storage::sync()` after the facet returns. An interrupted parent follows the
same [receipt and settlement contract](unfinished-invocations.md).

## Changing an implementation

Register both implementations in the same parent deployment. From the
parent command, call `context.facets()?.upgrade(&context, name, expected,
replacement)?` with classes obtained from `context.exported_cell_class`.
Apply `with_props` when the binding includes properties. The command checks
the stored class, encoded properties and registered schema digest before
rewriting the binding. The expected binding is a comparison of current
values. It cannot distinguish two identical bindings separated by a change.

The operation requires an existing idle subtree. It retains the child's
identity, generation, SQLite pages, descendant databases and pending alarm.
The old handles, descendant instances and leases retire. Reopen using the
new class and properties with the original id. Cached instances must match
both generation and binding digest on entry. A parent rollback discards the
staged change. Constructor execution is lazy, so an application that needs
to verify the replacement before commit should call it and propagate failure
from the parent command. Supply an implementation that understands the
existing schema. This operation does not migrate application tables, change
the deployment digest or replace the parent class.

## JavaScript and Python cells

Register the child with `Source::cell_events` and then
`Source::shared_facet(parent, child, schema_digest)`. Use `EventKind::Fetch`,
`EventKind::FacetRpc` or both, plus optional `EventKind::Alarm`. The child
has no independently routable namespace. The runtime, child class, schema,
handlers and dynamic policy enter the parent's deployment contract.

- `ctx.facets.get(name, startup)` accepts a declaration with `class`, optional
  string `id` and optional object `props`, or a function returning it. The
  first fetch or RPC opens the child. An invocation can open 64 handles.
- `await handle.fetch(request)` buffers both directions.
  `await handle.rpc("seed", 37)` calls `facet_rpc(event, ctx)` with
  `{"method":"seed","args":[37]}`. The method contains 1 to 128 UTF-8 bytes.
  Arguments and the result are owned JSON values. Dispatch inside the handler
  and reject unknown methods. This route has no external RPC service or leases.
- With an alarm handler, JavaScript can use
  `await ctx.storage.apply({alarm_at_ms: (await ctx.now()) + 1000})` and Python
  can use `await ctx.storage.set_alarm(await ctx.now_ms() + 1000)`.
  Declare `alarm(event, ctx)` in JavaScript or `alarm(self, scheduled_ms, ctx)`
  in Python. The adapter enables durable callbacks
  on the parent even when only a child has alarms.
- `await ctx.facets.upgrade(name, expected, replacement)` takes two declarations
  containing class and optional props. Omit id. A class supporting alarms
  requires an alarm-capable replacement. Upgrade, abort and delete invalidate
  open handles with `FacetAborted`. A fresh get reopens the child.
- The native manager polls the child under the parent command's deadline
  and fence. A child receives no dispatch permit. Fleet language cells refuse
  facet operations with `UnsupportedCapability`. Child checkpoints and response
  streams remain native-only.

### Mixing Rust, Python and JavaScript

The Rust host can put several runtimes in one deployment. Start the
providing adapters, connect their static constructors, and then start the
voters. Every voter needs the same parent backend and child registrations.
A child always runs on the current leader under its parent's deadline and
transaction, even when its handler uses another interpreter.

For example, to use a Python ledger from a JavaScript parent, register
the child on the Python source before starting CPython.

```rust
let python_source = python_source
    .cell_events("PyLedger", [Py::Fetch, Py::FacetRpc, Py::Alarm])
    .export_facet("PyLedger", LEDGER_SCHEMA)?;
```

Here `Py` aliases `cellar_python::EventKind`. Inside the host callbacks with
both runtimes running, bind that constructor on the shared JavaScript class.

```rust
let ledger = python.facet_provider("PyLedger")?;
let application = javascript.with_facet("Parent", ledger)?;
```

Pass the returned application to the voters. The JavaScript parent can now
call `await ctx.facets.get("ledger", {class: "PyLedger"}).rpc("inspect")`.
For the reverse direction, export the JavaScript class and call
`python.with_facet`. Only explicitly exported static handlers can supply a
provider. Keep their runtimes alive until every importing node has stopped.

Both adapters re-export `FacetProvider` and `FacetHandlers`. For a native child,
use `FacetProvider::native` with a class name, schema digest, declared handlers
and a Rust cell factory. For a native parent, pass all its providers to
`FacetProvider::install(parent_class, providers)` before `Registry::raft_cell`.
Configure the parent's initializer, ingress and, for child alarms,
`durable_callbacks()`. Native RPC implementations receive a JSON array as
`RpcData::Json` and return one JSON value. Use mutually representable values
and compatible storage schemas when switching languages.

The provider digest binds the supplying backend, bridge format, class, schema
and handlers. Static source content is the host's deployment responsibility.
Clone the same provider when importing one class on several parents. The
adapter refuses a second constructor under the same name and local class
collisions. Nested children resolve through the importing root's factory set
and inherit its alarm and dynamic source policy.

The [mixed-runtime test](../../../../tools/rpc/host/tests/mixed_facets.rs)
runs the following three cases with V8 on materialized images and quorum
durability, then with Node on extent images and S3 durability.

| Parent | First child | Nested Fetch target and replacement |
| --- | --- | --- |
| Rust | Python | JavaScript |
| Python | JavaScript | Rust |
| JavaScript | Rust | Python |

Each case seeds 41 by RPC, fetches from the third runtime and rolls back a
child write of 999 plus an alarm deletion. The parent verifies the alarm is
still scheduled, changes the class and checks the stale handle. After a
leadership transfer, both Fetch and RPC reach the replacement, which reads 41 and handles the previously scheduled
alarm. The parent then switches back to the first class. It must read both
the original value and the replacement's alarm result. This covers Fetch,
JSON RPC and upgrades in all six directions.

The two profiles ran on local RF3 groups with the development store and a
private RustFS instance. The voters share one host process and Node runs as
a supervised child. This checks successful execution through elected leaders.
Earlier RustFS runs under load saw a command refusal, handler failures and
one missing alarm result at the 20-second deadline. The fixture now targets
the elected leader, schedules the alarm five seconds ahead and waits six
seconds after transfer before issuing inspection commands. It checks that
the pending alarm clears on delivery, fails on any unsuccessful response
and never retries a failed mutation. Reliability under load remains open.

```sh
PYO3_PYTHON="$(command -v python3.14)" cargo test --locked \
  -p cellar-rpc-qualification --features full --test mixed_facets -- --test-threads=1

# Same cases with RustFS installed on PATH and a disposable storage prefix.
PYO3_PYTHON="$(command -v python3.14)" python3 tools/multi-raft/facet_process.py \
  --mixed --scratch "$HOME/Workspace/CrabBuild"
```

### Runtime-loaded JavaScript

The embedded V8 host may call
`source.dynamic_facet("Parent", schema_digest, approved_hashes, events)?`
once after registering the shared parent. Reserve the class name
`DynamicFacet`. Supply 1 to 64 distinct SHA-256 digests of reviewed UTF-8
class expressions. The digest set is sorted before hashing the deployment
contract. Include every allowed version in advance. The Node backend refuses
this registration.

```js
const first = { class: "DynamicFacet", props: { source: reviewedV1 } };
const next = { class: "DynamicFacet", props: { source: reviewedV2 } };
await ctx.facets.get("plugin", first).rpc("add", 6);
await ctx.facets.upgrade("plugin", first, next);
const value = await ctx.facets.get("plugin", next).rpc("add", 2);
```

The source is part of the replicated startup properties. Keep it free of
secrets. The adapter checks exact source bytes at admission and reconstruction,
with a 256 KiB ceiling and the usual properties, bridge and image limits.
Each event starts a separate V8 isolate with a fresh heap, the configured
engine limits and watchdog. Store durable data in SQLite. The bridge permits
child KV reads and batches, SQL, alarm reads and the clock. It denies parent
bindings, nested facets and other host operations. Reviewed code shares the
host process and its failure domain. Do not use this facility to run hostile
tenant code. The approval check authenticates source bytes and does not
validate handler behavior.

The JavaScript and Python [shared scenario](../../../../crates/cellar-javascript/tests/support/shared_facets.rs)
exercises nested writes, rollback, abort, delete, stale handles, RPC, upgrades,
alarms and leader transfer. The [V8 test](../../../../crates/cellar-javascript/tests/shared_facets.rs)
also checks source admission, isolated globals, denied host operations and
delivery of a pending alarm by the upgraded class after transfer. These tests run RF3 inside one process.

## Movement, recovery and acceptance

Snapshot transfer and archive recovery carry the child set in the exact
parent image. A fresh-incarnation import checks the copied parent and child
closure before publishing the recovery seed. Retained parent pins also retain
their child bytes after a later deletion.

1. Qualify the image layer's atomic primary/child mutations and tombstones in
   both image modes, including fresh recovery from the selected archive.
2. Exercise nested native calls, factory admission, rollback, abort and
   delete/recreate on independent RF3 voters under both durability minima.
   Erase the original disks, compare child state and exact receipts from
   RustFS, and verify all three recovered voters again after retained restart.
3. Case 12 also tracks the complete public primitive inventory, cutover and
   other ephemeral adapter regressions.

### Independent mixed-language voters

The [supervisor](../../../../tools/multi-raft/facet_voters.py) runs each
parent from the mixed-runtime matrix in a group of three separate voter
processes, each with CPython and either V8 or a supervised Node child.
The processes use separate data directories and a fresh loopback RustFS
instance. In Docker the voters and RustFS use separate volumes on the same
VM disk and share a private loopback network.
The parent and its children always run together on the leader. See the
[commands](../../../../tools/multi-raft/README.md#independent-mixed-language-voters).

1. Provision once. Observe a ready leader in the current term, baseline
   archive publication and all voters applying the committed index.
   Archive status is advisory. The HTTP write still needs its own proof.
2. Seed the child, roll back the failing call and upgrade. After the HTTP
   acknowledgement, kill the leader's process group. The driver fails if
   the scheduled alarm time has already passed when the voter exits.
3. On the surviving pair, require the replacement to read 41, write its
   own language marker and clear the alarm. Wait for both voters to catch
   up before killing the remaining processes.
4. Resume all three from their original disks with fresh process generations
   and addresses. Require the group to reach at least the pre-crash index,
   verify the child and its alarm marker again, then reverse the upgrade.
5. Run concurrent cycles on fresh parents. Each must independently preserve
   its child, retire stale handles and deliver its alarm. Check replica
   catch-up, archive coverage through the final sampled commit on each
   voter and joined shutdown. The supervisor reports HTTP durations and
   alarm observation delay. Polling and request time contribute to that
   delay, so it cannot measure exact callback execution time.

Local runs reached the post-restart reverse upgrade with all three parents
on V8 with materialized images and quorum durability, and on Node with extent
images and S3 durability. The Node profile also used a 15-second operation
budget to distinguish proof latency from recovery failures. With the default
five seconds, one initial write timed out after all three voters applied
index 4 while archive publication still showed index 3. Another run refused
a concurrent write with `Overloaded`. A longer-budget run also saw an
unknown outcome under load. The supervisor reports failures without
reissuing those writes.

On the initial 256 MiB group budget, one failed concurrent run recorded
SQL group and stage admission refusals on the leader. The SQL owner
reserves four 16 MiB payload buffers plus input, result and metadata per
staged RPC. Two requests plus two callbacks can exceed 256 MiB. The
single-group process fixture now uses the full 512 MiB SQL node budget,
matching the native managed fixture. Production defaults and the original
in-process test are unchanged. The driver reports the post-restart refusal
counters for each voter. These counters cover the whole voter and cannot
identify an individual command's outcome.

### Shared-disk contention and admission

The Colima workload runs all six combinations of parent language and
JavaScript engine with extent images, the S3 minimum, a 5 s command budget
and ten batches of two concurrent roots. The 2 s background interval
coalesces archive checks on followers. A new foreground proof request
can wake publication immediately. The last unpaired log entry and its
tail index can upload together. Both confirmations must complete before
verification. The deadline estimate and proof requirements are unchanged.

On revision `210f1c885`, five cases completed. The Rust parent on V8
received a definite refusal after 312 ms in batch five. The leader
reported one `sql_stage_execution_refusals` and no deadline refusal.
All voters had applied index 66 and the leader had published it. This
counter identifies the phase but cannot attribute the failure to a
particular resource.

At this point the workload exceeds the eight-instance activation cache.
Inspection exposed a race when replacing idle instances. Returning an
evicted instance's slot to the semaphore before reacquiring it let another
worker take it. The evicting worker now retains the slot through successful
retirement and transfers it directly when exclusively owned. The native
cache test fills the cache and admits cold instances on two SQL workers,
then checks the original capacity and leadership fences.

Use `--require-clean` to reject missing or nonzero post-restart refusal
counters and client times above five seconds, including Docker client
startup. See the [campaign results](https://github.com/crabbuild/cellar/pull/408)
for the measurements and controls.

These are single-machine recovery and bounded concurrency checks. The
processes retain their disks. They do not establish multi-host recovery,
durability after loss of all disks or sustained production throughput.

### Local process evidence

The [process drill](../../../../tools/multi-raft/facet_process.py) ran on one
Mac with three independent voter processes and a private RustFS 1.0.0-rc.1
server. The development voter executable built from the working tree based on
`10c59417b` had SHA-256
`16d56dab86fa141e4dce1e381d404f54d172e2eb942eab8da48273a8b9b57f86`.
See the [reproduction commands](../../../../tools/multi-raft/README.md).

| Image | Minimum | Killed leader → successor | Verified retries | Recovered voters | Payload bytes |
| --- | --- | --- | ---: | ---: | ---: |
| Materialized | Quorum | 1 → 3 | 2 | 3 | 1,179,648 |
| Materialized | S3 | 1 → 3 | 2 | 3 | 1,179,648 |
| Extents | Quorum | 1 → 3 | 2 | 3 | 1,179,648 |
| Extents | S3 | 1 → 3 | 2 | 3 | 1,179,648 |

Each first command stored 288 distinct 4 KiB rows and upgraded the ledger.
After SIGKILL of the acknowledging leader, the successor replayed the first
receipt and wrote the second entry using the replacement. The drill killed
all three processes, reopened retained disks and replayed the second receipt.
Each retry matched the original result, version and durability fields with
no increase in the leader's handler count. All replicas returned parent
value 2, ledger generation 1 with `1:balance|2:upgraded`, nested generation
2 with `1:entries|2:entries`, and the expected payload rows.

These are native process and storage checks on loopback. They do not certify
independent machines, managed cloud storage, host loss, fleet cutover, or
capacity under load. The cluster retained its voter disks during this drill.

Separately, the existing
[`rustfs_facets_survive_fenced_all_voter_disk_loss` test](../../../../crates/cellar/tests/native_cell_groups_archive.rs)
passed with an isolated RustFS instance in both image modes. It restores a
fresh group from the archive and checks nested child history, receipt replay,
retained restart and generation changes after deletion. This in-process
test uses the registered SQL workload. The larger upgraded ledger above
was exercised in the independent process drill.
