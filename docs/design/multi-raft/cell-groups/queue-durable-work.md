<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Durable native callbacks and Queue

Purpose: Generation-fenced callback discovery and ordinary Queue delivery through shared-group quorum.

Machine-readable qualification and benchmark outputs are retained separately.
Keep generated run outputs outside this documentation tree; the prose summaries
preserve their source, scope and unresolved failures.

This CG17-04/06 implementation reuses the existing cell-group private SQL owner,
checkpoint receipts, command admission and shared effect scheduler. Queue does
not create a Raft group, timer or background task for each broker or message.

## Durable callback contract

`RaftClass::durable_callbacks()` enables ordinary `Invocation::Alarm` callbacks.
Its host installs bounded `RaftEffectOptions` defaults and validates checkpoint/receipt capacity.
The runtime-owned Queue service enables the same capability automatically.
Unsupported work reasons and unavailable scheduler capacity refuse admission.

Native callbacks use `RaftEffectOptions::callback_timeout_ms`, defaulting to
300 seconds and bounded to 1–300,000 milliseconds. Scan/control RPCs retain
`operation_timeout_ms` (5 seconds by default, at most 60 seconds). The callback
budget includes checkpoints, binding waits and settlement; Fleet's handler
budget does not extend it. Startup refuses a retry horizon shorter than the
callback budget plus its one-second lease margin. Public routing retains its
60-second ceiling: only the private native-work command can use the extended
budget. The changed private command digest requires fresh compatible namespaces
and matching voters; format markers remain 1, with no legacy reader.

Each installed reason has an independent generation, due time and attempt.
The committed manifest projects the earliest due time into its existing alarm
index; scheduling hints do not authorize execution. The owner rereads a fresh
linearizable image, then compares the complete installation in a private system
command. Public bindings cannot obtain this command contract or its client ID.

A successful claim installs a retry deadline and commits through the ordinary
quorum/S3 checkpoint before entering the callback. Two node-wide callback slots share one `max_command_bytes` ceiling. Discovery
transfers admitted work to the joined command controller and resumes scanning,
allowing another Queue to progress while a handler waits. One retained callback
per cell keeps duplicate discoveries from consuming both slots. Its cell claim
survives response expiry through physical settlement; fixed two-entry metadata
and retained key bytes stay bounded. Idle cells get no tasks.

Discovery omits a new read-authority barrier and SQL scan behind an already
physically retained callback only when native callback work is the sole possible
work. The cursor still advances. Compiled alarm capability, built-in KV service,
admitted KV bindings and any call/outbox/inbox work keep ordinary discovery; KV
payload retirement is not projected into the effect summary. The original
post-SQL callback exclusion remains. This omission grants no execution or output
authority and changes no claim, generation/attempt, quorum, archive or ownership
proof. A matched RF3/three-group regression reduces three extra queries over three
discovery turns to zero, holds the same delivery, then drains exactly two messages
in both image modes. Original sustained Queue load/deadline gates remain open;
see the source-bound qualification.


Queue wake hints preserve an earlier unclaimed installation across producer
commits. Rearming a claimed installation always replaces its generation, including
same/later deadlines, so old completion cannot erase a new retry or delayed
message. Ordinary alarm installations always replace their generation.
Ordinary request and S3 settlement capacity remain independent; startup resource
bounds reserve all three ceilings, and metrics expose each lane. Retention and
quiescence include callbacks after response expiry. Callback code runs on the SQL
execution owner, outside Raft consensus polling. Followers apply captured bytes.
Completion removes only the claimed generation and attempt. Rearming another
generation, or a different reason, survives a late completion. An interrupted
callback leaves retry work in the published image, discoverable after retained
startup without an application request. The retry lease exceeds the scheduler's
admitted callback budget. Callback delivery is at least once; external effects
require application idempotency.

## Queue request and delivery paths

Deployment admission retains and hashes Queue producer bindings and consumer
policies. `RaftApplications` resolves each loaded namespace by its exact admitted
schema across cohosted native deployments, without invoking cell factories.
Native daemon startup supplies that immutable catalogue. Required code absent
from the catalogue refuses startup; a same-named class from another deployment
cannot stand in for it.

Queue names select the consumer namespace within the source cluster. An explicit
consumer owns its queues; a namespace with producer bindings and no consumers
can explicitly hold storage-only queues such as a DLQ. Dead-letter references
supply fallback ownership only when no explicit owner exists. Duplicate explicit
owners or ambiguous fallbacks refuse startup/routing. Adding a producer does
not relocate stored messages. Removing a required deployment refuses service;
automatic obligation migration on deployment removal remains a separate gate.
Producer, consumer and DLQ definitions may have different schemas and groups.
A producer needs its outbound binding and its own application namespaces; it
must not provision another Queue namespace for a queue already owned by its
consumer. Provisioning a storage-only Queue namespace declares ownership, so
competing declarations refuse. Automatic deployment changes that move existing
Queue ownership remain unsupported.
Source binding allowlists, namespace grants and independent destination minimum
durability remain enforced. A lost cross-group DLQ response retains the original
transfer ID for recovery rather than allocating a new enqueue.

Declared Queue scopes use the existing binding intent, enrollment, receipt and
recovery machinery. Stateless native requests use the node-owned built-in ingress
allocator. Quorum selection refuses writes when the shared service is unavailable;
it cannot select Fleet execution.

The broker reuses the existing SQLite schema and Queue decision core for message
IDs, delays, batch leases, partial acknowledgement, retry limits, purge, retention,
dead-letter transfers and redrive. A Raft producer writes its admitted batch in
its own transaction. The host's consensus batching remains available; Fleet's
timer-based aggregation cannot combine Storage authority from separate Raft
invocations. Enqueue and its next due-work installation publish together.

Purging an active delivery marks the row until its callback settles or the
lease expires. A paused broker still schedules that expiry. Its normal sweep
removes expired purged rows under the existing row budget, including when
message retention is disabled. A successor can finish the purge while the
queue stays paused, even if the original callback lost ownership.

A Raft callback leases at most one batch; remaining readiness schedules another
turn. A stalled handler cannot consume attempts for batches it never received.
Raft leases use the callback's remaining monotonic budget plus settlement time;
the unrelated Fleet handler budget does not delay redelivery.
Before invoking user code, the broker checkpoints the leased batch and its next
wake. The consumer receives the ordinary `Invocation::Queue` and `queue::Event`
APIs. Its Context has no cell identity or broker Storage capability. Declared
cell/SQL/Queue bindings retain the broker invocation's fenced source proof.
Acknowledgement and retry require the complete original batch, exact message
lease generations and a live deadline. A reply at or after that deadline
refuses even if reclamation has yet to run. Overdue ordinary leases enter
batch planning when delivery has capacity. The broker otherwise waits for
the next future expiry or an independent purge wake. An interrupted consumer
leaves leases for expiry and redelivery. Committed target effects need their
own idempotency policy. Dead-letter transfers retain stable transfer IDs
and the destination's existing deduplication receipts.

Shared Queue mutations retain the latest broker wall-clock sample in their
SQLite image. A successor uses that floor for delay, lease, retry and retention
decisions. Expiry observed by a committed settlement cannot reverse after a
clock rewind. Read-only inspection uses the selected image's floor and leaves
it unchanged. Callback execution budgets still use the monotonic clock.

The peer-authenticated operator entrance routes `cellar queue` operations to
the same broker. Its operator contract is absent from producer binding discovery.
The existing authorization binds method, path, body and addressed node. Operator
timeouts preserve an unknown mutation outcome rather than replaying the command.

When local history and the Queue schema are available, signed `info` and `peek`
select a fresh linearizable committed image without appending a command.
The target namespace's S3 minimum
still requires current archive coverage of that selected image before returning
data. Stale consistency refuses admission. Resource identity, configured
retention, peek limits, console byte budget and response shape remain the
broker's ordinary rules. Producer bindings do not acquire operator access.
An absent local history or missing Queue schema/statistics uses the existing
authorized initialization command with the original arguments and deadline;
other read errors never authorize a mutation retry. Pause, resume, purge and
redrive keep their ordinary mutation path and durability proofs.

### Transfer identity and replay

The destination persists a 32-byte SHA-256 fingerprint with each transfer receipt,
in the same transaction as its message. It binds the transfer ID, message ID,
optional source Queue, content type and complete decoded body bytes. Length
prefixes and an explicit optional-source tag make the encoding unambiguous;
equivalent array and ArrayBuffer bodies retain the same identity. Declared size
must exactly match the bytes. No second full-body serialization is required.

An exact retry uses this retained fingerprint even after purge, redrive or
retention has removed the destination message. Changing a used field refuses
instead of acknowledging the earlier payload. The complete batch is checked in one transaction before its first write, so a
conflict leaves no message or receipt from that batch. Expected refusals return
only after the read-only transaction closes successfully. Existing
receipt expiry and source transfer IDs remain unchanged; an uncertain source
must retain its original transfer identity and payload.

The Raft source checks retention again when claiming each transfer batch. A
candidate that expires between selection and claim is left for the sweep. The
source schedules that sweep at the retention deadline even if an existing
transfer claim would otherwise wake later for retry.

The broker can redrive across deployments when the destination queue's
registered consumer declares the owning source queue as its DLQ. Both queues
resolve through their existing namespace ownership. This broker path carries
the same transfer identity and destination durability proof.

When finite Queue retention is configured, the destination's scheduled sweep
also expires transfer receipts. Purge leaves live receipts in place through
their configured horizon. Once the receipt has been swept, an authenticated
transfer under the old ID is a new enqueue and writes a new receipt. Exact
retry of that new enqueue still creates only one message.

The first native idle-expiry run stopped before the post-horizon replay.
Its assertion waited for two Raft commits. The retained destination images
from all three voters showed the same single maintenance command, committed
within 100 ms of expiry, with both the receipt and its work item removed.
The corrected fixture observes an applied advance under the same leader and
still requires an exact post-expiry enqueue followed by a deduplicated retry.

This is an internal schema cutover. Receipts without a complete binary
fingerprint cannot prove payload identity, so their schema refuses without
migrating or deleting stored messages. Raft namespace initialization includes
the exact Queue schema and provisions it before serving. Fresh Queue roots and
matching compiled namespaces are required; the format marker remains 1.
Quorum proof and independent target-S3 minima still apply. The scoped
`queue-transfer-identity` suite covers ordinary producer/consumer DLQ delivery,
purge, retained RF3 restart, exact replay and conflicting mixed batches through
native and Axum ingress. The existing native cross-deployment fault case also
checks a lost target-S3 reply, partial retries, stale generations, active purge
and retention. Full Queue lifecycle/load and independent-voter qualification
remain separate gates.

Known payload conflicts and malformed payload fields become ordinary RPC error
results protected by the selected Quorum/S3 command receipt. Node-local capacity,
SQL, rollback and durability failures retain their host-failure and ambiguity
semantics. The adapter classifies a private refusal type, never an error string.
The transfer operation digest binds this response contract as well as the schema.

The combined `4fd16eca3` transfer campaign passes five of six real RustFS image
configurations. Native replay and the original S3 fault case pass both forms;
Axum materialized passes, while extent archive readiness fails after purge and
before retained restart. The separate `3500e49c5` six-configuration pass remains
source-specific. See the [current checkpoint](progress.md#current-integration-checkpoint)
for frozen evidence and remaining gates; this is not full Queue acceptance.

### Immutable operator inspection

On shared-group durability, authenticated `info` and `peek` inspect an existing
Queue through a private linearizable query. They preserve its committed version
and ingress allocator and never install work, expire leases or invoke a native
factory. Pause, resume, purge and redrive retain their command/receipt path.
Only verified fresh name absence may enroll a missing Queue at its declared
minimum. Enrollment output is released before independently proving the query's
selected image; cold inspection consumes no ingress command or sequence. An
unknown enrollment retains its original candidate/creation and can only join a
freshly discovered history. A read or discovery failure cannot create another
candidate. Input bounds and identity are validated before creation.

Inspection uses the leader's node-local Queue limits and rejects a leadership
or term change across SQL selection. It still obtains fresh quorum authority.
An S3 namespace minimum additionally gates the selected version on independent
archive verification; archive failure cannot downgrade the read. The private
Queue wire purpose requires command authority and cannot grant public queries
or EventStream queries access to the operator. Existing byte/item reservations,
response retention, cancellation, deadlines and birth/route fences remain.

Queue enrollment installs the existing schema, so a committed enrollment image
supports inspection before the first native RPC. The changed initializer digest
requires fresh compatible namespaces and matching voters for this hard cutover.
Format markers stay at 1, with no
legacy reader or migration. See the [current qualification](progress.md#current-integration-checkpoint)
for passing read/proof cases and the remaining extent Queue and EventStream gaps.

### SDK metrics and cold schema genesis

Normal stateful and stateless SDK `Queue.metrics()` uses its own private immutable
query contract and authenticated wire purpose. Compiled Queue bindings authorize
the read; public query, operator and EventStream grants cannot substitute for it.
Current Queue policy/term checks, fresh quorum and independent target S3 coverage
still apply. Neither metrics nor operator inspection consumes a target business
command or ingress sequence.

Verified absence may enroll the runtime-owned schema at the declared minimum.
Unknown enrollment keeps one creation/candidate and can join only fresh name
discovery. Stateful calls with no captured target history use the full source I/O
checkpoint because genesis may write schema. Captured existing histories use
read-only proof reuse and never fall through to genesis on query refusal. Source
writes are proven before target work; exact parent replay does not repeat callbacks.

## Shared writer admission

Ordinary requests and parked callbacks share a bounded per-cell FIFO writer.
Waiting requests reserve existing byte/item capacity before joining; cancellation
removes their position. A ready callback yields at a safe proven-root boundary
when another writer is waiting. An unfinished write VM retains its writer.
Physical image, cursor and output reservations outlive logical writer release.

After acquisition, the writer refreshes current authority before opening SQL.
Other cells may still have committed entries awaiting apply, so `NotReady` and
local runtime overload wait within the original absolute deadline. The same wait
serves parked continuations. Original term, route, history and receipt checks
remain mandatory; authority waiting never authorizes callback replay.

## Qualification and remaining scope

At qualification source `5a82ffc5e`, **all 24 SDK metrics configurations pass**:
native/RustFS native/Axum, both images and independent source/target Quorum/S3
minima. Runtime `0dcb6d9cc` joins entered fallback catalog confirmation before
returning a completed first read; all 12 owning query controls pass, including
typed replacement/unavailable refusals. Both images reproduce `StaleAttempt` on
baseline `f595823e2`. All three original Queue lifecycles pass both images.
Earlier claim/lease, cold operator, selected-S3 and private-protocol passes remain
pinned to the previous SDK checkpoint; no new proof-family acceptance is inferred.

Real RustFS load passes both images with **528 unique messages each**. Native
materialized mode delivers 528; extent producer **15** expires ambiguously.
The full public cohort is FAILED **13/22**, including eight EventStream failures.
Original public lifecycle/load fixtures, budgets, quotas and assertions remain.
Earlier leased messages and unknown identities remain; fresh passes do not
reconcile them. These diagnostic results do not close full Queue compatibility;
see the
[current checkpoint](progress.md#current-integration-checkpoint) for exact scope,
failed controls and the next producer/binding settlement work.


The [current writer checkpoint](progress.md#cg-17-fifo-writers-and-authority-readiness)
at `15b9bf46` passes deadline guards, four interleaving configurations and both
ordinary JSON RPC images. Its load campaign fails during cold S3-minimum DLQ
onboarding, and ordinary Queue fails on parent sequence 2. Real RustFS load is
unrun on this source. These remain release gates; the older passes below do not
qualify the current combined source.

At `a5f65e79` and the combined KV/RPC source `9498029b`, the canonical
`queue-primitives` suite passes all six exact
real-RustFS selections in both image modes (**12/12 configurations**). It covers
native/Axum public producers and the captured CLI, separate deployment schemas,
ack/retry/DLQ delivery, retained restart, lost inter-group S3-DLQ completion,
late consumers, active purge, retention replay, leader transfer, quorum refusal,
a 65-second handler and bounded concurrent load. Eleven focused unit/ownership
checks, the Fleet Queue regression and strict library/all-test Clippy pass.
The unit/ownership, Fleet and all-test Clippy results retain `a5f65e79`.
See the [combined-source results](progress.md#cg-17-queue-qualification-with-kv-and-rpc-integration).

The load profile has four producers but at most two requests in flight, with
one per Queue and one SQL worker per node. Each image delivers 16 messages during
archive PUT refusal and 512 under steady load. At `9498029b`, batch enqueue p99 is 1487/1107 ms
for materialized/extents. This is the qualified envelope, with original request
budgets. Earlier four-in-flight and cold first-use S3 controls remain failed;
those envelopes were not rerun on the passing source. Expanded fault scenarios
observe archive readiness before S3-DLQ preparation. The backend is real RustFS;
archive refusal is injected at its PUT adapter, and voters share a native process.

Full CG-17 and its independent API/scenario/configuration matrix remain open.
Queue `max_concurrency` remains a ceiling; this shared owner runs one retained
callback per broker at a time on each node. Clock/deployment changes, movement,
wake, all-voter disk loss, full-size payloads and independent Linux voters/load
need qualification. Ordinary cron has its
[basic startup and retained-recovery checkpoint](progress.md#cg-17-ordinary-cron-startup-and-retained-recovery),
and Workflow has its [shared-group checkpoint](workflow-durability.md). Their
full lifecycles and the EventStream adapter remain open. Delivery remains at
least once, with application inbox or external-provider idempotency at the
documented business boundary.

The pending `queue_four_in_flight_preserves_acknowledged_messages` control
offers four producer calls concurrently, with at most two per Queue, alongside
the existing two-in-flight case. It retains the same 512 steady messages,
16 archive-outage messages, one SQL worker, eight ordinary slots, 128-KiB
ordinary byte ceiling and two callback slots. The fixture measures active
producer calls around each send and requires a peak of four. This measures
offered calls, not simultaneous physical socket transmissions. The RustFS
runner requires both image observations, the measured peak and the original
resource envelope before accepting its separate selection. Runner unit tests
pass; the new native and RustFS controls remain unqualified. Initial archive
warmup remains in place, so this control does not close cold first-use S3.

At optimized candidate input `4e9139b4`, the original two-call case passes both
images in 84.456 seconds. The four-call case fails in its materialized image in
26.398 seconds: an ingress command reports an ambiguous runtime deadline.
The fixture retains all three voter disks and joins cleanup. Its failure snapshot
shows one retained callback and SQL operation on the Queue leader, with a
committed entry waiting to apply and 286 apply retries. This observation does
not establish the blocking owner or a repair. The case remains failed, and the
extent image has no result. Failure-only call counters are added for the next
diagnostic run; successful-load observations remain separate.

At diagnostic input `5b61b5ad`, the four-call case fails again in 25.076
seconds. Failure counters record an actual peak of four offered calls, two
failed producers and zero calls still running when their results are collected.
No compiler or other native-test activity is sampled at the attempt's start.
The original admission, byte and callback limits are unchanged. This supplies
a repeatable current-source failure boundary; it does not yet prove which
checkpoint/apply owner prevents completion or qualify the extent image.

Targeted probes at input `34079f45` reproduce the failure and observe 198
apply refusals at the single reserved SQL progress slot. The byte-admission
and worker-result probes do not report those refusals; no checkpoint-wait probe
fires. These observations identify a contended admission boundary, not the
complete cause of the public request failure. All temporary probes are removed.

The bounded FIFO candidate published at `2e1852db`, input `7c0585ac`, makes
apply and SQL completions wait fairly for that existing progress slot. Apply
waiters retain their existing apply admission; completion waiters borrow an
ordinary slot while waiting. An idle progress slot remains available with a
full ordinary queue. Cancellation and shutdown release waiter admission. No
worker, slot, byte ceiling or request deadline is enlarged.

All six admission unit tests pass, as do formatting, layout and focused strict
Clippy for the core library and primitive integration target. The original
two-call load passes both image modes in 78.729 seconds, with 528 unique messages
per image and measured peak two. The four-call case still fails in its
materialized image in 26.205 seconds: ingress sequence nine returns an ambiguous
runtime deadline. Its failure counters confirm peak four, two failed producers
and zero active calls after joining their results. The extent image has no
result. FIFO admission therefore does not close the four-call progress gap;
the regression remains failed and real RustFS qualification remains pending.

The next bounded candidate, compiler input `e716fb93`, also serializes active
stateless SQL callers per logical target on each node before sequence lookup.
Each waiter retains existing metadata credit, and the original deadline covers
its FIFO wait. The registry retains no idle cell owner. Remote contenders still
require the exact consumed-other proof before selecting another sequence; lost
responses retain ambiguous mutation outcomes. Three new FIFO/cancellation
tests, six existing progress-admission tests and ten existing frontend contract
cases pass, including the original chained KV and long Queue callback controls.

The original two-call Queue case passes both images in 77.796 seconds. The
first full four-call case fails in 75.761 seconds after its materialized image
delivers all 528 unique messages: the extent image returns an ambiguous ingress
deadline at sequence 22. Its measured peak is four, with two failed producers
and zero active calls after joining. An uninstrumented same-source repeat
passes both images in 78.888 seconds, delivering 528 unique messages per image
with measured peak four. Both attempts keep the original limits and deadlines.
The failed attempt remains failed; these mixed results do not qualify stable
four-call progress. Separate extent-only diagnostic passes have narrower scope.

These new runs use the native in-memory object store with archive-adapter fault
injection. Current-source real RustFS, Colima/Linux voters, cold first-use S3
and the full CG-17 matrix remain unqualified. See the
[ingress FIFO checkpoint](optimization-progress.md#bounded-stateless-sql-ingress-fifo-follow-up)
for source guards, component validation and the separate hosted CI failures.

Final input `73c80371` corrects concurrent registry cleanup by releasing each
strong gate owner under the registry lock. All four ingress-lane tests,
including concurrent final drops across 4,096 targets, and six existing SQL
progress admission tests pass, along with the locked build and focused strict
Clippy. The final Queue rerun refuses at its activity precheck because another
checkout is compiling. No Queue case executes and the harness record stays
failed. The `e716fb93` runtime results retain their original source identity;
the cleanup correction remains without a new full Queue runtime result.


## Checkpoint reply continuation — 2026-11-19

A completed durable checkpoint relays its framework reply through one bounded
owned-work pass before the dependent handler polls. Fresh original admission
and full authority checks surround this continuation. Query contention and
safe-root FIFO writer handoff remain; reply wakes survive park.

The real RF3 public fixture reduces each command from three handler polls to two
across materialized/extents and Quorum/S3, preserving exact receipts, fresh values/
witnesses, replay deduplication and joined shutdown. This is an avoided-work
result. The broader candidate still fails ordinary Queue, C2 and C4 delivery/
drain cases. No throughput or latency gain is qualified.

See [current priorities](remaining-work.md#checkpoint-reply-progress-and-current-priorities)
and source-bound qualification
for source/executable bindings, outcomes and the unchanged performance gates.
