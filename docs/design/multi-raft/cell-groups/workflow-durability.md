<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Workflow on shared-group Quorum durability

Purpose: Define ordinary Workflow execution, journal proofs and remaining qualification boundaries.

## Registration and routing

Register the existing handler with `Registry::raft_workflow(class, code_digest,
handler)`, then declare the normal Workflow bindings. The nonzero digest identifies
compiled behavior and must change with code or replay semantics. Each script's
reserved Workflow class hosts its instance cells in shared Raft groups. A Workflow
instance is a logical cell, not a separate physical Raft group.

The namespace identity binds the handler digests, script, binding aliases,
Workflow names, retention and definition settings. Conflicting declarations,
missing handlers, mismatched namespaces and duplicate ownership refuse admission.
Changing a definition requires a fresh compatible namespace until an explicit
deployment transition protocol exists. Format markers stay at 1.

### Controlled fresh-root cutover

1. Keep the original deployment available under its original namespace,
   handler digest, storage roots and binding configuration. Pause its schedule
   producers and route new starts to a separate deployment with its own
   namespace and archive prefix. Keep a durable routing record for each existing
   instance so events, history lookups and operator controls still reach its
   original namespace and generation.
2. Provision and admit the replacement with the new definition and code digest.
   Check a newly created instance's definition snapshot using the existing
   operator status API. Use the new namespace only for new starts. Pending
   steps, wakes and compensation continue to run with the original definition.
3. Keep the original deployment serving existing instances until its complete
   inventory has been inspected after old creation and scheduling stop. Follow
   all inventory pages, including empty pages with a continuation. Resolve
   unavailable pages and keep paused or waiting runs, pending compensation and
   retention work under the original owner. Retire the old deployment only
   once those obligations have settled and only after retaining any history
   still required by the application.

The retained compensation drill brings up a replacement on a separate root
while the original deployment holds a waiting step. It then restarts the
original deployment with that step and a pending compensation. The drill
checks the replacement's definition and the retained deployment's original
history, attempt identity and provider receipt.

Mutating SDK calls from a stateful cell retain source intents and independent
child receipts. Stateless native/Axum mutations use the same managed enrollment
and nonce-bearing persistent command stream as other named cells. The authenticated
operator entrance retains its private operation contract and checks the exact
instance and expected Workflow generation. Quorum failure never selects Fleet.

## Journal and callback ownership

The shared scanner discovers committed alarm installations. Its exact claim must
satisfy the namespace's required durability before the Workflow handler runs.
Followers apply committed images and do not invoke application callbacks.

The ordinary native replay engine owns creation, retries, named step results,
sleeps, event waits, pause/resume, termination, selected restart, compensation,
retention, history and byte streams. A running step record is checkpointed before
callback entry. Completed results are checkpointed before returning to dependent
steps; compensation follows the same ordering. A storage/proof failure escapes
the replay engine rather than becoming a successful business result.

Use `Step::idempotency_key` with the attempt received by a forward callback,
or `RollbackContext::idempotency_key` inside a compensation callback. The key
binds the Workflow generation, step name, occurrence and direction. Retries
and owner changes preserve it. Provider-side idempotency, lookup, retention
and execution fencing remain separate requirements. A step with more than one
external operation can give each operation its own stable suffix.

Sleep, event and retry deadlines become new committed alarm generations. They
release the physical callback instead of retaining a per-instance idle task.
An event wait uses the matching event's committed arrival time. A callback
that resumes after its deadline can consume an event recorded before that
deadline. An event recorded at or after the deadline remains queued and
cannot satisfy that wait.
The lookup reads one queued envelope at a time in journal order and stops
at the first eligible match. Later inbox payloads stay unread in that turn.
Resume shifts pending sleep, event and retry deadlines by the elapsed
pause. It scans the current step and compensation journals one record at
a time and writes only records whose deadlines change.
Late completion cannot clear a replacement installation or write another
Workflow generation's journal. Step results recheck generation and control
state before resuming the handler, including when a proof had yielded the
writer. A compensation failure returned after a pause retains its attempt
record. Resume settles that failure without running the attempt again.
Retained startup rediscovers work without client
traffic when the persisted installation becomes due. A claimed installation
keeps its original lease across restart, and the pending Workflow journal
entry keeps its logical attempt. Raft alarm visibility hides only the active
claimed installation.

A timed-out callback remains physically owned through its retained continuation.
The driver checkpoints the logical outcome while retaining the old callback,
then joins all continuations before releasing its node-wide callback slot.
Queued and running continuations share a 256-item event bound. Work retains the
existing two node-wide callback slots, one retained callback per cell and the
original byte admission. Shutdown or fencing drops the owned turn and its work.

Byte streams keep their manifest and chunk contents in the replicated image.
Raft sizes chunks against the complete encoded RPC response, up to 64 KiB of
bytes, so framing also fits the executing class's result limit. Capture batches
up to 256 KiB per proof, reduced by the admitted envelope
and metadata headroom; every source read is flushed before waiting for more
producer bytes. The producer still enforces the full encoded command limit and
retains the same admission. A committed manifest exposes only completed stream
capture. Readers remain invocation- and Workflow-generation-bound.

Restart retains the streams referenced by the steps it copies into the new
generation. The Workflow alarm reclaims discarded chunks in bounded batches
before entering the restarted handler. Each batch commits its deletions,
remaining byte charge and scan cursor together. A replacement owner can resume
from that cursor, and pausing an instance keeps its cleanup wake installed.

Competing public commands join a bounded FIFO writer queue before application
entry. A clean, proven callback root yields its writer when that queue is
contended, even if the callback is immediately ready. Cancelled requests leave
the queue, preserve their original deadline and refund only their own admission.
After winning the writer, a request refreshes its selected image under the
original activation fence. Retained callbacks and outputs keep their byte/item
reservations while parked. History
reads return bounded pages against fresh commands instead of waiting on a parked
private root that cannot observe later commits.

Status, history pages, stream opening and chunk reads use private compiled queries over pinned committed
images with explicit linearizable consistency. They do not enroll cells, invoke
constructors or append command receipts. Both stateless and stateful callers
retain the same binding/name/configuration authorization and original deadline.
Public cold discovery uses the ordinary name resolver; a source binding uses
the resolver protected by its source-proof permit. Typed read-only `NotReady`
and `Overloaded` admission failures wait with bounded backoff within the original
deadline. Fencing, terminal and untyped failures are returned.
Automatic routing prefers an active local replica, except that a linearizable
read prefers the current leader, and reserves time for trusted peers within the
same deadline and attempt bank. A voter uses its physical peer
view; ingress-only nodes use their router view. Destinations independently enforce
linearizability, version minima and current membership. Expired physical SQL
retains its admission until joined; explicit local reads remain local. Cached
peers are tried before rooted discovery, so a local stall alone does not require
object-store access. The blocked-local regression and public status-pressure
campaign are recorded in progress.md. Deferred name/membership ReadIndex
requests and forwarded retries enqueue their actual Raft owner immediately,
under the existing read bank; they do not depend on a later heartbeat or
unrelated write to transmit their quorum request.
Stateful reads prove preceding source writes using the existing owned I/O driver.
After the host applies a Quorum checkpoint, pure reads may reuse that proof only
while the same invocation's private image has no subsequent writes, application
temporary objects, unfinished write cursors or open storage transactions. Writer
resume checks the exact unfinished receipt and refreshes this host-only marker;
every I/O poll still checks the original authority and deadline. New or dirty
roots and S3 turns take the ordinary checkpoint path. This avoids one replicated
source mutation per downloaded chunk without bypassing proof of preceding writes.
A read has no destination mutation requiring an intent/receipt. Reader generations
are validated against each selected image. Missing quorum refuses these queries.
While proven pure query I/O waits, an uncontended source may keep its admitted
writer instead of reopening SQLite for every chunk. The SQL owner checks writer
contention even without a query wake and parks only a clean, proven root before
polling the application continuation. Proof-pending or mixed work retains the
ordinary park/resume policy; deadlines and physical admission remain unchanged.
Prepared low-level target command, query, enrollment and receipt calls poll
their owned target I/O while the source is parked. A same-cell child may reach
the writer queue asynchronously; its source resumes only after the response is
ready. These target futures cannot access source SQLite or poll application
continuations. Their initial source proof and ambiguity rules remain required.
Status projects logical expiration; the committed retention alarm owns physical
cleanup. Raft history pages are bounded below the ordinary reply ceiling. The opening
operation consumes a subrequest; chunk continuations retain bounded
outbound/query byte admission without consuming another subrequest per chunk.
Deletion clears only the reserved Workflow key range through the fenced writable
scope and cancels its alarm. It retains framework receipts and sequence floors;
committing deletion retires the old activation before a new instance can run.
A successful handler requests that retirement while retaining its live private
producer through immutable preparation. The committed-result handoff closes the
old activation before releasing its writer lease; recreation receives fresh
resources. Cancellation, stop, term and route fences retain their existing
immediate refusal behavior.

Delivery and callback execution are at least once after interruption. Completed
step replay reuses its durable result. External effects still require their own
idempotency or provider fence; a Workflow generation alone cannot stop an old
physical host or make an external effect exactly once.

`sleep_until` checks the future timestamp and configured horizon when the step
first records its deadline. A successor uses that deadline on replay, even
when its earlier wall clock would refuse a new sleep for the same timestamp.
The shared-group clock drill transfers leadership, rewinds only the successor
and wakes the pending step through the public Workflow binding. It checks the
committed waiting state before restoring the clock and observing one completion
without further client traffic.

## Qualification and remaining gates

Implementation and test sources alone establish no passing qualification. The
new fixture reuses the native Workflow behavior/assertions and covers native/Axum
SDK calls, retained RF3 restart, retries, timeout continuations, compensation,
stream reads, controls, archive PUT refusal and quorum refusal in both image
modes. See [progress](progress.md) for source-pinned observed results.

The initial fixture uses one SQL worker per native voter, a 30-second callback
budget and the existing shared admission bounds. RF3 voters share one process;
real RustFS resource limits do not imply independent voter resource limits.
Quorum acknowledgements precede asynchronous archival and therefore have an S3
disaster-recovery RPO. Failed controls and unknown outcomes must remain recorded.

Workflow binding schedules share the reserved cron owner. Its initializer arms
the combined declared expressions even when there is no ordinary cron handler.
The cron occurrence and history are proved before deterministic, idempotent
scheduled instance creation; retained startup resumes the same owed occurrence.
Schedule declarations are part of the immutable admitted namespace contract.
At `88f48cd4`, autonomous scheduled creation and retained-step reuse pass both
native image modes and all four real RustFS native/Axum configurations. The
combined campaign remains failed by an ordinary native status deadline; these
schedule passes do not qualify full Workflow support.

At `54a8379d`, the expanded clean RustFS campaign passes five cases in both
image modes: ordinary native/Axum execution, autonomous native/Axum schedules,
and repeated concurrent status/delete/recreate plus streamed completion. Twelve
selected routing, membership, SDK source-proof, stream-control and Fleet checks
also pass. Voter temp directories use the recorded checkout-owned workspace
volume; the original request/callback budgets and quotas remain. RF3 voters
share one process, with one SQL worker per voter; RustFS retains one CPU/two GiB.

Earlier default-system-temp campaigns still fail creation/enrollment deadlines.
Their source, binaries, logs and disks are retained. The storage-volume comparison
does not prove the cause or qualify a release across arbitrary storage profiles.
See [the read-deadline checkpoint](progress.md#cg-17-workflow-native-read-progress)
for the exact passing profile and failed controls. This closes the scoped MVP
read-liveness qualification, not the complete Workflow family matrix.

At `c6e9f7e95`, a dedicated lifecycle fixture passes all eight native/Axum and
real-RustFS native/Axum image configurations. It preserves completed steps and
exact stream bytes through S3-seeded voter replacement, verifies replacement-local
image coverage and current RF3 membership, parks the whole group, wakes it with
a public read, restarts retained disks and completes the owed event once. The
repository's `workflow-lifecycle` command passes its four RustFS configurations
at the same source and executable hash. Cold creation waits only for the initial
physical group's quorum readiness; it does not pre-enroll or prewarm the cell.

The removed-voter discovery regression selects the actual replaced member after
restart. Its retained log cannot establish serving authority or suppress current
router discovery. The first public name lookup returns the original history;
the subsequent fresh query is served by a current member without local reattach.
Native and real-RustFS selectors pass both images after a causal materialized
baseline failure. Fully joined removed owners also classify late metadata as
retired; the fatal retained-apply guard remains.

The original RustFS/Axum ordinary Workflow case failed at `c6e9f7e95`:
materialized `delete/delete-held` refuses ambiguously with
`Execution(Refused(Unavailable))` after 281 ms, before its three-second deadline.
Its logs and voter disks remain. Do not retry this mutation as if it were known
uncommitted or infer complete Workflow acceptance from the lifecycle passes.
These outcomes remain historical unknowns.

At `177c7f7f5`, successful deletion defers self-retirement until exact committed
result settlement. The producer retains its writer lease through retirement;
the existing preparation liveness, term, route, image and deadline guards remain.
The focused RustFS deletion suite passes both native/Axum selectors and both
image modes, with eight held-callback delete/recreate cycles per image, joined
cancellation and linearizable absence. Waiting-instance deletion and recreation
also pass after retained RF3 restart.

The same combined source and executable pass all five ordinary Workflow
selectors (ten image configurations), including schedules and concurrent
status/delete/recreate with streams. Both replacement/park/wake selectors also
pass both images. These 18 scenario configurations qualify the scoped ordinary
and lifecycle paths. They do not establish timing stability or replace the
remaining family matrix. See [the current checkpoint](progress.md#current-integration-checkpoint)
for exact records, earlier failures and resource limits.

Full-size params/results, longer
continuous callbacks, provider I/O, clock faults, deployment changes,
split/merge, placement and fenced disk-loss recovery require their own qualifications.
The compensation restart drill covers the incompatible definition refusal
in both image modes and has a separate real-RustFS test. It holds pending
compensation, attempts to open the retained voter with a changed definition,
checks the typed contract mismatch and restarts the original deployment. The
completed compensation keeps its original effect and the pending step resumes under its
original identity.
The fixture follows the bounded operator history pages during the hold,
after the refused startup and retained restart, and after completion. These
checks bind the resumed attempt to the original definition, generation and
event prefix, and require the rejected deployment to enter zero callbacks.
The extended retained restart drill attempts three changes on the retained
voter roots. It changes only the handler digest, changes only the definition,
and removes the Workflow binding and handler. Each candidate must refuse
with a contract mismatch. A newly constructed registry with the original
deployment contract then resumes the pending compensation. The previously
reported passes predate these additional cuts.
The live-transfer and retained-restart drills also hold compensation after a
configured Blob provider commits an object for the original idempotency key.
The successor must read the exact retained bytes under that key before
settling the original attempt. The fixture compares the provider's receipt
independently and checks that only the first owner created it. These follow-up
checks use a local SQLite Blob provider alongside either Raft archive backend.
Their runtime results and the independent voter-process gate remain open.
The live-election variant transfers the Workflow group while a compensation
callback waits. It requires fresh quorum membership in the next term and
unchanged voter boots. The old callback must drop before the successor enters
the original pending attempt. The exact history prefix and the independently
committed compensation effects verify that the completed step stays complete.
The native tests at `671db0bc4` passed live transfer in 95.589 s and retained
restart in 92.379 s across both image modes. At `ef6931a71`, the same
host-native tests passed against a local RustFS 1.0.0-rc.1 server, with live
transfer in 117.201 s and retained restart in 130.065 s. The independent voter
process-kill run remains open.

The common callback budget is bounded to 300 seconds; long sleeps and event
waits release that owner, but continuous callback work must fit its admitted
budget. Full Workflow/CG-17 acceptance remains open until its complete public
contract and independent scenario matrix pass.

At `387f5a12c`, public reconciliation also reuses the exact frozen final writer
only with retained committed-entry proof. An unchanged unfinished checkpoint
stays uncertain without reopening its base; it cannot prove final completion or
absence. Real-RustFS native/Axum deletion/recreation passes all four image
configurations again (1218), including cancellation and retained restart. The
broader 18-configuration result above remains pinned to `177c7f7f5`; complete
family and combined recovery qualification remain open.

## Qualification integrated from main

The scoped `workflow-lifecycle` gate exercises completed results and stream
bytes across S3-seeded RF3 voter replacement, whole-group park/public-read wake,
and retained restart before event completion. It establishes an initial serving
quorum, then creates the new instance through the public SDK within its original
request budget. Local version/image coverage on the replacement, actual archive
payload reads and execution counters are required. See the
[replacement/wake checkpoint](progress.md#cg-17-workflow-replacement-and-wake)
for passing configurations, failures and the controller retirement correction.
At `4fe5d3bdd`, both exact real RustFS cases pass all four native/Axum image
configurations under the original request/callback budgets. The earlier Axum
retirement failure remains recorded. This scenario alone does not accept requests
before initial quorum readiness, in-flight provider effects, independent voter
crashes or all-voter disk loss.

The `workflow-deletion` gate holds callbacks through eight public
delete/absence/recreate cycles, then deletes and recreates a waiting Workflow
after retained RF3 restart. At integrated runtime `d05987085`, both native and
Axum cases pass both image formats under the original budgets. The pre-fix
integration control fails its first deletes because handler retirement
invalidates asynchronous image preparation. The fix defers retirement to the
committed-result handoff and retains all preparation guards. See the
[committed deletion checkpoint](progress.md#cg-17-workflow-committed-delete-settlement)
for exact sources and evidence. The broader same-source Workflow campaign still
fails Axum extent `create/capped` after restart/replay; these delete passes do
not accept the complete family or close that deadline.
The coordinated successor `177c7f7f5` passes all eighteen deletion, ordinary,
scheduled and replacement/wake configurations on one source and executable.
Those later scoped results retain the earlier failures and do not qualify full
Workflow/provider, independent-voter or disk-loss coverage.
