<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Named-cell and SQL binding delivery

Purpose: Specify the ordinary binding adapter and its remaining qualification boundary.

This CG-17 implementation is in progress. Full public primitive compatibility at
Quorum remains the required product contract. A focused binding checkpoint does
not complete that contract or waive recovery, movement, wake and release gates.

Register source and target classes with `Registry::raft_cell`. Declare the
ordinary exported classes and named cell bindings in the deployment. Application
code obtains `Context::namespace(binding)` or `Context::exported_namespace`, then
uses `Namespace::get_by_name` and `Stub::rpc`, `Stub::rpc_with_signal` or
`Stub::call`. JSON methods registered with `RaftClass::json_cell_rpc` retain their
existing direct SDK contract and gain an internal binding wire contract when
bindings are declared. `RaftClass::cell_rpc` registers owned JSON or structured
values. Cycles and UTF-16 values remain structured values. Leased capabilities
require their session adapter.

Owned RPC replies retain well-formed remote error envelopes as durable results,
including their original graph and causes. Requests still accept clone values
only; malformed or capability-bearing replies refuse admission. The owned RPC
schema digest binds these reply semantics. Use compatible fresh namespaces and
matching voters for this prototype cutover; format markers remain at 1.

The host validates every declared target before ingress. A binding selects a
class namespace in the same cluster and immutable application configuration.
A cross-class target must have exactly one matching namespace; missing and
ambiguous targets refuse startup. The current class uses its source namespace.
Binding dispatch has no Fleet or weaker-durability fallback.

Initial and retained groups can start one ordinary election when a strong read,
private execution/enrollment request or active mutation probe arrives before a
leader is known. Only the exact unvoted genesis cut selects its minimum voter;
retained startup uses an existing vote for a current or outgoing voter.
The actor rechecks its current term and vote before spending the attachment
hint; a newer vote for another candidate invalidates it even before a leader
is known. Applied local metadata supplies a destination hint, never leader or
execution authority.
PreVote, durable votes, current membership, quorum and applied readiness still
decide admission. Stale advisory refreshes and parked groups cannot spend this
hint; wake retains its separate fresh-quorum barrier.

An initial namespace authorization denial uses an authenticated, empty transport
reply after the bounded request body is verified. Its kind, channel exporter,
route, purpose, sequence and request tag are bound by the response MAC. It
preserves `TransportError::Refused`; opaque read disconnections remain
`Unavailable`. The denial supplies no mutation disposition and never clears an
earlier unknown outcome. This response-header change is an internal format-1
hard cutover requiring matching binaries, with no legacy reader.

## Primitive operator request budgets

Peer-authenticated `/runtime/` primitive operators share the receiver's original
operation deadline across request-body collection and subsequent staging and
dispatch. An incomplete upload expires with the fixed RPC deadline response and
closes its HTTP connection, releasing the pending body before authentication or
adapter execution. Completing an upload does not refresh the remaining budget.
Submitted mutations retain their existing receipt and uncertain-outcome rules.

## SQL database bindings

Shared native cells may declare `sql_bindings`, obtain a database with
`Context::sql`, and use the ordinary prepared statement, batch, exec, session and
migration APIs. Provision and load a separate `__SQLDatabase` namespace alongside
the source namespaces, using the existing managed namespace provisioning API or
`--provision-sql-namespace`. Include the source deployment's configuration in the
provisioning plan, for example:

```json
{
  "do_classes": ["Orders", "__SQLDatabase"],
  "sql_bindings": [["DB", "shared/orders"]]
}
```

The runtime supplies the reserved class factory and operation contracts; an
application cannot register its own replacement. The service's canonical schema
is independent of caller script, variables and binding aliases. Database names
retain the existing global SQL identity, so two applications declaring the same
database reach the same cell. A source may call only its declared SQL identities;
exporting the reserved class does not grant access to arbitrary databases. The
host refuses missing or ambiguous SQL namespaces before ingress.

Remote calls also require the existing explicit `NamespaceCommandOrigin` and
`NamespaceQueryOrigin` host grants. Voter membership does not confer write
permission. Trusted startup must install the configured grants after verifying
current peer boots and endpoints, and restore them after restart. The SQL drill
forces different caller and database leaders to cover this requirement.

The ordinary runtime refuses activation of Raft-declared classes. Native callers
also refuse legacy SQL HTTP/RPC egress at the source, so another co-hosted script
cannot supply a weaker SQL service through the global identity. Stateless native
handlers in a Raft application use the node-owned SQL group service directly.
Only declared database identities and compiled SQL methods are admitted. The host
requires exactly one loaded SQL namespace. Ordinary SQL HTTP activation remains
refused.

Authenticated `/runtime/` SQL requests now select the same node-owned group
service through a private compiled operator contract. This contract is absent
from ordinary binding discovery. Method, path and body authentication precede
admission; unavailable group ownership refuses the request. SQL console work runs
inside an owned savepoint, with the existing authorizer and query limits. It
cannot commit the outer Raft transaction. Migration inspection does not create
the ledger it reads.

`cellar sql` accepts repeatable `--entrance NODE=HOST:PORT` arguments to reach
managed nodes without Fleet ownership leases. The CLI still reads the configured
bucket's peer key and sends authenticated HTTP; it owns no database or routing
state. Without explicit entrances it retains node-lease discovery. Only a
structured refusal before dispatch permits another entrance. An unknown outcome,
including a lost reply after commit, must not replay the mutation with a new
identity. Axum applications keep this operator protocol on the private node
listener and use `CellarService` for public SDK ingress.

A stateless native invocation may retain one sequence candidate from its last
verified successful command receipt. The fixed-size candidate binds the exact
logical history and schema, expires at that call's original monotonic deadline
and is consumed before submission. It owns no receipt, image or execution
capability. Replenishment happens after successful deadline/cancellation
selection. Every command still obtains its own current admission and required
durability proof; a collision still needs a fresh quorum observation of a
different immutable fingerprint. Missing, pruned and matching receipts never
prove an unknown mutation cannot commit. This candidate is shared across methods
of the same cell; it is neither a sequence reservation nor a read-consistency
cache. Cold selection and contending first calls retain their ordinary protocol.

Operator calls reuse the bounded per-database stream, nonce validation and
original absolute deadline below. The SQL service schema digest changes for this
contract; provision fresh compatible SQL namespaces and matching voter binaries.
Format markers remain at 1. At `979addd0`, the scoped SQL drill passes all eight
native/RustFS, native/Axum-listener and image configurations. Real CLI qualification
passes in all four RustFS configurations, including a reply lost after commit.
Earlier cold-race timeouts remain retained; this single cohort is not sustained
contention or full SQL lifecycle acceptance. Debug target
`cellar::raft::sql_ingress` reports history, sequence and command phase timing
without SQL payloads. See the [qualification record](progress.md#cg-17-authenticated-sql-operator-cli-and-axum).

SQL calls from Raft cells use the durable binding protocol below, including the
target namespace's independent minimum durability, original caller deadline,
interrupted-call recovery and private sequence retirement. Queries use durable
commands too, with the target namespace minimum. Sessions retain the existing
primary bookmark behavior. Rust database and session batches check every
prepared statement against the receiving database's canonical binding identity
before dispatch. A foreign statement refuses the entire batch without writing
to either database or advancing the session bookmark.

The service runs each request in an owned savepoint inside its Raft command.
Batch, exec and migration failures roll back their partial changes before the
SQL error response is encoded. User SQL retains the command authorizer; only
fixed migration bookkeeping receives framework authority. No service request may
commit the framework's outer command transaction. Existing SQL limits and the
unsupported `Database::dump` behavior remain unchanged. KV binding delivery and
its separate qualification limits are described in the [payload contract](payload-storage.md)
and [current priorities](remaining-work.md#primitive-delivery-priority).

This implementation checkpoint does not accept the full SQL/KV primitive family.
See [remaining work](remaining-work.md#primitive-delivery-priority) for the public
recovery and release gates. The current scoped S3-source and public SQL/KV
qualification is recorded in the
[latest checkpoint](progress.md#cg-17-archive-proofs-and-public-sql-and-kv).

SQL failures retain their existing `family`, `message`, display and serialized
wire fields. Within Rust, `std::error::Error::source` also retains the original
owned dispatch failure. Inspect that chain for `sdk::CellBindingCallError` after
command submission or `sdk::CellBindingEnrollmentError` before a command exists.
Keep the exact child command or creation identity, target history, independent
minimum and ambiguity when reconciling. A timeout or lost reply never permits
reissuing the SQL as a fresh call or replaying a whole source callback. Cloning
the SQL error retains its local cause; serializing its message does not transport
or authenticate that typed provenance.
Construct SQL errors with `Error::new`, `Error::from_message` or
`Error::from_error`; the owned cause is private, so existing struct literals
must use a constructor.

## Stateless SQL ownership boundary

Stateless native calls have no source cell transaction. Creation, any required
fresh name reconciliation and the independently durable command share the
original absolute node/caller deadline. After business submission, the selected
history, input and command identity remain fixed. Cancellation or timeout does
not establish non-commit; a new application request is a separate mutation.

Unhinted stateless SQL, RPC and buffered Fetch submit their original candidate
and creation ID to the existing atomic enrollment authority first. The server
checks current route, leader/applied readiness, compiled schema, grants and
foreign creation records before running initialization. A name absence read is
not admission authority. Retained local history remains a locator only.

After an enrollment failure, adopting a committed name still requires a fresh
quorum selection. An absent name never proves a pending creation cannot commit.
Only a typed, unambiguous pre-entry Runtime refusal (Overloaded, NotReady,
NotFound or NotLeader) permits retrying that same candidate and creation under
the original deadline; entered, execution-refused and ambiguous calls are not
resubmitted on absence. Original cancellation and target minimum proofs remain.

The authenticated enrollment reply binds the original request and creation ID,
including its route, purpose, history and requested minimum. It carries the
receiver's entry disposition and specified runtime causes instead of flattening
a verified pre-entry refusal to generic unavailability. Invalid flags, unknown
codes, truncation, trailing bytes and foreign creations are rejected. A matching
non-entry reply settles only that send; uncertainty from an earlier send remains
sticky. Lost, malformed or unauthenticated replies remain ambiguous. No refusal
supplies serving or durability authority. This is an internal format-1 RPC hard
cutover; mixed enrollment-reply formats have no compatibility reader.

Before a business command identity exists, an interrupted pending creation
returns `sdk::CellBindingEnrollmentError` with its original candidate history,
creation proposal, independent minimum durability, ambiguity and typed cause.
Reconcile only that exact creation at that minimum. This error does not identify
an admitted business command or authorize replay of business input. Once a
business command exists, `sdk::CellBindingCallError` keeps its existing
command/history/ambiguity contract. It aliases the existing `cells::CallError`.

If fresh name reconciliation fails after enrollment, the error retains both
causes. Its local context downcasts to
`sdk::CellBindingEnrollmentReconciliationError`; `resolution` contains the typed
lookup failure, and the original typed enrollment cause remains in the outer
error's context chain. Quorum loss during discovery therefore cannot disappear
behind an earlier creation conflict. This context never changes the original
creation identity, minimum or ambiguity and never permits another mutation.
Only the original enrollment disposition can establish non-entry. Serialized
error text does not transport or authenticate these local typed causes.

Stateless SQL uses one reserved client stream per database history. A fresh
128-bit nonce in the owned request envelope distinguishes independent calls even
when their SQL and parameters are identical. A linearizable metadata query reads
the next contiguous sequence from existing receipt floors. A live applied-voter
history can supply the name locator. An acknowledged empty enrollment can start
with sequence 1 as a hint; another caller may still consume it first. The command
always validates current ownership and receipt identity under quorum. Node restart and
movement reuse that replicated state; no node-local client map or new lifetime
client identity is allocated per call.

Concurrent callers can select the same sequence. A conflict error alone does not
authorize another mutation. The adapter may advance only after a fresh quorum
query of the selected history finds a different immutable request fingerprint at
that exact sequence. Missing, pruned and matching receipts provide no such proof;
timeout, cancellation and other failures retain their original ambiguity. Every
attempt keeps the same nonce, input, target history, expiry and absolute deadline.
A proven competing request permits a new sequence, not a retry of an unknown
mutation. Partial committed receipts also fix their request fingerprint.

Only host-compiled native ingress contracts admit the nonce envelope with the
fixed stream identity, including the SQL service and declared native RPC/Fetch
classes. Ordinary clients cannot manufacture this authority. Use fresh compatible
namespaces and matching voters for this prototype hard cutover; format markers
remain at 1.

The adapter uses normal outbound RPC admission and dense request normalization,
plus the existing Raft control budget. The SDK ticket transfers with the pending
command into the controller-owned invocation, including unresolved producers.
Dropping its response waiter does not release that ticket. Reply limits and the
original cancellation/deadline remain enforced.

At `b233dfbb`, the owning receipt test reuses one client floor across 32 commands
under a one-client ceiling. The public native/RustFS SQL drill passes all four
image/backend configurations with its ceiling lowered to four. Identical racing
inserts remain distinct, and retained restart preserves sequence continuity.
Original deadlines and production quotas remain unchanged. This is a component
checkpoint; SQL-specific recovery, sustained load and full SQL-family acceptance
remain open. See the [qualification record](progress.md#cg-17-bounded-stateless-sql-ownership).

## Source intent and target proof

Each call records its source intent before proving the source transaction. It
fixes the target name, candidate incarnation, enrollment identity, operation,
input, child identity, source/target durability and original absolute expiry.
It also fixes the originating physical `GroupHistory` and leader term. A term
number alone cannot fence recovery after movement to another physical group.
Group-local applied metadata, the existing charged target namespace range cache
and an invocation-local verified history cache may supply a locator. None grants
target execution authority or durability proof.
The invocation cache retains one charged entry and does not survive the invocation.
A cached target range may select a live local voter whose exact active applied
manifest contains the same schema/history. Sealed, closed, reclaimed, non-voting
or changed roots supply no hint. These metadata lookups retain no image pins and
never grant destination execution, reads or durability authority.

An unknown name uses its proven candidate and enrollment identity. A concurrent
creator may win; dispatch to that different history requires a new durable source
selection first. Once business dispatch is possible, the target history, input
and command identity cannot change, including when its outcome becomes unknown.
The target checks its current incarnation and independent minimum durability.
Every live lookup, enrollment, proof, retry and dispatch consumes the original
monotonic request deadline.

A pure query after an S3 checkpoint may reuse that exact source only while its
physical archive verification remains live. This is a separate typed capability,
not the clean Quorum watermark or a published-index sample. It binds the complete
archive route and cell version; each read captures real verification custody and
checks current group birth, the continuation fence and the original deadline.

The verification is idle and evictable in both checkpoint and tail banks. A
following S3 operation can reclaim its one-slot workspace; a later source read
then takes the ordinary checkpoint path. Its S3 request/result reservation is
released before dependent I/O. A parked callback can restore the read baseline
only for the same route and exact committed cell version. A newer source image,
private data/schema writes, new checkpoint, cursor or local-state restriction
requires fresh proof. Protected binding completion does not refresh an S3
baseline. Unproven S3 sources, mutations and final parent output retain their
independent proof requirements.

After the source proof, framework-owned enrollment, lookup and child command
I/O may progress while the source SQLite writer stays parked. Before selecting
a competing creator, recording completion or recording a known refusal, the
binding task disables parked polling and waits for the existing SQL owner to
resume its writer. Selection and refusal retain their required source proofs.
Ordinary Storage and application continuations still require a healthy writer;
the I/O scope grants neither SQL access nor additional dispatch authority. The
same owned task, buffer admission, cancellation and original deadlines cover
both phases, without a detached task or another command admission slot.
A call to the parent's own cell commits its target sequence reservation on that
cell while the parent is parked. Reservation and sequence retirement write only
framework rows, so their settlement advances the parked native instance's fence
to the committed image under the same leader. Any other commit to the cell
retires that instance.

A successful call verifies the target receipt's identity, history and durability
before marking its private source intent resolved. The next source effect or final
parent acknowledgement proves that resolution; it needs no separate redundant
checkpoint. Enrollment and business dispatch may both wait on a typed local
overload refusal that proves no admission occurred. Enrollment keeps the durable
source intent, candidate and creation ID; business dispatch keeps its input,
history and command ID. Both consume the original deadline through the existing
parked binding task. A child command can retry the same identity after an
ambiguous result or a transient leadership or availability refusal. The task
keeps its target history, input and minimum durability. It stops retrying at the
parent's original deadline, on fence loss or on abort. An earlier ambiguous
attempt keeps the outcome ambiguous until the original receipt proves it.
A child callback that fails before staging any root checkpoint, such as a
response over the result bound, rolled back every write it made. Its refusal is
known, so the parent receives it without a retry.

The child's fresh source proof can run while the parent and child hold the
ordinary controller and namespace invocation slots. Authenticated binding
source reads have separate controller and namespace dispatcher banks.
Binding-maintenance classes also reserve independent namespace capacity for
target routing. A target route can hold its reservation while asking for a
source proof or waiting for a local system command. The namespace registration
charges both banks. Each fits one maximum-size request, uses the configured
invocation item limit, and otherwise caps bytes at the ordinary retention
limit. Routing and physical execution retain the original deadlines and still
require quorum and SQL admission.
Initializer and application failures retain their existing settlement rules.
See [unfinished invocations](unfinished-invocations.md#dependent-call-retry-by-identity).

Within an admitted enrollment, a refused logical writer or SQL byte reservation
may wait only with the SQL pool's explicit pre-enqueue proof. It retains the
original captured initializer inputs, preview, creation ID, route attempt and
deadline. Each retry acquires fresh leader/applied authority; unchanged fences
still refuse. A received worker error or lost reply supplies no such proof and
cannot re-enter initialization. Waiting uses the existing controller progress
signal and node budgets, with no additional per-cell scheduler.

The archive owner rejects a cut below a waiting command's committed log position
before retained-cut validation or receipt worker admission. When an older held
proof prevents a new allocation, that bound also avoids replaying an ineligible
head. This only defers impossible proof work: current birth/journal ownership,
complete physical coverage and the exact archived receipt still authorize every
S3 response. Lookup and enrollment requests retain their full verification path.
Pending publication intents still reconcile, and held proofs retain the existing
current-plus-retiring allocation bound.

After the current owner has physically verified its head, retirement-only work
may finish with an advisory marker when no output waits, no publication intent
remains and local apply is covered. That result carries no physical proof and
cannot settle a response or advance compaction. Initial registration, restart
and foreground S3 requests retain actual verification; idle groups retain no
additional image pins or replay slots. Duplicate enrollment responses may share
the same still-live verified cut while retaining separate response admission.

## Source-proven KV reads

Calls with effects stay on the journaled protocol above. A stateful source's
eligible KV get and list read the target on the source-proven query route
instead. This narrows the earlier rule that stateful source calls stay journaled
([inline KV reads](remaining-work.md#inline-kv-reads-and-current-priorities)).
The journaled child protected no effect. On an initialized namespace, the
`__kvGet` and `__kvList` commands and their inline callbacks
`__cellar_kv_inline_read` and `__cellar_kv_inline_list` write nothing durable.
Expiry deletes rows only in the alarm sweep, `try_expire` and `__kvSweep`. The
sweep records its cutoff in the same transaction, and the recorded cutoff only
increases.

`call_at` chooses the route before any publication. The call needs a stateful
source, a `__kvGet` or `__kvList` method and an encoded request within the
route's inline input limit. Larger requests keep the published external input.
The read also needs a target locator: the co-located fence hint, the applied
route metadata or this invocation's last verified target. A locator grants no
authority. Without one, discovery and enrollment stay on the command, which also
warms the applied metadata for the next read.

The read uses the binding's existing read path. It charges one subrequest and
keeps the call's authorization, identity check, original deadline and node/group
buffer admission. `schedule_read` proves the source first: it reuses a live
Quorum watermark or S3 verification, or takes one checkpoint. The target runs a
linearizable query, with ReadIndex supplying freshness. The leader is preferred,
and followers serve only as fallbacks. Lists are served by the leader, which also
samples their expiry. An S3-minimum namespace also needs archive coverage of the
selected image. Stale private reads refuse before decoding.

The callback returns its Null eligibility marker for an uninitialized namespace,
an external value or a reply over the result budget. Only that marker enters the
original command. The command keeps the ordinal reserved when the call started,
so child identities keep program order, and it charges no second subrequest.
Every other error keeps its cause: quorum loss, missing archive coverage, refusals
and deadlines are not retried as commands. A journaled put earlier in the same
callback completes before its promise resolves, so the next read observes it.
Revisions and metadata come from the same row and codec as the command's reply.

### TTL monotonicity

A read evaluates expiry at the later of two times: the serving member's wall
clock and the committed sweep cutoff. After a sweep commits a cutoff covering a
key's expiry, no later linearizable read returns the key, whichever voter serves
it and whatever that voter's clock reads. ReadIndex applies the cutoff before the
read, and the cutoff never decreases. Before that commit, absence rests on the
observing member's clock. A leader whose clock has passed the expiry can report
the key absent, and a member whose clock still precedes the expiry can then
return it until the cutoff commits. So can any member after a backward clock
step. Stateless inline reads give the same guarantee, and the journaled command
shares the window across leader changes and clock rewinds.

Case 30 depends only on the committed part. It rewinds every voter only after a
committed witness shows a cutoff covering each expiry. Its rewind window is the
interval in which every voter clock precedes the expiry, so only the committed
cutoff can explain an absent read. All readbacks must finish inside that window,
which lasts 2.5 to 5.5 seconds.

The in-process clock drill checks the same order with get and list on both
source paths. The leader, its clock past the expiry, reads the key absent after
the sweep commits. Every voter is then rewound behind the expiry, and the old
leader still reads the key absent. A former follower trailing the others by
300 ms then takes leadership and serves a stateless and a stateful read. Both
stay absent, and the stateful read appends nothing to the target group. As in
case 30, the voters hold the production 10-second node lease that the step
budget assumes. A voter stepped back by its lease TTL or more cannot renew.

The drill moves leadership because an integration test has no public way to
send this read to a chosen follower. `QueryRouting::Replicas` can pin a member,
but the inline read's request and reply framing is `native_rpc`, which is
`pub(crate)`. A linearizable read leads with the leader. A trusted follower
serves a get when the leader's attempt fails or stalls, so a follower whose
clock lags can serve production reads. The drill's lagging leader is the
equivalent case, because the leader and a follower fallback run the same
member-local check:

1. Stateless and stateful reads both call `query_resource`
   (`crates/cellar/application/consensus/group_client/sql_ingress.rs:781-783`,
   `crates/cellar/application/consensus/group_client/cell_bindings.rs:246`).
   It sends a linearizable query with automatic routing
   (`crates/cellar/application/consensus/group_client/resource_read.rs:247-256`).
2. The candidate plan puts the leader first and keeps trusted followers as
   fallbacks
   (`crates/cellar/durability/raft/cell_groups/controller/query_routes.rs:409-430`).
   Every attempt, primary or fallback, runs `execute_retained` on a local member
   or `execute_remote` to another one (`query_routes.rs:446-467` and
   `query_routes.rs:607-613`).
3. The receiving member admits a remote attempt as a forwarded query
   (`crates/cellar/durability/raft/query_cell_transport.rs:620-648`). A
   forwarded query uses local routing
   (`crates/cellar/durability/raft/cell_groups/dispatch/mod.rs:463-464`), so it
   also ends in `execute_retained` (`query_routes.rs:109` and
   `query_routes.rs:666-693`).
4. `execute_at` takes a linearizable read authority on the serving member
   (`crates/cellar/durability/raft/cell_groups/dispatch/query_execution.rs:283-299`).
   A leader and a follower select the image only after applying the ReadIndex
   barrier (`crates/cellar/durability/raft/cell_groups/owner.rs:778-799`), so
   the image holds every cutoff committed before the read began.
5. The registered callback runs on that image
   (`crates/cellar/durability/raft/host_sql/cell_groups/query.rs:847-861`,
   `crates/cellar/application/consensus/class.rs:2674-2679`). It is `read::query`
   (`crates/cellar/application/consensus/native_services.rs:53-68`), which takes
   the later of the member's clock and the committed cutoff for get and list
   (`crates/cellar/application/kv/read.rs:104` and `read.rs:178`).

Role changes how a member obtains its read authority (`owner.rs:789-799`), not
the image or the callback. The one role check in the path is the list's leader
policy: a follower refuses a list with `NotReady` (`query_execution.rs:244-263`
and `query_execution.rs:335-345`), so a follower fallback serves only gets. The
unit test
`inline_reads_hide_unswept_rows_behind_a_cutoff_ahead_of_the_member_clock`
calls `read::query` directly
(`crates/cellar/application/kv/raft_expiry_tests.rs:298`). Its rows are what a
bounded sweep leaves on disk, and its member clock lags the committed cutoff.
Get and list both hide those rows, so the test covers a follower fallback as
well as the leader. The drill's post-transfer stateless read enters at the
former leader. Once that member has observed the transfer, the read reaches the
lagging leader through step 3.

### Latency

The journaled get waits for four durable steps in series before the parent's
output proof. They are the source's prepared intent and reservation, the target
reservation, the source arm and the child's command receipt. When the source and
target require S3, each step waits for a group archive publication. The passing
`mes1-11` clock run at `9a9ecb2f` completed 133 publications:

| Stage | p50 ms | p90 ms | Max ms |
| --- | ---: | ---: | ---: |
| Drive to captured | 29 | 61 | 173 |
| Captured to uploaded | 33 | 94 | 789 |
| Uploaded to verified | 72 | 201 | 817 |
| Verified to published | 22 | 52 | 704 |
| Drive to published | 160 | 412 | 2,375 |

Four publications in series cost about 0.6 s at p50 and 1.6 s at p90 before any
queueing. In the failed `mes1-10` run, the four steps of one readback took 6.8,
3.8, 5.0 and 5.0 s, 21.6 s in all, against a 1.3 s window. At `7804b155` the
case failed again under other builds: the readback batch took 1,943 ms with
1,600 ms left, 1,530 ms of it in the SDK callback
([record](progress.md#cg-17-p0-kv-clock-rerun--2026-12-08)).

A traced rerun at `7804b155` passed on a loaded host, but its SDK readback after
the rewind used 1,052 ms of the 1,874 ms window. Its four steps took 268, 324,
244 and 215 ms. The two source steps each took one checkpoint, and those waited
174 and 184 ms in `CheckpointPhase::Archiving` for S3 coverage. Across the run,
that wait was 137 ms at p50, 230 ms at p90 and 282 ms at most over 48
checkpoints. Its 132 publications took 116 ms at p50, 179 ms at p90 and 826 ms
at most. The native and Axum paths read the rearmed values in 22 and 21 ms; the
SDK path took 1,307 ms.

A source-proven read waits for at most one source checkpoint, then one target
query and, on S3, the selected image's coverage. Measurements of the read route
itself are pending.

## Sequences and retained obligations

The source has 64 persistent exclusive outgoing lanes. A global lane serial
allocates enrollment identities and guards lane release. Child command sequences
are contiguous separately for each destination history, so switching cells does
not skip a target's next sequence. Destination counters are indexed, capped at
65,536 entries and subject to the normal SQL image budget. New source incarnations
have a separate lane epoch. Retained restart preserves names and counters.
The binding configuration digest changes with these internal semantics; old
prototype namespaces refuse schema admission rather than interpreting the old
counter layout or the earlier intent body without its physical origin. The
committed effect summary now includes binding due time; all classes use a new
schema digest seed. Use fresh compatible namespaces and matching voter binaries
for this internal hard cutover, including classes without bindings.
Cellar-owned format markers remain at 1.

`cells::CallError` preserves the actual child identity, selected history when
known, original cause and ambiguity. Cancellation after admission may leave owned
work running; cancellation does not prove non-commit. A known target refusal is
reported as known only after the source proves that refusal. Non-admission has
not consumed the target sequence, so its intent and busy lane remain reserved.
Unknown outcomes likewise retain their exact identity and lane. The recovery
owner must reconcile or seal these sequences before releasing them; it must never
replay known-refused business input.

Completed calls release lanes and retain sequence counters; parent completion
removes only resolved intents. Business-state erasure preserves protocol counters,
names and receipts and refuses unresolved calls. Authenticated manifest summaries
count unresolved calls and prevent hibernation while obligations remain. Node/group
SQL admission charges retained call/reply buffers through response handoff.

## Private target sequence retirement

A declared binding class has a private `__sys_raft_binding_seal` contract, absent
from public operation discovery and ordinary command admission. The node's
maintenance client invokes it through the existing command owner. It validates
the exact registered target operation, input digest, child identity, retry horizon
and minimum durability. The current cell incarnation and ordinary Raft admission
still apply. Maintenance may use its own deadline after the original business
expiry; it never dispatches the business input.

The SQL worker refuses sealing while a same-cell RPC continuation remains live
or parked, including a writer-free parked frame. An unresolved producer retains
its existing cell writer admission. An unused contiguous sequence is recorded as
an unfinished receipt with no business result. A later ordinary retry therefore
remains typed unknown and cannot execute the callback; the next sequence can be
admitted. An existing complete or partial receipt is preserved. An expired-through
floor reports consumption without claiming a retained input/result proof.

The seal and maintenance receipt share one transaction and publication. Admission
reserves both receipt rows and both client slots when needed; outer failure rolls
back the seal. An S3 child minimum requires S3 maintenance acknowledgement. Target
retirement does not itself release the source lane or establish a parent result.

## Autonomous claim, retirement and settlement

The shared node effect owner now discovers binding deadlines through the
committed manifest index. Discovery reads bounded identity/digest metadata and
never allocates the stored business arguments. Binding classes require this
owner even when the application has not enabled optional alarm/outbox work;
startup validates its bounds against the host execution limits. There is no
per-cell task, timer or idle SQLite scan.

After the original request deadline, a private source command claims the exact
intent while the SQL worker excludes every same-cell live or parked callback.
The executor supplies the current physical group and leader term. Logical source
incarnation and original source minimum must match; terms are compared only
within the same physical history. The committed claim is proven at the source
minimum before target maintenance begins. A claimed intent rejects late ordinary
selection or completion.

Recovery may finish the exact originally authorized enrollment, with independent
maintenance admission. It never invents a new candidate or dispatches expired
business input. An unselected losing candidate can release only its provisional
sequence after a different creation wins the name. Selected/retired histories
never redirect unknown business work to another incarnation.

Target retirement uses a separate authenticated command purpose on the existing
transport. Namespace/process command grants, revocation, current route, birth,
schema and incarnation still apply. The target allocates its own private system
sequence; its response binds the immutable retirement request and proves the
original target minimum. Source and target response admission are released before
loopback work needs the same SQL/archive slot.

A target reservation takes the next sequence of the same private system client
that the target cell's own effect commands use. One of those commands, such as a
claim for the target's own finished callback, can commit that sequence first.
Identity inspection then refuses the reservation at stage, before any proposal.
When a fresh allocator read is past the refused sequence, the target takes a new
turn, repeats the source proof and reservation observation, and allocates again
within the original deadline. Any other conflict keeps its typed refusal.

A final source command settles only the claimed metadata digest and exact lane
serial at the original source minimum. It releases that lane, discards the
expired business argument bytes and retains bounded confirmation metadata.
The parent stays ambiguous until its separate invocation owner proves that
all journaled children have settled and records `CommandFailure::Interrupted`.
A self-call rereads the private system allocator
before settlement. The allocator reads only its fixed-size counter through the
existing SQL query owner, under a linearizable barrier and exact route/history.
It takes no command-byte reservation and decodes no pending effect payloads.
Transient read contention retries within the original maintenance deadline;
it does not publish another source claim or retry business input. SQL response
admission releases before the maintenance command. Retirement and allocator
errors retain their typed causes in the reconciliation log.

Orphaned resolved intents are removed without releasing a
lane that a newer call has reused. Every failed turn rediscovers committed state;
it never resumes an arbitrary Rust callback. The retained-restart binding gate
passes all eight native/RustFS configurations at `25d81992`; see the
[current checkpoint](progress.md#cg-17-binding-deadlines-and-archive-tails).
Full primitive-family and combined recovery qualification remain open.

## Settlement output confirmation

Quorum commitment of private settlement can precede its S3 acknowledgement.
The settled row therefore enters confirmation-only phase 5, retaining the exact
maintenance command, retry horizon, effective minimum and settlement input
identity. This phase cannot enroll a target, invoke a business callback or create
another claim. Its lane is already logically settled, as for a completed ordinary
child; business-state erasure may proceed. Manifest summaries still count the
remaining physical confirmation work, so it cannot silently become idle or park.

The shared scheduler rediscovers the row after a lost response or retained
restart. One receipt-only read per ordinary bounded turn must prove that exact
command at its original effective Quorum/S3 minimum. Absence, expired floors,
wrong identity, weaker proof or changed authority cannot confirm it. The receipt
lookup is private; ordinary command discovery and public receipt APIs continue
to refuse system contracts. Other groups retain their scheduling opportunity;
there is no long retry loop or per-cell background task.

The row pins its exact maintenance receipt against pruning until confirmation.
After actual proof, private confirmation GC removes only that row and never
releases a lane reused by a later call. Dropping the proof releases response
admission before GC needs the same SQL/archive capacity. Confirmation preserves
normal namespace minima, original business ambiguity and stop/term/route fences.
The historical settlement counter records observed proof, including when a later
physical-GC response is lost; it grants no serving authority.

This is an internal hard cutover: the source binding schema and compiled private
contract now include confirmation ownership. Matching binaries and fresh
compatible namespaces are required. Markers remain 1, without legacy readers,
automatic migration or deletion of older data. See [current progress](progress.md)
for executed qualification. At `5b3cd177e`, all eleven fixed RustFS settlement
functions and 34 image/minimum/fault configurations pass on Linux/ext4, including
native/Axum original-budget completion and live/retained interrupted Ack. The
three voters share one three-CPU/four-GiB container; independent-voter faults,
load and complete primitive families remain separate gates. Earlier macOS
parent-deadline and activation failures remain recorded; CG-17 stays open.

## SQL writer and maintenance progress

A logical SQL writer release can happen without a Raft apply. The node-wide
SQL owner publishes that release after dropping its admission mutex. A waiting
foreground command or enrollment subscribes before checking authority and may
wait only after explicit refusal before enqueue. It retains its original
identity, captured inputs, deadline and physical reservations and reacquires
current authority; an entered initializer or unknown producer is not retried.

Private binding claim, settlement and sequence-seal commands yield on a proven
pre-enqueue writer refusal. The durable maintenance owner rereads committed
state on a later turn; it cannot replay an expired business callback or declare
an unknown result failed. No per-idle-cell watcher or task is introduced.

## Archive publication scheduling

Managed archive registration uses `CellGroupArchivePublisher::GroupLeader`.
New upload allocations prefer the local Raft leader; follower registrations
acquire and independently verify advancing published prefixes. A role sample
schedules work and grants no serving, quorum or archive authority. Journaled
reservations/publications reconcile after role loss. Explicitly selected
single-replica publishers use `LocalReplica`, including the Docker qualification
service. Every leader-eligible managed voter needs an archive configuration.

Managed registrations use a 100 ms minimum archive retry/coalescing interval,
validated within 10–60,000 ms and driven by the existing controller timer. The
first newly waiting S3 proof initiates one immediate attempt; subsequent waiters
share its work and bounded schedule. Requests keep their original deadlines.
This scheduling interval is not a disaster-recovery RPO or response-time promise.
Quorum acknowledgements remain independent of asynchronous archival.

Payload storage failures, admission contention, deadlines and uncertain CAS
confirmation keep the existing journaled publication retryable. Retrying
preserves full dependency verification before coverage can authorize publication
or output, including the existing rules for reusing a live verified prefix.
Missing, corrupt, retired or wrongly scoped payloads stop the archive lane and
remain visible in its status. Background recovery preserves the foreground
request's original deadline, identity and output-proof requirements.

Followers may acquire an older published prefix while later local entries are
unarchived. Its route, complete physical closure and local term/index match must
verify before it can advance the historical reclamation frontier. It cannot
prove a newer command result. S3 output still checks the exact archived receipt
and current birth; local compaction still requires its own admitted checkpoint.

After selecting a verified publication, the owner durably journals its new head
and previous-hold retirement debt before settling output proofs. Remote release
of the previous hold runs as maintenance; it cannot delay an already covered
response. Another allocation still requires that retirement, preserving the
current-plus-retiring bound across cancellation, shutdown and retained restart.
One node-wide proof batch can reuse an actually live admitted verification while
publication waits on remote cleanup. The existing weak verification index retains
no idle image; receipt identity, the journal hold and current birth still verify.
Each batch holds at most 32 requests under their original S3 admission and
deadlines, without allocating another physical verification. An uncovered output
requires a newer cut; transient busy reads use the existing shared retry timer.
Group retirement closes proof admission on the controller before joining async
attempts and escaped physical work.
The one temporary completed verification drops after cleanup before a new cut
needs physical verification, preserving the original pool bounds.
Shutdown also attempts the joined publication's unretained predecessor cleanup
before closing the verifier. A live output keeps its hold journaled; a failed
cleanup remains durable and visible in archive status for retained restart.
At `d1f8535f`, the held-retirement regression passes in both native and real
RustFS image forms. Ordinary bindings and interrupted recovery each pass 8/8
backend/image/durability configurations under the original request budgets.
Full primitive-family and combined lifecycle qualification remain open; see the
[checkpoint](progress.md#cg-17-s3-proof-scheduling-and-joined-retirement).

## Remaining qualification and delivery

See the [current binding/SQL/KV and archive checkpoint](progress.md#cg-17-binding-deadlines-and-archive-tails) for exact executed results and retained failures. Full target-S3, interruption, lifecycle and combined recovery gates remain required.


At `4d6f7d2f`, the real TLS competing-creator test passes matching creation,
conflicting incarnation and original-deadline scenarios in both image modes.
Eight existing enrollment safety tests and the six selected native primitive/
archive guards pass. Live named bindings pass **7/8 native/RustFS
configurations**; materialized S3 still misses its five-second parent deadline
after both child calls return. Interrupted recovery and sequence sealing pass
**8/8**. Real RustFS enrollment proof and deadline/cancellation guards pass six
scenarios. The current Queue deadline remains failed. Preserve these limits;
see the [current results](progress.md#cg-17-bounded-competing-enrollment).

At runtime `9f6a5d08`, named bindings and interrupted recovery/sequence sealing
each pass all eight native/RustFS image/source-durability configurations under
the original budgets. The canonical real-RustFS SQL SDK/operator/CLI paths pass
four image/ingress configurations and eight interrupted success/error recovery
configurations. Canonical RustFS KV passes four image/ingress configurations
with the same frozen runtime/CLI; qualification-only `1bda606a` captures diagnostics
without weakening the strict exact-case verifier. See the
[earlier results](progress.md#cg-17-archive-proofs-and-public-sql-and-kv).

The focused public regression exercises ordinary named calls, repeated calls,
multiple destinations, owned structured values, recursive self-calls with live
SQL cursors, transaction refusal, cancellation, exact receipt replay and retained
RF3 restart. It uses both image forms and source Quorum/S3 requests against a target
whose minimum is Quorum. It does not qualify a target namespace with an S3 minimum,
cross-class namespace selection or concurrent creation.

Autonomous reconciliation and sequence sealing have scoped retained-restart
qualification; independent process-loss, deadline/refusal exhaustion, capacity,
leader-loss and movement/wake/disaster qualification remain required. SQL/KV
adapters pass the scoped public paths above, with remaining lifecycle gates.
Committed due work and the remaining public/provider primitive adapters are
unfinished deliveries. Do not claim the full
HTTP/RPC primitive-family case from a focused binding pass.

The earlier per-configuration report at `9e02f3f6` passes Quorum source requests
in both image forms on native storage and real RustFS. S3 source requests fail
in both forms under the original five-second deadlines. The target namespace
minimum in these cases is Quorum. The combined binding case remains failed;
these results do not establish complete HTTP/RPC-family support.

The later native checkpoint at `5323c59e` passes the extents Quorum configuration
but fails materialized Quorum and both S3 configurations at the first parent
command deadline. Five private sequence-retirement unit tests pass. Strict
all-target Clippy passes at the subsequent handler-only refactor `2f168bb4`.
No new real RustFS run or complete family case is accepted. See the
[current checkpoint](progress.md#cg-17-private-target-sequence-retirement-checkpoint).


At `bb02bae5`, 34 owning component selections pass. Interrupted restart passes
only native materialized Quorum; every real RustFS restart configuration fails.
The S3 retained image proves claim and target sealing but no source settlement.
Ordinary bindings pass only RustFS extents Quorum in the same cohort. Preserve
all original deadlines and shutdown assertions. A fixed-size system allocator
read and a safe joined shutdown proof are the next recovery priorities, followed
by the ordinary binding deadline gate and SQL/KV delivery. No full family is
accepted by these component results.

At `90e19b34`, fixed allocator reads and joined closure observation pass all
eight native/RustFS interrupted-binding configurations, 36 component tests and
four managed shutdown/restart regressions. The drill preserves unknown parent
outcomes, releases source obligations autonomously, avoids duplicate target
mutation and advances beyond the sealed child sequence. Ordinary bindings pass
6/8 configurations; native extents S3 and RustFS materialized S3 still miss the
first Relay deadline. The five-second budgets, quotas and strict closure
assertions are unchanged. Full family and lifecycle acceptance remains open.
See the [current checkpoint](progress.md#cg-17-binding-liveness-and-joined-closure)
and [next priorities](handoff.md#immediate-feature-priorities).

At `2aca4c6b`, the archive owner hands one live verification to unexamined proof
requests from the preceding background turn. The existing node-wide admission
remains charged; exact birth/journal and receipt checks still run. The handoff
releases before another group, uncovered successor, idle queue, retirement or
shutdown can need that workspace. It introduces no per-group idle cache.
The regression passes in both image forms on native storage and real RustFS.
Interrupted recovery remains 8/8; ordinary bindings pass 5/8, with three S3-source
deadline failures still open. All Quorum-source controls pass. These results do
not accept a full primitive family or establish a workload speedup. See the
[current checkpoint](progress.md#cg-17-live-archive-proof-handoff).


## Grouped SQL qualification checkpoint

At `b82970a5`, the public SQL drill passes in both image forms on native storage
and real RustFS, including different caller/database leaders, explicit process
grants, intended SQL errors, atomic rollback, retained restart, duplicate replay
and quorum refusal. Native conformance and the source/target Fleet refusal test
pass. This does not complete the SQL/KV family: direct stateless ingress and the
combined SQL recovery/scenario matrix remain required. See the
[current results](progress.md#cg-17-grouped-sql-bindings-and-durable-rpc-errors).
