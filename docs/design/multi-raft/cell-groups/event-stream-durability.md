<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# EventStream on shared groups

Purpose: Define the source journal, callback ownership and remaining public EventStream adapters.

This is part of CG17-04 through CG17-08. The
[public EventStream adapter](event-stream-durable-work.md) connects these source
primitives to authenticated target RPC, resource ownership and subscriptions.
The source implementation alone does not establish end-to-end qualification;
the [progress record](progress.md#cg-17-eventstream-publishing-subscriptions-and-outbox)
tracks that adapter's executed checks.

## Source state and identity

Business changes, event bytes, sequence allocation and delivery discovery share
one SQLite transaction. A source command proves a recoverable obligation at its
Quorum/S3 minimum; destination acceptance and consumer processing have separate
proofs. Savepoints retain the command's SQL authorizer.

The source owner binds cluster, namespace and logical cell, excluding physical
group and incarnation. A separate domain-separated digest binds that owner and
cell incarnation to a 128-bit event producer incarnation. Caller-chosen equal
incarnation bytes in different namespaces cannot borrow an event identity.
History comes from the executing command, not application arguments. The private
SQLite scope alias never enters an event envelope.

Each lane persists its producer incarnation. Fresh-history recovery retains old
event bytes, IDs, sequences and pending seals; new writes use a new lane.
Retained restart and group movement preserve lanes. A foreign owner refuses
before changing source metadata. Capacity/SQL failures roll back identity changes
with the business operation.

Outbox pages bind pagination to the current producer incarnation but retain each
lane's original incarnation in its revision. Retrying an old pending lane uses
that exact revision; seal dispatch also selects the lane's incarnation. An old
cursor cannot cross a producer incarnation. Required source-owner and per-lane
columns retain marker 1 and refuse earlier development layouts before mutation;
there is no legacy reader, identity reset or automatic migration.

The public emission adapter derives the source history and destination wire
capacity from its executing RPC capability. The private journal receives that
capacity explicitly and checks the complete encoded event request, including
host provenance and binding metadata. A capacity refusal rolls back tentative
source, lane, sequence and work changes. Synchronous journal operations do not
acquire an asynchronous dispatch capability.

## Shared durable work

`__sys_work` retains the ordinary installation generation and deadline. Its
`__sys_raft_native_work` row projects discovery into the manifest and carries the
callback generation, attempt and claimed lease. Both change in one transaction.
An old completion cannot remove replacement work at the same deadline;
generation overflow refuses without partial discovery changes.

Outbox, stream-maintenance and resource-reconciliation use the bounded shared
callback owner. The exact claim commits at the required durability before
callback dispatch. Completion matches that claimed lease, and rescheduled work
survives it. Retained state supplies discovery without client requests or a task
per idle cell.

Publication permissions use a host-installed immutable script/binding/readiness
view, retaining no provider, application or node execution owner. Arguments do
not install bindings. Shared contexts refuse the Fleet event RPC path until the
shared adapter exists; pending source obligations remain recoverable.

## Private destination admission candidate

The destination candidate carries a typed Event/Name/Catalog authority, method
and canonical native request in the retained command input. Its private `CEVT`
frame keeps marker 1 and cannot decode as ordinary RPC. Normal command discovery
and validation cannot select its operation. Transport uses a separate
authenticated `EventCommand` purpose and body marker, retaining the independent
namespace write grant, current boot/membership fences and exact route binding.
Application bytes cannot select Event admission. Maintenance keeps its separate
derived-client identity check and local ownership.

Source calls reuse the binding intent, original child identity/deadline,
checkpoint proof and independently configured target minimum. Interrupted source
recovery can retire the original private child sequence without invoking business
work. The receiver validates the global resource scope and canonical name before
receipt lookup, then installs authority only in that invocation's context. The
existing receiver still checks its current resource grants. Long polling proves
and releases its root before waiting so another append can enter.

Stream and catalog service definitions are independent of producer aliases and
variables. Private routing requires one admitted global service namespace per
class and cluster; missing or conflicting owners refuse. This does not provision
resource definitions or activate application bindings.

The candidate requires its own compilation, owning tests and RF3/public-path
qualification. It does not establish public EventStream support.

## Remaining public adapters

Use a private authenticated query-route purpose, following binding retirement.
Its origin, target, purpose and body must be covered by existing transport
authentication and independent namespace write grants. Normal command/RPC input
cannot select it or supply trusted event authority. Preserve boot/membership
fences and the receiver's current stream grants.

Retain the host-minted authority and canonical RPC in the request fingerprint.
Populate `Context.event_authority` only from private admission; validate the
reserved global stream/catalog scope and canonical resource name. Public command
discovery and validation cannot expose private EventStream operations. Keep
source child IDs, original deadlines, intents, uncertainty and independent target
proofs. Existing maintenance retains its derived system-client checks; do not
relax the generic system-command check. Local and remote event requests require
the same private admission and receipt binding.

Normal deployment definitions must register unambiguous resource-owned stream
and catalog namespaces; a producer binding does not own a foreign resource.
Provisioning/reconciliation must reach destination Quorum/S3 proof before catalog
configuration becomes active. Named bindings need actual catalog resolution and
generation-local readiness; handles cannot silently retarget recreated resources.

The public activation path reuses the same configuration/status and catalog/
stream resolution protocol for Fleet and shared-group targets. Configuration
mutations retain a nonce-bearing private command and the bounded ingress/receipt
owner. Shared-group `__catalogStatus`, `__catalogResolveName`, `__catalogResolve`
and `__streamResolve` use private linearizable queries over pinned immutable
images. They do not construct a mutable factory, enroll a cell, allocate a command
sequence or append an empty mutation. Their separate authenticated transport
purpose retains the existing namespace write grant and boot/membership fences;
public queries and generic maintenance cannot select this admission. Reads check
the current stored resource grants and exact host-captured authority. Clock,
lease and configuration mutations stay on the command path.

An S3-minimum metadata read additionally waits for independently recovered
complete coverage of its selected logical history/version. An older cut cannot
prove it; a different incarnation or equal-version witness mismatch refuses.
The coverage hold and admission survive response buffering and physical reply
ownership. Discovery, the strong read, archive proof and output all retain the
original activation deadline. This query candidate requires its own runtime
qualification; the earlier command-path passes do not qualify it.

Activation pins both generation and shared-cell factory
bindings after proof. Superseded activation completions cannot reopen or cancel a
newer source latch; an already pinned generation cannot adopt a recreated ID.

The compiled definitions also contribute to the reserved broker and catalog
initializer digests. Replacing a retired resource's ID changes that namespace
contract at startup. Same-name recreation over a retained catalog still needs a
compatible provisioning transition that keeps its retired-resource receipts and
preserves the previous generation's pin. Within the catalog, compiled
provisioning and explicit configuration share the live-name and history caps.
An incarnation keeps its name through terminal cleanup. A configuration by
exact ID continues to address its original catalog row, including after the
name resolves to an active replacement. Name resolution adopts a replacement
only after its catalog state becomes active.

Embedded shared-event nodes return a control-capable handle with public ingress
closed. After installing Raft and provisioning the declared stream/catalog groups,
the owner calls `Node::activate_event_resources`. The daemon activates after its
Raft startup hook. A directly embedded `RaftCells` owner can activate a captured
generation with `activate_event_generation`. Event services require explicit
scheduler, command/result and source image capacity; a SQL-only profile refuses
instead of receiving larger limits. This candidate still requires its public RF3
and RustFS qualification; these API paths are not family acceptance evidence.

The first activation runs under the node's operation deadline. If it fails or
the deadline elapses, `Node::activate_event_resources` returns that error and
the generation's readiness latch records it. The node's run loop waits on that
latch, so the error ends the loop. Ending the loop closes the node's registered
Raft host, so the node stops voting in every group it hosts, not only the event
groups. Public ingress never opens: the loop accepts public connections and
external ingress only after activation succeeds. The embedded node then shuts
down its execution domain, and a later call fails with `node is closing`.
Dropping the call before it returns has the same effect; the latch then
records `event resource activation cancelled`. The daemon runs the same
activation inside its run loop, so the same failure closes its Raft host and
the daemon exits with the error. A failed reload leaves the node on its current
generation. Activating an already active generation again, or calling
`RaftCells::activate_event_generation`, returns the error without ending a run
loop; that generation's event bindings refuse with `Unavailable` until an
activation succeeds. [Node run loop](../../../../crates/cellar/node/driver.rs),
[activation](../../../../crates/cellar/node/event_resources.rs)

Reuse existing stream, subscription and catalog state machines. Qualify
publication/read, lease fetch, inbox/sync/ack, retry/extend, configuration,
retirement and operators. Long polling releases the writer between proven roots.
Test interruption, leader replacement, retention, clocks, movement/wake, archive
outage and fenced fresh-incarnation recovery with original event/receipt IDs.
External effects still require receiver idempotency or reconciliation.

The expanded retention drill checks that coordinated retirement refuses while a
required subscription is behind, then retires the whole resource with explicit
data-loss acknowledgment. It carries cleanup through broker leadership transfer
and replays the exact terminal receipt through a replacement catalog leader.
The retired resource refuses its prior cursor, acknowledgment and a new
configuration revision for its closed ID. The earlier
subscription recreation checks still run in the same fixture. The expanded
native and RustFS results are pending.

The [remaining priorities](remaining-work.md#primitive-delivery-priority) retain
all primitive and CG-13/15/16 gates. This source checkpoint accepts no complete
family or hard cutover.
