<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Node Raft effects

Published dependencies retain the Cellar adaptations through `cellar-raft`,
`cellar-raft-engine` at version `0.2.0` and `cellar-raft-proto` at version
`0.1.1`. Their Rust library names are `raft`, `raft_proto` and `raft_engine`.
The original upstream versions and modifications are recorded in
`vendor/*/UPSTREAM.json`.

This component owns the log engine and the raft-rs adapter. Business activation,
command output, query publication and archive proof belong to the actor and
`cellar-logic`; `GroupStatus::protocol_ready` is only a protocol observation.
Native command/query serving, committed archives and replica recovery are
implemented. An opt-in controller repairs committed membership and balances
eligible leaders. Immutable Blob bytes have an explicit bounded adapter;
committed alarms and receipt-checked outbox delivery share an owned scheduler.
Combined business-feature qualification and later operating/release work remain
under implementation.
The [technical design](../../../../docs/design/multi-raft/technical-design.md) defines
the complete contract.

The replacement [cell-group design](../../../../docs/design/multi-raft/cell-groups/design.md)
is under implementation. `verification::cell_groups::CellGroupOwner` now owns one
real RawNode for a physical group history and consumes a verified complete root
plus a revalidated initial-member bootstrap permit. It emits persistence,
transport and ordered application effects; it performs no SQLite I/O or
per-cell task creation. Ordinary Ready append messages may overlap local disk
sync once the bounded node log worker owns the exact persistence ticket. This
requires an append-only message batch, no snapshot, and already durable term and
vote. An atomic ticket notice wakes the existing node loop, which schedules only
eligible histories from that batch on its fair runnable queue. Waiting groups
sleep once their append output drains. This grants no durability proof or extra
admission. Persistence-dependent responses, read states and selected
group-root publication still wait for the exact synced completion. Commit-only
metadata for retained leader preparations and bounded, validated ordinary cell
mutations on followers can join the exact applied-root sync. The log append is
already durable; the live, engine-bound apply ticket supplies preparation only.
Joined commit metadata and the selected root become visible after that fence.
A deferred commit can also join an intervening ordinary persistence write;
local checkpoint publication preserves its preceding durable cut. An ordinary
cell-group mutation may serve from its applied root before the engine persists
that root: the log entry is already durable and committed, and replay from the
durable root reproduces it. The durable root follows within a bounded number of
entries, on an idle tick, before any barrier entry, or inside a later
election-stable log write. Live apply and the leader's cell-group preview defer
their extent and manifest-pack file and directory syncs. Every root that live
apply returns carries the barriers that cover them. The runtime settles them
on a per-group blocking task before the root's engine write joins a batch, and
a failed settle fails the group, so no durable root names a file a crash can
lose. Checkpoints, archive, control proposals, park and
transfer still require the durable root. Term/vote changes, enrollment,
configuration and topology work keep their separate persistence gates.
See [lazy apply durability](../../../../docs/design/multi-raft/cell-groups/lazy-apply-durability.md).
The exclusive ownership lease remains with queued engine work after cancellation,
so a replacement owner cannot start while that write is still in flight.

Application completions bind the owner instance, exact entry, preceding root,
engine and manifest store. A slow cell holds the contiguous apply prefix while
other entries commit. Bounded backlog applies transport/proposal backpressure;
already collected Ready/LightReady batches retain room for their largest entry.
ReadIndex output is a barrier only: serving still requires current authority and
a coherent cell image after application through that index. The adapter currently
refuses snapshot/configuration/topology administration until those complete-group
protocols are connected. `CellGroupRuntime` now multiplexes physical group owners
on one execution-domain worker per node. It reuses the bounded mailbox, byte/item
admission, joined terminal result and existing persistence engine. Attachment
reserves ordinary node admission before catalog revalidation or RawNode construction. A fair active
queue collects writes across histories into one engine batch; queued and in-flight
work stay charged. Peer-frame admission retains its node/group reservations until
execution or discard and grants no Raft acknowledgement. Completion requests have
reserved capacity independent from ordinary traffic. Physical settlement can
progress under full event admission, releasing the apply reservation before its
Applied event is admitted. Shutdown stops admission, joins the submitted batch,
then fences the engine before releasing exclusive runtime ownership.

`CellPrivateExecutor` now stages a cell-addressed mutation from an exact pinned
cell base, with materialized or extent-backed SQLite images. It reuses the existing
receipt admission, maintenance and atomic business/receipt transaction. The actual
leader issues `CellExecutionAuthority`; another cell may advance while this base
remains selected. Losing leadership or dropping the owner revokes the observation.
A callback must recheck it after capture, and settlement requires a fresh authority,
the exact committed entry and that cell's expected image/version. A receipt retry
reads the selected immutable cell image and does not invoke the callback again.
The synchronous executor must run on an owning blocking worker. It currently
reopens after settlement. Receipt proof alone does not provide S3 coverage.

`CellGroupSqlPool` now sends cell-history requests through the existing fixed
`host_sql::Pool` workers and fair request queue. A stable cell key chooses its
worker; the node does not create a thread or task for each enrolled cell. One
admission lease covers queued SQL, the physical callback and its unresolved
proposal even when the waiting caller is cancelled. Node/group byte and item
reservations cover capture and retained outputs. Finished capture refunds its
transient buffer budget while prepared/receipt responses retain their payload
charge, including clones. Extent workspace creation and final cleanup run on the
admitted blocking worker. An exclusive engine lease prevents a second node SQL
pool until workers, the handle and retained outputs release their ownership. A lost stage response can recover the same prepared proposal without
another callback. Admission checks the authority's exact engine owner.

Each worker has one reserved progress slot, independent of its ordinary queue.
Submission marking is idempotent for the retained proposal. Exact-entry settlement
requires the committed receipt; group progress cannot release another cell's lease. Pool close stops admission and its domain cleanup owner joins every
physical callback/worker even if a close waiter is cancelled. Closing a writer or
pool does not establish a failed submitted outcome or authorize replay; the host
must reconcile pending commands against committed state before admitting again.

`CellReconciliationAuthority` selects a verified cell pin from the durable
current-term applied group root, including on followers. It grants no write or
strong-read authority. The pool can reconcile its exact pending proposal against
the original command identity in that image even after a later cell mutation;
this lookup does not require retaining the original Raft entry. It validates
identity, sequence floors and result allocation bounds without admitting a new
client or receipt; a full identity table cannot obscure absence. New commands
still enforce both client and retained-receipt ceilings. A matching receipt
settles the command. Absence can release the producer only after a strictly newer
term's applied barrier excludes its old proposal. Replicated expiry/conflict
refusals remain distinct from a known uncommitted outcome. Foreign engines,
changed routes/histories, stale cell pins and same-term absence refuse without
releasing the producer. Missing producers return uncertainty after a lost response.
Reconciliation uses the reserved worker progress slot and closes the disposable
writer before releasing cell admission; retained receipt outputs keep their byte
reservation. A retry still needs fresh leader authority and receipt admission.
Actual snapshot/compaction integration and production retry dispatch remain pending.

Enrollment now uses `CellEnrollmentAuthority`, issued by the actual leader after
its current-term committed prefix is applied. `initialize` runs one SQLite
initializer on the existing SQL workers, captures the full initial LTX image and
proposes a cell-addressed enrollment. Followers apply those bytes without running
the initializer. Admission keys the logical cluster/namespace/cell name, so another
incarnation cannot bypass an in-flight producer. Ordinary commands use the same
name reservation. Queued and running initialization retain it through cancellation.

Prepared SQL output carries its original leader term and engine/group identity.
Use `CellSqlPrepared::submit` (or `CellGroupRuntime::submit` for standalone
verification producers). The actual RawNode owner checks those bindings before
new admission. Acceptance is remembered by that exact preparation, so a lost
response can return its original position even after apply; it never proves a
commit or S3 coverage. The first valid prepared submission irreversibly disables
byte-only `propose`/`propose_at_term` for that owner, including raw requests already
queued behind it. This prevents delayed byte-only retries bypassing a seal.

Only a definitive owner capacity refusal seals the preparation as rejected.
Generic queue overload, stale authority and missing responses grant no such
proof. Every clone shares the seal and can recover it through `rejection()`, even
if the original rejection response was lost. Returning capacity cannot unseal
old output. The pool's `reject` progress operation matches the exact preparation,
closes its private writer, then releases logical-name admission. It rejects
foreign engines and proofs for another preparation, including fresh retries with
the same proposal ID. Retained prepared outputs, queued submissions and rejection
proofs keep their SQL byte reservations through cancellation and delivery.

The owner retains a bounded acceptance record for each pending logical cell name.
An exact proposal retry returns its original position and digest; different bytes
under that pending identity refuse. Independent proposals for the same pending
name wait. `max_cells_per_group` counts applied cells plus accepted creations
before append, so concurrent enrollments cannot overfill the manifest. Existing
cells still accept mutations at capacity. Mutation admission checks its exact
base against the selected cell version before entering Raft.

Acceptance records retain a separate node-wide budget of `max_requests` items and
`max_request_bytes`, charging 4 KiB per record without retaining LTX payloads or
image pins. This budget cannot block Ready or completion work. Records release
only after exact durable apply, role/term loss, terminal failure, or owner destruction. A new leader
cannot admit until its applied current-term barrier covers inherited entries.
Without retained acceptance for that preparation, stale mutation bases and
existing enrollments return `StaleCompletion`: callers must resolve the original
receipt or creation record.
That refusal does not establish that the prior attempt failed.

A committed creation retry returns the immutable enrollment record without opening
SQLite or rerunning the callback, even after later cell mutations. An enrollment
state selected from a durable current-term applied root also permits resolution
on a follower: an exact creation record proves commitment; absence/conflict can
retire an older producer only after a strictly newer applied term. Resolution
closes the writer before releasing name admission, while retained responses keep
their byte charge. Unknown producers remain uncertain. Pool shutdown joins an
entered initializer even if its waiter and close waiter were both cancelled.
As with commands, shutdown is not proof that a submitted enrollment failed.

`CellGroupRuntime::read_authority` now selects one coherent cell image for an
invocation under an absolute execution-domain deadline. Linearizable selection
uses a fresh nonce/counter-correlated ReadIndex, current leader term and contiguous
applied group prefix. A committed update to B can delay a read of unchanged A,
but cannot change A's version. Raw read requests and forwarded read messages
cannot use the internal context namespace. The returned authority is consumed by
one query and rejects a changed route, lost leader term, foreign engine or expired
deadline. It is not a reusable leadership lease. Each selected leaf retains its complete
commit witness independently of the Raft entry cache. Immutable-query results
expose `observation()` for the exact version and witness; cell receipt results
expose the corresponding selected-version observation, which can cover an older
command receipt. A later mutation of another cell cannot change that observation.
Registered dispatch must still authenticate contracts and issue tokens only from
these authoritative results; manifest observation data alone is not authority.

Stale explicitly selects a local committed image, including on followers. AtLeast
compares logical cell history/sequence/image, not group log positions; the
production dispatcher must authenticate the token and schema/transfer lineage.
Neither path needs a new quorum. Future versions wait under the same original
deadline, while wrong histories or inconsistent equal-sequence images refuse.

Waiting reads and returned pins use a separate node budget of `max_pending_reads`
items and `max_read_pin_bytes` bytes; each group admits at most
`(max_pending_reads / 8).clamp(1, 32)` items under the same byte ceiling. Selecting
an image extends the reservation to its logical bytes plus metadata, refusing
before delivery if the ceiling is exceeded. This is a conservative pin-retention
bound, not a claim that every image byte is resident. The pin-byte limit defaults
to 64 MiB and can cover the native image-size envelope independently of transport
limits; configure it for the largest admitted images and concurrent reads.
Reads release ordinary peer
queue slots before waiting for quorum/apply. Cancellation, deadlines and shutdown
retire pending waiters; returned pins keep their reservations until consumed or
dropped.

`CellGroupSqlPool::query` consumes that authority on the existing fixed workers.
It opens the immutable materialized/extent view without a private workspace or
schema initialization. Queries may read committed state while a private writer
is unresolved. They retain the read-only SQL authorizer, bounded output admission,
worker-owned pins and original deadline. SQLite's progress hook checks domain
expiry, waiter cancellation and shutdown; arbitrary callback work remains owned
and must finish before shutdown joins. Callback panics are contained. Result
accessors borrow bytes so their output reservation cannot be detached.

Registered SDK creation/command/query dispatch, catalog routing integration and
the production hard cutover remain required; the existing host still uses its
prior single-cell owner. The new pool's callback entry point remains a verification
boundary. Transport authentication and actual image preparation are also caller
responsibilities at that boundary. See the
[implementation status](../../../../docs/design/multi-raft/cell-groups/progress.md)
for the exact qualification boundary.

Managed empty hosts expose `RaftCellsOperator::inspect_peer_node` under rooted fleet
trust. It authenticates both physical processes and a requested minimum installed
trust revision without constructing a cell. Current enrollment state/epoch is
separate from startup enrollment, and metadata grants no membership, capacity
activation or removal proof. The [fleet catalog contract](fleet_catalog/README.md)
describes identity, response bounds, cancellation and remaining management work.
Fresh managed namespace roots require rooted birth reservations before creation;
their histories retain exact birth/schema identity and pending node references.
Complete namespace import and inventory remain separate from capacity activation
and terminal removal proof. Typed `begin_evacuation` consumes complete inventory
before atomically excluding an Active node and claiming its disruption slot;
it grants no shutdown or removal certificate. Managed births and fresh repairs
enforce the rooted replica-separation policy, defaulting to distinct physical
hosts. Explicit node-only colocation grants no host-failure independence.
Every managed boot claims its exact process through root CAS before endpoint
publication. The Finalizing transition orders against those claims and refuses
later boots; it retains the disruption slot and grants no physical-stop or
terminal-removal authority. The terminal API separately renews survivor quorum
proofs after archive verification and checks signed joined-owner closure. One
root CAS records removal, tombstones the exact node and releases the disruption
slot. Unconfirmed closure keeps the slot and physical resources charged. See the
[fleet catalog contract](fleet_catalog/README.md).
The legacy opt-in controller remains disabled for managed hosts pending the
owned fleet reconciler and its qualification gates.
Managed initial voters persist their enrollment with genesis before a permanent
member claim and runtime attachment. Empty hosts can initialize them dynamically,
and cold managed members resolve rooted peer views with only a self hint.
The experimental namespace protocol now ends in `/operator-lifecycle-1/extent-fleet-proofs-1/failure-recovery-1`;
use fresh fleet/data prefixes, namespaces and matching binaries, with numeric
markers retained at 1 and no compatibility reader or migration.

Archive batches coalesce immutable payload uploads while reporting each verified
history's result independently. A completed cell releases its own producer slot
without waiting for another history's read-back. The coordinator keeps polling
member publications during upload; the physical batch stays owned through
shutdown. Shared payloads still require verified coverage for each head, and
producer, byte and replay-workspace bounds remain enforced.

Managed fleet publication and stored lifecycle receipts preserve an explicit
`FleetImageState` commitment domain for both materialized and extent images.
`FleetPublishedImage::digest` returns a materialized SHA only, refusing extent
roots; use `commitment` or `state` for representation-aware comparisons. The
bounded observation wire retains its 85-byte limit with a distinct extent tag.
Root archive heads retain the exact producer image position independently of
configuration-only snapshot progress. Canonical empty archives contain no image
commitment; a missing or pending image cannot become empty coverage.

Managed archive verification uses `FleetGroupArchiveVerifier` to replay the
exact selected group history into an independently admitted receiver. The
receiver verifies the complete root and its cell images in the configured
representation. This historical coverage grants no quorum, activation,
current health or node-removal authority.

The verification archive interface can store an exact committed extent snapshot
through `CellArchive::store_root_snapshot` and load its immutable
`RootArchiveReference` through `load_root_snapshot_at`. A bounded metadata object
binds the namespace, canonical native snapshot and extent manifest. Distinct
domain-separated extent objects are conditionally created and independently
read back before that metadata reference is returned. Loading reads every exact
remote dependency even when local objects exist, independently verifies/syncs
the destination and retains its complete image seal through preparation. Two
object windows fit the existing physical allowance, including response/output
copies; sealing allocates its 4 MiB workspace after the entered reads finish.
The source engine must remain open while source bytes are read.

Those two methods transfer immutable data only. The common committed archive
interface also accepts `CommittedArchiveCut::capture_root`: it publishes a
conditional head binding that exact native root and its Blob dependencies.
Before advancing a head it independently checks the selected old closure and
the new closure. Missing or corrupt selected material refuses publication;
current source bytes cannot silently repair it. Each root cut is complete and
does not contain a flat snapshot or an LTX replay tail.

`recovery_metadata` reads only bounded root/native metadata. Complete root
recovery requires `with_root_store` and authenticates the exact remote closure
before returning an inventory-owned seal. `recovery_set_at` never substitutes
a newer head. Physical APIs refuse the other representation instead of
flattening or converting commitments. Existing-member installation still needs
the receiving engine's exact ticket. The fresh-learner preparation path uses
the same authenticated grant, birth, learner/barrier and owner checks as flat
seeding, then retains the already sealed root. A canonical-empty archive can
seed an extent learner with the verified configuration and no image body. It
still needs the fresh grant, committed learner/barrier and exact boot permit;
no SQL callback or physical image is manufactured before the first command.
Remote dependency retention/GC,
demand loading and full-size recovery qualification remain under implementation.

The verification-only [remote-root registry](archive/retention/README.md) now
provides persistent ownership metadata with explicit reservation/reference
retirement and caller-persisted allocation intents. It is independent of the
existing archive head. It does not yet store generation-addressed extents, run a
collector, or supply an installed-root durability proof. Its success cannot
permit voting, native activation or application acknowledgement.

`NamespaceConfig::image_storage` chooses `RaftImageStorage::Materialized` by
default or explicitly selects `Extents`. The choice is persisted in the immutable
namespace contract. Extent replicas, standbys and joining members require
`RaftHostOptions::extents`; startup checks this physical policy before writing
catalog state. The `/extent-owners-1` protocol capability is a coordinated
marker-1 hard cutover, with no history conversion or older-state reader.
`RaftCellsConfig::with_extent_image_limit` configures an extent-only deployment
up to decimal 10 GB without reserving full-image snapshot spools. Command/delta
limits remain bounded independently. Its inventory must admit current,
checkpoint, prepared and receiving roots plus a private workspace; capacity
checks are admission floors, not a promise that every configured cell fits.

One node owner shares `<raft-cells>/extent-inventory` across every group. Before
GC starts, it rebuilds references from all durable engine groups, including
groups omitted from the current registrations. A joined blocking job reclaims
bounded batches; per-cell receive pins protect in-flight dependency closures.
Already sealed capabilities update checkpoint retention through metadata only,
so the async Raft driver does not wait for inventory I/O. Physical mutations
serialize on blocking owners. Each cell's disposable cache is outside the
inventory, and the node's shared cache scratch pool bounds those files.
`RaftCellsOperator::resource_usage().extents` reports actual inventory counters through
a weak observer that releases the directory lock after joined shutdown.

Both representations use the existing physical image owner for committed
queries, Blob archive capture and the effect scheduler. Extent recovery still
requires every selected extent to be verified locally before installation;
public selection alone does not establish the 10 GB recovery-time targets.

`RaftClass::immutable_blobs(RaftBlobLimits)` enables bounded immutable values and
changes the class identity. Commands use `put_blob` and `blob`; queries use `blob`
against their pinned committed image. Actual bytes share the command transaction
and LTX history. Archive capture reserves memory before enumerating their exact
closure and supplies each value as a verified recovery dependency. A reference
alone proves no content or durability. Defaults retain at most 128 values,
64 KiB per value and 1 MiB total; there is no deletion/GC API. This initial adapter
duplicates content in the SQL image and dependency objects. The
[business-feature contract](../../../../docs/design/multi-raft/effects-design.md)
records this boundary and the alarm/outbox contracts.

`RaftClass::alarm(name, digest, callback)` declares a synchronous callback and
`RaftHostOptions::effects` enables its owned scheduler. Commands set/cancel declared
names through `CommandContext`. The generation, due time, payload and required
durability share the command transaction. Firing reads a committed image, checks
current leader readiness and uses a private replicated command that rechecks and
consumes the selected generation atomically with its callback. Public command
discovery and validation exclude these system operations and their client IDs.
Follower/learner roles cannot run these callbacks. One node timer bounds discovery
and retained metadata; physical SQL work stays joined and can delay that timer.
Existing receipt limits apply, with no automatic pruning in this component.
The [alarm contract](../../../../docs/design/multi-raft/effects-design.md#committed-alarms)
states the resource, clock, retry and shutdown boundaries.

`RaftClass::outbox(RaftOutbox)` declares immutable delivery lanes. `emit` persists
a signed request in the business transaction; a committed private claim precedes
sending. `RaftInbox` commits receiver deduplication and business changes together,
and releases a signed receipt through the normal durability gate. Only a verified
receipt and matching attempt generation can settle source progress. The concrete
`RaftNativeEffectSink` and [recovery example](../../../../examples/raft-effects/README.md)
exercise native destinations. The [outbox contract](../../../../docs/design/multi-raft/effects-design.md#committed-outbox-and-receiver)
records authentication, bounds, ambiguous outcomes and remaining retention work.

`RaftCellHandle.status()` reports a sampled replica role and local query
readiness, including coherent image, registered callbacks and exact RecentSource
age. These observations do not reserve capacity or prove a current quorum.
Protocol-only applied entries can advance the sampled position while retaining
the same verified image. Readiness uses the same complete marker and monotonic
position checks as query admission; changed markers, regressing positions and
uncommitted cuts remain ineligible.
`RaftHostOptions.max_query_pins` bounds physical SDK query-reader reservations;
the blocking owner retains its permit through callback/connection exit after
waiter cancellation. `RaftCells.resource_usage()` reads actual fixed-size host
business/output, control, archive-capture and query-reader usage/capacity without
I/O or group enumeration. The internal generation-bound, authenticated
`/peer/raft/metrics` endpoint exports these counters, actual SQL work reservations
and incoming/outgoing transport and snapshot/metadata banks, without identity
labels or callback execution. Live SQL, image, group and transport sources use
113 fixed samples. A configured controller and a live extent inventory each
add 13 samples. Unavailable sources omit their values rather than synthesizing
zero. Weak transport and inventory observers cannot retain physical resources
after joined shutdown. The [operations contract](../../../../docs/design/multi-raft/operations-design.md)
defines the boundary.

`ReplicaLog` owns one blocking execution-domain task and one Raft Engine.
Its bounded `GroupLog` caches become visible after sync. Storage lookups on the
consensus worker perform no filesystem I/O. The filesystem is always supplied
by the node; unsupported operations fail explicitly.

A failed local engine mutation latches an I/O quarantine shared by all its
file handles and queues. Later writes, truncations and durability barriers
refuse, including the upstream engine's destructor cleanup. Already-entered
work still belongs to its owner and must join; the failed cohort cannot publish
caches or a durable completion. A new engine must pass ordinary recovery and
admission before serving. Successful paths retain their required file and
directory barriers.

The same storage worker purges obsolete shared engine files after dirty writes,
including on an idle node and after reopening. `ReplicaLogOptions.purge_interval_ms`
defaults to `Some(1000)`; `None` leaves purge to the explicit `ReplicaLog::purge`
API. Passes coalesce across groups, run between requests even under sustained
traffic, and never hold a cache lock during physical I/O. Live entries, votes,
configuration and snapshot records survive engine rewrites. Engine compaction
hints never authorize deleting a group's logical prefix; unresolved hints receive
later bounded-rate passes even without new writes. An I/O failure closes and
joins storage. `engine_purge` reports physical maintenance duration and outcomes.
Purge syncs each directory changed by segment deletion before returning success.
Fleet capacity accounting still requires a separate receipt tied to the charged
files and a complete inventory.

Managed nodes can set `RaftHostOptions::settle_periodic_raft_purges` alongside
`member_cleanup` to settle periodic purges against the Fleet ledger. The
cleanup worker shares its existing service slot with removed-member work and
honors `ReplicaLogOptions::purge_interval_ms`. A failed catalog write leaves
the numbered local receipt available for retry. An opted-in node needs Fleet
catalog access to resume periodic reclamation.
The verification API captures append and rewrite file identities and lengths on
the storage worker. It checks the directory against both active queue spans and
binds the result to the current node, disk, engine, process, and durable sequence.
A numbered segment purge syncs that inventory before attempting deletion, then
syncs and reconciles the directory and records the exact removed files at a
second durable sequence. The current number can be resumed or replayed after
restart. Its stored receipt remains available until the next number is selected.
The file-size and purge thresholds are soft engine watermarks, not a disk quota.

Every newly created engine persists a nonzero `EngineInstanceId` in both its
node marker and engine root. Resume checks the exact pair; another empty engine
cannot repeat this identity by reusing configured node/disk values. The required
marker-1 field is a hard local-storage cutover, without an older-record reader.
The ID is a persistent identity rather than protection against copying live
vote files to another disk. Before bootstrap, joined recovery or standby
registration, the catalog verifies an immutable cluster-wide S3 pin against
this exact live engine instance. A recreated engine cannot acquire the old node
identity, even before that node has claimed a cell member. Query-only routers
do not acquire a member storage pin.

The directory adapter also publishes bounded, conditional process views using a
synced node revision. It binds configured node/disk/label/server-name trust to
the live engine owner; exact retry reconciles an ambiguous publication, and old
closed owners cannot replace a newer process. These views grant no membership,
seeding or read authority. Opt-in host publication and atomic routing refresh
are implemented with focused verification; broader qualification is pending.
Authenticated peer inspection and the automatic controller use these views.

Set `RaftHostOptions.node_directory` to `Some(RaftNodeDirectoryOptions::default())`
to publish this boot's process and refresh explicitly configured peers from an
owned timer. Include a self endpoint matching the engine's node/disk/process and
host label. Every source uses the same advertised endpoint for a physical node;
the advertised data endpoint may be a shared node-wide proxy. Replica/standby
storage is required; query-only routers retain their separate registration.

Startup publishes once per cluster under one original deadline. The timer
observes only configured exact keys, with at most eight concurrent bounded
records and one active batch. Views refresh all group/query routes, query-origin
permissions and pools under one registry lock, retaining group/configuration
revisions and revocation tombstones. A full replacement task budget refuses the
whole refresh; old workers stay counted until physical exit. Old frames, queries,
snapshot sources and seed epochs are revoked. A seed grant retains its process
epoch through physical preparation and cannot authorize initialization after
revocation. Future route/grant installs also refuse a stale process view.

Equal revisions require the same complete observation, including boot attempt.
Storage-instance, disk, label or server-name rebinding is refused. A newer valid
self publication from another process closes local Raft admission and joins the
host; an older self revision cannot displace the current boot. Missing records,
read failures and S3 outage preserve cached routes and live quorum authority.
The host refreshes its own peer map before later membership route construction.
This timer performs no membership repair or automatic leadership balancing.

Set `RaftHostOptions.controller` to `Some(RaftControllerOptions::new(policy))`
to enable owned reconciliation. It requires snapshots, a node directory, a node
profile with the policy's byte reservation, and reserved control capacity.
Configure `inspection_origins` explicitly on every participating node for the
namespace. Discovery grants no inspection permission. Missing, refused, stale or
overloaded observations cannot establish a failed member or an eligible target.
Only repeated failed TCP dials or authenticated failed-state observations after
the configured grace period establish unavailability for placement.

The controller inventories durable plans before proposing new ones, examines
registered histories in bounded rotating turns, and probes all current bindings
plus a bounded rotating candidate set. One owned job and one unresolved new-plan
intent per node bound automatic work. Decoded observations reserve controller
memory before transport reservations are released. Defaults allow eight samples
per group, four concurrent probes, 8 MiB of retained metadata, a 500 ms probe
deadline and a five-second whole-observation deadline. These are admission bounds,
not measured deployment capacity. Candidate profiles and failure domains are
declared hints; committed configuration remains the authority.

Repair uses the ordinary revision-bound begin/advance APIs and fresh-quorum
learner activation. It preserves an exact plan across ambiguous replies, pause,
election and restart; current matched and published progress gate promotion.
An empty source has no published SQL image, so canonical empty-state catch-up
uses its verified durable position. Joint transitions retain both majorities
until the committed finish. A timed-out unpromoted learner can be aborted through
the same guarded API; its member identity remains consumed.

Optional `leadership` policy uses complete node-wide load samples, compatible
current voters, fresh matched/activity and published progress, cooldown and a
deadband. The node-wide attempt interval applies even when a transfer fails.
Sample ages begin before probes/scans; receipt never refreshes an old observation.
Transfer acceptance does not promise an election outcome.

`RaftCells::set_controller_enabled(false)` pauses new reconciliation and cancels
its observation/action waiters while quorum serving continues. Admitted mutations
and target-owned initialization can still complete. Resume reconstructs committed
plans and restarts observation/cooldown state. `controller_status()` exposes local
attempt counters, which reset on boot and supply no consensus proof. Public Node
shutdown owns cancellation and physical joining of controller and transport work.

`reserve_node_revision` syncs a nonempty root fence and returns the node-wide
monotonic sync sequence. It changes no group vote, configuration or applied
position and cannot settle a group persistence ticket. Storage close separates
admission closure from physical completion: even error results wait for engine
and directory-lock release. Dropping a close waiter leaves the worker owning
drain/fence/join; later waiters observe the same terminal result.

Host initialization errors also close and join the supplied Raft infrastructure,
including preflight failures before any SQL pool or cell exists. Retained
infrastructure handles observe closed admission before the error returns. The
public Node entry point covers failure to enter the host's execution domain
after acquiring that infrastructure. A gated lock-drop regression verifies the
error waits for physical release and permits immediate recovery reopening.

The private consensus storage view can finish mechanical lookups against the
last durable cache during engine closure. Public group/proof reads remain
closed. This avoids turning ordinary cancellation or an I/O failure into a
raft-rs storage panic; no successful write or application proof can bypass the
closed engine's persistence boundary.

`Catalog` selects immutable namespace mode/schema/protocol/storage-prefix records
with conditional object creation. Raft data uses a disjoint `raft/<cluster>/<ns>/`
prefix. Per-cell births fix their group/incarnation, initial placement and empty
state; concurrent creators follow the winning record. A permanent group-ID
reservation prevents reusing that identity for another cell/history. Every
create is reconciled by bounded exact-key reads, including a lost response;
there is no overwrite fallback, key listing or lease-based birth replacement.
Records have strict canonical marker-1 framing and a content digest. Root mode,
schema, cluster, minimum durability and voter policy cannot change in place.
Three initial voters are required unless the immutable root explicitly selects
the single-voter development policy.

Raft birth writers first enter the authoritative
[namespace admission inventory](catalog_inventory/README.md). Its CAS root can
freeze new admissions while retaining pending, live and cancelled intents for
bounded exact-key reconciliation. This birth cut does not quiesce membership or
certify complete import/removal. Existing groups can continue business work and
failover while new births are frozen.

`NamespaceCatalog::cancel_birth` contends with creation at that same permanent
cell-name key. A cancelled winner stores its exact scope and operation identity;
late `resolve_birth` and ordinary `birth` calls return `BirthCancelled` and cannot
mint a bootstrap capability. `birth_disposition` reports the exact live or
cancelled winner for inventory reconciliation. A birth that won first stays live:
cancellation returns it and does not revoke its members or delete its data.
Another incarnation cannot reuse a cancelled name. The group-ID reservation also
remains permanent. No timeout, lost reply or missing-key observation establishes
that cancellation committed. Retry the original request or reconcile its exact
key before releasing the corresponding inventory reservation. The cancellation
deadline covers its entire attempt and starts no detached writer.

Initial attachment requires a permanent member claim binding member, disk
lineage and birth digest. The adapter reads the claim first, syncs/verifies local
genesis through the engine, then conditionally creates and reads back the claim.
A claim with absent local stable state refuses blank initialization, including
when a caller supplies the old disk identity in another directory. Competing
disks cannot both acquire the member. The returned `BootstrapPermit` binds the
selected catalog and exact engine owner; an old permit cannot attach a reopened
engine. Committed configuration remains membership authority after bootstrap.

Committed configuration also selects `GroupMembership`: the immutable birth ID
set, last configuration index, monotonic member-ID high-water and active joined
member/node/disk bindings. `JoiningMember` enters only through an AddLearnerNode
entry with canonical revision-bound intent. New voters, missing/rebound identities
and stale intents are refused before append; promotion requires replicated
progress through the current commit. Joint outgoing bindings remain until leave.
Retirement prunes bindings while preserving the high-water, so compaction and
restart cannot make an old ID available again.

The engine stores this state atomically with ConfState/applied progress. Physical
snapshot references carry it into the same install batch; snapshots and S3
manifests preserve it at their exact cut. Recovery refuses inconsistent same-cut
snapshot/binding markers. S3 validation checks the immutable birth ID set, and
transport checks joined members against their committed node/disk even when
routing supplies a matching numeric ID. Process generations remain separately
fenced discovery values. A binding observation alone is not live-quorum join
authorization; native fresh-member seeding requires the separate fresh safe
ReadIndex grant described below.

This is an internal marker-1 hard cutover. The namespace protocol identity is
`cellar-raft-ltx-1/members-1/seeds-1/s3-1/repairs-1`; a root selected by an earlier binary
is refused before attachment. Use a fresh experimental namespace/storage prefix
and local Raft state. There is no old-format reader or migration path.

`NodeRaft::start_raft_service` starts its runtime parked, including recovered groups.
No RawNode exists or votes until verified attachment. `RaftRuntime::start` retains
its direct trusted-embedding/verification behavior; normal node integration uses
`start_parked` and catalog permits. This adapter currently rereads claims on
restart: an unavailable/unconfirmed catalog leaves attachment closed. Retaining
local confirmed catalog receipts and snapshot/join recovery metadata remains
recovery-controller work. Running groups do not consult the catalog for append,
vote or command authority. SDK registration/dispatch and full actor integration
remain in progress.

`RaftRuntime` owns one async execution-domain task for all attached groups.
Each `RawNode` is mutated only on that worker. It collects at most one Ready per
group, batches independent groups' writes, and polls the storage future alongside
peer requests and the owning domain's timer. Deferred requests retain their
byte/item admission permits. Ticks coalesce while a group is paused.

After Ready persistence, the worker transfers its messages into a bounded
outbox before calling `advance_append`. It separately persists a LightReady
commit update before dispatching that update's messages and committed entries.
No-op and configuration entries advance the durable applied marker without
changing the data image; configuration changes also persist ConfState. A new
leader admits proposals only after a committed and applied current-term entry.

An `Apply` event is an immutable committed-entry receipt. Only the ordered apply
head is issued for a group; other groups keep running while its image work waits.
The apply worker must verify, sync and rename an immutable image before returning
`ApplyCompletion`. This adapter validates the marker and persists it, then calls
`advance_apply_to`. Physical SQLite/LTX verification belongs to the image worker;
the runtime tests use an explicitly separate application stub.

`ImageApplier` supplies this physical verifier for committed data entries. It
checks the complete replica/ticket/entry identity against the durable committed
apply head, decodes the scoped application envelope and proves its exact LTX
base/result through `GenerationStore`, either by replay or by transferring the
matching sealed private preview described below. Preparation returns a runtime
completion, not a readable image pin. `publish` releases a `PublishedImage` only after the
engine's synced marker names that exact prepared generation. A delayed event
can be reconciled against the durable cache; later protocol-only entries may
cover the same image. Recovery adopts both the applied image and the independent
image selected by the durable Raft snapshot. It validates every reference before
retiring other inventory, with mandatory digest, length, LTX position and page
geometry validation. Newer applied state does not retire the only snapshot image.

The internal marker-1 image record now includes `page_size`. Recreate older
experimental Raft storage for this hard cutover; no compatibility reader is
provided. Recovery reclaims orphan images only after adopting the complete
authoritative reference set. The image owner alone does not authorize leader execution,
query consistency or a successful SDK command.

`PrivateExecutor` owns an exclusively locked writable directory. Opening or
rebuilding it copies the marker-selected immutable base, verifies that copy,
opens WAL capture in disposable mode and seeds its continuation at the exact
committed LTX position. Opening/control writes join the next proposed cut; a
zero-page continuation file is never replicated as data. No Fleet uploader,
maintenance timer or output ticket can operate on this private image.
Private SQLite connections use `synchronous=OFF`; local capture files, copied
bases and cleanup do not require disk syncs. Every reopen discards those files
before reading private history or admitting a callback. Captured bytes still
pass physical preview verification, durable Raft commitment and committed-image
publication before acknowledgement. The immutable image and log persistence
barriers are unchanged; disposable state never supplies a recovery proof.

A checked `CommandAuthority` observes a current-term, caught-up leader and binds
the replica, term, applied marker and command base. One synchronous callback
receives `CommandTransaction`, SQL and explicit host-captured time/random inputs.
It cannot access the connection, commit early, start a nested transaction, use
reserved tables, attach another database, write temporary state or invoke SQL's
ambient clock/random functions. Native application code remains trusted; this
facade is not an OS sandbox. Callback errors, panics and oversized results roll
back. Any uncertain private state requires rebuilding before another callback.

Archive admission exposes two fixed-size duration histograms. The
`archive_admission_check` timer covers each complete node-wide policy evaluation,
including grants, deferrals and refusals; its success means evaluation completed,
not that a callback was granted. Existing decision counters retain the reason.
`archive_admission_wait` starts only when a command joins the bounded deferred
FIFO and ends when admission grants or refuses it, before authority/SQL work.
A cancelled or retired waiter records abandonment when its owner is released.
The wait includes fairness behind existing waiters; it does not include the
subsequent SQL queue, command execution or archive publication.

Archive publication exposes an `archive_publication_batch` timer from scheduling
until every captured cut returns, including object I/O, replay and waiting for
the shared verifier. A successful batch means all its cuts verified; it does not
mean the host accepted every local progress observation. Fixed counters record
succeeded/failed cuts separately from coverage that advances, is unchanged,
waits for a coherent applied image, is rejected, or names a removed cell.
`archive_coverage_index_advance` sums advanced Raft index distances, including
protocol entries; it is not the admission count of retained data-bearing entries.
These observations do not change publication, retry or admission policy. Live
snapshots may cross a counter update and are not atomic multi-counter proofs.

A known archive-admission refusal still permits duplicate receipt lookup, then
refuses new work before opening a transaction or invalidating private capture
state. It does not require a private-image rebuild. Failures after mutation
begins retain the existing rebuild requirement.

An extent-backed private writer also holds its main/WAL/capture reservation in
the shared node inventory. After joined SQL work, the owner closes an idle
writer if retaining it leaves insufficient bytes or workspace slots for another
equally bounded writer. Prepared and submitted proposals keep their reservation
and uncertainty fence. Capacity remains atomically checked when a later writer
opens; the cache observation grants no admission. With spare capacity, the
existing hot writer cache remains available. Committed images and receipts
remain authoritative after the disposable writer closes.

The transaction stores the command ID, operation/contract/request digests,
bounded encoded result, minimum requested durability and retry deadline beside
the business mutation. Per-client sequence and expiry floors use canonical
big-endian u64 blobs. New sequences must be contiguous; conflicting retries and
expired sequences are refused. Client and receipt budgets refuse admission
instead of deleting promised retry state. A replicated pruning update can remove
only an expired contiguous prefix; its client floor remains after receipt removal.

After local commit, capture includes every intervening complete LTX file. Bounds
are checked before reading/decompressing; SQLite's frozen logical image supplies
the mandatory result digest. A retained preview generation verifies and seals
the entire physical apply before proposal submission. The SQL owner can transfer
that exact generation to committed apply after validating the durable ticket,
entry, schema and current base. Reuse additionally requires the original replica,
submitted proposal, complete encoded payload digest, exact base/result states and
the same open image-store owner. A mismatch keeps the preview private and uses
ordinary physical replay, as followers and recovery do. The transfer removes the
pin from private cleanup ownership; the durable applied marker and publication
still precede acknowledgement. Reusing a sealed preview removes one copy, replay
and seal on the leader path without relaxing a persistence barrier.

`mark_submitted` runs before awaiting the runtime. A lost response or cancelled
waiter keeps the single command slot occupied. Abandoning that submission needs
a new term/process with its applied barrier; an unsubmitted attempt can rebuild
under the same authority. Neither path continues from the surviving writable
file. The host must revalidate live runtime authority before submitting bytes.

`finish` accepts only the exact published group/proposal/image, then reads the
receipt from that immutable generation. It returns a covering position and the
receipt's minimum durability, not S3 archive proof or an SDK success gate. A fresh
caught-up authority observation permits reuse only when the frozen private state
still exactly matches that head. Otherwise rebuild. Preview cleanup and capture
history trimming stay bounded; orphan/public-image retention is reconciled by
the archive/recovery controllers. SDK registration and node-owned command
scheduling connect these mechanics to the pure output gate.

The compiled SDK now provides `Registry::raft_class` and restricted `RaftClass`
definitions. Mutable factories and workflows cannot share their class names;
Fleet configuration refuses Raft definitions. Class name, explicit schema
version, schema-definition digest and sorted required command contracts form
the immutable application identity. Missing or changed commands cannot join
under the same root. Query contracts remain independently checked so query-code
availability does not determine voting compatibility.
`stage_registered` checks that identity, operation kind/contract and normalized
input digest before private execution or duplicate receipt lookup. The registered
query bridge opens a verified image through the strict read-only SQLite opener,
checks compatible schema/query code and returns that image's actual version.
It establishes no freshness/linearizability claim by itself.

`cellar_logic::raft_command::CommandState` owns one pending command's admission
and output decisions. Sequenced runtime status cannot resurrect a revoked term;
progress and receipts bind the full replica/history and operation. Fresh commands
need exact ordered entry proofs plus their verified image receipt. Retries can
return a verified stored receipt at its actual covering cut, including a prior
term, without fabricating a new proposal. Namespace/request durability can only
strengthen. Cancellation retains a submitted producer; unsubmitted work stays
pinned until the callback joins and its private mutations are discarded. A new
term and applied startup barrier are required to reconcile an unresolved
submission. Closing records unfinished identity and refuses further output.
`NodeRaft::start_raft_cells` installs registered groups in the node's execution
domain. `group_host/mod.rs` owns canonical namespace/group startup; the shared controller
owns serial group apply and bounded cell command producers. `host.rs` retains
physical configuration and observation values;
`host_sql/mod.rs` owns SQLite/image resources in a fixed node-wide blocking pool.
Its private `images` module selects physical command/read adapters beneath the
shared controller. The extent branch is exercised by the worker integration
fixtures. Namespace configuration selects the materialized or extent backend;
extent activation requires the complete local closure and ordinary native proofs.

The verification facade now has `RootSnapshotSource` and `RootSnapshotSet` for
complete local extent-closure transfer. Capture pins a coherent durable root
and emits the existing native snapshot descriptor plus its canonical manifest;
it does not encode or spool the full SQLite image. Group/birth/schema, exact
Raft cut and configuration, LTX state, geometry, manifest length and digest all
remain bound. A cached source checks the exact live engine owner before reuse.
Each declared dependency is independently rehashed before source bytes escape,
including after an earlier local seal. Foreign objects remain inaccessible
through that root even if present elsewhere in the shared inventory.

Receivers decode against either a local group or a catalog birth, import only
declared exact-length extents through the node store's independent destination
verification and sync barriers, and seal only after the entire local closure is
verified. Exact existing objects are verified and reused without being
overwritten. The caller admits the 4 MiB object buffer and sealing workspace
and runs their I/O on a registered blocking owner. These are data/metadata
capabilities; they do not create a seed grant or applied engine marker.
`RootSnapshotSet::prepare` revalidates the receiving group and seals its complete
local closure into the ordinary `PreparedSnapshot`. Its completion requires the
exact runtime ticket, engine owner, replica, cut and snapshot digest. Pending
root retention precedes engine persistence; post-sync retention selects the
snapshot root before releasing the pending reference. `publish_root` then
observes the matching durable engine marker and independently adopts the image
through the publishing applier's own inventory. Metadata, another inventory's
root or a successful completion request cannot make an image queryable early.
The ordinary member-only TLS transport now carries canonical root streams:
the manifest followed by each unique extent in sorted identity order. Its
required `transfer_length` binds their exact aggregate byte count separately
from the manifest length/digest; no flat SQLite digest or full-image spool is
invented. A source caches at most one verified extent across wire windows, and
a joined physical receiver imports one complete object at a time. It drops that
object buffer before sealing allocates its separate workspace. Source capture,
retained checkpoints, receiver preparation and post-sync publication select the
same physical backend through the SQL owner. A newer applied root cannot replace
a requested older checkpoint. Fresh-learner physical seeding reuses the existing
opaque live grant, birth/learner/barrier checks and atomic engine/member fence.
It is not a grant reconstructed from a manifest or cached membership.

This is an internal marker-1 hard cutover: canonical descriptors require the
transfer length, and peer/control and snapshot/seed authentication identities
refuse the older protocol. Use fresh experimental native state and matching
workers; there is no legacy descriptor reader or migration. Public peer and
RustFS extent recovery are exercised by the qualification fixtures. Full-size
failure qualification, durable remote retention/GC and native activation before
complete hydration remain open. Partial residency still cannot produce a
`SealedImageRoot`.

`RaftCells` and `RaftCellHandle` expose bounded public commands, explicit queries,
status and joined local closure. Admission is synchronous, including when a
returned future is not polled. Attempt deadlines are checked by the dispatcher
and SQL owner; cancellation cannot release a slot while its callback still runs.

Checkpoint and source metadata capture freezes an exact durable cut on that SQL
owner, then releases it before physical snapshot encoding. A separate registered
blocking task retains the immutable image pin, source reservation, scratch owners
and any application work until encoding exits. The same source admission bounds
checkpoints and transfers. Queries and commands can continue while a snapshot is
encoded; an encoding completion cannot clear a newer SQL operation's busy flag.
The `snapshot_encode` performance timer records this work separately from SQL.
Source observations also distinguish seed, checkpoint and transfer encoders,
with completed encoded-byte counters and a separate blocking-queue timer.
The host keeps one prepared encoded peer/checkpoint body under the shared
snapshot scratch byte/file limits. Reuse requires the same engine owner, complete
replica identity, birth, schema and immutable generation marker, plus compatible
consumer limits. Each request independently rebuilds its durable cut,
configuration, membership and authorization. The fixed
`snapshot_prepared_hits`, `snapshot_prepared_misses` and
`snapshot_prepared_reused_bytes` counters report reuse; purpose-specific encoded
bytes count only new encoding.

A node-wide registered blocking owner alone reads, evicts and closes the cached
file. Consumer handles own metadata/mailboxes only. One operation slot, one key
slot and two handle slots bound additional metadata to 256 KiB. Source admission
continues to cover codec/wire work. Replacement or incoming peer/archive recovery
can evict an idle body; live consumers prevent replacement. A physical archive
publisher also trims idle bytes on scratch exhaustion before its ordinary retry,
so the cache cannot strand publication on a small bank. Cancellation retains
admission through physical work, and transport shutdown joins the owner even
with held handles or an unpolled stop observer. The outgoing complete-stream
digest invalidates corrupt cached bytes before the final chunk. Independent
destination sealing remains required. Standalone capture and archive publication
keep their existing file/proof paths.

Recovery observations separate authorization, peer receive/append, archive fetch,
physical verification/replay and durable installation. Source archive-wait timing
includes retries until coverage reaches the fresh ReadIndex; outcomes preserve
failure and abandonment. Duration buckets resolve recovery costs through one
hour. These are node-wide bounded observations, not publication proofs or exact
recovery percentiles. The [cold-recovery campaign](../../../../tools/perf/recovery-README.md)
measures owner-loss through the first local verified read and durable write;
its embedded pilots do not qualify hard OS-process crashes or an RTO.
Physical verification and runtime checkpoint/install authorization still precede
publication, and shutdown joins the encoder before releasing its owners.

Each SQL owner prioritizes queued publication, retirement, submission, discard
and archive capture over unrelated ordinary work. It never passes an earlier
request for the same cell, and after three priority selections it serves the
oldest request. This scheduling adds no collection delay or admission capacity:
queued and executing requests retain the same worker semaphore reservations,
including when the queue moves work into its bounded local batch.

Final command settlement validates the exact applied receipt on SQL, then moves
preview retirement to the existing joined private-cleanup task. Inventory waits
there do not occupy the SQL callback lane. The task retains the preview and
log/image reservations; its SQL owner retains the reply, writer admission and
completion slot until retirement and workspace cleanup finish. Failure returns
no receipt acknowledgement. Intermediate RPC checkpoints use the same joined
cleanup machinery before SQL rechecks and adopts continuation authority; newer-term
reconciliation also joins retirement before refusing continuation. The suspended
invocation retains its original writer, callback and byte admission throughout.
Direct private executors retain synchronous retirement.

Business commands/queries and administrative operations have independent host
admission. `max_control_requests` defaults to 16 and `max_control_bytes` to 16 MiB;
status, repair, seed activation and leadership requests use that reservation.
Both byte and item charges survive unpolled waiters. Each host turn continues
admitted producers before servicing at most four queued control requests, then
services normal business, consensus and completion work. A command can wait for
an in-flight status check; execution and submission still require fresh checks.
Saturating either admission budget leaves the other available.

An explicit `node_profile` enables `RaftCellHandle::inspect()` for registered
members and dormant standbys. It reports declared pool/region/zone/capacity,
physical engine identity, history occupancy and a coherent member observation.
Durable apply and published-image positions remain separate. Inspection uses
control response reservations, reads bounded cache metadata and counts engine
groups without scanning their contents. It performs no SQL callback or member
initialization. Existing, retired and initializing histories are ineligible as
blank standbys.

Inspection-enabled hosts collect aggregate leadership load independently of
incoming requests. `inspection_scan` configures the interval (250 ms), whole-scan
deadline (5 s) and groups per batch (four, bounded to 1–16). The existing host
owns each batch; it samples the actual runtime for every attached history using
a bounded ordered cursor. A result appears only after a complete scan with the
same attached/durable group population. Initialization or a changed population
hides the old count. A failed or partial scan retains the prior complete result
at its original age; it never substitutes a partial count or refreshes its time.
The age starts before the first batch, and remote collection adds the full RPC
duration. An empty attached set can report zero after its complete empty scan.
Load observations grant no membership, transfer or read authority.

`inspect_peer(node_id, timeout)` uses configured trusted endpoints and the node
execution domain. Remote collection requires a profile, node directory and
explicit `RaftHostOptions.inspection_origins` at the destination. Each grant
matches a registered namespace and trusted physical peer. Query permissions and
discovery create no inspection permission; revocation retains its revision
through process refresh. A dormant source or destination needs no member ID.

The purpose-specific TLS/HMAC RPC binds protocol, full history, schema, birth,
both node/disk/process/engine-instance identities, labels, nonce and original
deadline. Replies authenticate their request and body digest before bounded
strict decoding. One RPC reserves 1 MiB of metadata, with 16 node-wide slots,
two per physical peer and a 64 KiB body limit. Metadata has additional control
connection slots; ordinary consensus keeps its own connection-class bound.
Retained SDK responses remain charged to the host control budget. Cancellation,
process/grant changes and shutdown stop and join owned network tasks. Returned
sample ages include the full request duration. Only `InspectionError::Unreachable`
reports a failed direct TCP probe; missing discovery, local pressure, refused or
unusable replies cannot establish remote node failure. Observations grant no
membership, seed, query or write authority. Opt-in fleet recovery consumes these
observations; connectivity alone cannot authorize membership changes.
Inspection TCP dials use at most half the remaining call budget, leaving time to
deliver a failed connection before the SDK cancels the outer call. An already
expired local budget does not attempt a dial. TLS and metadata exchanges retain
the original deadline and cannot turn their timeouts into failed-node evidence.
After submission, the producer remains owned through consensus and publication.
A newer committed/published term barrier can retire old uncertainty even on a
follower, after disposing of its private shadow; that grants no write authority.

The shared cell-group query controller fixes each invocation's original deadline
and bounded attempt count. `Stale`, `AtLeast` and `Linearizable` are distinct
contracts. `AtLeast` authenticates a CellVersionToken and compares the logical
cell's version, rather than an unrelated group's log index. `Linearizable` uses
a fresh safe ReadIndex barrier and waits for its actual applied root. Runtime
status and cached commit positions cannot substitute for that barrier.

The SQL owner retains the selected cell's exact immutable image through callback
completion. Returned observations separate CellVersion from its physical
CommitWitness, and protocol-only entries cannot relabel a different image.
The public SDK's QueryResult names the serving NodeIdentity. The lower transport
retains the authenticated responding member as part of its own delivery result.
Completed responses retain their byte admission until consumed or dropped.
Native callbacks remain cooperative and are joined before resource release.

RaftCellsServices::versions injects managed Ed25519 signing/verification keys.
The bounded canonical marker-1 cell token binds logical history, schema, version,
commit witness, issuance and expiry. Namespace startup reconciles verifier
retention through conditional updates and exact reads. The registry supplies no
new trust roots or consensus authority. See the
[application contract](../../../../docs/design/multi-raft/application-contract.md).

The separate peer query listener has its own bounded queue, connection and byte
banks alongside control and LTX traffic. The same authenticated framing carries
cell queries, commands, enrollments and receipt lookups, with distinct purposes.
MAC domains, TLS exporter, schema, sequence, exact reversed response route,
request tag and payload digest remain checked. A route binds the physical group,
logical cell and exact node/disk/process endpoints. Namespace read permission
never grants command, enrollment, receipt mutation or consensus authority.

The receiver executes a selected cell query locally. It cannot recursively route
the request. Queued/handshake time consumes the sender's original deadline before
it transmits the remaining timeout. Connection closure cancels the waiter while
entered physical work keeps its owner and admission until it completes.
The retired QueryRouting/QueryRouter SDK path, per-cell query wire bodies and
Cell history reader are removed. Marker 1 remains unchanged; old peers refuse.
Public SDK/fleet startup qualification is tracked in the
[cell-group progress record](../../../../docs/design/multi-raft/cell-groups/progress.md).

`RaftCellsConfig::query_origins` supplies trusted `NamespaceQueryOrigin` grants
for exact cluster/namespace/node/disk/process endpoints. A receiving replica
accepts a current group member or an explicitly granted origin, validates its
own current membership and checks permission around body/execution/reply work.
Granting read access never expands the member-bearing consensus route.
`RaftTransport::grant_query_origin` and `revoke_query_origin` support live
revisioned updates; revocation cancels waiting query work and preserves a
tombstone, so an old update or regrant cannot revive an old request. Tombstones
share the explicit `max_query_origins` bound. Different namespaces may retain
the same physical pool without sharing permission. A physical process change
must agree with every remaining routing/grant reference.

Grant revisions fence updates during this transport's lifetime. The embedding
supplies current trusted grants on restart; durable control-plane distribution
belongs to the placement/operations controllers. Routing-only views and peer
pools are bounded and never initialize a voter or learner. The
[read audit](../../../../docs/design/multi-raft/read-audit.md) retains qualification
scope and remaining delivery work for its captured source. Older counter/Axum
and restart-drill fixtures still need the shared SDK cutover; their former member
routing APIs no longer describe the canonical query contract.

Fresh status checks precede staging, submission and successful output. Transient
protocol Ready work defers preflight or duplicate-receipt settlement under the
original deadline, keeping the frozen private result instead of rerunning the
callback. Exact
applied tickets and immutable receipts settle the core, and delayed proposal
responses cannot regress a completed/retiring producer. Node shutdown joins all
started callbacks before releasing directory ownership. A close report records
unfinished command IDs without proving S3 coverage or authorizing disk deletion.
See the [counter example](../../../../examples/raft-counter/README.md) for native
HTTP and Axum gateways over the same handles. Explicit follower reads, S3 archive
gates and native snapshot installation are described below. Membership controllers
and unsupported business capabilities remain separate work packages.

Incoming snapshots similarly require a `Snapshot` effect completion before the
Ready's snapshot metadata or dependent messages can advance. The host verifier
must bind the image and metadata to the exact snapshot. `SnapshotInstalled` is
emitted only after the engine has persisted that installation.

Tickets bind group/incarnation, node/member, disk/process, operation, position
and digest. An opaque process-local worker identity also prevents a callback
from a retired worker completing a reissued job in the same process. A committed
entry from an earlier leader term remains applicable through its issued ticket.
Proposal admission receipts do not establish commit or command success.

Normal close stops admission, awaits submitted log work and writes a final
nonempty storage fence before releasing consensus ownership. Concurrent and
repeated close callers share the final result; cancelling one waiter does not
abandon shutdown. Teardown serializes with synchronous request publication and
drops all queued/deferred replies and permits before reporting completion, even
while application handles survive. It is not a fleet drain or permission to
discard disks. Consensus-task cancellation or panic leaves ownership
poisoned for that log handle; close/reopen its storage before rebuilding the
worker. Execution-domain shutdown cancels the consensus task and joins the
log worker and its owned engine threads.

The elected timeout distribution is unchanged. An attributed constructor accepts
a seed drawn from the owning domain's labeled RNG; qualification fixtures can
provide a seed and explicit ticks. No consensus adapter uses a process-global
random source. Limits bound queued work, outbox events and retained apply work;
complete resident-memory and scale qualification remains in the resource and
qualification packages of the delivery plan.

Shared cell-group tick observations distinguish scheduler dispatch from actual
consensus entry. `cell_group_tick_rounds` counts timer or explicit tick turns,
including turns with no ticking groups. `cell_group_ticks_requested` counts their
ticking replicas, and `cell_group_ticks_coalesced` counts requests already pending.
`cell_group_ticks_executed` counts actual RawNode ticks after Ready work drains and
log admission permits progress. `cell_group_election_timeouts` counts nonleader
ticks that trigger election work; it does not count successful elections.
`cell_group_tick_admission_refusals` counts ticks refused by election log admission.
These cumulative node totals retain fixed dimensions and supply no progress or
capacity guarantee for an individual group.

Managed first-group readiness records `first_group_archive`, `first_group_attach`
and `first_group_quorum` duration/outcome observations. They cover archive
authorization, durable local attachment and fresh quorum establishment within the
existing startup deadline. Cancelled phase futures count as abandoned; returned
errors count as failed. Successful attachment still requires fresh quorum and
final catalog revalidation before readiness can succeed.

`RaftTransport` runs on that runtime's execution domain. One persistent TLS
connection per peer and traffic class multiplexes every registered group;
separate control/data listeners, workers and byte/item banks reserve control
capacity. Connections, groups, physical peers, frame/header lengths and decoded
entry counts have finite limits. Incoming bodies are allocated only after a
bounded header has authenticated and matched an explicitly installed route,
local member identity and durable configuration. Unknown groups never create
storage or fetch a bucket object. Each physical peer has separate incoming and
outgoing banks, so full outbound queues cannot consume inbound response capacity.

Between exchanges, a sender retires a cached connection when the preceding
exchange's original I/O window has elapsed. A late reply cannot extend that
reuse window. The next frame opens a fresh connection within its existing I/O
bound, avoiding reuse after the peer's idle timeout. This never retransmits a
failed or uncertain frame; its original delivery result remains unchanged.

Control transmission holds at most sixteen selected frames and refills a slot as
soon as its FIFO authenticated reply and physical write finish. A later held
reply cannot delay that refill. Each selected frame keeps its original I/O
deadline, node/peer reservations and route identity. The reader and writer make
progress together, retaining partially completed I/O across scheduling events;
failed connections close before pending reservations are released and never
blindly replay selected frames. Data transmission retains its separate 16-frame /
1-MiB bounded batches, with oversized frames alone. The control-exchange timer
measures individual selected frames; the data-exchange timer measures batches.
Queue timers remain per frame. Older control measurements used batch timers, so
their exchange counts and means are not directly comparable.

The [control-window measurements](../../../../docs/design/multi-raft/control-window-performance.md)
record the latency improvement, shared-host limits and remaining archive work.

The marker-1 wire uses TLS 1.3 with verified server certificates and no early
data. A distinct HMAC domain authenticates each request and response with the
existing fleet secret, a normal TLS exporter and length-framed inputs. Requests
bind the complete group/history, schema/protocol digest, both node/member/disk/
process identities, a per-connection increasing sequence and body SHA-256.
Responses additionally bind the original request tag and reverse its exact
source/target route. Reusing a response, changing the target or moving a captured
frame to another TLS connection fails authentication. Fleet's existing HTTP
request protocol is unchanged.

`submit` queues without awaiting a slow socket. Its returned `Delivery` proves
only authenticated message admission. The real Raft append response remains a
separate message emitted after the receiver's required persistence; a timeout
cannot manufacture it. Queued send failures report unreachable and snapshot
failure hints while their routing view is still current. The host dispatcher
must retain or report immediate queue refusals. Dropping a delivery does not
refund queued/in-flight work. Peer and node usage counters expose held bytes and
items; permits release on completion, refusal, close and domain cancellation.

Before applying a committed configuration, the replica includes one already-pending
ordinary Ready within existing admission limits, then drains ownership of its
protocol sends so membership revocation cannot invalidate their delivery. Later
ordinary Ready work waits behind this finite fence; an unstable snapshot retains
priority. Send completion only releases ownership: configuration application still
requires its own durable write.

Receiver frame admission validates the current member and bounded message before
queueing it, without waiting for that group's Ready or image installation. Raft
execution validates again against its then-current membership. Queued messages
retain the node request charge and an independent group reservation. With default
runtime options, a group holds at most 32 peer requests and 20 MiB plus 4 KiB of
charged bytes; options document the derived bounds. One held snapshot therefore
cannot fill the default node queue or block another group on the pooled control
connection. Exhausted group/node capacity returns an explicit overload refusal.
Sender unreachable/snapshot-status hints have reserved admission of 256 slots
and 1 MiB. The worker coalesces them to one small record per current member,
preserving failure until execution and keeping the latest ordered snapshot result.
Delivery workers never wait behind local snapshot work. Both hint admission and
execution validate the current member; retired peers are pruned. Queue contention
retries on the owning clock within the transport's existing cancellation/deadline.
Hints execute before deferred bodies once the group is ready. Native immediate
send refusals also retain snapshot-failure hints. Hints never become durable Raft
responses or install acknowledgements.

Eight extra runtime queue slots and 128 KiB admit physical apply/snapshot completion
markers independently of ordinary request saturation. They carry no encoded image.
This lets already owned work settle and release deferred requests even when eight
stalled groups fill all 256 ordinary slots. Ordinary public `step` still waits for
execution; this admission path is private to the authenticated transport. Snapshot
installation and persistence-dependent responses retain their durability barriers.

Group route installation is a trusted membership-controller operation. It must
refer to existing local storage and current ConfState, never initializes a group
and cannot change the persisted membership. Views have monotonic revisions and
immutable schema digests. A process/address replacement shared by several groups
uses the trusted process-view acceptance boundary to replace affected routes,
read grants and pools atomically. A plain group-route update cannot bypass that
physical identity check. Pending callbacks from retired views cannot credit the new
peer or report failures against it. The membership controller and durable remote
identity registry are delivered separately in MR-07/MR-11.

Transport close stops admission and joins its counted resource owners. Execution
domain shutdown also joins their task registry. A retained closed transport
handle does not retain its exclusive runtime claim. Registry poison closes
admission while cleanup still waits for the actual resource owners.
`NodeRaft::start_raft_service`
uses the embedded node's existing execution domain, filesystem and peer secret,
and the node's `raft` storage directory. It supplies infrastructure handles;
namespace/SDK command and query registration remain separate work. An embedded
node shutdown joins these resources even while application handles survive.

Transport qualification uses real TLS sockets and three OS child processes, each
with the production engine/runtime/transport. Their dispatcher supplies opaque
fixture images and controlled peer loss, duplication, reordering and delay. This
does not qualify SQLite, LTX, S3, the complete SDK, workload capacity or production
failure domains.

## Committed archives and S3 output

Command phase observations distinguish local execution after routing
(`cell_command_local`), exact S3 command coverage settlement including internal
native RPC commits (`cell_command_s3_coverage`), command proof freshness checks
including suspended RPC checkpoints (`cell_command_s3_freshness`), individual
fresh output-fence/token checks
(`cell_command_output_check`), and progress waits/rechecks after a retryable
output check (`cell_command_output_wait`). Local execution includes its nested
coverage and output phases; output waiting includes its repeated checks. These
overlapping histograms must not be added together. A retryable check failure is
an observed attempt, not a failed request or missing durability proof. Response
waiter expiry does not complete a node-owned phase; timers follow their actual
future lifetime and distinguish returned errors from abandonment. These static
metric names grant no authority and change no deadline, admission or proof order.

Background archive coalescing uses a bounded window per group. Overlapping
invocations share its first deadline; failures and receipt replays cannot renew
it. A final S3 proof that advances beyond its invocation's admitted position
permits the next invocation to start a fresh cohort, even while older response
or cleanup owners retire. Cohort identity fences their coalescing and progress
hints; all live parents and children retain their group accounting until drop.
This scheduling hint never changes a request deadline or substitutes for its
output proof.

Shared committed apply separates `sql_image_prepare` (image replay or exact local
image recheck, including its persistence), `sql_image_inspect` (opening immutable
SQLite and reading bounded effect summaries), and `sql_manifest_prepare` (the
changed manifest path and its page persistence). These are subphases of
`sql_prepare`, not additive request latency. Errors count in the phase that
failed; unwinding remains abandoned work. Recovery replay does not contribute
to these live-apply phases. No runtime identities or paths enter metric labels.

An already committed, independent successor may share physical manifest
preparation with the current cell. The opportunistic pair never waits for more
work and stays inside the existing 96-page batch bound. Both complete closures
finish the common file/directory barriers before either leaves preparation;
Raft still publishes each exact next-index marker separately. Recovery,
configuration changes and same-cell edits keep their ordinary path.

The prepared successor retains an additional item/byte reservation in the
existing apply bank covering both metadata closures, its input and the shared
page batch. It adds no second image workspace: the successor decodes only
after the first update has released its own, within the same task and under
the first entry's still-held reservation. If that reservation cannot fit,
preparation stays single.
Discardable cached successors are evicted before refusing ordinary apply
admission, fenced on retirement and cleared after worker joins on close.
The live owner may fill one fixed-size hint after emitting the first apply,
including a committed entry whose Apply event has not yet been collected.
It names an exact already committed successor and retains no future body or
image pin. A worker copies that entry and upgrades its optional image pin only
after obtaining the extra reservation; it rechecks the live commit proof and
entry digest. The worker samples this hint after the first image and its effect
summary finish, so commits arriving during image I/O remain eligible. A fixed
anchor outside the physical task retains any late reservation through its
actual join, including cancellation and errors. It never waits for a successor. Stale hints fall back to ordinary
preparation. Consumption rechecks the exact entry/base and actual image/page
bytes; cached metadata grants no execution or serving authority. `sql_manifest_recheck`
measures that page recheck. The `cell_apply_prepared_pairs`,
`cell_apply_prefetch_hits` and `cell_apply_prefetch_evictions` counters distinguish
preparation batching, reuse and discarded work when interpreting the phase
histograms. `cell_apply_prefetch_no_successor`,
`cell_apply_prefetch_admission_refusals` and `cell_apply_prefetch_skipped`
distinguish missing committed hints, optional bank refusal and ineligible or
stale successors. Locally durable uncommitted entries never qualify. Entry
digests keep their canonical protobuf bytes while hashing through bounded
serializer scratch instead of copying the entire entry.

Local execution also exposes `cell_command_prepare`, `cell_command_submit` and
`cell_command_settle`. Preparation includes writer/authority waits and SQL work,
including any intermediate callback checkpoints. Submission includes retries of
the same owned preparation. Settlement includes the committed receipt, exact
reconciliation and any nested output/S3 checks. A duplicate completed during
preparation does not enter submission or settlement. These phases follow the
retained local invocation, so a caller timeout can precede their completion.
They exclude routing and ingress FIFO waits and overlap the enclosing
`cell_command_local`; they are not business latency or throughput samples.

Cell-group checkpoint uploads and independent checkpoint downloads poll at most
two ordered object futures. A ready object can progress without filling the
window. Uploads bound input bytes/chunks before starting their object work and
append confirmed references in source order; downloads feed the physical
receiver in that same order after each exact digest/length/range check. The
existing eight-chunk I/O workspace covers the two futures, transport copies and
bounded channel/source/receiver chunks. Archive operation, source and receiver
admission are unchanged. Error and cancellation paths retain the entered physical
worker's permits, close its channel and join it as before. Conditional PUTs still
require exact GET confirmation, and publication still requires independent
complete recovery and current authority.

An archive tail with no entries retains the complete physical preparation from
that invocation's independent checkpoint receiver after checking its exact cut,
configuration and membership. The receiver still GETs every dependency and
verifies existing local bytes. This avoids a second image/manifest pass over the
same received cut. Nonempty tails replay every entry and verify all final images
and pages. Both paths retain the original source/receiver/replay admission,
cancellation, physical ownership and publication/response authority checks.

`host_archive.rs` owns a bounded window of archive producers and one exclusive
verification workspace per node. `RaftArchiveOptions::max_producers` permits
one to four concurrent publications across distinct cells (default two). A
slot stays occupied from capture through completion, preventing duplicate
publication of one cell. Object I/O overlaps; physical replay remains serialized
by the verifier owner. SQL workers capture immutable published image/engine cuts;
`archive/mod.rs` performs bounded object I/O and physical verification, and
`manifest.rs` describes complete snapshot/tail/dependency sets. A conditional
head advances only after referenced bytes are read back, validated and replayed.
Lost object/head responses are reconciled by exact reads. The supplied
`Bucket::raft_store` binds the bucket prefix and its conditional-write client.

Cold groups publish an explicit canonical-empty archive containing the durable
configuration, membership/fleet guard and history/schema bindings. Its snapshot
image, snapshot object and final image are required null fields; tails and
dependencies must be empty. Missing fields, a half-present image/object pair,
zero-TXID image markers or retained payloads refuse validation. A missing SQL
publication of applied data cannot be captured as empty.

The bounded producer scheduler includes these cold groups. Empty capture creates
no SQLite image or payload object. `restore_state` returns `None` for the verified
empty state and never deletes existing images; image-only `restore` refuses it.
The authenticated S3 seed path installs an empty snapshot under the same actual
learner, quorum, process and membership checks as an image seed. The first SQL
write establishes a complete archive snapshot. Empty metadata supplies neither
live quorum nor activation/removal authority.

Each admitted publication batch runs on an execution-domain blocking worker
that drives its asynchronous object I/O. Snapshot file disposal during retry,
failure and completion stays on that worker, keeping the host driver available
for request admission and Raft work. The existing producer limit bounds worker
count; capture reservations remain charged through physical cleanup, and the
driver joins publication workers before releasing their slots during shutdown.

`RaftArchiveOptions::max_blocking_jobs` separately bounds local archive
encoding/verification jobs across every producer on the node (one to four,
default one). Captured publication clones and the verifier share this admission;
resident archive instances retain their original host for foreground recovery.
The adapter preserves the injected filesystem, clock and executor. It submits a
physical job only after admission and moves the slot into that job, so canceling
its waiter cannot refund an executor-queued or running operation. Shutdown
refuses queued admission, then joins entered work through the ordinary domain
owner. `archive_physical_admission` reports the new admission wait, and
`archive_physical_queue` reports the subsequent executor wait. Existing producer
and memory bounds still apply. This does not cap object-store bandwidth or
guarantee foreground latency under a saturated shared filesystem.
Capacity wakeups do not reserve slots for unpolled read-ahead futures. A polled
request claims a slot immediately before dispatch; release publishes capacity
before waking waiters. This avoids a cycle in which a bounded receive window
reserves the slot needed by its caller's intervening append or source read.
The dispatched job still owns its slot through cancellation and physical finish.

Quorum commands settle after commit and durable image publication. S3 commands
also need an archive proof covering that exact command. The namespace minimum is
persisted in the receipt; stronger retries wait without executing or proposing
the business command again. Archive completion advances only its captured local
history prefix. It does not import another member's applied progress or create
membership/leadership authority. Snapshot installation and fresh-member recovery
remain separate operations.

`RaftHostOptions::archive` configures `RaftArchiveOptions` and `ArchiveLimits`.
Defaults allow two retained cell cuts across capture and publication, with up
to two compatible cells per immutable-object batch. Each cut reserves 4 MiB of
captured log bytes (8 MiB node-wide by default). Logical objects are bounded at
128 MiB and each cell recovery set at 256 MiB, 32 tails, 1,024 tail entries and
128 dependencies. `max_batch_groups = 1` selects independent publication;
`max_producers` still bounds all retained cuts. A completed capture waits at most
5 ms for a companion capture before it becomes eligible for publication.
`ArchiveLimits::max_tail_image_ratio` also bounds the projected encoded tail
bytes relative to the current image's uncompressed length (default 2; accepted
range 1–128). Crossing that ratio selects a new snapshot before the hard
tail-count or recovery-set limit is reached. It bounds repeated history reads
and replay for small images while allowing short tails for large images.
Higher ratios trade fewer snapshot writes for more retained-history work.
Size-triggered rotation physically verifies the complete eligible extension,
including intermediate updates, before replacing its tails with a snapshot.
It then validates the new recovery proof before advancing the head. Changing
this producer policy does not invalidate an existing archive.
`ArchiveLimits::max_replay_images` additionally limits the complete private images
sealed by a successfully verified materialized recovery set (default two;
accepted range 1–4,096). A tail exceeding this budget is physically verified
before a fresh base replaces it. Only the fresh base's independently confirmed
proof may advance the conditional head. An exact same-cut publication can also
checkpoint an existing expensive tail; an older capture never replaces a newer
head. Missing/corrupt selected objects and invalid intermediate states still
refuse publication. Memo hits retain the work of their exact prior physical
proof and cannot hide a costly tail.
The `replay_complete` trace includes `verified_restore_images` and
`verified_restore_image_bytes`, the count and summed logical lengths of those
outputs under this verifier's apply limits. These describe verified restore
work, including on a memo hit; they are not newly executed I/O on a hit, measured
device bytes or a time guarantee. A destination with stricter batching limits
can require more passes. Existing archives remain readable, and a newer head
observed through an older capture is returned only after its ordinary checks.
New callbacks reserve against 256 MiB of unarchived log/image admission and 4,096
data-bearing entries. Protocol entries consume bytes too. Existing duplicate
lookup remains available under backpressure. Incoming replication also has the
transport/log/per-image hard bounds; this cap is not total process or disk usage.
The node capture bank reserves `max_producers * max_capture_bytes` across at
most `max_producers` cuts. Each producer retains its own bounded recovery sets;
their aggregate memory scales with this explicit concurrency limit. All
producers share cancellation and are joined before the single replay workspace
is released. Setting the limit to one retains serial publication.
Recovery reads overlap at most four objects. Each may temporarily retain an
8-MiB containing bundle while selecting its logical object, so archive seed
admission reserves an additional 32 MiB above the logical recovery-set bound.
The reservation remains held through physical extraction after cancellation.
This does not change the logical archive format or its accepted size limits.

Retained log/image charges are reused for the same group cache, durable cache
revision and archive position. Storage publishes the revision under its cache
write lock after a successful sync; append, replacement, apply and snapshot
changes therefore invalidate prior accounting. Each admission still checks
closure, cache poisoning and current pending reservations. This avoids walking
unchanged histories while preserving the existing admission decisions.

The producer gathers at most two due cuts from the same namespace. Small snapshot
and tail uploads can share a content-addressed bundle under the namespace archive
prefix. A bundle is at most 8 MiB including its bounded index, and also fits each
member's object limit. The coordinator uses a 5 ms coalescing deadline for a
second ready payload; lone or large objects use direct publication. Dependencies, manifests
and conditional heads remain separate. Successful cuts with newer backlog become
eligible immediately; failed attempts retain the configured retry delay.

The marker-1 index binds cluster, namespace, cell, group, incarnation, namespace
root, birth, schema, object kind, exact term/index range, offset, length and
payload checksum. Ordered, non-overlapping members partition the body exactly.
Recovery verifies the complete bounded bundle and selected member before replay;
a foreign member or corrupt byte cannot supply a successful recovery set. Each
cell supplies its own verified physical replay projection before its head CAS.
A node-owned memo may reuse an earlier successful replay of identical inputs,
as described below. Partial publication across members is allowed; no cross-cell atomic
commit or shared durability proof is claimed. Batching can retain two complete
recovery sets; resource reservations are not a physical RSS qualification.

The current marker-1 protocol identity is
`cellar-raft-ltx-1/members-1/seeds-1/s3-1/repairs-1/nodes-1/bundles-1/images-1/config-tails-1`. Use a fresh
experimental namespace/prefix and local state. Earlier measurement evidence keeps
its original executable and storage format; no migration reader is provided.

Archive captures have an independent budget from command/query output. Reads
have one 10-second deadline including their stream. Recovery material uses at
most four concurrent object reads, collected in manifest order. Each object's
declared length is checked before body allocation, preserving the validated
aggregate recovery-set budget. Error or cancellation drops all pending reads;
digest, coverage and physical replay checks still precede head publication.
Extending a tail uses validated manifest metadata for planning and downloads
retained payloads once during complete final verification. Reusing a covering
head still downloads and physically verifies its material. Snapshot rotation
also checks the prior payloads before replacing them, preserving refusal of
missing or corrupt prior history.

Fresh snapshot uploads retain their anonymous source after exact conditional
read-back confirmation of every part and index. The SHA-256 of the actual
uploaded stream must equal that source's encoded digest. This private proof can
supply the same bytes to full physical validation and independent destination
replay without downloading the producer's own parts again. It remains bound to
the exact snapshot reference and complete image state. Source scratch admission
stays charged until the recovery set's last physical owner drops; failed
confirmation or replay returns no new head proof.

The verifier keeps one fixed SHA-256 key for its last successful physical
replay. It binds scope/root/birth/schema, the actual encoded base identity,
base/final image states, policy bounds, all ordered data-bearing entries and
verified dependencies. Configuration-only entries and logical cuts are excluded
from this SQL projection. They still undergo complete current configuration and
member-binding validation.

A recovery-set constructor records two private fingerprints only after its full
source decode, object checks and metadata validation succeed. One is the physical
projection; the other binds the complete manifest/reference, current cut and every
entry, including configuration/context bytes. Before lookup, the verifier
recomputes these fingerprints over bounded resident material and rejects changes
since validation. Metadata streams into the hash without another serialization
buffer. A hit needs no new destination or repeated full snapshot scan; the
current set's constructor already verified its source. Each publication still
reloads and authenticates its exact remote dependency closure. Missing/corrupt
objects cannot be hidden or repaired by the memo.

First use or changed physical inputs still require full independent destination
replay, sealing, retirement and cleanup before the key is recorded. The scratch
store stays empty between successful verifications; any physical failure
quarantines it before lookup on later calls. New verifier owners start empty, and
only one history's key is retained. The key owns no image, file, grant, remote
retention capability or activation authority. Receiver restoration always
performs its own physical seal. The existing `replay_complete` trace adds
`reused` and `image_bytes` to distinguish the performed work. This optimization
changes no wire marker or namespace protocol identity.

Part publication overlaps at most two conditional writes/read-back confirmations
per producer. Source reads and the whole-stream hash remain ordered; the index
retains source order even when confirmations finish out of order. Each part's
owned buffer moves into its upload, avoiding additional complete-part copies.
The window's PUT/read buffers fit the existing physical working-memory
allowance, independently of logical image size. A failure stops new part
admission and drains entered confirmations before releasing the source. No
index/head is exposed on failure, and independent destination replay remains
required. `raft_archive_phase` logs distinguish encoding, confirmed upload,
material download, physical replay and exact head confirmation; they are
observations, not new publication proofs or recovery-time guarantees.

Root extent publication first reads and hashes each object not already verified
through the previous root in this same head-CAS attempt. A valid object needs no
local source read or conditional-create upload. Only explicit remote absence
permits an upload; failed reads and corrupt objects refuse confirmation. New
uploads still require exact read-back, including after a lost PUT response.
The captured engine must remain open, and selected-history verification still
precedes any repair of unselected material. No HEAD, filename or earlier success
substitutes for current byte verification.

These probes run before allocating source buffers, within the existing
two-object window and physical memory admission. Failures drain the entered
work before returning. `root_upload_confirmed` reports `existing_objects` from
fresh probes, `uploaded_objects`, and `reused_objects` from the already verified
previous root. Empty-store publication pays an extra absence request per object;
measure the tradeoff on the deployment's store rather than assuming a recovery
latency improvement from fewer retry uploads.

Native replicas coordinate publication for actual images of at least 64 MiB
through a bounded conditional `publication` record beside the cell archive's
`head`. It is an advisory scheduling hint, with no cell ownership or durability
authority. Each boot binds its publisher identity to node, disk and process.
Acquisition, renewal and release use exact conditional versions and reconcile
lost replies by reading back the complete desired record. A late publisher
cannot release a replacement's hint.

`RaftArchiveOptions.publication_stale_ms` defaults to 5,000 ms (100..=60,000).
Competing replicas age unchanged versions on their own monotonic clocks; no
shared wall clock or lease timestamp is required. Renewal requires completed
data I/O, so a live but stalled publisher cannot keep peers waiting forever.
The renewal future joins entered I/O before the producer returns. Released
records permit immediate acquisition. Missing, malformed or unavailable hints
fall back to ordinary publication; they cannot relax data validation. Small
images avoid this scheduling traffic. Covering heads still require independent
material reads and physical replay on every replica. This reduces duplicate
snapshot creation, but does not remove full-image scans or qualify an RTO.

A newer protocol/configuration cut may rebind an existing full snapshot index
when its complete image state, including epoch, TXID, checksum, geometry and
digest, is unchanged. The producer first downloads and validates the prior
recovery closure, then conditionally writes and reads back an index reference
for the new exact position. The manifest uses the newly captured durable
configuration/member bindings. No image parts are uploaded on this path.
Missing or corrupt prior material remains a refusal. Full physical validation,
independent destination sealing and head CAS still gate publication; ordinary
recovery continues to download and verify every selected part.

Bounded tails may also contain committed Raft configuration entries between
ordinary SQLite updates. The manifest carries separate base and final
configuration/member states. Recovery uses Raft's configuration changer and the
same revision-bound member intents as live apply to replay simple changes,
joint consensus and joint leave; its exact final state must match the manifest.
Learner node/disk identities, join positions and retired-ID watermarks remain
bound to the committed entries. A data update followed by learner admission can
therefore retain the existing snapshot instead of uploading another full image.
Tail count, byte and image-ratio limits still force checkpoints. Prior payload
verification, complete image replay and independent destination sealing remain
required, so this change alone does not eliminate full-image recovery work.
Missing final-state fields are refused; this is a format-1 hard cutover under
the protocol identity above, without an earlier-format reader.

`archive/replay.rs` materializes bounded batches into a private image and seals
only each batch's final generation. Every intermediate image still passes its
full SHA-256 and checksum proof. Batches retain at most 64 decoded envelopes or
4 MiB of encoded entry bytes, splitting sooner at the destination's aggregate
file/page/byte limits. A larger valid envelope runs alone under its existing
per-entry limits. Snapshot bytes are borrowed from the recovery set. Image
shrink boundaries also end a batch, preserving the disk capacity required by
entry-by-entry replay before a later growth. No intermediate image becomes an
activation or acknowledgement proof.

Failed archive attempts retry after 100 ms. Shutdown cancels I/O and joins
blocking work, then releases the workspace before returning. Startup reclaims
verification copies under their
exclusive owner and preserves the authoritative engine image before retiring
unreferenced application generations. Live pins survive retirement. Capacity
pressure can defer an already committed apply while retaining its original
runtime admission; it cannot acknowledge before publication or discard its only
recovery path. Host configuration requires compatible execution/apply/archive
limits. Native snapshot recovery requires at least six generations and eight
maximum-image copies. The explicit non-compacting profile with
`enable_snapshots = false` retains the three-generation/four-copy admission floor;
it cannot recover through native snapshots.

The default logical image limit is 64 MiB. For a larger fully materialized
image, configure every replica with
`config.with_materialized_image_limit(256 * 1024 * 1024)?` before
`NodeRaft::start_raft_cells`. The opt-in maximum is decimal 10 GB
(10,000,000,000 bytes). This method coordinates
execution, apply/decoder geometry, snapshot and archive sizes, generation disk
admission, archive scratch space and transport working-memory reservations.
It preserves the independent per-command envelope limits. Larger encoded-body
allowances alone cannot admit images beyond `max_snapshot_image_bytes`; S3
recovery also checks `max_seed_recovery_bytes` before reading its complete set.
Defaults retain the previous memory and disk bounds.

This materialized path still copies and hashes complete images. Snapshot files
and object parts use bounded I/O and explicit scratch admission. The native
materialized RustFS and direct-peer drills pass at 9,999,998,976 SQLite bytes
with owner/local state loss, replacement-local new writes, restart and receipt
verification on the documented two-volume layout. The
[qualification record](../../../../docs/design/multi-raft/10gb-implementation.md#current-qualification)
states its scope, timings and remaining fault/capacity checks; it establishes no
recovery-time guarantee. The
[large-cell recovery plan](../../../../docs/design/multi-raft/large-cell-recovery.md)
specifies incremental immutable roots, bounded transfers, warm promotion and
verified demand loading for fast cold activation, targeting Cloudflare's
10 GB (10,000,000,000-byte) per-object SQLite storage quota. The owning
`native_raft_large_images` test crosses 64 MiB through command execution,
leader takeover, object-store seeding onto an empty worker and subsequent writes.

The [archive audit](../../../../docs/design/multi-raft/archive-audit.md) records the
proof boundary, resource contracts and qualification scope. Run the owning
`native_raft_archive` target for native SDK durability, store faults, isolated
restore, retention and three-voter failover. It does not qualify physical S3,
power loss, production scale or automatic member restoration.


## Native snapshots and member recovery

`snapshot.rs` supplies bounded source capture, full LTX encoding, ordered chunk
assembly and destination generation sealing. Marker-1 descriptors bind the full
cell history, immutable birth/schema, index/term, canonical ConfState, exact image
marker and encoded payload length/digest. Unknown fields and noncanonical metadata
are refused. A source package pins its generation through transfer/checkpoint
sync; a download creates no Raft authority. A prepared image produces a completion
only for the exact runtime ticket and becomes public only after the corresponding
engine snapshot and applied marker are observed durable.

`ImageApplier` retains the snapshot generation independently from the latest
applied generation, including across restart and newer data publications. A new
durable checkpoint replaces the old reference; reader/transfer pins continue to
protect retired bytes. Snapshot encode/download operations belong on the owning
blocking domain. `host_snapshot.rs` schedules native checkpoints, source captures,
downloads and publication; `snapshot_transport.rs` supplies member-only bounded
pulls over separate TLS data connections. Explicit fresh-learner peer seeding is
implemented below. Exact-reference S3 seeding and public joined-node restart are
also implemented. Seven installed-replica snapshot cuts and eight fresh-learner
cuts for each of peer and S3 recovery cover process-kill boundaries. Automatic
placement and repair remain MR-11. The owning verification target is
`native_raft_snapshot`; source-pinned qualification lives in the
[snapshot audit](../../../../docs/design/multi-raft/snapshot-audit.md).


`RaftRuntime::checkpoint` admits metadata and a verified pin into a dedicated
storage phase; encoded image bytes stay outside consensus queues. Busy Ready/apply
state is refused promptly. `Checkpointed` follows sync and the monotonic retained
reference handoff, including while closing. Prospective references preserve image
bytes across uncertain I/O while the previous durable reference remains protected.
Stale retirement cannot revoke either reference. Physical incoming completions
carry the same no-I/O handoff capability bound to their exact ticket and digest.

Empty/configuration-only snapshot descriptors carry no image or encoded payload.
They preserve configuration/index/term without allocating a SQLite database; the
first committed LTX update can subsequently establish the initial image.
`recovery.rs` validates coherent engine-selected reference sets before startup GC.
Native checkpoint scheduling defaults to one cut per 256 applied entries. When
the aggregate durable log cache reaches half its byte capacity, eligible groups
above an average share also checkpoint before reaching that entry count;
short histories also checkpoint once their complete applied cut has confirmed
object-store coverage. `RaftHostOptions.archive_checkpoint_ms` defaults to 1000
and coalesces successive archive-driven checkpoints per cell; zero disables this
trigger. Checkpoint selection rotates across groups sharing source admission.
A queued archive-driven capture rechecks its confirmed upper bound before
encoding, so later apply cannot silently compact beyond that proof. S3 PUT
completion alone cannot trigger this policy: the existing physical replay and
conditional head confirmation must advance local archived progress first.
The synced checkpoint retains its verified local image for lagging-follower
snapshot transfer and restart; the object-store snapshot plus tail remains the
independent recovery set. Neither raw object upload nor physical purge grants
votes, acknowledges uncommitted entries or permits deleting a live engine.
The entry-count and cache-pressure triggers retain their local-snapshot contract
even when S3 is unavailable. `checkpoint_entries = 0` disables all automatic
compaction. The host pins and registers
the exact requested source cut before sending `MsgSnapshot`. The receiver validates
the descriptor against its local ticket and fetches ordered chunks. The SQL
owner requests sealing from the receiver's registered file worker. It waits for
`SnapshotInstalled` before publishing the image and
releasing waiting reads. A snapshot arriving during older physical apply is
aborted so that owner can complete before a fresh transfer. Late completions cannot
authorize the new ticket. An authorized install must instead be joined.

Snapshot bodies have separate node admission: one source capture/lease and one
receiver. RAM admission covers bounded codec/wire windows; file-backed bodies
and image generations have separate disk admission. Neither consumes command/query
output budgets. Defaults allow 128 MiB encoded,
1 MiB chunks, a 30-second whole-transfer deadline and the existing five-second I/O
idle deadline. Source leases also bind the current member/process route; source
pins survive checkpoint replacement until the lease completes or expires. Empty
snapshots need no body lease or socket. Delivery failure only releases the matching
source lease; it never proves install. TLS framing authenticates both directions,
the descriptor digest, full physical route, transfer/offset and payload digest.
Revisions and membership are rechecked throughout a transfer. Public status
includes the durable checkpoint boundary without granting any authority.

Peer snapshot and fresh-learner downloads reserve two payload windows before
reading bodies, allowing the next authenticated chunk to arrive while the
previous chunk is written. One registered blocking worker owns the scratch file
through assembly, sealing and discard. Network buffers and file work share the
same memory charge; cancellation refunds it only after their last owner drops.
The transport joins that worker and its stop observer, including when a caller
retains an unpolled download or an assembled handle. The SQL owner still owns
installation/publication authority. No image-sized buffer or worker per cell is
introduced. Native file adapters read and append each admitted window directly; injected
providers retain their bounded fallback and uncertain writes poison the download.

Transports configured for images of at least 256 MiB select Buffered codec I/O
for admitted source encoding and destination verification. With 1 MiB wire chunks,
the codec and wire allowance is 16.25 MiB per active transfer; smaller transports
retain Compact and a 9 MiB allowance, including the one-extent/metadata floor. These are bounded reservations,
not eager allocations or image-sized buffers. Standalone snapshot helpers retain
Compact defaults. Both profiles produce identical encoded identities and require
the same complete physical verification before installation.

The native recovery drills isolate a follower until its leader has compacted the
missing prefix, then require physical snapshot installation and an AtLeast query.
Other drills interrupt ciphertext after the handshake and initial chunks, require
retry without blocking a second group's writes, and join shutdown while a partial
transfer remains held. Followers execute no business callbacks. Startup refuses
inadequate restore admission before creating catalog objects or member storage.
Replacement identities after disk loss require the separate committed learner
binding and fresh-quorum seeding path below.

`SnapshotPackage::retained` captures the exact durable checkpoint requested by a
transfer, even after a newer image becomes applied. It verifies the selected
descriptor and re-encoded payload; a replaced checkpoint is refused. A captured
package pins its bytes through subsequent checkpoint replacement and reclamation.
Empty checkpoints retain no image or payload.

The default logical image ceiling remains 64 MiB; configured quotas extend to
decimal 10 GB independently of command/delta limits. Full LTX framing, index
entries and compression overhead can exceed the logical size, so the default
snapshot, native image-restore and archive object budgets allow 128 MiB of encoded
bytes. Larger cells need explicit image, snapshot, memory and disk admission.
Configuration refuses budgets below a conservative full-snapshot bound before
member storage opens.
The component fixture transfers an exact 64-MiB incompressible SQLite database
and restores its newer archived state after deleting both local node directories.
It uses the in-memory object-store adapter; it does not qualify physical S3 or
authorize replacement membership.


## Fresh-learner seeding and retained restart

A shared-group membership change commits the learner's member ID, node ID and
disk lineage. The seed service authenticates the exact source and target
processes over TLS and selects a complete group checkpoint at a safe
ReadIndex cut. The grant binds the checkpoint, learner, engine owner and
deadline. Bounded transfer admission and the checkpoint lease remain held
through entered physical I/O.

A managed S3 seed uses an authenticated grant for the exact immutable group
archive. Missing or corrupt objects refuse startup. The target restores and
verifies the complete root before syncing its native checkpoint with vote
zero. The permanent member claim must confirm before runtime attachment.
Retained startup reopens the synced local state and reconciles the same claim.
A claim with missing local stable state refuses startup.

See [shared-group snapshots and recovery](../../../../docs/design/multi-raft/cell-groups/protocols.md).

## Zero-quorum disaster recovery

Whole-group recovery uses the range directory to prepare and fence an exact
`CellGroupRecoveryRequest`. An external `DisasterFenceAuthority` must permanently
stop the old deployment and revoke its ability to restart. The authority binds
its evidence to the recovery request before publication can select a fresh
history. A persisted intent closes old admission during retries.

Recovery replays the selected complete checkpoint and log tail into fresh
member storage. The destination restores cell images, receipts and client
floors before it can form a quorum and activate. Quorum acknowledgements beyond
the selected archive cut are outside that recovery point. See the
[cell-group recovery protocol](../../../../docs/design/multi-raft/cell-groups/protocols.md).

## Committed repair plans

`RaftCellHandle::begin_repair`, `advance_repair` and `repair_status` expose a
configuration-owned three-voter repair sequence. The immutable plan ID/payload,
policy revision, basis configuration, replacement binding and phase persist with
ConfState/applied markers. Phases are learner seeding, explicit joint promotion/
removal, completion, or abort while still an unpromoted learner. Outgoing members
remain through leave-joint; promotion checks actual leader matched progress.
Status is an observation, without S3 output or fresh activation proof.

Retries reconcile the same retained plan, including a lost/unpolled response.
Stale/rebound intents append nothing. Aborting consumes the fresh member ID;
retired IDs remain unavailable. Generic configuration changes cannot bypass an
active plan. Complete/aborted status remains as a bounded last-plan record while
later ordinary configuration changes proceed. Snapshots and archive manifests
carry the same state; active phase/configuration mismatch refuses recovery.

`cellar_logic::raft_placement` selects bounded deterministic replacements from
fresh compatible capacity, pools and failure-domain policy. It excludes occupied,
draining or full targets, accounts for the limiting group/storage utilization,
and never grants membership authority. Missing/stale samples alone establish no
failure. Existing plans and joint states must be reconciled first. The controller
and inspection/process-view integration remain MR-11 work. Explicit native
APIs and their tests do not establish automatic redundancy repair.

### Registered standbys

`RaftCellPlacement::Standby` registers an existing history/class without creating
a group or SQLite image. It can resume its previously initialized joined member
on restart. Retired or conflicting local state is retained without admission.
A standby is not an initial birth member or a query router.

`RaftCellHandle::activate_learner` accepts the intended member and a trusted source
endpoint as hints. Before initialization it checks local state and permanent
claims, then obtains the existing fresh-quorum peer/S3 seed grant. It seals the
image on the existing SQL owner, atomically initializes the existing node-wide
engine with vote zero, reconciles the permanent claim and attaches the runtime.
Only then does a shared one-way local member slot release retained handles.
The slot cannot rebind a handle to a different member identity.

One initializer per node bounds work in addition to the existing source/receiver
body reservations and SQL queues. Network/catalog attempts retain the caller's
original deadline, capped by the configured seed deadline. Dropped waiters do
not own submitted initialization or physical SQL work. An unavailable response
may follow initialization; retry the same target identity. Failed attachment
refuses admission and preserves stable bytes for restart. Available S3 and a
cached learner plan do not replace a fresh quorum grant.

Native tests cover a held transfer with a dropped waiter and retained handles,
pre-admission/no-claim refusal, S3 activation and target-first public restart,
quorumless S3 refusal, later promotion/replication and joined shutdown while a
transfer remains held. These are explicit local activation APIs; controller
scheduling and automatic repair remain open. Node-directory distribution and
authenticated inspection are implemented above.

`RaftCellHandle::replication_status` returns bounded leader-local matched
positions and recent activity. These are observations, without apply or quorum
proof. `transfer_leadership` requests movement to an existing voter at an exact
term and configuration revision. The serialized owner refuses lagging or
inactive targets, learners, joint configurations, active repairs and competing
transfers. Ordinary peer frames cannot request a transfer around these checks.
Success means the request was admitted; callers must observe the new leader
separately. An unavailable response does not establish whether movement occurred.

The dependency-free leadership planner checks fresh node load and applied/matched
progress, respects a minimum interval between attempts, and uses an exact
capacity-weighted deadband. Normal balancing must lower peak utilization without
reversing the nodes' load order. Draining bypasses the load threshold while
preserving target eligibility. Native tests cover refusal while a follower is
isolated, caught-up movement after healing, subsequent writes/reads and refusal
during an active repair. Complete node-load collection is available through
inspection; automatic balancing remains open.

The internal fingerprint includes fleet enrollment/lifecycle, image publication
origins and configuration tails. The [protocol identity](../../application/consensus/protocol.rs)
records its complete value; numeric format markers stay 1. Current birth records
require an explicit nullable `cancelled_by` field, and managed group records
require their fleet guard.
Earlier roots/state have no compatibility reader. Use a fresh experimental
namespace/prefix and local state. The earlier MR-10 evidence retains its exact
historical protocol and source scope.

## Shared-group registered command boundary

`CellGroupSqlPool::stage_registered` dispatches a namespace's compiled `RaftClass`
on the existing fixed SQL workers. The selected route and private-image options
must agree on the full class schema. Operation contract, normalized input digest,
inbox authentication and reserved system-client checks precede receipt lookup,
including duplicate retries. The callback receives the exact logical `CellHistory`
from the execution authority. Prepared output follows the existing proposal,
publication and receipt-settlement path; it is not a committed response.
Registered input bytes are retained within the producer budget while queued or
executing. Cancelling the waiter does not release the physical producer.

Private command SQL capture remains on that worker. Immutable image verification
and persistence then run on a bounded execution-domain owner, shared by registered
commands, native RPC final results and Storage checkpoints. The original cell
lease, byte budget, captured input, image pins and log reservation remain held
until entered I/O joins. Only typed physical inventory contention retries that
same input within the original deadline; it never replays SQL or a callback.
The SQL owner rechecks the exact producer, engine, route, term and execution
authority before adopting the image and exposing a prepared proposal. A pending
checkpoint cannot park its writer. Cancellation/closure joins physical preparation
and retires an unsubmitted preview before releasing its custody. Private writer
opening and enrollment still run on SQL workers; this is not a general guarantee
that all filesystem work is off those workers.

`CommandContext::identity()` and `RaftEffectTarget` now use `CellHistory` without a
physical group ID. Alarm clients, outbox lane identities and signed requests use
that logical history; normal group reassignment preserves them, while a new cell
incarnation separates them. Signed effects use canonical marker-1 logical-history
records and distinct `cellar-cell-delivery-*` domains. Old group-bearing records
and old signature domains refuse. The full class manifest uses the
`cellar-cell-class-1` domain, so this identity change cannot silently reuse a
previous namespace schema. There is no migration reader.

The temporary single-cell host projects its actual logical binding into
`CellHistory`; the shared command path does not manufacture `GroupScope` values.
Registered shared queries use the boundary below. Catalog/SDK routing, shared
effect scheduling and transfer qualification remain separate work. These APIs do not by themselves complete the production cutover.

## Shared-group registered query boundary

`CellGroupSqlPool::query_registered` consumes the invocation's `CellReadAuthority`
and dispatches a compiled query on the existing workers. Operation names and
input are bounded before queueing; retained input and output use read admission.
The worker checks the operation kind, contract and full class schema before
opening the selected immutable image. The same owner retains deadline, SQL
interruption, cancellation, panic containment and joined shutdown behavior.
A cancelled receiver cannot release a still-running callback or its image pins.

`QueryContext::identity()` exposes logical `CellHistory`. On this shared path,
`version()` yields `QueryVersion::Cell` containing the exact selected
`CellVersionObservation`: mutation sequence, image commitment and decision witness.
The returned `CellSqlQueryResult` retains that same observation for token issuance.
Advancing another cell's group log position cannot relabel the selected version.
A previously pinned image may remain a coherent historical read after publication.

The temporary old host invokes `invoke_group_query` and supplies an explicit
`QueryVersion::GroupCut`. It cannot supply or infer a logical mutation sequence.
This in-memory staging observation is not a persisted-format reader or a final
runtime choice. CG-16 must remove that variant and constructor with the old host,
leaving the selected cell observation directly exposed by the final query context.
Catalog/SDK dispatch into these workers remains required before public cutover.

### Catalog-bound query dispatch

`CellGroupDispatcher` binds one registered namespace directory, compiled class,
version-key set and execution domain. Its clones share a bounded invocation bank;
there are no per-cell worker pools. `query` freezes the operation, input and
consistency before discovery, normalizes retained input capacity and charges both
the retained request and one physical input copy. The canonical fingerprint binds
logical cell identity, invocation ID, contract, input, consistency/token and routing
limits. A non-cloneable `CellQueryInvocation` uses the existing
`CellRoutingSession` for initial lookup, cached routes, retries and confirmed
redirects. The original absolute deadline and total attempt count never reset.

Each attempt is consumed before asynchronous execution. A caller must explicitly
retry after losing or cancelling a response. The local destination must use the
same execution-domain clock, and its read authority must match the entire
catalog-confirmed route and logical cell. The existing SQL pool checks engine and
schema ownership. AtLeast tokens are verified against the configured keys, exact
cell history, schema and current captured-domain wall time. The response retains
SQL output admission and signs the actual selected observation. Catalog mapping
alone cannot manufacture a leader, group attachment or read authority.

Cancellation can release the invocation's reservation; entered SQL still owns its
input, image pin, worker and independent admission until physical cleanup joins.
A timeout includes discovery, authority selection, callback execution and output
signing. Cross-host transports must translate a remaining deadline through their
own bounded request protocol; unrelated monotonic timestamps are refused here.
This is the local query dispatch integration boundary. Command/enrollment
invocations, transport selection and replacing the public SDK's old host binding
remain required; it does not complete CG-04 or the public cutover. Group topology
fencing is still owned by the later transition tasks, not by directory metadata.

### Catalog-bound command phases

`CellGroupDispatcher::command` captures a complete immutable command invocation,
including the caller's stable command identity/retry window and domain-owned time
and randomness. Its fingerprint and original deadline include that capture. The
same namespace/class binding and shared invocation admission used by queries also
bound commands. Current shared-group command dispatch requires both the request
and namespace minimum to be Quorum. S3 refuses with `UnsupportedCapability` until
CG-06 supplies a real complete-group archive proof; no acknowledgement is lowered.

`CellCommandInvocation` exposes preparation, provisional submission and settlement
as distinct phases for the production controller. Before entering SQL it retains
its originating runtime, pool, exact route and fresh preparation IDs. Cancelling
preparation loses only the response. Resuming retrieves that same worker-owned
producer, even if a routing retry selects another member. A catalog redirect never
releases an unresolved producer or runs its callback at a second destination.
The controller must retain invocations independently from ingress response waiters.

Submission uses the existing shared acceptance/seal state and original SQL
ownership. Repeated acceptance cannot append twice. An exact pre-append rejection
seals every clone before cleanup. Settlement reads the original receipt through
current applied authority; same-term absence stays uncertain. Only the existing
strictly newer applied-term proof can produce `NotCommitted`. A subsequent
preparation uses fresh physical IDs with the same logical command and captured
inputs. Lost duplicate/settlement responses may use registered receipt lookup with
new command execution disabled. On a follower, a missing local producer still
requires routing to a leader for that fallback; it is never evidence of absence.

Returned `CellCommandResponse` retains SQL output admission and signs the selected
cell observation. Acceptance itself is never a response carrying durability.
Deadline checks cover each phase and output delivery. Errors retain the command
ID and an explicit ambiguity bit; a deadline, lost reply or redirect is not a
non-commit proof. Dropping the invocation never releases its worker's unresolved
producer. The node controller still needs to own these phases through ingress
cancellation and drive shared transport/apply/completion events. Enrollment routing,
that production integration and final public SDK replacement remain unfinished.

### Physical-group peer transport

`RaftTransport::start_shared` starts directly on `CellGroupRuntime`; it never
constructs the old cell-scoped runtime. Physical routes use
`GroupRoute<GroupHistory>` and `RaftPeer<GroupHistory>`. Installing a route checks
an existing group, selected schema, committed member/disk bindings, local process
and listener addresses. It creates no storage or Raft membership and grants no
serving authority. Unknown groups and unsupported complete-group snapshots refuse.

Physical groups share the existing per-node TLS connections, control/data lanes,
pipelining, bounded byte/item banks and joined shutdown. Group routes share the
same configured group limit with temporary old/query routes. Node-view refresh,
fleet revocation and pool pruning include physical routes. Query/inspection grants
cannot replace conflicting physical-group endpoints. Queue admission, I/O and
observer delivery recheck exact route/process and committed membership. A delivery
response acknowledges receiver queue admission, never append, commit or apply.
Failed sends report bounded unreachable hints without fabricating Raft responses.

Marker-1 peer frames now carry an explicitly typed history under a new protocol
digest. Physical frames contain group history without a cell key. Old untagged
scope frames refuse; there is no compatibility reader. Both directions bind full
history, member, node, disk, process, schema, sequence, payload digest and TLS
exporter through the existing authenticated frame machinery. The temporary
`TransportRuntime::Legacy` and typed cell-history frame arm support the old host
only during integration; CG-16 must remove them with that host. They are not a
configuration switch or an alternate final serving architecture.

The transport retains its exclusive runtime claim until physical workers and
sockets exit, including cancelled close waiters. A replacement may start only
after that join. Complete-group snapshot streaming, shared query RPC routing and
production controller ownership of apply/command settlement remain unfinished.
The TLS fixtures still drive runtime events themselves; they do not qualify
controller ownership after an ingress caller disconnects.

### Managed complete-group peer seeding

`RaftTransport::prepare_managed_group_seed` requires the destination's rooted
FleetHostAuthorization and a fresh active physical learner reservation. It uses
the existing complete-group TLS seed exchange, receiver pools and original
invocation deadline. The authenticated source checkpoint must carry the exact
consumed permit in Seeding phase and the same repair plan. The source must be a
catalog-selected seed owner with the exact current disk/process boot and a voter
in the authenticated checkpoint. Revalidation cannot regress the catalog revision.
Catalog-read and handshake time are deducted before transmitting the remaining
source timeout. Catalog preflight, staging and joined-permit delivery share the
original transport deadline and process/shutdown cancellation. Queued engine
work retains its grant independently of a timed-out metadata waiter.
Unmanaged seed calls
refuse managed source metadata and managed namespace ownership.

Staging retains the permanent member/node/disk/engine claim. The staged learner
is absent from the birth configuration and has no startup or serving authority.
Its base preserves the source's actual enrollment origin: a guard installed at
genesis remains a genesis guard; an imported group retains its later committed
enrollment through ordinary snapshot successor validation. Neither path can
retrofit a different origin or drop an installed fleet guard.

The seed grant carries the exact local boot. The serialized engine worker checks
its last synced lifecycle guard when staging and immediately before the install
fence. Quiescence, stop acceptance and fencing refuse further installation.
Actual accepted engine work keeps its owner through sync; late/closed delivery
cannot erase an already persisted install receipt or report late startup success.

`RangeDirectory::bootstrap_managed_joined_group_member` requires that durable
receipt, its permanent engine claim, the current rooted Live group and the exact
running local boot. This supports reconciliation after a lost install response
and restart after repair completion without replaying a saved active permit.
The returned permit repeats these checks before attachment. Fresh quorum and
application activation remain separate requirements. SDK/fleet startup, S3-based
managed learner recovery and native/backend qualification remain tracked in the
[cell-group progress record](../../../../docs/design/multi-raft/cell-groups/progress.md).

Canonical startup prepares every selected local group root before publishing
physical routes. An explicit startup error joins controller/transport/SQL/runtime
and engine cleanup before returning, including actual storage-lock release.
Cancellation schedules that same cleanup on the owning execution domain. The
predecessor per-cell dispatcher is no longer compiled. Its used option/observation
contracts and enabled storage-policy regressions remain while the final legacy
verification sweep is incomplete.

Old inbound per-cell seed and per-cell inspection RPC dispatch is removed. New
shared checkpoint seeding and physical-node/group inspection keep their existing
deadline, process, shutdown and bounded socket helpers. Retained outbound test
utilities do not provide an inbound compatibility reader. The library compiles;
unit/native and complete managed startup qualification are still in progress.
