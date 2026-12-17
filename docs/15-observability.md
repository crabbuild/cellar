<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Observability and service objectives

Monitor business results alongside runtime health, durability and shutdown
outcomes. Use the available APIs and telemetry to define service-level
objectives (SLOs), while retaining command receipts as the correctness ledger.
A successful process exit or retired task alone does not prove a durable write.

![Drain proof phases](diagrams/shutdown-flow.svg)

## Health, lifecycle and telemetry

The public `/.well-known/cellar/health` endpoint returns success only when the
node is not draining, the fleet-readiness gate has opened, and the actor is
healthy. `Node::is_ready` exposes the corresponding embedded observation.
Readiness includes a startup gate; it is not a complete continuous guarantee
that every cell, store or external service meets its business SLO.

`NodeOutcome` separates requested stop, cancellation, fencing, core failure
and replication failure. Preserve the typed `FenceReason`; a closed reporting
channel is a core/supervision failure, not proof that authority was lost.
`ShutdownReport` exposes phase booleans, pending work and timeout/deadline state.
`HostServices::application_work` exposes pending and retired event counts.
`HostMetricsSample` includes CPU, RSS, in-use bytes, cgroup observations and
file descriptor usage; the embedding host can supply a metrics sampler.

Telemetry is off by default. `CELLAR_OTEL=1` selects the bucket sink;
`CELLAR_OTEL=<collector base URL>` selects OTLP/http-protobuf.
`CELLAR_OTEL_BUCKET`, retention/flush controls and standard sampler/exporter
settings are resolved by the telemetry adapter. Its schema marker stays at `1`
during internal development; layout changes require a hard cutover. The bounded
exporter sheds telemetry when saturated and counts drops; absent spans do not
prove absent application work. Never use sampled
telemetry alone as the command receipt ledger.

## Raft owner observations

`RaftCells.resource_usage()` exposes bounded admission, role, lag, image and
controller observations. `RaftCells.performance()` adds engine/SQL operation
outcomes, microsecond histograms and API byte counters without per-cell labels.
Both are available through the generation-bound, peer-authenticated internal
Raft metrics endpoint. The [operations contract](design/multi-raft/operations-design.md#performance-observations)
defines the measurements, sampling failures and byte exclusions. These are
owner observations, not command receipts or physical-device I/O accounting.

`cell_linearizable_read_barriers` counts cell ReadIndex submissions to the
local Raft owner, including forwarded retries.
`cell_linearizable_read_lease_hits` counts linearizable cell reads a leader
answered from its lease without a quorum heartbeat when
`RaftRuntimeOptions::lease_reads` is enabled.
`cell_linearizable_read_lease_probes` counts the leader's background ReadIndex
probes that renew a lease while reads are active.
`engine_group_commit_lingers` counts coalesced log persistence cohorts that
waited for other recently active groups when
`ReplicaLogOptions::group_commit_linger_us` is set, and
`engine_group_commit_linger_joins` counts requests that joined while waiting.
`sql_query_warm_hits` counts application queries served by a parked read-only
connection when `RaftHostOptions::warm_readers` is set. Those queries record no
`sql_query_open` timing.
`cell_linearizable_read_cohorts_started` counts the first submission for each
cohort. `cell_linearizable_read_cohort_joins` counts reads added before that
first submission. Each read retains its own deadline and image pin. A local
group observation reports linearizable reads waiting in the actor queue.

`cell_endpoint_demand_refreshes` counts selected-node endpoint repair requests.
`cell_endpoint_discovery_owners` counts admitted discovery owners, and
`cell_endpoint_refresh_joins` counts callers joining the same authenticated
boot observation. These are separate from range/membership refresh and leader
probe counters. They report bounded routing work; endpoint metadata grants no
membership, application permission or durability proof.

SQL refusal counters identify pressure at fixed admission boundaries.
`sql_node_admission_refusals` and `sql_group_admission_refusals` count failed
item/byte reservations; `sql_worker_admission_refusals` counts a full ordinary
worker queue. The reserved progress lane is outside that last counter.
`sql_stage_admission_refusals` counts overloaded staging requests refused before
enqueue. `sql_stage_execution_refusals` counts overloaded replies received from
the worker, including private-image opening failures and callback failures;
it does not prove that a callback ran. Oversized compiled input refused before
staging is outside these stage counters.

`sql_private_open_refusals` counts overloaded private-image opening, including
continuation reopening after earlier callback work.
`cell_command_submission_rejections` counts rejected command submissions;
`cell_command_settlement_overloads` counts overloaded settlement refusals.
`cell_command_deadline_refusals` counts prepared writes refused as `Overloaded`
before submission because the group's recent settle times predicted they would
miss their deadline; each was cancelled before it could reach the log.
Counters overlap and describe node-wide observations, not per-command outcomes.
An owned command can wait and make another reservation attempt after a received
capacity refusal; a refused stage attempt does not mean its public call failed.
They do not authorize retries, establish that a mutation did not commit, or
replace the original command identity, deadline and receipt reconciliation.

`cell_binding_recovery_claims` counts observed nonempty claims of expired
outgoing binding obligations. `cell_binding_recovery_settlements` counts observed
successful source settlement replies, including the source's required durability
proof. These fixed counters reset with their Raft owner; compare snapshots only
while their `source` identity remains unchanged. A claim may repeat, and a lost
reply can leave a committed settlement uncounted. They are historical observations,
not unique-operation counts, serving authority, quiescence or durability proofs.
Subtracting them does not measure pending work. Prometheus exports them with the
`cellar_raft_` prefix and `_total` suffix, without per-cell labels.

Trace targets `cellar::raft::sql_publish` and `cellar::raft::cell_reconciliation`
report unresolved private-publication attempts and their receipt/authority phase.
They distinguish an unchanged checkpoint from missing receipt or authority
readiness. These traces describe an attempt, not whether a mutation committed.

Trace target `cellar::raft::native_callbacks` records, at debug level, how each
admitted native callback (alarm, Queue or other durable work) settled on its
node, with its cell: the private result code, or the error and its ambiguity.
Discovery drops callback responses, so this is the only record of a callback
refused before its claim, which leaves the installed work unchanged. An
ambiguous failure does not establish that the callback's effects did not commit.

Read refusals have their own counters. `sql_read_admission_refusals` counts
immutable reads refused by the node or group SQL bank; those refusals are also
in the node and group counters, beside staging. `cell_read_execution_refusals`
counts local read attempts that SQL execution refused as overloaded, at any
site; the router may still serve that read from another replica.
`cell_resource_history_discoveries` counts resource queries that had no applied
history hint, for example after a route cache miss, and discovered the cell's
history first. A public read discovers under its own admitted control
reservation. `cell_name_discovery_admission_refusals` counts discoveries that
reserve their own control credit and found the bank full. Debug targets
`cellar::raft::read_refusal` and `cellar::raft::sql_admission` log each failed
read attempt and refused SQL reservation, with the bank's usage; ordinary reads
log nothing.

Debug target `cellar::raft::name_discovery` logs each attempt of a cell-name or
resource-history discovery: its group prefix, ordinal, member, whether the
member was local or the routing hint, its share of the deadline, the time it
took and its outcome. Debug target `cellar::raft::startup_election` logs each
group replica's restart state (term, vote, commit and whether it is a startup
candidate), each change of its term or known leader, each election timeout, and
each startup election an admitted read began. Both describe attempts and
protocol state; neither grants or proves authority.

## Event-delivery observations

### Host counters and histograms

`node.services().event_metrics()` returns fixed host-lifetime counters,
histograms and current waiter/dispatch reservations. The same snapshot is
available on the internal listener through fleet-signed `GET /event-metrics`
(Prometheus text) or `GET /event-metrics?format=json`. The signature covers the
complete path/query. Bodies are forbidden. Unsigned reads are refused.

Names and buckets are fixed; event, cell, stream, subscription and caller IDs
are absent from labels. JSON counters and histogram sums/counts use decimal
strings. Histograms use millisecond observations rendered as seconds in the
text format. Counters saturate on overflow. Snapshots are live atomic
observations, not a transaction across all series.

Dispatch series describe RPC completion, not proven source cleanup. Append
counts describe local commits; source-to-append age uses the immutable event
creation timestamp, clamps clock skew to zero and observes only newly appended
records. Ack processing includes successful no-op acknowledgments; replay is
counted separately. A dropped timer records cancellation against its original
host. A closed host clock produces a timing-unavailable counter. These metrics
cannot replace the receipt ledger or ownership/durability proofs.

This export does not yet provide backlog, blocked-reason, stream byte/offset,
lease, subscription-lag or retention-blocked gauges. Current reservation counts
are not cold-cell or fleet totals. The complete event metrics profile remains
under implementation.

### Subscription lag and lease state

Owner-routed subscription status and inventory expose an `observation` with
sample time, unread offset distance (`lag_records`), retained unread count,
oldest retained unread age since append, lost-history flag and lease activity.
All integer values use decimal strings. The sample clamps time to the stream's
durable logical clock but does not advance that clock or mutate a lease.
An expired stored lease remains visible with `lease_active: false`.

Retention can leave positive lag with no retained records. In that case,
`history_expired` is true and `oldest_retained_age_ms` is null; the missing
history's age is unknown. These diagnostics are authorized owner observations,
not series in the host metric export or fleet totals. Inventory uses a bounded
primary-key page plus at most one indexed timestamp lookup per returned row.

### Source backlog and blocked lanes

Owner-routed outbox inspection reports whole-source pending rows/bytes, sampled
wall time, oldest pending event age, and blocked lane counts for seven fixed
permanent failure codes. Lane pages include their own pending rows/bytes/age
and typed `blocked_reason`. Counts include failed terminal seal delivery, which
can remain blocked with no pending event payload and null event age. Transient
errors retain retry behavior and do not enter the permanent reason counts.

Source and lane accounting commits with event inserts/deletes and block/retry
transitions. Age reads use explicit covering indexes with a one-row limit;
per-lane inspection no longer counts or sums its pending event range. A null
age means no pending event rows; wall-clock skew clamps negative age to zero.
Every continuation repeats whole-source observations, so pages are live samples.
Restore rejects inconsistent counters, missing accounting triggers or age
indexes, and earlier layouts. The schema marker remains 1; recreate development
state on this cutover. These source observations are not fleet totals or
additional series in the host `/event-metrics` export.

### Stream retention and storage

`stream.stats(&context)` and `cellar stream describe` expose owner-routed stream
observations under current administration grants. Retained `rows`/`bytes` and
earliest/end offsets accompany sampled time, active leases, expired subscriptions,
oldest retained append age and retention protection. `protected_bytes` counts
all payload bytes pinned by required checkpoints or live leases;
`retention_blocked_bytes` counts the age-expired subset pinned against deletion.
The description does not expire leases or advance durable logical time.

Timestamp/frontier reads use indexes or exact offsets; byte differences use
retained prefix bookkeeping rather than payload-range sums. Live metadata is
bounded by the definition's 128-subscription limit. Byte positions are internal
bookkeeping modulo `2^63`; the
retained byte window is strictly smaller than that ring, so differences remain
exact across wrap without imposing a lifetime admission ceiling. Offset and
sequence identities continue to use checked, non-wrapping counters.

`sqlite_allocated_bytes` reports SQLite's current page allocation including free
pages and metadata; `sqlite_used_bytes` excludes freelist pages. These fields
are not WAL, local LTX, bucket, or filesystem allocated-block usage. Complete
physical-storage observations and fleet aggregation remain unfinished. Restore
checks retained byte/offset/timestamp accounting before base-schema mutation.
The schema marker remains 1; earlier layouts require recreated development state.

## Proposed dashboard contract

| View | Signals to collect | Operator decision |
| --- | --- | --- |
| Business | Successful/failed/ambiguous commands, command receipt reconciliation | Correctness and customer impact |
| Latency | End-to-end percentiles by operation, admission and proof wait | Saturation versus store/follower delay |
| Authority | Fences with reason, recovery progress, ownership/handoff failures | Stop rollout and preserve evidence |
| Work | Pending event drivers, dispatches, alarm overdue age, queue lag | Drain budget, backlog and missed work |
| Resources | RSS/cgroup, disk/free space, FDs, residents and cached routes | Capacity and leaks |
| Durability | Bucket/follower proof outcomes, upload lag, log/recovery failures | Acknowledgement safety and recovery exposure |
| Export | Dropped telemetry, collector failures | Observation coverage |

Map each dashboard requirement to an actual log, API or host measurement.
The event endpoints cover the specific profiles described here; they do not
supply every signal in this table. Keep labels low-cardinality; cell and tenant
IDs belong in controlled drill-down data rather than every time series. Redact secrets and
customer content, and restrict access/retention.

## Define an SLO with evidence

For each operation, choose a service-level indicator, a business-approved
threshold/window and an error-budget policy. Define whether rejected admission
and ambiguous writes count as failures; count them consistently. Choose a
separate overdue-work objective for asynchronous completion. Recovery objectives
must include state reconciliation and readiness, not just process startup.

Page on failed proof/fencing, sustained user-impacting failures, missing recovery
coverage or breached backlog objectives according to the on-call policy. Set
thresholds from measured production-like traffic; the local reference p99 is
not a suitable universal alert threshold. Sources:
[health handler](../crates/cellar/node/mod.rs),
[telemetry](../crates/cellar/observability/telemetry.rs),
[metrics](../crates/cellar/execution/services.rs),
[outcomes](../crates/cellar/node/lifecycle.rs).

## Fleet durable state collection

`cellar event metrics` exports current owner-sampled source/stream/lease/lag/
retention gauges across a bounded root-directory traversal. Its signed state RPC
capability is scope/method bound and cannot authorize mutations. Owner reads use
indexed metadata under the same activation, output and discovery gates as other
RPCs; they do not expire leases or change checkpoints. Cold inspection may restore
cells and progress existing durable work. Root SQLite pages count once per sample;
facet, WAL, LTX, object-store and filesystem allocation remain outside this profile.

Require `collection_complete=1` before treating Prometheus values as fleet totals.
On failed/duplicate/invalid probes, listing failure or a cap, the exporter emits
coverage only. JSON retains partial `observed_gauges` separately and `gauges` is null;
the CLI returns a failed exit. Successful traversal is a live observation across
sample times, not a cross-fleet snapshot or all-producer drain proof. Resident-host
aggregate gauges, physical storage profiles and full historical/facet census
remain release requirements.
