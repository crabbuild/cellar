<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Production qualification plan

Purpose: Phase the correctness, resilience, performance and operational work that
qualifies cell groups for a team's production use.

This plan is an adoption gate built on the existing task contracts. It does not
replace or narrow [CG-17](qualification.md#full-primitive-compatibility-cg-17),
CG-13, CG-15 or CG-16, and it waives none of their oracles, deadlines or
evidence rules. The [remaining-work priorities](remaining-work.md#cg-17-closure-priorities)
stay the source for current Cellar status; this document records the adopting
team's scope, its own lab baseline, the checks it adds and its exit gates.

## Scope

| Dimension | Required |
| --- | --- |
| Primitives | Every public family: SQL, KV, Queue, Workflow, cell RPC and alarms, cron, filesystem, Blob, fetch, EventStream, WebSocket, Container/provider sessions and the stateless bindings |
| Durability minima | Both `Quorum` and `S3`, selected per workload |
| Image modes | Materialized and extent |
| Ingress | Native, Axum, CLI and admin paths |
| Acceptance contract | All 32 [primitive acceptance cases](primitive-acceptance-cases.md) |

Because every family is in scope, no reduced CG-17 path applies. Qualification
follows the repository order: CG-17, then CG-15 with CG-13's disaster profile,
then CG-16.

## Baseline

### Cellar status

CG-17's latest combined campaign is FAILED, the 32 acceptance drivers do not
exist yet, and CG-13's 256-cell `rustfs_disaster` profile has no run. Stable
managed groups have no recovery entry point until the
[stable managed-group recovery](stable-managed-recovery.md) work lands. Formats
stay at marker 1 with hard cutovers during internal development, so there is no
supported upgrade path for retained production state.

### Team lab run, 2026-11-30

Source `cf2bfdb25` with harness changes that allow 2-vCPU/4-GiB nodes. One
Docker Desktop VM on a 16-core laptop hosted three cgroup-capped node containers
(2 CPUs pinned, 4 GiB, no swap), a 1-CPU RustFS and a 1-CPU load client. Other
unrelated containers shared the VM. This is a diagnostic baseline, not
qualification: the replicas share one kernel, disk and power domain.

| Run | Result |
| --- | --- |
| Managed daemon fault suite, both image modes | Passed: TLS quorum writes, park/wake, archive outage, leader SIGKILL with successor election, retained restart, maintenance and quorum-loss refusal |
| Managed daemon SQL/KV primitives, both image modes and minima | Passed all four configurations across two RF3 groups, with per-member reads |
| Eight-family comparison, three RF3 groups of 8 cells, C1/C4/C16 | 9 of 16 cases passed; see below |

Every failure was a definite `Overloaded` refusal, an `ambiguous=true` deadline,
or a node-lease fence. No acknowledged write was lost or replaced. Each of the
three readback mismatches observed a later write whose response was ambiguous
and which had committed. The Raft Quorum `fetch` case fenced all three nodes
when concurrent node-lease renewals to RustFS each overran their 1,666-ms bound
by 2–3 ms; the Raft Quorum `blob` case stalled a C4 write window in the same way.
This matches the store stall recorded in the
[Workflow at 1,024 cells campaign](progress.md#workflow-at-1024-cells-archive-verification-saturates-the-store--2026-11-30).

Representative closed-loop results, successful requests only:

| Family | Write, Quorum | Write, S3 | Read, C16 |
| --- | --- | --- | --- |
| SQL | 108/s at C4; p50 15 ms at C1 | 35/s at C16; p50 132 ms at C1 | about 2,600/s, p50 5 ms |
| KV | 56/s at C16 | 59/s at C16 | 3,624/s Quorum, 946/s S3 |
| Queue enqueue, 8-message batches | 77 batches/s | 27 batches/s | — |
| Workflow completion | 23/s at C16 | 3.3/s at C16, p99 6.6 s | about 1,700/s state reads |

## Phase 0: Foundations

| Deliverable | Exit criterion |
| --- | --- |
| Workload targets per family and durability minimum: cells, cells per group, request rates, read/write mix, payload sizes and p50/p99 latency | Targets recorded and reviewed before Phase 3 measurement |
| Independent lab: three to five hosts or VMs with local NVMe, a separate load generator, and real S3 or a multi-disk erasure-coded RustFS | Host, disk, network and store inventory recorded with each run |
| Evidence custody: restore or rerun the 13 DONE-task records, beginning with CG-01 | Full `plan.py validate` passes |
| Repository drift | Primitive inventory and reviewed `baseline.json` entries match current source |

## Phase 1: Correctness

Close CG-17 priorities 0–4 in their recorded order. Each item retains every
failed cohort and keeps the original deadlines and typed refusal provenance.

| Priority | Delivery | Cases |
| --- | --- | --- |
| 0 | Managed startup/stop ownership, retained EventStream activation, typed-RPC, SQL-operator and alarm deadlines | Current combined native and RustFS gates |
| 1 | WebSocket on real RustFS with prober, JavaScript path and event reconciliation; auxiliary/streamed HTTP; Container/provider sessions | 9–13, 19, 23, 32 |
| 2 | Family semantics: SQL sessions, KV TTL and revisions, filesystem GC, Queue DLQ and leases, EventStream replay, Workflow cancellation and compensation | 2–8, 21–30 |
| 3 | Combined recovery for every stateful family | 14–18, 22–25, 28–30 |
| 4 | Export audit, acceptance drivers and the independent coverage validator | 1, 12, 13, 19, 20, 31, 32 |

The team adds three checks that the current harnesses lack:

1. **Replica convergence.** After each load and recovery run, compare every
   cell's committed SQLite content and receipt set across all voters at the same
   applied index. A mismatch fails the run.
2. **Ambiguity resolution.** Resolve each `ambiguous=true` request by its
   command identity and per-cell receipt as committed or not committed, then
   check the oracle against the resolved history. An unresolved identity fails
   the run; resolution never retries or replays the request.
3. **History checking.** Record client invocation and completion histories for
   SQL and KV and check them for linearizability at the declared read
   consistency.

Node-lease liveness is a Phase 1 blocker, because one store stall under two
seconds fenced a whole cluster. Identify the store-side stall, reduce archive
verification traffic, and isolate lease renewals from bulk archive requests.
Fail-closed fencing remains unchanged.

## Phase 0–1 status, 2026-12-01

Phases 0 and 1 remain open. This section records what the team delivered and
what still blocks each exit criterion.

### Phase 0

- **Workload targets** and the **independent lab** are open decisions. Every
  run below used the single Docker Desktop VM described in the baseline.
- **Evidence custody.** A clean export of `cf2bfdb25` ran all 166 distinct
  gate commands of the 13 DONE tasks; 161 passed. Two lint errors from
  `be12ca668` fail the shared Clippy gate: an unused `NamespaceId` import in
  `managed_recovery_admission_tests.rs` and a redundant `..Default::default()`
  in `native_configuration_tests.rs`. This change removes both, and the gate
  passes on the changed tree. The four CG-10 `native_cell_groups_split_merge`
  cases abort with a debug default-stack overflow on the macOS host, as
  recorded in [progress](progress.md). One case passed once with a 16-MiB
  `RUST_MIN_STACK` as a diagnostic, so the depth is finite; no limit was
  raised. Once the lint fix is committed, a rerun at that revision can restore
  12 records. CG-10 needs its overflow fixed first. `plan.py validate` now
  passes the contract and stops at the first missing record.
- **Repository drift** is resolved. The primitive inventory and reviewed
  baseline anchors match the source, and `audit-exports` passes in the native,
  native-no-default and mixed modes.

### Phase 1

The three team checks are in the
[comparison harness](../../../../tools/perf/primitive_compare.md#replica-convergence-ambiguity-resolution-and-history):

1. **Replica convergence.** Each node reports every group's applied, committed
   and persisted positions with the selected manifest's position and
   authenticated root, in new `CellGroupObservation` fields. After quiescence,
   any difference between voters fails the run. The root binds each cell's
   image commitment, version, witness and receipt table, but it is a sampled
   value, not a byte-level re-read of every replica's SQLite file.
2. **Ambiguity resolution.** Every ambiguous reply carries its command
   identity. After quiescence, each unconfirmed write is resolved by reading
   its unique value. Cellar has no public receipt lookup for binding commands,
   so resolution is by value rather than by receipt. Ambiguous alarm arms,
   Queue batches and Workflow creates are not yet resolved.
3. **History checking.** SQL and KV run a history window on single-writer
   registers. Each history is checked for linearizability against client
   invocation and completion times.

A rerun of the eight-family comparison on the same lab, at `cf2bfdb25` with
this change, passed 11 of 16 cases (previously 9 of 16). Its image predates
one formatting-only edit to `tools/perf/primitive_raft.rs`. All 94 convergence
checks settled with no divergence. All 12 SQL and KV histories were
linearizable, with 129 to 2,246 operations each. The 9 ambiguous writes in
write windows resolved as 5 committed and 4 not committed. Both failed
readbacks observed a key whose ambiguous write resolved as committed. No
acknowledged write was lost or replaced. Two ambiguous `cell` alarm arms in
the S3 case remain unresolved.

| Case | Failure |
| --- | --- |
| `blob` Quorum, `cell` S3 | Node-lease self-fence during the run |
| `fs` Quorum | Ambiguous `DeadlineExceeded` writes and `Overloaded` reads at C16 |
| `fs` S3 | A readback read still hit `DeadlineExceeded` after its retries at C16 |
| `fetch` S3 | `DeadlineExceeded` and `Overloaded` reads at C16 |

**Node-lease liveness** is unchanged and still blocks Phase 1. Lease renewals
already use a dedicated store client, connection pool and executor
(`lease_bucket_client_with_credentials`). The node also requires the lease and
ordinary clients to name the same fleet bucket, so a separate lease store would
be a design change. The remaining contention is inside the single RustFS
process. The remaining levers are store capacity, less archive verification
traffic, and the lease TTL, which trades failover time without changing
safety. Fail-closed fencing is unchanged.

**CG-17 priorities 0–4** are not started. The 32 acceptance drivers do not
exist, and the deadline failures above match priority 0.

## Lab rerun and performance diagnostics, 2026-12-03

The same single-VM lab as the baseline: three 2-vCPU/4-GiB RF3 nodes, RustFS,
Extents image mode, three groups of 8 cells. This is diagnostic evidence, not
qualification.

### Correctness

The managed daemon fault suite passed in both image modes, and the SQL/KV
primitives passed in all four configurations. The eight-family comparison
passed 7 of 16 cases. Across the run, all 185 convergence checks settled with no
divergence, all 24 SQL and KV histories were linearizable, and no acknowledged
write was lost or replaced. Every readback mismatch observed a key whose
ambiguous write had committed. Every acknowledged Queue message was delivered at
least once.

The nine failed cases failed on availability:

- `DeadlineExceeded` and `Overloaded` refusals at C16, mostly with the S3
  minimum.
- 22 ambiguous Queue batches that value resolution cannot place, although
  delivery evidence shows each message delivered once. Eight Queue messages on
  one S3 entity reached the dead-letter queue at C16 and failed later windows.
- One whole-cluster node-lease self-fence in the `cell` Quorum case. All three
  renewals overran the 1,665-ms bound by 1–3 ms during an I/O stall, with low
  CPU use. A later matched run repeated the same fence 18 seconds into a SQL
  case.

### Throughput is bound by per-entry image rewrites

The nodes are I/O-bound on the shared VM disk. A database under 4 MiB is a single
extent, so each committed write rewrites and syncs the whole cell image, then
its manifest pages, beside the Raft log. On each replica that is about
200–311 KB and seven write I/Os per write. Throughput across runs follows the
mean `engine_file_sync` latency almost exactly: the same source and load
produced 56.7 and 23.8 SQL writes per second at C1 in two baseline runs on the
same day, as sync latency moved between 2.2 and 3.8 ms. Single comparisons on
this lab therefore cannot detect a code change smaller than about a factor of
two.

| Case, Quorum | Write C1 / C4 / C16 | p99 at C16 |
| --- | --- | --- |
| SQL | 14–57 / 29–90 / 52–136 per second | 0.3–1.0 s |
| KV | 22–37 / 24–53 / 41–144 per second | 0.3–1.6 s |
| SQL and KV reads | 400–530 / 1,400–1,700 / 2,600–3,400 per second | 12–20 ms |

Ranges span every run of both source variants below.

### Apply admission items

Each group applies serially, but prefetching its next committed entry takes a
second admission item. The node budget held `max_groups` items, so with three
groups an in-flight prefetch could exhaust the budget. Another group's ordinary
apply then cleared every cached prefetch on the node, or was refused.
Each SQL or KV case recorded about 4,000–10,000 prefetch refusals and about
100–150 cross-group evictions.

An uncommitted candidate sizes the item budget at twice `max_groups`; bytes
remain the memory bound. Five matched, interleaved baseline and candidate
image pairs ran SQL and KV with the source check enforced. The candidate removed
every prefetch refusal and eviction and prepared two to seven times as many
entry pairs. Raw throughput differences stayed within host noise. Normalized
by sync latency, the candidate committed about 7% more entries at C16 and about
9% more across C1–C16, with no overlap between the two arms at C16. No
correctness check regressed.

The full-item-bank prefetch tests now use one group, which keeps their two-item
bank. All prefetch and apply-admission tests in `native_cell_groups_execution`
pass. Two controller deadline tests with a 400-ms routing timeout fail when they
run beside the prefetch tests and pass alone, identically with and without the
candidate.

### Next levers

1. **Sub-image writes.** Rewriting the whole image per entry dominates the I/O.
   Smaller or adaptive extents, or the Raft log as the apply write-ahead log
   with lazy image checkpoints, remove most of it. Both change formats or
   recovery and need a design decision.
2. **Multi-entry root publication**, as in Phase 3 item 1. It amortizes manifest
   and root syncs across committed entries.
3. **Lease isolation.** The fence recurred twice with the Quorum minimum during
   VM I/O stalls. Renewal headroom, store capacity and I/O isolation remain
   Phase 1 blockers.

## Phase 2: Resilience

| Delivery | Exit criterion |
| --- | --- |
| CG-15 profiles: crash, load, disk loss, 24-hour soak and independent failure domains | All pass on the Phase 0 lab with the combined primitive matrix |
| The [required fault schedule](qualification.md#required-fault-schedule) under foreground load, including partitions, slow followers, disk-full and sync failure | Every oracle passes; every ambiguous outcome is resolved |
| Power loss: abrupt VM or host termination during writes | Acknowledged writes survive on the restarted quorum |
| Clock discontinuities and skew within the signed-version lead | Case 30 passes |
| CG-13 `rustfs_disaster` at 256 cells, managed and unmanaged | Recorded pass, including zero-quorum restoration from S3 |
| Stable managed-group recovery | Implemented and covered by the disaster profile |

## Phase 3: Performance

Order the work by measured impact:

1. **Per-group apply.** Every committed entry pays its own image, manifest and
   root syncs on each replica. Deliver engine-level multi-entry root publication,
   then evaluate the Raft log as the apply write-ahead log.
2. **Archive verification.** Extend
   [verified-object reuse](archive-verification-reuse.md) to publications and
   reduce registry and ownership rereads. This lowers S3-minimum write latency
   and the store load behind lease stalls.
3. **Group layout.** Size cells per group and leader spread for the Phase 0
   targets; narrower groups add parallel apply pipelines.
4. **Callback capacity.** Compare the default two callback slots per node with
   `--max-callbacks 4` for alarms, Workflow and cell RPC.

Measure on the Phase 0 lab with 30-second windows, two reversed repetitions and
complete latency distributions. Report refused and ambiguous requests with the
successful ones.

## Phase 4: Production readiness

| Delivery | Exit criterion |
| --- | --- |
| CG-16 cutover on the qualified source | Defaults switched, legacy paths removed, supported envelope published |
| Upgrade and state continuity | A supported upgrade path, or an accepted rebuild-from-archive procedure, rehearsed with retained data |
| Observability | Metrics, dashboards and alerts for fences, lease headroom, ambiguous-outcome rate, apply backlog and refusal counters |
| Runbooks | Quorum loss, zero-quorum restoration, voter replacement, split/merge and store outage rehearsed |
| Security | Peer TLS, authentication and store credential handling reviewed |
| Backup and restore | Restore from S3 drilled against recovery time and data-loss targets |

## Exit gates

| Gate | Passes when |
| --- | --- |
| Correctness | All 32 cases pass on one source; replicas converge; every ambiguous outcome resolves; history checks pass; no acknowledged write is lost or replaced |
| Resilience | Phase 2 passes on independent failure domains; no single slow dependency fences a healthy quorum |
| Performance | Phase 0 targets are met with failures counted |
| Operations | Phase 4 is rehearsed on the release source |

## Open decisions

- Managed, unmanaged or both namespace kinds in production.
- Real S3 or self-hosted RustFS as the archive store.
- Workload targets for Phase 0.
- Whether retained state must survive upgrades before CG-16, or rebuilds from
  archive are acceptable.
