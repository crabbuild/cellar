<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Unfinished invocations on shared groups

Purpose: Define the durable owner that drives every unfinished cell invocation to a settled outcome, and what a same-identity resend returns at each stage.

Status: design for CG17-03 and CG17-04 and formal cases 3, 9, 22 and 23,
proposed on 2026-12-02, when the user chose to design an owner first. The user
decided every open question the same day and accepted each recommendation; see
[Decisions](#decisions). Dependent-call retries are on main. This worktree
implements the receipt owner and public outcome through a format-1 hard
cutover. Qualification remains in progress.
References are `path:line` at `main` revision `9d6107c0b`. Statements marked
*inferred* follow from reading the code and are not covered by a test.

## Summary

- **Gap.** A cell RPC that commits a root checkpoint and then fails, misses its
  deadline or loses its leader leaves an unfinished receipt. Every resend under
  the same identity then answers `Uncertain`, or `Unavailable` when forwarded,
  until maintenance prunes the receipt. Binding recovery settles the
  invocation's child calls but deliberately leaves the parent unknown, and
  nothing else owns it. The [runner](primitive-runner.md#development-status)
  met this in its development runs.
- **Owner.** Framework due work on the node's shared effect owner, beside
  binding recovery. The first checkpoint records the invocation's original
  deadline on its receipt row, and the committed effect summary projects it,
  so the manifest index finds the invocation without client traffic. After
  that deadline, once its framework-journaled children have settled and no
  continuation of the cell remains on the leader, a private system command
  records a terminal *Interrupted* state on the original receipt row.
- **Outcome.** The checkpoints stay committed, the final transaction never
  commits, nothing is replayed, and a resend receives a definite, typed
  partial-commit outcome instead of a permanent unknown.
- **Prevention.** Within the original deadline, a dependent call retries its
  own child identity, as [#255](https://github.com/crabbuild/cellar/pull/255)
  does for WebSocket events, so a lost child reply no longer interrupts its
  parent.
- **Increments.** Retry by identity first, then the owner, then its public
  outcome; the last two may land together.

## Facts on main

### The unfinished marker

A receipt row carries an optional checkpoint step, `rpc_step`
(`crates/cellar/durability/raft/receipts.rs:13-32`). An invocation's first root
checkpoint inserts its row with an empty result and step 1, and each later
checkpoint advances the step (`receipts.rs:297-324`, called from
`crates/cellar/durability/raft/execution/cell_rpc.rs:388-457`). Only
`complete_rpc` stores a result and clears the step (`receipts.rs:326-348`).
A row with a step and an empty result is the *unfinished marker*. Command
admission and public receipt lookup read it with `allow_pending = false`,
which returns `ExecutionError::Uncertain` (`receipts.rs:240-246`). Only
continuation, reconciliation, archive verification and sequence sealing read it
as a pending receipt (`receipts.rs:268-295`).

A dependent mutation always leaves a marker. A binding call writes its intent
in the invocation's private transaction
(`crates/cellar/storage/sqlite/raft_bindings.rs:71-127`), and its task runs only
after `commit_raft_work` commits that transaction as a checkpoint
(`crates/cellar/application/storage/dispatch.rs:352-366`, `dispatch.rs:449-462`).
Read-only target queries may reuse an unchanged source proof instead
(`dispatch.rs:378-387`).

### How an invocation is left unfinished

The marker remains whenever the final transaction does not commit after a
checkpoint did:

| Cause | Code |
| --- | --- |
| The handler returns an error, for example after a failed binding call (`CallError`, `crates/cellar/application/cell_bindings.rs:356-365`). The coverage example's probe cell fails its command on any unresolved binding call (`examples/primitive-coverage/application.rs:95-104`). | `finish_rpc` rolls back the unproven writes and keeps the marker (`cell_rpc.rs:353-379`, `crates/cellar/storage/sqlite/command.rs:1205-1215`). |
| While the RPC is suspended, its deadline passes, its term or activation stops being current, its reply waiter closes or its worker stops. | `Suspended::check` and `check_waiter` (`crates/cellar/durability/raft/host_sql/cell_groups/suspended_rpc.rs:531-562`), applied on each pass unless a checkpoint is in flight (`suspended_rpc.rs:867-873`). |
| The node shuts down, or the process dies. | Joined shutdown aborts the frame (`suspended_rpc.rs:165-202`); a crash loses it. |
| The final proposal is sealed before append, or a newer-term barrier excludes it. | Sealing keeps the command ambiguous after a checkpoint (`crates/cellar/durability/raft/cell_groups/dispatch/command/mod.rs:921-946`). Reconciliation refuses it with `Unavailable` (`crates/cellar/durability/raft/execution/cell.rs:700-707`). |

Only native alarm callbacks settle a failure themselves: a tagged application
failure records output `[2]` in a framework transaction (`cell_rpc.rs:312-352`,
`crates/cellar/application/consensus/native_cell.rs:1184-1194`). Cancellation
and unknown physical outcomes leave their marker too
(`crates/cellar/application/consensus/native_work.rs:273-274`).

### What a resend sees today

| Path | Answer | Why |
| --- | --- | --- |
| Resend at the leader | `Uncertain`, ambiguous, once it holds the writer | Preflight meets the marker (`crates/cellar/durability/raft/execution/command.rs:22-24`). The stage reached the worker, so the error stays ambiguous (`dispatch/command/mod.rs:749-763`). |
| Resend forwarded to the leader | `Unavailable`, ambiguous | The receiver maps every error other than a typed refusal, `NotLeader`, `Overloaded` or a registration error to `Unavailable` (`crates/cellar/durability/raft/command_cell_transport.rs:1240-1251`). A public sender then repairs through receipt lookups only (`dispatch/command/reconcile.rs:15-113`); each lookup meets the marker too, so the sender keeps its original ambiguous error. *Inferred*: this explains the runner's `Unavailable` resends; the progress record does not say which path each resend took. |
| Receipt lookup | `Uncertain` locally, `Unavailable` remotely | The same marker check, through the controller's `lookup_receipt` (`crates/cellar/durability/raft/cell_groups/controller/mod.rs:538-557`, `crates/cellar/durability/raft/host_sql/cell_groups/query.rs:625-630`, `command_cell_transport.rs:959-981`). |
| Any path, after pruning | `CommandExpired` | Maintenance prunes expired prefixes (`receipts.rs:374-430`, `crates/cellar/durability/raft/receipts_tests.rs:305-322`), but only near the receipt ceiling and never a client's latest receipt (`crates/cellar/durability/raft/receipt_maintenance.rs:10-11`, `execution/command.rs:25-38`). A marker can therefore answer `Uncertain` indefinitely. |

This is the documented contract. "An unfinished marker is an ambiguous
invocation" ([qualification](qualification.md#shared-execution-and-proof-contract)),
and after binding settlement "the parent outcome stays unknown"
([named bindings](named-bindings.md#autonomous-claim-retirement-and-settlement)).
Two recovery drills assert it after recovery
(`crates/cellar/tests/support/cell_group_binding_recovery.rs:124-132`,
`crates/cellar/tests/support/cell_group_live_binding_recovery.rs:203-212`).

### What is already owned

- **Children.** Each dependent call keeps a durable intent keyed by its parent
  identity and ordinal, due at the parent's original wall deadline
  (`raft_bindings.rs:11-38`, `raft_bindings.rs:109-113`; the deadline is
  pinned once in `dispatch.rs:27-52`). After that deadline the shared effect
  owner claims the intent while the SQL worker excludes every live or parked
  frame of the cell, seals or observes the child sequence on its target, then
  settles and confirms the source lane
  (`crates/cellar/storage/sqlite/raft_binding_recovery.rs:245-365`,
  `crates/cellar/durability/raft/cell_groups/controller/effects/turn.rs:337-416`).
  It never sends business input again.
- **Payload dependencies.** `__sys_raft_payload_retire` retires those of an
  unfinished parent whose intents are all resolved
  (`crates/cellar/storage/sqlite/raft_payloads.rs:177-231`).
- **The parent.** Nothing completes or settles its marker.

The runner's other finding, startup refusals, concerns unconfirmed catalog
writes before any invocation exists. It needs its own reconcile steps and is
outside this design.

## Contract

The CG-17 rules stand ([qualification](qualification.md#full-primitive-compatibility-cg-17);
cases [3](primitive-acceptance-cases.md#3-primitives_async_callbacks_commit_and_retry),
[9](primitive-acceptance-cases.md#9-primitives_http_rpc_and_cross_cell_effects),
[22](primitive-acceptance-cases.md#22-primitives_async_nested_transactions_and_output_gates)
and [23](primitive-acceptance-cases.md#23-primitives_external_execution_fence_and_reconciliation)):

1. An uncertain outcome is never replayed under a new identity.
2. A lost response does not establish commit.
3. A later proven rejection cannot erase an earlier uncertainty.
4. External effects keep their documented at-least-once or unknown contracts.

The owner adds:

5. Every unfinished invocation reaches a settled outcome without client
   traffic, unless one of its framework-journaled children cannot reach its
   own.
6. An invocation is settled when its receipt row is *Completed* or
   *Interrupted*. *Interrupted* means that its checkpoints stay committed, its
   final transaction will never commit, and every framework-journaled child it
   authorized has a final outcome at its target.
7. The owner never runs application code or builds a continuation. It waits
   for the original continuation while one exists, and otherwise records
   *Interrupted* under the original command identity.
8. A child is recovered only by its own identity and receipt.

[Decision 1](#decisions) amends the contract that a definite error means the
command did not commit:

9. A definite error means that the command did not commit, except
   `CommandFailure::Interrupted { command, checkpoints }`. *Interrupted* is
   definite and reports a partial commit: `checkpoints` root transactions
   committed, and the final transaction never will. It is not a rejection, so
   a caller cannot treat the operation as unapplied. The current text in
   `CellCommandError` (`dispatch/command/mod.rs:34-46`) and `CommandFailure`
   (`crates/cellar-logic/consensus.rs:323-351`) changes with increment 3.

## The owner

### Where it lives

| Candidate | Assessment |
| --- | --- |
| **Framework due work on the shared effect owner** (this design) | Discovers committed work through the manifest index; no cell owns a task, timer or cache (`crates/cellar/durability/raft/cell_groups/controller/effects/mod.rs:1-4`). Already runs binding claims and settlements under the SQL-worker exclusion this owner needs. Survives restart, leader moves and movement, because its input is committed state. |
| The controller's command owner | Owns an admitted invocation through response loss and joined shutdown (`crates/cellar/durability/raft/cell_groups/controller/commands.rs:34-36`), but only in memory on one node. It cannot find a marker after a restart or a leader move. It keeps the live phase. |
| The ingress, as #255 | Needs client traffic and ends at the request deadline. It can resolve a lost reply but cannot settle an abandoned invocation. It becomes the [prevention layer](#dependent-call-retry-by-identity). |
| A `native_work` reason, as `websocket-lease` | Runs as a native callback in the cell's activation, with one row per reason (`native_work.rs:54-65`). Settlement needs no application code and is per invocation. |

### Receipt states

The receipt row gains an owner state under the format-1 internal hard cutover:

| State | Step | Result | Owner state | Same-identity resend |
| --- | --- | --- | --- | --- |
| Completed | none | final | none | the original result |
| Unfinished | k ≥ 1 | empty | due at the original wall deadline | ambiguous |
| Interrupted | k ≥ 1 | empty | settled | `Interrupted { checkpoints: k }`, from increment 3 |
| Sealed | 1 | empty | sealed | ambiguous, as today |

- The first checkpoint pins the due time with the conversion that
  `pin_source_deadline` uses (`dispatch.rs:27-52`); later checkpoints keep it.
- Every continuation write requires *Unfinished*: `record_rpc_step`,
  `complete_rpc`, `resume_rpc` and checkpoint retirement refuse an
  *Interrupted* row. The settle command and the continuation's next
  transaction then serialize through the cell's log: whichever applies first
  wins, and the other refuses on its stale base or on the row state. Safety
  therefore never rests on the exclusion below; the exclusion only keeps the
  owner from interrupting an invocation that could still finish.
- A binding sequence seal (`receipts.rs:432-488`) writes *Sealed*. It has no
  due time, so discovery never selects it, and its documented unknown lookup
  stays.

### Discovery and its bound

1. **Cell.** A partial index orders *Unfinished* rows by due time. The effect
   summary folds the earliest one into its existing ordinary-call due time,
   `next_call_unix_millis`
   (`crates/cellar/durability/raft/cell_groups/apply/summary.rs:40-67`,
   `crates/cellar/durability/raft/cell_groups/manifest.rs:80-105`), which
   already drives discovery, park refusal and wake, so the manifest format does
   not change. The existing effect-row limit bounds the scan
   (`crates/cellar/durability/raft/cell_groups/apply/images.rs:329`). Command
   admission refuses a new cell RPC with `Overloaded` before its callback
   enters while the cell holds that many *Unfinished* rows, as it does at the
   receipt ceiling (`execution/command.rs:25-45`).
2. **Group.** Manifest pages carry the earliest due time of their subtree, so
   discovery skips cold subtrees and one lookup reads at most three pages per
   tree level (`crates/cellar/durability/raft/cell_groups/effect_index.rs:12-63`).
   Only a ready leader whose applied index has reached its commit index looks
   (`crates/cellar/durability/raft/cell_groups/owner.rs:699-714`).
3. **Node.** One effect turn runs at a time. Each launch promotes at most 64
   due groups and rotates through four ready ones; empty and future-only groups
   cost no runtime call or SQLite open (`controller/effects/mod.rs:266-339`).
4. **Turn.** The scan reads the fixed-size identity, step and due time of the
   earliest due *Unfinished* row whose children have settled, and only while
   the worker holds no frame of the cell (`binding_ready`,
   `crates/cellar/durability/raft/host_sql/cell_groups/worker.rs:266-276`). It
   never reads input or result bytes.

Settlement therefore follows the original deadline, at most 60 seconds after a
public command starts and 300 seconds for a native callback
(`dispatch/command/mod.rs:258-264`), then the children's binding recovery and
one more turn. A failed turn waits one effect interval (`turn.rs:70-77`).

### Settlement

A private system command, `__sys_raft_invocation_settle`, takes the parent
identity, step and due time. Every class with cell RPC operations
(`crates/cellar/application/consensus/class.rs:1675-1690`) gets its contract
and an effect registration; today only binding classes have maintenance
contracts (`class.rs:2033-2061`,
`crates/cellar/durability/raft/group_host/mod.rs:583-598`). In one private
transaction on the cell's current leader it requires:

- ordinary leader admission after the term barrier;
- no opening, suspended, preparing or retiring frame of the cell on the
  worker, as for binding claims
  (`crates/cellar/durability/raft/host_sql/cell_groups/opening.rs:141-149`),
  and the cell writer, which a pending producer holds;
- the row *Unfinished* at exactly the given step, and due at or before the
  captured clock;
- no intent of the parent except completed children in phase 3
  (`raft_bindings.rs:191-221`). Binding confirmation must first remove a
  settled child's phase-5 row (`raft_binding_recovery.rs:344-365`), as payload
  retirement already requires (`raft_payloads.rs:208-231`);
- at least the receipt's minimum durability.

It then marks the row *Interrupted*, deletes the parent's phase-3 intents as
`complete_rpc` does (`receipts.rs:333`), and retires the parent's payload
dependencies. That replaces `__sys_raft_payload_retire`, whose due query
selects only unfinished parents (`raft_payloads.rs:180-206`), and binding
recovery stops claiming phase-3 rows (`raft_binding_recovery.rs:268-273`), so
each obligation has one owner. The result is `[1]` when the command settles and
`[0]` when there is nothing to do. A writer refusal yields to a later turn, as
binding maintenance does (`dispatch/command/owned.rs:545-561`).

### Continuing or failing the parent

The owner continues a parent only by leaving its original continuation alone:
while a frame of the cell is live or parked on the leader, or a producer holds
its writer, discovery skips the cell. A continuation is an in-memory future or
VM. Committed state cannot rebuild it, and running the callback again would
replay its committed checkpoints. Once none remains, the owner fails the parent
under its original command by recording *Interrupted*.

### Children

The owner recovers no child itself. A child is resolved by its own identity:
by the binding task's retries within the deadline, then by binding recovery's
seal or observation of the exact child sequence. The owner only waits for both.

Retirement first queries the target's committed image under a fresh quorum
grant. An exact terminal receipt proves the sequence was consumed. An
unfinished receipt or expired-through floor also requires a current local
leader and an idle SQL writer. The worker checks for opening, suspended,
preparing, pending and retiring frames during that read. The floor proves
consumption after the retained horizon. The query reads receipt metadata and
returns a retirement status without loading the original business result or
creating another receipt or client row. At an S3 minimum it also proves
archive coverage of the observed image.

The source's claim transition retains its own receipt reference in the binding
intent. A later turn or leader proves the original receipt at its recorded
minimum before trying target retirement again. Settlement replaces the claim
reference with the settlement receipt. The final confirmation releases that
receipt and clears the intent. These transitions share the original parent and
child identities, including after the normal receipt retry horizon.

Before retirement, a separate bounded read checks the source intent under a
fresh quorum grant. It requires the same intent digest, busy lane and exact
claim reference as the proven receipt. The original command receipt supplies
the durability proof at the recorded minimum. The reader shares the effect
turn's metadata reservation until its SQL work joins, including after a
deadline. Release the source read before dispatching retirement so a same-group
target can acquire the same SQL credit. The read and retirement share the
existing retirement deadline.

The claim command binds the intent key and the digest of its immutable body
and selected target. The source writer compares both with its current row
before changing phase. The receipt's one-byte result proves whether the claim
entered. On restart, receipt lookup independently verifies the exact claim
input and minimum before it authorizes recovery of that same intent. The claim
no longer duplicates the metadata in the receipt or needs a callback result
budget larger than one byte. The private claim contract and shared class digest
change together under the format-1 cutover.

The target retirement request includes the exact logical target history and
the digest of the proven source claim input. The route, committed read and
target SQL writer check the target history. The forwarded response binds
the whole request, including the source claim digest, original child identity,
retry horizon and durability. This gives an exact retirement envelope that
survives physical group movement. A source claim digest alone grants no
target reservation or business admission.
The target writes the source claim digest into the sealed receipt in the
same transaction that advances the client's sequence. The writer and the committed
read both require that digest when proving a retained seal. At the expired
floor, the proof returns sequence consumption only. The receipt schema and
its class digest change together under the format-1 cutover.

Other work that a checkpoint committed keeps its own owner: outbox and
EventStream deliveries, provider operations and Workflow steps. Canonical SDK
calls from an RPC are not journaled by the framework; the caller persists their
identity and input ([qualification](qualification.md#shared-execution-and-proof-contract)).
*Interrupted* makes no claim about them; see [decision 4](#decisions).

#### Vacant target sequence admission

The earlier protocol kept the source lane busy when the target had no
receipt or floor for the sequence and could not admit a seal. Source expiry
allowed recovery to claim its local intent while a delayed request could still
hold admission or be waiting for the target writer. A quorum absence read
proved the state of one committed image. A reservation and source arm now
bind every business request to the exact target admission.

**Reservation and arm.** Ordinary dependent commands obtain admission
authority from both groups.

1. The source proves a prepared intent identifying the tentative next lane
   sequence, exact target history, contract, input digest, minimum and original
   deadline. Preparation grants enrollment and reservation authority. It
   leaves the source's committed destination counter unchanged and grants no
   business entry. If the candidate changes, select the replacement through
   the existing proved source transition before reserving its sequence.
2. The current target writer may reserve that next sequence for the exact
   prepared intent. A private reservation binds the source history, intent
   key and digest, selected target incarnation, client and sequence, target
   policy and original deadline. Admission charges target client, receipt
   and physical-byte headroom for eventual retirement. The target returns a
   Quorum or S3 proof of that same reservation. An exact retry can recover it
   after response loss. Conflicting and stale reservations refuse separately.
3. The source installs an arm only after verifying the target reservation
   proof and checking the original intent and expiry. Arming and the pre-arm
   abort serialize on the source writer. An arm advances the source's
   destination counter and authenticates the exact target reservation to
   the business request. Every local and forwarded target business entry
   must verify that arm and the matching live reservation. A historical
   prepare proof, ordinary command grant or delayed request lacking this
   proof cannot enter. The target writer orders business entry, retries and
   sealing against the same reservation. A successor either returns the
   original receipt or proves that the reserved sequence was sealed. It
   cannot redirect an armed request or substitute another identity.
4. A proven pre-arm abort closes the source intent without advancing either
   counter or claiming a target business outcome. Even if reservation
   admission was delayed or its response lost, the aborted prepare can
   never acquire an arm. A tentative target reservation can be removed only
   after authenticating that exact source abort. A delayed reservation must
   check the source's current prepare state. An admission racing the abort
   may leave a temporary reservation for cleanup, and still cannot authorize
   business entry. Keep the abort proof until that cleanup is established
   with the original reservation authority. Only preparations that never
   armed can be replaced at the same tentative sequence. The target serializes
   replacement against any remaining tentative reservation.

Reservation and cleanup share a bounded, per-target-writer turn. The target
owner obtains the turn before proving the live source prepare and holds it
through reservation apply or joined rollback. Cleanup waits for the same turn
and obtains a current target barrier before certifying absence. A successor
revalidates the source prepare under its own target turn. This closes the gap
where a queued positive prepare read could outlive the abort proof.
The turn must allow a source read when both cells share a group and the SQL
pool has one slot. Acquire the reservation turn before taking a target SQL
lease. Park the originating writer at its proved checkpoint while the target
reads the prepare. Resume that writer to commit the arm, then park it again
before target business dispatch.

Private binding commands now use binding-specific authenticated peer purposes
and target admission. The arm adds a second proof to that admission. A
purpose-separated source read must bind the exact arm row to the selected
source version and independently establish archive coverage at an S3 minimum.
The target writer then checks the corresponding reservation before business
entry. The existing cell version token authenticates the image and witness.
The source read must also authenticate the row and achieved durability.
After waiting for archive coverage, recheck the exact source decision under a
fresh quorum read. A later image can contain an abort or a changed selection.
Its higher sequence alone cannot renew a prepare proof from the earlier image.
The private prepare reader uses an authenticated peer purpose distinct from
business commands and retirement. A match binds the selected source row to
the exact target request, target schema and original deadline. A quorum read
serves Quorum requests. An S3 match also requires coverage of the selected
image and a second quorum read matching the same prepare after the archive
wait. A refused or unmatched preparation grants no reservation authority.
The private reservation receiver acquires the target turn before calling
this reader. It carries the captured target term into SQL admission, so a
leader that regains ownership must read the source again. An admitted
reservation retains the turn with its command owner through apply or joined
rollback, including when the caller stops waiting. An exact retry can observe
the tentative row at the requested durability without allocating another
maintenance receipt.
Reservation routing keeps the complete source and target request and the
original deadline across a lost reply or a change of placement. The sender
accepts only a reservation reply for that exact prepared request and target
history at the required minimum. The reply digest includes the source history,
schema and minimum, the prepared row identity, and the target request, schema
and original deadline. Relative transport timeouts and placement are outside
that digest. Retirement receipts and expired-through floors have a separate
reply format. Silence or exhausted routing leaves the original reservation
outcome unresolved.

The ordinary sender proves the reservation-open state after preparing and
selecting the exact target. Opening reserves a fixed-width arm field and, for a
first destination, a row with a zero predecessor. It leaves the committed
destination counter unchanged. When the source already knows the target history,
it opens the reservation in the Prepare savepoint. One source checkpoint then
covers both the intent and the reservation before the first target request.
The target still checks the source's current open decision while holding its
reservation turn. When the source needs target enrollment, it proves the
Prepare checkpoint before requesting enrollment and opens the reservation after
selection. After the target reserves the child identity,
the source verifies the exact receipt and replaces the existing fields to
commit the arm and destination counter together. Each predecessor key holds the
source epoch and lane and the canonical target history digest. This fixed width
keeps destination rows off overflow pages. A proved pre-arm abort deletes its
exact zero predecessor before releasing the source lane, and retains any
previously committed predecessor. The source schema uses the format-1 hard cutover. The
target proves that arm with a fresh source read before entering the business
operation. Both hops use the original deadline. A business request carries the
same identity, request digest, selected history and durability across retries.

The target receipt layout can hold a tentative child at its final
`(client, sequence)` key. A virgin lane holds a zero client watermark until
the writer publishes a seal. This format-1 cutover changes the shared class
digest. A tentative receipt consumes a real slot and its physical pages.
Initial reservation admission also accounts for its outer receipt and
maintenance client. The business writer replaces the exact tentative row on
its first durable checkpoint or terminal commit and advances the existing
client watermark in that transaction. The tentative row holds one extra
receipt slot for the unfinished owner. The first checkpoint carries that
slot forward, and completion, seal or abort releases it. A rollback preserves
the row, slot and previous watermark.

Recovery claims an open reservation as a pre-arm abort and an armed
reservation as retirement. The live invocation holds the request bytes and the
durable intent records the original identity and digest. The source reserves
the compact recovery reference slot at preparation. A claim replaces those
bytes in place, preserving the packed SQLite row width. The target requests
prove the exact source claim while holding the target turn. Each claim or settlement retains its normal
command receipt when the source phase and that receipt commit together. The
source intent carries the exact reference used to rediscover the receipt and
prove its durability. A flag on the linked receipt prevents pruning until
the next source phase releases it in the same transaction. Pre-arm abort
deletes the tentative row and releases a virgin client slot. Armed retirement
seals a tentative row in place. For an unfinished child, the joined target writer can settle
the original due checkpoint in place after checking for unfinished descendants.
An already-terminal child supplies its existing receipt. Target mutations
use a dedicated image proposal and allocate zero command receipts. A caller
timeout leaves the bounded
owner in charge through late apply or joined rollback. The source releases
its lane after exact Quorum or S3 target proof at the recorded minimum.

Past the original receipt horizon an authenticated armed claim can use the
target's expired-through floor to prove sequence exclusion for lane cleanup.
Pre-arm abort requires an exact tentative row or a still-vacant sequence.
The floor cannot furnish an expired result. The owner-loss oracle below still
needs to exercise these transitions through leader changes, restarts and
movement at the recorded minima. Receipt counts and a one-byte result alone
do not establish SQLite page-level capacity.

Two SQLite controls distinguish the remaining byte limits. Inserting the
first unfinished due-index entry grew a ten-page image to twelve pages with
110 earlier unfinished rows. At the ten-page limit SQLite kept the tentative
row and the original sequence floor. In a separate four-page image with 31
retained system receipts, an ordinary expiry attempted to append a new system
receipt and rolled back. Exact armed retirement committed the original
checkpoint as `Interrupted` at the same page limit. Receipt-free expiry in a
512-byte image with overflow pages required a further layout cutover. The due
index now sorts fixed-width deadlines. Expiry keeps the original step and due
time together in the terminal checkpoint, preserving the receipt's packed
width and releasing only the active index entry. Tests cover rollback,
ordering across a byte boundary and replay of the exact deadline with zero
free pages. An admitted child can enter or seal in place with the same
physical row width. Entry erases the tentative claim while preserving its
due-index key. Sealing removes the active key and stores the exact claim and
original due time together for private reconciliation. Byte-cap coverage for
first admission, a vacant target seal and ordinary results remains due.

The source has a separate byte-cap gap. Earlier fixed-page SQLite controls
isolated the claim reference, pin insertion and rekey, the first system
client watermark, and the ordinary receipt that commits the transition.
Storing the pin on the ordinary receipt removed the separate index operations.
The compact reference removes claim and settlement growth in the intent row.
Inserting the ordinary receipt can fail after the settlement update succeeds
and roll back the entire transition. The first durable checkpoint reserves
a real row for the history's system client while the command can still roll
back. Destination sequence rows and intent index keys now have bounded widths.
The intent uses a rowid table so variable-length bodies stay out of interior
cells during confirmation. Focused rollback controls confirm both deletions
at capped page counts.

The first unresolved intent now funds exactly the remaining source recovery
receipts. A dedicated tree holds fixed-width placeholders at the next
sequences of the exact source maintenance client. Claim, settlement and
confirmation replace those rows in place. Duplicate lookup and pruning use
the same command identity and retention rules across both receipt trees.
The placeholder's pages count against the existing receipt byte allowance.
An intervening ordinary maintenance command may advance the same client
only if its transaction can keep funding the outstanding intents. If the
write or replenishment fails, the transaction keeps the original client
floor, proof and placeholder. A stale no-op can need replenishment because
it has changed no obligation. A capped control refused that no-op and then
committed the still-due claim at the unconsumed sequence.

A control with 64 KiB pages used all sixteen pages of a 1 MiB image and
retained all three ordinary recovery receipts without extending the file.
The already allocated B-trees had room for those records. The three
transitions still wrote four, five and five WAL frames, respectively.
The capacity calculation has to account for B-tree headroom and the
separate capture limits on dirty pages.

Independent owner loss still needs qualification with full receipt count,
client count and physical bytes. Initial intent and destination admission
and variable business results can need new pages. A terminal named RPC
commits its result and pending application changes in one transaction. At
the image ceiling, a result that needs new pages rolls back the pending
changes. Recovery seals the tentative target if no target checkpoint
committed. After a checkpoint it can settle the original target as
`Interrupted` and preserve the earlier committed changes. The capped
storage test exercises both outcomes with a valid-size result.

Authenticated pre-arm abort proves a vacant sequence without a write.
Armed retirement refuses vacancy and keeps the original identity unresolved.
A focused test exercises both outcomes at concurrent receipt, client and
byte ceilings.
The pre-arm abort test also exercises a committed tentative reservation at
those limits. It reads back the exact reservation, refuses changed input,
and releases the tentative row and unused client while preserving the original
maintenance receipt and image size. The independent lost-reply cut remains due.
The separate dirty-page capture limit still needs coverage.

**Fault oracle.** Fill the target's receipt, client and physical byte budgets
independently and together, including protected latest receipts. Use the
normal named-binding path and hold the exact original frames at these cuts:

- Delay the reservation before target admission and kill the source leader.
  A successor may prove a pre-arm abort. The delayed reservation and an old
  unarmed business request must produce no target business effect or sequence
  advance.
- Lose the reservation reply after target commitment. Exercise both sides
  of the source arm/abort race. A successor either reuses the original
  reservation and child identity or proves pre-arm closure and removes the
  tentative reservation. A different input must not take a live reservation.
- Lose the business reply after target commitment. Move or kill the target
  leader, replenish ordinary work up to the remaining caps and reconcile the
  exact armed identity. The target returns the original result if it
  committed, or publishes the exact seal if it did not enter. The source
  returns a proven *Interrupted* after its abandoned parent and children
  settle. Independently read committed business state and both counters to
  verify the outcome and the next call's contiguous sequence.
- Replay the old prepare, arm and business frames after cleanup, retained
  restart and placement movement. Repeat at Quorum and S3, including a
  lost S3 acknowledgement and an archive outage. Exact proof stays pending
  at an S3 minimum until independently verified coverage reaches the
  selected reservation, seal or original receipt.

## Resend outcomes by stage

| Stage | Receipt row | At the leader today | Forwarded today | After increment 3 |
| --- | --- | --- | --- | --- |
| Running, before any checkpoint | none | Waits for the writer, then returns the original result if it completed, or runs once if it rolled back | Same | Unchanged |
| Running after checkpoint k, live or parked | Unfinished | `Uncertain`, ambiguous | `Unavailable`, ambiguous | `Uncertain`, ambiguous, on both paths |
| Abandoned, before its due time or with an unsettled child | Unfinished | `Uncertain`, ambiguous | `Unavailable`, ambiguous | `Uncertain`, ambiguous, on both paths |
| Settled | Interrupted | — | — | `Interrupted { command, checkpoints: k }`, not ambiguous |
| Completed | Completed | The original result | The original result | Unchanged |
| Pruned after its retry horizon | client floor | `CommandExpired` | `CommandExpired` | Unchanged |

Once a marker exists, no stage runs the callback again. A resend under an S3
minimum returns *Interrupted* only after archive coverage of the settled row,
as for any S3 receipt ([protocols](protocols.md#local-command-s3-response-gate));
during an archive outage it stays ambiguous.

## Dependent-call retry by identity

**Decided on 2026-12-02 ([decision 2](#decisions)): yes, as increment 1. It
does not replace the owner.**

Before increment 1, a binding task retried only a typed refusal before admission
(`cell_bindings.rs:1095-1134`). Any other failure returns `CallError`
(`cell_bindings.rs:1166-1186`), and until increment 1 lands the binding
contract does not retry transmitted or ambiguous requests
([named bindings](named-bindings.md#source-intent-and-target-proof)). The
dispatcher's own repair for forwarded public commands reads receipts only
(`reconcile.rs:15-113`): it returns a committed receipt but never resubmits, so
a child whose entry a newer term excluded stays unknown (*inferred*).

Increment 1 lets the binding task retry its child as #255 retries a WebSocket
event (`crates/cellar/application/consensus/group_client/sql_ingress.rs:924-941`,
`sql_ingress.rs:1177-1190`):

- with the same child identity, target history, contract, input and options;
- after an ambiguous outcome, `NotLeader` or an `Unavailable` refusal, and
  after the refusals before admission that it retries today;
- at the existing admission retry interval, until the parent's original
  deadline, its continuation fence or its abort signal, whichever comes first;
- with sticky ambiguity: the intent is recorded as refused, and `CallError`
  reports a known outcome, only if no attempt was ambiguous.

A callback that fails before it stages any root checkpoint leaves no attempt
ambiguous. Its SQL worker proves that every private write rolled back, so the
task returns the refusal at once. Retrying would only rerun the failure, as a
response over the result bound does, until the parent's deadline.

Stateless ingress gets the same rule for every origin, not only WebSocket
events, and keeps its proof that another request consumed the sequence
(`sql_ingress.rs:896-924`).

The retry is safe because a receipt binds one client and sequence to one
request digest (`receipts.rs:189-267`). A committed duplicate returns the
original receipt without running application code. An attempt still in flight
holds the target cell's writer until it resolves. An attempt that a newer
barrier excluded can never commit later
([design](design.md#runtime-and-persistence)). A child's client and sequence
come from a lane that stays busy until settlement, so no other request can take
that sequence (`raft_bindings.rs:71-127`).

The retry is not enough alone. It ends at the parent's deadline and cannot help
when the parent's own leader moves, the handler fails for its own reasons or
the process dies. The owner covers those cases.

## Interactions

**Leader moves.** The old continuation ends once its term is no longer current
(`suspended_rpc.rs:531-549`), and a proposal outside the new leader's log can
never commit after that leader applies its term barrier
([design](design.md#runtime-and-persistence)). The marker replicates with the
image; the new leader observes its groups' effect hints and discovers it
(`controller/effects/mod.rs:198-238`). Settlement runs only on the leader. A
lost settle reply is rediscovered while the row is still *Unfinished*, and a
repeated settle on an *Interrupted* row returns `[0]`. A settle that races the
old final proposal serializes through the log as described above. Child retries
follow the target's leader through ordinary routing.

**Split and merge.** Receipt rows, their owner state and intents are cell state
and move with the image; the destination recomputes the effect summary from it
(`apply/images.rs:329`). Sealing fences the source's continuations and refuses
the settle command (`owner.rs:721-732`); the destination settles after
activation. Parent settlement compares no terms, so movement needs no special
case. Child claims keep comparing terms only within one physical history
(`raft_binding_recovery.rs:212-240`).

**Park and wake.** The due time joins `next_due_unix_millis`, so park refuses
while it falls inside the park window (`owner.rs:1517-1541`). Otherwise the
park certificate keeps it and the runtime wakes the group then
(`crates/cellar/durability/raft/cell_groups/runtime/worker.rs:734-756`).
Unresolved intents still refuse park through `pending_calls`
(`owner.rs:1540`). Wake keeps its fresh-quorum barrier before discovery.

**Archive outage.** A Quorum-minimum settlement proceeds within the existing
archive-debt bound. An S3-minimum settlement commits at Quorum and then waits
for its S3 proof, as any S3 maintenance command does. If the proof times out,
the turn fails and backs off, but the row is already *Interrupted* and is not
selected again; resends stay ambiguous until coverage arrives. A cut pins a
whole group root ([protocols](protocols.md#apply-checkpoint-and-archive)), so
coverage of the settled row covers every earlier checkpoint.

**Zero-quorum restore.** The fresh incarnation fences every old executor. The
restored cut's markers are past due, and they settle after the new quorum's
barrier and their children's recovery. A child whose target cannot be
reconciled keeps its parent ambiguous: the explicit unresolved outcome that
case [17](primitive-acceptance-cases.md#17-primitives_zero_quorum_fresh_incarnation)
requires, never a fresh identity. A lost Quorum-only suffix can restore fewer
checkpoints, or no marker; a resend then receives *Interrupted* with the
restored count, or runs the callback once. That is the documented Quorum RPO.
An S3 checkpoint is archive-verified before its continuation, so an S3
invocation keeps every checkpoint it continued past
([qualification](qualification.md#shared-execution-and-proof-contract)).

**Retention horizons.** *Interrupted* lives on the receipt row and expires with
it. Resends receive it until maintenance prunes the row and `CommandExpired`
afterwards, the documented post-horizon behavior of case
[28](primitive-acceptance-cases.md#28-primitives_receipt_retention_pruning_and_recreation).
Pruning an expired *Unfinished* receipt advances the original client's floor
and clears the parent's completed child rows in the same transaction.
Unresolved intents stay with binding recovery. An unfinished parent's live
payloads and a binding's claimed or unconfirmed settlement receipt can hold the
prefix. Automatic maintenance counts only the expired rows before those holds
toward capacity and can reclaim a different client's eligible prefix in the
same transaction.

**Receipt admission.** The first checkpoint charges its own receipt and one
slot for settlement against the retained-receipt limit. When the private
owner has yet to issue a command, the checkpoint also reserves its exact
system client floor. The first private receipt consumes the floor. If the
last durable obligation settles without a private receipt, the transaction
releases the unused floor. Completing, interrupting or pruning the parent
releases its reserved settlement slot. An expiry of the original receipt
publishes the exact terminal checkpoint without allocating a command
receipt. A stale selection leaves these reservations in place.
The target of a dependent call owns its own receipt budget, and the namespace's
byte quota also applies to recovery.

A pending child intent reserves three source slots for claim, settlement and
confirmation. Each committed transition exchanges one reservation for its
maintenance receipt. A retention hold protects the current proof across
target outages. With a proved pre-arm abort, vacancy completes cleanup
without allocating a target row. An armed vacancy keeps the source lane and
original identity unresolved. The private retirement operation can still
report retained receipts and expired floors, including receipts sealed by
the armed reservation path.

**Deadlines, clocks and cancellation.** The due time is the original wall
deadline, pinned once. A wall-clock jump moves only this hint: a backward jump
delays settlement, a forward jump makes discovery earlier, and the exclusion
and row states keep either safe
([case 30](primitive-acceptance-cases.md#30-primitives_clock_discontinuities_and_timer_generations)).
Dropping the original response waiter cancels nothing the controller admitted
(`controller/commands.rs:34-36`). An abort ends a child's retries, while the
attempt in flight still completes (`cell_bindings.rs:953-974`). The owner's
commands use their own maintenance deadline (`turn.rs:514-552`).

**Shutdown and restart.** Handoff retires idle callbacks parked at proven
checkpoints so an admitted caller can finish draining its event. A retired
callback returns an uncertain outcome tied to the original command. Entered
checkpoint and host I/O keep their normal completion paths. The joined SQL
owner aborts any remaining frames and keeps their durable markers.
Restart registers each group's effect hint and
discovers them again, as case
[18](primitive-acceptance-cases.md#18-primitives_cancellation_capacity_and_joined_shutdown)
requires.

**Native callbacks and events.** A native callback keeps its lease and retry
contract (`native_work.rs:218-236`, `native_work.rs:298-335`); the owner settles
only an abandoned attempt's marker. Event invocations from WebSocket, Queue and
EventStream ingress are cell RPCs and settle the same way.

## Increments

1. **Dependent calls retry their identity** (implemented). No format change. `run` in
   `cell_bindings.rs`, `retry_command` for every origin in `sql_ingress.rs`, and
   the named-binding contract text.
2. **The owner.** The receipt owner states and pinned due time, continuation
   writes that refuse *Interrupted*, the summary projection and admission
   bound, the settle contract for every cell RPC class with its effect
   registration and worker exclusion, discovery in the effect scan, seals
   written as *Sealed*, and the removal of `__sys_raft_payload_retire` and of
   the phase-3 claim. The S3 receipt verifier compares the owner state as a
   stored field (`crates/cellar/durability/raft/cell_groups/archive/receipt.rs:53-62`).
   This is a format-1 hard cutover of the receipt schema and of each cell RPC
   class's schema digest: fresh namespaces and matching binaries. Until
   increment 3 lands, resends of an *Interrupted* row keep answering ambiguous
   `Uncertain`.
3. **The public outcome.** `CommandFailure::Interrupted { command, checkpoints }`
   ([decision 1](#decisions)); reply codes in the command and receipt wires
   (`crates/cellar/durability/raft/command_cell_wire.rs:237-378`), including
   one that reports a pending invocation as ambiguous `Uncertain` instead of
   `Unavailable`; the definite-error text of `CellCommandError`
   (`dispatch/command/mod.rs:34-46`); receipt lookup; the
   [API reference](../../../22-api-reference.md); and the contract text in
   qualification, protocols and named bindings. The recovery drills' oracles
   change from unknown to *Interrupted*.

Increments 2 and 3 may land together.

## Qualification

| Increment | Owning tests | RF3 and RustFS |
| --- | --- | --- |
| 1 | Retry classification and sticky ambiguity, beside `session_events_retry_their_identity_only_while_the_outcome_can_resolve` (`sql_ingress.rs:1248-1284`) and in `cell_bindings` | A child that commits and loses its reply, and a child whose target leader moves before commit: the parent completes, and independent state shows one child mutation |
| 2 | The receipt state machine and pruning (`receipts_tests.rs`); discovery order and gating (`effect_scan_tests.rs`); the summary projection and bound (`apply/summary_tests.rs`); the settle command's idempotence and its refusals of a stale step, an unsettled child and a live frame; settlement racing a parked frame that resumes | A handler error after a checkpoint; a parent leader SIGKILL during a held child; a deadline miss under a held child; park and wake; retained restart; settlement during a RustFS outage |
| 3 | Wire codecs, including refusal of unknown codes; error mapping | A resend at every stage, at the leader and forwarded; the recovery drills' new oracles |

Every RF3 case runs native, in both image modes and both durability minima,
through `native_cell_groups_primitives`, and its real-RustFS variant runs
through `tools/multi-raft/cell_groups.py` against an owned backend.

The runner then reruns `sql-binding` under `retry`: all 16 executions, with no
resend window that ends unresolved. Its ledger needs an *Interrupted* record,
which `check-run` refuses for a `retry` cell. Under `leader`, which kills the
probe cell's leader during a dependent call, every resend must end in the
original result or *Interrupted* within the owner's bound, and independent
state must show the committed checkpoints once and no second child mutation.
The `leader` scenario needs the owner: without it, an operation pending across
the kill stays unknown until its receipt expires. Development runs remain
non-evidence; evidence needs the runner's Docker platform. No increment accepts
a formal case.

## Risks

- **A new meaning for a definite error.** *Interrupted* is the first definite
  error that reports a partial commit. A caller that reads every definite error
  as non-commit may repeat the operation under a new identity and duplicate its
  checkpointed writes. The amended contract, [rule 9](#contract), and the typed
  variant name this case, but callers must still learn it.
- **Exclusion gaps.** A gap cannot corrupt state, because the row states
  serialize through the log, but it can interrupt an invocation that would have
  finished.
- **Quiescence depends on binding recovery.** An unreachable target keeps its
  parent ambiguous for as long as it stays unreachable.
- **Hard cutover.** The receipt schema and every cell RPC class's schema digest
  change; mixed binaries and old namespaces refuse.
- **Retry load.** Retries add traffic during leader moves and outages. The
  retry interval and the original deadline bound them, and an overload refusal
  is never retried.
- **A new refusal.** The admission bound refuses new RPCs at a cell that has
  accumulated unsettled invocations.
- **Oracles.** The `leader` ledger must accept *Interrupted* only with matching
  independent state, and reviewers must agree that case
  [14](primitive-acceptance-cases.md#14-primitives_leader_loss_quorum_refusal_and_restart)'s
  "same-ID retries preserve original results" admits it for an operation that
  has no final result.
- **Qualification time.** S3 executions take 214–412 seconds on the shared
  development Mac ([progress](progress.md#cg-17-primitive-runner-and-development-platform)).

## Decisions

The user decided these on 2026-12-02, accepting each recommendation:

1. **Public outcome.** A settled unfinished invocation returns the new public
   `CommandFailure::Interrupted { command, checkpoints }`: a definite outcome
   that reports a partial commit. [Rule 9](#contract) records the amended
   contract that a definite error means the command did not commit. Pending
   invocations answer ambiguous `Uncertain` on every path, forwarded resends
   included. Not chosen: leaving resends ambiguous, which cannot tell a running
   invocation from a finished one, and storing a framework error as the
   result, which would claim a final transaction that never committed.
2. **Dependent-call retry.** Binding calls retry their own child identity
   until the parent's original deadline, with sticky ambiguity, in cell
   bindings and stateless ingress. This is increment 1, and it amends the
   no-retry rule of the
   [named-binding contract](named-bindings.md#source-intent-and-target-proof).
3. **When to settle.** Only after every framework-journaled child has its final
   outcome. *Interrupted* therefore means that nothing the invocation started
   can still take effect through the framework, and a parent stays ambiguous
   while a target is unreachable.
4. **Canonical SDK calls from RPCs** stay application-owned. *Interrupted*
   makes no claim about them, a limit this design documents under
   [Children](#children). Revisit with case 9.
5. **Retention.** Ordinary receipt retention, with no pinned rows:
   `CommandExpired` is the answer after the horizon.

Three follow-ups need no decision: a resend that waits for a live original
continuation instead of answering ambiguous, earlier settlement of an
invocation without children once its handler fails, and settling seals as
*Interrupted* with zero checkpoints.
