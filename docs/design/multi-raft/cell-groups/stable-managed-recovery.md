<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Stable managed-group recovery

Purpose: Define zero-quorum recovery of stable managed groups, which today have no managed recovery entry point.

Status: implemented for CG-13; see [Implementation](#implementation). It
extends the
[zero-quorum recovery protocol](protocols.md#zero-quorum-recovery-and-transition-closure)
without changing its rules for interrupted transitions.

## Problem

Managed recovery can start only from an interrupted split or merge. Each stage
is bound to that transition:

| Stage | Current owner |
| --- | --- |
| Basis | `RaftFleetControl::transition_recovery_basis` resolves an admitted transition operation |
| Fleet slot | The transition's record holds the rooted `active-disruption` slot, one of Evacuation, Restart, Transition or Park |
| Intent | `ManagedRecoveryIntentBasis` records the transition operation, plan digest and optional publication |
| Directory barrier | `select_managed_recovery_barrier` requires a transition journal that owns the topology and writes `RecoveryPhase::ManagedSource { transition, plan, groups }` |
| Completion and retirement | Supersede that transition and release its disruption slot |

When every voter of a stable managed group is lost, no transition exists to own
recovery. The formal stable case, `all_disks_deleted_restore_all_cells`, restores
through the unmanaged range directory instead. Staging an artificial split or
merge to reach the managed path is not allowed. Neither is weakening the Fleet,
directory, fence or fresh-incarnation checks.

## Contract

Every rule of the zero-quorum protocol still applies:

- Pin an exact recovery set before fencing, and verify its complete remote closure.
- Fence every possible voting lineage of the selected histories, including the
  platform's launch authority.
- Create fresh group and cell incarnations, and node, member, disk and process
  identities.
- Restore SQLite state, receipts and client floors without callbacks.
- Publish every replacement range in one topology mutation.
- Require a fresh quorum and a committed activation before serving.
- Resume the identical request after an unknown outcome; never pick a newer
  archive cut once the request is admitted.

A stable recovery additionally refuses when any disruption is active, the
directory has an import or a recovery lock, any transition journal owns the
topology, or a selected group is not a current, unparked managed history.

## Design

1. **Fleet admission.** A fifth `active-disruption` kind, `Recovery`, records
   the catalog, namespace, recovery operation, request, principal, the exact
   selected group histories, and the pinned Fleet and directory roots. One CAS
   admits it only when the slot is empty. An exact retry reopens the record.
   Ordinary evacuation, restart, transition and park admission then refuse, as
   they do for any held slot.
2. **Directory selection.** `observe_managed_stable_recovery` reads one rooted
   view and returns the selected current routes as archive sources. It refuses
   an import, an existing recovery lock, or a transition journal that owns the
   topology.
3. **Intent basis.** `ManagedRecoveryIntentBasis` gets an owner discriminator:
   `Transition { operation, plan, publication }` or
   `Stable { operation, admission }`, where `admission` is the Fleet record
   digest. The record changes under a hard cutover; format markers stay at 1.
4. **Barrier.** For a stable owner, `select_managed_recovery_barrier` requires
   the pinned directory root and no transition owning the topology. Holds must
   match the selected routes in order. It then writes a managed recovery phase
   that names the stable owner. `owns_transition` stays false for it, and
   startup blocks on exactly the selected groups.
5. **Fence inventory.** The required lineages are the initial members, retained
   membership bindings and permanent movement admissions of each selected
   history. These are the same inputs the transition path collects.
6. **Replacement through activation.** Replacement plans, reservations under
   the recovery slot, seeds, seed quorums, the single publication CAS, attachment
   and activation keep their current rules, applied to the selected ranges.
7. **Completion.** One directory CAS records the completion receipt and
   supersedes the selected histories rather than a transition.
8. **Release and retirement.** Release and serving selection are unchanged.
   Retirement retires the old histories in batches; its final Fleet CAS releases
   the `Recovery` slot.

The operator surface adds stable basis and admission calls to
`RaftFleetControl` and the matching managed operator steps. Voter actions for
seeding, attachment and activation are reused.

## Tests

Native managed fixtures in both image modes cover:

- all-voter erasure of a stable group, restoring every cell with its receipts
  and no callbacks;
- refusal while a transition, evacuation, restart or park holds the slot;
- refusal of a stale Fleet or directory root, a partial fence or an archive hold
  that misses a selected route;
- lost responses at admission, barrier, fence, publication, settlement and
  retirement, each resuming the same request;
- refused old-host restarts and old version tokens;
- fresh S3 writes and a retained restart of the new quorum.

The `rustfs_disaster` profile's `managed-reclaimed` scenario then drives the
same path through the Docker drivers.

## Implementation

The design above is implemented with these concrete choices:

- **Owner.** `ManagedRecoveryOwner` is either `Transition { operation, plan }`
  or `Stable { operation, admission }`. The directory lock phases
  `ManagedSource` and `ManagedPublished`, the intent basis, the publication
  input and the completion record all carry it. `owns_transition` is true only
  for a transition owner. `owned_by` matches either owner's operation. The
  basis keeps `publication`, which a stable owner never sets. The records
  change under a hard cutover; format markers stay at 1.
- **One operation ID.** A stable recovery's operation ID names both its Fleet
  admission and its staged intent. A transition recovery still uses an
  operation ID distinct from the transition's.
- **Admission.** `admit_managed_stable_recovery` refuses unless:
  - the disruption slot is empty;
  - no topology intent is active and the resource book is idle;
  - the namespace is declared;
  - the directory has no import, recovery lock or owning transition;
  - every selected group is a live, managed history whose route is current,
    in range order;
  - the directory root equals the root the caller pinned.

  An exact retry returns the rooted admission. A changed retry refuses. A
  released operation ID can't be reused. The slot's guard refuses generic
  history, admission and slot writers, and topology moves, while the
  recovery holds it.
- **Parked groups.** An in-progress park holds the slot, so admission refuses
  it. A group whose park has settled needs no separate check: the fence covers
  its lineages and the verified archive closure covers its state.
- **Completion.** The directory records the completion receipt under
  `recovery-completion/<operation>` and supersedes no transition. Serving
  release and later reads verify that receipt.
- **Retirement.** The selected histories become
  `Retired { operation: <recovery operation> }`. The final Fleet CAS releases
  the slot. Fleet inventory proves those histories retired from the admission
  record and the retirement cursor, so a later evacuation still succeeds.
- **Operator API.** The stable-specific calls are:
  - `RaftFleetControl::stable_recovery_sources`;
  - `admit_stable_recovery` and `stable_recovery_basis`;
  - `prepare_stable_recovery_hold` and `acquire_stable_recovery_hold`;
  - `verify_stable_recovery_archives`.

  The staged intent then uses the existing `*_transition_recovery_*` calls
  from barrier through retirement. The Docker operator exposes matching
  `stable_*` steps.
- **Not included.** There is no cancellation before the barrier. An admitted
  stable recovery holds the Fleet slot until retirement.

## Affected owners

- `fleet_catalog/disruption.rs`, plus a new `managed_recovery_admission.rs`
  beside the existing `managed_recovery_*` modules
- `fleet_catalog/managed_recovery_intent.rs`, `managed_recovery_inventory.rs`,
  `managed_recovery_settlement.rs` and `managed_recovery_retirement.rs`
- `cell_groups/directory/transition.rs` and `cell_groups/directory/recovery/`
- `fleet/management/raft/` for the operator API
- `tools/multi-raft/node/managed_recovery.rs` for the operator steps
