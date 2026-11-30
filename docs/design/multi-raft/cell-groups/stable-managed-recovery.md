<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Stable managed-group recovery

Purpose: Define zero-quorum recovery of stable managed groups, which today have no managed recovery entry point.

Status: design for CG-13. Nothing here is implemented. It extends the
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

## Affected owners

- `fleet_catalog/disruption.rs`, plus a new `managed_recovery_admission.rs`
  beside the existing `managed_recovery_*` modules
- `fleet_catalog/managed_recovery_intent.rs`, `managed_recovery_inventory.rs`,
  `managed_recovery_settlement.rs` and `managed_recovery_retirement.rs`
- `cell_groups/directory/transition.rs` and `cell_groups/directory/recovery/`
- `fleet/management/raft/` for the operator API
- `tools/multi-raft/node/managed_recovery.rs` for the operator steps
