<!-- Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0. -->

# Unmanaged sealed-split recovery

Purpose: Define zero-quorum recovery of the parent of an interrupted, sealed and unpublished split in an unmanaged namespace.

Status: implemented for CG-13; see [Implementation](#implementation). It extends the static unmanaged
recovery boundary in the
[zero-quorum recovery protocol](protocols.md#zero-quorum-recovery-and-transition-closure).
Managed namespaces use the managed transition recovery instead.

## Problem

`RangeDirectory::prepare_group_recovery` restores one static group. Its fence
refuses with `Fenced` while any transition owns the topology
(`lock_recovery`). An unmanaged split can be cancelled only while it is
`Planned` or `Prepared`. Once its seal is authorized, nothing can restore the
parent after every voter is lost. CG-13's `unmanaged-unpublished` scenario is
exactly that state.

Fencing the parent alone is not enough. Installed children hold voters that
could still activate if the transition were later published. Superseding the
transition without a fence would let an old writer advance it.

## Contract

Every zero-quorum rule still applies. A sealed-split recovery also:

- restores the split's single parent from its archive cut, onto a fresh group
  with the same range;
- refuses a merge, a transition that is `Planned` or `Prepared` (cancel it
  instead), and a transition with a directory publication;
- fences the launch authority and every possible lineage of the parent and of
  every installed child;
- holds one directory lock that owns the transition. That lock refuses every
  transition advance and blocks startup of the parent and all children;
- supersedes the transition with the recovery's activation receipt, in the
  same CAS that removes the lock, so the children can never be published.

## Design

1. **Request.** `CellGroupRecoveryRequest` gains an optional transition
   binding: the canonical bytes of the split's directory plan.
   `prepare_transition_group_recovery(view, operation, plan, parent,
   replacement, hold)` builds it. Decoding requires:
   - a split shape with exactly one parent, equal to the source route;
   - an operation distinct from the recovery's;
   - no child group or incarnation equal to the replacement's.

   The record changes under a hard cutover; format markers stay at 1.
2. **Fence.** Before claiming the namespace, the fence verifies the parent's
   held closure, as today. It then refuses a replacement that reuses any
   child's initial member or node. `lock_recovery` accepts an owning
   transition only for the bound plan, and only while the journal is
   `SealAuthorized`, `Sealed`, `Installed` or `Archived` with no confirmed
   publication.
3. **Lock.** `RecoveryLock` gains an optional transition binding: the
   operation, the plan digest and every parent and child history. With it,
   `owns_transition` is true and `blocks_startup` covers all those histories,
   so `matching_transition` and `advance_transition` refuse.
4. **Publication.** The recovery's one topology mutation replaces the parent
   route. `publish_inner` accepts the recovery authority under a transition
   only when the recovery lock owns that transition.
5. **Completion.** `complete_group_recovery` writes the activation receipt.
   Then one directory CAS removes the lock and records that receipt as the
   transition's `recovery_settlement`, which also clears its active slot. A
   retried completion verifies the superseded journal.

The external fence authority receives the request digest. The request now
binds the plan, so the authority's inventory must include the children's
launches.

## Implementation

- **Request.** `RangeDirectory::prepare_transition_group_recovery` builds the
  binding. `CellGroupRecoveryRequest::transition` exposes it.
- **Lock.** `RecoveryLock` carries an optional `transition` binding: the
  operation, the plan digest and the sorted parent and child histories.
  Managed recovery locks never carry it.
- **Early refusal.** `fence_group_recovery` checks the transition state
  before it claims the namespace or reserves the replacement:
  - a static request refuses with `Fenced` while any transition owns the
    topology;
  - a bound request refuses unless its split is sealed and unpublished.

  Before this change, a refused static request had already reserved the
  replacement birth under its own digest. The lock CAS still checks the
  same conditions atomically.
- **Completion.** The activation receipt's digest becomes the split's
  `recovery_settlement` in the CAS that removes the lock. Later
  `cancel_transition` and `authorize_transition_seal` calls on the plan
  refuse with `Fenced`.

## Tests

Native unmanaged fixtures in `native_cell_groups_disaster` run in both image
modes:

- **`unmanaged_sealed_split_disaster_restores_parent`.** The split is sealed,
  every voter is erased, and the parent is restored with every cell and its
  receipts, no callbacks, and fresh S3 writes after quorum. While the split
  owns the topology, cancellation and the static recovery of the same parent
  refuse. While the lock exists, after the fence and after publication, the
  split still owns the topology and every advance refuses. After completion
  it owns nothing and every advance refuses.
- **`unmanaged_sealed_split_recovery_refusals`.** Binding refuses a one-to-one
  replacement, a merge, the split's own operation and a replacement that
  reuses a child group. The fence refuses a `Planned` and a `Prepared` split,
  and a replacement that reuses a child's member or node. Each refusal leaves
  the directory head unchanged and calls no fence authority.
- **`unmanaged_sealed_split_recovery_survives_lost_replies`.** An exact fence
  retry resumes the bound lock. Publication and completion each lose their
  head CAS reply and immediate reads, then exact retries return the same
  journal. Completion supersedes the split.

Not covered:

- a published split, whose refusal needs a fully published unmanaged split;
- child startup and installation under the lock. An unpublished child is
  never selected, and installation checks the same transition guard, but no
  case starts a child;
- the Docker operator steps and the `rustfs_disaster` profile's
  `unmanaged-unpublished` scenario, which still need this path's driver.

## Affected owners

- `cell_groups/directory/recovery/request.rs`, `mod.rs`, `publication.rs` and
  `activation.rs`
- `cell_groups/directory/mod.rs` (`publish_inner`) and `transition.rs`
- `tools/multi-raft/node/recovery.rs` for the operator steps, not yet
  implemented
