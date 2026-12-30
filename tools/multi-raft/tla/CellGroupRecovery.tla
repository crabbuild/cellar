-------------------------- MODULE CellGroupRecovery --------------------------
\* Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
EXTENDS Naturals

CONSTANTS Fault, FreezeBeforePin, LockBeforeFreeze

\* The durable journal has resolved whether a transfer switched routes.
\* Cuts 1, 2 and 3 are the parent checkpoint, child seed and child seed + tail.
\* Lineage 3 represents launchable hardware omitted by a current-roster scan.
Lineages == {1, 2, 3}
EffectsAt(cut) == CASE cut = 0 -> {} [] cut = 3 -> {1, 2} [] OTHER -> {1}
OldIdentity == <<1, 1>>
FreshIdentity == <<2, 2>>

VARIABLES journal, archive, fence, replacement
vars == <<journal, archive, fence, replacement>>

PermanentlyFenced == fence.launchRevoked /\ fence.lineages = Lineages

Init ==
    /\ journal \in {"ParentsSelected", "ChildrenSelected"}
    /\ archive = [head |-> IF journal = "ParentsSelected" THEN 1 ELSE 2,
                   issued |-> FALSE, sent |-> FALSE, frozen |-> FALSE, pin |-> 0,
                   initialPin |-> 0, s3Outputs |-> {1}, quorumTail |-> FALSE]
    /\ fence = [locked |-> FALSE, lineages |-> {}, launchRevoked |-> FALSE]
    /\ replacement = [identity |-> <<0, 0>>, effects |-> {}, published |-> FALSE,
                       checked |-> FALSE, publishedHead |-> 0,
                       barrier |-> FALSE, activated |-> FALSE, released |-> FALSE]

IssueArchiveWrite ==
    /\ journal = "ChildrenSelected"
    /\ ~archive.issued /\ ~archive.frozen /\ ~fence.locked
    /\ archive' = [archive EXCEPT !.issued = TRUE]
    /\ UNCHANGED <<journal, fence, replacement>>

\* Registry publication can retry a lost CAS against the version AFTER a
\* hold allocation. No newly dispatched request after permanent fencing.
SendRegistryCAS ==
    /\ archive.issued /\ archive.head = 2 /\ ~archive.sent
    /\ ~PermanentlyFenced
    /\ ~archive.frozen \/ Fault = "FreezeOnlySender"
    /\ archive' = [archive EXCEPT !.sent = TRUE]
    /\ UNCHANGED <<journal, fence, replacement>>

\* A request already in storage can complete even after its sender stops.
ArchiveChildTail ==
    /\ journal = "ChildrenSelected"
    /\ archive.head = 2
    /\ archive.sent
    /\ ~archive.frozen \/ Fault = "FreezeOnlySender"
    /\ archive' = [archive EXCEPT !.head = 3]
    /\ UNCHANGED <<journal, fence, replacement>>

AcknowledgeChildS3 ==
    /\ archive.head = 3
    /\ 2 \notin archive.s3Outputs
    /\ ~PermanentlyFenced
    /\ archive' = [archive EXCEPT !.s3Outputs = @ \cup {2}]
    /\ UNCHANGED <<journal, fence, replacement>>

AcknowledgeQuorumTail ==
    /\ ~fence.locked
    /\ ~archive.quorumTail
    /\ archive' = [archive EXCEPT !.quorumTail = TRUE]
    /\ UNCHANGED <<journal, fence, replacement>>

\* Selecting the full replay closure pins the operator's recovery point.
\* An old retained hold is a possible input, including a hold on the wrong side.
FreezeRegistry ==
    /\ FreezeBeforePin /\ ~archive.frozen
    /\ archive' = [archive EXCEPT !.frozen = TRUE]
    /\ UNCHANGED <<journal, fence, replacement>>

\* The runtime owns topology before touching any source registry. The CAS
\* freezes and retains the current head together. A controller reopening the
\* lock observes the same frozen pin, including after losing the CAS reply.
FreezeLockedRegistry ==
    /\ LockBeforeFreeze /\ fence.locked /\ ~archive.frozen
    /\ archive' = [archive EXCEPT !.frozen = TRUE, !.pin = archive.head]
    /\ UNCHANGED <<journal, fence, replacement>>

PinRecoveryCut(cut) ==
    /\ ~FreezeBeforePin \/ archive.frozen
    /\ archive.pin = 0
    /\ cut \in 1..archive.head
    /\ Fault = "UseParentAfterPublication" \/ cut = archive.head
    \* Acquiring a hold updates the registry, invalidating older CAS versions.
    /\ archive' = [archive EXCEPT !.pin = cut, !.initialPin = cut, !.sent = FALSE]
    /\ UNCHANGED <<journal, fence, replacement>>

ChooseRecoveryBarrier ==
    /\ archive.pin # 0
    /\ LockBeforeFreeze \/ archive.pin = archive.head \/ Fault = "UseParentAfterPublication"
    /\ ~fence.locked
    /\ fence' = [fence EXCEPT !.locked = TRUE]
    /\ UNCHANGED <<journal, archive, replacement>>

FenceLineage(v) ==
    /\ fence.locked
    /\ ~LockBeforeFreeze \/ archive.frozen
    /\ v \notin fence.lineages
    /\ fence' = [fence EXCEPT !.lineages = @ \cup {v}]
    /\ UNCHANGED <<journal, archive, replacement>>

RevokeLaunch ==
    /\ fence.locked
    /\ ~LockBeforeFreeze \/ archive.frozen
    /\ ~fence.launchRevoked
    /\ fence' = [fence EXCEPT !.launchRevoked = TRUE]
    /\ UNCHANGED <<journal, archive, replacement>>

HasFenceProof ==
    CASE Fault = "OmitOldLineage" -> fence.launchRevoked /\ {1, 2} \subseteq fence.lineages
      [] Fault = "IgnoreLaunchAuthority" -> fence.lineages = Lineages
      [] OTHER -> PermanentlyFenced

CanUsePinnedCut ==
    \/ archive.pin = archive.head
    \/ Fault \in {"IgnoreLateArchive", "UseParentAfterPublication"}

\* Seeding abstracts complete image verification and the fresh seed majority.
SeedReplacement ==
    /\ HasFenceProof
    /\ CanUsePinnedCut
    /\ replacement.identity = <<0, 0>>
    /\ replacement' = [replacement EXCEPT
            !.identity = IF Fault = "ReuseIncarnation" THEN <<2, 1>> ELSE FreshIdentity,
            !.effects = EffectsAt(archive.pin)]
    /\ UNCHANGED <<journal, archive, fence>>

CheckPublication ==
    /\ replacement.identity # <<0, 0>>
    /\ HasFenceProof
    /\ CanUsePinnedCut
    /\ ~replacement.checked
    /\ replacement' = [replacement EXCEPT !.checked = TRUE]
    /\ UNCHANGED <<journal, archive, fence>>

\* Directory CAS checks its own barrier. publishedHead is a history variable.
PublishReplacement ==
    /\ replacement.checked
    /\ ~replacement.published
    /\ replacement' = [replacement EXCEPT !.published = TRUE,
                                         !.publishedHead = archive.head]
    /\ UNCHANGED <<journal, archive, fence>>

FreshQuorumBarrier ==
    /\ replacement.published
    /\ ~replacement.barrier
    /\ replacement' = [replacement EXCEPT !.barrier = TRUE]
    /\ UNCHANGED <<journal, archive, fence>>

CommitActivation ==
    /\ replacement.barrier
    /\ ~replacement.activated
    /\ replacement' = [replacement EXCEPT !.activated = TRUE]
    /\ UNCHANGED <<journal, archive, fence>>

ReleaseServing ==
    /\ replacement.published
    /\ Fault = "ReleaseBeforeActivation" \/ replacement.activated
    /\ ~replacement.released
    /\ replacement' = [replacement EXCEPT !.released = TRUE]
    /\ UNCHANGED <<journal, archive, fence>>

Next ==
    \/ IssueArchiveWrite \/ SendRegistryCAS \/ FreezeRegistry \/ CheckPublication
    \/ FreezeLockedRegistry
    \/ ArchiveChildTail \/ AcknowledgeChildS3 \/ AcknowledgeQuorumTail
    \/ \E cut \in 1..3 : PinRecoveryCut(cut)
    \/ ChooseRecoveryBarrier \/ RevokeLaunch
    \/ \E v \in Lineages : FenceLineage(v)
    \/ SeedReplacement \/ PublishReplacement
    \/ FreshQuorumBarrier \/ CommitActivation \/ ReleaseServing

Spec == Init /\ [][Next]_vars

FairSpec ==
    /\ Spec
    /\ \A v \in Lineages : WF_vars(FenceLineage(v))
    /\ WF_vars(RevokeLaunch)
    /\ WF_vars(SeedReplacement)
    /\ WF_vars(\E cut \in 1..3 : PinRecoveryCut(cut))
    /\ WF_vars(ChooseRecoveryBarrier)
    /\ WF_vars(FreezeLockedRegistry)
    /\ WF_vars(CheckPublication)
    /\ WF_vars(PublishReplacement)
    /\ WF_vars(FreshQuorumBarrier)
    /\ WF_vars(CommitActivation)
    /\ WF_vars(ReleaseServing)

TypeOK ==
    /\ archive.sent \in BOOLEAN
    /\ archive.issued \in BOOLEAN /\ archive.frozen \in BOOLEAN
    /\ replacement.checked \in BOOLEAN
    /\ replacement.publishedHead \in 0..archive.head
    /\ journal \in {"ParentsSelected", "ChildrenSelected"}
    /\ archive.head \in 1..3
    /\ archive.pin \in 0..archive.head
    /\ archive.initialPin \in 0..archive.pin
    /\ archive.s3Outputs \subseteq EffectsAt(archive.head)
    /\ archive.quorumTail \in BOOLEAN
    /\ fence.locked \in BOOLEAN
    /\ fence.lineages \subseteq Lineages
    /\ fence.launchRevoked \in BOOLEAN
    /\ replacement.identity \in (0..2) \X (0..2)
    /\ replacement.effects \subseteq {1, 2}
    /\ replacement.published \in BOOLEAN
    /\ replacement.barrier \in BOOLEAN
    /\ replacement.activated \in BOOLEAN
    /\ replacement.released \in BOOLEAN

PublicationRequiresPermanentFence ==
    replacement.published => PermanentlyFenced

PublicationUsesSelectedSide ==
    replacement.published /\ journal = "ChildrenSelected" => archive.pin >= 2

RecoveryPreservesS3 ==
    replacement.published => archive.s3Outputs \subseteq replacement.effects

PublicationUsesCurrentHead ==
    replacement.published => archive.pin = replacement.publishedHead

ReplacementUsesFreshIdentity ==
    replacement.published =>
        \A i \in 1..2 : replacement.identity[i] # OldIdentity[i]

ServingNeedsFreshActivation ==
    replacement.released =>
        replacement.published /\ replacement.barrier /\ replacement.activated

StableCutEventuallyServes ==
    (<>[](fence.locked /\ archive.pin = archive.head)) => <>replacement.released

FrozenRecoveryServes == archive.frozen ~> replacement.released

FrozenRaceUnreachable ==
    ~(archive.issued /\ archive.frozen /\ archive.head = 2 /\ replacement.released)

AdvancedCutUnreachable ==
    ~(archive.initialPin = 2 /\ archive.pin = 3 /\ archive.s3Outputs = {1, 2}
      /\ replacement.released)

EveryLockedRecoveryServes == fence.locked ~> replacement.released

ParentsRecoveryUnreachable ==
    ~(journal = "ParentsSelected" /\ replacement.released /\ archive.quorumTail
      /\ 3 \notin replacement.effects)

ChildrenRecoveryUnreachable ==
    ~(journal = "ChildrenSelected" /\ replacement.released /\ archive.s3Outputs = {1, 2})

LateArchiveUnreachable ==
    ~(fence.locked /\ PermanentlyFenced /\ archive.pin = 2 /\ archive.head = 3
      /\ archive.s3Outputs = {1, 2})

=============================================================================
