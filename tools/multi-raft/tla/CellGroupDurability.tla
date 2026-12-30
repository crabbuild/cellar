------------------------- MODULE CellGroupDurability -------------------------
\* Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
EXTENDS Naturals, FiniteSets, Sequences

CONSTANT Fault

\* Cells 1 and 2 share a log. Cell 3 has its own log on the same three-voter
\* fleet. Each cell submits the same client command ID in its own cell scope.
Groups == {1, 2}
Cells == {1, 2, 3}
Voters == {1, 2, 3}
Group(c) == IF c = 3 THEN 2 ELSE 1
Capacity(g) == IF g = 1 THEN 2 ELSE 1
Index(g) == 1..Capacity(g)
Modes == {"Quorum", "S3"}

VARIABLES groups, outputs
vars == <<groups, outputs>>

Range(log) == {log[i] : i \in 1..Len(log)}

EmptyGroup ==
    [log |-> <<>>, persisted |-> [v \in Voters |-> 0], commit |-> 0,
     images |-> {}, manifests |-> {}, marker |-> 0, published |-> {},
     complete |-> {}, remote |-> {}, uploaded |-> 0, archive |-> 0]

Init ==
    /\ groups = [g \in Groups |-> EmptyGroup]
    /\ outputs = [m \in Modes |-> {}]

Propose(g, c) ==
    LET s == groups[g] IN
    /\ Group(c) = g
    /\ Len(s.log) < Capacity(g)
    /\ Fault = "DuplicateRetry" \/ c \notin Range(s.log)
    /\ groups' = [groups EXCEPT ![g].log = Append(@, c)]
    /\ UNCHANGED outputs

Persist(g, v) ==
    /\ groups[g].persisted[v] < Len(groups[g].log)
    /\ groups' = [groups EXCEPT ![g].persisted[v] = @ + 1]
    /\ UNCHANGED outputs

PersistedMajority(g, i) ==
    Cardinality({v \in Voters : groups[g].persisted[v] >= i}) * 2
        > Cardinality(Voters)

Commit(g) ==
    LET i == groups[g].commit + 1 IN
    /\ i <= Len(groups[g].log)
    /\ Fault = "CommitWithoutMajority" \/ PersistedMajority(g, i)
    /\ groups' = [groups EXCEPT ![g].commit = i]
    /\ UNCHANGED outputs

SyncImage(g, i) ==
    LET s == groups[g] IN
    /\ i <= s.commit
    /\ i \notin s.published \cup s.images
    /\ groups' = [groups EXCEPT ![g].images = @ \cup {i}]
    /\ UNCHANGED outputs

SyncManifest(g, i) ==
    LET s == groups[g] IN
    /\ i \in s.images \ s.manifests
    /\ groups' = [groups EXCEPT ![g].manifests = @ \cup {i}]
    /\ UNCHANGED outputs

PublishRoot(g, i) ==
    LET s == groups[g] IN
    /\ i \in (IF Fault = "PublishBeforeSync" THEN s.images ELSE s.manifests)
    /\ IF Fault = "SkipApplyPrefix" THEN i > s.marker ELSE i = s.marker + 1
    /\ groups' = [groups EXCEPT ![g].marker = i, ![g].published = @ \cup {i},
                                 ![g].complete = IF i \in s.manifests THEN @ \cup {i} ELSE @,
                                 ![g].images = @ \ {i}, ![g].manifests = @ \ {i}]
    /\ UNCHANGED outputs

\* A crash discards unpublished work. Durable log and selected root survive.
CrashApply(g) ==
    /\ groups[g].images # {}
    /\ groups' = [groups EXCEPT ![g].images = {}, ![g].manifests = {}]
    /\ UNCHANGED outputs

\* One immutable image dependency per mutation; objects may arrive out of order.
UploadObject(g, i) ==
    /\ i \in groups[g].published \ groups[g].remote
    /\ groups' = [groups EXCEPT ![g].remote = @ \cup {i}]
    /\ UNCHANGED outputs

UploadClosure(g, i) ==
    /\ i > groups[g].uploaded
    /\ i <= groups[g].marker
    /\ IF Fault = "SkipSiblingDependency" THEN i \in groups[g].remote
          ELSE 1..i \subseteq groups[g].remote
    /\ groups' = [groups EXCEPT ![g].uploaded = i]
    /\ UNCHANGED outputs

SelectArchive(g, i) ==
    /\ i > groups[g].archive
    /\ i <= groups[g].uploaded
    /\ groups' = [groups EXCEPT ![g].archive = i]
    /\ UNCHANGED outputs

PublishedReceipt(c) ==
    LET s == groups[Group(c)] IN
    \E i \in s.published : s.log[i] = c

HasQuorumOutputProof(c) ==
    LET s == groups[Group(c)] IN
    CASE Fault = "AckBeforeApply" -> c \in Range(SubSeq(s.log, 1, s.commit))
      [] Fault = "ForeignReceipt" -> s.published # {}
      [] OTHER -> PublishedReceipt(c)

HasArchiveOutputProof(c, cut) ==
    LET s == groups[Group(c)] IN
    \E i \in s.published : i <= cut /\ s.log[i] = c

Respond(c, mode) ==
    LET s == groups[Group(c)]
        cut == CASE Fault = "UploadIsProof" -> s.uploaded
                 [] Fault = "BorrowArchiveIndex" -> groups[3 - Group(c)].archive
                 [] OTHER -> s.archive
    IN
    /\ c \notin outputs[mode]
    /\ HasQuorumOutputProof(c)
    /\ mode = "S3" => HasArchiveOutputProof(c, cut)
    /\ outputs' = [outputs EXCEPT ![mode] = @ \cup {c}]
    /\ UNCHANGED groups

Next ==
    \/ \E c \in Cells : Propose(Group(c), c)
    \/ \E g \in Groups :
        \/ \E v \in Voters : Persist(g, v)
        \/ Commit(g)
        \/ CrashApply(g)
        \/ \E i \in Index(g) :
            \/ SyncImage(g, i)
            \/ SyncManifest(g, i)
            \/ PublishRoot(g, i)
            \/ UploadObject(g, i)
            \/ UploadClosure(g, i)
            \/ SelectArchive(g, i)
    \/ \E c \in Cells, m \in Modes : Respond(c, m)

Spec == Init /\ [][Next]_vars

TypeOK ==
    /\ DOMAIN groups = Groups
    /\ \A g \in Groups :
        LET s == groups[g] IN
        /\ Len(s.log) <= Capacity(g)
        /\ Range(s.log) \subseteq {c \in Cells : Group(c) = g}
        /\ s.persisted \in [Voters -> 0..Len(s.log)]
        /\ s.commit \in 0..Len(s.log)
        /\ s.marker \in 0..s.commit
        /\ s.manifests \subseteq s.images
        /\ s.images \subseteq (1..s.commit) \ s.published
        /\ s.published \subseteq 1..s.commit
        /\ s.complete \subseteq s.published
        /\ s.remote \subseteq s.published
        /\ s.uploaded \in 0..s.marker
        /\ s.archive \in 0..s.uploaded
    /\ outputs \in [Modes -> SUBSET Cells]

PublishedPrefixIsContiguous ==
    \A g \in Groups : groups[g].published = 1..groups[g].marker

PublishedRootsHaveSyncedClosure ==
    \A g \in Groups : groups[g].published = groups[g].complete

CommittedPrefixHasPersistedMajority ==
    \A g \in Groups : PersistedMajority(g, groups[g].commit)

QuorumOutputsHaveExactEffects ==
    \A c \in outputs["Quorum"] \cup outputs["S3"] :
        LET g == Group(c) IN
        \E i \in groups[g].published :
            /\ groups[g].log[i] = c
            /\ PersistedMajority(g, i)

S3OutputsHaveRetainedClosure ==
    \A c \in outputs["S3"] :
        LET s == groups[Group(c)] IN
        /\ 1..s.archive \subseteq s.remote
        /\ c \in Range(SubSeq(s.log, 1, s.archive))

SelectedArchiveIsComplete ==
    \A g \in Groups : 1..groups[g].archive \subseteq groups[g].remote

NoDuplicateEffects ==
    \A c \in Cells :
        LET s == groups[Group(c)] IN
        Cardinality({i \in s.published : s.log[i] = c}) <= 1

EndToEndUnreachable == ~(outputs["Quorum"] = Cells /\ outputs["S3"] = Cells)

SecondGroupIndependentUnreachable ==
    ~(groups[1].commit > groups[1].marker /\ 3 \in outputs["S3"])

=============================================================================
