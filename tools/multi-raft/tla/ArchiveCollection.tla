-------------------------- MODULE ArchiveCollection --------------------------
\* Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
EXTENDS Naturals, FiniteSets

\* Policy selects the collector:
\*   "Inventory" (implemented): one verified mark fixes the protected set and
\*     generation watermark for a continued listing of the whole inventory in
\*     bounded turns. Candidates are capped at MaxDelete and deleted only after
\*     the listing ends. Cancellation or a listing error discards the
\*     continuation; a fresh collection starts with a new mark.
\*   "Cursor": each call re-marks, reads one page after a retained cursor and
\*     deletes at most one object.
\*   "Restart": each call re-marks and reads only the first page (historical).
CONSTANTS Policy, Fault, MaxDelete, MaxAborts
Keys == 1..5
VARIABLES objects, held, upload, sweep, aborts
vars == <<objects, held, upload, sweep, aborts>>

\* Keys are ordered by generation here. 1 is the selected base, 2 a held
\* dependency also needed by the pending parent, 3 and 4 old garbage.
Init ==
    /\ objects = 1..4
    /\ held = TRUE
    /\ upload = "idle"
    /\ sweep = [phase |-> "mark", cursor |-> 0, protected |-> {},
                watermark |-> 0, candidates |-> {}]
    /\ aborts = 0

StartUpload ==
    /\ upload = "idle" /\ held
    /\ upload' = "pending"
    /\ objects' = objects \cup {5}
    /\ UNCHANGED <<held, sweep, aborts>>

FinishUpload ==
    /\ upload = "pending"
    /\ upload' \in {"selected", "aborted"}
    /\ UNCHANGED <<objects, held, sweep, aborts>>

DropHold ==
    /\ held
    /\ held' = FALSE
    /\ UNCHANGED <<objects, upload, sweep, aborts>>

Mark ==
    LET roots == IF upload = "selected" THEN {1, 2, 5} ELSE {1}
        pins == IF held /\ Fault # "IgnoreHold" THEN {2} ELSE {}
        pending == IF upload # "pending" THEN {}
                   ELSE IF Fault = "IgnorePendingParent" THEN {5} ELSE {2, 5}
    IN
    /\ sweep.phase = "mark"
    /\ sweep' = [sweep EXCEPT !.phase = "list", !.protected = roots \cup pins \cup pending,
                              !.watermark = IF upload = "idle" THEN 4 ELSE 5,
                              !.candidates = {},
                              !.cursor = IF Policy = "Cursor" THEN @ ELSE 0]
    /\ UNCHANGED <<objects, held, upload, aborts>>

Min(S) == CHOOSE k \in S : \A j \in S : k <= j
Max(S) == CHOOSE k \in S : \A j \in S : k >= j
\* The smallest n keys of S, or all of S when it is smaller.
Lowest(S, n) == {k \in S : Cardinality({j \in S : j < k}) < n}

\* Read the next two objects after the cursor. The listing order is an
\* abstraction; the implementation assumes no provider order.
Scan ==
    LET rest == {k \in objects : k > sweep.cursor}
        page == Lowest(rest, 2)
        eligible == {k \in page \ sweep.protected :
                        k <= sweep.watermark \/ Fault = "IgnoreWatermark"}
        last == IF page = {} THEN 0 ELSE Max(page)
    IN
    /\ sweep.phase = "list"
    /\ IF Policy = "Inventory"
       THEN LET room == MaxDelete - Cardinality(sweep.candidates)
                more == Lowest(eligible, room)
            IN sweep' = [sweep EXCEPT
                    !.candidates = @ \cup more,
                    !.cursor = last,
                    \* The listing ends when no object follows this page.
                    !.phase = IF rest \ page = {} THEN "delete" ELSE "list"]
       ELSE LET first == IF eligible = {} THEN 0 ELSE Min(eligible)
            IN sweep' = [sweep EXCEPT !.phase = "delete",
                    !.candidates = IF first = 0 THEN {} ELSE {first},
                    \* The cursor resumes after the victim or the whole page.
                    !.cursor = IF Policy = "Restart" THEN 0
                               ELSE IF first > 0 THEN first ELSE last]
    /\ UNCHANGED <<objects, held, upload, aborts>>

\* Delete only the candidates. The implementation deletes after the listing
\* ends; tolerating NotFound makes a partial deletion safe to repeat.
Delete ==
    /\ sweep.phase = "delete"
    /\ objects' = objects \ sweep.candidates
    /\ sweep' = [sweep EXCEPT !.phase = "mark", !.candidates = {}]
    /\ UNCHANGED <<held, upload, aborts>>

\* Cancellation or a listing error drops the continued inventory. Liveness
\* assumes finitely many such failures.
Abandon ==
    /\ Policy = "Inventory"
    /\ sweep.phase = "list"
    /\ aborts < MaxAborts
    /\ sweep' = [sweep EXCEPT !.phase = "mark", !.candidates = {}, !.cursor = 0]
    /\ aborts' = aborts + 1
    /\ UNCHANGED <<objects, held, upload>>

Next == StartUpload \/ FinishUpload \/ DropHold \/ Mark \/ Scan \/ Delete \/ Abandon
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(Mark) /\ WF_vars(Scan) /\ WF_vars(Delete)

TypeOK ==
    /\ objects \subseteq Keys /\ held \in BOOLEAN
    /\ upload \in {"idle", "pending", "selected", "aborted"}
    /\ sweep.phase \in {"mark", "list", "delete"}
    /\ sweep.cursor \in 0..5 /\ sweep.candidates \subseteq Keys
    /\ Cardinality(sweep.candidates) <= MaxDelete
    /\ sweep.protected \subseteq Keys /\ sweep.watermark \in {0, 4, 5}
    /\ aborts \in 0..MaxAborts

Live == {1} \cup (IF held THEN {2} ELSE {})
            \cup (IF upload \in {"pending", "selected"} THEN {2, 5} ELSE {})

LiveObjectsSurvive == Live \subseteq objects
GarbageDrains == \A k \in Keys : (<>[](k \notin Live)) => <>[](k \notin objects)
HeldPrefixDrainedUnreachable == ~(held /\ upload = "selected" /\ objects = Live)
\* The continued listing spans more than one turn before its deletion.
ContinuedListingUnreachable ==
    ~(sweep.phase = "list" /\ sweep.cursor > 0 /\ sweep.candidates # {})
=============================================================================
