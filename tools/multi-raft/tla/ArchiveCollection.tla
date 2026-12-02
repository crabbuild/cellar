-------------------------- MODULE ArchiveCollection --------------------------
\* Copyright 2026 Cellar Project Authors. Licensed under Apache-2.0.
EXTENDS Naturals, FiniteSets

CONSTANTS ResumeScan, Fault
Keys == 1..5
VARIABLES objects, held, upload, sweep
vars == <<objects, held, upload, sweep>>

\* Keys are ordered by generation here. 1 is the selected base, 2 a held
\* dependency also needed by the pending parent, 3 and 4 old garbage.
Init ==
    /\ objects = 1..4
    /\ held = TRUE
    /\ upload = "idle"
    /\ sweep = [phase |-> "mark", cursor |-> 0, protected |-> {},
                watermark |-> 0, victim |-> 0]

StartUpload ==
    /\ upload = "idle" /\ held
    /\ upload' = "pending"
    /\ objects' = objects \cup {5}
    /\ UNCHANGED <<held, sweep>>

FinishUpload ==
    /\ upload = "pending"
    /\ upload' \in {"selected", "aborted"}
    /\ UNCHANGED <<objects, held, sweep>>

DropHold ==
    /\ held
    /\ held' = FALSE
    /\ UNCHANGED <<objects, upload, sweep>>

Mark ==
    LET roots == IF upload = "selected" THEN {1, 2, 5} ELSE {1}
        pins == IF held /\ Fault # "IgnoreHold" THEN {2} ELSE {}
        pending == IF upload # "pending" THEN {}
                   ELSE IF Fault = "IgnorePendingParent" THEN {5} ELSE {2, 5}
    IN
    /\ sweep.phase = "mark"
    /\ sweep' = [sweep EXCEPT !.phase = "list", !.protected = roots \cup pins \cup pending,
                              !.watermark = IF upload = "idle" THEN 4 ELSE 5]
    /\ UNCHANGED <<objects, held, upload>>

\* Read the first two remaining objects after the cursor. Select one DELETE.
\* The candidate resumes after the victim or the entire protected page.
Scan ==
    LET rest == {k \in objects : k > sweep.cursor}
        page == {k \in rest : Cardinality({j \in rest : j < k}) < 2}
        eligible == {k \in page \ sweep.protected :
                        k <= sweep.watermark \/ Fault = "IgnoreWatermark"}
        first == IF eligible = {} THEN 0
                 ELSE CHOOSE k \in eligible : \A j \in eligible : k <= j
        last == IF page = {} THEN 0
                ELSE CHOOSE k \in page : \A j \in page : k >= j
    IN
    /\ sweep.phase = "list"
    /\ sweep' = [sweep EXCEPT !.phase = "delete", !.victim = first,
                   !.cursor = IF ~ResumeScan THEN 0 ELSE IF first > 0 THEN first ELSE last]
    /\ UNCHANGED <<objects, held, upload>>

Delete ==
    /\ sweep.phase = "delete"
    /\ objects' = objects \ {sweep.victim}
    /\ sweep' = [sweep EXCEPT !.phase = "mark", !.victim = 0]
    /\ UNCHANGED <<held, upload>>

Next == StartUpload \/ FinishUpload \/ DropHold \/ Mark \/ Scan \/ Delete
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(Mark) /\ WF_vars(Scan) /\ WF_vars(Delete)

TypeOK ==
    /\ objects \subseteq Keys /\ held \in BOOLEAN
    /\ upload \in {"idle", "pending", "selected", "aborted"}
    /\ sweep.phase \in {"mark", "list", "delete"}
    /\ sweep.cursor \in 0..5 /\ sweep.victim \in 0..5
    /\ sweep.protected \subseteq Keys /\ sweep.watermark \in {0, 4, 5}

Live == {1} \cup (IF held THEN {2} ELSE {})
            \cup (IF upload \in {"pending", "selected"} THEN {2, 5} ELSE {})

LiveObjectsSurvive == Live \subseteq objects
GarbageDrains == \A k \in Keys : (<>[](k \notin Live)) => <>[](k \notin objects)
HeldPrefixDrainedUnreachable == ~(held /\ upload = "selected" /\ objects = Live)
=============================================================================
