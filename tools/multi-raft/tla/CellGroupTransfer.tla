-------------------------- MODULE CellGroupTransfer --------------------------
\* Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
EXTENDS Naturals

CONSTANTS Shape, Fault
ASSUME Shape \in {"Split", "Merge"}

\* Each cell represents one range slice. Entire parent histories are replaced.
Cells == {1, 2}
Source == IF Shape = "Split" THEN <<1, 1>> ELSE <<1, 2>>
Target == IF Shape = "Split" THEN <<3, 4>> ELSE <<3, 3>>
Parents == {Source[c] : c \in Cells}
Children == {Target[c] : c \in Cells}

VARIABLES plan, route, source, child
vars == <<plan, route, source, child>>

Init ==
    /\ plan = [phase |-> "Planned", authorized |-> FALSE, archived |-> FALSE]
    /\ route = Source
    /\ source = [sealed |-> {}, receipts |-> {}, pins |-> Parents, reclaimed |-> {}]
    /\ child = [installed |-> {}, seeds |-> {}, active |-> {}, coverage |-> {}, writes |-> {}]

SourceCanWrite(c) ==
    Source[c] \notin source.sealed
    \/ (Fault = "StaleWriterIgnoresSeal" /\ route = Target)
ChildCanWrite(c) == Target[c] \in child.active

\* A cached source address can receive a write even after the directory changes.
\* This predicate models the local eligibility check on that old address.
ParentWrite(c) ==
    /\ SourceCanWrite(c)
    /\ c \notin source.receipts
    /\ source' = [source EXCEPT !.receipts = @ \cup {c}]
    /\ UNCHANGED <<plan, route, child>>

Prepare ==
    /\ plan.phase = "Planned"
    /\ plan' = [plan EXCEPT !.phase = "Prepared"]
    /\ UNCHANGED <<route, source, child>>

Cancel ==
    /\ plan.phase \in {"Planned", "Prepared"}
    /\ plan' = [plan EXCEPT !.phase = "Cancelled"]
    /\ UNCHANGED <<route, source, child>>

AuthorizeSeal ==
    /\ plan.phase = "Prepared"
    /\ plan' = [plan EXCEPT !.phase = "Authorized", !.authorized = TRUE]
    /\ UNCHANGED <<route, source, child>>

SealParent(g) ==
    /\ plan.authorized
    /\ g \notin source.sealed
    /\ source' = [source EXCEPT !.sealed = @ \cup {g}]
    /\ UNCHANGED <<plan, route, child>>

InstallChild(g) ==
    /\ plan.authorized
    /\ Fault = "InstallBeforeSeal" \/ source.sealed = Parents
    /\ g \notin child.installed
    /\ child' = [child EXCEPT !.installed = @ \cup {g},
                         !.seeds = @ \cup {c \in source.receipts : Target[c] = g}]
    /\ UNCHANGED <<plan, route, source>>

RetainTransferArchive ==
    /\ child.installed = Children
    /\ ~plan.archived
    /\ plan' = [plan EXCEPT !.archived = TRUE]
    /\ UNCHANGED <<route, source, child>>

PublishRoutes ==
    /\ route = Source
    /\ plan.archived
    /\ route' = IF Fault = "PartialRouteSwitch"
                 THEN [route EXCEPT ![1] = Target[1]]
                 ELSE Target
    /\ UNCHANGED <<plan, source, child>>

\* One abstract action commits the child's activation under fresh authority.
ActivateChild(g) ==
    /\ g \in child.installed \ child.active
    /\ Fault = "ActivateBeforePublication" \/ route = Target
    /\ child' = [child EXCEPT !.active = @ \cup {g}]
    /\ UNCHANGED <<plan, route, source>>

ChildWrite(c) ==
    /\ ChildCanWrite(c)
    /\ c \notin child.writes
    /\ child' = [child EXCEPT !.writes = @ \cup {c}]
    /\ UNCHANGED <<plan, route, source>>

\* Child coverage through activation is distinct from the transfer archive.
RetainChildArchive(g) ==
    /\ g \in child.active \ child.coverage
    /\ child' = [child EXCEPT !.coverage = @ \cup {g}]
    /\ UNCHANGED <<plan, route, source>>

ReleaseSourcePin(g) ==
    /\ g \in source.pins
    /\ source' = [source EXCEPT !.pins = @ \ {g}]
    /\ UNCHANGED <<plan, route, child>>

ReclaimParent(g) ==
    /\ g \notin source.reclaimed
    /\ child.active = Children
    /\ plan.archived
    /\ Fault = "TransferArchiveOnly" \/ child.coverage = Children
    /\ Fault = "IgnoreReadPin" \/ g \notin source.pins
    /\ source' = [source EXCEPT !.reclaimed = @ \cup {g}]
    /\ UNCHANGED <<plan, route, child>>

Next ==
    \/ Prepare \/ Cancel \/ AuthorizeSeal
    \/ RetainTransferArchive \/ PublishRoutes
    \/ \E c \in Cells : ParentWrite(c) \/ ChildWrite(c)
    \/ \E g \in Parents : SealParent(g) \/ ReleaseSourcePin(g) \/ ReclaimParent(g)
    \/ \E g \in Children : InstallChild(g) \/ ActivateChild(g) \/ RetainChildArchive(g)

Spec == Init /\ [][Next]_vars

\* After irreversible authorization, these steps assume their inputs, including
\* required quorums and the archive/catalog, eventually stay available.
FairSpec ==
    /\ Spec
    /\ \A g \in Parents : WF_vars(SealParent(g))
    /\ \A g \in Children : WF_vars(InstallChild(g)) /\ WF_vars(ActivateChild(g))
    /\ WF_vars(RetainTransferArchive)
    /\ WF_vars(PublishRoutes)

TypeOK ==
    /\ plan.phase \in {"Planned", "Prepared", "Authorized", "Cancelled"}
    /\ plan.authorized \in BOOLEAN
    /\ plan.archived \in BOOLEAN
    /\ route \in [Cells -> Parents \cup Children]
    /\ source.sealed \subseteq Parents
    /\ source.receipts \subseteq Cells
    /\ source.pins \subseteq Parents
    /\ source.reclaimed \subseteq Parents
    /\ child.installed \subseteq Children
    /\ child.seeds \subseteq Cells
    /\ child.active \subseteq child.installed
    /\ child.coverage \subseteq child.active
    /\ child.writes \subseteq Cells

AtomicRouteSwitch == route \in {Source, Target}

SingleWriter ==
    \A c \in Cells : ~(SourceCanWrite(c) /\ ChildCanWrite(c))

ActivationFollowsPublication ==
    child.active # {} => route = Target

InstalledChildrenPreserveReceipts ==
    \A c \in Cells :
        Target[c] \in child.installed =>
            (c \in child.seeds <=> c \in source.receipts)

ReclaimPreservesDependencies ==
    \A g \in source.reclaimed :
        /\ g \in source.sealed
        /\ g \notin source.pins
        /\ plan.archived
        /\ child.active = Children
        /\ child.coverage = Children

AuthorizedTransferCompletes ==
    plan.authorized ~> (child.active = Children)

EndToEndUnreachable ==
    ~(source.receipts = Cells /\ child.writes = Cells /\ source.reclaimed = Parents)

=============================================================================
