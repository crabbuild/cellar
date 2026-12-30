----------------------- MODULE InvocationSettlement -----------------------
\* Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
EXTENDS Naturals, FiniteSets

CONSTANTS ReceiptOwner, Fault
VARIABLES child, parent
vars == <<child, parent>>

\* Start at a durable parent checkpoint authorizing one child command.
Init ==
    /\ child = [effects |-> {}, sealed |-> FALSE, settled |-> FALSE,
                retried |-> FALSE]
    /\ parent = [live |-> TRUE, due |-> FALSE, finalPending |-> FALSE,
                 terminal |-> {}]

\* Delivery may lose its reply. A repeat carries the original child ID.
DeliverChild ==
    /\ ~child.sealed
    /\ child.effects = {}
    /\ child' = [child EXCEPT !.effects = {1}]
    /\ UNCHANGED parent

RetryChild ==
    /\ ~child.settled /\ ~child.retried /\ child.effects = {1}
    /\ child' = [child EXCEPT !.retried = TRUE,
                 !.effects = @ \cup {IF Fault = "NewRetryIdentity" THEN 2 ELSE 1}]
    /\ UNCHANGED parent

\* Observing an exact receipt or atomically sealing an absent child sequence
\* is the target's decision. Eventually available targets are a premise.
ReconcileChild ==
    /\ ~child.settled
    /\ child.effects # {} \/ (parent.due /\ ~parent.live)
    /\ child' = [child EXCEPT !.settled = TRUE, !.sealed = child.effects = {}]
    /\ UNCHANGED parent

QueueFinal ==
    /\ parent.live /\ ~parent.due /\ child.settled
    /\ ~parent.finalPending /\ parent.terminal = {}
    /\ parent' = [parent EXCEPT !.finalPending = TRUE]
    /\ UNCHANGED child

\* Losing a continuation cannot recall a final proposal already in flight.
LoseContinuation ==
    /\ parent.live
    /\ parent' = [parent EXCEPT !.live = FALSE]
    /\ UNCHANGED child

Deadline ==
    /\ ~parent.due
    /\ parent' = [parent EXCEPT !.due = TRUE]
    /\ UNCHANGED child

ApplyFinal ==
    /\ parent.finalPending
    /\ parent' = [parent EXCEPT !.finalPending = FALSE,
                   !.terminal = IF @ = {} \/ Fault = "LateFinal"
                                THEN @ \cup {"Completed"} ELSE @]
    /\ UNCHANGED child

Interrupt ==
    /\ ReceiptOwner /\ parent.due /\ ~parent.live
    /\ child.settled \/ Fault = "InterruptBeforeChild"
    /\ parent.terminal = {}
    /\ parent' = [parent EXCEPT !.terminal = {"Interrupted"}]
    /\ UNCHANGED child

Next == DeliverChild \/ RetryChild \/ ReconcileChild \/ QueueFinal \/
        LoseContinuation \/ Deadline \/ ApplyFinal \/ Interrupt
Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(ReconcileChild) /\ WF_vars(ApplyFinal) /\ WF_vars(Interrupt)

TypeOK ==
    /\ child.effects \subseteq {1, 2}
    /\ parent.terminal \subseteq {"Completed", "Interrupted"}
ChildAppliesOnce == Cardinality(child.effects) <= 1
UniqueOutcome == Cardinality(parent.terminal) <= 1
TerminalAccountsForChild ==
    parent.terminal # {} => child.settled /\ (child.sealed <=> child.effects = {})

AbandonedInvocationSettles ==
    (parent.due /\ ~parent.live) ~> (parent.terminal # {})
FinalRaceUnreachable == ~(parent.terminal = {"Interrupted"} /\ parent.finalPending)
RetryCompletesUnreachable == ~(child.retried /\ parent.terminal = {"Completed"})
=============================================================================
