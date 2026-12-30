------------------------ MODULE BindingReservation ------------------------
\* Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
EXTENDS Naturals, FiniteSets

CONSTANT Fault
VARIABLES source, target, reply, full
vars == <<source, target, reply, full>>

Budgets == {"receipt", "client", "bytes"}
\* One unit of each budget denotes the charged footprint of the original
\* tentative row and client, including their encoded data. Existing load
\* leaves exactly one unit in each selected budget.
Init ==
    /\ full \in SUBSET Budgets
    /\ source = [phase |-> "Prepared", term |-> 1, deadline |-> FALSE,
                 sequence |-> 0, provenArm |-> FALSE, settledTerms |-> <<0, 0>>]
    /\ target = [row |-> "Vacant", term |-> 1, turn |-> 0,
                 readTerm |-> 0, writeTerm |-> 0, effects |-> 0, extra |-> 0]
    /\ reply = [reservation |-> FALSE, business |-> FALSE,
                lostReservation |-> <<0, 0>>, lostBusiness |-> <<0, 0>>, retryTerms |-> <<0, 0>>]

\* Acquire the target turn and read the exact prepare before writing. Expiry
\* can race the already validated writer, even if no reply came back.
ReadPrepare ==
    /\ source.phase = "Prepared" /\ ~source.deadline
    /\ target.row = "Vacant" /\ target.turn = 0
    /\ target' = [target EXCEPT !.turn = target.term]
    /\ UNCHANGED <<source, reply, full>>

WriteReservation ==
    /\ target.turn # 0
    /\ target.turn = target.term \/ Fault = "StalePrepareTurn"
    /\ target' = [target EXCEPT !.row = "Reserved", !.turn = 0,
                  !.readTerm = target.turn, !.writeTerm = target.term]
    /\ UNCHANGED <<source, reply, full>>

DiscardStaleTurn ==
    /\ target.turn # 0 /\ target.turn # target.term
    /\ target' = [target EXCEPT !.turn = 0]
    /\ UNCHANGED <<source, reply, full>>

LoseReservationReply ==
    /\ target.row = "Reserved" /\ source.phase = "Prepared"
    /\ ~reply.reservation /\ reply.lostReservation = <<0, 0>>
    /\ reply' = [reply EXCEPT !.lostReservation = <<source.term, target.term>>]
    /\ UNCHANGED <<source, target, full>>

ReadReservation ==
    /\ source.phase = "Prepared" /\ ~source.deadline
    /\ target.row = "Reserved" /\ ~reply.reservation
    /\ reply' = [reply EXCEPT !.reservation = TRUE]
    /\ UNCHANGED <<source, target, full>>

Arm ==
    /\ source.phase = "Prepared" /\ ~source.deadline
    /\ reply.reservation \/ Fault = "ArmWithoutReservation"
    /\ source' = [source EXCEPT !.phase = "Armed", !.sequence = 1,
                  !.provenArm = reply.reservation]
    /\ UNCHANGED <<target, reply, full>>

Abort ==
    /\ source.phase = "Prepared" /\ source.deadline
    /\ source' = [source EXCEPT !.phase = "AbortPending"]
    /\ UNCHANGED <<target, reply, full>>

ConfirmAbort ==
    /\ source.phase = "AbortPending"
    /\ target.turn = 0 \/ Fault = "IgnoreAbortTurn"
    /\ source' = [source EXCEPT !.phase = "Aborted"]
    /\ target' = [target EXCEPT !.row = "Vacant"]
    /\ UNCHANGED <<reply, full>>

\* Only the original arm can consume the reserved row. Business entry and
\* retirement share the same target writer and row.
EnterBusiness ==
    /\ source.phase = "Armed" /\ target.row = "Reserved"
    /\ target' = [target EXCEPT !.row = "Committed", !.effects = 1]
    /\ UNCHANGED <<source, reply, full>>

LoseBusinessReply ==
    /\ target.row = "Committed" /\ source.phase = "Armed"
    /\ ~reply.business /\ reply.lostBusiness = <<0, 0>>
    /\ reply' = [reply EXCEPT !.lostBusiness = <<source.term, target.term>>]
    /\ UNCHANGED <<source, target, full>>

RetryBusiness ==
    /\ source.phase = "Armed" /\ target.row = "Committed"
    /\ reply.lostBusiness # <<0, 0>> /\ reply.retryTerms = <<0, 0>>
    /\ target' = [target EXCEPT !.effects = IF Fault = "NewChildIdentity" THEN 2 ELSE @]
    /\ reply' = [reply EXCEPT !.retryTerms = <<source.term, target.term>>]
    /\ UNCHANGED <<source, full>>

Seal ==
    /\ source.phase = "Armed" /\ source.deadline /\ target.row = "Reserved"
    /\ target' = [target EXCEPT !.row = "Sealed",
                  !.extra = IF Fault = "AllocateSeparateSeal" THEN 1 ELSE 0]
    /\ UNCHANGED <<source, reply, full>>

ReadTerminal ==
    /\ source.phase = "Armed" /\ target.row \in {"Committed", "Sealed"}
    /\ ~reply.business
    /\ reply' = [reply EXCEPT !.business = TRUE]
    /\ UNCHANGED <<source, target, full>>

Finish ==
    /\ source.phase = "Armed" /\ ~source.deadline /\ reply.business
    /\ source' = [source EXCEPT !.phase = "Completed",
                  !.settledTerms = <<source.term, target.term>>]
    /\ UNCHANGED <<target, reply, full>>

Interrupt ==
    /\ source.phase = "Armed" /\ source.deadline
    /\ reply.business \/ Fault = "InterruptWithoutChild"
    /\ source' = [source EXCEPT !.phase = "Interrupted",
                  !.settledTerms = <<source.term, target.term>>]
    /\ UNCHANGED <<target, reply, full>>

Expire ==
    /\ ~source.deadline
    /\ source' = [source EXCEPT !.deadline = TRUE]
    /\ UNCHANGED <<target, reply, full>>

\* Change each owner once, independently. Owner-local reply observations
\* are lost by the successor. A delayed target turn retains its old term.
MoveSource ==
    /\ source.term = 1
    /\ source' = [source EXCEPT !.term = 2]
    /\ reply' = [reply EXCEPT !.reservation = FALSE, !.business = FALSE]
    /\ UNCHANGED <<target, full>>

MoveTarget ==
    /\ target.term = 1
    /\ target' = [target EXCEPT !.term = 2]
    /\ UNCHANGED <<source, reply, full>>

Next ==
    \/ ReadPrepare \/ WriteReservation \/ DiscardStaleTurn \/ LoseReservationReply
    \/ ReadReservation \/ Arm \/ Abort \/ ConfirmAbort \/ EnterBusiness
    \/ LoseBusinessReply \/ RetryBusiness \/ Seal \/ ReadTerminal \/ Finish
    \/ Interrupt \/ Expire \/ MoveSource \/ MoveTarget

Spec == Init /\ [][Next]_vars
FairSpec == Spec /\ WF_vars(Abort) /\ WF_vars(ConfirmAbort)
                /\ WF_vars(WriteReservation) /\ WF_vars(DiscardStaleTurn)
                /\ WF_vars(Seal) /\ WF_vars(ReadTerminal) /\ WF_vars(Interrupt)

Terminal == source.phase \in {"Aborted", "Completed", "Interrupted"}
SequenceRequiresReservation ==
    source.sequence = 1 => source.provenArm /\ target.row # "Vacant"
AbortReleasesTentativeSequence ==
    source.phase = "Aborted" => source.sequence = 0 /\ target.row = "Vacant"
ReservationUsesCurrentTurn == target.readTerm = target.writeTerm
AtMostOneBusinessEffect == target.effects <= 1
TerminalAccountsForOriginalChild ==
    /\ source.phase = "Completed" => target.row = "Committed" /\ target.effects = 1
    /\ source.phase = "Interrupted" =>
        \/ target.row = "Committed" /\ target.effects = 1
        \/ target.row = "Sealed" /\ target.effects = 0

Usage(budget) ==
    (IF budget \in full THEN 1 ELSE 0) +
    (IF target.row = "Vacant" THEN 0 ELSE 1) + target.extra

SettlementStaysInBudget == \A budget \in Budgets: Usage(budget) <= 2
ExpiredSourceSettles == source.deadline ~> Terminal

BothMoved == source.term = 2 /\ target.term = 2
ReservationLossUnreachable ==
    ~(source.settledTerms = <<2, 2>> /\ full = Budgets
      /\ reply.lostReservation = <<1, 1>> /\ reply.lostBusiness = <<0, 0>>
      /\ source.phase = "Interrupted" /\ target.row = "Sealed")
BusinessLossUnreachable ==
    ~(source.settledTerms = <<2, 2>> /\ reply.retryTerms = <<2, 2>> /\ full = Budgets
      /\ reply.lostBusiness = <<1, 1>> /\ reply.lostReservation = <<0, 0>>
      /\ source.phase = "Interrupted" /\ target.row = "Committed")
SealAtSingleBudget(budget) ==
    full = {budget} /\ source.phase = "Interrupted" /\ target.row = "Sealed"
ReceiptBudgetSealUnreachable == ~SealAtSingleBudget("receipt")
ClientBudgetSealUnreachable == ~SealAtSingleBudget("client")
ByteBudgetSealUnreachable == ~SealAtSingleBudget("bytes")
AbortRaceUnreachable ==
    ~(BothMoved /\ source.phase = "Aborted" /\ target.writeTerm # 0)
=============================================================================
