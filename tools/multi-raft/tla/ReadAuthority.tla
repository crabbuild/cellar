--------------------------- MODULE ReadAuthority ---------------------------
\* Copyright 2026 Cellule Project Authors. Licensed under Apache-2.0.
EXTENDS Naturals, FiniteSets

CONSTANT Fault
Old == {1, 2, 3}
New == {2, 3, 4}
Voters == Old \cup New
Majority(votes, roster) == 2 * Cardinality(votes \cap roster) > Cardinality(roster)
Quorum(votes, config) ==
    /\ config # 2 => Majority(votes, Old)
    /\ config # 0 => Majority(votes, New)

\* Fixed order: sibling mutation, then target mutation. Configuration entries
\* are projected out of the data index; config 1 denotes joint consensus.
Version(index) == IF index = 2 THEN 1 ELSE 0
VARIABLES owner, commit, applied, read
vars == <<owner, commit, applied, read>>
InitialOwner == [term |-> 1, config |-> 0, state |-> "live", wake |-> 0]

Init ==
    /\ owner = InitialOwner /\ commit = 0 /\ applied = 0
    /\ read = [phase |-> "idle", ticket |-> InitialOwner, votes |-> {},
               cut |-> 0, minimum |-> 0, pin |-> 0]

AdvanceData ==
    /\ owner.state = "live"
    /\ commit < 2
    /\ commit' = commit + 1
    /\ UNCHANGED <<owner, applied, read>>

ApplyNext ==
    /\ applied < commit
    /\ applied' = applied + 1
    /\ UNCHANGED <<owner, commit, read>>

ChangeOwner ==
    /\ UNCHANGED <<read, commit, applied>>
    /\ \/ /\ owner.state = "live"
          /\ \/ /\ owner.term = 1
                /\ owner' = [owner EXCEPT !.term = 2]
             \/ /\ applied = commit /\ owner.config < 2
                /\ owner' = [owner EXCEPT !.config = @ + 1]
             \/ /\ applied = commit /\ owner.config # 1
                /\ owner' = [owner EXCEPT !.state = "sealed"]
             \/ /\ applied = commit /\ owner.config # 1 /\ owner.wake = 0
                /\ owner' = [owner EXCEPT !.state = "parked"]
       \/ /\ owner.state = "parked"
          /\ owner' = [owner EXCEPT !.state = "live", !.wake = 1]

BeginRead(minimum) ==
    /\ read.phase = "idle" /\ owner.state = "live"
    /\ read' = [read EXCEPT !.phase = "waiting", !.ticket = owner,
                            !.cut = commit, !.minimum = minimum]
    /\ UNCHANGED <<owner, commit, applied>>

\* Arbitrary subset of same-context replies, possibly delayed across changes.
ReceiveBarrier(votes) ==
    /\ read.phase = "waiting"
    /\ IF Fault = "IncomingOnly" /\ read.ticket.config = 1
          THEN Majority(votes, New) ELSE Quorum(votes, read.ticket.config)
    /\ read' = [read EXCEPT !.phase = "ready", !.votes = votes]
    /\ UNCHANGED <<owner, commit, applied>>

SelectImage ==
    /\ read.phase = "ready" /\ owner = read.ticket
    /\ applied >= read.cut \/ Fault = "SkipApplyWait"
    /\ (IF Fault = "GroupVersion" THEN applied ELSE Version(applied)) >= read.minimum
    /\ read' = [read EXCEPT !.phase = "pinned", !.pin = applied]
    /\ UNCHANGED <<owner, commit, applied>>

Respond ==
    /\ read.phase = "pinned"
    /\ Fault = "SkipFinalFence" \/
        (owner.state = "live" /\ owner.term = read.ticket.term /\
         owner.config = read.ticket.config /\
         (owner.wake = read.ticket.wake \/ Fault = "ReuseAfterWake"))
    /\ read' = [read EXCEPT !.phase = "done"]
    /\ UNCHANGED <<owner, commit, applied>>

\* Stop at the output gate. An immutable pin may precede concurrent writes.
Next ==
    /\ read.phase # "done"
    /\ \/ AdvanceData \/ ApplyNext \/ ChangeOwner
       \/ \E m \in 0..1 : BeginRead(m)
       \/ \E votes \in SUBSET Voters : ReceiveBarrier(votes)
       \/ SelectImage \/ Respond

Spec == Init /\ [][Next]_vars
TypeOK ==
    /\ commit \in 0..2 /\ applied \in 0..commit
    /\ read.cut \in 0..commit /\ read.pin \in 0..applied
    /\ read.votes \subseteq Voters /\ read.minimum \in 0..1
    /\ read.phase \in {"idle", "waiting", "ready", "pinned", "done"}

ReplyHasAuthority == read.phase = "done" => owner = read.ticket
ReplyCoversBarrier == read.phase = "done" => read.pin >= read.cut
ReplyMeetsCellMinimum == read.phase = "done" => Version(read.pin) >= read.minimum

\* Independent oracle: every allowed commit quorum in either roster must
\* intersect the barrier votes (equivalent to both majorities for RF3).
ReplyIntersectsQuorums ==
    read.phase = "done" =>
        \A roster \in (CASE owner.config = 0 -> {Old}
                         [] owner.config = 1 -> {Old, New} [] OTHER -> {New}) :
            \A q \in SUBSET roster : Cardinality(q) = 2 => q \cap read.votes # {}

JointReadUnreachable ==
    ~(read.phase = "done" /\ owner.config = 1 /\ read.minimum = 1)
ConcurrentWriteUnreachable ==
    ~(read.phase = "done" /\ owner.wake = 1 /\ read.pin = 1 /\ applied = 2)
=============================================================================
