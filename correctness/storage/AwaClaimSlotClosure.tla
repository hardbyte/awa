---- MODULE AwaClaimSlotClosure ----
EXTENDS Naturals, FiniteSets, TLC

\* The closure of compact claims in the claim ring, against the proof that
\* claim prune uses to truncate a slot. Prune compares two counts: the claims
\* in the slot, and the closures recorded there. A closure that is counted
\* twice, or that names no claim of the slot, therefore hides an attempt that
\* is still running, and prune drops it.
\*
\* slot     the claim slot an attempt was claimed in, or None
\* row      whether its claim is still in that slot
\* closed   whether closure evidence for it is in that slot
\* lease    "none", "live", or "taken" by an ending that has not committed
\* ended    how often the attempt was ended
\* counted  the closures recorded in each claim slot
\* cur      the claim slot that new claims go to
\* lock     who holds the attempt's advisory lock
\*
\* An ending without a lease is three steps: Begin takes the attempt lock,
\* Snap takes the statement's snapshot, Close writes and commits. An ending
\* with a lease is two: TakeLease deletes the lease row, EndLease closes the
\* claim if it is still open and commits. A closer that finds nothing to end may
\* try again; one that has ended the attempt is done with it.
\*
\* LockFirst      the snapshot that decides whether the claim is open is taken
\*                after the attempt lock is granted (production: TRUE).
\* OwnSlot        a closure goes to the slot of the claim (production: TRUE).
\* JoinClaim      a completion closes only a claim it finds in the slot, not
\*                one it only remembers (production: TRUE).
\* CheckEvidence  an ending with a lease closes the claim only if nothing has
\*                closed it yet (production: TRUE).
CONSTANTS LockFirst, OwnSlot, JoinClaim, CheckEvidence

VARIABLES slot, row, closed, lease, ended, counted, cur, lock, pc
vars == <<slot, row, closed, lease, ended, counted, cur, lock, pc>>

Attempts == {"a", "b"}
Slots == {0, 1}
None == 2
Nobody == "nobody"
\* rescue stands for every ending that maintenance or an operator starts.
Closers == {"complete", "rescue"}

Init ==
    /\ slot = [x \in Attempts |-> None]
    /\ row = [x \in Attempts |-> FALSE]
    /\ closed = [x \in Attempts |-> FALSE]
    /\ lease = [x \in Attempts |-> "none"]
    /\ ended = [x \in Attempts |-> 0]
    /\ counted = [s \in Slots |-> 0]
    /\ cur = 0
    /\ lock = [x \in Attempts |-> Nobody]
    /\ pc = [k \in Closers |-> [x \in Attempts |-> "idle"]]

Open(x) == row[x] /\ ~closed[x]
Rows(s) == {x \in Attempts : row[x] /\ slot[x] = s}

Claim(x) ==
    /\ slot[x] = None
    /\ slot' = [slot EXCEPT ![x] = cur]
    /\ row' = [row EXCEPT ![x] = TRUE]
    /\ UNCHANGED <<closed, lease, ended, counted, cur, lock, pc>>

\* A callback registration or a progress write gives the attempt a lease.
Materialize(x) ==
    /\ Open(x) /\ lease[x] = "none" /\ lock[x] = Nobody
    /\ lease' = [lease EXCEPT ![x] = "live"]
    /\ UNCHANGED <<slot, row, closed, ended, counted, cur, lock, pc>>

\* Parking closes the claim of an attempt that goes on running on its lease.
Park(x) ==
    /\ Open(x) /\ lease[x] # "taken" /\ lock[x] = Nobody
    /\ lease' = [lease EXCEPT ![x] = "live"]
    /\ closed' = [closed EXCEPT ![x] = TRUE]
    /\ counted' = [counted EXCEPT ![slot[x]] = @ + 1]
    /\ UNCHANGED <<slot, row, ended, cur, lock, pc>>

\* What a closer's snapshot shows: nothing to end here, or an open claim. A
\* completion without JoinClaim takes a missing claim for an open one.
Sees(k, x) ==
    IF lease[x] # "none" THEN "idle"
    ELSE IF Open(x) \/ (k = "complete" /\ ~JoinClaim /\ ~closed[x])
    THEN "snapped" ELSE "idle"

Begin(k, x) ==
    /\ slot[x] # None /\ pc[k][x] = "idle"
    /\ IF LockFirst
       THEN /\ lock[x] = Nobody
            /\ lock' = [lock EXCEPT ![x] = k]
            /\ pc' = [pc EXCEPT ![k][x] = "locked"]
       ELSE /\ pc' = [pc EXCEPT ![k][x] = Sees(k, x)]
            /\ UNCHANGED lock
    /\ UNCHANGED <<slot, row, closed, lease, ended, counted, cur>>

Snap(k, x) ==
    /\ pc[k][x] = "locked"
    /\ pc' = [pc EXCEPT ![k][x] = Sees(k, x)]
    /\ lock' = [lock EXCEPT ![x] = IF Sees(k, x) = "idle" THEN Nobody ELSE k]
    /\ UNCHANGED <<slot, row, closed, lease, ended, counted, cur>>

Close(k, x) ==
    /\ pc[k][x] = "snapped"
    /\ lock[x] \in {k, Nobody}
    /\ LET s == IF OwnSlot \/ k # "complete" THEN slot[x] ELSE cur IN
       /\ counted' = [counted EXCEPT ![s] = @ + 1]
       /\ closed' = [closed EXCEPT ![x] = @ \/ (row[x] /\ s = slot[x])]
    /\ ended' = [ended EXCEPT ![x] = @ + 1]
    /\ lock' = [lock EXCEPT ![x] = Nobody]
    /\ pc' = [pc EXCEPT ![k][x] = "done"]
    /\ UNCHANGED <<slot, row, lease, cur>>

TakeLease(k, x) ==
    /\ pc[k][x] = "idle" /\ lease[x] = "live"
    /\ lease' = [lease EXCEPT ![x] = "taken"]
    /\ pc' = [pc EXCEPT ![k][x] = "took"]
    /\ UNCHANGED <<slot, row, closed, ended, counted, cur, lock>>

EndLease(k, x) ==
    /\ pc[k][x] = "took" /\ lock[x] = Nobody
    /\ LET closes == Open(x) \/ ~CheckEvidence IN
       /\ counted' = IF closes THEN [counted EXCEPT ![slot[x]] = @ + 1] ELSE counted
       /\ closed' = [closed EXCEPT ![x] = @ \/ (closes /\ row[x])]
    /\ ended' = [ended EXCEPT ![x] = @ + 1]
    /\ lease' = [lease EXCEPT ![x] = "none"]
    /\ pc' = [pc EXCEPT ![k][x] = "done"]
    /\ UNCHANGED <<slot, row, cur, lock>>

Rotate ==
    /\ Rows(1 - cur) = {} /\ counted[1 - cur] = 0
    /\ cur' = 1 - cur
    /\ UNCHANGED <<slot, row, closed, lease, ended, counted, lock, pc>>

\* A statement that has its snapshot also has a lock on the partition, which
\* the ACCESS EXCLUSIVE lock of prune waits for.
Prune(s) ==
    /\ s # cur /\ Rows(s) # {}
    /\ Cardinality(Rows(s)) = counted[s]
    /\ ~\E k \in Closers, x \in Rows(s) : pc[k][x] = "snapped"
    /\ row' = [x \in Attempts |-> row[x] /\ slot[x] # s]
    /\ closed' = [x \in Attempts |-> closed[x] /\ slot[x] # s]
    /\ counted' = [counted EXCEPT ![s] = 0]
    /\ UNCHANGED <<slot, lease, ended, cur, lock, pc>>

Next ==
    \/ Rotate
    \/ \E s \in Slots : Prune(s)
    \/ \E x \in Attempts :
          \/ Claim(x) \/ Materialize(x) \/ Park(x)
          \/ \E k \in Closers :
                Begin(k, x) \/ Snap(k, x) \/ Close(k, x)
                \/ TakeLease(k, x) \/ EndLease(k, x)

EndsOnce == \A x \in Attempts : ended[x] <= 1
\* An attempt that has not ended still has its claim or its lease, so a
\* completion, a heartbeat or a rescue can find it.
NoLostAttempt ==
    \A x \in Attempts :
        slot[x] # None /\ ended[x] = 0 => row[x] \/ lease[x] # "none"
\* The two counts agree only when every claim is closed.
CountExact ==
    \A s \in Slots : counted[s] = Cardinality({x \in Rows(s) : closed[x]})
\* An ended attempt never holds its claim slot.
EndedIsClosed == \A x \in Attempts : ended[x] > 0 => ~Open(x)
Spec == Init /\ [][Next]_vars
====
