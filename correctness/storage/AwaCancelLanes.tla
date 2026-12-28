---- MODULE AwaCancelLanes ----
EXTENDS Naturals, TLC

\* One job that is cancelled while it is promoted, moved between ready lanes,
\* claimed and retried. A cancel locks the claim heads of the lanes where the
\* job has ready rows, then looks for the job in statements of their own, so
\* the job can reach a lane whose head the cancel doesn't hold.
\*
\* Every step reads what is committed when it starts. A claim is two steps,
\* because its writes are invisible until it commits; it holds its lane's
\* claim head in between. The heads a cancel wants are taken in one step:
\* AwaStorageLockOrder covers the order.
\*
\* HeldOnly  a cancel takes the job only from a lane whose head it holds
\*           (production: TRUE).
\* LookAgain a cancel that found nothing rolls back and starts over when the
\*           job has reached a ready lane since the heads were locked
\*           (production: TRUE).
CONSTANTS HeldOnly, LookAgain, MaxRuns

VARIABLES
    state,    \* committed: "deferred", "ready", "running", "done", "cancelled"
    lane,     \* the lane of the job's latest ready row
    rows,     \* lanes with a ready row of the job; rows outlive their attempt
    head,     \* holder of each lane's claim head: "none", "claim" or "cancel"
    claiming, \* a claim of the job is open
    runs,
    phase, want, taken, result,
    ranAndCancelled

vars == <<state, lane, rows, head, claiming, runs, phase, want, taken, result,
          ranAndCancelled>>
jobVars == <<state, lane, rows>>
cancelVars == <<phase, want, taken, result>>

Lanes == {"A", "B"}
HeldByCancel == {l \in Lanes : head[l] = "cancel"}
Release == [l \in Lanes |-> IF head[l] = "cancel" THEN "none" ELSE head[l]]

Init == /\ state \in {"deferred", "ready"}
        /\ lane = "A"
        /\ rows = IF state = "ready" THEN {"A"} ELSE {}
        /\ head = [l \in Lanes |-> "none"]
        /\ claiming = FALSE /\ runs = 0
        /\ phase = "start" /\ want = {} /\ taken = "no" /\ result = "none"
        /\ ranAndCancelled = FALSE

\* Promotion takes no claim head. It can't take a scheduled row the cancel has
\* deleted.
Promote(l) ==
    /\ state = "deferred" /\ taken # "deferred"
    /\ state' = "ready" /\ lane' = l /\ rows' = rows \cup {l}
    /\ UNCHANGED <<head, claiming, runs, cancelVars, ranAndCancelled>>

\* A change of queue or priority, and priority aging.
Move(l) ==
    /\ state = "ready" /\ l # lane /\ head[lane] = "none"
    /\ lane' = l /\ rows' = rows \cup {l}
    /\ UNCHANGED <<state, head, claiming, runs, cancelVars, ranAndCancelled>>

OpenClaim ==
    /\ state = "ready" /\ head[lane] = "none" /\ runs < MaxRuns
    /\ head' = [head EXCEPT ![lane] = "claim"]
    /\ claiming' = TRUE
    /\ UNCHANGED <<jobVars, runs, cancelVars, ranAndCancelled>>

CommitClaim ==
    /\ claiming
    /\ claiming' = FALSE
    /\ head' = [l \in Lanes |-> IF head[l] = "claim" THEN "none" ELSE head[l]]
    /\ runs' = runs + 1
    /\ ranAndCancelled' = (ranAndCancelled \/ state = "cancelled")
    /\ state' = IF state = "cancelled" THEN state ELSE "running"
    /\ UNCHANGED <<lane, rows, cancelVars>>

FinishAttempt ==
    /\ state = "running"
    /\ state' \in {"done", "deferred"}
    /\ UNCHANGED <<lane, rows, head, claiming, runs, cancelVars, ranAndCancelled>>

PickLanes ==
    /\ phase = "start"
    /\ want' = rows /\ phase' = "lock"
    /\ UNCHANGED <<jobVars, head, claiming, runs, taken, result, ranAndCancelled>>

LockHeads ==
    /\ phase = "lock" /\ \A l \in want : head[l] = "none"
    /\ head' = [l \in Lanes |-> IF l \in want THEN "cancel" ELSE head[l]]
    /\ phase' = "running"
    /\ UNCHANGED <<jobVars, claiming, runs, want, taken, result, ranAndCancelled>>

\* A running attempt is cancelled through its lease or receipt.
FindRunning ==
    /\ phase = "running"
    /\ IF state = "running"
       THEN /\ state' = "cancelled" /\ phase' = "end" /\ result' = "cancelled"
            /\ head' = Release
       ELSE /\ phase' = "ready" /\ UNCHANGED <<state, head, result>>
    /\ UNCHANGED <<lane, rows, claiming, runs, want, taken, ranAndCancelled>>

FindReady ==
    /\ phase = "ready"
    /\ IF state = "ready" /\ (HeldOnly => lane \in HeldByCancel)
       THEN taken' = "ready" /\ phase' = "commit"
       ELSE phase' = "deferred" /\ UNCHANGED taken
    /\ UNCHANGED <<jobVars, head, claiming, runs, want, result, ranAndCancelled>>

FindDeferred ==
    /\ phase = "deferred"
    /\ IF state = "deferred"
       THEN taken' = "deferred" /\ phase' = "commit"
       ELSE phase' = "missed" /\ UNCHANGED taken
    /\ UNCHANGED <<jobVars, head, claiming, runs, want, result, ranAndCancelled>>

Missed ==
    /\ phase = "missed"
    /\ head' = Release
    /\ IF LookAgain /\ (state = "ready" \/ ~(rows \subseteq HeldByCancel))
       THEN phase' = "start" /\ UNCHANGED result
       ELSE /\ phase' = "end"
            /\ result' = IF state \in {"done", "cancelled"} THEN "gone" ELSE "overlooked"
    /\ UNCHANGED <<jobVars, claiming, runs, want, taken, ranAndCancelled>>

CommitCancel ==
    /\ phase = "commit"
    /\ ranAndCancelled' = (ranAndCancelled \/ state \in {"running", "done"})
    /\ state' = "cancelled" /\ head' = Release
    /\ phase' = "end" /\ result' = "cancelled" /\ taken' = "no"
    /\ UNCHANGED <<lane, rows, claiming, runs, want>>

Next == \/ \E l \in Lanes : Promote(l) \/ Move(l)
        \/ OpenClaim \/ CommitClaim \/ FinishAttempt
        \/ PickLanes \/ LockHeads \/ FindRunning \/ FindReady \/ FindDeferred
        \/ Missed \/ CommitCancel
Spec == Init /\ [][Next]_vars

\* A job cancelled before a worker had it is never run.
CancelledOrRun == ~ranAndCancelled

\* A cancel reports a job as gone only when it has finished.
NothingOverlooked == result # "overlooked"
====
