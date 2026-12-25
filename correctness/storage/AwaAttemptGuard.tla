--------------------------- MODULE AwaAttemptGuard ---------------------------
(***************************************************************************)
(* The attempt guard of ADR-042, `<schema>.assert_attempt`, beside every   *)
(* kind of transaction that ends, moves or materializes an attempt.        *)
(*                                                                         *)
(* The application calls the guard in its own transaction and decides when *)
(* that commits, possibly never, so nothing here assumes that it does.     *)
(*                                                                         *)
(* A closer's writes show only at its commit, so each is a lock step, then *)
(* a commit that changes `rep` and lets go of its locks.  Row locks taken  *)
(* by a closer are exclusive; the guard's is FOR KEY SHARE.                *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Jobs, Guards, MaxAttempt,
    Receipts,       \* attempts start as receipts, and closers take the key
    GuardKey,       \* the guard takes the attempt's advisory key
    GuardRow,       \* and then its lease row
    RowNoWait,      \* asking for that row with NOWAIT
    Keeps,          \* table locks the guard keeps until the commit:
                    \*   "own":    its row's partition
                    \*   "all":    ACCESS SHARE on every partition
                    \*   "parent": ROW SHARE on the leases parent as well
    RescueSkips,    \* rescue selects leases with SKIP LOCKED
    MaterializeKey, \* materializing a receipt takes the key
    ParkKey,        \* parking takes the key
    RingTurns       \* the lease ring turns and attempts are parked

Ring == {"p1", "p2"}
Parked == "parked"
Nobody == "nobody"
Rescue == "rescue"

VARIABLES
    att,        \* the job's latest attempt
    rep,        \* where that attempt is: "receipt", a partition, or "closed"
    key,        \* who holds the key of the job's latest attempt
    row,        \* who holds its lease row exclusively
    comp,       \* one closer of each job: "no", "row", or "key" when it can commit
    batch,      \* the leases one rescue has deleted and not yet committed
    gpc, gjob, gatt, gsaw,
    cur, dirty, \* the lease ring's cursor, and slots waiting for prune
    parking     \* a parking pass wants the leases parent

closers == <<comp, batch>>
guard == <<gpc, gjob, gatt, gsaw>>
ring == <<cur, dirty>>
vars == <<att, rep, key, row, closers, guard, ring, parking>>

Partitions == Ring \cup {Parked}

Init ==
    /\ att = [j \in Jobs |-> 1]
    /\ rep = [j \in Jobs |-> IF Receipts THEN "receipt" ELSE "p1"]
    /\ key = [j \in Jobs |-> Nobody]
    /\ row = [j \in Jobs |-> Nobody]
    /\ comp = [j \in Jobs |-> "no"]
    /\ batch = {}
    /\ gpc = [g \in Guards |-> "idle"]
    /\ gjob = [g \in Guards |-> CHOOSE j \in Jobs : TRUE]
    /\ gatt = [g \in Guards |-> 0]
    /\ gsaw = [g \in Guards |-> "none"]
    /\ cur = "p1"
    /\ dirty = [p \in Ring |-> FALSE]
    /\ parking = FALSE

----------------------------------------------------------------------------
Current(g) == gatt[g] = att[gjob[g]] /\ rep[gjob[g]] # "closed"
Held(g) == gpc[g] = "held"
\* Guards share the row with each other and with nobody else.
Shared(j) == \E g \in Guards : Held(g) /\ gjob[g] = j /\ gsaw[g] \in Partitions /\ GuardRow
Guarded(j) == \E g \in Guards : Held(g) /\ gjob[g] = j
RowFree(j) == row[j] = Nobody /\ ~Shared(j)

\* What the guard's subtransaction, or the lock it keeps, denies to others.
OnPartition(p) ==
    \E g \in Guards : \/ gpc[g] = "looking"
                      \/ Held(g) /\ (Keeps # "own" \/ gsaw[g] = p)
OnParent == Keeps = "parent" /\ \E g \in Guards : Held(g)

----------------------------------------------------------------------------
\* The guard.  Its token can name an old attempt of the job.
Call(g, j) ==
    /\ gpc[g] = "idle"
    /\ \E a \in 1..att[j] : gatt' = [gatt EXCEPT ![g] = a]
    /\ gjob' = [gjob EXCEPT ![g] = j]
    /\ gpc' = [gpc EXCEPT ![g] = "key"]
    /\ gsaw' = [gsaw EXCEPT ![g] = "none"]
    /\ UNCHANGED <<att, rep, key, row, closers, ring, parking>>

\* The key of an attempt that has ended is free: whoever closed it committed.
TakeKey(g) ==
    LET j == gjob[g] IN
    /\ gpc[g] = "key"
    /\ IF GuardKey /\ gatt[g] = att[j]
       THEN key[j] = Nobody /\ key' = [key EXCEPT ![j] = g]
       ELSE UNCHANGED key
    /\ gpc' = [gpc EXCEPT ![g] = "looking"]
    /\ UNCHANGED <<att, rep, row, closers, gjob, gatt, gsaw, ring, parking>>

DropKey(g) == key' = [j \in Jobs |-> IF key[j] = g THEN Nobody ELSE key[j]]

Look(g) ==
    /\ gpc[g] = "looking"
    /\ IF Current(g)
       THEN /\ gsaw' = [gsaw EXCEPT ![g] = rep[gjob[g]]]
            /\ gpc' = [gpc EXCEPT ![g] =
                 IF rep[gjob[g]] \in Partitions /\ GuardRow THEN "row" ELSE "held"]
            /\ UNCHANGED key
       ELSE /\ gpc' = [gpc EXCEPT ![g] = "WA001"]
            /\ DropKey(g)
            /\ UNCHANGED gsaw
    /\ UNCHANGED <<att, rep, row, closers, gjob, gatt, ring, parking>>

TakeRow(g) ==
    LET j == gjob[g]
        there == Current(g) /\ rep[j] = gsaw[g]
    IN
    /\ gpc[g] = "row"
    /\ there /\ row[j] # Nobody => RowNoWait
    /\ gpc' = [gpc EXCEPT ![g] =
         IF ~there THEN "WA001" ELSE IF row[j] # Nobody THEN "55P03" ELSE "held"]
    /\ IF there /\ row[j] = Nobody THEN UNCHANGED key ELSE DropKey(g)
    /\ UNCHANGED <<att, rep, row, closers, gjob, gatt, gsaw, ring, parking>>

\* The application commits, or an error is over: the token can be used again.
Finish(g) ==
    /\ gpc[g] \in {"held", "WA001", "55P03"}
    /\ gpc' = [gpc EXCEPT ![g] = "idle"]
    /\ gjob' = [gjob EXCEPT ![g] = CHOOSE j \in Jobs : TRUE]
    /\ gatt' = [gatt EXCEPT ![g] = 0]
    /\ gsaw' = [gsaw EXCEPT ![g] = "none"]
    /\ DropKey(g)
    /\ UNCHANGED <<att, rep, row, closers, ring, parking>>

----------------------------------------------------------------------------
\* Completion, cancel, callback and receipt rescue: the key, then the row.
\* Without receipts the row is all there is.  `complete_job_batch_by_id` and
\* `complete_claimed_batch` delete the lease first and take the key after it.
CompleteKey(j) ==
    /\ comp[j] = "no" /\ rep[j] # "closed"
    /\ IF Receipts
       THEN key[j] = Nobody /\ key' = [key EXCEPT ![j] = "complete"]
       ELSE UNCHANGED key
    /\ comp' = [comp EXCEPT ![j] = "key"]
    /\ UNCHANGED <<att, rep, row, batch, guard, ring, parking>>

CompleteRow(j) ==
    /\ comp[j] = "no" /\ rep[j] \in Partitions /\ RowFree(j)
    /\ row' = [row EXCEPT ![j] = "complete"]
    /\ comp' = [comp EXCEPT ![j] = "row"]
    /\ UNCHANGED <<att, rep, key, batch, guard, ring, parking>>

CompleteRowKey(j) ==
    /\ comp[j] = "row"
    /\ IF Receipts
       THEN key[j] = Nobody /\ key' = [key EXCEPT ![j] = "complete"]
       ELSE UNCHANGED key
    /\ comp' = [comp EXCEPT ![j] = "key"]
    /\ UNCHANGED <<att, rep, row, batch, guard, ring, parking>>

CompleteCommit(j) ==
    /\ comp[j] = "key"
    /\ rep[j] \in Partitions => RowFree(j) \/ row[j] = "complete"
    /\ rep' = [rep EXCEPT ![j] = "closed"]
    /\ key' = [key EXCEPT ![j] = IF @ = "complete" THEN Nobody ELSE @]
    /\ row' = [row EXCEPT ![j] = IF @ = "complete" THEN Nobody ELSE @]
    /\ comp' = [comp EXCEPT ![j] = "no"]
    /\ UNCHANGED <<att, batch, guard, ring, parking>>

\* Rescue of leases deletes a batch of rows and never takes a key.
RescueRows ==
    LET leased == {j \in Jobs : rep[j] \in Partitions} IN
    /\ batch = {}
    /\ batch' = IF RescueSkips THEN {j \in leased : RowFree(j)} ELSE leased
    /\ batch' # {}
    /\ \A j \in batch' : row[j] = Nobody
    /\ row' = [j \in Jobs |-> IF j \in batch' THEN Rescue ELSE row[j]]
    /\ UNCHANGED <<att, rep, key, comp, guard, ring, parking>>

RescueCommit ==
    /\ batch # {}
    /\ \A j \in batch : ~Shared(j)
    /\ rep' = [j \in Jobs |-> IF j \in batch THEN "closed" ELSE rep[j]]
    /\ row' = [j \in Jobs |-> IF row[j] = Rescue THEN Nobody ELSE row[j]]
    /\ batch' = {}
    /\ UNCHANGED <<att, key, comp, guard, ring, parking>>

\* A new attempt starts only from what a closer committed.
Claim(j) ==
    /\ rep[j] = "closed" /\ att[j] < MaxAttempt
    /\ att' = [att EXCEPT ![j] = @ + 1]
    /\ rep' = [rep EXCEPT ![j] = IF Receipts THEN "receipt" ELSE cur]
    /\ UNCHANGED <<key, row, closers, guard, ring, parking>>

\* A progress write, a callback registration: a receipt becomes a lease.
Materialize(j) ==
    /\ rep[j] = "receipt"
    /\ MaterializeKey => key[j] = Nobody
    /\ rep' = [rep EXCEPT ![j] = cur]
    /\ UNCHANGED <<att, key, row, closers, guard, ring, parking>>

----------------------------------------------------------------------------
\* A parking pass takes EXCLUSIVE on the leases parent, then moves those of
\* its attempts whose key was free.
ParkStart ==
    /\ RingTurns
    /\ ~parking
    /\ \E j \in Jobs : rep[j] \in Ring
    /\ parking' = TRUE
    /\ UNCHANGED <<att, rep, key, row, closers, guard, ring>>

Park ==
    /\ parking
    /\ ~OnParent
    /\ parking' = FALSE
    /\ \E moved \in SUBSET {j \in Jobs : /\ rep[j] \in Ring
                                         /\ RowFree(j)
                                         /\ ParkKey => key[j] = Nobody} :
         rep' = [j \in Jobs |-> IF j \in moved THEN Parked ELSE rep[j]]
    /\ UNCHANGED <<att, key, row, closers, guard, ring>>

Rotate ==
    /\ RingTurns
    /\ \E p \in Ring \ {cur} :
        /\ ~dirty[p]
        /\ dirty' = [dirty EXCEPT ![cur] = TRUE]
        /\ cur' = p
        /\ UNCHANGED <<att, rep, key, row, closers, guard, parking>>

\* ACCESS EXCLUSIVE on one partition, which must hold no lease.
Prune(p) ==
    /\ dirty[p] /\ p # cur
    /\ ~OnPartition(p)
    /\ \A j \in Jobs : rep[j] # p
    /\ dirty' = [dirty EXCEPT ![p] = FALSE]
    /\ UNCHANGED <<att, rep, key, row, closers, guard, cur, parking>>

----------------------------------------------------------------------------
Next ==
    \/ \E g \in Guards :
         \/ \E j \in Jobs : Call(g, j)
         \/ TakeKey(g) \/ Look(g) \/ TakeRow(g) \/ Finish(g)
    \/ \E j \in Jobs : CompleteKey(j) \/ CompleteRow(j) \/ CompleteRowKey(j)
                       \/ CompleteCommit(j) \/ Claim(j) \/ Materialize(j)
    \/ RescueRows \/ RescueCommit
    \/ ParkStart \/ Park \/ Rotate
    \/ \E p \in Ring : Prune(p)

\* Everybody but the application makes progress.  A step that others can keep
\* taking away from is retried, so it needs strong fairness.
EndFairness ==
    /\ \A g \in Guards : SF_vars(TakeKey(g)) /\ WF_vars(Look(g)) /\ WF_vars(TakeRow(g))
    /\ \A j \in Jobs : /\ SF_vars(CompleteKey(j)) /\ SF_vars(CompleteRowKey(j))
                       /\ SF_vars(CompleteCommit(j))
    /\ SF_vars(RescueCommit)
RingFairness ==
    /\ \A g \in Guards : WF_vars(Look(g))
    /\ SF_vars(Park)
    /\ \A p \in Ring : SF_vars(Prune(p))

Spec == Init /\ [][Next]_vars
EndSpec == Spec /\ EndFairness
RingSpec == Spec /\ RingFairness

----------------------------------------------------------------------------
\* While a guard is held its attempt is open and the newest, so whenever the
\* application commits, no newer attempt has started.
HeldIsCurrent == \A g \in Guards : Held(g) => Current(g)

\* The guard says "not current" only of an attempt that is not.
RefusalIsTrue == [][\A g \in Guards :
    gpc[g] # "WA001" /\ gpc'[g] = "WA001" => ~Current(g)]_vars

\* A guard holds up only its own attempt, however long the application takes.
OthersEnd ==
    \A j \in Jobs : (rep[j] # "closed") ~> (rep[j] = "closed" \/ Guarded(j))

\* No guard keeps prune from a partition without leases, so a held guard holds
\* back the partition of its own attempt and no other.
OthersPrune ==
    \A p \in Ring : (dirty[p] /\ \A j \in Jobs : rep[j] # p) ~> ~dirty[p]

ParkingRuns == parking ~> ~parking

\* The guard answers.  It may wait for another guard on the same attempt.
GuardAnswers ==
    \A g \in Guards : (gpc[g] \in {"key", "looking", "row"}) ~>
        \/ gpc[g] \notin {"key", "looking", "row"}
        \/ \E o \in Guards \ {g} : Held(o) /\ gjob[o] = gjob[g]
=============================================================================
