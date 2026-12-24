------------------------- MODULE AwaBoundedLockWaits ------------------------
(***************************************************************************)
(* The lock plans of `park_lane`, `park_attempts` (ADR-058) and            *)
(* `release_stale_unique_claims` (ADR-057) beside the transactions they    *)
(* meet.                                                                   *)
(*                                                                         *)
(* These three do not follow one global lock order.  They take a lock only *)
(* if it is free ("try": NOWAIT, SKIP LOCKED, pg_try_advisory_xact_lock)   *)
(* or wait for it for at most their `lock_timeout` ("timed", 100 ms and    *)
(* 250 ms), which is less than PostgreSQL's `deadlock_timeout`.  A cycle   *)
(* may therefore form, but the maintenance transaction in it must give up  *)
(* and every worker must get through.                                      *)
(*                                                                         *)
(* Modes and their conflicts are PostgreSQL's, and so is the queue: a      *)
(* request also waits behind an earlier conflicting one.                   *)
(***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Together,       \* how many transactions run at once
    TimeoutsSet     \* FALSE: the "timed" waits have no lock_timeout

Conflicts ==
    [AS  |-> {"AE"},
     RS  |-> {"E", "AE"},
     RE  |-> {"S", "SRE", "E", "AE"},
     S   |-> {"RE", "SRE", "E", "AE"},
     SRE |-> {"RE", "S", "SRE", "E", "AE"},
     E   |-> {"RS", "RE", "S", "SRE", "E", "AE"},
     AE  |-> {"AS", "RS", "RE", "S", "SRE", "E", "AE"}]

\* A row or advisory lock is "E", a FOR SHARE row lock "S".
Wait(r, m)  == [res |-> r, mode |-> m, kind |-> "wait"]
Timed(r, m) == [res |-> r, mode |-> m, kind |-> "timed"]
Try(r, m)   == [res |-> r, mode |-> m, kind |-> "try"]

Plan ==
  [ \* ---- maintenance ----
    park_lane |->
      << Try("ring lock", "E"), Timed("parking state", "S"),
         Timed("slot row", "E"), Try("route slots", "E"),
         Try("claim head", "E"), Try("segments", "SRE"), Try("ready", "E"),
         Try("tombstones", "SRE"), Try("done", "SRE") >>,
    park_attempts |->
      << Try("ring lock", "E"), Timed("parking state", "S"),
         Try("attempt", "E"), Timed("leases", "E"), Timed("claims", "RE"),
         Timed("claim row", "E"), Timed("ready", "RE"),
         Timed("closures", "RE") >>,
    \* A batch in which no attempt has a lease leaves the table lock out.
    park_unleased |->
      << Try("ring lock", "E"), Timed("parking state", "S"),
         Try("attempt", "E"), Timed("leases", "AS"), Timed("claims", "RE"),
         Timed("claim row", "E"), Timed("leases", "RE"), Timed("ready", "RE"),
         Timed("closures", "RE") >>,
    sweep |->
      \* LOCK TABLE in name order, then the rows, SKIP LOCKED.
      << Timed("done", "AS"), Timed("leases", "AS"), Timed("ready", "AS"),
         Try("unique key", "E") >>,
    queue_prune |->
      << Try("ring lock", "E"), Wait("slot row", "E"),
         Timed("segments", "SRE"), Timed("done", "SRE"), Timed("ready", "SRE"),
         Timed("tombstones", "SRE"), Timed("unique key", "E"),
         Timed("segments", "AE"), Try("ready", "AE"), Try("done", "AE"),
         Try("tombstones", "AE") >>,
    lease_prune |-> << Wait("lease ring", "E"), Timed("leases", "AE") >>,
    \* ---- operator ----
    set_parking |-> << Wait("parking state", "E") >>,
    \* ---- workers and producers ----
    claim |->
      << Try("claim head", "E"), Wait("segments", "AS"), Wait("ready", "AS"),
         Wait("claims", "RE") >>,
    complete |->
      << Wait("attempt", "E"), Wait("done", "AS"), Wait("claims", "RE"),
         Wait("claim row", "E"), Wait("closures", "RE"), Wait("leases", "AS"),
         Wait("done", "RE"),
         Wait("unique key", "E") >>,
    \* The lease goes first, then the attempt's lock. Its reads of done give
    \* their locks up at once; keeping them here is stricter.
    rescue |->
      << Wait("leases", "RE"), Try("lease row", "E"), Wait("attempt", "E"),
         Wait("done", "AS"), Wait("claims", "RE"), Wait("claim row", "E"), Wait("closures", "RE"),
         Wait("unique key", "E"), Wait("done", "RE") >>,
    cancel |->
      << Try("ready row", "E"), Wait("ready", "RS"), Wait("tombstones", "RE"),
         Wait("done", "RE"), Wait("unique key", "E") >>,
    \* The attempt guard of ADR-042, in an application's transaction.  It has
    \* given up the table locks by its last step; keeping them here is stricter.
    guard |->
      << Wait("attempt", "E"), Wait("leases", "AS"), Wait("claims", "AS"),
         Wait("closures", "AS"), Wait("done", "AS"), Try("lease row", "S") >>,
    \* Revives a finished job: its key before the row prune has frozen.
    retry |->
      << Wait("unique key", "E"), Wait("done", "RE"), Wait("ready", "RE"),
         Wait("segments", "RE") >> ]

Txs == DOMAIN Plan
Resources == UNION {{Plan[t][i].res : i \in 1..Len(Plan[t])} : t \in Txs}
Maintenance == {"park_lane", "park_attempts", "park_unleased", "sweep",
                "queue_prune", "lease_prune"}

VARIABLES
    run,        \* the transactions of this behaviour
    pc,         \* steps each has done
    queue,      \* those waiting, in the order they asked
    end         \* "no", "committed" or "gave up"

vars == <<run, pc, queue, end>>

Step(t) == Plan[t][pc[t] + 1]
Active(t) == t \in run /\ end[t] = "no"
More(t) == Active(t) /\ pc[t] < Len(Plan[t])

Holds(t, r) ==
    IF Active(t)
    THEN {Plan[t][i].mode : i \in {j \in 1..pc[t] : Plan[t][j].res = r}}
    ELSE {}

Queued(t) == \E i \in 1..Len(queue) : queue[i] = t
Before(o, t) ==
    \E i \in 1..Len(queue) :
        /\ queue[i] = o
        /\ ~\E j \in 1..i : queue[j] = t

\* A request behind one that its owner already blocks goes ahead of it.
Blockers(t) ==
    LET s == Step(t) IN
    {o \in run \ {t} :
        \/ Holds(o, s.res) \cap Conflicts[s.mode] # {}
        \/ /\ Before(o, t)
           /\ Step(o).res = s.res
           /\ Step(o).mode \in Conflicts[s.mode]
           /\ Holds(t, s.res) \cap Conflicts[Step(o).mode] = {}}

Init ==
    /\ run \in {s \in SUBSET Txs : Cardinality(s) = Together}
    /\ pc = [t \in Txs |-> 0]
    /\ queue = <<>>
    /\ end = [t \in Txs |-> "no"]

Dequeue(t) == SelectSeq(queue, LAMBDA o : o # t)

Acquire(t) ==
    /\ More(t)
    /\ Blockers(t) = {}
    /\ pc' = [pc EXCEPT ![t] = @ + 1]
    /\ queue' = Dequeue(t)
    /\ UNCHANGED <<run, end>>

Enqueue(t) ==
    /\ More(t)
    /\ ~Queued(t)
    /\ Step(t).kind # "try"
    /\ Blockers(t) # {}
    /\ queue' = Append(queue, t)
    /\ UNCHANGED <<run, pc, end>>

GiveUp(t) ==
    /\ More(t)
    /\ Blockers(t) # {}
    /\ \/ Step(t).kind = "try"
       \/ Step(t).kind = "timed" /\ TimeoutsSet /\ Queued(t)
    /\ end' = [end EXCEPT ![t] = "gave up"]
    /\ queue' = Dequeue(t)
    /\ UNCHANGED <<run, pc>>

Commit(t) ==
    /\ Active(t)
    /\ pc[t] = Len(Plan[t])
    /\ end' = [end EXCEPT ![t] = "committed"]
    /\ UNCHANGED <<run, pc, queue>>

AllEnded == \A t \in run : end[t] # "no"

\* TLC reports any other state without a successor as a deadlock.
Finished == AllEnded /\ UNCHANGED vars

Next ==
    \/ \E t \in run : Acquire(t) \/ Enqueue(t) \/ GiveUp(t) \/ Commit(t)
    \/ Finished

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* No worker waits in a cycle that has nobody to give up.
Unbounded == {t \in run : Queued(t) /\ (Step(t).kind = "wait" \/ ~TimeoutsSet)}

RECURSIVE Reach(_, _)
Reach(ts, n) ==
    IF n = 0 THEN ts
    ELSE Reach(ts \cup {o \in Unbounded : \E t \in ts : o \in Blockers(t)}, n - 1)

NoUnboundedCycle ==
    \A t \in Unbounded :
        t \notin Reach({o \in Unbounded : o \in Blockers(t)}, Together)

\* A worker only gives up a lock it asked for with SKIP LOCKED.
WorkersNeverTimeOut ==
    \A t \in run \ Maintenance :
        end[t] = "gave up" => Step(t).kind = "try"
=============================================================================
