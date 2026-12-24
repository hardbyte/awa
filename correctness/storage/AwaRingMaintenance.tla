------------------------- MODULE AwaRingMaintenance -------------------------
(***************************************************************************)
(* The maintenance leader's loops, the gate between long admin reads and   *)
(* queue prune, the connection pool they share, and a change of leader     *)
(* (ADR-051, #721, #978 on 0.6, #981 on main).                             *)
(*                                                                         *)
(* A hygiene branch may run for ever: a batch operation's scan, or a       *)
(* cleanup waiting for a lock.  Every admin read ends, but reads overlap,  *)
(* so there may be no moment without one.  The queue ring must still turn. *)
(*                                                                         *)
(* A leader that has lost its lock finishes the branches in flight while   *)
(* the next leader runs, so two rings and two gated passes can overlap.    *)
(***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    L1, L2,         \* the first leader and the one that takes over
    Home,           \* the runtime whose pool each admin read uses
    Conns,          \* size of a runtime's connection pool
    OwnLoop,        \* rings have a loop of their own (FALSE: hygiene's loop)
    UseGate,        \* a blocked prune holds new reads back
    SameConn,       \* the gated prune runs on the connection with the gate
    WakeGiveUp,     \* a gate request its leader abandoned ends by a timeout
    MaxSlips        \* reads that pass the gate just before it is requested

Leaders == {L1, L2}

\* One read in each runtime, or both in the first one.
OnePerRuntime == [r \in {"r1", "r2"} |-> IF r = "r1" THEN L1 ELSE L2]
BothInFirst == [r \in {"r1", "r2"} |-> L1]

Readers == DOMAIN Home

VARIABLES
    leader,         \* who holds the leader lock
    sealed,         \* the oldest slot holds rows that can be pruned
    row,            \* who holds the queue_ring_state row, or "none"
    hygiene,        \* per leader: "idle" or "busy", which may last for ever
    ring,           \* per leader: "idle", "acquire", "row", "prune"
    wanted,         \* per leader: a prune was blocked, so do a gated pass
    gate,           \* per leader: "off", "acquire", "wait", "orphan",
                    \*   "second", "row", "prune"
    reader,         \* per read: "off", "acquire", "wait", "passed", "read"
    shared,         \* reads that hold the gate shared
    slips

vars == <<leader, sealed, row, hygiene, ring, wanted, gate, reader, shared, slips>>

RingRow(l) == <<l, "ring">>
GateRow(l) == <<l, "gate">>
None == <<"none", "none">>

One(p) == IF p THEN 1 ELSE 0

InUse(l) ==
    Cardinality({r \in Readers : Home[r] = l /\ reader[r] \in {"wait", "passed", "read"}})
    + One(hygiene[l] = "busy")
    + One(ring[l] \in {"row", "prune"})
    + One(gate[l] \in {"wait", "second", "row", "prune"})
    + One(~SameConn /\ gate[l] \in {"row", "prune"})

Free(l) == InUse(l) < Conns

\* A statement over a ring parent locks every partition until it ends.
Locked == \E r \in Readers : reader[r] = "read"

\* The exclusive lock is held or asked for: PostgreSQL makes later shared
\* requests wait behind it.
Closed == \E l \in Leaders : gate[l] \in {"wait", "orphan", "second", "row", "prune"}
Pruning(l) == gate[l] \in {"second", "row", "prune"}

Init ==
    /\ leader = L1
    /\ sealed = TRUE
    /\ row = None
    /\ hygiene = [l \in Leaders |-> "idle"]
    /\ ring = [l \in Leaders |-> "idle"]
    /\ wanted = [l \in Leaders |-> FALSE]
    /\ gate = [l \in Leaders |-> "off"]
    /\ reader = [r \in Readers |-> "off"]
    /\ shared = {}
    /\ slips = 0

\* Rotation seals another slot with finished rows.  It takes the same row.
Seal ==
    /\ ~sealed
    /\ row = None
    /\ sealed' = TRUE
    /\ UNCHANGED <<leader, row, hygiene, ring, wanted, gate, reader, shared, slips>>

\* Once, at any moment.  The old leader starts nothing new.  Dropping a gate
\* request closes its connection, but the server goes on waiting for the lock.
LeaderChange ==
    /\ leader = L1
    /\ leader' = L2
    /\ gate' = [gate EXCEPT ![L1] = CASE @ = "acquire" -> "off"
                                       [] @ = "wait" -> "orphan"
                                       [] OTHER -> @]
    /\ wanted' = [wanted EXCEPT ![L1] = FALSE]
    /\ ring' = [ring EXCEPT ![L1] = IF @ = "acquire" THEN "idle" ELSE @]
    /\ UNCHANGED <<sealed, row, hygiene, reader, shared, slips>>

----------------------------------------------------------------------------
(* A leader's loops *)

HygieneStart(l) ==
    /\ leader = l
    /\ hygiene[l] = "idle"
    /\ OwnLoop \/ ring[l] = "idle"
    /\ Free(l)
    /\ hygiene' = [hygiene EXCEPT ![l] = "busy"]
    /\ UNCHANGED <<leader, sealed, row, ring, wanted, gate, reader, shared, slips>>

\* No fairness: the branch may never end.
HygieneEnd(l) ==
    /\ hygiene[l] = "busy"
    /\ hygiene' = [hygiene EXCEPT ![l] = "idle"]
    /\ UNCHANGED <<leader, sealed, row, ring, wanted, gate, reader, shared, slips>>

RingTick(l) ==
    /\ leader = l
    /\ ring[l] = "idle"
    /\ OwnLoop \/ hygiene[l] = "idle"
    /\ ring' = [ring EXCEPT ![l] = "acquire"]
    /\ UNCHANGED <<leader, sealed, row, hygiene, wanted, gate, reader, shared, slips>>

RingAcquire(l) ==
    /\ ring[l] = "acquire"
    /\ Free(l)
    /\ ring' = [ring EXCEPT ![l] = "row"]
    /\ UNCHANGED <<leader, sealed, row, hygiene, wanted, gate, reader, shared, slips>>

RingTakeRow(l) ==
    /\ ring[l] = "row"
    /\ row = None
    /\ row' = RingRow(l)
    /\ ring' = [ring EXCEPT ![l] = "prune"]
    /\ UNCHANGED <<leader, sealed, hygiene, wanted, gate, reader, shared, slips>>

\* The bounded request for the partitions succeeds or gives up.
RingPrune(l) ==
    /\ ring[l] = "prune"
    /\ ring' = [ring EXCEPT ![l] = "idle"]
    /\ row' = None
    /\ IF Pruning(l) \/ ~sealed
       THEN UNCHANGED <<sealed, wanted>>
       ELSE IF Locked
            THEN /\ wanted' = [wanted EXCEPT ![l] = UseGate /\ leader = l]
                 /\ UNCHANGED sealed
            ELSE /\ sealed' = FALSE
                 /\ UNCHANGED wanted
    /\ UNCHANGED <<leader, hygiene, gate, reader, shared, slips>>

GateWanted(l) ==
    /\ leader = l
    /\ gate[l] = "off"
    /\ wanted[l]
    /\ wanted' = [wanted EXCEPT ![l] = FALSE]
    /\ gate' = [gate EXCEPT ![l] = "acquire"]
    /\ UNCHANGED <<leader, sealed, row, hygiene, ring, reader, shared, slips>>

GateRequest(l) ==
    /\ gate[l] = "acquire"
    /\ Free(l)
    /\ gate' = [gate EXCEPT ![l] = "wait"]
    /\ UNCHANGED <<leader, sealed, row, hygiene, ring, wanted, reader, shared, slips>>

GateGranted(l) ==
    /\ gate[l] = "wait"
    /\ shared = {}
    /\ \A o \in Leaders : ~Pruning(o)
    /\ gate' = [gate EXCEPT ![l] = IF SameConn THEN "row" ELSE "second"]
    /\ UNCHANGED <<leader, sealed, row, hygiene, ring, wanted, reader, shared, slips>>

\* The server notices the closed connection when the wait ends, by a grant or
\* by the session's lock_timeout.  Without fairness it may never end.
GateOrphanEnds(l) ==
    /\ gate[l] = "orphan"
    /\ gate' = [gate EXCEPT ![l] = "off"]
    /\ UNCHANGED <<leader, sealed, row, hygiene, ring, wanted, reader, shared, slips>>

GateSecondConn(l) ==
    /\ gate[l] = "second"
    /\ Free(l)
    /\ gate' = [gate EXCEPT ![l] = "row"]
    /\ UNCHANGED <<leader, sealed, row, hygiene, ring, wanted, reader, shared, slips>>

GateTakeRow(l) ==
    /\ gate[l] = "row"
    /\ row = None
    /\ row' = GateRow(l)
    /\ gate' = [gate EXCEPT ![l] = "prune"]
    /\ UNCHANGED <<leader, sealed, hygiene, ring, wanted, reader, shared, slips>>

\* The pass prunes, or its budget ends while a read that slipped in runs.
GatePrune(l) ==
    /\ gate[l] = "prune"
    /\ row' = None
    /\ sealed' = (sealed /\ Locked)
    /\ gate' = [gate EXCEPT ![l] = "off"]
    /\ UNCHANGED <<leader, hygiene, ring, wanted, reader, shared, slips>>

----------------------------------------------------------------------------
(* Admin reads *)

ReadStart(r) ==
    /\ reader[r] = "off"
    /\ reader' = [reader EXCEPT ![r] = "acquire"]
    /\ UNCHANGED <<leader, sealed, row, hygiene, ring, wanted, gate, shared, slips>>

ReadAcquire(r) ==
    /\ reader[r] = "acquire"
    /\ Free(Home[r])
    /\ reader' = [reader EXCEPT ![r] = "wait"]
    /\ UNCHANGED <<leader, sealed, row, hygiene, ring, wanted, gate, shared, slips>>

\* Waits for the gate in a transaction of its own and lets go of it.
ReadPass(r) ==
    /\ reader[r] = "wait"
    /\ ~Closed
    /\ reader' = [reader EXCEPT ![r] = "passed"]
    /\ UNCHANGED <<leader, sealed, row, hygiene, ring, wanted, gate, shared, slips>>

\* Takes the gate again without waiting, inside the read's transaction.  A
\* read that finds it closed goes on without it.
ReadEnter(r) ==
    /\ reader[r] = "passed"
    /\ reader' = [reader EXCEPT ![r] = "read"]
    /\ IF Closed
       THEN /\ slips < MaxSlips
            /\ slips' = slips + 1
            /\ UNCHANGED shared
       ELSE /\ shared' = shared \cup {r}
            /\ UNCHANGED slips
    /\ UNCHANGED <<leader, sealed, row, hygiene, ring, wanted, gate>>

ReadEnd(r) ==
    /\ reader[r] = "read"
    /\ reader' = [reader EXCEPT ![r] = "off"]
    /\ shared' = shared \ {r}
    /\ UNCHANGED <<leader, sealed, row, hygiene, ring, wanted, gate, slips>>

----------------------------------------------------------------------------
Next ==
    \/ Seal
    \/ LeaderChange
    \/ \E l \in Leaders :
        \/ HygieneStart(l) \/ HygieneEnd(l)
        \/ RingTick(l) \/ RingAcquire(l) \/ RingTakeRow(l) \/ RingPrune(l)
        \/ GateWanted(l) \/ GateRequest(l) \/ GateGranted(l) \/ GateOrphanEnds(l)
        \/ GateSecondConn(l) \/ GateTakeRow(l) \/ GatePrune(l)
    \/ \E r \in Readers :
        ReadStart(r) \/ ReadAcquire(r) \/ ReadPass(r) \/ ReadEnter(r) \/ ReadEnd(r)

(* The pool serves its waiters in order, and PostgreSQL grants a lock to   *)
(* its waiters in order, so a step that needs either gets it if they keep  *)
(* coming back: strong fairness.                                           *)
RingLoop(l) == RingTick(l) \/ RingAcquire(l) \/ RingTakeRow(l) \/ RingPrune(l)
GateLoop(l) ==
    \/ GateWanted(l) \/ GateRequest(l) \/ GateGranted(l)
    \/ GateSecondConn(l) \/ GateTakeRow(l) \/ GatePrune(l)
    \/ WakeGiveUp /\ GateOrphanEnds(l)
\* A read need not start, but one that has started goes on.
ReadGoesOn(r) == ReadAcquire(r) \/ ReadPass(r) \/ ReadEnter(r) \/ ReadEnd(r)

Fairness ==
    /\ \A l \in Leaders : SF_vars(RingLoop(l)) /\ SF_vars(GateLoop(l))
    /\ \A r \in Readers : SF_vars(ReadGoesOn(r))

Spec == Init /\ [][Next]_vars /\ Fairness

----------------------------------------------------------------------------
Invariants ==
    /\ \A l \in Leaders : InUse(l) <= Conns
    /\ shared \subseteq {r \in Readers : reader[r] = "read"}
    \* The gate is exclusive, across leaders and against the reads that hold it.
    /\ Cardinality({l \in Leaders : Pruning(l)}) <= 1
    /\ (\E l \in Leaders : Pruning(l)) => shared = {}

\* Some leader's ring loop keeps trying, whatever hygiene is busy with.
RingsKeepTurning == []<>(\E l \in Leaders : ring[l] = "prune")

\* A sealed slot is pruned although admin reads overlap for ever.
PruneHappens == sealed ~> ~sealed

\* A read held back for prune gets its turn.
ReadsResume == \A r \in Readers : (reader[r] = "wait") ~> (reader[r] = "read")
=============================================================================
