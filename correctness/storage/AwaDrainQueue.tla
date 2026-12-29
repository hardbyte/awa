---------------------------- MODULE AwaDrainQueue ----------------------------
(***************************************************************************)
(* `drain_queue` beside enqueues, promotion, callbacks and claims.          *)
(*                                                                         *)
(* The drain reads the job ID sequence, then makes a pass over waiting,    *)
(* deferred and available jobs, each in statements of their own.  Jobs     *)
(* move between those states meanwhile.  Old is a job that exists when the *)
(* drain starts, New one that is enqueued later, so its ID is past the     *)
(* bound.                                                                  *)
(*                                                                         *)
(* A promotion is two steps.  Until it commits, other transactions see the *)
(* deferred row, but locked, and no ready row.                             *)
(***************************************************************************)
EXTENDS Naturals, Sequences

CONSTANTS
    Order,          \* the order of the passes
    CheckWaiting,   \* a waiting job is cancelled only if it still waits, and not
                    \* by the ID that was read before
    BoundReady,     \* the pass over available jobs applies the ID bound
    Skipped         \* what the drain does about rows its deferred pass skipped:
                    \* "leave" them, wait and "repeat" the pass, or wait and
                    \* cancel them by ID ("byid")

ASSUME Skipped \in {"leave", "repeat", "byid"}

Old == "old"
New == "new"
Jobs == {Old, New}
WaitingFirst == <<"list", "waiting", "deferred", "look", "lanes", "ready">>
WaitingLast  == <<"deferred", "look", "lanes", "ready", "list", "waiting">>

VARIABLES
    state,      \* committed: "none", "waiting", "deferred", "ready",
                \* "running", "cancelled"
    promoting,  \* jobs in an open promotion
    step,       \* passes the drain has done
    listed,     \* waiting jobs the drain has read
    skipped,    \* deferred jobs left after the deferred pass, being waited for
    inRange,    \* jobs whose ready row was within the lane ends it read
    ran         \* jobs a worker claimed

vars == <<state, promoting, step, listed, skipped, inRange, ran>>

Init ==
    /\ state \in [Jobs -> {"none", "waiting", "deferred", "ready"}]
    /\ state[New] = "none" /\ state[Old] # "none"
    /\ promoting = {} /\ step = 0 /\ listed = {} /\ skipped = {} /\ inRange = {} /\ ran = {}

Pass(p) == step < Len(Order) /\ Order[step + 1] = p /\ step' = step + 1
Ended == step = Len(Order)

----------------------------------------------------------------------------
Enqueue ==
    /\ state[New] = "none"
    /\ \E s \in {"deferred", "ready"} : state' = [state EXCEPT ![New] = s]
    /\ UNCHANGED <<promoting, step, skipped, listed, inRange, ran>>

CallbackTimesOut(j) ==
    /\ state[j] = "waiting"
    /\ state' = [state EXCEPT ![j] = "deferred"]
    /\ UNCHANGED <<promoting, step, skipped, listed, inRange, ran>>

\* Its handler runs on.
CallbackResumes(j) ==
    /\ state[j] = "waiting"
    /\ state' = [state EXCEPT ![j] = "running"]
    /\ ran' = ran \cup {j}
    /\ UNCHANGED <<promoting, step, skipped, listed, inRange>>

\* The lane position comes from a sequence, so the lane end includes it even
\* before the promotion commits.
PromoteOpen(j) ==
    /\ state[j] = "deferred" /\ j \notin promoting
    /\ promoting' = promoting \cup {j}
    /\ UNCHANGED <<state, step, skipped, listed, inRange, ran>>

PromoteCommit(j) ==
    /\ j \in promoting
    /\ promoting' = promoting \ {j}
    /\ state' = [state EXCEPT ![j] = "ready"]
    /\ UNCHANGED <<step, skipped, listed, inRange, ran>>

Claim(j) ==
    /\ state[j] = "ready"
    /\ state' = [state EXCEPT ![j] = "running"]
    /\ ran' = ran \cup {j}
    /\ UNCHANGED <<promoting, step, skipped, listed, inRange>>

----------------------------------------------------------------------------
Cancel(js) == state' = [j \in Jobs |-> IF j \in js THEN "cancelled" ELSE state[j]]

ListWaiting ==
    /\ Pass("list")
    /\ listed' = {j \in {Old} : state[j] = "waiting"}
    /\ UNCHANGED <<state, promoting, skipped, inRange, ran>>

DrainWaiting ==
    /\ Pass("waiting")
    /\ Cancel({j \in listed : CheckWaiting => state[j] = "waiting"})
    /\ UNCHANGED <<promoting, skipped, listed, inRange, ran>>

DrainDeferred ==
    /\ Pass("deferred")
    /\ Cancel({j \in {Old} : state[j] = "deferred" /\ j \notin promoting})
    /\ UNCHANGED <<promoting, skipped, listed, inRange, ran>>

Look ==
    LET left == {j \in {Old} : state[j] = "deferred"} IN
    /\ step < Len(Order) /\ Order[step + 1] = "look" /\ skipped = {}
    /\ IF left = {} \/ Skipped = "leave"
         THEN step' = step + 1 /\ UNCHANGED skipped
         ELSE skipped' = left /\ UNCHANGED step
    /\ UNCHANGED <<state, promoting, listed, inRange, ran>>

DeferredPass == CHOOSE i \in 1..Len(Order) : Order[i] = "deferred"

\* The rows are free again.  A worker can have claimed a promoted job by now.
Waited ==
    /\ skipped # {} /\ skipped \cap promoting = {}
    /\ skipped' = {}
    /\ IF Skipped = "repeat"
         THEN step' = DeferredPass - 1 /\ UNCHANGED state
         ELSE step' = step + 1 /\ Cancel(skipped)
    /\ UNCHANGED <<promoting, listed, inRange, ran>>

ReadLanes ==
    /\ Pass("lanes")
    /\ inRange' = {j \in Jobs : state[j] = "ready" \/ j \in promoting}
    /\ UNCHANGED <<state, promoting, skipped, listed, ran>>

DrainReady ==
    /\ Pass("ready")
    /\ Cancel({j \in inRange : state[j] = "ready" /\ (BoundReady => j = Old)})
    /\ UNCHANGED <<promoting, skipped, listed, inRange, ran>>

Next ==
    \/ Enqueue
    \/ \E j \in Jobs : \/ CallbackTimesOut(j) \/ CallbackResumes(j) \/ PromoteOpen(j)
                       \/ PromoteCommit(j) \/ Claim(j)
    \/ ListWaiting \/ DrainWaiting \/ DrainDeferred \/ Look \/ Waited \/ ReadLanes \/ DrainReady

Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* A job enqueued after the drain started is left alone.
NewLeftAlone == state[New] # "cancelled"

\* A running job is left alone.  Jobs that run stay "running" here.
RunningLeftAlone == \A j \in ran : state[j] # "cancelled"

\* A job that was there and that no worker took is cancelled.
OldIsDrained == Ended /\ Old \notin ran => state[Old] = "cancelled"
=============================================================================
