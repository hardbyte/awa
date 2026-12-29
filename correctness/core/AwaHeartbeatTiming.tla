-------------------------- MODULE AwaHeartbeatTiming --------------------------
(***************************************************************************)
(* When the passes of `HeartbeatService` run, against heartbeat staleness. *)
(*                                                                         *)
(* A pass writes the heartbeats of a runtime's attempts in several writes, *)
(* and each one needs a connection from the pool.  The pool has one outage *)
(* in which it gives none.  Apart from that, `Slow` units of time go to    *)
(* waits that end before the pool timeout, wherever they hurt most.        *)
(*                                                                         *)
(* One unit is five seconds, so the defaults are Interval = 6, Timeout = 6 *)
(* and Staleness = 18.  A retry after one second is rounded up to a unit.  *)
(***************************************************************************)
EXTENDS Naturals

CONSTANTS
    Interval, Timeout, Staleness,
    Writes,         \* writes in one pass
    Outage,         \* the longest the pool gives no connection
    Slow,
    RetryFailed,    \* a failed pass runs again soon, not after an interval
    StopAtTimeout   \* a pass ends at its first pool timeout

VARIABLES
    age,        \* time since each write last succeeded
    k,          \* the write the pass is at; 0 between passes
    waited,     \* how long that write has waited
    elapsed,    \* how long the pass has lasted
    failed,     \* a write of this pass failed
    fails,      \* failed passes in a row
    timer,      \* time to the next pass
    pool,       \* "up", "down" or "back", after its one outage
    left,       \* the most the outage can still last
    slow        \* slow time left

vars == <<age, k, waited, elapsed, failed, fails, timer, pool, left, slow>>

Min(a, b) == IF a < b THEN a ELSE b
Third == Interval \div 3

Init ==
    /\ age = [w \in 1..Writes |-> 0]
    /\ k = 0 /\ waited = 0 /\ elapsed = 0
    /\ failed = FALSE /\ fails = 0
    /\ timer = Interval
    /\ pool = "up" /\ left = Outage /\ slow = Slow

----------------------------------------------------------------------------
PoolDown ==
    /\ pool = "up" /\ Outage > 0
    /\ pool' = "down"
    /\ UNCHANGED <<age, k, waited, elapsed, failed, fails, timer, left, slow>>

PoolBack ==
    /\ pool = "down"
    /\ pool' = "back"
    /\ UNCHANGED <<age, k, waited, elapsed, failed, fails, timer, left, slow>>

StartPass ==
    /\ k = 0 /\ timer = 0
    /\ k' = 1 /\ waited' = 0 /\ elapsed' = 0 /\ failed' = FALSE
    /\ UNCHANGED <<age, fails, timer, pool, left, slow>>

Write ==
    /\ k \in 1..Writes /\ pool # "down" /\ waited < Timeout
    /\ age' = [age EXCEPT ![k] = 0]
    /\ k' = k + 1 /\ waited' = 0
    /\ UNCHANGED <<elapsed, failed, fails, timer, pool, left, slow>>

TimeOut ==
    /\ k \in 1..Writes /\ waited = Timeout
    /\ failed' = TRUE /\ waited' = 0
    /\ k' = IF StopAtTimeout THEN Writes + 1 ELSE k + 1
    /\ UNCHANGED <<age, elapsed, fails, timer, pool, left, slow>>

\* `run_on_grid`.  A pass keeps its place on the grid unless it outlasted the
\* interval or failed.
Rest ==
    IF failed /\ RetryFailed THEN Min(2 ^ fails, Third)
    ELSE IF elapsed >= Interval THEN Interval
    ELSE Interval - elapsed

EndPass ==
    /\ k = Writes + 1
    /\ timer' = Rest
    /\ fails' = IF failed THEN Min(fails + 1, 3) ELSE 0
    /\ k' = 0
    /\ UNCHANGED <<age, waited, elapsed, failed, pool, left, slow>>

\* Time passes only while a write waits or the service rests.
Tick ==
    /\ pool = "down" => left > 0
    /\ \/ /\ k = 0 /\ timer > 0
          /\ timer' = timer - 1
          /\ UNCHANGED <<waited, elapsed, slow>>
       \/ /\ k \in 1..Writes /\ waited < Timeout
          /\ pool # "down" => slow > 0 /\ waited < Timeout - 1
          /\ slow' = IF pool = "down" THEN slow ELSE slow - 1
          /\ waited' = waited + 1
          /\ elapsed' = Min(elapsed + 1, Interval)
          /\ UNCHANGED timer
    /\ age' = [w \in 1..Writes |-> Min(age[w] + 1, Staleness)]
    /\ left' = IF pool = "down" THEN left - 1 ELSE left
    /\ UNCHANGED <<k, failed, fails, pool>>

Next == PoolDown \/ PoolBack \/ StartPass \/ Write \/ TimeOut \/ EndPass \/ Tick
Spec == Init /\ [][Next]_vars

----------------------------------------------------------------------------
\* Rescue takes no attempt of a live runtime.
NoLiveRescue == \A w \in 1..Writes : age[w] < Staleness
=============================================================================
