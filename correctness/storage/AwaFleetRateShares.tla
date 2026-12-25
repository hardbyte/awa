---- MODULE AwaFleetRateShares ----
EXTENDS Naturals, FiniteSets, TLC

\* The shares of a fleet rate limit (ADR-056). Each runtime takes the whole
\* limit divided by the runtimes it counts, all of equal weight here, and
\* learns of the others only from their snapshots.
\*
\* state   "off", "live", "crashed" or "stopping" for each runtime. A stopping
\*         one has published its last snapshot and starts no more jobs
\* pub     ticks since its last snapshot, or NoSnapshot
\* read    ticks since it last recomputed its share
\* joined  ticks since it started
\* down    ticks since it crashed or stopped
\* view    the runtimes it counts
\* silent  no runtime can publish any more, or start
\*
\* One tick is a snapshot interval, which is also a refresh interval; a
\* snapshot is stale after three (10 s, 10 s and 30 s by default).
\*
\* OnTime     every live runtime publishes in each interval
\* CountSelf  a runtime counts itself before its own snapshot is visible
\*            (production: TRUE)
\* Silence    publishing may stop for every runtime at once, between two
\*            ticks, as when a transaction keeps the lock that it takes
\* JudgeAge   a runtime whose snapshot is older than this does not raise its
\*            share (production: 1, half the cutoff in whole ticks)
CONSTANTS Runtimes, OnTime, CountSelf, Silence, JudgeAge

VARIABLES state, pub, read, joined, down, view, silent
vars == <<state, pub, read, joined, down, view, silent>>

Symmetry == Permutations(Runtimes)
Stale == 3
NoSnapshot == 9
Whole == 6 \* divisible by one, two and three counted runtimes

Init ==
    /\ state = [r \in Runtimes |-> "off"]
    /\ pub = [r \in Runtimes |-> NoSnapshot]
    /\ read = [r \in Runtimes |-> 0]
    /\ joined = [r \in Runtimes |-> 0]
    /\ down = [r \in Runtimes |-> 0]
    /\ view = [r \in Runtimes |-> {}]
    /\ silent = FALSE

Counted(r) ==
    {s \in Runtimes : s # r /\ state[s] # "stopping" /\ pub[s] <= Stale}
    \cup (IF CountSelf \/ pub[r] <= Stale THEN {r} ELSE {})

\* The first share is computed before the dispatchers start.
Start(r) ==
    /\ state[r] = "off" /\ ~silent
    /\ state' = [state EXCEPT ![r] = "live"]
    /\ view' = [view EXCEPT ![r] = Counted(r)]
    /\ UNCHANGED <<pub, read, joined, down, silent>>

Publish(r) ==
    /\ state[r] = "live" /\ pub[r] # 0 /\ ~silent
    /\ pub' = [pub EXCEPT ![r] = 0]
    /\ UNCHANGED <<state, read, joined, down, view, silent>>

Refresh(r) ==
    /\ state[r] = "live"
    /\ view' = [view EXCEPT ![r] =
          IF pub[r] = NoSnapshot \/ pub[r] <= JudgeAge
             \/ Cardinality(Counted(r)) >= Cardinality(view[r])
          THEN Counted(r) ELSE view[r]]
    /\ read' = [read EXCEPT ![r] = 0]
    /\ UNCHANGED <<state, pub, joined, down, silent>>

Leave(r, how) ==
    /\ state[r] = "live"
    /\ state' = [state EXCEPT ![r] = how]
    /\ read' = [read EXCEPT ![r] = 0]
    /\ joined' = [joined EXCEPT ![r] = 0]
    /\ view' = [view EXCEPT ![r] = {}]
    /\ UNCHANGED <<pub, down, silent>>

Older(n, most) == IF n < most THEN n + 1 ELSE n
Published(r) == IF pub[r] = NoSnapshot THEN joined[r] = 0 ELSE pub[r] = 0

Tick ==
    /\ \A r \in Runtimes : state[r] = "live" => read[r] = 0
    /\ OnTime /\ ~silent => \A r \in Runtimes : state[r] = "live" => Published(r)
    /\ pub' = [r \in Runtimes |->
          IF pub[r] = NoSnapshot THEN pub[r] ELSE Older(pub[r], Stale + 1)]
    /\ read' = [r \in Runtimes |-> IF state[r] = "live" THEN 1 ELSE 0]
    /\ joined' = [r \in Runtimes |->
          IF state[r] = "live" THEN Older(joined[r], 3) ELSE 0]
    /\ down' = [r \in Runtimes |->
          IF state[r] \in {"crashed", "stopping"} THEN Older(down[r], Stale + 2) ELSE 0]
    /\ UNCHANGED <<state, view, silent>>

\* The live runtimes have all published before, at any point of an interval.
GoSilent ==
    /\ Silence /\ ~silent
    /\ \A r \in Runtimes : state[r] = "live" => pub[r] # NoSnapshot
    /\ silent' = TRUE
    /\ UNCHANGED <<state, pub, read, joined, down, view>>

Next ==
    \/ Tick \/ GoSilent
    \/ \E r \in Runtimes :
          \/ Start(r) \/ Publish(r) \/ Refresh(r)
          \/ Leave(r, "crashed") \/ Leave(r, "stopping")

Live == {r \in Runtimes : state[r] = "live"}
Settled == {r \in Live : joined[r] > 2}
Counts(r) == IF view[r] = {} THEN 1 ELSE Cardinality(view[r])
Total(set) ==
    LET taking(n) == (Whole \div n) * Cardinality({r \in set : Counts(r) = n})
    IN taking(1) + taking(2) + taking(3)

\* Only runtimes that joined within the last snapshot and refresh interval
\* take the fleet above its limit.
SettledWithinLimit == Total(Settled) <= Whole
\* A runtime that has left stops holding back a share, while the others can
\* publish.
LeaverForgotten ==
    silent \/ \A r \in Live, s \in Runtimes :
        /\ state[s] = "stopping" /\ down[s] > 1 => s \notin view[r]
        /\ state[s] = "crashed" /\ down[s] > Stale + 1 => s \notin view[r]
\* A runtime never takes the whole limit because it counts nobody.
CountsSelf == \A r \in Live : r \in view[r]
Spec == Init /\ [][Next]_vars
====
