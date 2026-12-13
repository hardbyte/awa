---- MODULE AwaClaimRuns ----
EXTENDS Naturals, FiniteSets, TLC

\* Lane positions resolve in order. Each label denotes a (slot, generation).
\* A single snapshot contains both the segments and the run directory.
CONSTANT ExactEnd
VARIABLES lane, next, runs
vars == <<lane, next, runs>>
Labels == {"A", "B", "C"}
Positions == 1..4
Open == 6
Min(S) == CHOOSE p \in S : \A q \in S : p <= q
Max(S) == CHOOSE p \in S : \A q \in S : p >= q
Rows == {p \in Positions : lane[p] \in Labels}

Init ==
    /\ lane = [p \in Positions |-> "empty"]
    /\ next = 1
    /\ runs = {}

Append(label) ==
    /\ next \in Positions
    /\ next' = next + 1
    /\ lane' = [lane EXCEPT ![next] = label]
    /\ IF label = "aborted" \/ (Rows # {} /\ lane[Max(Rows)] = label)
       THEN UNCHANGED runs
       ELSE LET stop == IF ExactEnd /\ Rows # {} THEN Max(Rows) + 1 ELSE next
                closed == {IF r.stop = Open THEN [r EXCEPT !.stop = stop] ELSE r : r \in runs}
            IN runs' = closed \cup {[first |-> next, stop |-> Open, target |-> label]}

\* For every cursor with visible work, compare a run-directed child read
\* with the exact prefix of the lane before its first different label.
SamePrefix ==
    \A cursor \in Positions :
        LET pending == {p \in Rows : p >= cursor}
            eligible == {r \in runs : r.stop > cursor}
        IN pending # {} =>
           LET first == CHOOSE r \in eligible : \A s \in eligible : r.stop <= s.stop
               other == {p \in pending : lane[p] # lane[Min(pending)]}
               bound == Min({r.first : r \in {s \in eligible : s.target # first.target}} \cup {Open})
               expected == {p \in pending : p < Min(other \cup {Open})}
               actual == {p \in pending : lane[p] = first.target /\ p < bound}
           IN actual = expected

Next == \E label \in Labels \cup {"aborted"} : Append(label)
Spec == Init /\ [][Next]_vars
====
