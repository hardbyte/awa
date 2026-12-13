---- MODULE AwaClaimRuns ----
EXTENDS Naturals, FiniteSets, TLC

\* Atomic publication in one snapshot. Labels are (slot, generation)
\* pairs. Each position is its own segment. Exact cached ends simply
\* short-circuit the existence probe checked here.
CONSTANTS InferEnd, BoundProbe, SkipBusy
VARIABLES lane, next, starts
vars == <<lane, next, starts>>
Labels == {"A", "B", "C"}
Positions == 1..4
Open == 6
Min(S) == CHOOSE p \in S : \A q \in S : p <= q
Max(S) == CHOOSE p \in S : \A q \in S : p >= q
Rows == {p \in Positions : lane[p] \in Labels}

Init ==
    /\ lane = [p \in Positions |-> "empty"]
    /\ next = 1
    /\ starts = {}

Append(label) ==
    /\ next \in Positions
    /\ next' = next + 1
    /\ lane' = [lane EXCEPT ![next] = label]
    /\ IF label = "aborted" THEN UNCHANGED starts
       ELSE IF Rows = {} \/ lane[Max(Rows)] # label
            THEN starts' = starts \cup {next}
            ELSE starts' \in {starts, starts \cup {next}}  \* split late writer

\* Probe at most the predecessor and successor. A later run of the
\* same target must never satisfy the predecessor probe across a gap.
SamePrefix ==
    \A cursor \in Positions, conflict \in BOOLEAN :
        LET pending == {p \in Rows : p >= cursor}
            before == Max({p \in starts : p <= cursor} \cup {0})
            after == Min({p \in starts : p > cursor} \cup {Open})
            matched == before # 0 /\
                (InferEnd \/ \E p \in pending : lane[p] = lane[before] /\ (~BoundProbe \/ p < after))
            busy == conflict /\ before # 0 /\ before < cursor
            pick == IF busy THEN (IF SkipBusy THEN after ELSE Open)
                    ELSE IF matched THEN before ELSE after
        IN pending # {} /\ ~(busy /\ pick = Open) =>
           /\ pick \in starts
           /\ LET other == {p \in pending : lane[p] # lane[Min(pending)]}
                  bound == Min({p \in starts : p >= cursor /\ lane[p] # lane[pick]} \cup {Open})
                  expected == {p \in pending : p < Min(other \cup {Open})}
                  actual == {p \in pending : lane[p] = lane[pick] /\ p < bound}
              IN actual = expected

Next == \E label \in Labels \cup {"aborted"} : Append(label)
Spec == Init /\ [][Next]_vars
====
