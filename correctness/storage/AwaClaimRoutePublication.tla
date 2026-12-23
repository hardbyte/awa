---- MODULE AwaClaimRoutePublication ----
EXTENDS Naturals, TLC

\* AwaClaimTargetBound checks changes between statements. Here a single
\* batch read sees one snapshot, but its route index may lag the rows.
\* One lane, one row per segment, three positions, either slot at commit.
\* next is the first unresolved reservation. A rollback leaves a hole.
\* published is the first position whose outcome is absent from the index.
CONSTANTS Atomic, Fence
VARIABLES lane, next, published, cursor, claimed
vars == <<lane, next, published, cursor, claimed>>

Positions == 1..3
Slots == {"A", "B"}
Min(S) == CHOOSE p \in S : \A q \in S : p <= q
Max(S) == CHOOSE p \in S : \A q \in S : p >= q
Rows == {p \in Positions : lane[p] \in Slots /\ p >= cursor}
Routes == {p \in Rows : p < published}

Init ==
    /\ lane = [p \in Positions |-> "empty"]
    /\ next = 1 /\ published = 1 /\ cursor = 1 /\ claimed = {}

Finish(outcome) ==
    /\ next \in Positions
    /\ lane' = [lane EXCEPT ![next] = outcome]
    /\ next' = next + 1
    /\ published' = IF Atomic THEN next + 1 ELSE published
    /\ UNCHANGED <<cursor, claimed>>

Publish ==
    /\ published < next
    /\ published' = published + 1
    /\ UNCHANGED <<lane, next, cursor, claimed>>

\* The target child can contain newer rows than its last published route.
Claim ==
    /\ Routes # {}
    /\ LET slot == lane[Min(Routes)]
           other == {p \in Routes : lane[p] # slot}
           limit == IF Fence THEN published ELSE next
           stop == IF other = {} THEN limit ELSE Min(other)
           batch == {p \in Rows : lane[p] = slot /\ p < stop}
       IN /\ claimed' = claimed \cup batch
          /\ cursor' = Max(batch) + 1
    /\ UNCHANGED <<lane, next, published>>

Next == (\E outcome \in Slots \cup {"aborted"} : Finish(outcome)) \/ Publish \/ Claim
NoSkippedRow == \A p \in Positions : (lane[p] \in Slots /\ p < cursor) => p \in claimed
Spec == Init /\ [][Next]_vars
====
