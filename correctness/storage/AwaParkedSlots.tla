---- MODULE AwaParkedSlots ----
EXTENDS Naturals, FiniteSets, TLC

\* A ready lane whose unclaimed rows maintenance moves out of the queue ring
\* into parked slots (ADR-058, #779). It covers the mover obligations that
\* AwaClaimTargetBound leaves out: a claim's evidence is committed before the
\* cursor passes it, and a cancel finds a row before it tombstones it.
\* AwaClaimTargetBound covers the statements inside a claim, so a claim is one
\* step here.
\*
\* Slots R1 and R2 are ring slots, R1 the oldest. P1 and P2 are the parked
\* slots; `active` takes moved rows and the other one is being emptied.
\*
\* status[p]: "free"      not enqueued yet
\*            "ready"     unclaimed row
\*            "ran"       claimed row
\*            "cancelled" tombstoned row
\*            "gone"      claimed or cancelled row removed with its slot
\*            "lost"      unclaimed row removed with its slot
\* evidence[p]: the slot that a committed claim of p is recorded in while its
\*              slot exists, else "none".
\*
\* CheckEvidence  a move gives up while evidence at or past the cursor names a
\*                row it would move (production: TRUE).
\* LockSource     a move excludes a cancel that has found its row in the
\*                source slot (production: TRUE).
\* CheckCursor    a running attempt's row is moved only once the cursor has
\*                passed it (production: TRUE).
CONSTANTS CheckEvidence, LockSource, CheckCursor, Limit

VARIABLES status, where, evidence, runs, cursor, next, active, cancel, reported
vars == <<status, where, evidence, runs, cursor, next, active, cancel, reported>>

N == 4
Positions == 1..N
Ring == {"R1", "R2"}
Parked == {"P1", "P2"}
Slots == Ring \cup Parked
Min(S) == CHOOSE x \in S : \A y \in S : x <= y
Max(S) == CHOOSE x \in S : \A y \in S : x >= y
Lowest(S, n) == {p \in S : Cardinality({q \in S : q < p}) < n}
Standby == CHOOSE s \in Parked : s # active

Present(p) == status[p] \in {"ready", "ran", "cancelled"}
Past(c) == {p \in Positions : p >= c /\ Present(p)}
Held(s) == {p \in Positions : Present(p) /\ where[p] = s}
Fold(c, s) == LET E == {p \in Positions : p >= c /\ evidence[p] = s}
              IN IF E = {} THEN c ELSE Max(E) + 1

Init == /\ status = [p \in Positions |-> "free"]
        /\ where = [p \in Positions |-> "R1"]
        /\ evidence = [p \in Positions |-> "none"]
        /\ runs = [p \in Positions |-> 0]
        /\ cursor = 1 /\ next = 1 /\ active = "P1"
        /\ cancel = [row |-> 0, slot |-> "R1"]
        /\ reported = [p \in Positions |-> FALSE]

Enqueue(s) ==
    /\ next <= N /\ s \in Ring
    /\ s = "R2" \/ \A p \in 1..(next - 1) : where[p] # "R2"
    /\ status' = [status EXCEPT ![next] = "ready"]
    /\ where' = [where EXCEPT ![next] = s]
    /\ next' = next + 1
    /\ UNCHANGED <<evidence, runs, cursor, active, cancel, reported>>

\* Folds the evidence of the slot at the cursor, then takes up to Limit rows
\* of the next slot below the first segment of another. The cursor does not
\* pass them yet. Claims and cancels exclude each other, as before this change.
Claim ==
    /\ cancel.row = 0 /\ Past(cursor) # {}
    /\ LET c == Fold(cursor, where[Min(Past(cursor))])
       IN /\ cursor' = c
          /\ IF Past(c) = {}
             THEN UNCHANGED <<status, evidence, runs>>
             ELSE LET t == where[Min(Past(c))]
                      other == {p \in Past(c) : where[p] # t}
                      bound == IF other = {} THEN N + 1 ELSE Min(other)
                      taken == Lowest({p \in Past(c) : p < bound /\ status[p] = "ready"}, Limit)
                  IN /\ status' = [p \in Positions |->
                                      IF p \in taken THEN "ran" ELSE status[p]]
                     /\ evidence' = [p \in Positions |->
                                      IF p \in taken THEN t ELSE evidence[p]]
                     /\ runs' = [p \in Positions |->
                                      IF p \in taken THEN runs[p] + 1 ELSE runs[p]]
    /\ UNCHANGED <<where, next, active, cancel, reported>>

\* The advance after a claim commits, and the leader's over spent head rows.
Advance ==
    /\ \E s \in Slots : /\ Past(cursor) # {} /\ s = where[Min(Past(cursor))]
                        /\ Fold(cursor, s) > cursor
                        /\ cursor' = Fold(cursor, s)
    /\ UNCHANGED <<status, where, evidence, runs, next, active, cancel, reported>>
SkipTombstone ==
    /\ Past(cursor) # {} /\ status[Min(Past(cursor))] = "cancelled"
    /\ cursor' = Min(Past(cursor)) + 1
    /\ UNCHANGED <<status, where, evidence, runs, next, active, cancel, reported>>

FindCancel(p) ==
    /\ cancel.row = 0 /\ status[p] = "ready"
    /\ cancel' = [row |-> p, slot |-> where[p]]
    /\ UNCHANGED <<status, where, evidence, runs, cursor, next, active, reported>>
WriteCancel ==
    /\ cancel.row # 0
    /\ reported' = [reported EXCEPT ![cancel.row] = TRUE]
    /\ status' = IF where[cancel.row] = cancel.slot
                 THEN [status EXCEPT ![cancel.row] = "cancelled"] ELSE status
    /\ cancel' = [row |-> 0, slot |-> "R1"]
    /\ UNCHANGED <<where, evidence, runs, cursor, next, active>>

\* One batch: the rows of s from the cursor up to some position. A tombstoned
\* row is dropped, an unclaimed one keeps its position in the active slot. The
\* mover cannot tell a claimed row from an unclaimed one except by evidence,
\* which stays behind.
Move(s) ==
    /\ s \in {"R1", Standby}
    /\ LockSource => cancel.row = 0 \/ cancel.slot # s
    /\ \E end \in cursor..N :
          LET moved == {p \in Held(s) : p >= cursor /\ p <= end}
          IN /\ moved # {}
             /\ CheckEvidence => \A p \in moved : evidence[p] = "none"
             /\ status' = [p \in Positions |->
                              IF p \notin moved THEN status[p]
                              ELSE IF status[p] = "cancelled" THEN "gone" ELSE "ready"]
             /\ where' = [p \in Positions |->
                              IF p \in moved /\ status[p] # "cancelled"
                              THEN active ELSE where[p]]
             /\ evidence' = [p \in Positions |->
                              IF p \in moved THEN "none" ELSE evidence[p]]
    /\ UNCHANGED <<runs, cursor, next, active, cancel, reported>>

\* A running attempt's row leaves its slot and its evidence stays there. At or
\* past the cursor the row then reads as unclaimed.
MoveAttempt(p) ==
    /\ status[p] = "ran" /\ where[p] \in {"R1", Standby}
    /\ CheckCursor => p < cursor
    /\ where' = [where EXCEPT ![p] = active]
    /\ status' = [status EXCEPT ![p] = IF p < cursor THEN "ran" ELSE "ready"]
    /\ UNCHANGED <<evidence, runs, cursor, next, active, cancel, reported>>

Switch ==
    /\ Held(Standby) = {} /\ Held(active) # {}
    /\ active' = Standby
    /\ UNCHANGED <<status, where, evidence, runs, cursor, next, cancel, reported>>

Prune(s) ==
    /\ s \in {"R1"} \cup Parked
    /\ Held(s) # {} /\ \A p \in Held(s) : p < cursor
    /\ cancel.row = 0 \/ cancel.slot # s
    /\ status' = [p \in Positions |->
                     IF p \notin Held(s) THEN status[p]
                     ELSE IF status[p] = "ready" THEN "lost" ELSE "gone"]
    /\ evidence' = [p \in Positions |-> IF evidence[p] = s THEN "none" ELSE evidence[p]]
    /\ UNCHANGED <<where, runs, cursor, next, active, cancel, reported>>

Next == \/ \E s \in Slots : Enqueue(s) \/ Move(s) \/ Prune(s)
        \/ \E p \in Positions : FindCancel(p) \/ MoveAttempt(p)
        \/ WriteCancel \/ Claim \/ Advance \/ SkipTombstone \/ Switch

NoSkippedRow == \A p \in Positions : status[p] = "ready" => cursor <= p
NoLostRow == \A p \in Positions : status[p] # "lost"
RunOnce == \A p \in Positions : runs[p] <= 1
\* A job reported cancelled never runs.
CancelHolds == \A p \in Positions : reported[p] => runs[p] = 0
TypeOK == /\ status \in [Positions -> {"free", "ready", "ran", "cancelled", "gone", "lost"}]
          /\ where \in [Positions -> Slots]
          /\ evidence \in [Positions -> Slots \cup {"none"}]
          /\ cursor \in 1..(N + 1) /\ next \in 1..(N + 1) /\ active \in Parked
\* A full ring slot can always be freed, without a claim: when no cancel is in
\* flight, maintenance can move its rows, empty it or move the cursor.
MoverNotStuck ==
    (Held("R1") # {} /\ cancel.row = 0) =>
        ENABLED Move("R1") \/ ENABLED Prune("R1") \/ ENABLED Advance \/ ENABLED SkipTombstone
Spec == Init /\ [][Next]_vars
====
