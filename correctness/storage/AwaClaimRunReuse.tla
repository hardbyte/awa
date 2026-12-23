---- MODULE AwaClaimRunReuse ----
EXTENDS Naturals, FiniteSets, TLC

\* Truncation excludes inserts to that child. A writer can still take
\* its snapshot before truncation and insert after it, even with its
\* own transaction already open. A second slot shares the ID sequence.
CONSTANTS SnapshotEpoch, CacheId
Slots == {"A", "B"}
Ids == 1..4
VARIABLES last, retired, visibleRows, directory, writer, saved
vars == <<last, retired, visibleRows, directory, writer, saved>>
Records == [slot : Slots, id : Ids, stamp : 0..4]

Init ==
    /\ last = 1
    /\ retired = [s \in Slots |-> 0]
    /\ visibleRows = {1}
    /\ directory = {[slot |-> "A", id |-> 1, stamp |-> 1]}
    /\ writer = "idle" /\ saved = 0

Begin(s) ==
    /\ writer = "idle" /\ last < 4
    /\ writer' = s
    /\ saved' = IF CacheId THEN last + 1 ELSE retired[s] + 1
    /\ last' = IF CacheId THEN last + 1 ELSE last
    /\ UNCHANGED <<retired, visibleRows, directory>>

\* Allocation under the child lock and commit are atomic with respect
\* to retirement of the same child. Aborts leave holes in the sequence.
Finish(commit) ==
    /\ writer \in Slots /\ (CacheId \/ last < 4)
    /\ LET id == IF CacheId THEN saved ELSE last + 1
           stamp == IF SnapshotEpoch THEN saved ELSE id
           row == [slot |-> writer, id |-> id, stamp |-> stamp]
       IN /\ last' = IF CacheId THEN last ELSE id
          /\ directory' = IF commit THEN directory \cup {row} ELSE directory
          /\ visibleRows' = IF commit THEN visibleRows \cup {id} ELSE visibleRows
    /\ writer' = "idle" /\ saved' = 0
    /\ UNCHANGED retired

Retire(s) ==
    /\ retired[s] < last
    /\ retired' = [retired EXCEPT ![s] = IF SnapshotEpoch THEN @ + 1 ELSE last]
    /\ visibleRows' = visibleRows \ {r.id : r \in {x \in directory : x.slot = s}}
    /\ UNCHANGED <<last, directory, writer, saved>>

Sweep ==
    \E r \in directory :
        /\ r.stamp <= retired[r.slot]
        /\ directory' = directory \ {r}
        /\ UNCHANGED <<last, retired, visibleRows, writer, saved>>

ExactRoutes ==
    LET live == {r \in directory : r.stamp > retired[r.slot]}
    IN /\ directory \subseteq Records
       /\ {r.id : r \in live} = visibleRows

Next == (\E s \in Slots : Begin(s) \/ Retire(s)) \/ (\E commit \in BOOLEAN : Finish(commit)) \/ Sweep
Spec == Init /\ [][Next]_vars
====
