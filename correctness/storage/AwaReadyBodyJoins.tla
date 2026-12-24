---- MODULE AwaReadyBodyJoins ----
EXTENDS Naturals, FiniteSets, TLC

\* How a lease and a terminal row find the ready row that holds their job's
\* body (#969). The other storage models refer to a ready row by one key. Here
\* the rows carry the columns that the SQL joins compare.
\*
\* All rows share one ring slot, generation, queue and enqueue shard. A lane is
\* one priority with its own sequence, so two lanes reuse a lane_seq, and a job
\* moved between lanes can land on the lane_seq it left.
\*
\* bodies   ready_entries, append-only: job, lane, seq, run_lease
\* tombs    ready_tombstones: job, lane, seq
\* lease    the running attempt. Its prio is the priority the job was claimed
\*          at, which priority aging makes better than the lane's.
\* done     the terminal row. Its prio is the lane's, or the claimed priority
\*          where an older writer stored it.
\* owner    not in the database: the body the lease or terminal row belongs to
\*
\* LeaseBy      "attempt"  a lease matches a body on job_id and run_lease
\*                         (production)
\*              "priority" it matches on the priority instead (#969)
\*              "seq"      it matches on neither
\* SkipTombs    a lease's join leaves tombstoned bodies out (production: TRUE)
\* DoneBy       "live"     a terminal row prefers the body its attempt ran from,
\*                         and then the body in its own lane (production)
\*              "priority" it only looks in its own lane
\* OldWriter    terminal rows may hold the claimed priority (production: TRUE)
CONSTANTS Jobs, MaxSeq, MaxRuns, LeaseBy, SkipTombs, DoneBy, OldWriter

VARIABLES bodies, tombs, next, st, lease, done, owner
vars == <<bodies, tombs, next, st, lease, done, owner>>

\* A lower number is a better priority.
Lanes == {1, 2}
None == [seq |-> 0]

Body(j, l, s, r) == [job |-> j, lane |-> l, seq |-> s, rl |-> r]
Tomb(b) == [job |-> b.job, lane |-> b.lane, seq |-> b.seq]
Live(b) == Tomb(b) \notin tombs

Init ==
    /\ st = [j \in Jobs |-> "available"]
    /\ \E f \in [Jobs -> Lanes] :
         \* Jobs are numbered in enqueue order.
         LET seqOf(j) == Cardinality({k \in Jobs : k <= j /\ f[k] = f[j]})
         IN /\ owner = [j \in Jobs |-> Body(j, f[j], seqOf(j), 0)]
            /\ bodies = {Body(j, f[j], seqOf(j), 0) : j \in Jobs}
            /\ next = [l \in Lanes |-> 1 + Cardinality({j \in Jobs : f[j] = l})]
    /\ tombs = {}
    /\ lease = [j \in Jobs |-> None]
    /\ done = [j \in Jobs |-> None]

Append(j, l, r) ==
    /\ next[l] <= MaxSeq
    /\ bodies' = bodies \cup {Body(j, l, next[l], r)}
    /\ owner' = [owner EXCEPT ![j] = Body(j, l, next[l], r)]
    /\ next' = [next EXCEPT ![l] = @ + 1]

\* An operator changes the priority of an available job.
Move(j) ==
    /\ st[j] = "available"
    /\ tombs' = tombs \cup {Tomb(owner[j])}
    /\ Append(j, 3 - owner[j].lane, owner[j].rl)
    /\ UNCHANGED <<st, lease, done>>

Claim(j) ==
    /\ st[j] = "available" /\ owner[j].rl < MaxRuns
    /\ \E p \in 1..owner[j].lane :
         lease' = [lease EXCEPT ![j] =
             [prio |-> p, seq |-> owner[j].seq, rl |-> owner[j].rl + 1]]
    /\ st' = [st EXCEPT ![j] = "running"]
    /\ UNCHANGED <<bodies, tombs, next, done, owner>>

\* What the join of a job's lease returns.
LeaseRows(j) ==
    {b \in bodies :
        /\ b.seq = lease[j].seq
        /\ LeaseBy = "attempt" => b.job = j /\ b.rl + 1 = lease[j].rl
        /\ LeaseBy = "priority" => b.lane = lease[j].prio
        /\ SkipTombs => Live(b)}

\* What the lateral join of a terminal row returns: the best-ranked candidates.
DoneRows(j) ==
    LET ran(b) == b.rl + 1 = done[j].rl /\ Live(b)
        own(b) == b.rl = done[j].rl /\ b.lane = done[j].prio
        cand == {b \in bodies : /\ b.job = j /\ b.seq = done[j].seq
                                /\ b.rl = done[j].rl \/ b.rl + 1 = done[j].rl}
        lane == {b \in cand : b.lane = done[j].prio}
        body == {b \in cand : ran(b)}
        same == {b \in cand : own(b)}
    IN IF DoneBy = "own" /\ same # {} THEN same
       ELSE IF DoneBy # "priority" /\ body # {} THEN body
       ELSE lane

\* The attempt completes, fails for good or is cancelled.
End(j) ==
    /\ st[j] = "running"
    /\ \E p \in {owner[j].lane} \cup (IF OldWriter THEN {lease[j].prio} ELSE {}) :
         done' = [done EXCEPT ![j] = [prio |-> p, seq |-> lease[j].seq, rl |-> lease[j].rl]]
    /\ lease' = [lease EXCEPT ![j] = None]
    /\ st' = [st EXCEPT ![j] = "terminal"]
    /\ UNCHANGED <<bodies, tombs, next, owner>>

\* A failed or rescued attempt runs again from a new body.
Again(j) ==
    /\ st[j] = "running"
    /\ Append(j, owner[j].lane, lease[j].rl)
    /\ lease' = [lease EXCEPT ![j] = None]
    /\ st' = [st EXCEPT ![j] = "available"]
    /\ UNCHANGED <<tombs, done>>

\* An available job is cancelled: its terminal row keeps the run_lease.
CancelAvailable(j) ==
    /\ st[j] = "available"
    /\ tombs' = tombs \cup {Tomb(owner[j])}
    /\ done' = [done EXCEPT ![j] =
         [prio |-> owner[j].lane, seq |-> owner[j].seq, rl |-> owner[j].rl]]
    /\ st' = [st EXCEPT ![j] = "terminal"]
    /\ UNCHANGED <<bodies, next, lease, owner>>

\* An operator retries a terminal job. Its earlier bodies get tombstones.
Retry(j) ==
    /\ st[j] = "terminal"
    /\ tombs' = tombs \cup {Tomb(b) : b \in {c \in bodies : c.job = j}}
    /\ Append(j, owner[j].lane, done[j].rl)
    /\ done' = [done EXCEPT ![j] = None]
    /\ st' = [st EXCEPT ![j] = "available"]
    /\ UNCHANGED lease

Next == \E j \in Jobs : \/ Move(j) \/ Claim(j) \/ End(j) \/ Again(j)
                        \/ CancelAvailable(j) \/ Retry(j)

Spec == Init /\ [][Next]_vars

\* A running job is found once, with its own body.
LeaseFindsItsBody == \A j \in Jobs : st[j] = "running" => LeaseRows(j) = {owner[j]}

\* So is a finished one.
DoneFindsItsBody == \A j \in Jobs : st[j] = "terminal" => DoneRows(j) = {owner[j]}

\* An available job has one body without a tombstone at its run_lease.
AvailableOnce == \A j \in Jobs : st[j] = "available" =>
    {b \in bodies : b.job = j /\ b.rl = owner[j].rl /\ Live(b)} = {owner[j]}
====
