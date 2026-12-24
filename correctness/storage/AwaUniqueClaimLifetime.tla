---- MODULE AwaUniqueClaimLifetime ----
EXTENDS Integers, FiniteSets, TLC

\* How long one unique key stays claimed (ADR-057): the jobs that ask for it,
\* the queue slots they finish in, queue prune, and the sweep for claims that
\* have lost their job.
\*
\* claim   the key's row in job_unique_claims: 0 without one, a job id, Leaked
\*         for a job that an older release pruned, or Held for a period
\* at      the slot of each job's row, Dlq, or None
\* state   "new", "live", "done", "failed", "gone" or "purged" for each job
\* over    whether the period in the key has ended
\* sweep   what a sweep's snapshot saw: the claim, and in which slot each job
\*         was. TRUNCATE empties a slot for older snapshots too, so a prune
\*         takes its jobs out of the snapshot, and the snapshot does not find
\*         the failed ones that the prune carried forward.
\*
\* keeps, fails and period are the job's options: whether its unique states
\* include "completed" and "failed", and whether it was inserted with
\* unique_for_period.
\*
\* ReleaseAtPrune  prune deletes the claims of the jobs it removes
\* HoldPeriod      prune keeps such a claim until its period ends
\* MatchOwner      prune and the sweep delete a claim only if it still names
\*                 the job they saw
\* TableLock       the sweep locks the job tables before its snapshot, so no
\*                 prune commits while it runs
\* RetryClaims     a retry whose key another job holds is refused, and leaves
\*                 the job where it was
\* All five are TRUE in production.
\*
\* Sweepers  the maintenance leader and the awa storage release-unique-claims
\*           command
CONSTANTS ReleaseAtPrune, HoldPeriod, MatchOwner, TableLock, RetryClaims,
          JobCount, Sweepers

VARIABLES claim, at, state, cur, over, sweep, keeps, fails, period
vars == <<claim, at, state, cur, over, sweep, keeps, fails, period>>

Jobs == 1..JobCount
Slots == {0, 1}
None == 2
Dlq == 3
Held == -1
Leaked == 99
NoSweep == [saw |-> 0, at |-> [j \in Jobs |-> None]]

Init ==
    /\ claim \in {0, Leaked}
    /\ at = [j \in Jobs |-> None]
    /\ state = [j \in Jobs |-> "new"]
    /\ cur = 0 /\ over = FALSE
    /\ sweep = [w \in Sweepers |-> NoSweep]
    /\ keeps \in BOOLEAN /\ fails \in BOOLEAN /\ period \in BOOLEAN

\* The window is part of the key, so nothing asks for it once it has ended.
\* An insert that finds the key claimed is refused and changes nothing.
Enqueue(j) ==
    /\ state[j] = "new" /\ claim = 0
    /\ \A i \in Jobs : i < j => state[i] # "new"
    /\ ~(period /\ over)
    /\ claim' = j
    /\ state' = [state EXCEPT ![j] = "live"]
    /\ at' = [at EXCEPT ![j] = cur]
    /\ UNCHANGED <<cur, over, sweep, keeps, fails, period>>

Finish(j, result) ==
    /\ state[j] = "live"
    /\ state' = [state EXCEPT ![j] = result]
    /\ claim' = IF ~(IF result = "done" THEN keeps ELSE fails) /\ claim = j
                THEN 0 ELSE claim
    /\ UNCHANGED <<at, cur, over, sweep, keeps, fails, period>>

MoveToDlq(j) ==
    /\ state[j] = "failed" /\ at[j] \in Slots
    /\ at' = [at EXCEPT ![j] = Dlq]
    /\ UNCHANGED <<claim, state, cur, over, sweep, keeps, fails, period>>

\* DLQ retention, or an operator. This frees the key even inside a period.
PurgeDlq(j) ==
    /\ at[j] = Dlq
    /\ at' = [at EXCEPT ![j] = None]
    /\ state' = [state EXCEPT ![j] = "purged"]
    /\ claim' = IF claim = j THEN 0 ELSE claim
    /\ UNCHANGED <<cur, over, sweep, keeps, fails, period>>

\* From its slot or from the DLQ. Another job may have taken a key that this
\* one gave up when it failed.
Retry(j) ==
    /\ state[j] = "failed"
    /\ RetryClaims => claim \in {0, j}
    /\ claim' = IF claim = 0 THEN j ELSE claim
    /\ state' = [state EXCEPT ![j] = "live"]
    /\ at' = [at EXCEPT ![j] = cur]
    /\ UNCHANGED <<cur, over, sweep, keeps, fails, period>>

Rotate ==
    /\ \A j \in Jobs : at[j] # 1 - cur
    /\ \E j \in Jobs : at[j] = cur
    /\ cur' = 1 - cur
    /\ UNCHANGED <<claim, at, state, over, sweep, keeps, fails, period>>

\* Failed jobs move to the open slot, or go with the rest once their retention
\* is over.
Prune(s) ==
    /\ s # cur
    /\ TableLock => \A w \in Sweepers : sweep[w].saw = 0
    /\ \E j \in Jobs : at[j] = s
    /\ \A j \in Jobs : at[j] = s => state[j] # "live"
    /\ \E carry \in {TRUE, FALSE} :
       LET stays(j) == at[j] = s /\ state[j] = "failed" /\ carry
           goes == {j \in Jobs : at[j] = s /\ ~stays(j)}
           owns == IF MatchOwner THEN claim \in goes
                   ELSE goes # {} /\ claim # 0
       IN
       /\ at' = [j \in Jobs |-> IF stays(j) THEN cur
                                ELSE IF j \in goes THEN None ELSE at[j]]
       /\ state' = [j \in Jobs |-> IF j \in goes THEN "gone" ELSE state[j]]
       /\ claim' = IF ~ReleaseAtPrune \/ ~owns THEN claim
                   ELSE IF HoldPeriod /\ period /\ ~over THEN Held ELSE 0
    /\ sweep' = [w \in Sweepers |->
          [sweep[w] EXCEPT !.at = [j \in Jobs |->
              IF sweep[w].at[j] = s THEN None ELSE sweep[w].at[j]]]]
    /\ UNCHANGED <<cur, over, keeps, fails, period>>

SweepLook(w) ==
    /\ sweep[w].saw = 0 /\ claim # 0
    /\ sweep' = [sweep EXCEPT ![w] = [saw |-> claim, at |-> at]]
    /\ UNCHANGED <<claim, at, state, cur, over, keeps, fails, period>>

SweepDelete(w) ==
    /\ sweep[w].saw # 0
    /\ LET saw == sweep[w].saw
           stale == CASE saw = Held -> over
                      [] saw = Leaked -> TRUE
                      [] OTHER -> sweep[w].at[saw] = None
       IN claim' = IF stale /\ (claim = saw \/ ~MatchOwner) THEN 0 ELSE claim
    /\ sweep' = [sweep EXCEPT ![w] = NoSweep]
    /\ UNCHANGED <<at, state, cur, over, keeps, fails, period>>

PeriodEnds ==
    /\ period /\ ~over /\ over' = TRUE
    /\ UNCHANGED <<claim, at, state, cur, sweep, keeps, fails, period>>

Next ==
    \/ Rotate \/ PeriodEnds
    \/ \E s \in Slots : Prune(s)
    \/ \E w \in Sweepers : SweepLook(w) \/ SweepDelete(w)
    \/ \E j \in Jobs :
          \/ Enqueue(j) \/ Retry(j) \/ MoveToDlq(j) \/ PurgeDlq(j)
          \/ Finish(j, "done") \/ Finish(j, "failed")

\* A retained job in one of its unique states owns the key, so no two jobs
\* can share it.
RetainedOwnsKey ==
    \A j \in Jobs :
        \/ state[j] = "live"
        \/ state[j] = "done" /\ keeps
        \/ state[j] = "failed" /\ fails
        => claim = j
\* One job per period, even if prune removes that job first, unless it failed
\* and was purged from the DLQ.
OncePerPeriod ==
    period /\ keeps /\ fails /\ (\A j \in Jobs : state[j] # "purged")
    => Cardinality({j \in Jobs : state[j] # "new"}) <= 1
\* A pruned job does not go on refusing duplicates.
NoStrandedKey == claim \in Jobs => state[claim] \notin {"gone", "purged"}
Spec == Init /\ [][Next]_vars
====
