---- MODULE AwaUniqueClaimLifetime ----
EXTENDS Integers, FiniteSets, TLC

\* How long one unique key stays claimed (ADR-057): the jobs that ask for it,
\* the queue slots they finish in, queue prune, and the sweep for claims that
\* have lost their job.
\*
\* claim   the key's row in job_unique_claims: 0 without one, a job id, Leaked
\*         for a job that an older release pruned, or Held for a period
\* at      the slot of each job's row, or None
\* state   "new", "live", "done", "failed" or "gone" for each job
\* over    whether the period in the key has ended
\* sweep   what a sweep's snapshot saw: the claim, and in which slot each job
\*         was. TRUNCATE empties a slot for older snapshots too, so a prune
\*         takes its jobs out of the snapshot, and the snapshot does not find
\*         the failed ones that the prune carried forward.
\*
\* keeps and period are the job's options: whether its unique states include
\* "completed", and whether it was inserted with unique_for_period.
\*
\* ReleaseAtPrune  prune deletes the claims of the jobs it removes
\* HoldPeriod      prune keeps such a claim until its period ends
\* MatchOwner      prune and the sweep delete a claim only if it still names
\*                 the job they saw
\* TableLock       the sweep locks the job tables before its snapshot, so no
\*                 prune commits while it runs
\* All four are TRUE in production.
CONSTANTS ReleaseAtPrune, HoldPeriod, MatchOwner, TableLock

VARIABLES claim, at, state, cur, over, sweep, keeps, period
vars == <<claim, at, state, cur, over, sweep, keeps, period>>

Jobs == 1..3
Slots == {0, 1}
None == 2
Held == -1
Leaked == 99
\* The maintenance leader and the awa storage release-unique-claims command.
Sweepers == {"leader", "command"}
NoSweep == [saw |-> 0, at |-> [j \in Jobs |-> None]]

Init ==
    /\ claim \in {0, Leaked}
    /\ at = [j \in Jobs |-> None]
    /\ state = [j \in Jobs |-> "new"]
    /\ cur = 0 /\ over = FALSE
    /\ sweep = [w \in Sweepers |-> NoSweep]
    /\ keeps \in BOOLEAN /\ period \in BOOLEAN

\* The window is part of the key, so nothing asks for it once it has ended.
\* An insert that finds the key claimed is refused and changes nothing.
Enqueue(j) ==
    /\ state[j] = "new" /\ claim = 0
    /\ \A i \in Jobs : i < j => state[i] # "new"
    /\ ~(period /\ over)
    /\ claim' = j
    /\ state' = [state EXCEPT ![j] = "live"]
    /\ at' = [at EXCEPT ![j] = cur]
    /\ UNCHANGED <<cur, over, sweep, keeps, period>>

Finish(j, result) ==
    /\ state[j] = "live"
    /\ state' = [state EXCEPT ![j] = result]
    /\ claim' = IF result = "done" /\ ~keeps /\ claim = j THEN 0 ELSE claim
    /\ UNCHANGED <<at, cur, over, sweep, keeps, period>>

Retry(j) ==
    /\ state[j] = "failed" /\ claim = j
    /\ state' = [state EXCEPT ![j] = "live"]
    /\ at' = [at EXCEPT ![j] = cur]
    /\ UNCHANGED <<claim, cur, over, sweep, keeps, period>>

Rotate ==
    /\ \A j \in Jobs : at[j] # 1 - cur
    /\ \E j \in Jobs : at[j] = cur
    /\ cur' = 1 - cur
    /\ UNCHANGED <<claim, at, state, over, sweep, keeps, period>>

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
    /\ UNCHANGED <<cur, over, keeps, period>>

SweepLook(w) ==
    /\ sweep[w].saw = 0 /\ claim # 0
    /\ sweep' = [sweep EXCEPT ![w] = [saw |-> claim, at |-> at]]
    /\ UNCHANGED <<claim, at, state, cur, over, keeps, period>>

SweepDelete(w) ==
    /\ sweep[w].saw # 0
    /\ LET saw == sweep[w].saw
           stale == CASE saw = Held -> over
                      [] saw = Leaked -> TRUE
                      [] OTHER -> sweep[w].at[saw] = None
       IN claim' = IF stale /\ (claim = saw \/ ~MatchOwner) THEN 0 ELSE claim
    /\ sweep' = [sweep EXCEPT ![w] = NoSweep]
    /\ UNCHANGED <<at, state, cur, over, keeps, period>>

PeriodEnds ==
    /\ period /\ ~over /\ over' = TRUE
    /\ UNCHANGED <<claim, at, state, cur, sweep, keeps, period>>

Next ==
    \/ Rotate \/ PeriodEnds
    \/ \E s \in Slots : Prune(s)
    \/ \E w \in Sweepers : SweepLook(w) \/ SweepDelete(w)
    \/ \E j \in Jobs :
          \/ Enqueue(j) \/ Retry(j)
          \/ Finish(j, "done") \/ Finish(j, "failed")

\* A retained job in one of its unique states owns the key, so no two jobs
\* can share it.
RetainedOwnsKey ==
    \A j \in Jobs :
        state[j] \in {"live", "failed"} \/ (state[j] = "done" /\ keeps)
        => claim = j
\* One job per period, even if prune removes that job first.
OncePerPeriod ==
    period /\ keeps => Cardinality({j \in Jobs : state[j] # "new"}) <= 1
\* A pruned job does not go on refusing duplicates.
NoStrandedKey == claim \in Jobs => state[claim] # "gone"
Spec == Init /\ [][Next]_vars
====
