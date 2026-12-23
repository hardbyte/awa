---- MODULE AwaQueuePruneTiming ----
EXTENDS Integers, Sequences

\* Time in integer milliseconds. Each reader immediately renews its lock
\* after a fixed hold. A queued exclusive request prevents new acquisitions.
CONSTANTS Holds, AllPhases, Requests, Calls, BetweenCalls
VARIABLES hold, remaining, attempt, retired
vars == <<hold, remaining, attempt, retired>>

CheckedHolds == 1..563
Waits == IF Requests = 6 THEN <<10, 20, 40, 80, 160, 320>>
                         ELSE <<10, 20, 40, 80, 160, 310, 310, 310>>
Gaps == <<10, 10, 10, 20, 40, 310, 450>>
Budget == Requests * Calls

\* The image of any subset of phases is a subset of the image of 1..hold.
\* Checking the full set covers every initial phase mix with a common hold.
\* For concrete witnesses use four staggered readers as in the SQL test.
Init ==
    /\ hold \in Holds
    /\ IF AllPhases THEN remaining = 1..hold
       ELSE \E phase \in 0..(hold - 1) :
           remaining = {hold - ((phase - r * (hold \div 4)) % hold) : r \in 0..3}
    /\ attempt = 0
    /\ retired = FALSE

\* Readers that finish during the wait restart together at timeout.
\* During a gap readers renew independently, possibly more than once.
AfterTimeout(left, wait, gap) ==
    LET residual == IF left <= wait THEN 0 ELSE left - wait
    IN hold - ((gap - residual) % hold)

Request ==
    LET idx == 1 + (attempt % Requests)
        wait == Waits[idx]
        gap == IF idx = Requests THEN BetweenCalls ELSE Gaps[idx]
    IN /\ ~retired
       /\ attempt < Budget
       /\ UNCHANGED hold
       /\ attempt' = attempt + 1
       \* Deadline ties go to the timeout.
       /\ IF \A left \in remaining : left < wait
          THEN /\ retired' = TRUE
               /\ UNCHANGED remaining
          ELSE /\ retired' = FALSE
               /\ remaining' = {AfterTimeout(left, wait, gap) : left \in remaining}

Spec == Init /\ [][Request]_vars
RetiredWithinBudget == attempt = Budget => retired

\* With a free segment, NOWAIT samples a periodic child reader without
\* changing its phase. Here remaining is time until its next start.
ChildInit ==
    /\ hold \in Holds
    /\ remaining \in 1..BetweenCalls
    /\ attempt = 0
    /\ retired = FALSE

ChildRequest ==
    LET idx == 1 + (attempt % Requests)
        gap == IF idx = Requests THEN BetweenCalls ELSE Gaps[idx]
    IN /\ ~retired
       /\ attempt < Budget
       /\ UNCHANGED hold
       /\ attempt' = attempt + 1
       /\ retired' = (remaining <= BetweenCalls - hold)
       /\ remaining' = 1 + ((remaining - 1 - gap) % BetweenCalls)

ChildSpec == ChildInit /\ [][ChildRequest]_vars
====
