---- MODULE AwaParkedAttempts ----
EXTENDS Naturals, FiniteSets, TLC

\* One long-running attempt that maintenance moves out of the queue, claim and
\* lease rings (ADR-058, #779), against the calls that can end it, its
\* worker's heartbeat, and prune of the slots it leaves.
\*
\* claim   "open", "closed", or "pruned" once its claim slot is truncated
\* lease   "none", "ring" or "parked"
\* ref     the queue slot the lease, or without one the claim, names
\* body    the queue slot that holds the ready row, or "gone"
\* from    the queue slot it was claimed from: "src" in the ring, or "P1" for a
\*         job of a stalled lane that was parked before anyone claimed it
\* ended   how often the attempt was ended
\* aged    whether it was claimed at a better priority than its lane's
\* state   whether an attempt_state row exists
\*
\* An ending is two steps, because its DELETE takes a snapshot and may then
\* wait for the row:
\*   Look    sees the lease where it is, or the open claim;
\*   Act     ends the attempt if the row it saw is still there.
\* It has "missed" when it reports an attempt lost that has not ended.
\*
\* TableLock    the move locks the leases table if the attempt has a lease, so
\*              no ending has seen that lease and not yet acted while it runs
\*              (production: TRUE). An attempt with only a claim moves without
\*              the lock.
\* ByIdentity   a completion finds the lease by job_id and run_lease, not by
\*              the queue slot it claimed from (production: TRUE).
\* ByPriority   a completion also matches the lease on its lane's priority. The
\*              lease holds the priority the job was claimed at, so an aged
\*              job's completion finds nothing (production: FALSE).
\* BeatParked   a heartbeat also finds an attempt by its parked lease
\*              (production: TRUE).
\* LockLease    a heartbeat locks the lease row it found before it writes
\*              (production: TRUE).
\* CloseInPlace a move also closes the claim of an attempt whose ready row is
\*              in the active parked slot already (production: TRUE).
CONSTANTS TableLock, ByIdentity, ByPriority, BeatParked, LockLease, CloseInPlace

VARIABLES claim, lease, ref, body, from, ended, missed, state, looks, beat, aged
vars == <<claim, lease, ref, body, from, ended, missed, state, looks, beat, aged>>

\* complete runs on the worker and knows the slot it claimed from. take is
\* every other ending: cancel, rescue and the callback calls.
Endings == {"complete", "take"}
ParkedSlots == {"P1", "P2"}
QueueSlots == {"src"} \cup ParkedSlots

Init == /\ claim = "open" /\ lease = "none"
        /\ from \in {"src", "P1"} /\ ref = from /\ body = from
        /\ ended = 0 /\ missed = FALSE /\ state = FALSE
        /\ looks = [e \in Endings |-> "idle"] /\ beat = "idle"
        /\ aged \in BOOLEAN

Running == claim = "open" \/ lease # "none"

\* A callback registration or progress write gives the attempt a lease.
Materialize ==
    /\ claim = "open" /\ lease = "none"
    /\ lease' = "ring"
    /\ UNCHANGED <<claim, ref, body, ended, missed, state, looks, beat>>

Look(e) ==
    /\ looks[e] = "idle"
    /\ looks' = [looks EXCEPT ![e] =
          IF ~Running THEN "done"
          ELSE IF /\ e = "complete" /\ lease # "none"
                  /\ (~ByIdentity /\ ref # from) \/ (ByPriority /\ aged)
          THEN "nothing" ELSE IF lease = "none" THEN "claim" ELSE ref]
    /\ UNCHANGED <<claim, lease, ref, body, ended, missed, state, beat>>

\* The attempt lock orders an ending that saw only a claim after the move; it
\* then looks again and finds the lease.
Act(e) ==
    /\ looks[e] \notin {"idle", "done"}
    /\ beat # "locked"
    /\ IF Running /\ looks[e] = "claim" /\ lease # "none"
       THEN /\ looks' = [looks EXCEPT ![e] = "idle"]
            /\ UNCHANGED <<claim, lease, body, ended, missed, state>>
       ELSE /\ looks' = [looks EXCEPT ![e] = "done"]
            /\ IF ~Running
               THEN UNCHANGED <<claim, lease, body, ended, missed, state>>
               ELSE IF looks[e] = "nothing" \/ (looks[e] # "claim" /\ looks[e] # ref)
               THEN missed' = TRUE /\ UNCHANGED <<claim, lease, body, ended, state>>
               ELSE /\ ended' = ended + 1 /\ lease' = "none" /\ state' = FALSE
                    /\ claim' = IF claim = "open" THEN "closed" ELSE claim
                    /\ body' = IF body = ref THEN body ELSE "gone"
                    /\ UNCHANGED missed
    /\ UNCHANGED <<ref, beat>>

\* To the parked slot that is active, whichever that is now: out of the ring, or
\* out of the other parked slot once the two have swapped. An attempt claimed
\* from the active slot keeps its ready row where it is.
Park(to) ==
    /\ Running
    /\ ref # to \/ lease # "parked"
    /\ (TableLock /\ lease # "none") =>
          \A e \in Endings : looks[e] \in {"idle", "done", "claim", "nothing"}
    \* A heartbeat holds the attempt's lock, and a parked attempt's lease row.
    /\ beat # "locked"
    /\ ref' = to
    /\ body' = IF body = ref THEN ref' ELSE body
    /\ lease' = "parked"
    /\ claim' = IF claim = "open" /\ (CloseInPlace \/ ref # to)
                THEN "closed" ELSE claim
    /\ UNCHANGED <<ended, missed, state, looks, beat>>

\* Truncating a slot destroys what is in it. The gate is prune's.
PruneQueue(s) ==
    /\ ~(claim = "open" /\ ref = s) /\ ~(lease # "none" /\ ref = s)
    /\ body = s /\ ended = 0
    /\ body' = "gone"
    /\ UNCHANGED <<claim, lease, ref, ended, missed, state, looks, beat>>
PruneClaims ==
    /\ claim = "closed" /\ claim' = "pruned"
    /\ UNCHANGED <<lease, ref, body, ended, missed, state, looks, beat>>

BeatLook ==
    /\ beat = "idle"
    /\ claim = "open" \/ (BeatParked /\ lease = "parked")
    /\ beat' = IF claim = "open" \/ LockLease THEN "locked" ELSE "seen"
    /\ UNCHANGED <<claim, lease, ref, body, ended, missed, state, looks>>
BeatWrite ==
    /\ beat \in {"locked", "seen"}
    /\ state' = TRUE /\ beat' = "idle"
    /\ UNCHANGED <<claim, lease, ref, body, ended, missed, looks>>

Next == /\ UNCHANGED <<aged, from>>
        /\ \/ Materialize \/ PruneClaims \/ BeatLook \/ BeatWrite
           \/ \E e \in Endings : Look(e) \/ Act(e)
           \/ \E s \in QueueSlots : PruneQueue(s)
           \/ \E to \in ParkedSlots : Park(to)

EndsOnce == ended <= 1
NeverMissed == ~missed
\* The ending needs the job's body: to retry it, or to show it.
KeepsBody == body # "gone"
\* A live worker can always keep its attempt from looking stale.
CanBeat == Running => claim = "open" \/ (BeatParked /\ lease = "parked")
\* Nothing brings back the state of an attempt that has ended.
NoOrphanState == (ended > 0 /\ beat = "idle") => ~state
\* A parked attempt leaves nothing in the claim ring for prune to wait for.
ParkedLeavesRing == lease = "parked" => claim # "open"
Spec == Init /\ [][Next]_vars
====
