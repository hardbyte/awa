---- MODULE AwaClaimRouteActivation ----
EXTENDS Naturals

\* One slot and lane. The directory can rule out a slot only when its
\* maximum covers every visible segment end. Zero represents an empty slot.
CONSTANTS DrainPrior, CaptureChild, DeleteFirst, Withdraw, KeepPublishing
VARIABLES mode, guarded, covered, written, physical, bound, writer, scan, sample, delta
vars == <<mode, guarded, covered, written, physical, bound, writer, scan, sample, delta>>
Max(a,b) == IF a > b THEN a ELSE b

Init ==
    /\ mode = "stock" /\ guarded = FALSE /\ covered = FALSE
    /\ written = 1 /\ physical = 1 /\ bound = 0 /\ writer = "idle"
    /\ scan = "idle" /\ sample = 0 /\ delta = 0

Activate ==
    /\ mode # "compact" /\ mode' = "compact"
    /\ UNCHANGED <<guarded, covered, written, physical, bound, writer, scan, sample, delta>>

Rollback ==
    /\ mode = "compact" /\ mode' = "rollback"
    /\ UNCHANGED <<guarded, covered, written, physical, bound, writer, scan, sample, delta>>

\* Acquiring the child lock fixes which trigger fires. A late writer
\* may have chosen its slot long ago, including in an older snapshot.
BeginWrite ==
    /\ writer = "idle" /\ written < 4
    /\ \E path \in {"old", "new", "child"}:
         writer' = IF guarded /\ (path # "child" \/ CaptureChild)
                   THEN "publishes" ELSE "unguarded"
    /\ UNCHANGED <<mode, guarded, covered, written, physical, bound, scan, sample, delta>>

Commit ==
    /\ writer # "idle" /\ writer' = "idle"
    /\ written' = written + 1 /\ physical' = written'
    /\ LET publishes == writer = "publishes" /\ (mode # "rollback" \/ KeepPublishing)
       IN /\ bound' = IF publishes THEN written' ELSE bound
          /\ delta' = IF publishes /\ scan # "idle" THEN written' ELSE delta
    /\ UNCHANGED <<mode, guarded, covered, scan, sample>>

Abort ==
    /\ writer # "idle" /\ writer' = "idle"
    /\ UNCHANGED <<mode, guarded, covered, written, physical, bound, scan, sample, delta>>

Guard ==
    /\ mode # "stock" /\ ~guarded /\ guarded' = TRUE
    /\ ~DrainPrior \/ writer = "idle"
    /\ UNCHANGED <<mode, covered, written, physical, bound, writer, scan, sample, delta>>

\* The slot row serializes refresh with reopening, never with inserts. A
\* refresh starts uncovered. A move that tightens the bounds of its lane does
\* the same to a covered slot, which stays covered meanwhile.
Start ==
    /\ guarded /\ scan = "idle"
    /\ scan' = "started" /\ delta' = 0
    /\ UNCHANGED <<mode, guarded, covered, written, physical, bound, writer, sample>>

ReadChild ==
    /\ scan = "started" /\ scan' = "sampled" /\ sample' = physical
    /\ UNCHANGED <<mode, guarded, covered, written, physical, bound, writer, delta>>

Finish ==
    /\ scan = "sampled" /\ scan' = "idle"
    /\ \/ /\ covered' = TRUE /\ bound' = Max(sample, IF DeleteFirst THEN delta ELSE 0)
       \/ UNCHANGED <<covered, bound>>
    /\ UNCHANGED <<mode, guarded, written, physical, writer, sample, delta>>

\* A move takes the lane's last rows to another slot under a lock that keeps
\* writers out. The old bound may stay too high.
MoveOut ==
    /\ writer = "idle" /\ scan = "idle"
    /\ physical' \in 0..physical
    /\ UNCHANGED <<mode, guarded, covered, written, bound, writer, scan, sample, delta>>

Truncate ==
    /\ writer = "idle" /\ scan = "idle" /\ physical' = 0
    /\ UNCHANGED <<mode, guarded, covered, written, bound, writer, scan, sample, delta>>

Reopen ==
    /\ guarded /\ writer = "idle" /\ scan = "idle" /\ guarded' = FALSE
    /\ covered' = IF Withdraw THEN FALSE ELSE covered
    /\ UNCHANGED <<mode, written, physical, bound, writer, scan, sample, delta>>

\* A busy summary skips the slot entirely (stuttering). A writer
\* prevents trigger DDL, but the rotator can still withdraw coverage.
DeferReopen ==
    /\ guarded /\ writer # "idle" /\ scan = "idle" /\ covered' = FALSE
    /\ UNCHANGED <<mode, guarded, written, physical, bound, writer, scan, sample, delta>>

\* An in-flight compact reader can outlive rollback.
Conservative == covered => physical <= bound
Online == (writer = "idle" /\ written < 4 => ENABLED BeginWrite)
          /\ (mode # "compact" => ENABLED Activate)
Next == Activate \/ Rollback \/ BeginWrite \/ Commit \/ Abort \/ Guard \/ Start
        \/ ReadChild \/ Finish \/ MoveOut \/ Truncate \/ Reopen \/ DeferReopen
Spec == Init /\ [][Next]_vars
====
