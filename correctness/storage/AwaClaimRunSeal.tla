---- MODULE AwaClaimRunSeal ----
EXTENDS Naturals, TLC

\* One lane starts with a row in generation A. A writer can select A
\* before rotation, then insert before, during or after the seal.
CONSTANTS PublishEnd, GuardSnapshot, SplitLate, SampleFirst, BlockingWriter
VARIABLES phase, writer, rows, last, separate, stop, next
vars == <<phase, writer, rows, last, separate, stop, next>>
Positions == 1..4
Infinity == 6

Init ==
    /\ phase = "active" /\ writer = "idle"
    /\ rows = {1} /\ last = 1 /\ separate = {}
    /\ stop = Infinity /\ next = 2

Reserve ==
    /\ phase = "active" /\ writer = "idle" /\ next \in Positions
    /\ writer' = "reserved"
    /\ UNCHANGED <<phase, rows, last, separate, stop, next>>

\* Broken variant caches the old floor without a shared permit.
EarlySample ==
    /\ SampleFirst /\ writer = "reserved" /\ phase = "active"
    /\ writer' = "cached"
    /\ UNCHANGED <<phase, rows, last, separate, stop, next>>

TryShared ==
    /\ writer \in {"reserved", "cached"}
    /\ ~BlockingWriter \/ phase # "exclusive"
    /\ writer' = IF phase = "exclusive" THEN "split"
                 ELSE IF writer = "cached" THEN "extend" ELSE "shared"
    /\ UNCHANGED <<phase, rows, last, separate, stop, next>>

Sample ==
    /\ writer = "shared"
    /\ writer' = IF phase = "active" \/ ~SplitLate THEN "extend" ELSE "split"
    /\ UNCHANGED <<phase, rows, last, separate, stop, next>>

Finish ==
    /\ writer # "idle"
    /\ writer' = "idle" /\ next' = next + 1
    /\ \/ UNCHANGED <<rows, last, separate>>   \* rollback
       \/ /\ writer \in {"extend", "split"}
          /\ rows' = rows \cup {next}
          /\ IF writer = "extend"
             THEN /\ last' = next /\ UNCHANGED separate
             ELSE /\ separate' = separate \cup {next} /\ UNCHANGED last
    /\ UNCHANGED <<phase, stop>>

Rotate ==
    /\ phase = "active" /\ phase' = "raised"
    /\ UNCHANGED <<writer, rows, last, separate, stop, next>>

\* Deferring maintenance is stuttering. A split writer can never
\* change the measured end, so we can ignore its permit here.
TryExclusive ==
    /\ phase = "raised"
    /\ ~GuardSnapshot \/ writer \notin {"shared","extend"}
    /\ phase' = "exclusive" /\ stop' = IF PublishEnd THEN last + 1 ELSE Infinity
    /\ UNCHANGED <<writer, rows, last, separate, next>>

Release ==
    /\ phase = "exclusive" /\ phase' = "sealed"
    /\ UNCHANGED <<writer, rows, last, separate, stop, next>>

AbortSeal ==
    /\ phase = "exclusive" /\ phase' = "raised" /\ stop' = Infinity
    /\ UNCHANGED <<writer, rows, last, separate, next>>

ExactCoverage ==
    phase = "sealed" =>
        \A cursor \in 1..(next - 1) :
            (cursor < stop \/ (\E p \in separate : p >= cursor))
            <=> (\E p \in rows : p >= cursor)

WriterCanProceed == writer \in {"reserved","cached"} => ENABLED TryShared

Next == Reserve \/ EarlySample \/ TryShared \/ Sample \/ Finish \/ Rotate \/ TryExclusive \/ Release \/ AbortSeal
Spec == Init /\ [][Next]_vars
====
