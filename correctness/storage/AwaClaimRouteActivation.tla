---- MODULE AwaClaimRouteActivation ----
EXTENDS Naturals, Sequences

\* A snapshot of the segment map is copied under the same relation
\* lock that excludes old writers. Triggers outlive a reader rollback.
CONSTANTS ExcludeWriters, FenceChildren, KeepPublishing
VARIABLES phase, segments, runs, writer, mode
vars == <<phase, segments, runs, writer, mode>>

Init ==
    /\ phase = "idle" /\ segments = <<"A">> /\ runs = <<>>
    /\ writer = "idle" /\ mode = "segments"

BeginWrite ==
    /\ writer = "idle" /\ Len(segments) < 4
    /\ ~ExcludeWriters \/ phase = "idle"
    /\ writer' \in {"old", "new", "child"}
    /\ UNCHANGED <<phase, segments, runs, mode>>

Commit ==
    /\ writer # "idle"
    /\ (writer # "child" \/ ~FenceChildren \/ mode = "segments")
    /\ \E target \in {"A", "B"} :
        /\ segments' = Append(segments, target)
        /\ runs' = IF writer # "child" /\
                      (mode = "compact" \/ (mode = "rollback" /\ KeepPublishing))
                   THEN Append(runs, target) ELSE runs
    /\ writer' = "idle"
    /\ UNCHANGED <<phase, mode>>

AbortWrite ==
    /\ writer # "idle" /\ writer' = "idle"
    /\ UNCHANGED <<phase, segments, runs, mode>>

Copy ==
    /\ phase = "idle" /\ mode = "segments"
    /\ ~ExcludeWriters \/ writer = "idle"
    /\ phase' = "copied" /\ runs' = segments
    /\ UNCHANGED <<mode, segments, writer>>

Verify ==
    /\ phase = "copied" /\ runs = segments
    /\ phase' = "checked"
    /\ UNCHANGED <<segments, runs, writer, mode>>

Activate ==
    /\ phase = "checked"
    /\ phase' = "idle" /\ mode' = "compact"
    /\ UNCHANGED <<segments, runs, writer>>

Rollback ==
    /\ mode = "compact" /\ mode' = "rollback"
    /\ UNCHANGED <<phase, segments, runs, writer>>

AbortCopy ==
    /\ phase # "idle" /\ phase' = "idle" /\ runs' = <<>>
    /\ UNCHANGED <<segments, writer, mode>>

\* An in-flight compact dispatcher can survive the rollback of new readers.
ExactProjection == mode # "segments" => segments = runs
Next == BeginWrite \/ Commit \/ AbortWrite \/ Copy \/ Verify \/ Activate \/ Rollback \/ AbortCopy
Spec == Init /\ [][Next]_vars
====
