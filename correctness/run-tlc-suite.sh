#!/bin/sh
# Run the full TLC model suite with per-config expectations.
#
# The suite mixes three kinds of checks and each entry says which it is:
#   pass          TLC must complete with no error.
#   <pattern>     TLC output must match the (extended-regex) pattern — used
#                 for expected-counterexample regression witnesses and for
#                 trace configs, whose *Incomplete invariants are positive
#                 witnesses: a valid trace violates them after TLC consumes
#                 every event, and a broken trace deadlocks instead.
#
# Add a model by appending a line to the table below. Fields are separated
# by ';;' so grep alternation ('|') stays available inside patterns.
# Everything runs; failures are collected and reported together.
set -u

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)

SUITE='
AwaAsyncClaimCursor.tla        ;; -                                      ;; pass ;; evidence-guarded async claim replay
AwaAsyncClaimCursor.tla        ;; AwaAsyncClaimCursorUnguarded.cfg         ;; NoSkippedJob is violated ;; lost claim on promoted standby witness
AwaSegmentedStorage.tla        ;; -                                       ;; pass ;; segmented storage, 1 worker
AwaMaintenanceCursorAdvance.tla ;; -                                      ;; pass ;; maintenance advance over a spent lane prefix (#779)
AwaMaintenanceCursorAdvance.tla ;; AwaMaintenanceCursorAdvanceWide.cfg     ;; pass ;; maintenance advance, uncapped window
AwaMaintenanceCursorAdvance.tla ;; AwaMaintenanceCursorAdvanceUnlocked.cfg ;; pass ;; maintenance advance against writers that skip the head lock
AwaMaintenanceCursorAdvance.tla ;; AwaMaintenanceCursorAdvanceCursorLoss.cfg ;; pass ;; cursor movement lost to a crash or failover
AwaMaintenanceCursorAdvance.tla ;; AwaMaintenanceCursorAdvanceSkipInvisible.cfg ;; NoSkippedLive is violated ;; advance over an uncommitted enqueue witness
AwaMaintenanceCursorAdvance.tla ;; AwaMaintenanceCursorAdvanceOutOfOrderEnqueue.cfg ;; NoSkippedLive is violated ;; enqueues committing out of lane order witness
AwaMaintenanceCursorAdvance.tla ;; AwaMaintenanceCursorAdvanceProgress.cfg ;; MaintNeverPassesTombstone is violated ;; maintenance passes a tombstone witness
AwaMaintenanceCursorAdvance.tla ;; AwaMaintenanceCursorAdvanceRepairStopsAtGap.cfg ;; ClaimNeverStalls is violated ;; claim repair stopping at a rolled-back reservation witness (#813)
AwaSegmentedStorage.tla        ;; AwaSegmentedStorageInterleavings.cfg    ;; pass ;; segmented storage, 2-worker interleavings
AwaSegmentedStorageRaces.tla   ;; AwaSegmentedStorageRaces.cfg            ;; PrunedLeaseSegmentsAreEmpty is violated|PrunedClaimSegmentsAreEmpty is violated ;; claim/rotate/prune race witness
AwaSegmentedStorageRaces.tla   ;; AwaSegmentedStorageRacesSafe.cfg        ;; pass ;; safe commit
AwaSegmentedStorageRaces.tla   ;; AwaSegmentedStorageRacesMultiWorker.cfg ;; pass ;; safe commit, 3 workers
AwaSegmentedStorageTrace.tla   ;; AwaSegmentedStorageTrace.cfg            ;; SnoozeTraceIncomplete is violated ;; snooze trace consumed
AwaSegmentedStorageTrace.tla   ;; AwaSegmentedStorageTraceReceiptRescue.cfg ;; ReceiptRescueTraceIncomplete is violated ;; receipt-rescue trace consumed
AwaSegmentedStorageTrace.tla   ;; AwaSegmentedStorageTraceRunningCancel.cfg ;; RunningCancelTraceIncomplete is violated ;; running-cancel trace consumed
AwaSegmentedStorageTrace.tla   ;; AwaSegmentedStorageTraceReceiptOnlyCancel.cfg ;; ReceiptOnlyCancelTraceIncomplete is violated ;; receipt-only-cancel trace consumed
AwaSegmentedStorageTrace.tla   ;; AwaSegmentedStorageTraceCallbackWait.cfg ;; CallbackWaitTraceIncomplete is violated ;; callback wait/resume trace consumed
AwaSegmentedStorageTrace.tla   ;; AwaSegmentedStorageTraceDlqRetry.cfg    ;; DlqRetryTraceIncomplete is violated ;; DLQ retry trace consumed
AwaSegmentedStorageTrace.tla   ;; AwaSegmentedStorageTraceDlqPurge.cfg    ;; DlqPurgeTraceIncomplete is violated ;; DLQ purge trace consumed
AwaSegmentedStorageTrace.tla   ;; AwaSegmentedStorageTraceBroken.cfg      ;; Deadlock reached ;; broken trace rejected
AwaStorageLockOrder.tla        ;; AwaStorageLockOrder.cfg                 ;; pass ;; lock ordering
AwaStorageLockOrder.tla        ;; AwaStorageLockOrderDeadlockDemo.cfg     ;; NoDeadlock is violated ;; deadlock detector witness
AwaStorageLockOrder.tla        ;; AwaStorageLockOrderOldStripedClaimDeadlock.cfg ;; NoDeadlock is violated ;; old striped-claim order witness
AwaStorageLockOrder.tla        ;; AwaStorageLockOrderOldLaneProvisioningDeadlock.cfg ;; NoDeadlock is violated ;; old QueueStorage lane-provisioning order witness
AwaStorageLockOrder.tla        ;; AwaStorageLockOrderOldReEnqueueUniqueDeadlock.cfg ;; NoDeadlock is violated ;; old lane-first re-enqueue against a fresh unique enqueue witness
AwaStorageLockOrder.tla        ;; AwaStorageLockOrderOldRowOrderClaimPassDeadlock.cfg ;; NoDeadlock is violated ;; old row-order claim pass against a fresh unique enqueue witness
AwaStorageLockOrder.tla        ;; AwaStorageLockOrderCompletionFollowUpDeadlock.cfg ;; NoDeadlock is violated ;; completion follow-up claiming a key across two passes (known gap)
AwaStorageLockOrder.tla        ;; AwaStorageLockOrderOldClaimPruneSlotRowDeadlock.cfg ;; NoDeadlock is violated ;; old claim-prune slot-row order against rescue witness
AwaSessionAdvisoryLock.tla     ;; -                                       ;; pass ;; session locks released on cancel, error, drop and failed unlock
AwaSessionAdvisoryLock.tla     ;; AwaSessionAdvisoryLockOthersOnly.cfg    ;; NoPooledLock is violated ;; WHEN OTHERS handler misses a cancel after the grant
AwaSessionAdvisoryLock.tla     ;; AwaSessionAdvisoryLockLockBeforeBlock.cfg ;; NoPooledLock is violated ;; lock taken before the block whose handler unlocks
AwaSessionAdvisoryLock.tla     ;; AwaSessionAdvisoryLockCancelOnly.cfg    ;; NoPooledLock is violated ;; handler without OTHERS misses an ordinary error
AwaSessionAdvisoryLock.tla     ;; AwaSessionAdvisoryLockUnguardedPool.cfg ;; NoPooledLock is violated ;; dropped Rust holder pools its locked connection
AwaDeadTupleContract.tla       ;; AwaDeadTupleContract.cfg                ;; pass ;; architectural reclaim contract
AwaStorageTransition.tla       ;; -                                       ;; pass ;; transition control plane + #456 reschedule drain
AwaQuiescedTransition.tla      ;; -                                       ;; pass ;; quiesced routing flip serializes snapshot evidence
AwaQuiescedTransition.tla      ;; AwaQuiescedTransitionUnlocked.cfg       ;; QuiescedAtFlip is violated ;; unlocked liveness check race
AwaStorageLockOrder.tla        ;; AwaClaimPruneLockOrderBatchFirst.cfg    ;; NoDeadlock is violated ;; compact-first rescue versus claim prune
AwaQueuePruneTiming.tla       ;; -                                       ;; pass ;; queue upgrade with arbitrary initial phases
AwaQueuePruneTiming.tla       ;; AwaQueuePruneTimingPrevious.cfg         ;; RetiredWithinBudget is violated ;; six waits miss 550 ms readers
AwaQueuePruneTiming.tla       ;; AwaQueuePruneTimingDelayed.cfg          ;; RetiredWithinBudget is violated ;; seven waits miss 550 ms readers across ticks
AwaQueuePruneTiming.tla       ;; AwaQueuePruneTimingLongReaders.cfg      ;; RetiredWithinBudget is violated ;; longer readers can outlast one prune call
AwaQueuePruneTwoPhase.tla      ;; -                                       ;; pass ;; two-phase queue prune against a lease claim
AwaQueuePruneTwoPhase.tla      ;; AwaQueuePruneTwoPhaseReceiptBarrier.cfg ;; pass ;; receipt gates and writer freeze suffice without the late lease check
AwaQueuePruneTwoPhase.tla      ;; AwaQueuePruneTwoPhaseNoRecheck.cfg      ;; TruncatedSlotIsFinished is violated ;; lease claim committing during the upgrade witness
AwaStorageTransition.tla       ;; AwaStorageTransitionCurrentGate.cfg     ;; MixedHasQueueExecutor is violated ;; pre-v014 capability-gate witness
AwaStorageTransition.tla       ;; AwaStorageTransitionRescheduleStaysCanonical.cfg ;; MixedTransitionCanReduceCanonicalBacklog is violated ;; pre-#456 canonical re-schedule wedge witness
AwaMigratedRescheduleUnique.tla ;; -                                      ;; pass ;; migrated re-schedule duplicate cancellation
AwaMigratedRescheduleUnique.tla ;; AwaMigratedRescheduleUniqueBroken.cfg  ;; NoUnclaimedExecutable is violated ;; old lost-claim successor witness
AwaCanonicalUniqueRescue.tla   ;; -                                       ;; pass ;; canonical per-row rescue fallback converges
AwaCanonicalUniqueRescue.tla   ;; AwaCanonicalUniqueRescueQueueStorage.cfg ;; pass ;; queue-storage single settle pass converges
AwaCanonicalUniqueRescue.tla   ;; AwaCanonicalUniqueRescueBatchOnly.cfg   ;; Temporal property Convergence was violated ;; batch-only rescue starvation witness
'

failures=0
total=0

run_entry() {
    spec=$1
    cfg=$2
    expect=$3
    desc=$4
    total=$((total + 1))

    label="$spec"
    [ "$cfg" != "-" ] && label="$spec / $cfg"
    log=$(mktemp)

    if [ "$cfg" = "-" ]; then
        "$SCRIPT_DIR/run-tlc.sh" "storage/$spec" >"$log" 2>&1
    else
        "$SCRIPT_DIR/run-tlc.sh" "storage/$spec" "storage/$cfg" >"$log" 2>&1
    fi
    rc=$?

    if [ "$expect" = "pass" ]; then
        if [ $rc -eq 0 ]; then
            echo "ok   $label — $desc"
        else
            echo "FAIL $label — $desc (expected clean pass, rc=$rc)"
            cat "$log"
            failures=$((failures + 1))
        fi
    elif grep -Eq "$expect" "$log"; then
        echo "ok   $label — $desc (expected: $expect)"
    else
        echo "FAIL $label — $desc (expected output matching: $expect)"
        cat "$log"
        failures=$((failures + 1))
    fi
    rm -f "$log"
}

# Parse the table. Using a temp file keeps run_entry in the current shell so
# the failure counter survives (a pipe would fork a subshell).
table=$(mktemp)
printf '%s\n' "$SUITE" | grep -v '^[[:space:]]*$' | grep -v '^[[:space:]]*#' >"$table"
while IFS= read -r line; do
    spec=$(printf '%s' "$line" | awk -F' *;; *' '{print $1}' | tr -d ' ')
    cfg=$(printf '%s' "$line" | awk -F' *;; *' '{print $2}' | tr -d ' ')
    expect=$(printf '%s' "$line" | awk -F' *;; *' '{print $3}')
    desc=$(printf '%s' "$line" | awk -F' *;; *' '{print $4}')
    run_entry "$spec" "$cfg" "$expect" "$desc"
done <"$table"
rm -f "$table"

echo
if [ "$failures" -ne 0 ]; then
    echo "TLC suite: $failures of $total checks failed"
    exit 1
fi
echo "TLC suite: all $total checks behaved as expected"
