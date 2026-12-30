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
# A model outside storage/ names its directory; its config is in the same one.
# Two sets are too slow to run here: the cron models, which
# scripts/check-cron-models.sh runs in the weekly workflow and the release gate,
# and protocol/AwaExtended.cfg, which does not finish and is split into the
# four AwaExtended configs below.
# Everything runs; failures are collected and reported together.
set -u

SCRIPT_DIR=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)

SUITE='
AwaClaimCursorFold.tla         ;; -                                      ;; pass ;; mixed-version cursor folding and prefix ranges
AwaClaimCursorFold.tla         ;; AwaClaimCursorFoldNonPrefix.cfg         ;; NoSkippedLive is violated ;; non-prefix evidence cannot justify max cursor
AwaClaimTargetBound.tla        ;; -                                      ;; pass ;; bounded, re-resolved claim read with prefix moves, interleaved enqueues and prune
AwaParkedSlots.tla             ;; -                                      ;; pass ;; a stalled lane moved to parked slots with lagging cursors, cancels, swaps and prune
AwaParkedAttempts.tla          ;; -                                      ;; pass ;; a long attempt moved out of the rings against completion, cancel, heartbeat and prune
AwaCancelLanes.tla             ;; -                                      ;; pass ;; a cancel against promotion, a move, a claim and a retry of its job
AwaCancelLanes.tla             ;; AwaCancelLanesAnyLane.cfg              ;; CancelledOrRun is violated ;; a cancel takes a job from a lane it has not locked
AwaCancelLanes.tla             ;; AwaCancelLanesOneLook.cfg              ;; NothingOverlooked is violated ;; a cancel misses a job that is promoted between its lookups
AwaClaimRoutePublication.tla   ;; -                                      ;; pass ;; atomic segment and route publication
AwaClaimRoutePublication.tla   ;; AwaClaimRoutePublicationLagging.cfg     ;; NoSkippedRow is violated ;; an ordered route prefix can miss an intervening slot
AwaClaimRoutePublication.tla   ;; AwaClaimRoutePublicationFenced.cfg      ;; pass ;; bound reads at a contiguous publication watermark
AwaClaimRuns.tla               ;; -                                      ;; pass ;; compact runs preserve the visible lane prefix
AwaClaimRuns.tla               ;; AwaClaimRunsInferredEnd.cfg            ;; SamePrefix is violated ;; using the next start strands a claim at a rollback gap
AwaClaimRuns.tla               ;; AwaClaimRunsUnbounded.cfg              ;; SamePrefix is violated ;; a later A run satisfies a probe across a gap before B
AwaClaimRuns.tla               ;; AwaClaimRunsSkipBusy.cfg               ;; SamePrefix is violated ;; treating a lock miss as a gap skips live work
AwaClaimRouteActivation.tla    ;; -                                      ;; pass ;; online activation, late writers, cleanup and reuse
AwaClaimRouteActivation.tla    ;; AwaClaimRouteActivationNoDrainPrior.cfg ;; Conservative is violated ;; prior writer bypasses trigger
AwaClaimRouteActivation.tla    ;; AwaClaimRouteActivationNoCaptureChild.cfg ;; Conservative is violated ;; child insert bypasses trigger
AwaClaimRouteActivation.tla    ;; AwaClaimRouteActivationNoDeleteFirst.cfg ;; Conservative is violated ;; late commit erased after scan
AwaClaimRouteActivation.tla    ;; AwaClaimRouteActivationNoWithdraw.cfg  ;; Conservative is violated ;; stale coverage survives reopening
AwaClaimRouteActivation.tla    ;; AwaClaimRouteActivationNoKeepPublishing.cfg ;; Conservative is violated ;; publication stops on reader rollback
AwaClaimRunSeal.tla            ;; -                                      ;; pass ;; sealing covers old writers and late inserts
AwaClaimRunSeal.tla            ;; AwaClaimRunSealOpen.cfg                ;; ExactCoverage is violated ;; a drained open run sends an empty poll to the old child
AwaClaimRunSeal.tla            ;; AwaClaimRunSealNoWait.cfg              ;; ExactCoverage is violated ;; sealing ahead of an extending writer misses its commit
AwaClaimRunSeal.tla            ;; AwaClaimRunSealNoSplit.cfg             ;; ExactCoverage is violated ;; a stale producer extends a sealed run
AwaClaimRunSeal.tla            ;; AwaClaimRunSealEarlySample.cfg         ;; ExactCoverage is violated ;; sampling the floor before the shared permit races sealing
AwaClaimRunSeal.tla            ;; AwaClaimRunSealBlocking.cfg            ;; WriterCanProceed is violated ;; waiting for the shared permit stalls a late producer
AwaClaimRunReuse.tla           ;; -                                      ;; pass ;; noncached run IDs survive slot reuse and bounded cleanup
AwaClaimRunReuse.tla           ;; AwaClaimRunReuseStale.cfg              ;; ExactRoutes is violated ;; a stale writer snapshot hides a new run after reuse
AwaClaimRunReuse.tla           ;; AwaClaimRunReuseCached.cfg             ;; ExactRoutes is violated ;; a cached run ID predates retirement
AwaClaimTargetBound.tla        ;; AwaClaimTargetBoundUnbounded.cfg        ;; NoSkippedRow is violated ;; interleaved lane: claim cursor passes rows of another slot
AwaClaimTargetBound.tla        ;; AwaClaimTargetBoundUnboundedPrefixMoves.cfg ;; NoSkippedRow is violated ;; stale target after a prefix move
AwaClaimTargetBound.tla        ;; AwaClaimTargetBoundUnboundedWholeMoves.cfg ;; NoSkippedRow is violated ;; whole-range move, then a new row lands in the source slot
AwaParkedSlots.tla             ;; AwaParkedSlotsNoEvidenceCheck.cfg       ;; RunOnce is violated ;; a claimed row moved before the cursor passes it is claimed again
AwaParkedSlots.tla             ;; AwaParkedSlotsNoSourceLock.cfg          ;; CancelHolds is violated ;; a cancel tombstones the slot its row has left
AwaParkedSlots.tla             ;; AwaParkedSlotsNoCursorCheck.cfg         ;; RunOnce is violated ;; a running attempt moved before the cursor passes it is claimed again
AwaParkedAttempts.tla          ;; AwaParkedAttemptsNoTableLock.cfg       ;; NeverMissed is violated ;; a waiter on the lease reports a moved attempt lost
AwaParkedAttempts.tla          ;; AwaParkedAttemptsBySlot.cfg            ;; NeverMissed is violated ;; a completion looks for the lease in the slot it claimed from
AwaParkedAttempts.tla          ;; AwaParkedAttemptsNoParkedBeat.cfg      ;; CanBeat is violated ;; a moved attempt can no longer be heartbeaten
AwaParkedAttempts.tla          ;; AwaParkedAttemptsUnlockedBeat.cfg      ;; NoOrphanState is violated ;; a heartbeat writes state after the attempt ended
AwaParkedAttempts.tla          ;; AwaParkedAttemptsByPriority.cfg        ;; NeverMissed is violated ;; a completion looks for the lease of an aged job at the priority of its lane (#969)
AwaParkedAttempts.tla          ;; AwaParkedAttemptsOpenInPlace.cfg       ;; ParkedLeavesRing is violated ;; an attempt claimed from the active parked slot keeps its claim open
AwaClaimSlotClosure.tla        ;; -                                      ;; pass ;; one closure for each claim, in its own slot, against the counts claim prune compares
AwaClaimSlotClosure.tla        ;; AwaClaimSlotClosureStaleSnapshot.cfg   ;; NoLostAttempt is violated ;; two closures of one claim from snapshots before the lock hide a running attempt
AwaClaimSlotClosure.tla        ;; AwaClaimSlotClosureUnchecked.cfg       ;; NoLostAttempt is violated ;; the claim of a parked attempt closed again when the attempt ends
AwaClaimSlotClosure.tla        ;; AwaClaimSlotClosureFromMemory.cfg      ;; NoLostAttempt is violated ;; a late completion closes a claim that is gone, in a reused slot
AwaClaimSlotClosure.tla        ;; AwaClaimSlotClosureOtherSlot.cfg       ;; EndsOnce is violated ;; a closure written to another slot leaves the claim open
AwaUniqueClaimLifetime.tla     ;; -                                      ;; pass ;; a unique key from enqueue to prune, its period and the sweep
AwaUniqueClaimLifetime.tla     ;; AwaUniqueClaimLifetimeNoRelease.cfg    ;; NoStrandedKey is violated ;; a pruned job keeps its key (#577)
AwaUniqueClaimLifetime.tla     ;; AwaUniqueClaimLifetimeNoHold.cfg       ;; OncePerPeriod is violated ;; prune ends a period early
AwaUniqueClaimLifetime.tla     ;; AwaUniqueClaimLifetimeByKey.cfg        ;; RetainedOwnsKey is violated ;; releasing by key alone drops the claim of another job
AwaUniqueClaimLifetime.tla     ;; AwaUniqueClaimLifetimeNoTableLock.cfg  ;; RetainedOwnsKey is violated ;; a sweep misses a failed job that prune carries forward
AwaUniqueClaimLifetime.tla     ;; AwaUniqueClaimLifetimeThreeJobs.cfg    ;; pass ;; the same with three jobs and one sweep
AwaUniqueClaimLifetime.tla     ;; AwaUniqueClaimLifetimeBlindRetry.cfg   ;; RetainedOwnsKey is violated ;; a retry takes a key another job holds
AwaFleetRateShares.tla         ;; -                                      ;; pass ;; shares of a fleet rate limit as runtimes join, leave and crash
AwaFleetRateShares.tla         ;; AwaFleetRateSharesLateSnapshot.cfg     ;; SettledWithinLimit is violated ;; a live runtime whose snapshots stop is no longer counted
AwaFleetRateShares.tla         ;; AwaFleetRateSharesSilence.cfg          ;; pass ;; no runtime can publish, and none raises its share
AwaFleetRateShares.tla         ;; AwaFleetRateSharesSilenceRaise.cfg     ;; SettledWithinLimit is violated ;; silent runtimes take up the shares of each other
AwaFleetRateShares.tla         ;; AwaFleetRateSharesNotSelf.cfg          ;; CountsSelf is violated ;; a runtime that waits for its own snapshot counts nobody
AwaClaimLaneScheduling.tla     ;; -                                      ;; pass ;; committed claim advances before next lane selection
AwaClaimLaneScheduling.tla     ;; AwaClaimLaneSchedulingSkip.cfg          ;; NoEmptyWithEligibleLow is violated ;; skipped advance shadows another ready lane
AwaAsyncClaimCursor.tla        ;; -                                      ;; pass ;; evidence-guarded async claim replay
AwaAsyncClaimCursor.tla        ;; AwaAsyncClaimCursorUnguarded.cfg         ;; NoSkippedJob is violated ;; lost claim on promoted standby witness
AwaFinalizeReconnect.tla      ;; -                                      ;; pass ;; saved finalize replay after unknown commit acknowledgement
AwaFinalizeReconnect.tla      ;; AwaFinalizeReconnectUnfenced.cfg        ;; NewerLeaseUnaffected is violated ;; old finalize changes a rescued and reclaimed attempt
AwaFinalizeReconnect.tla      ;; AwaFinalizeReconnectSeparateFollowup.cfg ;; ResolvedFinalizeHasFollowup is violated ;; lost commit acknowledgement strands a separate follow-up
AwaStagedFollowUps.tla        ;; -                                      ;; pass ;; handler-staged follow-ups commit with the guarded completion
AwaStagedFollowUps.tla        ;; AwaStagedFollowUpsEarlyInsert.cfg       ;; FollowupTracesToCommit is violated ;; handler inserts before its completion commits
AwaStagedFollowUps.tla        ;; AwaStagedFollowUpsSeparateTx.cfg        ;; ResolvedCompletionHasFollowup is violated ;; lost acknowledgement strands a separate staged insert
AwaStagedFollowUps.tla        ;; AwaStagedFollowUpsUnfenced.cfg          ;; CompletionByCurrentLease is violated ;; stale attempt completes a reclaimed job
AwaStagedFollowUps.tla        ;; AwaStagedFollowUpsDrainOnSend.cfg       ;; ResolvedCompletionHasFollowup is violated ;; retry after a drained first send loses the follow-up
AwaStagedFollowUps.tla        ;; AwaStagedFollowUpsBatchedPath.cfg       ;; CommittedHasFollowupOrDedup is violated ;; batched completion drops staged follow-ups
AwaJobOutput.tla              ;; -                                      ;; pass ;; job output is published by the guarded transition of its own attempt
AwaJobOutput.tla              ;; AwaJobOutputEarlyWrite.cfg              ;; OutputTracesToCommit is violated ;; output written when recorded, before the transition commits
AwaJobOutput.tla              ;; AwaJobOutputSeparateTx.cfg              ;; ResolvedCompletionHasOutput is violated ;; lost acknowledgement strands an output written after the commit
AwaJobOutput.tla              ;; AwaJobOutputDrainOnSend.cfg             ;; ResolvedCompletionHasOutput is violated ;; retry after a drained first send loses the output
AwaJobOutput.tla              ;; AwaJobOutputBatchDrops.cfg              ;; ResolvedCompletionHasOutput is violated ;; batched completion drops the output
AwaJobOutput.tla              ;; AwaJobOutputUnfenced.cfg                ;; NoOutputFromRescuedAttempt is violated ;; the output of a rescued attempt is published after its job is reclaimed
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
AwaSegmentedStorageTrace.tla   ;; AwaSegmentedStorageTraceRescueToDlq.cfg ;; RescueToDlqTraceIncomplete is violated ;; exhausted rescue dead-letters trace consumed
AwaSegmentedStorageTrace.tla   ;; AwaSegmentedStorageTraceRescueToTerminal.cfg ;; RescueToTerminalTraceIncomplete is violated ;; exhausted rescue without a DLQ fails trace consumed
AwaSegmentedStorageTrace.tla   ;; AwaSegmentedStorageTraceCallbackTimeoutToTerminal.cfg ;; CallbackTimeoutToTerminalTraceIncomplete is violated ;; exhausted callback timeout without a DLQ fails trace consumed
AwaSegmentedStorageTrace.tla   ;; AwaSegmentedStorageTraceBroken.cfg      ;; Deadlock reached ;; broken trace rejected
AwaStorageLockOrder.tla        ;; AwaClaimPruneLockOrderBatchFirst.cfg    ;; NoDeadlock is violated ;; compact-first rescue versus claim prune
AwaQueuePruneTiming.tla       ;; AwaQueuePruneTimingChild.cfg            ;; pass ;; retry a periodic child reader within one call
AwaQueuePruneTiming.tla       ;; AwaQueuePruneTimingChildOnce.cfg        ;; RetiredWithinBudget is violated ;; one NOWAIT per tick repeats the same collision
AwaQueuePruneTiming.tla       ;; -                                       ;; pass ;; queue upgrade with arbitrary initial phases
AwaQueuePruneTiming.tla       ;; AwaQueuePruneTimingPrevious.cfg         ;; RetiredWithinBudget is violated ;; six waits miss 550 ms readers
AwaQueuePruneTiming.tla       ;; AwaQueuePruneTimingDelayed.cfg          ;; RetiredWithinBudget is violated ;; seven waits miss 550 ms readers across ticks
AwaQueuePruneTiming.tla       ;; AwaQueuePruneTimingLongReaders.cfg      ;; RetiredWithinBudget is violated ;; longer readers can outlast one prune call
AwaQueuePruneTwoPhase.tla      ;; -                                       ;; pass ;; two-phase queue prune against a lease claim
AwaQueuePruneTwoPhase.tla      ;; AwaQueuePruneTwoPhaseReceiptBarrier.cfg ;; pass ;; receipt gates and writer freeze suffice without the late lease check
AwaQueuePruneTwoPhase.tla      ;; AwaQueuePruneTwoPhaseNoRecheck.cfg      ;; TruncatedSlotIsFinished is violated ;; lease claim committing during the upgrade witness
AwaStorageLockOrder.tla        ;; AwaClaimPruneLockOrder.cfg              ;; pass ;; claim prune versus rescue
AwaStorageLockOrder.tla        ;; AwaClaimPruneLockOrderCursorFirst.cfg   ;; NoDeadlock is violated ;; cursor-first prune versus rescue witness
AwaStorageLockOrder.tla        ;; AwaStorageLockOrder.cfg                 ;; pass ;; lock ordering
AwaStorageLockOrder.tla        ;; AwaQueuePruneLockOrder.cfg              ;; pass ;; segment-first queue prune with NOWAIT tail
AwaStorageLockOrder.tla        ;; AwaQueuePruneLockOrderBlocking.cfg      ;; NoDeadlock is violated ;; old queue prune versus segment-first claim witness
AwaStorageLockOrder.tla        ;; AwaWholeSchemaLockOrder.cfg             ;; pass ;; counter rebuild and reset take rotation locks before tables
AwaStorageLockOrder.tla        ;; AwaWholeSchemaLockOrderRebuildUnordered.cfg ;; NoDeadlock is violated ;; rebuild without rotation lock versus ledger prune witness
AwaStorageLockOrder.tla        ;; AwaWholeSchemaLockOrderResetUnordered.cfg ;; NoDeadlock is violated ;; reset without rotation locks versus ledger prune witness
AwaRotationCadence.tla        ;; AwaRotationCadence.cfg                 ;; pass ;; observed fill age and eventual drain under stable leadership
AwaRotationCadence.tla        ;; AwaRotationCadencePhysicalEmpty.cfg    ;; EmptyNeverWaits is violated ;; allocated empty lease heap witness
AwaRotationCadence.tla        ;; AwaRotationCadenceOldClock.cfg         ;; YoungSmallSlotStaysOpen is violated ;; old slot timestamp witness
AwaRotationCadence.tla        ;; AwaRotationCadenceHardCap.cfg          ;; TargetIsHardCap is violated ;; sampled size target permits batch overshoot
AwaStorageLockOrder.tla        ;; AwaStorageLockOrderPrepareQueue.cfg     ;; pass ;; prepared lanes and producer lock order
AwaStorageLockOrder.tla        ;; AwaStorageLockOrderPrepareQueueNumeric.cfg ;; NoDeadlock is violated ;; numeric stripe order inversion witness
AwaStorageLockOrder.tla        ;; AwaStorageLockOrderDeadlockDemo.cfg     ;; NoDeadlock is violated ;; deadlock detector witness
AwaStorageLockOrder.tla        ;; AwaStorageLockOrderOldStripedClaimDeadlock.cfg ;; NoDeadlock is violated ;; old striped-claim order witness
AwaStorageLockOrder.tla        ;; AwaStorageLockOrderOldLaneProvisioningDeadlock.cfg ;; NoDeadlock is violated ;; old QueueStorage lane-provisioning order witness
AwaStorageLockOrder.tla        ;; AwaStorageLockOrderOldReEnqueueUniqueDeadlock.cfg ;; NoDeadlock is violated ;; old lane-first re-enqueue against a fresh unique enqueue witness
AwaStorageLockOrder.tla        ;; AwaStorageLockOrderOldRowOrderClaimPassDeadlock.cfg ;; NoDeadlock is violated ;; old row-order claim pass against a fresh unique enqueue witness
AwaStorageLockOrder.tla        ;; AwaStorageLockOrderCompletionFollowUpDeadlock.cfg ;; NoDeadlock is violated ;; completion follow-up claiming a key across two passes (known gap)
AwaUniqueClaimLockOrder.tla    ;; AwaUniqueClaimLockOrder.cfg            ;; pass ;; unique claim before enqueue lane
AwaUniqueClaimLockOrder.tla    ;; AwaUniqueClaimLockOrderBroken.cfg      ;; NoDeadlock is violated ;; old retry lane-before-claim witness
AwaUniqueClaimLockOrder.tla    ;; AwaUniqueClaimMultiKey.cfg             ;; pass ;; unique claims in key order
AwaUniqueClaimLockOrder.tla    ;; AwaUniqueClaimMultiKeyBroken.cfg       ;; NoDeadlock is violated ;; reversed batch key-order witness
AwaSessionAdvisoryLock.tla     ;; -                                       ;; pass ;; session locks released on cancel, error, drop and failed unlock
AwaSessionAdvisoryLock.tla     ;; AwaSessionAdvisoryLockOthersOnly.cfg    ;; NoPooledLock is violated ;; WHEN OTHERS handler misses a cancel after the grant
AwaSessionAdvisoryLock.tla     ;; AwaSessionAdvisoryLockLockBeforeBlock.cfg ;; NoPooledLock is violated ;; lock taken before the block whose handler unlocks
AwaSessionAdvisoryLock.tla     ;; AwaSessionAdvisoryLockCancelOnly.cfg    ;; NoPooledLock is violated ;; handler without OTHERS misses an ordinary error
AwaSessionAdvisoryLock.tla     ;; AwaSessionAdvisoryLockUnguardedPool.cfg ;; NoPooledLock is violated ;; dropped Rust holder pools its locked connection
AwaDeadTupleContract.tla       ;; AwaDeadTupleContract.cfg                ;; pass ;; architectural reclaim contract
AwaStorageTransition.tla       ;; -                                       ;; pass ;; transition control plane + 0.7 migrate gate
AwaQuiescedTransition.tla      ;; -                                       ;; pass ;; quiesced routing flip serializes snapshot evidence
AwaQuiescedTransition.tla      ;; AwaQuiescedTransitionUnlocked.cfg       ;; QuiescedAtFlip is violated ;; unlocked liveness check race
AwaStorageTransition.tla       ;; AwaStorageTransitionCurrentGate.cfg     ;; MixedHasQueueExecutor is violated ;; pre-v014 capability-gate witness
AwaStorageTransition.tla       ;; AwaStorageTransitionMigrate07Ungated.cfg ;; Migrate07OnlyOnQuiescedCanonical is violated ;; ungated 0.7 migrate witness
AwaStorageTransition.tla       ;; AwaStorageTransitionRescheduleStaysCanonical.cfg ;; MixedTransitionCanReduceCanonicalBacklog is violated ;; pre-#456 canonical re-schedule wedge witness
AwaMigratedRescheduleUnique.tla ;; -                                      ;; pass ;; migrated re-schedule duplicate cancellation
AwaMigratedRescheduleUnique.tla ;; AwaMigratedRescheduleUniqueBroken.cfg  ;; NoUnclaimedExecutable is violated ;; old lost-claim successor witness
AwaCanonicalUniqueRescue.tla   ;; -                                       ;; pass ;; canonical per-row rescue fallback converges
AwaCanonicalUniqueRescue.tla   ;; AwaCanonicalUniqueRescueQueueStorage.cfg ;; pass ;; queue-storage single settle pass converges
AwaCanonicalUniqueRescue.tla   ;; AwaCanonicalUniqueRescueBatchOnly.cfg   ;; Temporal property Convergence was violated ;; batch-only rescue starvation witness
AwaCanonicalDirtyMarks.tla     ;; -                                       ;; pass ;; wait-free dirty marks: no hot-path wait, no cycle
AwaCanonicalDirtyMarks.tla     ;; AwaCanonicalDirtyMarksOnConflict.cfg     ;; NoDeadlock is violated ;; v006 ON CONFLICT dirty-row deadlock witness
AwaCanonicalDirtyMarks.tla     ;; AwaCanonicalDirtyMarksIncident.cfg       ;; NoDeadlock is violated ;; 2026-09-12 production re-schedule deadlock witness
AwaCanonicalDirtyMarks.tla     ;; AwaCanonicalDirtyMarksIncidentWaitFree.cfg ;; pass ;; production interleavings under wait-free marks
AwaPartitionedQueueRouting.tla ;; -                                       ;; pass ;; partitioned queues route within one queue and shard
AwaPartitionedQueueRouting.tla ;; AwaPartitionedQueueRoutingBroken.cfg    ;; CorrelatedPartitionShardCoverage is (violated|equal to FALSE) ;; one hash for partition and shard leaves shards unused
AwaShardedPrune.tla            ;; -                                       ;; pass ;; queue prune matches ready and done rows by shard
AwaShardedPrune.tla            ;; AwaShardedPruneBroken.cfg               ;; NoPendingReadyDropped is violated ;; lane positions of two shards mistaken for one
AwaSegmentedStorageTrace.tla   ;; AwaSegmentedStorageTraceLostClaimAdvance.cfg ;; LostClaimAdvanceTraceIncomplete is violated ;; lost-claim-advance trace consumed
core/AwaCore.tla               ;; -                                       ;; pass ;; rescue, cancel and stale completion
core/AwaBatcher.tla            ;; -                                       ;; pass ;; completion batcher safety
core/AwaBatcher.tla            ;; AwaBatcherLiveness.cfg                  ;; pass ;; completion batcher resolves every request
races/AwaCbk.tla               ;; -                                       ;; pass ;; callback completion, timeout and heartbeat rescue
races/AwaCbk.tla               ;; AwaCbkLiveness.cfg                      ;; pass ;; a callback wait ends
races/AwaDispatchClaim.tla     ;; AwaDispatchClaimNew.cfg                 ;; pass ;; canonical claim rechecks availability
races/AwaDispatchClaim.tla     ;; AwaDispatchClaimOld.cfg                 ;; NoDuplicateClaim is violated ;; stale candidate claimed twice (#134)
races/AwaViewTrigger.tla       ;; -                                       ;; pass ;; versioned delete in the awa.jobs view trigger
races/AwaViewTrigger.tla       ;; AwaViewTriggerOld.cfg                   ;; AtMostOneStateChangePerVersion is violated ;; two callers both change one version (#132)
AwaRingMaintenance.tla         ;; -                                      ;; pass ;; rings turn and prune runs past endless hygiene and overlapping reads, across a change of leader
AwaRingMaintenance.tla         ;; AwaRingMaintenanceOneLoop.cfg          ;; Temporal property RingsKeepTurning was violated ;; one shared loop stops the rings
AwaRingMaintenance.tla         ;; AwaRingMaintenanceNoGate.cfg           ;; Temporal property PruneHappens was violated ;; overlapping reads keep prune out
AwaRingMaintenance.tla         ;; AwaRingMaintenanceSecondConn.cfg       ;; Temporal property PruneHappens was violated ;; waiting reads hold the connection prune needs
AwaRingMaintenance.tla         ;; AwaRingMaintenanceOrphan.cfg           ;; Temporal property ReadsResume was violated ;; the request of a gone leader holds reads back
AwaBoundedLockWaits.tla        ;; -                                      ;; pass ;; the bounded lock waits of parking and the unique-key sweep beside workers
AwaBoundedLockWaits.tla        ;; AwaBoundedLockWaitsNoTimeout.cfg       ;; NoUnboundedCycle is violated ;; without a lock_timeout parking deadlocks with a rescue
AwaAttemptGuard.tla            ;; -                                      ;; pass ;; the attempt guard holds its attempt beside closers, rescue, parking and prune
AwaAttemptGuard.tla            ;; AwaAttemptGuardNoReceipts.cfg          ;; pass ;; the same where attempts start as leases and closers take no key
AwaAttemptGuard.tla            ;; AwaAttemptGuardOthersEnd.cfg           ;; pass ;; a guard answers, and held for ever holds up no other attempt
AwaAttemptGuard.tla            ;; AwaAttemptGuardNoReceiptsOthersEnd.cfg ;; pass ;; the same without receipts
AwaAttemptGuard.tla            ;; AwaAttemptGuardLiveness.cfg            ;; pass ;; prune and parking get through beside a held guard
AwaAttemptGuard.tla            ;; AwaAttemptGuardNoReceiptsLiveness.cfg  ;; pass ;; the same without receipts
AwaAttemptGuard.tla            ;; AwaAttemptGuardNoKey.cfg               ;; HeldIsCurrent is violated ;; without the key a receipt closes under the guard
AwaAttemptGuard.tla            ;; AwaAttemptGuardNoRow.cfg               ;; HeldIsCurrent is violated ;; without the row lock a rescue ends a guarded lease
AwaAttemptGuard.tla            ;; AwaAttemptGuardMaterializeNoKey.cfg    ;; HeldIsCurrent is violated ;; a receipt materialized without the key is rescued under the guard
AwaAttemptGuard.tla            ;; AwaAttemptGuardParkNoKey.cfg           ;; Action property RefusalIsTrue is violated ;; the guard refuses a current attempt that parking moved
AwaAttemptGuard.tla            ;; AwaAttemptGuardWaitForRow.cfg          ;; Temporal property GuardAnswers was violated ;; waiting for the row deadlocks with a closer that deletes the lease first
AwaAttemptGuard.tla            ;; AwaAttemptGuardKeepAll.cfg             ;; Temporal property OthersPrune was violated ;; the lookup keeps its table locks and prune stops
AwaAttemptGuard.tla            ;; AwaAttemptGuardKeepParent.cfg          ;; Temporal property ParkingRuns was violated ;; a row lock taken through the leases parent stops parking
AwaAttemptGuard.tla            ;; AwaAttemptGuardRescueWaits.cfg         ;; Temporal property OthersEnd was violated ;; a rescue that waits for guarded rows holds up its batch
AwaDrainQueue.tla              ;; -                                      ;; pass ;; a drain cancels every job that was there and none that came later
AwaDrainQueue.tla              ;; AwaDrainQueueNoBound.cfg               ;; NewLeftAlone is violated ;; available jobs without the job ID bound (#1066)
AwaDrainQueue.tla              ;; AwaDrainQueueWaitingLast.cfg           ;; OldIsDrained is violated ;; a callback times out before the drain reaches waiting jobs (#1066)
AwaDrainQueue.tla              ;; AwaDrainQueueOneLook.cfg               ;; OldIsDrained is violated ;; the drain skips a job whose promotion is open
AwaDrainQueue.tla              ;; AwaDrainQueueById.cfg                  ;; RunningLeftAlone is violated ;; cancelling the skipped jobs by ID reaches one that a worker has claimed
AwaDrainQueue.tla              ;; AwaDrainQueueWaitingById.cfg           ;; RunningLeftAlone is violated ;; cancelling waiting jobs by ID reaches one that its callback has resumed
core/AwaHeartbeatTiming.tla    ;; -                                      ;; pass ;; 55 seconds without a connection cost no live attempt
core/AwaHeartbeatTiming.tla    ;; AwaHeartbeatTimingSlow.cfg             ;; pass ;; nor do 30 seconds without one and 20 of slower waits
core/AwaHeartbeatTiming.tla    ;; AwaHeartbeatTimingNoRetry.cfg          ;; NoLiveRescue is violated ;; a failed pass is followed by a whole interval of rest (#1073)
core/AwaHeartbeatTiming.tla    ;; AwaHeartbeatTimingWaitAgain.cfg        ;; NoLiveRescue is violated ;; each write of a pass waits out the pool timeout
core/AwaHeartbeatTiming.tla    ;; AwaHeartbeatTimingTooLong.cfg          ;; NoLiveRescue is violated ;; a minute without a connection
AwaReadyBodyJoins.tla          ;; -                                      ;; pass ;; leases and terminal rows find their own ready row after aging, moves, retries and cancels
AwaReadyBodyJoins.tla          ;; AwaReadyBodyJoinsByPriority.cfg        ;; LeaseFindsItsBody is violated ;; matching a lease on its claimed priority (#969)
AwaReadyBodyJoins.tla          ;; AwaReadyBodyJoinsBySeq.cfg             ;; LeaseFindsItsBody is violated ;; two lanes share a lane_seq
AwaReadyBodyJoins.tla          ;; AwaReadyBodyJoinsTombstoned.cfg        ;; LeaseFindsItsBody is violated ;; a moved job matches the copy it left
AwaReadyBodyJoins.tla          ;; AwaReadyBodyJoinsDoneByPriority.cfg    ;; DoneFindsItsBody is violated ;; an older writer stored the claimed priority
AwaReadyBodyJoins.tla          ;; AwaReadyBodyJoinsLiveFirst.cfg         ;; DoneFindsItsBody is violated ;; a cancelled moved job finds the body of its first run
protocol/AwaExtended.tla       ;; AwaExtendedFleet.cfg                   ;; pass ;; two instances on one queue: failover, rescue and abandonment
protocol/AwaExtended.tla       ;; AwaExtendedQueues.cfg                  ;; pass ;; one instance and all three jobs: permits and overflow between queues
protocol/AwaExtended.tla       ;; AwaExtendedDrain.cfg                   ;; pass ;; two instances and one retried job: drains end and slots come back
protocol/AwaExtended.tla       ;; AwaExtendedOverflow.cfg                ;; pass ;; a queue that needs an overflow permit gets one
protocol/AwaExtended.tla       ;; AwaExtendedHungHandlers.cfg             ;; pass ;; rescued hung handlers release their capacity
protocol/AwaExtended.tla       ;; AwaExtendedHungHandlersNoDrop.cfg       ;; Temporal property RescuedSlotsReleased was violated ;; a hung handler keeps its capacity
'

failures=0
total=0

run_entry() {
    spec=$1
    cfg=$2
    expect=$3
    desc=$4
    total=$((total + 1))
    case "$spec" in
        */*) dir=${spec%/*} ;;
        *) dir=storage ;;
    esac

    label="$spec"
    [ "$cfg" != "-" ] && label="$spec / $cfg"
    log=$(mktemp)

    if [ "$cfg" = "-" ]; then
        "$SCRIPT_DIR/run-tlc.sh" "$dir/${spec##*/}" >"$log" 2>&1
    else
        "$SCRIPT_DIR/run-tlc.sh" "$dir/${spec##*/}" "$dir/$cfg" >"$log" 2>&1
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
