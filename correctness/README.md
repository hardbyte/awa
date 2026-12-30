# Awa Correctness Models

This directory contains TLA+ correctness models for the Awa worker runtime.

It contains small TLA+ models for the coordination protocol behind the worker runtime. The goal is to check the concurrency invariants that are easy to miss with integration tests:

- a rescued or cancelled job cannot be finalized by a stale worker
- graceful shutdown stops new claims before drain and keeps heartbeat alive
- a non-abandoned running job always has reserved capacity
- weighted overflow never exceeds the global cap
- a contending queue eventually receives overflow capacity under the modeled fairness assumptions
- drain timeout / abandonment is modeled explicitly so shutdown-to-zero behavior can be explored without violating the safety invariants

What is modeled:

- abstract job states
- explicit attempt / lease identity for running attempts
- two worker instances with separate local state and shared database-facing job state
- worker ownership plus a separate per-instance in-flight task registry
- reservation vs claim vs execution as separate protocol stages
- service lifecycles for dispatchers, heartbeat, and maintenance
- leader failover for maintenance
- abstract heartbeat freshness and deadline expiry
- guarded finalize rejection for stale completions
- bounded batch reservations per worker
- lightweight per-instance, per-queue dispatch budgets
- local permits plus weighted overflow permits with derived contention
- drain timeout that can abandon jobs mid-drain so another instance must recover them

What is intentionally not modeled:

- SQL text / `SKIP LOCKED`
- LISTEN/NOTIFY wakeups
- Python bridge details
- real-time token bucket math for rate limiting
- unbounded retry histories; `AwaExtended` caps attempts so TLC can close the state graph
- ready-body identity. Job bodies are abstract, so the rescue liveness property `RecoverableAbandoned(j) ~> jobState[j] # "running"` does not cover an attempt that an older release's aging race left with two equally plausible bodies; rescue skips such an attempt and logs it on every pass.
- full advisory-lock mechanics; leadership is an abstract exclusive token
- exact permit identity per task attempt; the model is job-centric and approximates task-held capacity closely enough to check the protocol invariants
- **general priority fairness and starvation.** The focused `AwaClaimLaneScheduling` check covers one high/low lane-selection trace, not general scheduling fairness. Priority is a scheduling heuristic, not a safety invariant — all formal invariants (NoDuplicateClaim, TaskLeaseBounded, RunningHasPermit, etc.) are independent of dispatch order. Cross-priority fairness is enforced by the maintenance leader's priority aging task (see ADR-005)
- **MVCC, vacuum, and storage reclamation.** The models do not attempt to represent Postgres heap cleanup, autovacuum timing, or horizon pinning from long-lived snapshots. Those are operational/performance concerns rather than protocol-safety invariants, and are covered by runtime benchmarks instead

## Files

- `AwaCore.tla` / `AwaCore.cfg`: focused model for rescue, admin cancel, and stale completion protection
- `storage/AwaFinalizeReconnect.tla` and its three configs: saved finalize requests, database commit versus client acknowledgement, lost responses, rescue/reclaim and transactional follow-ups. The passing config rejects replays against a newer lease and permits one durable finalize/follow-up. Negative witnesses remove the lease fence or place the follow-up after client acknowledgement. This checks replay safety, not retry deadlines, shutdown or eventual recovery.
- `storage/AwaStagedFollowUps.tla` and its six configs: ADR-046 handler-staged follow-ups. Two jobs whose attempts stage a nondeterministic key, a lease-guarded completion that inserts the staged follow-ups in the same step, lost acknowledgements and finalize retries, rescue and reclaim, external completion, and release of a key's unique claim. The passing config checks that every follow-up traces to a committed handler completion of the attempt that staged it, that at most one row holds each key, and that every committed completion has its follow-up or a row holding its key. Negative witnesses insert before completion, insert in a separate transaction, drop the lease guard, drain the staged follow-ups on the first finalize attempt, and send a staging job down the batched path. `AtMostOneCompletion` and `UniqueKeyExclusive` hold by construction (only the guarded commit completes a job, and every insert goes through the deduplicating step); they are sanity checks on the model, not witnesses against the code. This checks atomicity and deduplication, not deadlock freedom or retry deadlines.
- `storage/AwaJobOutput.tla` and its six configs: ADR-048 retained job output. One job whose attempts record a nondeterministic output, then complete or fail under a lease guard; completion sent on the batched or direct path, with lost acknowledgements and finalize retries; rescue and reclaim; external completion with or without an output. The passing config checks that a stored output traces to the committing attempt and equals what it sealed (or to the external completion), that nothing a rescued attempt sealed is ever published, that only completed jobs have an output, that an error entry's output belongs to the failed attempt that wrote it, and that every committed completion whose attempt sealed an output stored it. Negative witnesses write the output when it is recorded, write it after the commit in a separate step, drain it on the first finalize send, drop it on the batched path, and drop the lease guard. Outputs never interact across jobs, and a flush split by output size commits in one transaction, so one job with three leases covers the races; the model does not cover which error entries keep their output (only the latest does), which the integration tests check.
- `storage/AwaClaimLaneScheduling.tla`: fixed two-lane selection after a committed partial claim; includes an expected counterexample for the skipped-advance policy. The check assumes the post-commit advance succeeds.
- `storage/AwaSegmentedStorage.tla` / `storage/AwaSegmentedStorage.cfg`: focused segmented-storage model covering `ready_entries`, `deferred_jobs`, `ready_tombstones`, live `leases` including `waiting_external`, optional `attempt_state`, `done_entries`, `dlq_entries`, queue-local append/claim cursors, and segment rotation/prune safety for ready, tombstone, lease, terminal, and claim families. Heartbeat freshness lives on non-waiting leases, matching the Rust implementation. DLQ modelling covers both executor-side `FailToDlq` and admin-side `MoveFailedToDlq`, plus `RetryFromDlq` (with `run_lease` reset) and `PurgeDlq`. See [`storage/MAPPING.md`](storage/MAPPING.md) for the TLA+ ↔ Rust correspondence table.
- `storage/AwaSegmentedStorageInterleavings.cfg`: alternate two-worker config for the same segmented-storage spec, used to exercise stale completion and waiting/resume interleavings without changing the base safety model
- `storage/AwaSegmentedStorageRaces.tla` / `storage/AwaSegmentedStorageRaces.cfg` / `storage/AwaSegmentedStorageRacesSafe.cfg`: focused race-exposure spec that splits `Claim` into `BeginClaim` / `CommitClaim` to model the claim path's cursor-read-without-lock behaviour. The race config produces a counterexample trace (claim snapshots segment, rotate+prune fire, commit lands lease in pruned segment — simultaneously the claim-vs-rotate race and the prune check-then-act race). The safe config uses a checked commit and passes. Production uses CAS on ring state plus child-partition locks and busy checks, not `FOR SHARE` on `lease_ring_state` — see `storage/MAPPING.md` for the full analysis.
- `storage/AwaShardedPrune.tla` / `storage/AwaShardedPrune.cfg` / `storage/AwaShardedPruneBroken.cfg`: focused ADR-025 regression model for queue-ring prune across enqueue shards. The passing config requires ready rows to match done rows by `(enqueue_shard, lane_seq)` before prune can drop a sealed queue slot. The broken config intentionally ignores `enqueue_shard` and produces the historical counterexample: shard 0 has a done row at `lane_seq = 1`, shard 1 still has a pending ready row at `lane_seq = 1`, and broken prune drops both.
- `storage/AwaPartitionedQueueRouting.tla` / `storage/AwaPartitionedQueueRouting.cfg` / `storage/AwaPartitionedQueueRoutingBroken.cfg`: focused ADR-031 routing model for `PartitionedQueue`. Partitioned queues remain client-side routing over ordinary Awa queues, so this spec checks the refinement boundary above storage: abstract key hashes route to their selected partition, the same base hash still determines the enqueue shard inside that partition, lane sequence identity stays scoped to `(partition, shard)`, and the configured hash domain reaches every shard from every partition. The broken config reuses the base hash modulo at both routing levels and demonstrates the correlated-hash defect.
- `storage/AwaStorageLockOrder.tla` / `storage/AwaStorageLockOrder.cfg` / `storage/AwaStorageLockOrderDeadlockDemo.cfg` / `storage/AwaStorageLockOrderOldStripedClaimDeadlock.cfg` / `storage/AwaStorageLockOrderOldLaneProvisioningDeadlock.cfg` / `storage/AwaStorageLockOrderPrepareQueue.cfg` / `storage/AwaStorageLockOrderPrepareQueueNumeric.cfg` / `storage/AwaStorageLockOrderOldReEnqueueUniqueDeadlock.cfg` / `storage/AwaStorageLockOrderOldRowOrderClaimPassDeadlock.cfg` / `storage/AwaStorageLockOrderCompletionFollowUpDeadlock.cfg`: lock-ordering protocol spec. Models each storage-engine transaction (enqueue, first enqueue to a new lane, enqueue and re-enqueue of jobs with unique keys, a pass of unique-claim changes in key order, prepare queue, claim, complete, close-receipt, the stale-heartbeat and deadline rescue transactions including their receipt sweep and the exhausted attempt's terminal insert, ensure-running, cancel, rotate, and prune) as an ordered sequence of Postgres lock acquisitions with a shared/exclusive compatibility matrix. The striped enqueue and queue preparation paths take multiple physical queue lanes in the same string order; the current striped runtime claim path takes at most one physical stripe per transaction. Checks `NoDeadlock` via a waits-for cycle detector. The numeric-order preparation witness uses `q#2` and `q#10` to expose the order inversion; the other demo configs check the detector, the historical striped claim plan, and the historical `QueueStorage` lane-provisioning order (provisioning lock before the `queue_lanes` row). The first enqueue to a new lane takes its `queue_lanes` row, then its provisioning lock, then its enqueue lock, in every producer. The passing config checks the protocol in which a queue-storage transaction changes unique claims in one pass, in key order, before any lane. A completion that enqueues ADR-029 follow-ups is a known exception, with a second pass for the follow-ups' keys; `CompleteWithFollowUpPlan` is outside `Next`. The unique demo configs check the old lane-first re-enqueue and row-order claim pass, and the follow-up completion gap.
- `storage/AwaUniqueClaimLockOrder.tla` and its six configs: focused row-level lock-order checks for unique claims before enqueue-lane reservations, sorted multi-key claim acquisition, and queue-ring state before terminal-table locks in counter rebuild and reset. Each safe plan has a matching old-order deadlock witness.
- `storage/AwaRotationCadence.tla`: observed fill-age and physical-storage scheduling, with eventual drain under stable leadership and fair ticks/prune opportunities. Negative configurations demonstrate allocated empty heaps, old age clocks, and sampled-target overshoot.
- `storage/AwaCanonicalUniqueRescue.tla` / `storage/AwaCanonicalUniqueRescue.cfg` / `storage/AwaCanonicalUniqueRescueQueueStorage.cfg` / `storage/AwaCanonicalUniqueRescueBatchOnly.cfg`: focused model for rescue versus the unique-claim rule. A unique job with a pending-only `unique_states` mask is stuck running while a duplicate holds the claim; the batched rescue is blocked forever (BatchOnly config: expected `Convergence` liveness counterexample — the production wedge fixed in 0.6.1), while the canonical per-row fallback (main config) and queue storage's single settle pass (QueueStorage config) rescue the innocent job and cancel the superseded one (both pass, `ClaimConsistency` holds in all three).
- `storage/AwaCanonicalDirtyMarks.tla` / `storage/AwaCanonicalDirtyMarks.cfg` / `storage/AwaCanonicalDirtyMarksOnConflict.cfg`: lock-wait model for the canonical engine's admin dirty-key triggers, which run inside every `jobs_hot` / `scheduled_jobs` mutation. Plans are two application transactions that enqueue and lock an application row in opposite orders, and two worker completions whose ADR-029 follow-up enqueues touch two queues in opposite orders. The `OnConflict` config keeps the v006 `INSERT ... ON CONFLICT DO NOTHING` semantics (a keyed dirty row that blocks on another transaction's uncommitted insert) and is the expected `NoDeadlock` counterexample for the application pair. `AwaCanonicalDirtyMarksIncident.cfg` selects the 2026-09-12 production plans instead: two `Snooze` re-schedules in one queue, whose CTE fires the jobs_hot DELETE trigger and then the scheduled_jobs INSERT trigger (queue then kind, twice), plus a claim UPDATE that marks only the queue; with the drain deleting the queue row between one re-schedule's two triggers the pair acquires queue and kind in opposite orders and `NoDeadlock` is violated, exactly as the production log shows. `AwaCanonicalDirtyMarksIncidentWaitFree.cfg` and the main config model the v046 append-only marks (no unique index, plain INSERT) and pass `NoDeadlock` plus `HotPathMarksNeverWait`.
- `storage/AwaStorageTransition.tla` / `storage/AwaStorageTransition.cfg` / `storage/AwaStorageTransitionCurrentGate.cfg` / `storage/AwaStorageTransitionMigrate07Ungated.cfg`: focused model for the 0.5.x-to-0.6 storage transition control plane, extended with the 0.7 migrate gate (ADR-037). `Migrate07` only fires on a finalized or effectively fresh cluster, and `Migrate07OnlyOnQuiescedCanonical` asserts that a 0.7 migration never lands while canonical work or a canonical-only runtime is live; the ungated config is its expected-counterexample witness. The desired config matches the v014 entry gate and v040 finalization gate: a live queue-storage target is required before routing flips, while drained pre-flip runtimes may remain idle through finalization and the additive 0.7 migrations. The `CurrentGate` config remains the historical pre-v014 capability-only regression witness.
- `storage/AwaSegmentedStorageTrace.tla` / `storage/AwaSegmentedStorageTrace.cfg` / `storage/AwaSegmentedStorageTraceReceiptRescue.cfg` / `storage/AwaSegmentedStorageTraceRescueToDlq.cfg` / `storage/AwaSegmentedStorageTraceRescueToTerminal.cfg` / `storage/AwaSegmentedStorageTraceCallbackTimeoutToTerminal.cfg` / `storage/AwaSegmentedStorageTraceLostClaimAdvance.cfg` / `storage/AwaSegmentedStorageTraceRunningCancel.cfg` / `storage/AwaSegmentedStorageTraceReceiptOnlyCancel.cfg` / `storage/AwaSegmentedStorageTraceCallbackWait.cfg` / `storage/AwaSegmentedStorageTraceDlqRetry.cfg` / `storage/AwaSegmentedStorageTraceDlqPurge.cfg` / `storage/AwaSegmentedStorageTraceBroken.cfg`: trace-validation harness. Takes hand-transcribed sequences of queue-storage runtime events and verifies each transition is accepted by the storage spec. Current positive traces cover snooze, receipt rescue, an exhausted rescue dead-lettering or failing, running cancel, receipt-only cancel, callback wait/resume, DLQ retry, and DLQ purge. A deliberately-broken variant trips deadlock at traceIdx = 2 to confirm the checker rejects invalid sequences.
- `storage/AwaSessionAdvisoryLock.tla` and its five configs: session advisory locks held on pooled connections. Workers check connections out of a two-connection pool and either run a PL/pgSQL helper that takes the lock, works and unlocks (`set_sequence_next`, the enqueue-head trigger's block allocation, and on 0.7 `enqueue_ring_cursor`), or run a Rust holder that takes it, works and unlocks (the maintenance leader, the batch-operation runner, and on 0.6 the migration runner). A helper can raise an ordinary error in its work, or `query_canceled` while it waits, just after the lock is granted (Postgres checks for interrupts there), or in its work; an `EXCEPTION` handler runs only for an error raised inside its block that matches a condition it names. A Rust holder's future can be dropped while its lock request, work or unlock is in flight, and its unlock can fail. The passing config takes the lock inside the block, names `OTHERS` and `query_canceled`, and closes a Rust holder's connection unless its unlock succeeded, and checks that no pooled connection holds the lock, that the lock stays exclusive, and, through TLC's deadlock check, that no worker waits for a lock nobody will release. Negative witnesses drop `query_canceled` from the handler (the released helpers), take the lock before the handler's block, drop `OTHERS`, and return a dropped holder's connection to the pool. One lock key, re-entrant counts per session, and a handler that unlocks only a lock its session holds (the `pg_locks` check); transaction-scoped locks are not modelled.
- `storage/AwaDeadTupleContract.tla` / `storage/AwaDeadTupleContract.cfg`: static architectural contract for table reclaim kinds, hot mutation surfaces, and partition-truncate wiring.
- `storage/AwaParkedSlots.tla` and `storage/AwaParkedAttempts.tla` with their configs: ADR-058 parked slots. The first moves the unclaimed rows of one lane between ring and parked slots against claims, cancels and prune. The second moves one running attempt against the calls that end it, its heartbeat and prune; its `ByPriority` config is the counterexample of #969.
- `storage/AwaCancelLanes.tla` and its three configs: a cancel of one job that is promoted, moved between ready lanes, claimed and retried meanwhile. `AnyLane` takes the job from a lane whose claim head the cancel doesn't hold, and the job is both cancelled and run. `OneLook` doesn't look again after a miss, and reports a waiting job as gone.
- `storage/AwaDrainQueue.tla` and its six configs: `drain_queue` beside enqueues, promotion, callbacks and claims. It must cancel every job that was there and that no worker took, and none that came later or that runs. `NoBound` and `WaitingLast` are the faults of #1066, and `OneLook` misses a job whose promotion is open, and `ById` cancels it even when a worker has claimed it by then. `WaitingById` cancels a job that its callback has resumed.
- `core/AwaHeartbeatTiming.tla` and its five configs: when heartbeat passes run against `heartbeat_staleness` while the pool has no connection, at the default settings. `NoRetry` is #1073.
- `storage/AwaClaimSlotClosure.tla` and its five configs: the closures of compact claims against the two counts that claim prune compares. The passing config checks that every claim is closed once, in its own slot, whichever of completion, rescue and parking gets there first. The four others close a claim twice, in another slot or after it is gone, and prune drops a running attempt or a rescue runs a finished one again.
- `storage/AwaUniqueClaimLifetime.tla` and its seven configs: ADR-057 lifetime of a unique key, from enqueue through prune, with periods, failed jobs carried forward or moved to the DLQ, retries and two concurrent sweeps.
- `storage/AwaFleetRateShares.tla` and its five configs: ADR-056 shares of a fleet rate limit as runtimes join, stop and crash, in ticks of the snapshot interval. The late-snapshot config shows the limit exceeded by a live runtime that has stopped publishing, and the silence configs that the limit holds when they all stop, but only if none then raises its share.
- `storage/AwaRingMaintenance.tla` and its five configs: ADR-051 liveness of the queue ring. Rotation and prune go on while a hygiene branch never ends and admin reads overlap without a pause, across a change of leader, and reads held back by the prune gate always resume.
- `storage/AwaBoundedLockWaits.tla` and its two configs: the locks of `park_lane`, `park_attempts` and the unique-key sweep, which follow no global order, beside the transactions they meet. A cycle may form, but only one that a `lock_timeout` ends.
- `storage/AwaAttemptGuard.tla` and its fourteen configs: the attempt guard of ADR-042 beside completion, rescue, parking, materialization, claim and prune, with an application that may never commit.
- `storage/AwaReadyBodyJoins.tla` and its six configs: the columns by which a lease and a terminal row find their job's ready row, with aged claims, priority moves, retries and cancels. `ByPriority` is #969.
- `AwaExtended.tla` / `AwaExtended.cfg`: multi-instance model for shutdown sequencing, split permit/claim/execute stages, leader failover, weighted overflow capacity, bounded batch behavior, abstract rate limiting, and post-timeout abandonment / recovery
- `AwaBatcher.tla` / `AwaBatcher.cfg` / `AwaBatcherLiveness.cfg`: completion batcher model verifying that the async batched completion path (handler → batcher buffer → DB flush) preserves lease-guarded finalization, at-most-once completion, and no-loss-on-shutdown, including the direct fallback path after batcher failure
- `AwaCbk.tla` / `AwaCbk.cfg` / `AwaCbkLiveness.cfg`: external callback resolution model for the three-way race between complete/fail, timeout rescue, and heartbeat rescue with Postgres row-lock semantics
- `AwaDispatchClaim.tla` / `AwaDispatchClaimOld.cfg` / `AwaDispatchClaimNew.cfg`: focused dispatcher-claim model; includes retry cycles so `attempt > 1` is exercised as a legitimate path; the old config intentionally fails the `NoDuplicateClaim` invariant and the new config re-checks availability at claim time — matching the production dispatch query's `WHERE state = 'available'` guard in both the subquery and the UPDATE
- `AwaViewTrigger.tla` / `AwaViewTrigger.cfg` / `AwaViewTriggerOld.cfg`: INSTEAD OF UPDATE trigger concurrency model for the `awa.jobs` UNION ALL view; the trigger implements UPDATE as DELETE + INSERT for cross-table moves, and the v006 fix adds a version check (state, run_lease, callback_id) on the DELETE so concurrent callers can't both succeed on state-changing operations; the old config models the v001 bug from #132
- `AwaCron.tla` / `AwaCron.cfg` / `AwaCronLiveness.cfg`: cron double-fire prevention under leader failover with CAS on `last_enqueued_at`
- `Dockerfile`: Docker-first TLC environment
- `run-tlc.sh`: convenience wrapper for running TLC from the repo root

## Running TLC

From the repository root:

Passing configs:

```bash
./correctness/run-tlc.sh core/AwaCore.tla
./correctness/run-tlc.sh core/AwaBatcher.tla
./correctness/run-tlc.sh core/AwaBatcher.tla core/AwaBatcherLiveness.cfg
./correctness/run-tlc.sh protocol/AwaExtended.tla
./correctness/run-tlc.sh races/AwaCbk.tla
./correctness/run-tlc.sh races/AwaCbk.tla races/AwaCbkLiveness.cfg
./correctness/run-tlc.sh races/AwaCron.tla
./correctness/run-tlc.sh races/AwaCron.tla races/AwaCronLiveness.cfg
./correctness/run-tlc.sh races/AwaDispatchClaim.tla races/AwaDispatchClaimNew.cfg
./correctness/run-tlc.sh races/AwaViewTrigger.tla
./correctness/run-tlc.sh storage/AwaSegmentedStorage.tla
./correctness/run-tlc.sh storage/AwaSegmentedStorage.tla storage/AwaSegmentedStorageInterleavings.cfg
./correctness/run-tlc.sh storage/AwaSegmentedStorageRaces.tla storage/AwaSegmentedStorageRacesSafe.cfg
./correctness/run-tlc.sh storage/AwaSegmentedStorageRaces.tla storage/AwaSegmentedStorageRacesMultiWorker.cfg
./correctness/run-tlc.sh storage/AwaDeadTupleContract.tla
./correctness/run-tlc.sh storage/AwaStorageLockOrder.tla
./correctness/run-tlc.sh storage/AwaStorageTransition.tla
./correctness/run-tlc.sh storage/AwaCanonicalDirtyMarks.tla
./correctness/run-tlc.sh storage/AwaCanonicalDirtyMarks.tla storage/AwaCanonicalDirtyMarksIncidentWaitFree.cfg
./correctness/run-tlc.sh storage/AwaShardedPrune.tla
./correctness/run-tlc.sh storage/AwaPartitionedQueueRouting.tla
```

Expected counterexample or positive-witness configs:

```bash
./correctness/run-tlc.sh races/AwaDispatchClaim.tla races/AwaDispatchClaimOld.cfg
./correctness/run-tlc.sh races/AwaViewTrigger.tla races/AwaViewTriggerOld.cfg
./correctness/run-tlc.sh storage/AwaSegmentedStorageRaces.tla storage/AwaSegmentedStorageRaces.cfg
./correctness/run-tlc.sh storage/AwaSegmentedStorageTrace.tla
./correctness/run-tlc.sh storage/AwaSegmentedStorageTrace.tla storage/AwaSegmentedStorageTraceReceiptRescue.cfg
./correctness/run-tlc.sh storage/AwaSegmentedStorageTrace.tla storage/AwaSegmentedStorageTraceLostClaimAdvance.cfg
./correctness/run-tlc.sh storage/AwaSegmentedStorageTrace.tla storage/AwaSegmentedStorageTraceRunningCancel.cfg
./correctness/run-tlc.sh storage/AwaSegmentedStorageTrace.tla storage/AwaSegmentedStorageTraceReceiptOnlyCancel.cfg
./correctness/run-tlc.sh storage/AwaSegmentedStorageTrace.tla storage/AwaSegmentedStorageTraceCallbackWait.cfg
./correctness/run-tlc.sh storage/AwaSegmentedStorageTrace.tla storage/AwaSegmentedStorageTraceDlqRetry.cfg
./correctness/run-tlc.sh storage/AwaSegmentedStorageTrace.tla storage/AwaSegmentedStorageTraceDlqPurge.cfg
./correctness/run-tlc.sh storage/AwaSegmentedStorageTrace.tla storage/AwaSegmentedStorageTraceBroken.cfg
./correctness/run-tlc.sh storage/AwaPartitionedQueueRouting.tla storage/AwaPartitionedQueueRoutingBroken.cfg
./correctness/run-tlc.sh storage/AwaStorageLockOrder.tla storage/AwaStorageLockOrderDeadlockDemo.cfg
./correctness/run-tlc.sh storage/AwaStorageLockOrder.tla storage/AwaStorageLockOrderOldStripedClaimDeadlock.cfg
./correctness/run-tlc.sh storage/AwaStorageLockOrder.tla storage/AwaStorageLockOrderOldLaneProvisioningDeadlock.cfg
./correctness/run-tlc.sh storage/AwaCanonicalDirtyMarks.tla storage/AwaCanonicalDirtyMarksOnConflict.cfg
./correctness/run-tlc.sh storage/AwaCanonicalDirtyMarks.tla storage/AwaCanonicalDirtyMarksIncident.cfg
./correctness/run-tlc.sh storage/AwaStorageTransition.tla storage/AwaStorageTransitionCurrentGate.cfg
./correctness/run-tlc.sh storage/AwaShardedPrune.tla storage/AwaShardedPruneBroken.cfg
```

The whole suite — every config with its expected outcome (clean pass, expected counterexample, or trace witness) — runs with one command, which CI runs on `main`, on pull requests that change a model or have the `full-ci` label, and every week:

```sh
./correctness/run-tlc-suite.sh
```

Adding a model means adding one line to the table in that script. A model outside `storage/` is named with its directory.

Two sets are too slow for it. `scripts/check-cron-models.sh` runs the cron models, in the weekly workflow and the release gate. `protocol/AwaExtended.cfg` does not finish; the suite runs the four smaller configs that split it ([protocol](protocol/README.md)) and the `AwaExtendedHungHandlers` ones.

The `AwaSegmentedStorageTrace*` positive configs intentionally assert a `TraceIncomplete` invariant. A valid trace reaches the end and violates that invariant; a broken trace deadlocks at the first invalid step. The `Old`, `Broken`, `DeadlockDemo`, and `CurrentGate` configs are historical regression witnesses and should keep producing the named counterexamples.

`AwaExtended` is the broadest state-space model. For local validation, prefer running it with TLC parallel workers, for example:

```bash
docker build -t awa-tlaplus -f correctness/Dockerfile correctness
docker run --rm -v "$PWD/correctness:/work" awa-tlaplus \
  -workers auto \
  -config /work/protocol/AwaExtended.cfg \
  /work/protocol/AwaExtended.tla
```

The focused models above are the release-critical executable regression suite for the concrete storage, callback, cron, trigger, and transition bugs. The full `AwaExtended` run is too large to close on typical developer hardware; `AwaExtendedFleet`, `Queues`, `Drain` and `Overflow` split it.

Or directly:

```bash
docker build -t awa-tlaplus -f correctness/Dockerfile correctness
docker run --rm -v "$PWD/correctness:/work" awa-tlaplus \
  -config /work/protocol/AwaExtended.cfg /work/protocol/AwaExtended.tla
```

## Blood versions

[`blood/`](blood/README.md) has Blood versions of two models, `AwaUniqueClaimLifetime` and `AwaAttemptGuard`. They are an experiment: the TLA+ models stay the reference, and CI checks the Blood ones in a workflow of their own.

## Model Notes

`AwaCore` is the smallest useful model. It now encodes a minimal lease-guarded finalization protocol:

- `Claim` increments a durable `lease`
- `StartTask` snapshots that lease into `taskLease`
- `FinalizeAccepted` requires `taskLease = lease`
- `FinalizeRejected` models the late-completion cleanup path after rescue, cancel, or reclaim

That maps much more closely to the Rust `run_lease` guard than the older owner-only core model.

Like the extended model, the core model bounds lease growth (`MaxLease == 2`) so TLC explores a finite reclaim/finalize surface instead of an unbounded loop.

`AwaExtended` adds:

- `Instances = {"i1", "i2"}` with per-instance `inFlight`, `taskLease`, `cancelRequested`, `rateBudget`, and service lifecycles
- shared database-facing job state via `jobState`, `attempt`, `lease`, and `dbOwner`
- `dispatchersAlive`, `heartbeatAlive`, `maintenanceAlive`, and `shutdownPhase = "running" | "stop_claim" | "draining" | "stopped"`
- `permitHolder[j]` / `permitKind[j]` distinct from execution ownership
- `heartbeatFresh[j]` and `deadlineExpired[j]`
- `leader` as the abstract maintenance lease holder
- local permit floors via `MinWorkers`
- weighted overflow via `Weight`, `GlobalOverflow`, and derived queue contention
- `BatchMax` and per-runtime `rateBudget[i][q]` as bounded abstractions of dispatcher batching and queue-level rate limiting. Multiple dispatcher claimers inside one runtime refine this same abstraction: they share the runtime's worker permits and queue rate limiter, so they increase claim parallelism without increasing modeled capacity.
- `DeferredRowsIdle`, which captures the hot/deferred storage split by requiring `retryable` jobs to have no live owner, permit, or in-flight task
- `DrainTimeout(i)`, `Abandoned(j)`, and `RecoverableAbandoned(j)` so one instance can abandon a running or claimed attempt and another still-running instance must rescue it
- rescue that spends the attempt budget (#546): a rescued attempt goes to `retryable` while attempts remain and `failed` once it was the last, and a handler may only finalize `retryable` with attempts left. The claim action has no attempt check, as in the Rust claim path, so `RetryHasBudget` (every waiting job has attempts left) is what keeps attempts bounded; with rescue always retrying it is violated
- `rescuedSlot[i][j]`, the worker slot a rescued attempt's still-running handler keeps on its instance, counted in capacity, and `DropRescuedHandler(i, j)`, the worker dropping that handler well past its deadline. `RescuedSlotsReleased` checks the slot comes back. `AwaExtendedHungHandlers.cfg` checks it on one job under `HungHandlerSpec`, where a rescued handler may never return; `AwaExtendedHungHandlersNoDrop.cfg` turns dropping off and is the expected counterexample for the runtime before #546, in which a hung handler held the queue's only slot forever

To keep the state graph finite, `AwaExtended` bounds attempts with `MaxAttempts == 2`. Admin cancel remains covered in `AwaCore`; the extended model is deliberately focused on the shutdown / rescue / permit / fairness protocol rather than re-exploring the full cancel surface.

`AwaSegmentedStorage` focuses on the storage split behind the vacuum-aware runtime direction rather than the full worker lifecycle protocol. It treats `ready_entries` as runnable queue records, `deferred_jobs` as the promoted backlog family, `leases` as the live claim surface including `waiting_external`, `attempt_state` as an optional per-attempt mutable row, and `done_entries` as reclaimable completion history. It also models `lane_state` with explicit append/claim cursors and a gap-skipping claim advance. The key invariants are that `attempt_state` can only exist for live leases, waiting is a lease state rather than a separate table, deferred jobs hold no live runtime state, and ready/lease/terminal/claim segments cannot be pruned while they still own live rows.

`AwaShardedPrune` covers the cross-shard prune property that the lifecycle model deliberately abstracts away: `lane_seq` values are only unique within an `enqueue_shard`, so any ready/done anti-join used for queue-slot prune must include `enqueue_shard`. The passing config checks the fixed predicate; the broken config remains as a regression witness.

`AwaPartitionedQueueRouting` covers the client-side routing layer introduced by ADR-031. It does not add a storage family: each partition is still an ordinary Awa queue covered by `AwaSegmentedStorage`. The model treats keys as abstract base hash values, derives the storage shard as `h % ShardCount`, derives the partition from a domain-separated partition hash, and pins the composition property that keyed traffic can fan across shards inside every partition. The broken config is the `AwaShardedPrune`-style witness for the shape we do not want: if partition and shard both reuse the same low bits, a partition only sees the correlated shard subset.

`AwaBatcher` models the async completion path between handler return and DB update. In the real system (`awa-worker/src/completion.rs`), completed jobs are queued in a sharded in-memory buffer and flushed to the database in batches of up to 512 every 1ms. This introduces a window where a job has completed in the handler but not yet in the database — during which maintenance can rescue the job and a new worker can re-claim it.

### Mapping to Rust code

| TLA+ variable | Rust equivalent |
| --- | --- |
| `jobState`, `owner`, `lease` | `awa.jobs_hot` row: `state`, implicit owner, `run_lease` column |
| `taskLease[w][j]` | `ctx.job.run_lease` snapshot captured at claim time (`executor.rs`) |
| `handlerPhase[w][j]` | Executor control flow after `worker.perform()` returns |
| `batcherPending` | `CompletionBatcherWorker.pending: Vec<CompletionRequest>` (`completion.rs`) |
| `shutdownPhase` | `dispatch_cancel` → `service_cancel` → join sequence (`client.rs:720-765`) |
| `dbCompletions` | Ghost variable (model-only) for checking `AtMostOneCompletion` |

| TLA+ action | Rust code |
| --- | --- |
| `Claim` | `dispatcher.poll_once()` — `UPDATE ... FROM (SELECT ... FOR UPDATE SKIP LOCKED) ... SET state='running', run_lease=run_lease+1` |
| `HandlerComplete` | `completion_batcher.complete(job.id, job.run_lease)` (`executor.rs:364`) |
| `BatcherFlushSuccess` | Flush SQL: `UPDATE ... WHERE run_lease=$2 AND state='running'` (`completion.rs:150`) |
| `BatcherFlushStale` | Same SQL, `RETURNING` returns 0 rows (job rescued between enqueue and flush) |
| `BatcherFlushFail` | `pool.execute()` error → `Err` sent to handler via oneshot channel |
| `DirectComplete*` | `direct_complete_job()` fallback after batcher failure (`executor.rs:819`) |
| `DirectCompleteFail` | `direct_complete_job()` returns `Err` — job stays `running`, rescued by heartbeat |
| `Rescue` | Heartbeat/deadline rescue in `maintenance.rs` |
| `Promote` | `scheduled_jobs` → `jobs_hot` promotion CTE |
| `ResetHandler` | `in_flight.remove((job_id, run_lease))` after completion path finishes (`executor.rs:324`) |

### What it verifies

- The `run_lease` SQL guard prevents stale batcher flushes from overwriting a re-claimed job (`BatcherFlushStale`)
- When the batcher flush fails (DB connection error), the handler falls back to direct single-job completion, which also applies the lease guard (`DirectCompleteSuccess` / `DirectCompleteStale`)
- A job is DB-completed at most once regardless of path (`AtMostOneCompletion`)
- Shutdown drains all pending batcher requests before exiting — the `BatcherDrainStart` transition requires all `taskLease` values to be zero and all handlers to be in `idle` or `done` phase
- When both batch and direct completion fail (`DirectCompleteFail`), the handler exits cleanly ("done") and the job stays `running` in the DB, relying on heartbeat `Rescue` → `Promote` to retry
- Under fairness, every `pending` handler eventually reaches `done` or `idle` (`PendingEventuallyResolved`)

### Modeling note

The initial model run caught a sequencing issue: `BatcherDrainStart` originally only required `handlerPhase ∈ {idle, done}`, but a handler could be `idle` with `taskLease > 0` (claimed but handler not yet returned). Tightening the guard to also require `taskLease = 0` matches the real system's `service_cancel` ordering where it only fires after all `job_set` tasks complete (`client.rs:742-752`).

## Checked Invariants

`AwaCore.cfg` checks:

- `TypeOK`
- `RunningOwned`
- `NonRunningUnowned`
- `TaskLeaseBounded`

`AwaExtended.cfg` checks:

- `TypeOK`
- `RunningHasPermit`
- `DBOwnerRequiresRunning`
- `CurrentOwnerConsistent`
- `TaskLeaseBounded`
- `TerminalReleasesPermit`
- `DeferredRowsIdle`
- `LocalCapacitySafe`
- `OverflowCapacitySafe`
- `BatchBounded`
- `RateBudgetBounded`
- `NoClaimAfterStopClaim`
- `HeartbeatUntilDrained`
- `ServicePhaseConsistency`
- `LeaderConsistent`
- `StoppedInstancesQuiescent`

`AwaBatcher.cfg` checks:

- `TypeOK`
- `AtMostOneCompletion`
- `RunningOwned`
- `NonRunningUnowned`
- `PendingRequestHasValidLease`
- `ShutdownDrainedBatcher`
- `ShutdownHandlersDone`

`AwaBatcherLiveness.cfg` additionally checks:

- `PendingEventuallyResolved`

`AwaExtended.cfg` also checks:

- `I1DrainEventuallyStops`
- `I1Q1OverflowProgress`

`AwaExtended.tla` also defines `RecoverableAbandoned(j)` and `AbandonedJobsEventuallyLeaveRunning`, but that liveness property is not enabled in `AwaExtended.cfg`. In a finite two-instance model TLC can always choose to shut the last surviving instance down as well, so eventual rescue needs an extra environment assumption such as "some instance remains running".

## Mapping Back To The Rust Runtime

- `dbOwner[j]` corresponds to the worker attempt that can still satisfy the SQL `WHERE state = 'running' AND run_lease = ...` guard
- `inFlight[i][j]` and `taskLease[i][j]` approximate each instance's local executor registry keyed by `(job_id, run_lease)`; the Rust runtime currently implements this as a sharded local registry rather than a single global lock
- `jobState[j] = "retryable"` corresponds to the row living in `awa.scheduled_jobs`; the hot table only holds runnable / running / terminal rows
- `permitHolder[j]` is the reserved capacity backing the current claim or execution attempt for that job row
- `cancelRequested[i][j]` approximates the per-instance in-flight cancellation signal that a handler observes through `ctx.is_cancelled()`
- `shutdownPhase` plus the service booleans capture the intended ordering: stop dispatchers -> drain with heartbeat and maintenance alive -> either finish cleanly or time out and abandon
- `leader` approximates the maintenance leader selected by advisory lock

## Known Divergences

- The model shares only abstract database state and leadership between instances. It does not model actual SQL, `SKIP LOCKED`, or trigger-driven wakeups.
- Leadership is an abstract exclusive token, not the full advisory-lock protocol.
- Drain timeout is modeled as an explicit transition rather than wall-clock time.
- `AwaExtended` only models two instances, so abandonment liveness is checked only as protocol structure, not as an enabled TLC liveness property, because the model intentionally allows the entire cluster to shut down.
- Permit ownership is modeled at the job-row level. This is accurate enough for the checked invariants, but it is still an abstraction of the real Rust task handles and `DispatchPermit` lifetimes.
- Public SQL projections (`awa.jobs`, `jobs_compat()`, admin state counts, and worker health checks) are not modelled as separate derived views. The storage specs cover the lifecycle state underneath them; projection exactness remains a Rust SQL regression-test obligation.

## Bugs the Models Did Not Catch

### Dispatcher stale-candidate double claim (v0.5.1-alpha.0, #134)

The hot-path dispatcher claim SQL selected candidate IDs from `awa.jobs_hot`, then later locked and updated those rows to `running`. The locking/update step did not re-check `state = 'available'`, so a row that was chosen while available could still be claimed again after another worker had already moved it to `running`.

In production terms the bad transition was:

1. worker A claims `available -> running`, incrementing `attempt` and `run_lease`
2. worker B still has the same row in its stale candidate set
3. worker B locks the row later and performs `running -> running`, incrementing `attempt` and `run_lease` again

That produced exactly the observed flake in the callback failover chaos test: one attempt-1 handler lost ownership before `register_callback()`, the same job was re-dispatched as attempt 2 and completed, and the test got stuck at `{"waiting_external": 11, "completed": 1}` before failover even started.

**Why the TLA+ model missed it:**

1. **The abstraction boundary is above SQL candidate staleness.** `AwaExtended.tla` models `Reserve*` and `ClaimReserved` as acting on the current logical row state. `ClaimReserved(i, j)` requires `jobState[j] = "available"` at claim time, which is the behavior the SQL should have had. It does not model a two-phase SQL path of: `select candidate ids -> later lock row -> later update row` with the row state changing in between.

2. **The model assumed the claim step revalidated availability.** The checked invariants reason about the logical claim transition `available -> running`. The real bug was that the implementation violated that assumption by omitting the final `state = 'available'` recheck during the locked update.

3. **Generated traces already showed the shape once the abstraction was too weak.** Some historical `AwaExtended` trace artifacts contain `running -> running` / `attempt+1` transitions. Those traces are a sign that the model's reserve/claim split was permissive enough to allow the same bad shape, but the checked invariants did not explicitly forbid it.

**Fix:** The dispatcher SQL re-checks `state = 'available'` both in the `FOR UPDATE SKIP LOCKED` subquery and in the outer `UPDATE ... WHERE` clause, preventing a stale candidate from claiming a row that has already transitioned.

### Aged jobs with a lease ran twice (0.6 and 0.7 alphas, #969)

A job that waits long enough is claimed at a better priority than its lane's. If the attempt then got a lease, by registering a callback or writing progress, the lease stored the priority it was claimed at, and completion looked for the lease under the priority of the lane. It found none and took itself for a stale attempt, so the finished job stayed running until rescue ran it again.

**Why the TLA+ models missed it:** they identify a lease by its attempt, as completion should have, and leave queue priorities out, so there was no second key for the two sides to disagree on. A model that replaces a SQL join by identity should name the columns the SQL joins on.

**Fix and coverage:** completion matches `job_id` and `run_lease` only (#971). `AwaParkedAttempts` has aged jobs, and its `ByPriority` config reproduces the bug.

### Concurrent UPDATE race on the `awa.jobs` view (v0.5.1, #132)

The `awa.jobs` UNION ALL view's INSTEAD OF UPDATE trigger implemented UPDATE as DELETE + INSERT. The DELETE matched only on `id`, so when two concurrent callers (e.g., two `resume_external` calls) raced on the same callback_id:

1. Both callers found the row in the view (both saw `callback_id = X`)
2. Both entered the trigger with identical `OLD` records
3. Transaction A's DELETE succeeded; transaction B's DELETE (after A committed) found and deleted A's freshly re-inserted row
4. Both INSERTs succeeded — both callers observed success

This violated at-most-once callback resolution: two callers both returned a `JobRow` for the same callback, with A's state change silently lost.

**Why the TLA+ models missed it:**

1. **Wrong abstraction boundary.** The models explicitly do not cover SQL text, trigger mechanics, or the `awa.jobs` compatibility view (see Known Divergences above). `AwaCbk` models a logical row with row-lock semantics — it assumes a plain Postgres UPDATE that blocks, re-evaluates, and returns 0 rows if the WHERE clause no longer matches. The DELETE+INSERT trigger with stale `OLD` inputs is not representable in that abstraction.

2. **Assumes row-level UPDATE atomicity.** In `AwaCbk.tla`, blocked callback operations wait on `rowLock`, then re-evaluate preconditions after the lock is released. This accurately models a normal row UPDATE. It does not model "executor picked a row from a UNION ALL view, passed a snapshot `OLD` to a trigger function, which then did a DELETE + INSERT carrying that stale snapshot."

3. **Does not track per-operation results.** The model checks `AtMostOnce Resolution` (at most one DB state transition), but this race can produce a plausible final DB state while still letting two callers observe success. That is an API linearizability bug. The model does not track per-caller return values (Success vs CallbackNotFound), so it had no way to detect the symptom.

**Fix (v006 migration):** The trigger's DELETE now checks `state`, `run_lease`, and `callback_id` from `OLD`. After a concurrent transaction modifies the row, the second caller's DELETE matches 0 rows → `RETURN NULL` → 0 rows in `RETURNING` → `CallbackNotFound`. This restores the optimistic concurrency semantics that the TLA+ model assumes.
