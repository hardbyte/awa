# Segmented Storage Model

`AwaSegmentedStorage` is a focused TLA+ model for the 0.6 segmented runtime storage layout.

It uses the storage naming set:

- `ready_entries`
- `ready_tombstones`
- `deferred_jobs`
- `leases`, including `waiting_external` rows
- `attempt_state`
- `done_entries` / logical `terminal_entries`
- `dlq_entries`
- `lane_state`
- `ready_segments` / `ready_segment_cursor`
- `lease_segments` / `lease_segment_cursor`
- `terminal_segments` / `terminal_segment_cursor`
- `claim_segments` / `claim_segment_cursor` (ADR-023: `lease_claims`, `lease_claim_batches`, `lease_claim_closures`, and `lease_claim_closure_batches` partitioned by `claim_slot`, reclaimed by rotation and `TRUNCATE` instead of the earlier `open_receipt_claims` INSERT+DELETE frontier; compact completion validates immutable `receipt_id` values returned by row-local or compact-batch claims, and implementation stale-rescue and deadline-rescue scans use the same per-attempt advisory key plus separate per-slot cursors over this history)

Terminal-count derived state (`queue_terminal_count_deltas`, `queue_terminal_live_counts`, and `queue_terminal_rollups`) is not lifecycle state and is not part of `AwaSegmentedStorage`. The append/truncate contract for those tables is covered by `AwaDeadTupleContract`, while Rust integration tests assert that exact reads include folded counters plus pending deltas.

What it models:

- append-only enqueue into `ready_entries`
- enqueue into `deferred_jobs` plus promotion back to `ready_entries`
- parking into `waiting_external` as a state on the live lease row
- callback resume from `waiting_external` back to `running` on the same lease
- callback timeout rescue from a waiting lease back to `ready_entries`
- callback-timeout rescue on exhausted attempts landing directly in `dlq_entries` on a DLQ-enabled queue (`TimeoutWaitingToDlq`), or in the terminal family otherwise (`TimeoutWaitingToTerminal`)
- stale-heartbeat and deadline rescue of a job's last attempt landing in `dlq_entries` in the rescue transaction on a DLQ-enabled queue (`RescueToDlq`), or in the terminal family otherwise (`RescueToTerminal`)
- claim into `leases`
- explicit `lane_state` append/claim cursors with gap-skipping claim advancement
- ready tombstones for unclaimed ready cancellation and priority aging
- lazy materialization of `attempt_state`
- short-job completion without `attempt_state`
- stateful completion after heartbeat/progress/callback activity
- retry flow back into `deferred_jobs`
- rescue flow that re-enqueues at the tail of `ready_entries`
- executor-side terminal failure routed directly into `dlq_entries`
- admin-initiated move from `terminal_entries` to `dlq_entries`
- `retry_from_dlq` round trip back to `ready_entries`
- admin purge of DLQ rows
- stale completion rejection via per-worker lease snapshots
- segment rotation and prune safety for ready, tombstone, lease, terminal, **and claim** segment families (retention by partition rotation rather than row-by-row cleanup, per ADR-019 and ADR-023)
- unpartitioned backlog row-vacuum handling for `deferred_jobs` and `dlq_entries`
- receipt-plane append-only receipts with explicit closures for non-success exits and compact claim-local closure batches for successful completions. `RescueStaleReceipt` models Tier-A rescue-before-truncate. The Rust stale-rescue cursor is treated as an implementation refinement: it sweeps immutable receipt history in bounded cyclic windows, uses the same per-attempt advisory key as completion before writing rescue closure evidence, can pass fresh claims for this sweep, and stops before stale open claims not closed by the transaction. The deadline-rescue cursor is a sibling implementation refinement ordered by `deadline_at`: it advances over closed or lease-managed claims, closes expired open receipts, and stops before the first open future-deadline claim.
- a second config with two workers to exercise interleavings on the same storage invariants

Heartbeat freshness is tracked at the lease level (not `attempt_state`) to match the Rust implementation. `ParkToWaiting` clears heartbeat freshness while keeping the lease row live; `ResumeWaitingToRunning` restores a running lease on the same `run_lease`.

Key safety checks include:

- waiting jobs are live lease rows
- deferred and DLQ jobs are not current-ready, even when an immutable `ready_entries` body is retained for hydration until queue prune
- `attempt_state` only exists for live leases
- claim cursors never move behind live runnable rows
- DLQ rows hold no live runtime (no lease, attempt_state, etc.)
- `dlq_entries` and `terminal_entries` are disjoint (a job is in exactly one terminal family at a time)
- pruned terminal segments hold no live terminal rows; terminal rotation is deadlock-free and respects the same open/sealed/pruned lifecycle as the other families
- pruned claim segments hold no open receipts (`NoLostClaim`, `PrunedClaimSegmentsAreEmpty` from ADR-023); `PruneClaimSegment` requires every row-local claim or compact claim-batch item in the partition to have durable closure evidence before `TRUNCATE` fires. `PruneReadySegment` separately refuses to remove terminal evidence while claim evidence still depends on it.

What it intentionally does not model:

- SQL planner behavior
- MVCC horizons or autovacuum timing
- queue priorities and fairness
- local worker-capacity accounting and completion-batcher scheduling
- `queue_counts()` caching details such as the cold `{schema}.queue_terminal_rollups` table and the transitional `queue_lanes.pruned_completed_count` fallback; Rust keeps those as post-prune rollups rather than as part of the completion hot path
- unique-claim key semantics; the Rust `retry_from_dlq` unique-conflict contract (see `awa-model/src/dlq.rs::retry_from_dlq`) is enforced at the SQL layer via `release_queue_storage_unique_claim` and is out of scope here. [`AwaUniqueClaimLifetime.tla`](./AwaUniqueClaimLifetime.tla) checks how long a key stays claimed
- liveness/fairness properties; this spec is still safety-oriented

Run it with:

```bash
./correctness/run-tlc.sh storage/AwaSegmentedStorage.tla
./correctness/run-tlc.sh storage/AwaSegmentedStorage.tla storage/AwaSegmentedStorageInterleavings.cfg
```

The checked-in configs are intentionally small so TLC completes quickly in CI-like environments. They exercise waiting/resume, stale completion rejection, retry, rescue (including short-job rescue), DLQ round-trip, ready tombstones, terminal-family rotation and prune, and queue-family prune safety, but not multi-job fairness or priority-aging liveness.

## DLQ coverage

Action coverage from a `-coverage 1` run of the base config confirms each DLQ transition is reachable:

| Action                |
| --------------------- |
| `FailToDlq`           |
| `TimeoutWaitingToDlq` |
| `RescueToReady`       |
| `RescueToDlq`         |
| `PurgeDlq`            |
| `MoveFailedToDlq`     |
| `RetryFromDlq`        |

`RescueToReady` firing in a single-worker config confirms the heartbeat-fix path (short jobs, no `attempt_state`) is reachable — the previous spec's `FreshHeartbeatRequiresAttemptState` subset constraint had silently excluded that path from exploration.

## Terminal family coverage

The terminal family mirrors the DLQ family's segment lifecycle. A coverage run checks these actions are reachable:

| Action                                               |
| ---------------------------------------------------- |
| `FastComplete` (tags `terminalSegmentOf`)            |
| `StatefulComplete` (tags `terminalSegmentOf`)        |
| `CancelWaitingToTerminal` (tags `terminalSegmentOf`) |
| `MoveFailedToDlq` (clears `terminalSegmentOf`)       |
| `RotateTerminalSegments`                             |
| `PruneTerminalSegment`                               |

This removes the previous gap where `terminal_entries` was the only "monotonic-growing" set in the spec — it now shares the rotate/prune reclaim story with the other families, matching the ADR-019 retention model.

ADR-026 adds the retained-body shape for ready-backed terminal rows. `TerminalHasRetainedReadyBody` asserts that every modelled terminal fact keeps its ready row and lane key until queue prune removes the ready segment. Moving a failed terminal row into the DLQ removes the terminal fact but keeps the retained ready body; DLQ liveness is defined by `CurrentReady`, not by physical absence from `ready_entries`. `PruneReadySegment` removes terminal facts and tombstones in the pruned ready segment so the model matches queue-ring reclamation.

## Mapping to Rust code

See [`MAPPING.md`](./MAPPING.md) for the action-by-action correspondence between TLA+ transitions and the Rust implementation, including the SQL statements that enforce each guard.

## Partitioned-queue routing companion spec

[`AwaPartitionedQueueRouting.tla`](./AwaPartitionedQueueRouting.tla) models the ADR-031 `PartitionedQueue` boundary above storage. A partitioned queue is not a new table family: each partition is an ordinary physical queue with the same ready, lease, receipt, terminal, DLQ, tombstone, and prune behaviour checked by `AwaSegmentedStorage`.

The companion spec checks the routing refinement that storage deliberately abstracts away:

- abstract key hashes land in the partition selected by the domain-separated partition hash
- the same base hash still chooses the queue-storage enqueue shard as `h % ShardCount` inside that partition
- lane sequence numbers are unique only within `(partition, shard)`, matching ADR-025's scoped FIFO
- the configured key set demonstrates that every partition can reach every shard, which is the model-level counterpart to the Rust domain-separated hash distribution test

Run the passing config with:

```bash
./correctness/run-tlc.sh storage/AwaPartitionedQueueRouting.tla
```

Run the broken correlated-hash witness with:

```bash
./correctness/run-tlc.sh storage/AwaPartitionedQueueRouting.tla storage/AwaPartitionedQueueRoutingBroken.cfg
```

## Rotation cadence

[`AwaRotationCadence.tla`](./AwaRotationCadence.tla) covers scheduling separately from lifecycle safety. Rows and allocated bytes are distinct: DELETE can empty a lease heap while physical storage remains. Observed age starts at the first non-empty decision and resets on an empty observation, generation change or leader change. The passing configuration checks that empty slots never wait for fill age, young small slots stay open, and already-prunable storage eventually drains after writes and leader changes stop. That progress claim assumes continuing ticks and eventual successful prune opportunities; it does not cover permanently blocked jobs or locks. The model retains the Rust oldest-slot selection during initial ring fill and after wrap.

Three negative configurations reproduce using allocated bytes as row presence, using an old slot timestamp for new traffic, and interpreting a sampled byte target as a hard cap. These complement PostgreSQL regressions and the existing storage model's closure and reuse invariants. The model uses three slots and abstract byte units and makes no wall-clock latency or total-storage guarantee.

## Queue prune timing

[`AwaQueuePruneTiming.tla`](./AwaQueuePruneTiming.tla) checks the default
exclusive requests on one contended segment. Every reader holds its lock
for the same duration and renews immediately. A queued request holds new
readers back until timeout. A reader finishing during that wait restarts at
timeout along with the others. Deadline ties count as timeouts.

The model tracks the set of remaining hold times. Applying the same
transition to a subset can only shrink its image, so checking all initial
phases together covers any number of readers with a common period. The
default config checks every integral hold from 1 to 563 ms within one call.
The negative configs use four staggered readers, as in
`test_prune_wins_against_overlapping_claim_transactions`.

- `Previous` reproduces two failed calls at 550 ms with six requests and gaps of 10, 10, 10, 20 and 40 ms.
- `Delayed` adds one capped retry and waits 200 ms between calls. The 550 ms case can still fail.
- `LongReaders` uses all eight requests. A 564 ms hold can outlast the first call.

For a common hold `H` between 465 and 563 ms, the first 310 ms wait
leaves at most `H - 310` ms on an existing lock. Readers that finished
restart at timeout. During the 310 ms gap every reader renews, leaving
at most `2H - 620` ms at the second request. Its 310 ms wait and 450 ms
gap reduce the upper bound to `3H - 1380`. The last request wins when
that is strictly below 310 ms. For 550 ms this leaves 40 ms to spare.
At 564 ms the bound reaches 312 ms and TLC finds a counterexample.

The bound excludes scheduler and SQL overhead, variable hold times, new
arrivals and other lock conflicts. It applies only to this schedule.

The `ChildSpec` configurations isolate one other partition when the
segment is free. A reader holds it for 550 ms every 2,000 ms. An immediate
`NOWAIT` failure leaves that reader's phase unchanged.

- `ChildOnce` reproduces three failed calls when each tick samples the same busy phase.
- `Child` checks all 2,000 starting phases. The default gaps put attempts at 0, 10, 20, 30, 50, 90, 400 and 850 ms within one call.

These cases assume one periodic reader and zero execution overhead.
Overlapping readers can still cover every attempt.

## Lock-order companion spec

[`AwaUniqueClaimLockOrder.tla`](./AwaUniqueClaimLockOrder.tla) checks three row-level lock orders omitted by the partition-level model below. Its passing configurations cover a producer and DLQ retry acquiring a unique claim before the enqueue lane, two batches acquiring unique claims in key order, and pruning versus counter rebuild or reset acquiring the queue-ring singleton before the done child. The corresponding `*Broken.cfg` configurations reproduce a waits-for cycle for each old inverse order. Each scenario has two transactions and two exclusive resources; it checks ordering, while PostgreSQL integration tests cover the actual SQL paths.

[`AwaStorageLockOrder.tla`](./AwaStorageLockOrder.tla) models storage transactions, including queue preparation, enqueue, claim, rotate, and prune, as ordered Postgres lock acquisitions with a simplified shared/exclusive compatibility matrix. Invariants:

- `NoDeadlock`: the waits-for graph is acyclic
- `LockCompatibility`: no two incompatible locks on the same resource
- `HeldOnlyByRunningTxs`: committed transactions hold no locks
- `NoGlobalStall`: there is always some running transaction that can make progress (a stall-free-safety-check stand-in for liveness)

Configs:

- [`AwaStorageLockOrder.cfg`](./AwaStorageLockOrder.cfg): main run against the real Rust lock plans. Models enqueue, the first enqueue to a new lane (`queue_lanes` row, provisioning lock, enqueue lock), enqueue and re-enqueue of jobs with unique keys (each key's claim before the lane, a batch's keys in key order), one pass of claim changes in key order before any lane, claim (receipts and legacy modes), complete, close-receipt, the whole stale-heartbeat and deadline rescue transactions (lease delete, receipt sweep, closing the rescued attempt's own receipt, and the `done_entries` insert when the attempt was the last), ensure-running, terminal-delete closure materialization, the two cancel branches, plus rotate / prune for the queue, lease, and claim rings. It checks the represented lock plans; implicit resources absent from a plan are outside the proof.
- [`AwaQueuePruneTwoPhase.tla`](./AwaQueuePruneTwoPhase.tla) checks the direct lease recheck and the receipt writer freeze. The `NoRecheck` case must violate `TruncatedSlotIsFinished` for direct leases. The `ReceiptBarrier` case checks the freeze together with the ordinary safety gates for receipt claims, omitting the late recheck.
- [`AwaClaimPruneLockOrder.cfg`](./AwaClaimPruneLockOrder.cfg) checks rescue and claim prune taking partition locks before the cursor. [`AwaClaimPruneLockOrderCursorFirst.cfg`](./AwaClaimPruneLockOrderCursorFirst.cfg) restores cursor-first prune and must violate `NoDeadlock`. [`AwaClaimPruneLockOrderBatchFirst.cfg`](./AwaClaimPruneLockOrderBatchFirst.cfg) restores compact-first rescue against row-first prune and must also violate `NoDeadlock`.
- [`AwaQueuePruneLockOrder.cfg`](./AwaQueuePruneLockOrder.cfg): segment-first claim readers and entry-first producers versus queue pruning. Prune waits on routing first. On a `NOWAIT` conflict during upgrade it can release just the exclusive locks and retry from routing. A busy freeze or exhausted budget aborts the transaction. Both authority modes use that order. This proves cycle avoidance at the represented lock level, not successful pruning under perpetual contention.
- [`AwaQueuePruneLockOrderBlocking.cfg`](./AwaQueuePruneLockOrderBlocking.cfg): old body-first blocking prune versus the segment-first reader; TLC must find the cycle captured during the saturation benchmark. The main claim plans now include the previously omitted routing-child read.
- [`AwaWholeSchemaLockOrder.cfg`](./AwaWholeSchemaLockOrder.cfg): counter rebuild and reset versus every ring's rotate, prune and rollup, across the authority flip. Both whole-schema operations wait for the per-ring rotation locks before the ring-state singletons and their table locks. A ledger tick holds only the rotation lock before its child locks, and a tick promoted to ledger while queued on the singleton try-locks it.
- [`AwaWholeSchemaLockOrderRebuildUnordered.cfg`](./AwaWholeSchemaLockOrderRebuildUnordered.cfg) and [`AwaWholeSchemaLockOrderResetUnordered.cfg`](./AwaWholeSchemaLockOrderResetUnordered.cfg): the same operations without the rotation locks. TLC finds the cycle against a ledger prune, which holds a done child and then inserts its carry-forward through the done parent. The configuration checks two transactions and one slot per ring against the maintenance ticks and the flip; it is evidence for this ordering, not a proof against deadlocks with foreground work or migrations, which it does not model.
- [`AwaStorageLockOrderPrepareQueue.cfg`](./AwaStorageLockOrderPrepareQueue.cfg): producer and preparer both lock `q#10` before `q#2`, matching the string order of the batched Rust producer path.
- [`AwaStorageLockOrderPrepareQueueNumeric.cfg`](./AwaStorageLockOrderPrepareQueueNumeric.cfg): numeric preparation order locks `q#2` before `q#10`; TLC finds a waits-for cycle against a producer.
- [`AwaStorageLockOrderDeadlockDemo.cfg`](./AwaStorageLockOrderDeadlockDemo.cfg): sanity harness using a deliberately cycle-creating pair of plans — **NoDeadlock tripped in 5 steps** (confirms the checker works).
- [`AwaStorageLockOrderOldStripedClaimDeadlock.cfg`](./AwaStorageLockOrderOldStripedClaimDeadlock.cfg): the historical claim shape that walked several physical stripes against the enqueue order — **NoDeadlock tripped**.
- [`AwaStorageLockOrderOldLaneProvisioningDeadlock.cfg`](./AwaStorageLockOrderOldLaneProvisioningDeadlock.cfg): the historical `QueueStorage` order for a new lane, provisioning lock before the `queue_lanes` row, against a SQL producer of the same lane — **NoDeadlock tripped in 5 steps** (#692).
- [`AwaStorageLockOrderOldReEnqueueUniqueDeadlock.cfg`](./AwaStorageLockOrderOldReEnqueueUniqueDeadlock.cfg): the 0.6.18 re-enqueue order, lane before the job's unique claim, against a fresh enqueue of the same key into the same lane — **NoDeadlock tripped in 5 steps** (#799).
- [`AwaStorageLockOrderOldRowOrderClaimPassDeadlock.cfg`](./AwaStorageLockOrderOldRowOrderClaimPassDeadlock.cfg): the 0.6.18 row-order claim pass of bulk cancel, drain, batch completion, claim, rescue and discard against a fresh enqueue of both keys in key order — **NoDeadlock tripped**.
- [`AwaStorageLockOrderCompletionFollowUpDeadlock.cfg`](./AwaStorageLockOrderCompletionFollowUpDeadlock.cfg): a known gap, not a historical order. A completion that enqueues ADR-029 follow-ups releases the parent's key in one pass and claims each follow-up's key in a second; two parents whose follow-ups take each other's keys — **NoDeadlock tripped**. `CompleteWithFollowUpPlan` is not in `Next`, so the main config does not cover it.

Run:

```bash
./correctness/run-tlc.sh storage/AwaStorageLockOrder.tla
./correctness/run-tlc.sh storage/AwaStorageLockOrder.tla storage/AwaStorageLockOrderPrepareQueue.cfg
./correctness/run-tlc.sh storage/AwaStorageLockOrder.tla storage/AwaStorageLockOrderPrepareQueueNumeric.cfg
./correctness/run-tlc.sh storage/AwaStorageLockOrder.tla storage/AwaStorageLockOrderDeadlockDemo.cfg
./correctness/run-tlc.sh storage/AwaStorageLockOrder.tla storage/AwaStorageLockOrderOldStripedClaimDeadlock.cfg
./correctness/run-tlc.sh storage/AwaStorageLockOrder.tla storage/AwaStorageLockOrderOldLaneProvisioningDeadlock.cfg
./correctness/run-tlc.sh storage/AwaStorageLockOrder.tla storage/AwaStorageLockOrderOldReEnqueueUniqueDeadlock.cfg
./correctness/run-tlc.sh storage/AwaStorageLockOrder.tla storage/AwaStorageLockOrderOldRowOrderClaimPassDeadlock.cfg
./correctness/run-tlc.sh storage/AwaStorageLockOrder.tla storage/AwaStorageLockOrderCompletionFollowUpDeadlock.cfg
```

Coverage note: the plans model the lock steps that actually appear in the Rust SQL (`FOR UPDATE` / `FOR SHARE` / `LOCK TABLE ACCESS EXCLUSIVE` / the implicit AccessShare of SELECT on partition children). They do NOT model implicit table-level locks beyond what is named, or Postgres's lock-timeout / deadlock-detector abort choice. The spec treats a waits-for cycle as a safety violation, which is conservative — Postgres would abort one transaction and let the other proceed. For our purposes "this sequence of lock requests could produce a cycle" is the thing we want to catch, regardless of how the runtime resolves it.

## Race-exposure companion spec

[`AwaSegmentedStorageRaces.tla`](./AwaSegmentedStorageRaces.tla) refines the Claim action into a two-step `BeginClaim(w, j)` / `CommitClaim(w)` with a per-worker `claimIntent` snapshot, and enables `RotateLeaseSegments` / `PruneLeaseSegment` to fire between the steps. The checked-in configs both run with two workers so the race is exercised under real contention rather than a single-worker self-interleaving. Two configs:

- [`AwaSegmentedStorageRaces.cfg`](./AwaSegmentedStorageRaces.cfg): naive `CommitClaim` (uses the snapshotted segment without re-check). **TLC finds `PrunedLeaseSegmentsAreEmpty` violated in 6 steps** — the trace shows Init → EnqueueReady → BeginClaim (snapshot seg 1) → RotateLeaseSegments (seg 1 → sealed) → PruneLeaseSegment(1) (seg 1 → pruned, precondition passes because the pending claim isn't committed yet so `activeLeases = {}`) → CommitClaim lands a lease in segment 1, now pruned. This is simultaneously the claim-vs-rotate race and the prune check-then-act race.
- [`AwaSegmentedStorageRacesSafe.cfg`](./AwaSegmentedStorageRacesSafe.cfg): `CommitClaimChecked` re-reads `leaseSegments[leaseSeg] = "open"` at commit time. TLC completes cleanly with no invariant violations.
- [`AwaSegmentedStorageRacesMultiWorker.cfg`](./AwaSegmentedStorageRacesMultiWorker.cfg): same safe refinement, but with three workers to exercise the checked claim path under higher claimant contention. TLC completes cleanly.

Run either with `./correctness/run-tlc.sh`. The race-exposing config is expected to produce a counterexample; the safe config is expected to pass.

What this proves: the race is real at the data-spec abstraction level. The safe config models a checked-commit discipline; the Rust implementation does not use `FOR SHARE` on `lease_ring_state`. Production instead relies on the rotator's compare-and-swap on `(current_slot, generation)`, child-partition locking, and the busy-check before rotation/prune. The lock-order companion spec documents that actual SQL lock shape. See [`MAPPING.md`](./MAPPING.md) for the full lock-interaction analysis.

## Storage-transition companion spec

[`AwaCanonicalUniqueRescue.tla`](./AwaCanonicalUniqueRescue.tla) models rescue against the unique-claim rule: a pending-only unique-states mask releases the claim while a job runs, a duplicate takes it, and the `running -> retryable` rescue transition is refused. Whether each stuck job is on its last attempt is chosen at Init: since #546 such a job fails in place instead (`ExhaustedRescueFails`), which this mask never refuses. Its `Engine` constant picks the rescue. [`AwaCanonicalUniqueRescueBatchOnly.cfg`](./AwaCanonicalUniqueRescueBatchOnly.cfg) is the expected-counterexample witness (the batched sweep starves the innocent stuck job — TLC reports the `Convergence` liveness property violated); [`AwaCanonicalUniqueRescue.cfg`](./AwaCanonicalUniqueRescue.cfg) checks the canonical engine's per-row fallback shipped in 0.6.1; [`AwaCanonicalUniqueRescueQueueStorage.cfg`](./AwaCanonicalUniqueRescueQueueStorage.cfg) checks queue storage's single settle pass, which rescues the innocent job and cancels the conflicted one as a duplicate in one transaction, with no savepoint. Both pass `Convergence`, and `ClaimConsistency` holds in all three.

[`AwaStorageTransition.tla`](./AwaStorageTransition.tla) models the `0.5.x canonical -> 0.6 queue_storage` control plane from #180. It is deliberately smaller than the segmented-storage data model: it tracks the transition singleton, prepared schema readiness, runtime capability reports, effective queue executors, canonical backlog count, queue-storage row count, producer routing, finalize, and abort interlocks.

The model separates three runtime populations that collapse to similar database rows in parts of the implementation:

- old canonical-only runtimes (`storage_capability = 'canonical'`)
- auto 0.6 runtimes started before mixed transition, which report `queue_storage` while prepared but become `canonical_drain_only` after routing flips
- explicit queue-storage targets, which can actually execute queue-storage work immediately after mixed transition starts

Finalization requires the canonical backlog to be empty and rejects any returning canonical-only runtime. V040 deliberately allows pre-flip auto runtimes to remain `canonical_drain_only`: supported producers route to queue storage from mixed-transition entry onward, so those runtimes are idle after the backlog reaches zero and can roll normally after finalization.

Configs:

- [`AwaStorageTransition.cfg`](./AwaStorageTransition.cfg): desired gates — a live queue-storage executor required at `EnterMixedTransition`, and the ADR-037 0.7 migrate gate (`GateMigrate07 = TRUE`) checked via `Migrate07OnlyOnQuiescedCanonical`. TLC completes cleanly with **480 distinct states**.
- [`AwaStorageTransitionMigrate07Ungated.cfg`](./AwaStorageTransitionMigrate07Ungated.cfg): expected-counterexample witness for the ADR-037 migrate gate. With `GateMigrate07 = FALSE`, `Migrate07` fires without the finalized-or-fresh check and TLC trips `Migrate07OnlyOnQuiescedCanonical` — a 0.7 migration lands while canonical work or a canonical-only runtime is live. The production gate is `check_storage_finalized_gate` in `awa-model/src/migrations.rs`.
- [`AwaStorageTransitionCurrentGate.cfg`](./AwaStorageTransitionCurrentGate.cfg): historical pre-v014 failing witness for the old SQL-level capability-only gate. TLC trips `MixedHasQueueExecutor` in 5 steps: prepare queue storage, prepare schema, start an auto pre-mixed runtime, enter mixed transition, and end up with queue-storage routing but no queue executor.

Run:

```bash
./correctness/run-tlc.sh storage/AwaStorageTransition.tla
./correctness/run-tlc.sh storage/AwaStorageTransition.tla storage/AwaStorageTransitionCurrentGate.cfg
```

What this proves: the finalize and abort gates are captured at the same abstraction level as the migration SQL, and the mixed-transition gate needs to prove executor liveness rather than only queue-storage capability. The current implementation can require explicit operator discipline, but the SQL gate itself cannot distinguish a pre-mixed auto runtime from an explicit queue-storage target.

## Claim closure companion spec

[`AwaClaimSlotClosure.tla`](./AwaClaimSlotClosure.tla) checks the premise of claim prune's count proof. Prune truncates a claim slot when the closures recorded there number as many as its claims, and compact closures have no unique constraint, so a claim closed twice makes room for one that is still open. The passing configuration has two attempts in two reused slots, each ended by a completion or a rescue, with or without a lease, and possibly parked first. `NoLostAttempt`, `EndsOnce`, `CountExact` and `EndedIsClosed` hold.

| Configuration | Guard removed | Result |
| --- | --- | --- |
| `StaleSnapshot` | the attempt lock is taken before the snapshot that finds the claim open | prune drops a running attempt |
| `Unchecked` | an attempt that ends on its lease closes only a claim still open | prune drops a running attempt |
| `FromMemory` | a completion closes only a claim it finds in the slot | prune drops a running attempt after the slot is reused |
| `OtherSlot` | the closure goes to the slot of the claim | the attempt is ended twice |

## Unique-claim lifetime companion spec

[`AwaUniqueClaimLifetime.tla`](./AwaUniqueClaimLifetime.tla) checks ADR-057 for one key. `RetainedOwnsKey`, `OncePerPeriod` and `NoStrandedKey` hold for two jobs and two sweeps, and for three jobs and one sweep (`ThreeJobs`). The five other configurations remove the release at prune, the hold for a period, the match on the job id, the sweep's table lock and the check of the claim on a retry, and each breaks one of them. Purging a failed job from the DLQ frees its key even inside a period.

## Fleet rate shares companion spec

[`AwaFleetRateShares.tla`](./AwaFleetRateShares.tla) checks the tolerance stated in ADR-056 for three runtimes of equal weight. With snapshots on time, the settled runtimes together never exceed the limit, and one that has left is forgotten. `LateSnapshot` is the case the ADR excludes. In `Silence` every runtime stops publishing at once: the limit holds because a runtime whose snapshot is older than `JudgeAge` does not raise its share, and `SilenceRaise` removes that rule and breaks it.

## Ring maintenance companion spec

[`AwaRingMaintenance.tla`](./AwaRingMaintenance.tla) checks liveness: the ring loop keeps trying, a sealed slot is pruned, and a read held at the gate resumes. A hygiene branch may never end, admin reads overlap for ever, each runtime has three connections, and the leader changes once at any moment.

| Configuration | Changed | Result |
| --- | --- | --- |
| `OneLoop` | rings share hygiene's loop | a branch that never ends stops the rings |
| `NoGate` | a blocked prune holds nothing back | overlapping reads keep the slot locked |
| `SecondConn` | the gated prune asks the pool for a second connection | the reads it holds back have them all |
| `Orphan` | the gate request of a lost leader has no timeout | reads wait for ever |

It assumes that every admin read ends within the gate's 30-second wait and that few reads slip past the gate as it closes.

## Bounded lock waits companion spec

[`AwaBoundedLockWaits.tla`](./AwaBoundedLockWaits.tla) runs any three of thirteen transactions at once: `park_lane`, `park_attempts` with and without the lock on `leases`, the unique-key sweep, prune of the queue and lease rings, a settings change, claim, completion, rescue, cancel, retry and the attempt guard. `NoUnboundedCycle` says that a waits-for cycle always contains a wait with a `lock_timeout`, and `WorkersNeverTimeOut` that only maintenance pays for it. `NoTimeout` shows `park_attempts` and a rescue in a deadlock.

## Attempt guard companion spec

[`AwaAttemptGuard.tla`](./AwaAttemptGuard.tla) models `assert_attempt` (ADR-042). An application calls it in its own transaction and may never commit. `HeldIsCurrent` says that the attempt of a held guard is open and the newest, so no newer attempt has started when the application commits. `RefusalIsTrue` says that `WA001` is only raised for an attempt that has ended. `OthersEnd`, `OthersPrune`, `ParkingRuns` and `GuardAnswers` say that a held guard stops only its own attempt and the prune of that attempt's partition.

| Configuration | Changed | Result |
| --- | --- | --- |
| `NoKey` | the guard takes no advisory key | its receipt is closed |
| `NoRow` | it takes no row lock | a rescue, which takes no key, ends its lease |
| `MaterializeNoKey` | a receipt becomes a lease without the key | that lease is rescued |
| `ParkNoKey` | parking takes no key | the guard refuses a current attempt |
| `WaitForRow` | no `NOWAIT` on the row | a deadlock with a closer that deletes the lease first |
| `KeepAll` | the lookup's table locks are kept | prune of every partition stops |
| `KeepParent` | the row is locked through the `leases` parent | parking stops |
| `RescueWaits` | rescue has no `SKIP LOCKED` | the rest of its batch waits |

## Ready body joins companion spec

[`AwaReadyBodyJoins.tla`](./AwaReadyBodyJoins.tla) gives rows the columns the SQL compares. An aged claim records a better priority than its lane's, two lanes reuse a `lane_seq`, and a moved job can land on the `lane_seq` it left. Every running or terminal job must find exactly the ready row it came from.

| Configuration | Join | Result |
| --- | --- | --- |
| `ByPriority` | a lease matches on its priority | an aged job is not found (#969) |
| `BySeq` | a lease matches on neither priority nor attempt | another job's row is found |
| `Tombstoned` | tombstoned rows are kept | a moved job finds two rows |
| `DoneByPriority` | a terminal row looks only in its own lane | a row from an older writer finds nothing |
| `LiveFirst` | a terminal row prefers the row a claimed attempt ran from | a job cancelled after a retry and a move finds its first run's row, and is retried at its old priority |

## Dead-tuple architectural contract

[`AwaDeadTupleContract.tla`](./AwaDeadTupleContract.tla) is the companion to ADR-023 that catches dead-tuple regressions at design time, before they show up as autovacuum running behind in production. Each table declares a `kind` and a `hot` flag; each transaction declares the `Insert` / `Update` / `Delete` / `Truncate` operations it performs.

Reclaim kinds:

- `PartitionTruncate`: partition rotation + `TRUNCATE` reclaims an entire child child at a time. Suitable for hot tables whose row count grows with traffic.
- `Warm`: row count is high-mutation but **bounded** by something that does not scale with traffic (worker fleet size, queue lane count, etc.). Autovacuum scans a small heap and keeps up cheaply. Requires a non-empty `bounded_by` field naming the bound — that bound is the operator's commitment, and breaking it (e.g. letting `attempt_state` retain terminated rows) graduates the table to `PartitionTruncate`.
- `RowVacuum`: low mutation rate; cold metadata. Autovacuum trivially keeps up.
- `AppendOnly`: never reclaimed; archive shape.

The static checks:

- `HotTablesAreNotRowVacuum`: a hot-mutation table must be `PartitionTruncate` or `Warm`. This is the rule the original `open_receipt_claims` design violated. A new entry like `open_receipt_claims |-> [kind |-> "RowVacuum", hot |-> "hot"]` fires this assumption.
- `PartitionTruncateTablesAreReclaimed`: every partitioned hot table must have at least one transaction in the model that performs `Truncate` on it (i.e. a `prune_*` maintenance path is wired). Without this, partitions never get reclaimed and the table grows monotonically.
- `WarmTablesDocumentTheirBound`: every `Warm` table must declare a non-empty `bounded_by` and be marked `hot`. Forces the operator to name the bound rather than wave it through with a comment.
- `BacklogRowVacuumTablesDocumentTheirBound`: unpartitioned backlog tables such as `deferred_jobs` and `dlq_entries` must name the backlog or retention policy that bounds live rows. This is a release validation hook, not a structural truncate proof.
- `OnlyBoundedKindsHaveBoundedBy`: only `Warm` and `BacklogRowVacuum` tables may set `bounded_by`; on every other kind the field is dead weight.
- `AppendOnlyAcceptsOnlyInsert`: archive / never-reclaimed tables forbid `Update` and `Delete`.
- `VacuumKindTablesNotTruncated`: `TRUNCATE` is the `PartitionTruncate` reclaim mechanism; using it on a `RowVacuum` `Warm`, or `BacklogRowVacuum` table either contradicts the kind or means the kind is wrong.

The checks are TLA+ `ASSUME` declarations evaluated during semantic analysis, so a violation surfaces as a parse-time error rather than a model-checker counterexample. Workflow when adding a new SQL site or a new table:

1. Add the table to `TableSpec` in the spec with the right `kind` and honest `hot/cold` label.
2. Add (or update) the matching `Tx` definition with the mutation list of its `INSERT` / `UPDATE` / `DELETE` / `TRUNCATE`s.
3. Re-run the TLC check. If anything is wrong, an `ASSUME` fires with the line number of the broken invariant.

Run:

```bash
./correctness/run-tlc.sh storage/AwaDeadTupleContract.tla
```

Expected outcome: clean run, no assumption violation. The whole check is a single TLC initial state and finishes in well under a second.

This spec models the **architectural contract** for dead tuples. For partitioned hot tables it checks that a real truncate path exists. For `BacklogRowVacuum` tables it deliberately does not claim a static proof: the complementary numerical check (how many dead tuples does the system actually accumulate under load X?) lives in the external `hardbyte/postgresql-job-queue-benchmarking` harness; see the long-horizon runner and the per-table dead-tuple columns in the `summary.json` it produces.

## Trace-validation harness

[`AwaSegmentedStorageTrace.tla`](./AwaSegmentedStorageTrace.tla) extends the base spec with a replay harness that verifies a concrete sequence of events transcribed from a real queue-storage runtime test is accepted by the spec. The current checked-in traces:

- `SnoozeTrace` (6 events: enqueue → claim → retry-to-deferred → promote → claim → fast-complete) — accepted cleanly, 7 states. Transcribed from `test_queue_storage_runtime_snooze`.
- `RescueToDlqTrace` (4 events: enqueue → claim → lose heartbeat → rescue to DLQ) — accepted cleanly, 5 states. A worker that dies on the job's last attempt is rescued into the DLQ rather than the ready lane.
- `RescueToTerminalTrace` (4 events: enqueue → claim → lose heartbeat → rescue to terminal) — the same exhausted rescue on a queue without a DLQ.
- `CallbackTimeoutToTerminalTrace` (5 events: enqueue → claim → materialize attempt state → park → callback timeout to terminal) — an exhausted callback timeout on a queue without a DLQ.
- `ReceiptRescueTrace` (3 events: enqueue → seed receipt-only claim → rescue stale receipt) — accepted cleanly, 4 states. The seed action is trace-only scaffolding because the base spec's `Claim` action materializes a lease immediately while the implementation has a short receipt-only window before materialization.
- `RunningCancelTrace` (3 events: enqueue → claim → running admin cancel) — accepted cleanly, 4 states.
- `DlqRetryTrace` (6 events: enqueue → claim → fail-to-DLQ → retry-from-DLQ → claim → fast-complete) — accepted cleanly, 7 states.
- `BrokenTrace` (same events with steps 3 and 4 swapped) — rejected with a deadlock at traceIdx = 2, proving the harness catches invalid sequences.

Run:

```bash
./correctness/run-tlc.sh storage/AwaSegmentedStorageTrace.tla
./correctness/run-tlc.sh storage/AwaSegmentedStorageTrace.tla storage/AwaSegmentedStorageTraceReceiptRescue.cfg
./correctness/run-tlc.sh storage/AwaSegmentedStorageTrace.tla storage/AwaSegmentedStorageTraceLostClaimAdvance.cfg
./correctness/run-tlc.sh storage/AwaSegmentedStorageTrace.tla storage/AwaSegmentedStorageTraceRunningCancel.cfg
./correctness/run-tlc.sh storage/AwaSegmentedStorageTrace.tla storage/AwaSegmentedStorageTraceDlqRetry.cfg
./correctness/run-tlc.sh storage/AwaSegmentedStorageTrace.tla storage/AwaSegmentedStorageTraceBroken.cfg
```

Expected outcomes:

- Positive trace configs: TLC reports the matching `*TraceIncomplete` invariant violation — this is the **positive witness** that the trace was fully consumed.
- Broken config: TLC reports `Deadlock reached` at traceIdx = 2 — the third event (`PromoteDeferred`) has no matching enabled spec action.

See [`MAPPING.md`](./MAPPING.md#trace-validation) for the full description of how to transcribe and add a new trace.

## Finalize replay after reconnect

[`AwaFinalizeReconnect.tla`](./AwaFinalizeReconnect.tla) separates committing a saved handler outcome from receiving its acknowledgement. A connection failure may occur before commit or after the database committed. The same saved request can then be replayed while rescue and a new claim advance the job's lease. Completion, retry, snooze, cancellation, terminal failure and callback parking abstract to their resulting database states; the handler is never re-executed by a replay.

The model includes one registered follow-up for each eventful outcome and none for snooze, matching the public outcome registry. The passing configuration checks at most one accepted finalize and its transactional follow-up, rejection of an old request against a newer lease, and acknowledgement consistency. `AwaFinalizeReconnectUnfenced.cfg` demonstrates the stale-worker mutation when only the running state is checked. `AwaFinalizeReconnectSeparateFollowup.cfg` demonstrates why a follow-up cannot depend on receiving the finalize acknowledgement: a committed finalize with a lost response is stale on replay, leaving the separate follow-up absent.

This is a safety model with two lease identities and one saved handler result. It assumes committed transactions persist across reconnects; it does not model failover data loss, callback payload/token protocols, lifecycle-event delivery, resource capacity, shutdown, elapsed time or eventual database recovery. Rescue's separate best-effort follow-ups are outside the model. SQL and runtime regressions remain necessary for the concrete implementation; the model makes no liveness or retry-window guarantee.

## Known modelling gaps

See [`../README.md`](../README.md) for the full Known Divergences list. Specific to this spec:

- **Public SQL projections are not modelled as separate views.** `AwaSegmentedStorage` models the storage state and invariants underneath `ready_entries`, `ready_claim_attempt_batches`, `ready_tombstones`, `leases`, `done_entries`, `receipt_completion_batches`, `dlq_entries`, and receipt partitions including compact closure batches. It does not separately derive `awa.jobs`, `terminal_jobs`, admin state counts, or health-check availability. Those projection paths are covered by Rust regression tests and the correspondence notes in [`MAPPING.md`](./MAPPING.md#public-read-and-compatibility-surfaces).
- **Enqueue-shard routing is split across specs.** The base storage model uses one `(queue, priority, enqueue_shard)` lane. Cross-shard `lane_seq` collisions are checked by `AwaShardedPrune`, but the producer shard chooser, per-queue `enqueue_shards` changes, and projection exactness across shards remain code-tested rather than represented in a single unified TLA+ state.
- **DLQ bulk ops are modelled as quantified single-row actions.** The Rust `bulk_retry_from_dlq` / `purge_dlq` paths are transactionally atomic across the matching rows; the spec explores arbitrary interleavings of individual `RetryFromDlq(j)` / `PurgeDlq(j)` which is a strictly weaker claim. Safety invariants hold under both framings; a refinement with a `BulkScope` set variable could tighten this.
- **Unique-claim conflicts on `retry_from_dlq`.** The Rust contract says retry-from-dlq returns `UniqueConflict` and leaves the DLQ row intact when a replacement owns the unique slot. The model doesn't have unique keys, so TLC simply explores `RetryFromDlq(j)` whenever the precondition holds. Preserving-the-DLQ-row-on-conflict is enforced by the transaction in `QueueStorage::retry_from_dlq`: it deletes the DLQ row, then `apply_unique_claim_changes_tx` refuses the claim and the error returns before the commit, so the delete rolls back.

`AwaAsyncClaimCursor.tla` refines async claim acknowledgment, WAL durability, standby promotion and post-commit sequence replay. Its safe config checks no skipped jobs; `AwaAsyncClaimCursorUnguarded.cfg` preserves the lost-claim cursor-skip counterexample.

`AwaClaimCursorFold` covers v048's prefix/range proof, post-commit advances for every claim, and in-claim recovery when an advance is lost, including gaps, tombstones, legacy leases and segment changes. Its non-prefix config is an expected counterexample. `AwaClaimLaneScheduling` checks the two-lane dispatch case: the fixed policy reaches the lower-priority ready lane on the next poll, while the old skip policy produces an empty poll. `AwaClaimTargetBound` (#885) models the claim as separate resolve, lock, re-resolve, head and read statements with movers, interleaved enqueues and prune between them; the hardened claim passes and the three unbounded configurations are expected counterexamples. See `MAPPING.md` for SQL premises and the separate asynchronous durability boundary.

`AwaMaintenanceCursorAdvance.tla` models the maintenance leader advancing a lane's claim cursor over a spent prefix outside a claim (#779), against enqueue, claim, cancel and move on the same lane, with the SQL's window and claim-check cap. The default, wide, unlocked and cursor-loss configs check that no claimable row falls behind the cursor; the skip-invisible and out-of-order-enqueue configs preserve the counterexamples, and the progress config is a witness that the advance passes tombstones. `ClaimNeverStalls` requires that a claim can always claim or move the cursor on a lane with a live row, and the repair-stops-at-gap config preserves its counterexample: a claim repair that steps only from a spent row at the cursor stalls behind a rolled-back reservation.

[Claim routing experiment](claim-routing.md) covers the #721 lock probes and the `AwaClaimRoutePublication` model. The lagging configuration reproduces a skipped lane position when a batch sees rows ahead of the route index. `AwaClaimRuns` checks bounded lookups across rollback gaps in the compact directory. `AwaClaimRunSeal` checks empty polls after sealing and the nonblocking handoff between maintenance and late writers. `AwaClaimRunReuse` checks retirement and slot reuse across old writer snapshots.
