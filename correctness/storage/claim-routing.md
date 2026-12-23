# Claim routing for #721 and #928

The [PostgreSQL test](../../awa-model/tests/claim_routing_experiment.rs)
starts from the installed receipt-mode functions on 16 queue slots. It
uses the v066 owner operation for compact routing. Only the full mirror
control uses a test-only installer.

The correctness tests run in the regular Rust suite. For the additional
timing, memory and WAL diagnostics, use a quiet disposable PostgreSQL
cluster with database creation privileges and access to
`pg_backend_memory_contexts`. WAL counters are cluster-wide.

```sh
SQLX_OFFLINE=true cargo test -p awa-model --test claim_routing_experiment \
    -- --include-ignored --skip soak:: --nocapture --test-threads=1
```

## Isolating the lock

The first job finishes in slot 0. After rotation the same lane has a live
job in slot 1. The test rolls back each probe so the job remains available.
It checks granted child locks through `pg_locks` and separately holds
`ACCESS EXCLUSIVE` from a second transaction. The two negative controls must
time out with SQLSTATE 55P03. The final probe includes planning on fresh
connections while all eight slot-0 children are locked.

| Receipt-mode claim | Slot-0 children locked with a custom plan | Slot-0 children locked with a generic plan |
| --- | --- | --- |
| Installed dispatcher and slot function | segments | segments, entries, attempt batches, tombstones |
| Read the route projection everywhere | none | entries, attempt batches, tombstones |
| Also address children directly after routing | none | none |

The [projection](../../awa-model/tests/fixtures/claim_routes.sql) retains
every segment boundary, generation and first run time. This preserves the
priority-aging inputs, including when the cursor sits inside a segment.
The dispatcher still re-resolves after locking the lane. An evidence fold
can change the selected slot again, so the test specializes the evidence
probe and the subsequent head read separately. The slot function still
bounds the batch in its own snapshot. See [ADR-054](../../docs/adr/054-claim-target-bound.md).

The held-lock cases cover a live claim, a lane with only an aborted
reservation, and an aborted reservation before a tombstone and a live
row. A separate case reserves and inserts before rotation, commits after
rotation and recovers a missing post-commit advance across slots. A
committed row in the old generation remains eligible. A worker must still
read that child when the old row is next.

## Publication

[AwaClaimRoutePublication](AwaClaimRoutePublication.tla) checks one batch
in one snapshot. Even an ordered, asynchronously published prefix can lose
work. For lane positions 1, 2 and 3 in slots A, B and A, publish only the
first route. The A child can supply both 1 and 3. The missing B route
leaves the batch unbounded and the resulting claim evidence advances the
cursor to 4. The SQL test reproduces this by hiding the suffix inside a
transaction, then rolls it back and verifies the full projection returns
1, 2 and 3 in order.

Atomic publication passes. A second passing model caps the batch at the
first unpublished position. This assumes a trustworthy contiguous prefix
including resolved aborts. A maximum observed sequence number cannot prove
that property. The model checks safety only. Waiting for a publisher could
still delay claims.

## Costs and limits

The timing probe measures the SQL round trip for eight jobs, excluding
connect, begin and rollback. Cold samples are the first call on 20 fresh
connections. Warm samples use calls 12 through 31 on each. The benchmark
always runs stock first. Treat it as a diagnostic for planning overhead.
A release decision needs concurrent workload measurements, including
pinned snapshots, cold backends and rotation.

One local run against `f7edfa11`, in milliseconds with automatic plan
selection, produced these medians. Each server had its own data directory
on tmpfs. Other tests could share the host CPU.

| PostgreSQL | Cold stock | Cold specialized | Warm stock | Warm specialized |
| --- | ---: | ---: | ---: | ---: |
| 17.12 | 17.66 | 15.55 | 0.982 | 0.758 |
| 18.7 | 18.01 | 15.95 | 1.006 | 0.774 |
| 19.0 | 18.78 | 16.20 | 1.026 | 0.796 |

Keep legacy evidence queries out of the generated receipt-mode dispatcher.
On PostgreSQL 18, expanding those unreachable branches for all 16 slots
took the first prototype to a 23.66 ms cold median against 18.28 ms stock.

The write probe inserts 50,000 single-position segments without job bodies.
On PostgreSQL 18 the extra heap and two indexes used 185 bytes per
segment and raised insert WAL from 390 to 690 bytes per segment. Truncating
the segment child took 3.4 ms on stock and 21.4 ms with the cleanup trigger.
These are segment costs. An enqueue can put many jobs into a single segment. Deleting the
copies under the truncate lock scales with slot depth and leaves dead
tuples under pinned snapshots. This makes the mirror unsuitable for a
release.

## Compact directory (#928)

The [v066 directory](../../awa-model/migrations/v066_claim_routes.sql)
can answer one question cheaply. Could this slot contain a segment past
the cursor? Each covered slot has an upper bound for each lane present at
the scan, plus any later inserts. The bound is the maximum exclusive end.
If the bound is missing or at most the cursor, a covered slot cannot
supply a row. An uncovered slot always needs a physical probe.

For a slot with 1,000 consecutive segments in one lane this takes one
summary row. Alternating between two slots takes two rows. A hole in A
followed by B then A still requires the worker to read B first. The
worker probes the actual segments in every candidate slot and takes the
earliest one. This preserves the precise timestamp for priority aging
even when the cursor lies inside a long segment. It can cost more probes
when one lane has outstanding work across the whole ring.

### Activation and maintenance

[Activation](../../docs/upgrade-0.6-to-0.7.md#optional-compact-claim-routing-v066)
installs the dispatcher with all slots initially uncovered. It needs no
segment scan or segment writer lock. A snapshot from before activation
can see no slot rows. The lookup generates the complete range of slot
numbers and treats missing state as uncovered too. Both old and new
claims read the same physical rows throughout.

1. Under the ring serializer, maintenance tries a short nonwaiting
   writer lock on the inactive segment child. An existing writer makes
   this attempt defer. On success it installs an insert and update row
   trigger on that child. Parent inserts, direct child inserts and a
   partition move all reach the destination trigger. The trigger appends
   a bound as the schema owner using the inserted row alone. Producers
   need no directory grants. The directory rejects out-of-ring slots.
   The actor taking the child lock
   determines which trigger fires, even with an older transaction snapshot.
2. Release the serializer and DDL locks. In a separate READ COMMITTED
   transaction, lock the guard state row and take an access-share lock
   on the child. Delete the previous bounds for this slot. **After** the
   delete, scan the child and group by lane. Commit the new bounds and
   the coverage flag together. A writer seen by the delete is visible to
   the subsequent scan. A concurrent commit invisible to the delete keeps
   its own bound. If the scan sees it too, duplicate bounds are harmless.
   Reversing the statements could erase a commit between scan and delete.
3. Before prune takes exclusive locks, it checks for a committed summary.
   If the rotator crashed or a prior writer prevented guard installation,
   prune releases the serializer, retries maintenance and defers the
   truncate. A truncate can only make the stored bound too high. The next
   scan of that physical slot replaces the previous generation's rows.
   There is no deletion loop under the truncate lock.
4. When rotating into an empty slot, disable its trigger and withdraw
   coverage in the rotation transaction. An insert into that active slot
   now does no directory work. If a writer prevents the change, the
   trigger stays active and the slot can be scanned directly. A summary
   holding the slot row instead leaves both flags unchanged. A guarded
   current slot signals a pending reopen. Maintenance retries after commit
   and on queue ticks that skip rotation. The reset path clears the old
   bounds and reconciles the new current slot.

[Parked slots](../../docs/adr/058-parked-slots.md) are in the directory as
sealed slots that never reopen (v076). Only a move writes to them. A move
also deletes and rescans the bounds of its lane in both slots, with the
same order of statements as step 2 and under the same guard row lock, so a
claim stops probing the slot its rows left. Emptying a parked slot
withdraws coverage, and the next refresh drops its bounds.

Rollback switches readers to the stock dispatcher. Maintenance and the
late-write triggers continue so a claim already using the new dispatcher
cannot miss a subsequent commit.

### Claims and model checks

The dispatcher re-resolves after taking the lane lock and after folding
evidence. The head, spent prefix and batch each compute their own bound
in the statement that reads the rows. In each other slot, the first
segment past the cursor suffices. In the target slot a different generation
can intervene, so inspect up to the batch limit plus one in index order.
The earliest different target across these probes caps the read. This is
the [ADR-054](../../docs/adr/054-claim-target-bound.md) argument applied
per child. A failed nonwaiting lock on a candidate returns no target or
bounds the read at the cursor. Skipping a busy candidate could lose work.

[AwaClaimRouteActivation](AwaClaimRouteActivation.tla) checks that covered
bounds never underestimate physical ends during activation, rollback,
publication, abort, truncation and reuse. All five negative controls
violate that invariant. See the [mapping](MAPPING.md) for the assumptions.
The earlier run-start prototype used a parent statement trigger, a
generation permit and a retirement watermark. Its models remain as
controls. It added a lookup for every statement and could retire only
256 markers per prune tick.

The PostgreSQL tests exercise the writer lock and snapshot boundaries,
including activation while a transaction already holds row-exclusive locks
on the segment map and another producer completes before activation commits.
A separate test exclusively locks both directory tables through active
enqueues on three successive slots. Other tests cover a late insert
during refresh, direct writes, failed guard changes, pre-activation
snapshots and a producer holding a snapshot across a complete ring wrap.
The move test relocates whole segments under both lane locks. It remains
a synthetic test of a lane without outstanding evidence. See the additional
[mover requirements](../../docs/adr/054-claim-target-bound.md#mover-obligations).

### Fleet cleanup

Run the segment-only pressure test on a disposable cluster with
`pgstattuple` available and permission to install it.

```sh
SQLX_OFFLINE=true AWA_ROUTE_FLEET=32768 AWA_ROUTE_CYCLES=6 \
  cargo test -p awa-model --test claim_routing_experiment fleet_cleanup \
  -- --ignored --nocapture
```

Each generation inserts one segment for every synthetic lane. This
maximizes the ratio of summaries to segments. It does not model the
cost of provisioning a lane, its jobs or worker sessions. The test
checks maxima, trigger state, coverage and generation progress at each
rotation. A pinned snapshot spans six full turns of the 16-slot ring.
The test releases the snapshot, vacuums, measures the heap directly
and runs another turn to check reuse.

### Concurrent workload

Use separate disposable clusters for the baseline and candidate.
`AWA_ROUTE_STOCK=1` selects the stock dispatcher. For a comparison with
main, compile the same test harness against main and use that flag there.
The harness samples cluster WAL between setup and final drain.

```sh
SQLX_OFFLINE=true AWA_ROUTE_SECONDS=240 AWA_ROUTE_LANES=16 \
  AWA_ROUTE_WRITERS=2 AWA_ROUTE_PERIOD_MS=100 AWA_ROUTE_PREWARM=1 \
  cargo test -p awa-model --test claim_routing_experiment rotation_soak \
  -- --ignored --nocapture
```

Each producer enqueues eight jobs per period. The single worker per
lane checks every position, completes each batch, sleeps 15 ms after
empty polls and checks for extra jobs after drain. A repeatable-read
snapshot stays open throughout. Maintenance rotates every three seconds
and starts pruning after 15 rotations. Omit `AWA_ROUTE_PREWARM` to include
pool growth in the measurement. Synchronized producer bursts, shared CPU
and PostgreSQL's cache state affect the tails.

### Measurements for v066

The following runs used disposable local PostgreSQL clusters on tmpfs.
The tests ran on a shared host. Medians for eight-job SQL claims use the
cold and warm sampling procedure above. Memory is total backend memory in
MiB after 12 passes over all 16 slots. Pairs are stock / compact.

| PostgreSQL | Cold ms | Warm ms | Warm p95 ms | Memory MiB |
| --- | ---: | ---: | ---: | ---: |
| 17 | 25.43 / 18.79 | 1.554 / 1.428 | 2.469 / 1.977 | 13.97 / 13.93 |
| 18 | 22.22 / 16.37 | 1.365 / 1.267 | 1.903 / 1.726 | 14.63 / 14.90 |
| 19 | 18.08 / 12.53 | 0.972 / 0.987 | 1.385 / 1.246 | 14.36 / 14.63 |

On PostgreSQL 18, a server-side loop of 10,000 single-segment statements
repeated seven times took a median 10.87 µs per insert on stock, 10.59 µs
on the active child after rotation and 20.50 µs on a guarded child.
The 50,000-segment active insert emitted 390 WAL bytes per segment in
both cases. These are costs of inserting the segment alone.

The 32,768-lane PostgreSQL 19 cleanup run completed 112 rotations and
98 prunes, checking 3,670,016 segment inserts. Rotation including refresh
took 419 ms at p50 and 541 ms at p95. Prune took 15.3 and 21.6 ms.
The visible directory held 524,288 rows at each wrap. During the six
pinned wraps its table and indexes grew from 70.8 to 426.3 MB. After
the pin ended, vacuum left 524,288 live rows, zero dead rows and 157.4 MB
of free heap space. The seventh wrap brought allocated size to 432.7 MB.
Keeping up with logical cleanup does not bound physical space while a
snapshot remains open.

On PostgreSQL 18, 16 synchronized lanes with two producers each offered
2,560 jobs/s against main (`3beb9dfe`) and compact routing. The prewarmed
240-second run completed 614,400 jobs per variant with 79 rotations,
65 prunes and no blocked prunes. WAL was 1,474 / 1,477 bytes per job.
Other builds and the cleanup stress test shared the host during this run.

| Call | p50 ms | p99 ms |
| --- | ---: | ---: |
| Enqueue | 29.58 / 27.70 | 135.02 / 127.65 |
| Live claim | 15.87 / 14.54 | 68.13 / 58.23 |
| Empty poll | 3.80 / 3.98 | 17.31 / 15.44 |
| Rotate | 58.80 / 78.48 | 495.73 / 834.74 |
| Prune | 79.42 / 85.75 | 681.12 / 479.56 |

An earlier six-minute run with the clusters assigned the other way
around used trigger removal on reopen. Both variants completed 921,600
jobs with 119 rotations and 105 prunes. Claim p99 was 34.55 / 28.05 ms,
enqueue p99 was 44.22 / 45.43 ms and enqueue p50 was 23.56 / 25.91 ms.
End-to-end enqueue latency varied in both directions. The final version
disables the trigger on reopen so readers can keep their access-share locks.
