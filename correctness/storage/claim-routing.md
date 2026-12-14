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
    -- --include-ignored --skip rotation_soak --nocapture --test-threads=1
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
keeps exact segments and aging timestamps in the slot children. Its
statement trigger groups inserted segments by lane. A mixed-target
statement also orders each affected lane by position.
A change of slot or generation publishes a run start in the same transaction
as the rows. A/B/A needs three starts. Ordinary appends within a run leave
the directory untouched. This relies on ordered reservations and inserts
through the parent.

### Two conflicts at rotation

Suppose A contains position 1, the worker drains it, and the producer
reserves 2 but rolls back. The cursor now points at 2. The next committed
row in B will start at 3. Giving A an exclusive end of 3 would send an
empty poll to A. Its true end is 2.

In `cb26e405` a poll still opened A until the first producer in B looked
up the exact end in A and updated the previous run. Holding the old
children exclusively blocked both the poll and the producer. The revised
protocol moves that read to maintenance.

1. The producer tries a transaction-scoped shared advisory lock for its
   target generation, then samples the queue ring's generation floor.
   Current writers can extend an open run concurrently across lanes. A
   producer that misses the lock or observes an older target publishes a
   separate, closed run using only its inserted segments. It never reads
   the previous child or updates the previous run. Writers above READ
   COMMITTED always publish a closed run because their snapshot can
   predate earlier lane appends.
2. After rotation raises the floor, maintenance tries the exclusive
   advisory lock for the old generation. An unfinished extender causes
   maintenance to defer. On success, a fresh READ COMMITTED statement
   reads the last real segment in each open run, bounded by the next
   start, and records the exclusive end. Each transaction seals at most
   256 runs by default. A busy permit or remaining work returns false.
   Retry in a new transaction so each batch commits independently.
3. Commit the seal **before** attempting exclusive retirement locks.
   A poll that sees the sealed end can skip A at position 2 even when B
   has no rows. A poll that still needs position 1 must read A.

The floor is independent of transaction snapshots. Sampling it before
taking the permit would let a stalled producer extend a run after
maintenance had sealed it. [AwaClaimRunSeal](AwaClaimRunSeal.tla) checks
coverage after commit, rollback and retry, and checks that the permit
never forces a producer to wait. Its negative controls leave the end
open, omit the writer fence, allow late extension, cache the floor too
early or block the writer.

`compact_gap_at_rotation` rejects a seal on the active generation and
one using a stale transaction snapshot. It rolls back a seal and opens
a reader before retrying. After a committed seal and retry, the test
holds every old child exclusively through fresh and warm empty polls in
all three plan modes, a real batch enqueue and the claim of position 3.
Other tests hold an extending transaction open across rotation, write a
stale target after sealing, and commit a late writer while maintenance
still holds both its permit and the updated row.

### Routing before and after sealing

Claims do not wait for a maintenance tick. A `STABLE` lookup checks the
latest run first. If it starts after the cursor, the lookup finds the
start at or immediately before the cursor and its immediate successor.
An open predecessor can be exhausted. Look up the real timestamp in its
child strictly before the successor, then fall through to the successor
if needed. In A, rollback, B, A an unbounded timestamp lookup could find
the *second* A before B. Both [AwaClaimRuns](AwaClaimRuns.tla) and
`compact_unsealed_gap` exercise this case. The dispatcher resolves again
after locking the lane and after folding evidence. The batch still stops
before the next different target in its own snapshot.

When a pre-seal snapshot still shows an open predecessor and the floor
has advanced, a probe past its start takes an access-share lock with
`NOWAIT`. If the child is busy, the probe returns no work. It cannot
treat a lock failure as evidence of a gap. A regression test leaves a
live row behind that lock and checks the next two claims in order.

`compact_move_during_claim` holds a claim between its snapshot and the
head lock, then moves whole segments under both lane locks. The mover
rebuilds the affected directory in the transaction that moves the rows.
The claim must recover a B/A/B/A prefix before newly enqueued work.
This covers a lane without outstanding evidence. See the additional
[mover obligations](../../docs/adr/054-claim-target-bound.md#mover-obligations).

### Slot reuse

The first version copied an epoch from the writer's snapshot. With a
REPEATABLE READ snapshot from before a full ring wrap, the new row
committed in slot 0, generation 16, with the old epoch. The worker saw
an empty lane. `compact_producer_snapshot_before_reuse` reproduces that
case with the real ring cursor, rotation and prune.

Every new run now receives an identity value after the writer holds a
lock on its segment child. Under the exclusive truncate lock the trigger
records the latest allocated ID for that slot. The sequence is shared
and must use `CACHE 1`. Other slots can advance it harmlessly. The slot's
next insert must get a larger ID, even under a stale transaction snapshot.
Rolling back the truncate rolls back the boundary. A separate sweep
deletes expired runs in bounded batches. [AwaClaimRunReuse](AwaClaimRunReuse.tla)
checks both the old epoch failure and premature ID allocation.

### Measurements

The eight-job SQL probe on `94e15a7b` with automatic plans gave these
medians in milliseconds. Each server ran on tmpfs and shared host CPU
with the rotation comparison. Compare each variant to its own control.

| PostgreSQL | Cold stock | Cold compact | Warm stock | Warm compact |
| --- | ---: | ---: | ---: | ---: |
| 17.12 | 24.03 | 18.16 | 1.418 | 1.116 |
| 18.7 | 23.14 | 18.20 | 1.429 | 1.143 |
| 19.0 | 23.76 | 17.88 | 1.445 | 1.066 |

On PostgreSQL 18 the 50,000-segment bulk insert produced one run.
Both stock and compact insert WAL rounded to 390 bytes per segment.
Truncation took 3.87 ms on stock and 5.18 ms with the retirement trigger.
These figures exclude sealing and sweeping. Across 1,000 individual
inserts in one transaction a steady target produced one run and
alternating targets produced 1,000.

A separate test sealed 1,025 lanes containing nine segments each in
batches of 256, 256, 256, 256 and 1. It checked every exclusive end
before truncating and sweeping the same number of runs per batch.

The prototype memory test rolled a claim back three times in each slot
on a fresh connection per variant. After three passes on PostgreSQL 18,
`pg_backend_memory_contexts` reported 11.02 MiB of used memory for
stock and 12.81 MiB for compact. Cached plans accounted for 5.21 and
6.17 MiB respectively. The first version repeated the dispatcher's
control flow for every slot and used 13.65 MiB. Specializing only the
child reads saves about 0.84 MiB. This is one backend with every slot
warm. It excludes other connections and shared buffers.

### Pinned-snapshot rotation soak

Run the [timed test](../../awa-model/tests/claim_routing_experiment/soak.rs)
on a disposable cluster. Set `AWA_ROUTE_STOCK=1` to measure the default
functions. Leave the variable unset to activate compact routing. Both
variants use the Rust rotator and pruner without test-side maintenance.

```sh
SQLX_OFFLINE=true AWA_ROUTE_SECONDS=300 cargo test -p awa-model \
    --test claim_routing_experiment rotation_soak -- --ignored --nocapture
```

Four queues each have one producer offering eight jobs every 50 ms and
one worker claiming up to eight at a time. The worker checks every lane
position in sequence and verifies completion counts. It sleeps 15 ms
after empty polls. Maintenance rotates the 16-slot queue ring every
three seconds and prunes with zero retention once the ring fills.
A read-only repeatable-read transaction pins a snapshot throughout.
Timings cover the Rust enqueue and claim calls, excluding completion.

Set `AWA_ROUTE_LANES` and `AWA_ROUTE_WRITERS` to change the number of
queues and producers per queue. A single worker per queue checks for
gaps and duplicates, then polls once more after the expected last row.
The harness retries deferred seals before pruning the oldest generation.

The following PostgreSQL 18.7 trials ran on separate tmpfs clusters on
one host. Other test and compiler workloads shared the CPU, so compare
within a trial. The ten-minute trial captured the retirement protocol
before the final change to share dispatcher control flow. All variants
completed 384,000 jobs in order. Times are p50 / p95 / p99 in milliseconds.

| Variant | Enqueue | Live claim | Empty poll | Rotations / prunes |
| --- | ---: | ---: | ---: | ---: |
| Stock | 3.81 / 8.30 / 22.22 | 6.90 / 14.19 / 27.19 | 1.30 / 3.15 / 5.53 | 199 / 185 |
| Previous compact (`b10674e7`) | 4.20 / 8.86 / 21.32 | 5.18 / 10.14 / 18.50 | 1.14 / 2.79 / 4.68 | 198 / 184 |
| Revised retirement | 4.41 / 9.52 / 23.48 | 4.68 / 9.09 / 17.70 | 1.10 / 2.91 / 4.89 | 198 / 184 |

Both compact trials returned one blocked prune and made progress on
retry. Revised maintenance deferred twice. Seal p99 was 5.83 ms. Prune
p99 was 85.76 ms on stock and 97.64 ms on revised retirement. The
server logs showed internal lock retries on `done_entries` in all three
trials. See [#930](https://github.com/hardbyte/awa/pull/930) for the
separate batch-completion change.

A three-minute trial with eight lanes and two writers per lane offered
2,560 jobs/s. Both variants completed 460,800 jobs with 59 rotations,
45 prunes and no blocked prunes. Live claim p99 fell from 24.72 to
16.78 ms. Enqueue p99 rose from 25.07 to 25.53 ms. Passing the held-lock
test does not eliminate the trigger's CPU and lock-manager costs.

Over 425 seconds of the ten-minute trial, the change in cluster WAL
insert position divided by the change in `n_tup_ins` on the ready entry
children gave approximately 1,498 bytes per job for stock, 1,501 for the
earlier draft and 1,503 for the revision. These estimates include other
work on each cluster. Statistics can lag. At the two samples the revised
directory had 60 visible runs. The estimate of dead tuples increased
from 220 to 1,346 under the pin. Deletion bounds visible directory size,
but vacuum needs old snapshots to end before reclaiming dead tuples.

### Production integration

The [owner operation](../../docs/upgrade-0.6-to-0.7.md#optional-compact-claim-routing-v066)
installs the parent transition trigger and guards direct child writes.
Initial backfill finds islands using row-number differences. An independent
check numbers adjacent target changes, compares both directions including
multiplicities and rejects overlapping segments. Reinstalling a substrate
keeps its chosen dispatcher. The physical segments remain authoritative.

The Rust rotator raises the floor after commit and tries to reacquire the
ring serializer for one batch of seals. Prune checks the oldest slot again
under the same serializer. If it finds open runs it commits a batch and
returns blocked, so a later transaction can see the bounds before taking
the exclusive child locks. Truncation updates a slot watermark. Cleanup of
retired markers runs on later ticks. A synthetic mover in the tests
temporarily disables the parent guard under exclusive locks, then rebuilds
the affected queue in the same transaction. This is not a shipped mover
for #779.

### Integrated measurements

The current `compact_plan_memory` test runs 12 passes to include generic
plans. Each pass visits all 16 children in a fresh transaction per claim
on a single backend per variant. The compact dispatcher combines head,
tombstone and prior attempt checks, shares the bound lookup between
slots, and plans the timestamp and spent-prefix queries on demand.
Replanning the whole head query on each claim reduced memory further,
but raised PG18 median warm time from 1.01 to 1.30 ms, so that variant
was discarded.

Local diagnostics below show default / compact. Times are median SQL
round trips for eight jobs. Memory is used backend context space in MiB.
These clusters shared a host with other tests. In particular, differences
smaller than a few percent need repeated measurements.

| PG | Cold ms | Warm ms | Pass 3 MiB | Pass 12 MiB |
| --- | ---: | ---: | ---: | ---: |
| 17 | 19.88 / 14.13 | 1.04 / 0.91 | 10.43 / 10.56 | 13.94 / 13.32 |
| 18 | 19.66 / 13.57 | 1.07 / 0.91 | 11.02 / 11.32 | 14.62 / 14.23 |
| 19 | 18.95 / 13.29 | 1.03 / 1.03 | 10.73 / 11.02 | 14.34 / 13.95 |

The ten-minute PG18 comparison against `0d3f2aa3` used four lanes with
one producer each. Both variants completed all 384,000 jobs in order,
rotated 199 times and pruned 185 times with no blocked prunes. The
integrated trial preceded the final change to check the generation
permit even when prune sees no open marker. Times in ms are p50 / p95 / p99.

| Operation | Main | Compact |
| --- | ---: | ---: |
| Enqueue | 3.46 / 4.58 / 8.01 | 3.56 / 4.77 / 8.04 |
| Live claim | 5.65 / 9.33 / 15.13 | 4.10 / 5.95 / 8.21 |
| Empty poll | 1.04 / 1.94 / 3.55 | 0.90 / 1.93 / 2.79 |
| Prune | 20.72 / 29.69 / 43.60 | 21.49 / 28.64 / 40.78 |

Over 373 seconds, cluster WAL divided by inserted job count was
approximately 1,497 / 1,501 bytes per job. The directory held 60 live
and four retired markers at both samples. The dead tuple estimate rose
from 260 to 1,252 under the pin. Bounded deletion still depends on vacuum.

There is producer work even when the directory gets no new row. A local
PG17 SQL loop alternated the insert trigger off and on in one rolled-back
transaction. Median time over three 500-statement blocks for one segment
rose from 38 to 82 microseconds and for eight segments from 101 to 155
microseconds. The loop isolates segment insertion, excluding job payloads,
sequence reservations, network and commits. The `compact_producer_cost`
diagnostic measures the full enqueue path at batch sizes 1, 8 and 64.
