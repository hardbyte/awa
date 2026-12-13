# Claim routing experiment for #721

The [opt-in PostgreSQL test](../../awa-model/tests/claim_routing_experiment.rs)
starts from the installed receipt-mode functions on 16 queue slots. It
rewrites only a disposable sqlx database. No migration or runtime option
installs this layout.

Use a quiet, disposable PostgreSQL cluster with database creation privileges.
The WAL counters are cluster-wide. Run one test at a time.

```sh
SQLX_OFFLINE=true cargo test -p awa-model --test claim_routing_experiment \
    -- --ignored --skip rotation_soak --nocapture --test-threads=1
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

## Compact directory experiment (#928)

The [second fixture](../../awa-model/tests/fixtures/compact_claim_routes.sql)
keeps exact segments and aging timestamps in the slot children. Its
statement trigger orders the newly inserted segments by lane and position.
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
   the previous child or updates the previous run.
2. After rotation raises the floor, maintenance tries the exclusive
   advisory lock for the old generation. An unfinished extender causes
   maintenance to defer. On success, a fresh READ COMMITTED statement
   reads the last real segment in each open run, bounded by the next
   start, and records the exclusive end. A retry can skip closed runs.
3. Commit the seal **before** attempting exclusive retirement locks.
   A poll that sees the sealed end can skip A at position 2 even when B
   has no rows. A poll that still needs position 1 must read A.

The floor is independent of transaction snapshots. Sampling it before
taking the permit would let a stalled producer extend a run after
maintenance had sealed it. [AwaClaimRunSeal](AwaClaimRunSeal.tla) checks
coverage after commit, rollback and retry, and checks that the permit
never forces a producer to wait. Its negative controls leave the end
open, omit the writer
fence, allow late extension, cache the floor too early or block the writer.

`compact_gap_at_rotation` rejects a seal on the active generation and
one using a stale transaction snapshot. Rolling back the seal reproduces
the empty-poll lock timeout. After a committed seal and retry, the test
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

Truncation advances one slot epoch transactionally. This hides retired
runs immediately. A separate sweep deletes at most the requested number
of expired rows. A test rolls truncation back, commits it, reuses the
slot and sweeps one row at a time.

### Measurements

The eight-job SQL probe on `94e15a7b` with automatic plans gave these
medians in milliseconds. Each server ran on tmpfs and shared host CPU
with the rotation comparison. Compare each variant to its own control.

| PostgreSQL | Cold stock | Cold compact | Warm stock | Warm compact |
| --- | ---: | ---: | ---: | ---: |
| 17.12 | 22.28 | 19.36 | 1.188 | 1.006 |
| 18.7 | 21.47 | 18.73 | 1.246 | 1.015 |
| 19.0 | 21.30 | 17.64 | 1.210 | 1.006 |

On PostgreSQL 18 the 50,000-segment bulk insert produced one run.
Both stock and compact insert WAL rounded to 390 bytes per segment.
Truncation took 2.87 ms on stock and 3.43 ms with the epoch trigger.
These figures exclude sealing and sweeping. Across 1,000 individual
inserts in one transaction a steady target produced one run and
alternating targets produced 1,000.

### Pinned-snapshot rotation soak

Run the [timed test](../../awa-model/tests/claim_routing_experiment/soak.rs)
on a disposable cluster. Set `AWA_ROUTE_STOCK=1` to measure the installed
functions. Leave the variable unset for the revised directory.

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

Three PostgreSQL 18.7 instances on tmpfs ran in parallel for five
minutes on the same host, overlapping other test workloads. The previous
draft used the same harness without the maintenance seal. All three
completed 192,000 jobs in order, with 99 rotations, 85 prunes and zero
blocked prunes each. The revised seal never deferred in this workload.

Times are p50 / p95 / p99 in milliseconds.

| PG18.7 | Enqueue | Live claim | Empty poll |
| --- | ---: | ---: | ---: |
| Stock | 3.31 / 4.45 / 5.57 | 5.59 / 9.04 / 13.51 | 1.07 / 1.94 / 3.31 |
| Previous compact (`cb26e405`) | 3.47 / 4.76 / 5.95 | 3.99 / 5.96 / 7.63 | 0.95 / 1.90 / 2.63 |
| Revised compact | 3.52 / 4.89 / 6.37 | 3.96 / 5.72 / 7.31 | 0.91 / 1.90 / 2.67 |

Live claims were faster at all three percentiles in this run. Empty
poll p99 was 0.04 ms higher than the previous draft. Enqueue p99 was
0.80 ms above stock and 0.42 ms above the previous draft. The held-lock
tests rule out the specific wait on the previous child. They cannot
establish zero producer overhead. The single shared-host comparison
also cannot establish a latency guarantee.

Over roughly 101 seconds late in the soak, cluster WAL per inserted job
was about 1,518 bytes for stock, 1,491 for the earlier draft and 1,497
for the revision. These are deltas of `pg_current_wal_insert_lsn()`
divided by the change in the entry children's `n_tup_ins`. Statistics
can lag. The figures include other work on each dedicated cluster. Both
compact directories had 60 visible runs and no expired rows awaiting
sweep at both samples. Estimated dead tuples in each directory rose
from 392 to 656 while the snapshot stayed pinned.

### What remains for #928

- Every retirement path, including recovery after a crash, must enforce
  the committed seal before exclusive locking. A reader with a pre-seal
  snapshot can still touch the old child. The pinned transaction in the
  soak retains tuples and does not itself issue claims.
- The permit removes the need to wait for maintenance on enqueue. It
  does not remove per-lane serialization, the trigger's CPU cost or
  possible pressure on the advisory lock manager at high concurrency.
  Long transactions can defer sealing. Bound seal work across many
  lanes and track the sweep backlog and dead tuples over longer pins.
- The soak covers steady traffic in four lanes. Repeat with bursts,
  same-lane writers, larger backlogs, fragmented targets and many cold
  clients. Measure memory and prune duration under the release workload.
- Both fixtures assume ordered parent inserts, a quiescent backfill and
  whole-child truncation. Moving rows, trigger trust, runtime privileges,
  mixed versions, backfill verification and a rolling cutover remain open.
  Lifecycle operations, legacy claims and claim-ring locks need separate
  checks.
