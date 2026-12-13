# Claim routing experiment for #721

The [opt-in PostgreSQL test](../../awa-model/tests/claim_routing_experiment.rs)
starts from the installed receipt-mode functions on 16 queue slots. It
rewrites only a disposable sqlx database. No migration or runtime option
installs this layout.

Use a quiet, disposable PostgreSQL cluster with database creation privileges.
The WAL counters are cluster-wide. Run one test at a time.

```sh
SQLX_OFFLINE=true cargo test -p awa-model --test claim_routing_experiment \
    -- --ignored --nocapture --test-threads=1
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
keeps the original slot-local segments authoritative. Its statement trigger
orders inserted segments within each lane and records a run whenever the
slot or generation changes. A/B/A needs three runs. Appends to the same
run leave its directory row unchanged even across statements. The trigger
relies on the lane reservation lock and ordered appends through the parent.

The last run has an open upper bound. On a change of target, the trigger
reads the previous child's actual exclusive end, closes that run and
opens the next in the inserting transaction. Consider A at position 1,
an abort at 2 and B at 3. Giving A an exclusive end of 3 would point a
cursor at 2 back to A, which has no eligible rows. The correct end is 2.
[AwaClaimRuns](AwaClaimRuns.tla) checks this distinction against the exact
visible prefix. The SQL test holds A exclusively while claiming B from
the gap.

Lane selection still needs the exact timestamp at the cursor. A
`STABLE` helper reads the selected segment child in the calling snapshot.
The aging test advances inside one run and checks that a competing
priority wins as soon as its head is older.

The same eight-job timing probe on `94e15a7b` plus the compact fixture
gave these medians in milliseconds. The three test clusters ran in
parallel on the same host. Compare each variant to its own stock control.

| PostgreSQL | Cold stock | Cold compact | Warm stock | Warm compact |
| --- | ---: | ---: | ---: | ---: |
| 17.12 | 18.17 | 15.90 | 1.007 | 0.788 |
| 18.7 | 18.48 | 16.91 | 1.016 | 0.818 |
| 19.0 | 17.52 | 17.20 | 1.018 | 0.821 |

### Retirement and cost

Each slot has an epoch. Truncation increments one epoch transactionally
and hides that slot's old runs. A separate sweep deletes at most the
requested number of expired runs. The test aborts a truncation, commits
another, reuses the slot and sweeps one row at a time. The epoch is local
to this experiment and independent of the ring generation.

On PG18 at `94e15a7b` plus these fixtures, the 50,000-segment insert
produced one directory row. Both stock and compact insert WAL rounded
to 390 bytes per segment. Truncation took 3.30 ms on stock and 3.34 ms
with the epoch trigger in one run. This measures one bulk insert and
one truncation. It excludes deferred cleanup. Across 1,000 individual
inserts in one transaction, a steady target produced one run and an
alternating target produced 1,000. Measure the distribution of run lengths
under concurrent rotation before projecting storage or throughput savings.

### Outstanding conflicts

- A drained lane with an aborted reservation after its last committed
  segment still has an open run. Until another target publishes a run,
  an empty poll can lock the old segment child. `compact_gap_at_rotation`
  reproduces that timeout before checking the live claim after publication.
- The first enqueue into a different target reads the old child to close
  its run. This can wait behind prune. If a truncate wins between the
  directory lookup and that read, the strict lookup can also fail. The
  handoff needs a separate concurrency protocol and tests before rollout.
- A slot epoch bounds the change made by the truncate trigger. The sweep
  still needs scheduling, backlog and pinned-snapshot measurements. A
  highly fragmented lane can approach one directory row per segment.

Both fixtures assume a quiescent backfill, append-only writers and
whole-child truncation. Neither provides a rolling cutover, mover support,
trigger trust registration or privilege rollout. The probes cover
receipt-mode claims. Lifecycle operations and retirement need independent
lock checks.
