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

A lower-cost design should keep the authoritative slot-local segments and
test whether a directory of consecutive runs of the same slot and generation
can bound a claim. It must preserve exact run-time ordering within a run,
handle A/B/A interleaving and avoid a hot row updated on each enqueue.
Reclamation must stay bounded while the exclusive lock is held.

The fixture assumes a quiescent backfill, append-only writers and whole-child
truncation. It provides no rolling cutover, mover support, trigger trust
registration or privilege rollout. It covers receipt-mode claims only.
Lifecycle operations and retirement still need independent lock checks.
