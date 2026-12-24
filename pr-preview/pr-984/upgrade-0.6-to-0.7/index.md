> For the complete AWA documentation index, see [`llms.txt`](../llms.txt).

# Upgrading from 0.6 to 0.7

The 0.6 → 0.7 upgrade is short: **the storage step is "be finalized."** Everything else in
0.7 is additive.

## Optional parked slots (v071)

No change is required during rollout. v071 installs functions and leaves
partitions, claim functions and plans as they are.

With parking enabled, a backlog nobody claims and an attempt that runs or
waits on a callback for a long time no longer stop storage reclamation for the
other queues. Once a ring is full, the maintenance leader moves what holds it
to slots outside it. Stalled jobs keep their order and are claimed as usual
when the queue is served again. Attempts go on running and end as usual. See
[ADR-058](../adr/058-parked-slots/index.md) for when and how.

Run as the schema owner once every runtime is on 0.7.0 or later, with your
storage schema in place of `awa`:

```sql
BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT awa.configure_ring_parking('awa', true);
COMMIT;
```

It refuses while a runtime seen in the last 90 seconds is older than 0.7.0, a
prerelease, or of unknown version. It works with
[compact claim routing](#optional-compact-claim-routing-v066) on or off (v076).
It adds two partitions to each queue-ring table and one to `leases` while claims and enqueues go on,
and copies the grants of the existing ones. A role you grant access to later
needs it on the `_1000` and `_1001` partitions (`leases` has only `_1000`),
`parked_slots` and
`ring_parking_state` too.

An older runtime that joins later can still claim and complete jobs. While it
is live, long attempts stay in the rings.

To stop further moves:

```sql
BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT awa.configure_ring_parking('awa', false);
COMMIT;
```

Rows already parked are still claimed, attempts already parked end as usual, and
their slots are still emptied.

`awa.maintenance.prune.parked_rows` counts the jobs moved, by lane, and
`awa.maintenance.prune.parked_attempts` the attempts.

## Optional compact claim routing (v066)

No change is required during rollout. Both the built-in and exported v066
migration install the configuration functions. They leave every existing
claim function and writer on its current path. Keep already-applied files
unchanged in checksum-based migration systems. Apply the new bundle as
a unit, including its discovery bootstrap and search-path epilogue.

This is an opt-in for receipt-mode schemas. The directory helps claims
avoid unrelated sealed queue partitions during prune. It covers neither
legacy leases nor lifecycle queries. Ready segments remain authoritative.
Claims read any slot without a summary directly. Ordinary writes to the
active slot need no directory access. Rehearse with your largest slot
and normal rotation frequency before opting in.

Run as the schema owner after completing the fleet rollout. The function
checks all runtime heartbeats from the last 90 seconds. A missing version
on a live row, a prerelease, malformed version or version below
`awa.claim_routes_min_version()` (0.7.0) blocks activation. An empty
fleet can initialize a fresh database. Runtime registration and snapshot
updates are excluded briefly at cutover. The normal job and lease
heartbeat tables are independent.

Activation changes the claim functions without scanning or locking the
segment map against writers. Use the actual storage schema in place of
`awa`. Grant runtime roles access in the same transaction. Omit the
grants in a single-role deployment. Producer-only roles, including
returning older producers, need no directory grants. A trigger owned by
the schema owner publishes late inserts on their behalf.

```sql
BEGIN ISOLATION LEVEL READ COMMITTED;
SELECT awa.configure_claim_routes('awa', true);
GRANT SELECT, INSERT, DELETE ON awa.route_ends TO awa_runtime;
GRANT SELECT, UPDATE ON awa.route_slots TO awa_runtime;
GRANT EXECUTE ON FUNCTION awa.sync_route_guards(boolean) TO awa_runtime;
COMMIT;
```

The rotator takes care of setup after rotation. To warm the directory
sooner, run the following between rotations, each statement in **its own
autocommit transaction** at `READ COMMITTED`. The first
tries to install a trigger on each inactive segment child with a nonwaiting
writer lock. It skips busy children. Committing before the second statement
releases those locks before the scan. The second records a maximum segment
end per lane and slot. A late writer adds a bound in its own transaction.
A trigger can remain on a newly opened slot if disabling it conflicts with
a writer or a summary holds the slot row. Writes remain safe but pay
for a marker until maintenance retries after commit or on the next
queue tick, even if the cursor stays in place.

```sql
SELECT awa.sync_route_guards();
SELECT awa.summarize_routes();
```

Check `SELECT enabled FROM awa.claim_route_state`. The table is absent
before first activation. Inspect progress with the following query.

```sql
SELECT s.slot, s.guarded, s.covered, s.slot = c.slot AS current
FROM awa.route_slots s CROSS JOIN awa.ring_cursor('queue') c
ORDER BY s.slot;
```

Normally only the current slot is unguarded and uncovered. Retry both
statements separately if other slots stay uncovered. Check for long-lived
transactions writing to those slots. Avoid changing the slot count or
manually altering the directory or its triggers.

Each refresh replaces the previous summary for the same physical slot
outside the prune lock. Budget for scanning the rotated segment child,
the number of distinct lanes per slot and any late writes. Monitor rotation
duration, `pg_total_relation_size('awa.route_ends')` and the table's
`n_dead_tup` in `pg_stat_user_tables`. Long snapshots delay vacuum.
Once the oldest snapshot ends, vacuum can make space reusable while the
allocated size stays high.

To switch readers back as owner, run
`SELECT awa.configure_claim_routes('awa', false)`. Maintenance and late
write capture continue for in-flight claims. Keep the grants in place.
Re-enabling uses the same directory.

Compact routing and [parked slots](#optional-parked-slots-v071) work together
from v076, enabled in either order. Routing keeps claims from locking the slots
that prune wants, and parking empties the slots that stalled jobs and long
attempts hold. With both on, the directory lists slots 1000 and 1001 too, and
they stay guarded and covered.

The [released-artifact rehearsal](https://github.com/hardbyte/awa/blob/main/awa/tests/rolling_upgrade_rehearsal_test.rs)
covers the mixed fleet on the default read path. Its separate producer
case uses the released Python client before activation, after rotation
with compact reads, and after reader rollback. It exercises compatibility
of the old insert path, not mixed maintenance leadership with routing enabled.

## Restricted runtime roles and v049

v049 refreshes lane-sequence helpers in the default and existing custom
queue-storage schemas without changing function signatures or cursor semantics.
Existing provisioned lanes run without schema CREATE; single-role owners retain
lazy creation. The migration adds no runtime version gate or authority flip.

A [migrate-first rehearsal with released `awa-pg==0.6.7`](https://github.com/hardbyte/awa/pull/501#compatibility-evidence)
verified a restricted worker completing jobs on the upgraded schema. That
rehearsal does not cover concurrent mixed-version rollouts.

External migration runners must apply the complete generated
`awa migrate --sql --from 48 --to 49` bundle: it refreshes the installer
definition before replacing lane helpers in the installed schemas. From v053,
runtimes without DDL privileges create lanes themselves through the schema
owner's provisioning functions, so `awa storage prepare-queue` is optional.

## Lane ownership and v053

Before v053 a lane's sequences belonged to the role that first enqueued into,
claimed from or promoted into it. With several runtime roles, only roles whose
default privileges covered that role could use the lane; any other role failed
with `permission denied for sequence`. v053 installs `SECURITY DEFINER`
`provision_lane` and `provision_lane_sequences` functions, owned by the schema
owner, in each queue-storage schema. The lane helpers create sequences through
them, with grants that mirror the lane's head table. Once v053 commits,
`awa migrate` gives every existing lane sequence to the schema owner and adds
its missing grants, as far as it is allowed to, one sequence per short
transaction with a bounded lock wait.

0.6 and earlier 0.7 binaries call the same helpers, so lanes they create after
v053 are owned by the schema owner too. A 0.7 binary running ahead of v053
detects that `provision_lane` is missing and creates lanes as before.

To adopt it:

1. Run `awa migrate` with the schema owner as the effective role, as described
   in [Database roles](../security/database-roles/index.md).
2. Check the remaining state: `awa storage lane-sequences` (read-only, exits 2
   while lanes need repair). This command requires v053 to be installed.
3. Read the migrate output. Any lane sequence it could not repair is listed in
   a warning. A busy one needs another run of
   `awa storage lane-sequences --repair` as the migration role (without
   `PGOPTIONS`); the others name the roles that can repair them. See
   [Check and repair lane ownership](../security/database-roles/index.md#check-and-repair-lane-ownership).

External migration runners apply the generated `awa migrate --sql --from 52
--to 53` bundle, which does not repair existing lane sequences, then run
`awa storage lane-sequences --repair` as the migration role itself.

### New queue lanes during the roll

When `QueueStorage` is the first to use a `(queue, priority)` lane, through a batch enqueue or a worker promoting scheduled or retried jobs, it writes the lane's `queue_lanes` row before taking its provisioning lock, the order SQL inserts already use. 0.6.15 and earlier, and 0.7 builds before this fix, take them the other way round. Until every `QueueStorage` process is upgraded, an older one and any other producer that are both first to use the same lane can still deadlock, and one transaction fails with `40P01`. Lanes that already exist are unaffected. To avoid it during the roll, create the lanes of a queue or priority before traffic first reaches it with `awa storage prepare-queue`, or retry the failed transaction. No schema change is involved.

## Custom-schema discovery during migration

Migration bundles discover custom substrates using catalog metadata without
evaluating their views or functions. Schemas, relations, routines and types
must belong to the effective migration role or the owner of the `awa` schema.
Sequences may belong to another role, because they run no code.
The claim allocator signature must exist and ring-state relations must be
ordinary tables. `public`, `information_schema` and `pg_*` are excluded.

Only those same owners may hold schema `CREATE` or table `TRIGGER` privileges.
Every trigger in the schema must be one awa installs, with exactly the
definition awa gives it. A trigger needs only the `TRIGGER` privilege to
create or replace, and its `WHEN` clause or arguments can run code that no
catalog dependency records, so an added or altered trigger, including one of
your own on an awa table, makes the schema untrusted. This prevents an
outsider from planting another object in an otherwise owned substrate, or
racing discovery with new objects. Role membership alone does not establish
trust, and superusers do not bypass these checks.

Unregistered unsafe custom schemas are skipped. Unsafe registered or prepared
targets abort the pending bundle, so the global version cannot advance while
leaving a configured substrate behind. Registry and transition references are
checked separately; unnamed legacy prepared targets also check `awa_exp`.
Use an explicit schema in transition metadata to disambiguate that legacy case.
Unsafe ownership or privileges in the default `awa` schema abort before the
installer runs. Use a dedicated owner role consistently, including `SET ROLE`
when connecting through a different login.
Review separately owned objects, remove triggers awa did not install, and remove untrusted creation/trigger grants
before migrating; a blanket role grant is not a substitute for this review.

A refused migration names the schema and up to five offending objects with the
rule each breaks, for example `relation awa.jobs_hot TRIGGER granted to
awa_runtime`. Nothing is applied. An unregistered schema that fails the check is
reported as a warning (`skipping untrusted queue-storage schema`) and left at
its current version. The common causes and their fixes, run as the `awa`
schema owner:

- **`GRANT ALL ON ALL TABLES` to the runtime role.** `ALL` includes `TRIGGER`.
  Grant the documented privileges instead, and fix default privileges the same
  way:

  ```sql
  REVOKE TRIGGER, REFERENCES ON ALL TABLES IN SCHEMA awa FROM awa_runtime;
  ALTER DEFAULT PRIVILEGES FOR ROLE awa_owner IN SCHEMA awa
    REVOKE TRIGGER, REFERENCES ON TABLES FROM awa_runtime;
  ```

- **A 0.6 split-role install whose runtime holds `CREATE` on the schema.** Before the 0.6.14 schema patch, 0.6 runtimes created lane sequences themselves, so they needed `CREATE`. Sequences they own are accepted; the `CREATE` grant is not, because it lets the runtime add objects while a migration runs. Remove it while 0.6 producers and workers keep running:

  1. Run `awa migrate` with a 0.6.x CLI, 0.6.14 or later, with the schema owner as the effective role. The schema stays at v40. A 0.7 CLI cannot do this step: it applies the versioned 0.7 migrations, whose schema check refuses the runtime role's `CREATE` grant. Its `prepared_lane_sequences` patch makes the lane helpers and head-table triggers skip `CREATE SEQUENCE` when the lane's sequence exists, and its `definer_lane_provisioning` patch creates a missing lane's sequences through the schema owner's `SECURITY DEFINER` functions, so no runtime role needs `CREATE`. The patches only replace functions, in `awa` and every other queue-storage schema, and earlier 0.6 binaries call the patched helpers with the same arguments. External migration runners apply the `R__` patches as the [0.6.13 to 0.6.14 upgrade guide](https://github.com/hardbyte/awa/blob/v0.6.14/docs/upgrade-0.6.13-to-0.6.14.md#external-migration-runners) describes.
  2. Revoke the grant in each queue-storage schema:

     ```sql
     REVOKE CREATE ON SCHEMA awa FROM awa_runtime;
     ```

  3. Continue with the 0.7 migration.

  Revoking before the patches makes running 0.6 producers and workers fail with `42501`: the unpatched helpers run `CREATE SEQUENCE IF NOT EXISTS` on every reservation, which checks `CREATE` even for a sequence that exists. The 0.6 release branch's `awa/tests/patch_upgrade_rehearsal_test.rs` applies the patches under a released 0.6.9 or 0.6.15 fleet, provisions its queues, grants sequence privileges and revokes `CREATE` from its runtime role, then checks that restarted released workers complete every job and a released producer creates a new queue's lanes through the schema owner's functions.

- **A custom schema prepared by a runtime or another role.** A worker that
  auto-prepares a schema, or a DBA who ran the preparation as another user,
  leaves it owned by that role. Transfer the schema and every object the error
  lists to the `awa` schema owner, for example
  `ALTER SCHEMA tenant_qs OWNER TO awa_owner` and `ALTER TABLE ... OWNER TO`,
  `ALTER FUNCTION ... OWNER TO` for each listed object. If the runtime and the
  migrator are deliberately the same role, connect the migration as that role.

### Existing migration history and external runners

The built-in runner records migration versions, descriptions and application times;
it does not store SQL checksums or automatically rerun applied steps. These security
checks harden pending historical discovery loops, because an appended migration
would execute after those loops had already inspected untrusted objects. Standalone
steps receive only the small discovery bootstrap, without redefining the installer.

An already-current database has no pending discovery loop and does not run this
bootstrap; it need not receive the internal helper until a later bundle uses it. No new
schema version or runtime capability is introduced. Older binaries and previously
exported SQL retain the old behavior: use an updated binary and regenerate the
**pending** SQL bundle for upgrades. For external runners that track checksums,
preserve files already applied and generate a new pending bundle; do not overwrite
their historical files or reset checksum records to accept changed contents.
For example, extract with `awa migrate --pending --extract-to ./pending-migrations`
into a new directory. Execute complete generated bundles; individual discovery
tail files in the repository do not include their bootstrap prerequisites.

## v050: one lane index per ready partition

v050 drops `idx_<schema>_ready_<slot>_lane_shard` from every `ready_entries`
partition in the default schema and in the custom schemas that
`awa.queue_storage_schemas()` selects (see
[Custom-schema discovery](#custom-schema-discovery-during-migration)); other
schemas keep their indexes. The partition primary
key `(ready_slot, queue, priority, enqueue_shard, lane_seq)` serves every
per-lane lookup because current binaries pin `ready_slot` in claims, in the
queue prune and terminal-count fold gates, and in the maintenance lag gauge
(through `ready_segments`).

What the migration locks: it redefines `awa.install_queue_storage_substrate`
(no schema is reinstalled) and then drops the indexes in slot order. Each
`DROP INDEX` takes ACCESS EXCLUSIVE on its `ready_entries` partition and holds
it until the migration transaction commits, so enqueues and claims touching
that partition wait for the commit. No rows are scanned or rewritten; on a
scratch PostgreSQL 17 database with 409,600 ready rows the whole 49 → 50 step
took 27 ms. When the session has no `lock_timeout`, the migration sets a 2 s
timeout for each lock acquisition. It bounds each wait, not the total
migration time: every lock already taken is kept until commit, so a
migration that waits on several partitions holds the earlier ones meanwhile.
"Only ready partitions" describes the application tables it locks; the drop
also locks the dropped indexes and the catalog rows it changes. If an
acquisition times out (SQLSTATE `55P03`, typically behind a long-running read
of `awa.jobs` or a backup) the error names the partition, the whole migration
rolls back, and it can simply be re-run. Locks taken are held until commit,
about 60 per 16-slot schema, so a database with hundreds of queue-storage
schemas may need a larger `max_locks_per_transaction` for this step. PostgreSQL 19
holds about half as many locks per unit of the setting as earlier releases,
so a value carried over from PostgreSQL 18 must be doubled.
`queue_counts_exact`, which filters ready rows by queue across every slot,
seq-scans the ready partitions on PostgreSQL 17 without the index; at
200,000 ready rows across 20 queues it measured 177 ms against 136 ms. External runners apply the complete
generated `awa migrate --sql --from 49 --to 50` bundle.

Rollout order: current binaries' SQL works with or without the index, so
producers and workers without a readiness gate can roll before the
migration. Health-gated workers cannot: `/readyz` reports a worker ready only
once the schema reaches the binary's version, so a v050 worker on a v049
schema stays unready and a readiness-gated rollout stalls before its
migration step. For those, migrate first. Pre-v050 binaries keep working
against a v050 schema, but on PostgreSQL 17 and earlier their maintenance lag
gauge, queue prune gate and terminal-count fold gate fall back to sequential
scans of every ready partition until they are replaced (PostgreSQL 18 can
skip-scan the primary key), so keep that window short. Rolling back a binary is
therefore safe for correctness; to restore the old binary's query plans,
recreate the index per partition with
`CREATE INDEX CONCURRENTLY idx_<schema>_ready_<slot>_lane_shard ON <schema>.ready_entries_<slot> (queue, priority, enqueue_shard, lane_seq)`.

## Terminal live counts: one row per lane

After the ring authority flip, runtimes fold sealed-slot terminal-count deltas
into one `queue_terminal_live_counts` row per `(ready_slot, queue, priority,
enqueue_shard)` with `counter_bucket = 0`, and `rebuild_terminal_counters`
writes the same shape. The first fold after the flip collapses every bucket of a
lane it touches and adds the signed delta, so rows left in per-job-id buckets by
earlier folds, the installer backfill or the v027 rebuild stay exact. No
migration is involved and readers sum every bucket either way.

Before the flip, 0.6 runtimes can still hold the maintenance election and fold
into job-id buckets, so this release keeps that shape in its own folds and
rebuilds until the flip fences them. Exact terminal counts stay exact through a
mixed-version rollout and through a rollback before the flip; no operator action
is needed.

## v051: per-slot claim functions

v051 moves the claim query out of `claim_ready_runtime` into one
`claim_ready_slot_<N>` function per queue-ring slot in the default and every
discovered custom queue-storage schema. Each function addresses that slot's
ready, tombstone and attempt-batch children directly, so PostgreSQL keeps a
cached plan for it across ring rotations. `claim_ready_runtime` keeps its
signature and result and dispatches to the slot function, and the claim
evidence it writes is unchanged, so binaries before v051 claim unchanged on the
migrated schema and the migration adds no runtime version gate.

This is an installer replay, not a function-only change. Reinstalling each
substrate drops and recreates ring-state and queue-head triggers and takes
ACCESS EXCLUSIVE table locks that are held until the whole pending range
commits, so enqueue and claim in those schemas wait for the migration. Use a
quiet window and a bounded `lock_timeout` (for example
`PGOPTIONS='-c lock_timeout=5s' awa migrate`); on timeout nothing is applied,
so retry the complete migration. Apply it with credentials that own every
installed substrate.

The runtime role needs `EXECUTE` on the new functions. The
[default privileges](../security/database-roles/index.md#runtime-grants) granted to `awa_runtime`
cover functions the migrator creates; if you granted `EXECUTE ON ALL FUNCTIONS`
once instead, run that grant again after migrating. External migration runners
apply the complete generated `awa migrate --sql --from 50 --to 51` bundle, which
refreshes the installer definition before the tail reinstalls the custom
substrates.

## v052: job output columns

v052 adds the storage for [job output](../job-output/index.md) (ADR-048) to the default
and every discovered custom queue-storage schema:
- a nullable `output json` column on `done_entries`;
- a nullable `outputs json[]` array on `receipt_completion_batches`, with a
  `NOT VALID` check on its length;
- a final `output` column on `terminal_jobs`.

It is not an installer replay. It redefines the installer, so new schemas
get the columns, then runs a targeted helper for each schema. Nothing is
rewritten or scanned. Adding the columns and replacing the view still take
`ACCESS EXCLUSIVE` locks on the terminal tables and view, held until the
whole pending range commits, so completions and terminal reads wait while it
runs. It locks `terminal_jobs` before its tables, the order terminal reads
use. When no `lock_timeout` is set, each lock acquisition waits at most 2 s.
On a timeout or a deadlock nothing is applied; retry the complete migration.

Binaries before v052 run unchanged on the migrated schema: they name terminal
columns explicitly. While both versions run, a 0.6 worker that claims the
retry of an attempt a 0.7 worker failed sees that attempt's output in
`job.errors`; 0.7 workers remove it from the row they dispatch. A 0.7 binary running before the migration checks its
schema's catalog for the columns. Until they exist, it neither writes nor
reads them, and it drops completion outputs (counted as
`awa.job.output_dropped{awa.output.reason="schema_missing"}`). Health-gated
workers report not ready until the migration runs, as for any version bump.

External migration runners apply the complete `awa migrate --sql --from 51
--to 52` bundle, which defines the helper before the tail calls it.

## v054: claim batch job index

Point lookups of compact receipt claims by job id (heartbeat and progress flush, completion fallbacks, receipt close, cancellation, rescue and `load_job`) use a GIN index on `lease_claim_batches.job_ids` instead of reading every retained claim batch. v054 installs `<schema>.ensure_claim_batch_job_index(slot)` in the default and every discovered custom queue-storage schema and builds no index itself, so it takes no lock on any awa or queue-storage table. Claim prune calls that function right after truncating a claim partition, which builds the index while the partition is empty, so every partition gains it within one claim-ring cycle. A new schema's installer indexes its claim partitions as it creates them.

Do not build the index yourself on a populated partition: the build holds a `SHARE` lock, which blocks claim inserts into that partition, for about half a minute per 100k batches. Run the migration as the owner of the queue-storage tables, or as a migrator that can `SET ROLE` to it, so the function can create the index; see [Claim batch index](../security/database-roles/index.md#claim-batch-index).

Binaries before v054 neither use nor build the index, and binaries that use it read the same rows, by scan, from a partition without it. A database coming from 0.6.15 already has the function from the 0.6 `claim_batch_job_index` schema patch, and v054 replaces it in place. External migration runners apply the complete `awa migrate --sql --from 53 --to 54` bundle, which defines the helper before the tail installs the function.

## v055: batch compatibility insert

v055 adds one function, `awa.insert_jobs_compat_batch`, and changes nothing else: no table DDL, no table or sequence locks, no change to `awa.insert_job_compat` or to storage routing. It inserts a whole batch the way `awa.insert_job_compat` inserts one job, with the same validation, unique claims, lane assignment and storage routing. It does everything that does not depend on a lane first (job ids, unique claims in key order, scheduled rows, the result rows). Then, in `(queue, priority, shard)` order, it registers each lane it is the first to use, reserves each lane's range of positions once and writes the ready rows. Each lane's enqueue lock is therefore taken when the batch reaches that lane instead of at the batch's first ready row. The lock is transaction-scoped: it is held until the calling transaction commits or rolls back, including any work the caller does after the batch. Concurrent producers and promotion on the same lane no longer wait for the batch's lane-independent work or its earlier lanes.

What callers see:

- `insert_many_copy` (Rust) and `Client.insert_many_copy` (Python) use the function when it is installed and the connected role may execute it, otherwise the per-row path. They check on every call, so a running producer switches on its next call after the migration commits. Their results are unchanged: rows in input order, jobs whose unique key is already claimed skipped.
- `insert_many_skip_unique_conflicts` (Rust) inserts a batch through the function and skips jobs whose unique key is already claimed, returning the inserted rows in input order. Use it instead of retrying a failed `insert_many` one job at a time. It returns a validation error on a schema before v055.
- Generic `insert_many` is unchanged: one statement calling `awa.insert_job_compat` per row, on every schema, and a unique conflict still fails the whole batch.
- A batch's rows in one lane occupy consecutive lane positions in input order, as before, and are described by one ready segment per run instead of one per row. A key repeated inside one batch keeps its first job in input order.

Binaries before v055 never call the function. They keep calling `awa.insert_job_compat`, which takes the same lane lock, so old and new producers share a lane without reordering it. A database coming from 0.6.15 already has the function from the 0.6 `insert_jobs_compat_batch` schema patch, and v055 replaces it in place.

The batch function takes all of a batch's unique claims before any lane lock, while per-row inserts (generic `insert_many`, single-job inserts, and binaries before v055) take each job's claim and its lane together, lane by lane. When a per-row transaction already holds a lane the batch needs and then inserts a job whose unique key the batch has claimed but not yet committed, PostgreSQL aborts one of them with `deadlock detected` (SQLSTATE `40P01`), where before the per-row insert would have waited and then skipped the job or failed with a unique violation (`23505`). [v057](#v057-batch-inserts-give-way-to-per-row-producers) replaces the function's body so the batch gives way instead. Two batches through the function take claims in key order and lanes in lane order, so they do not deadlock with each other this way.

New functions are executable by `PUBLIC` unless your deployment revokes that through default privileges. If it does and the runtime role's default privileges do not cover functions created by the migration role, grant it explicitly:

```sql
GRANT EXECUTE ON FUNCTION awa.insert_jobs_compat_batch(
    text[], text[], jsonb[], text[], smallint[], smallint[], timestamptz[],
    jsonb[], jsonb[], bytea[], text[], text[], boolean
) TO awa_runtime;
```

Without `EXECUTE`, `insert_many_copy` keeps the per-row path and `insert_many_skip_unique_conflicts` fails with `permission denied`.

External migration runners apply the complete `awa migrate --sql --from 54 --to 55` bundle, which refreshes trusted queue-storage discovery before it replaces the function.

## v056: claim batch index recognition

v056 replaces `<schema>.ensure_claim_batch_job_index(slot)` in the default and every discovered custom queue-storage schema. The v054 function counted any valid GIN index whose definition named `job_ids` as the claim batch index, a partial one included, and treated another index or relation that already had the index's name as the index, so claim prune could skip building the real one. The function now accepts only a valid, non-partial GIN index on `job_ids` alone. When something else already has the name `lease_claim_batches_<slot>_job_ids_idx`, it raises a warning naming it, returns false and leaves it in place; drop or rename it and claim prune builds the index the next time it empties that slot.

The migration also fixes who may execute the function after a refresh by a migration role that owns it but may only `SET ROLE` to the table owner (PostgreSQL 16+ membership `WITH INHERIT FALSE`). The refresh handed the function to the table owner first, after which the migration role could no longer revoke or grant on it, PostgreSQL only warned, and `EXECUTE` stayed with `PUBLIC`. It now resets `EXECUTE` after the transfer, acting as the new owner when it cannot as itself, so exactly the roles holding `TRUNCATE` on `lease_claim_batches` can execute it. Migrations run with the owner as the effective role, as [database roles](../security/database-roles/index.md) describes, were not affected.

Like v054 it replaces functions only: it builds and drops no index and takes no lock on any `awa` or queue-storage table. Binaries before v056 call the new function unchanged, and an index the v054 function built is still recognised. A database coming from 0.6.16 already has this function from its `claim_batch_job_index` schema patch. External migration runners apply the complete `awa migrate --sql --from 55 --to 56` bundle, which defines the helper before the tail installs the function.

## v057: batch inserts give way to per-row producers

v057 replaces the body of `awa.insert_jobs_compat_batch`, which `insert_many_copy` and `insert_many_skip_unique_conflicts` call. It is one `CREATE OR REPLACE FUNCTION` with no table DDL and no table locks, and the function's signature, privileges and results are unchanged. The fix is in the function, so producers that already call it get it as soon as the migration commits, before or after their binaries roll.

The function takes a batch's unique claims before its lane locks, while per-row inserts (generic `insert_many`, single-job inserts, and binaries before v055) take each job's claim and its lane together. With the v055 body, a per-row transaction that held a lane the batch needed and then inserted a key the batch had claimed but not committed waited on the batch while the batch waited on it, and PostgreSQL aborted one of them with `deadlock detected` (SQLSTATE `40P01`).

From v057 the function takes its claims and lanes in a subtransaction and, while it holds any of them, waits at most 500 ms per lock, or half of its own session's `deadlock_timeout` if that is lower. When a wait would run longer, the batch rolls back what it took and tries again after a short randomised pause. The per-row transaction gets the key or the lane, proceeds and commits, and on its next attempt the batch skips the keys it committed, or fails with a unique violation when it does not skip conflicts, as it would for any key committed before it. The same applies to a transaction that enqueues lanes in separate statements in the opposite order to a batch. Two batches through the function still take claims in key order and lanes in lane order, so they cannot deadlock with each other.

After 2 s of retries, the batch makes one last attempt that waits as the v055 function did. Contention that outlasts the retries is then served in lock order, and a cycle that rolling back cannot break ends in `deadlock detected` rather than endless retries. The protection therefore lasts only for the bounded phase: a per-row transaction that holds a lane for longer than about 2.5 s and only then inserts one of the batch's keys meets the ordinary attempt, and one of the two is aborted with `40P01` as before.

What callers see:

- A batch insert and a per-row producer that share keys or lanes no longer abort each other with `40P01` when the batch call is the first thing its transaction locks and the per-row producer's `deadlock_timeout` is above 500 ms (PostgreSQL's default is 1 s). The batch cannot see another session's setting, so the cap is fixed; a per-row session configured at or below 500 ms can still be aborted by its own, earlier deadlock check.
- A per-row transaction that holds a lane longer than the bounded phase (about 2.5 s) before it inserts one of the batch's keys can still deadlock with the batch.
- A batch whose transaction already holds locks from earlier statements can still be part of a deadlock: rolling back the batch cannot release them. That cycle now ends later, after about 3 to 4 s instead of 1 to 2 s, and the transaction usually aborted is the batch's caller rather than the per-row producer.
- A batch can only give way while inserting its unique claims takes less than the 500 ms budget. Each claim costs roughly 20 µs on a fast database server and more on a slow or busy one, so the limit is in the range of 10,000 to 20,000 unique keys. A larger batch, or one whose claims are slowed by load, uses up each bounded attempt before it reaches its lanes and ends in the ordinary attempt, so it behaves as with the v055 body. Split such batches if they share keys or lanes with per-row producers.
- Under contention that outlasts the retries, a batch waits for its lanes in lock order, as before.
- A caller's `lock_timeout` applies to each of the batch's lock waits, as it does to any statement's, and a wait it ends fails the call with `lock_not_available` (SQLSTATE `55P03`). Time the batch spends on its own work or on retries does not count against it.
- The 500 ms budget applies to each wait, not to a statement: a claim statement that meets several keys still in flight, or a lane reservation that waits for the lane's provisioning lock and then its lock, can wait up to the remaining budget each time.
- The lane lock is still taken when the batch reaches the lane and held until the transaction ends.

Binaries before v057 that call the function pass the same arguments, so they can run before or after the migration, and rolling binaries back needs no schema change. A database coming from 0.6.16 already has this body from its `insert_jobs_compat_batch` schema patch, and v057 replaces it in place. External migration runners apply the complete `awa migrate --sql --from 56 --to 57` bundle, which refreshes trusted queue-storage discovery before it replaces the function.

## v058: lane row before lane lock

v058 replaces `<schema>.provision_lane` in the default and every discovered custom queue-storage schema. The v053 function took the lane's advisory lock and then inserted its `queue_lanes` row, while producers and `QueueStorage` insert the row first and take the lock after it. A `provision_lane` call and a producer that were both first to use the same new `(queue, priority)` could each wait for the other until PostgreSQL aborted one with `deadlock detected` (`40P01`). The function now inserts the row first.

It replaces functions only and takes no lock on any `awa` or queue-storage table. Binaries before v058 call the function with the same arguments, so they can run before or after the migration.

## v059: wider retry jitter

v059 replaces the body of `awa.backoff_duration(attempt, max_attempts)`, which sets the delay before an automatic retry. The delay was `2^attempt` seconds plus up to 25% of that, so jobs that failed together, for example while a dependency was down, retried within a quarter of their base delay of each other and reached the recovering dependency together. It is now `2^attempt` seconds multiplied by a random factor in [0.5, 1.5), still capped at 24 hours. The mean delay is the base delay (the old mean was 12.5% above it), the shortest delay for an attempt halves, and the retries from one failure spread over a window four times as wide, which cuts their peak arrival rate by about 3.5×. These figures hold while the whole range is below the cap, which is through attempt 15. From attempt 16 the top of the range is cut to 24 hours, and from attempt 18 every retry waits exactly 24 hours, with no jitter. The function sets every retry delay awa chooses itself: after a retryable handler error and after rescue of a stale heartbeat, an expired deadline or a callback timeout. `RetryAfter` and `Snooze` keep the delay the handler gives.

It is one `CREATE OR REPLACE FUNCTION` that keeps the function's signature, volatility, owner and privileges, and takes no lock on any `awa` or queue-storage table. Binaries before v059 call the same function from the same statements, so they get the new delays as soon as the migration commits and can run before or after it. Jobs already waiting to retry keep their scheduled time. External migration runners apply `awa migrate --sql --from 58 --to 59`.

## v060: correlated claim tombstone checks

A claim checks each candidate row against `ready_tombstones`, which records rows that were cancelled, retried or moved before they were claimed. For a small batch PostgreSQL could plan that `EXISTS` check as a hashed subplan that reads the slot's whole tombstone partition on every claim, although the lookup index exists, so the cost of each claim grew with churn in the slot. The check now carries `OFFSET 0`, which keeps it correlated: one index probe per candidate row.

v060 rewrites `<schema>.claim_ready_runtime` and each `<schema>.claim_ready_slot_<n>` in the default and every discovered custom queue-storage schema from their own definitions, so signatures, owners, privileges and settings are unchanged. A function that already carries the check is left alone, so a replay, a fresh install and a database coming from 0.6.17 (whose `correlated_claim_tombstones` schema patch made the same change) are no-ops. It reinstalls no table or trigger and takes no lock on any `awa` or queue-storage table; a claim in flight finishes on the old body.

Binaries before v060 call the same functions with the same arguments and results, so they can run before or after the migration. External migration runners apply the complete `awa migrate --sql --from 59 --to 60` bundle as the owner of the claim functions, or as a role that can `SET ROLE` to it.

## v061: claims cross rolled-back reservations

When the first ready row at or after a lane's claim cursor is spent (cancelled, deleted, moved, reprioritised or already claimed), the claim moves the cursor over the spent rows and returns no jobs. It stopped at the first lane position left by an enqueue that rolled back, so a lane whose head held spent rows separated by such gaps cost one empty claim per gap, and while the lane had the oldest head every claim on the queue picked it. The claim now crosses the rolled-back positions between the leading spent rows. Every enqueue reserves its positions through `reserve_enqueue_seq`, which holds the lane's reservation lock until the enqueue ends, so a committed row follows only ended reservations. A position between those spent rows can still hold a committed row of another ring generation, written by a producer in a `REPEATABLE READ` or `SERIALIZABLE` transaction whose snapshot predates a ring rotation, so the claim stops at the first segment of another generation inside the run and the next claim takes that segment.

v061 rewrites `<schema>.claim_ready_runtime` in the default and every discovered custom queue-storage schema from its own definition, so its signature, owner, privileges and settings are unchanged; the per-slot claim functions carry no spent prefix and are not touched. A function that already carries the change is left alone, so a replay and a fresh install are no-ops. On a database coming from 0.6.19, whose `claim_spent_prefix_gaps` schema patch crosses the gaps without the generation bound, v061 adds the bound. It reinstalls no table or trigger and takes no lock on any `awa` or queue-storage table; a claim in flight finishes on the old body.

0.6.19 and 0.6.20 find the leading spent rows with a query PostgreSQL 15 and 16 cannot plan: a claim that meets a spent head row there fails with `WindowFunc not found in subplan target lists`, and so does every other claim on that queue, until the maintenance leader moves the lane's cursor. v061 replaces the query. Builds of `main` before 0.7.0-alpha.2 installed the same query, and a database they migrated past v061 keeps it, because applied versions are not replayed. To refresh it, replay v061 as the owner of the claim functions; it is safe on a live database and changes nothing else:

```bash
awa migrate --sql --from 60 --to 61 | psql "$DATABASE_URL" -v ON_ERROR_STOP=1
```

v061 changes only the function's body: its name, arguments and results are unchanged, so binaries before v061 call it the same way before and after the migration. The release gate's compat matrix and rolling-upgrade rehearsal run released 0.6.19 workers, and the compat matrix also 0.6.2 workers, against the migrated schema, but none of their workloads leaves rolled-back reservations at a lane's head; `claim_spent_prefix_gaps_test` checks that the rewrite keeps the function in place and matches the installer. External migration runners apply the complete `awa migrate --sql --from 60 --to 61` bundle as the owner of the claim functions, or as a role that can `SET ROLE` to it.

## v062: ring generation floor

An enqueue reserves its lane positions under the lane's reservation lock and then reads the queue ring's cursor to choose the `(ready_slot, ready_generation)` its rows go into. In a `REPEATABLE READ` or `SERIALIZABLE` transaction that read uses the transaction's snapshot, which can be older than a ring rotation that committed while the enqueue waited for the lock. A job could then take a later lane position than a job committed into the newer generation and still land in the older one. A claim reads one generation's segment of a lane at a time, so it moved the lane's claim cursor past the job, and queue prune later deleted the slot holding it. A snapshot older than a whole turn of the ring could write into a slot the ring had since reused, and prune deleted that job too (#847).

v062 adds to the default and every discovered custom queue-storage schema:

- `<schema>.queue_ring_generation_floor`, a sequence holding the newest queue-ring generation some transaction has read as committed. Reading a sequence ignores the reader's snapshot. It is seeded from the current cursor.
- `<schema>.enqueue_ring_cursor()`, which raises the floor to the generation its caller can see and returns the newer of the two, with that generation's slot. It is `SECURITY DEFINER`, owned by the owner of `queue_ring_state`, with a pinned `search_path`, and `PUBLIC` may execute it: it returns the cursor and can raise the floor only to a generation its caller can already see. Runtime roles need no new grant and no privilege on the sequence.

Enqueues call `enqueue_ring_cursor()` while holding their lane locks, so every earlier enqueue in a lane raised the floor to its own generation before it committed, and a lane's generations never go backwards. The rotator calls it after each rotation commits, so a long-running snapshot writes into the current generation rather than a reused slot once the floor has caught up. That call is best effort: if it fails, the floor stays behind the ring until the next rotation or the next enqueue from a fresh snapshot raises it. Lane order does not depend on it, because every enqueue raises the floor itself. v062 rewrites `awa.insert_job_compat` and `awa.insert_jobs_compat_batch` from their own definitions to read the cursor through `enqueue_ring_cursor()` when the active schema has it, keeping their signatures, owners and privileges; a function that already does is left alone, so a replay and a fresh install are no-ops. Binaries from this release do the same for every ready and terminal row they write. On a schema without the function they read the cursor as before, and check for it again on each enqueue.

Queue prune now counts an unclaimed ready row, a lease or an open claim of any generation in the slot as pending, and `queue_ring_pin` reports the ready rows; the terminal-count rollup folds every delta in the slot before truncating it. A job written before the upgrade into a slot the ring has since reused therefore holds that slot, and the ring stops there, rather than being deleted; it can still be claimed and run. This does not cover a job that an inversion before the upgrade already left behind its lane's claim cursor: nothing counts it as pending, so prune deletes it with its slot. `drain_queue` cannot reach it either, because it starts at the claim cursor. Before the upgrade, while an inverted job is still at or after the cursor, `drain_queue` cancels it across every generation of the lane.

If the migration role can neither hand `enqueue_ring_cursor()` to the owner of `queue_ring_state` nor read the ring itself, v062 warns and leaves the function out of that schema, and enqueues there keep the old behaviour. Run it as the owner of the queue-storage tables, or as a migrator that can `SET ROLE` to it. It takes no lock on any `awa` or queue-storage table, and its work scales with the number of schemas. External migration runners apply the complete `awa migrate --sql --from 61 --to 62` bundle.

v062 also refreshes the lane-sequence helpers in every queue-storage schema through `awa.refresh_lane_sequence_helpers`, as v049, v053 and v058 do. That replaces the helpers in place, which needs their owner's privileges. A migration role that may only `SET ROLE` to the schema's owner (PostgreSQL 16+ `INHERIT FALSE` membership) refreshes them as that owner, lending it `EXECUTE` on the refresh function and `USAGE` on `awa` for the call if it lacks them and taking them back afterwards. A role that can do neither leaves the old helpers in place with a warning instead of failing the migration; run `SELECT awa.refresh_lane_sequence_helpers('<schema>')` as the owner of that schema's lane functions to finish. That role needs `USAGE` on the `awa` schema and `EXECUTE` on `awa.refresh_lane_sequence_helpers(text)`, which is not granted to `PUBLIC`. `set_sequence_next` and the enqueue-head trigger's block allocation now release their session advisory lock when a cancel or statement timeout interrupts them; before, the lock could stay held on a pooled connection and stall the lane's claims or enqueues until the connection closed. `set_sequence_next` is now defined by that helper rather than by the installer body. Its name, arguments and behaviour are unchanged.

Binaries before v062 keep reading the cursor directly and behave as before, including their `REPEATABLE READ` producers, so they can run before or after the migration and rolling back needs no schema change. The floor protects a lane only when every producer writing to it raises the floor, so while binaries before v062 still enqueue, a `REPEATABLE READ` or `SERIALIZABLE` producer on this release can still land behind one of their jobs in an older generation, in the moment between a rotation committing and the floor catching up. Keep such producers on `READ COMMITTED`, or hold them back, until every producer runs this release. Under 0.6-style compat ring authority, a 0.6 rotator does not raise the floor; producers still do, so lane order holds, but a snapshot older than a whole turn of the ring is protected only once rotation is done by this release.

## v063: bulk-action batch operations

v063 widens the `op_kind` check constraint on `awa.batch_operations` to the new batch operation kinds `retry`, `cancel`, `discard`, `move_to_dlq`, `retry_from_dlq` and `purge_dlq` ([ADR-030](../adr/030-batch-operations/index.md#bulk-action-operations)). It drops and re-adds the constraint, which holds an `ACCESS EXCLUSIVE` lock on `awa.batch_operations` only, a small control table, while the new constraint checks its rows. No job or queue-storage table is touched. Binaries before v063 never write the new kinds, so they can run before or after it. A maintenance leader before this release cannot read an operation of a new kind and marks it failed, so submitting one through any interface (`awa batch-ops`, the DLQ commands, HTTP, the admin UI or Python) is refused, naming the runtimes, while a live runtime reports a version older than 0.7.0-alpha.2. External migration runners apply `awa migrate --sql --from 62 --to 63`.

## v064: bounded claim reads

v064 rewrites `<schema>.claim_ready_runtime` and each `<schema>.claim_ready_slot_<n>` in the default and every discovered custom queue-storage schema from their own definitions, so signatures, owners, privileges and settings are unchanged. A claim now resolves its target slot again after taking the lane's head lock and reads the slot only below the first segment of another slot, looking at the nearest two segments for the first row and the nearest `max_batch + 1` for the batch ([ADR-054](../adr/054-claim-target-bound/index.md)). A function that already carries the change is left alone, so a replay and a fresh install are no-ops; a function whose body does not match the released text is left exactly as it is, and the migration raises a warning naming it. A function is rewritten only when every one of its changes applies. It reinstalls no table or trigger and takes no lock on any `awa` or queue-storage table; a claim in flight finishes on the old body.

The old read was wrong for any lane whose unclaimed rows in its target slot were not one contiguous run. That is the layout behind [#847](https://github.com/hardbyte/awa/issues/847), where a producer above `READ COMMITTED` wrote a row into an older ring generation behind rows of a newer one and claims skipped it. v062 stops current binaries writing it, but binaries before v062 still can in a mixed fleet, and the bound is the claim-side fix for that layout. It is also a prerequisite for moving rows between slots (#779), which would produce the layout too. Binaries before v064 call the functions with the same arguments and results, so they run before or after the migration and rolling back binaries needs no schema change. An older `prepare_schema` can reinstall an older claim body and remove the bound, so anything that moves rows between slots must check that the installed functions carry it. `claim_target_bound_test` checks the rewrite against the installer's text and replays it. External migration runners apply the complete `awa migrate --sql --from 63 --to 64` bundle as the owner of the claim functions, or as a role that can `SET ROLE` to it.

## v065: runtime attempt lists

v065 creates `awa.runtime_attempts`, where each runtime will publish the long-running attempts it holds ([ADR-055](../adr/055-attempt-instance/index.md)), and adds a nullable `attempts_unpublished_since` column to `awa.runtime_instances`. The table is new, with no foreign key and no trigger. The column has no default, so adding it is a catalog change; it takes an `ACCESS EXCLUSIVE` lock on `runtime_instances` for that moment, which waits only for snapshot writes and admin reads of a table with one row per instance. Nothing is scanned or rewritten, and no job, queue-storage or claim function is touched. Binaries before v065 never read or write either, and their snapshot upserts name their columns, so they run before or after the migration and rolling back binaries needs no schema change. Admin reads treat a missing table or column as "not reported". The runtime role needs `SELECT, INSERT, UPDATE, DELETE` on the new table: the [default privileges](../security/database-roles/index.md#runtime-grants) granted to `awa_runtime` cover it; if you granted on `ALL TABLES` once instead, run that grant again after migrating. External migration runners apply `awa migrate --sql --from 64 --to 65`.

## v067: runtime controls

v067 adds the `maintenance.prune` control, so an operator can [halt maintenance pruning](../runtime-controls/index.md) with `awa control halt`, and `awa.runtime_maintenance_eligibility`, where runtimes started with [`maintenance_leader(false)`](../configuration/index.md#leader-election) record it. These are the objects that 0.6.16 and 0.6.17 installed as the `prune_controls` and `runtime_maintenance_eligibility` schema patches. On a database that has them, v067 keeps a current halt, recorded opt-outs and operator grants, and changes nothing else. Without them it creates three tables and three functions. It locks no table that existed before and takes milliseconds.

**Check the runtime role's grants before you roll out.** A runtime that cannot read `awa.runtime_controls` does not prune, so storage grows. The default privileges in [Database roles](../security/database-roles/index.md#runtime-grants) cover it. Without them, run the grants in [Runtime control privileges](../security/database-roles/index.md#runtime-control-privileges) in the same change as the migration. A single-role deployment needs nothing. `awa control status` reports `running` once every live runtime can read the control.

A pruning halt that is in force when you upgrade stays in force. 0.6.16 and later runtimes honour it, so a mixed fleet from those versions does too.

If you grant privileges on all tables or all functions in `awa` after this migration, run the last three statements in [Database roles](../security/database-roles/index.md#runtime-grants) again, or runtimes can halt and resume pruning. Run all three: the `REVOKE` on `awa.runtime_controls` also removes the `SELECT` that the next statement restores, and a runtime without it does not prune.

Rolling back binaries needs no schema change. Runtimes without `maintenance_leader(false)` contend for leadership again.

## v068: aged running jobs in `awa.jobs`

v068 replaces the function behind the `awa.jobs` view, so a job claimed at an aged priority is listed as `running` instead of missing until it finishes. It changes no table and no claim or completion function, so 0.7 binaries from before it run against it unchanged.

## v069: fleet rate limit overrides

v069 adds `override_fleet_rate_limit`, `override_fleet_rate_burst`, `override_rate_burst`, `overrides_revision`, `overrides_updated_by` and `overrides_reason` to `awa.queue_meta` ([ADR-056](../adr/056-fleet-rate-limits/index.md)). It takes an `ACCESS EXCLUSIVE` lock on `awa.queue_meta`, a small control table, until the migration commits, waiting at most 2 s when no `lock_timeout` is set; `overrides_revision` has a constant default, so the table is not rewritten. Binaries before v069 read and write the ADR-038 override columns by name, so they can run before or after it; their writes leave the new columns alone and do not advance the revision. Binaries from this release read the ADR-038 columns when the new ones are missing, so they can run before the migration, but setting a fleet limit or a burst needs it.

A runtime before this release ignores fleet limits and reports no applied revision. While it serves a queue, the other runtimes count its worker capacity in their shares, so the fleet stays nearer the limit, but its own starts are not limited. `awa queue overrides show` lists it as reporting no rate control. External migration runners apply `awa migrate --sql --from 68 --to 69`.

## v070: repeat installs beside a live fleet

v070 replaces `awa.install_queue_storage_substrate` and `awa.apply_receipt_plane_fillfactor`. It replaces functions only: no schema is reinstalled, no table is locked, and the schema an install produces is the same.

Before v070, preparing a schema that was already current locked nearly every table in it against writes, and could deadlock with producers and workers. From v070 it runs beside them: it locks a table only to make a change that is missing. Preparing a schema that does have changes to make, such as a custom schema that a migration did not discover, still locks the tables it changes until it commits, so do that in a quiet period and retry on `40P01`.

Binaries before v070 can run before or after it. External migration runners apply `awa migrate --sql --from 69 --to 70`.

## v073: who may create lanes

v073 restricts `provision_lane` and `provision_lane_sequences` in every queue-storage schema to the roles that may `INSERT` or `UPDATE` the lane head tables ([#677](https://github.com/hardbyte/awa/issues/677)). They were executable by `PUBLIC`, so any role with schema `USAGE` could create lanes as the schema owner. Both now also refuse a priority outside 1–4. A role that enqueues, claims or promotes already holds those table privileges and needs nothing. If you give a new role the table privileges after migrating, grant it `EXECUTE` on the two functions as well; the [runtime grants](../security/database-roles/index.md#runtime-grants) do both.

0.6 and earlier 0.7 binaries call the same functions as the same roles, so they run before or after the migration. The migration replaces functions and changes no table. External migration runners apply `awa migrate --sql --from 72 --to 73` as the schema owner.

## v074: long queue names

Inserting into a queue whose name is longer than 59 bytes failed on queue storage, because PostgreSQL limits a notification channel to 63 bytes ([#560](https://github.com/hardbyte/awa/issues/560)). v074 adds `awa.queue_notify_channel(queue)`, which returns `awa:<queue>` when that fits and a shortened name with a hash otherwise, and the insert functions use it. Channels of shorter names do not change. A worker from before this release that serves a long queue name never receives its wake-ups and picks jobs up by polling. If your own code runs `LISTEN` for a long queue name, use the function's result as the channel.

## v075: new databases start on queue storage

`awa migrate` now puts a database with no jobs and no live runtime on queue storage. Before, the first worker did that, and an application that enqueued before its first worker started left the database on the deprecated engine. A database with jobs on the old engine is not changed, and neither is one already on queue storage.

If you use a custom storage schema in a new database, start a worker configured for it before anything enqueues: it takes over while the default schema is unused. `awa storage prepare` now answers that queue storage is already active on a new database.

## v076: compact claim routing with parked slots

[Compact claim routing](#optional-compact-claim-routing-v066) and [parked slots](#optional-parked-slots-v071) refused to be enabled in the same schema. v076 removes that limit. It replaces functions only, and both stay off until you enable them. If you turned one on before v076, enabling the other updates what the first installed.

## v077: faster reads of `awa.jobs`

v077 replaces the function behind the `awa.jobs` view again. The rows are the same, but the time a read takes now grows in step with the jobs that storage retains, where it could grow with their square. In one test with 233,000 retained jobs, a count that timed out after 90 seconds takes 3. Binaries before v077 can run before or after it.

Every read of the view still visits every retained job, whatever its `WHERE` clause, and holds back storage reclamation while it runs. If you use the [Postgres-only dashboard or alert rules](../grafana/index.md), apply this migration, and prefer the Prometheus ones on a busy database.

The function now reads two tables that it used to reach through `terminal_jobs`. A role with `SELECT` on every table in the schema needs nothing. A read-only role with grants on chosen tables needs these before the migration, or its reads of `awa.jobs` fail with `permission denied`. Use your storage schema in place of `awa`:

```sql
GRANT SELECT ON awa.receipt_completion_batches, awa.receipt_completion_tombstones TO awa_readonly;
```

## Queue stripes are deprecated

`queue_stripe_count` (Python `queue_storage_queue_stripe_count`) is deprecated and will be removed in 0.8 ([#752](https://github.com/hardbyte/awa/issues/752)). A value above 1 logs a warning, and Python also raises a `DeprecationWarning`. Use `enqueue_shards` for more throughput on one queue, or `PartitionedQueue` where partitions need their own policies; see [Scaling a hot queue](../concepts/scaling-a-hot-queue/index.md).

Striped jobs sit in physical queues named `<queue>#0`, `<queue>#1` and so on, and only a worker with stripes reads them. Drain them before removing the setting:

1. Set the count to 1 on every direct-copy producer (`enqueue_params_copy`, `enqueue_many_copy`) and deploy. Other producers never stripe. Striped workers read the plain queue too.
2. Keep the workers striped until no striped job is left, scheduled and retrying jobs included. This must return no rows:

   ```sql
   SELECT queue, state, count(*)
   FROM awa.jobs
   WHERE queue ~ '#[0-9]+$'
     AND state NOT IN ('completed', 'failed', 'cancelled')
   GROUP BY queue, state;
   ```

   If you use dead-letter queues, retry or purge the entries of the striped queues as well.
3. Set the count to 1 on the workers and deploy.

Jobs with one `ordering_key` can run out of order between steps 1 and 2, while older ones are still on a stripe.

## Tag indexes (ADR-049)

Tags become the indexed way to find jobs on queue storage. There is no
migration: new schemas, and the empty partitions of existing ones, get their
indexes when `awa migrate` or schema preparation runs. For the populated
partitions of an existing schema, run as the migrator after upgrading:

```
awa storage build-tag-index --wait
```

Each ring partition is indexed once pruning empties it, so `--wait` finishes
within one ring cycle. `--now` builds populated partitions immediately with
`CREATE INDEX CONCURRENTLY`, at the cost of holding back vacuum and blocking
pruning of each partition while it builds. Tag lookups work throughout and
scan any partition that has no index yet. See [Finding jobs](../finding-jobs/index.md).

A batch operation whose filter uses several tags, several states,
`dead_lettered`, `cron_name` or `dlq_reason` is refused until every live runtime is 0.7.0-alpha.2 or
later. Several tags or states travel as a list under `tag` or `state`,
which a 0.6 server or runner refuses rather than ignoring, and DLQ retry and
purge by the full filter go to new endpoints (`/api/dlq/retry-matching`,
`/api/dlq/purge-matching`) that a 0.6 server answers with 405. A browser
holding the new admin UI during a rolling deploy therefore gets an error
from an old replica, never a wider operation. Scripts that call the 0.6
`/api/dlq/bulk-retry` and `/bulk-purge` bodies keep working unchanged.

A batch operation now needs a kind, queue, tag, ids or created bound, as a
DLQ purge does, unless it sets `allow_all`. A script that submits one with
only a state, such as `{"state": "available"}`, changed every job in that
state on 0.6 and is refused on 0.7.

## Unique keys are released with their jobs

From 0.7.0-alpha.2, queue prune releases the unique key of each job it removes (ADR-057, [#577](https://github.com/hardbyte/awa/issues/577)). Before, the key of a pruned job stayed claimed for ever. There is no migration.

If you rely on a completed job blocking duplicates for longer than it is retained, including with `by_period`, switch those inserts to `unique_for_period` (Rust) or `unique_opts={"period": ...}` (Python) before you upgrade the workers. A window that is open during the rollout can still accept a duplicate: jobs already enqueued with `by_period` carry no end time, a key that had no `by_period` before is a different key once it has a period, and a hold is only recorded when the maintenance leader that prunes the job runs 0.7.0-alpha.2 or later. From the first window that starts after every worker is upgraded, the key is held to the end. [0.6.21](https://github.com/hardbyte/awa/releases/tag/v0.6.21) has the same option. A job enqueued with `by_period` alone keeps its key only until it is pruned, which on a busy queue can be seconds after it finishes.

The maintenance leader deletes the claims left by earlier releases in the background. `awa storage release-unique-claims` deletes them at once, and `--dry-run` counts them.

## The one gate

`awa migrate` on a 0.7 binary refuses to apply migrations unless one of these holds:

- the cluster's storage transition is **finalized** (`awa storage status` reports
  `state = active`, `current_engine = queue_storage`), or
- the install is **fresh** — a brand-new database, or a schema with no jobs and no
  recently-live runtimes. The migration puts such a database on queue storage (v075).

Any other shape — canonical with work, `prepared`, `mixed_transition` — is refused with an
error naming the steps below. Nothing is applied on refusal; re-run `awa migrate` after
finalizing.

This is the [ADR-037](../adr/037-canonical-engine-deprecation/index.md) deprecation gate: the
canonical (row-mutating) engine is deprecated in 0.7 and its claim/execution/trigger paths
are removed in 0.8. Requiring finalization at the 0.7 boundary means no 0.7 feature ever
needs a canonical implementation, and gives operators one unambiguous instruction.

## If you are on 0.6, finalized

You are done with the storage step. Deploy 0.7 binaries and run `awa migrate` as usual.

## If you are on 0.6, not yet finalized

Complete the staged transition **on your 0.6 binaries** first
(full procedure: [Upgrade 0.5 to 0.6](../upgrade-0.5-to-0.6/index.md)):

```bash
awa storage prepare --engine queue_storage
awa storage enter-mixed-transition
awa storage finalize --wait
```

For a stopped fleet, a CLI containing #457 can replace the middle command
with `awa storage enter-mixed-transition --quiesced`; follow the
[quiesced procedure](../upgrade-0.5-to-0.6/index.md#quiesced-alternative-to-the-witness-runtime).
If canonical callbacks are outstanding, deploy the 0.6 backport of #462 before
flipping routing. Neither fix requires a new schema migration.

Then upgrade binaries to 0.7 and run `awa migrate`.

If `finalize --wait` sits at a non-zero backlog that never falls while jobs are visibly executing, your workload probably contains **perpetually snoozing jobs** — handlers that end every run in `JobResult::Snooze`. On builds before [#456](https://github.com/hardbyte/awa/issues/456) those re-entered canonical `scheduled_jobs` after each post-flip run, replenishing the backlog forever. Roll to a build carrying that fix (or apply the [manual backlog migration](../upgrade-0.5-to-0.6/index.md#known-issues)) before waiting on finalize.

Remember the transition is a one-way door once queue-storage work is accepted; the 0.5→0.6
guide covers the abort boundaries.

## If you are on 0.5.x

Step through 0.6: upgrade to the latest 0.6.x, run `awa migrate`, walk the staged
transition to `finalize`, then upgrade to 0.7. A 0.7 binary will not migrate a 0.5-era
schema directly — stepping-stone upgrades are the supported path (the same pattern Oban,
River, and Postgres itself use).

## The v043 ring-rotation ledger migration

Migration **v043** ([#371](https://github.com/hardbyte/awa/issues/371),
[ADR-040](../adr/040-append-only-ring-rotation-ledger/index.md)) moves the queue/lease/claim ring
cursors out of the mutable `{ring}_ring_state` singleton columns (`current_slot`,
`generation`) into append-only `{ring}_ring_rotations` ledgers (dead-tuple-free rotation
under a pinned MVCC horizon). It is delivered as a staged **expand → flip → contract**
upgrade supporting a mixed 0.6.2/0.7 fleet.

> **Required stepping-stone:** first roll the whole fleet to **0.6.2 or later**.
> 0.6.2 is the first 0.6 build that recognizes v043 as forward-compatible only
> while ring authority is `columns`, refuses unknown newer schemas without
> modifying them, and refuses to restart after the authority flip. Do not run a
> 0.7 migration while a 0.6.0 or 0.6.1 binary can invoke `awa migrate`; those
> releases contain the destructive newer-schema misclassification fixed by
> [#392](https://github.com/hardbyte/awa/issues/392). 0.6.19 is recommended: it is the
> release the release gate rehearses the rolling upgrade from.

`awa migrate` enforces this stepping-stone: v043 is refused while any runtime with a
fresh heartbeat reports a version below 0.6.2 or an unparseable version. The
`--allow-live-runtimes` override is available for operators who have independently verified
the fleet; it should not be needed in the normal rollout.

**v043 is additive (the expand phase).** It creates and seeds the three ledgers and the
rollup-delta landing table, and it **keeps** the compat `current_slot` / `generation`
columns in place. Each queue-storage schema gets a `ring_cursor_authority` control row
that selects which representation is authoritative:

- `columns` (compat) — the pre-0.7 singleton columns are authoritative, exactly as 0.6
  wrote them, so a live 0.6.2 binary keeps working. 0.7 rotators additionally shadow every
  advance into the ledger, keeping it a ready-to-promote copy.
- `ledger` — the append-only ledgers are authoritative (the #371 dead-tuple win).

An **upgrade** starts in `columns`; a **fresh install** starts directly in `ledger` (no
old binary can exist). The flip is one-way.

### Procedure (either order works after the 0.6.2 stepping-stone)

First roll 0.6.2 across the fleet as a normal patch release. After that, both
orders are supported:

1. **Roll binaries, then migrate**, or **migrate, then roll binaries** — either way the
   fleet runs mixed 0.6.2/0.7 against one database once v043 is applied. In
   compat mode a 0.6.2 rotator and a 0.7 rotator serialize on the same
   `{ring}_ring_state` row lock, so the cursor stays correct. A 0.6.2 restart also
   recognizes v043 while authority remains `columns`; it refuses rather than mutating the
   schema once authority is `ledger`.

   If you roll binaries first, a 0.7 worker **refuses to start** on the
   pre-migration v040 schema — it fails closed at startup naming `awa migrate`
   as the fix, and completes no work. Under a rolling deployment the new pods
   crash-loop harmlessly while the remaining 0.6.2 workers keep draining
   traffic, and come up unaided the moment the migration commits. Plan
   capacity for that window, or migrate first to avoid it.
2. Once **every** worker is on 0.7, promote to ledger authority to unlock the full #371
   dead-tuple benefits — either:
   - manually: `awa storage flip-ring-authority` (add `--schema <name>` for a custom
     schema; `--check` prints the fleet flip-readiness and exits without changing
     anything), or
   - automatically: the maintenance leader auto-flips once every fresh-heartbeat runtime
     has reported a 0.7+ `binary_version` continuously for a stable period (default 10
     minutes; a builder knob). It logs the flip loudly.

If you migrate first, roll 0.7 workers promptly. An all-0.6.2 fleet on v043 remains safe:
crash and heartbeat rescue are batch-aware, but 0.6.2's deadline-rescue sweep does not read
the v042 compact claim batches used for newly claimed deadline jobs. Deadline-based rescue
for those jobs resumes when a 0.7 runtime takes maintenance leadership. This holds for
released 0.6.12 and older; from 0.6.13 the released fleet drops the overdue handler and its
heartbeat rescue retries the job. Roll the 0.6 maintenance leader promptly after migrating. Awa's built-in
migrator applies v041-v043 in one transaction, so other sessions see v040 or v043, never an
intermediate version. An external migration runner that commits each version separately can
expose v041/v042; a restarting 0.6.2 worker refuses those transient schemas and connects
normally once v043 is committed.

The manual flip **refuses** (without `--force`) while any fresh-heartbeat runtime is not
known to be flip-aware — i.e. a 0.6 (or pre-flip 0.7) binary might still be reading the
compat columns. Roll the whole fleet first, or pass `--force` only once you have confirmed
no pre-flip binary is live.

### After the flip — do not roll back to a pre-flip binary

The flip **fences returning pre-flip binaries**: under the three cursor locks it first
reconciles and verifies every shadow ledger, then poisons both compat cursor fields and
the legacy prune metadata. A database trigger rejects any later old-style cursor advance,
including the `-1 -> 0` rotation a pre-ledger binary would otherwise compute. A 0.6.2 (or
pre-flip 0.7) binary that reconnects therefore fails loudly instead of misrouting writes
or pruning an authoritative ledger slot.
Rolling a binary back **across the flip** is therefore not supported; roll back only to
another 0.7 build (which reads the ledger). **Before** the flip, the normal one-minor
skew guarantee holds and rollback to the 0.6.2 stepping-stone is safe.

### Contract (0.8)

Dropping the compat columns for good is deferred to **0.8** (the contract phase), after
ledger authority is universal and the release's capability gate excludes pre-flip binaries.
Until then the columns remain as a cheap, cold safety net.

Fresh installs are unaffected — they get ledger authority directly and never touch the
compat path.

## Runtime deprecation warning

Any 0.7 worker whose effective storage resolves to the canonical engine — an unfinalized
cluster, an explicit `canonical_drain` role, or a builder configured for canonical storage —
logs a startup warning naming this guide. Treat it as a to-do, not an emergency: canonical
still works in 0.7, and is gone in 0.8.

## Rollback

0.7's migrate *gate* itself changes nothing in the database. Migration **v043** is
additive (it keeps the compat cursor columns), so applying it does **not** break the
one-minor-version skew window: a 0.6.2 binary keeps working against a v043 schema in compat
authority. The skew window only ends at the **ring-authority flip** (see above): after the
flip the stale compat columns are poisoned, so a pre-flip binary fails loudly and rolling
back across the flip is **not** supported — roll back only to another 0.7 build. Before
the flip, rollback to the 0.6.2 stepping-stone is safe. There is no schema downgrade path (unchanged from
previous releases).


## v047: replica identity for every table

v047 gives the tables that had no primary key a replica identity, so awa keeps
working when its schema is in a logical-replication publication (Debezium's
default `FOR ALL TABLES`, or `FOR TABLES IN SCHEMA awa`). Without one PostgreSQL
rejects every UPDATE and DELETE on a published table, which stopped the
maintenance leader on each tick. `awa.job_unique_claims` identifies rows by its
existing uniqueness index; `awa.admin_dirty_queue_marks`,
`awa.admin_dirty_kind_marks`, `queue_terminal_rollup_deltas` and
`queue_terminal_count_deltas` with its partitions use `REPLICA IDENTITY FULL`
(ADR-053 forbids an index on the mark tables; the delta tables are append-only,
so FULL costs nothing on their hot path).

0.7.x runtimes retain the same query behavior after migration; replica identity
changes WAL images for UPDATE and DELETE. Apply the migration with DDL credentials
that own, or inherit ownership of, the canonical and installed custom substrates.
Schema USAGE alone does not permit ALTER TABLE. Discovery uses the full
`claim_ready_runtime(text,bigint,double precision,double precision)` signature
and skips unrelated same-named functions.

Use `awa migrate` or the generated version bundle. For an external runner,
`awa migrate --sql --from 46 --to 47` emits the installer definition and
default-substrate replay followed by the v047 tail. Raw v047 is only
that tail. The default SQL export wraps a transaction and migration advisory lock,
but does not run Rust runtime/cron preflights. External runners must perform the
documented cron preflight below before installer replay:
when `awa.cron_jobs` exists, acquire its ACCESS EXCLUSIVE lock before the first
pending statement. Use `--no-transaction` when the external runner owns the
transaction and migration lock. Apply the full bundle transactionally; see
[migration policy](../adr/041-rolling-upgrade-policy/index.md).

The identity ALTERs and installer trigger replacement acquire table locks,
including ACCESS EXCLUSIVE locks on ring state and queue heads. Locks can wait
behind live transactions and remain held until the entire pending range commits.
Neither first application nor replay has a millisecond or lock-free guarantee.
Use an operational quiet window and a bounded `lock_timeout`; on timeout roll
back and retry the complete bundle. Applying earlier pending versions separately
can shorten the final lock-holding transaction, but the v047 bundle still includes
installer DDL. See [tracking PR #509](https://github.com/hardbyte/awa/pull/509),
[released-artifact rehearsal tracking #427](https://github.com/hardbyte/awa/issues/427),
and [Logical replication and CDC](../deploying-on-managed-postgres/index.md#logical-replication-and-cdc).

## v046: wait-free admin dirty-key marks

v046 replaces the keyed `admin_dirty_queues` / `admin_dirty_kinds` tables the
canonical triggers wrote with `INSERT ... ON CONFLICT DO NOTHING` by append-only
`admin_dirty_queue_marks` / `admin_dirty_kind_marks` tables with no index or
constraint, and rewrites `mark_dirty_keys_*`, `recompute_dirty_admin_metadata()`
and `refresh_admin_metadata()` around them. The trigger write inside every job
transition becomes a plain heap insert that cannot wait on another transaction,
and the full refresh no longer `TRUNCATE`s under `ACCESS EXCLUSIVE`.

No operator action is required. The migration creates two small tables, copies
pending marks, and replaces function bodies; it takes no lock that conflicts with
job traffic. 0.6.x runtimes call the maintenance functions by name and keep
working on the migrated schema in either order. External SQL runners apply the
file like any other additive migration. The old tables are left in place and are
dropped by a later contract migration.

## v045: opt-in periodic ownership

v045 adds ownership, retirement, and normalized desired-declaration control
state. Existing unowned additive schedules retain their behavior. Apply the
migration before starting an authoritative runtime; a binary-first authoritative
startup refuses until the schema is present. No existing schedule is adopted or
retired by migration.

Roll every runtime to a cron-protocol-capable build before expecting automatic
retirement. Fresh older instances conservatively block it even if their cron
configuration is unrelated. Then explicitly adopt the owner's existing schedule
names and enable complete-set registration. Inspect `awa cron plan OWNER` before
removing declarations. A stopped fleet is an outage, never a delete signal;
use explicit `cron retire-owner OWNER --apply` for decommissioning.

Use current operator clients for owned schedules. The released 0.6.19 automatic
enqueue and additive UPSERT paths are fenced on retired rows; old manual trigger
uses a separate read/insert path and is outside the owned-schedule operator
contract. Old physical deletion is rejected. Existing jobs and retries are not
cancelled. Restore uses current database time, without replaying retired time.

The Rust migrator drains cron enqueues before applying the pending range, holding
`cron_jobs` in `ACCESS EXCLUSIVE` mode through commit. This prevents a lock-order
cycle between released cron enqueue and earlier storage DDL. Cron evaluation
pauses for the whole range (several seconds when upgrading from v040), then
resumes under its missed-fire policy. Ordinary workers may still encounter the
existing storage-DDL contention handled by the migration retry policy.

External SQL runners crossing v045 in a transaction with earlier migrations must
likewise acquire `LOCK TABLE awa.cron_jobs IN ACCESS EXCLUSIVE MODE` before the
**first** pending migration, when the table already exists. Acquiring it only at
v045 is too late. A fresh install has no old cron enqueues to drain.

External SQL runners must apply the complete migration transactionally under
the migration lock and retain the runtime-snapshot statement trigger: it makes
old and new evidence writers share the same retirement serializer. Do not disable
it or write declaration state independently of the snapshot transaction. The
lock protects control-plane decisions only, not ordinary job/lease heartbeats.

Reproduce the released-artifact proof with
`scripts/rehearse-cron-ownership.sh` (disposable DATABASE_URL required); the cron
model suite is `scripts/check-cron-models.sh`. Existing ring-authority rollback
restrictions still apply independently of cron ownership.

Reintroducing a retired desired name in a later deploy does not fail startup.
It remains inert and visible as an ownership/retirement blocker until an operator
restores it. Use `awa cron restore NAME` or `awa cron restore-owner OWNER` to
preview, then add `--apply`. Restore-owner affects only that owner's retired
schedules, preserves pause state, and starts evaluation from current database
time. Foreign ownership still fails startup and requires explicit transfer.
During mixed-manifest rollouts, existing definitions retain their last agreed
value; new names can be inserted immediately. Definition updates wait for fresh
capable fleet agreement, while removals additionally wait through grace.

### Cron on 0.6 runtimes still running after v045

v045 adds columns to `awa.cron_jobs`. A 0.6 runtime up to 0.6.20 that is still
running loads its schedules with a prepared `SELECT *`, which PostgreSQL then
rejects on every connection that ran it before the migration:

```
Failed to load cron jobs for evaluation error=... cached plan must not change result type
```

The connection keeps failing until the pool replaces it, by default within 30
minutes. While that runtime leads maintenance, schedules fire late, and a
schedule that comes due more than once in the gap follows its missed-fire
policy. Jobs, claims and the other maintenance work are not affected.

If a 0.6 runtime will stay up after `awa migrate` and you rely on cron, close
the idle connections of the runtime role once, right after the migration:

```sql
SELECT count(pg_terminate_backend(pid))
FROM pg_stat_activity
WHERE datname = current_database()
  AND usename = 'awa_runtime'  -- your runtime role
  AND state = 'idle'
  AND pid <> pg_backend_pid();
```

This needs membership in the runtime role or `pg_signal_backend`. The pools
reconnect and the maintenance leader may be re-elected. It closes idle
connections of anything else that uses the role, so run it where a reconnect
is acceptable. A connection that was busy at that moment keeps its old plan
until it is replaced, so check the log and run it again if the error continues.
Only replacing the 0.6 runtimes removes the problem for certain; do that if
cron must stay on time.

### v048 claim cursor compatibility

Current runtimes work against both the pre-v048 and the v048 claim result shape and advance the lane cursor after every committed claim on either schema. `claim_ready_runtime` still returns `lane_drained`; current runtimes ignore it. v048 adds same-lane committed-evidence catch-up inside the claim, which covers an advance that never ran (for example a claimer that stopped between commit and advance). Legacy materialized-lease claims write no attempt evidence, so only their post-commit advance moves the cursor. Cursor folding uses committed evidence for the selected ready generation and re-routes before claiming a newer segment; it does not make asynchronous acknowledgments durable or change at-least-once delivery. See the correctness mapping for the bounded range and crash/promotion proof boundaries.

For v048 use `awa migrate` or the complete generated
`awa migrate --sql --from 47 --to 48` bundle. It includes the installer
definition and default-substrate replay before the v048 tail reinstalls custom
substrates. Raw `v048_claim_cursor_catch_up.sql` alone calls
whatever installer is already stored in the database; it does not supply the
new function definition. The generated bundle path supplies that dependency.
The same table-lock, ownership, external preflight and timeout/retry requirements
[documented for v047](#v047-replica-identity-for-every-table) apply. Trigger replay
is DDL and can block claim/enqueue/rotation activity until commit; there is no
fixed completion-time guarantee. See [tracking PR #513](https://github.com/hardbyte/awa/pull/513)
and [released-artifact rehearsal tracking #427](https://github.com/hardbyte/awa/issues/427).
