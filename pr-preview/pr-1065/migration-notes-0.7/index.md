> For the complete AWA documentation index, see [`llms.txt`](../llms.txt).

# 0.7 migration notes

What each schema version from v041 to v081 changes, which locks it takes, and how it behaves beside older binaries. You don't need this page for a normal upgrade: [Upgrading from 0.6 to 0.7](../upgrade-0.6-to-0.7/index.md) has the steps. Use it to plan a migration window, to run the SQL with your own tool, or to look up an error.

`awa migrate` applies every pending version in one transaction. A lock that one version takes is held until the last one commits, so treat the whole range as a single short pause of enqueues, claims and completions.

## Summary

0.6.20 workers and producers keep working beside every version. The locks that make them wait come from v042, which reinstalls storage, and stay until the end. v045 holds the cron and runtime tables in the same way.

| Version | Change | Needs something from you |
| --- | --- | --- |
| v041 | Live per-queue settings | |
| v042 | Compact claims for jobs with a deadline | |
| [v043](#the-v043-ring-rotation-ledger-migration) | Storage ring bookkeeping | Know the rollback limit |
| v044 | `awa.jobs` view | |
| [v045](#v045-opt-in-periodic-ownership) | Cron schedule ownership | Cron beside 0.6.20 and older |
| [v046](#v046-wait-free-admin-dirty-key-marks) | Admin counters | |
| [v047](#v047-replica-identity-for-every-table) | Replica identity | |
| [v048](#v048-claim-cursor-compatibility) | Claim cursor | |
| [v049](#v049-restricted-runtime-roles) | Lane helpers | |
| [v050](#v050-one-lane-index-per-ready-partition) | Drops a redundant index | |
| [v051](#v051-per-slot-claim-functions) | Claim functions per slot | Grants, if you have no default privileges |
| [v052](#v052-job-output-columns) | Job output | |
| [v053](#lane-ownership-and-v053) | Lanes belong to the schema owner | Repair, with several runtime roles |
| [v054](#v054-claim-batch-job-index), [v056](#v056-claim-batch-index-recognition) | Index on claim batches | |
| [v055](#v055-batch-compatibility-insert), [v057](#v057-batch-inserts-give-way-to-per-row-producers) | Batch insert function | |
| [v058](#v058-lane-row-before-lane-lock) | Lane creation order | |
| [v059](#v059-wider-retry-jitter) | Retry delays | |
| [v060](#v060-correlated-claim-tombstone-checks), [v061](#v061-claims-cross-rolled-back-reservations), [v064](#v064-bounded-claim-reads) | Claim query | |
| [v062](#v062-ring-generation-floor) | Lane order above `READ COMMITTED` | Producers above `READ COMMITTED` |
| [v063](#v063-bulk-action-batch-operations) | New batch operations | |
| [v065](#v065-runtime-attempt-lists) | Lists of long attempts | Grants, if you have no default privileges |
| [v066, v071, v076](../parked-slots-and-claim-routing/index.md) | Claim routing and parked slots, off after an upgrade | |
| [v067](#v067-runtime-controls) | Halting maintenance | Grants, if you have no default privileges |
| [v068](#v068-aged-running-jobs-in-awajobs), [v077](#v077-faster-reads-of-awajobs) | `awa.jobs` view | Read-only roles with grants on chosen tables |
| [v069](#v069-fleet-rate-limit-overrides) | Fleet rate limits | |
| [v070](#v070-repeat-installs-beside-a-live-fleet) | Storage installer | |
| [v073](#v073-who-may-create-lanes) | Who may create lanes | New roles |
| [v074](#v074-long-queue-names) | Long queue names | |
| [v075](#v075-new-databases-start-on-queue-storage), [v079](#v079-new-databases-start-with-parked-slots-and-claim-routing) | New databases | |
| [v080](#v080-add-jobs-from-sql) | `awa.insert_job` | |
| [v081](#v081-add-many-jobs-from-sql) | `awa.insert_jobs` | Grants, if you have no default privileges |

There is no v072.

## External migration tools

Generate the pending SQL with the 0.7 CLI and apply all of it, as the schema owner, in one transaction. SQL that you run yourself skips the checks `awa migrate` makes, so first confirm that storage is finalized and that every live worker is on 0.6.2 or later.

With `psql`:

```bash
{
  echo 'BEGIN; SELECT pg_advisory_xact_lock(4708303813013489490);'
  echo 'LOCK TABLE awa.cron_jobs IN ACCESS EXCLUSIVE MODE;'
  awa --database-url "$DATABASE_URL" migrate --sql --pending --no-transaction
  echo 'COMMIT;'
} > awa-0.7.sql

PGOPTIONS='-c role=awa_owner -c lock_timeout=5s' \
  psql -X -v ON_ERROR_STOP=1 -f awa-0.7.sql "$AWA_MIGRATOR_DATABASE_URL"
```

The lock on `awa.cron_jobs` has to come first. `awa migrate` takes it too. Without it, a cron enqueue from a running 0.6 worker can deadlock with the migration.

With Flyway, Liquibase or dbmate, write the files to a new directory:

```bash
awa --database-url "$DATABASE_URL" migrate --pending --extract-to ./awa-0.7
```

- Use the generated files, not the SQL files in the awa repository. Many of those are only the last part of a step.
- Leave files that are already applied as they are, and don't reset their checksums. If you do extract everything again, v001 differs from earlier releases: clear its recorded checksum. `V17` and `V21` also have new filenames.
- If your tool commits each file separately, lock `awa.cron_jobs` at the start of each transaction up to v045. A 0.6 worker that restarts while the database is at v041 or v042 refuses to start until v043 is applied.

Afterwards run `awa storage lane-sequences --repair` as the migration role itself. `awa migrate` does that for you.

## Schema trust checks

A migration runs as the schema owner and calls functions in every storage schema it upgrades. It therefore checks first that no other role could have planted code there. Being a superuser does not skip the checks, and being a member of a role does not make that role trusted.

A schema passes when:

- the schema and its relations, functions and types belong to the migration's effective role or to the owner of the `awa` schema. Sequences may belong to another role, because they run no code;
- only those owners hold `CREATE` on the schema or `TRIGGER` on its tables; and
- every trigger is one that awa installs, exactly as awa defines it.

A failure in the `awa` schema, or in a storage schema that is registered or prepared, stops the migration with nothing applied. An unregistered schema that looks like awa storage but fails is skipped with the warning `skipping untrusted queue-storage schema` and stays at its version. `public`, `information_schema` and `pg_*` are never considered.

If a legacy transition record names no schema, `awa_exp` is checked as well. Name the schema in the transition details to avoid that.

**Removing `CREATE` from a 0.6 runtime role.** Before 0.6.14, runtimes created lane sequences themselves and needed `CREATE`. Run `awa migrate` with a 0.6.14 or later 0.6 CLI, as the schema owner, before you revoke it. If you revoke first, running producers and workers fail with SQLSTATE `42501`. A 0.7 CLI can't do this step, because it refuses the `CREATE` grant. With an external tool, apply the `R__` patches as the [0.6.14 guide](https://github.com/hardbyte/awa/blob/v0.6.14/docs/upgrade-0.6.13-to-0.6.14.md#external-migration-runners) describes.

The fixes for each error are in the [upgrade guide](../upgrade-0.6-to-0.7/index.md#custom-schema-discovery-during-migration).

## The v043 ring-rotation ledger migration

v043 ([ADR-040](../adr/040-append-only-ring-rotation-ledger/index.md)) moves the position of each storage ring from a row that every rotation updates to an append-only ledger. That stops the dead rows that rotation left behind while a long transaction was open. It happens in stages so that 0.6 and 0.7 can run side by side.

1. **The migration** adds the ledgers and keeps the old columns. `ring_cursor_authority` says which of them counts. After an upgrade it says `columns`: 0.6 and 0.7 workers rotate through the same row lock, and 0.7 workers copy each step to the ledger. A new database starts on `ledger`.
2. **The switch** to `ledger` happens once every worker is on 0.7. It is one-way. Under the ring locks it checks the ledgers against the columns, overwrites the old columns with invalid values, and installs a trigger that rejects a rotation in the old style.
3. **0.8** removes the old columns.

**When the switch happens.** The maintenance leader switches after every worker with a heartbeat in the last 90 seconds has reported 0.7 for 10 minutes without a break. A 0.6 worker that shows up restarts the 10 minutes. The time is not configurable. `awa storage flip-ring-authority` switches at once, and refuses while a live worker is not known to be on 0.7. `--force` overrides that; use it only if you are sure that no older binary is running. `--check` changes nothing, and exits 2 while a worker blocks the switch. Add `--schema` for a custom storage schema.

**Older binaries after the switch.**

- Up to 0.6.18 they read the old columns, and fail on their next write to a ring.
- 0.6.19 and 0.6.20 read the position through a function that follows the ledger. A worker therefore starts, claims and completes jobs, but can't rotate. While it leads maintenance, no storage is reclaimed.
- Any 0.6 process that calls `migrate()` at startup fails with `schema not migrated`, before or after the switch.

**Workers before 0.6.13** don't apply job deadlines to claims made after the migration. Those jobs are rescued once a 0.7 worker leads maintenance.

**Terminal counts.** Until the switch, both versions keep the 0.6 layout of `queue_terminal_live_counts`. Afterwards 0.7 folds the counts into one row per lane. The counts stay exact throughout.

## v045: opt-in periodic ownership

v045 adds [owner-scoped schedules](../configuration/index.md#owner-scoped-periodic-reconciliation). Existing schedules have no owner and behave as before; the migration adopts and retires nothing.

- Migrate before you start a worker that declares an owner. Such a worker refuses to start without v045.
- Automatic retirement waits until every live worker is on a version that supports it.
- Manage owned schedules with a 0.7 CLI. A 0.6 worker's automatic enqueues and additive declarations respect a retired schedule; triggering one by hand from 0.6 does not.
- The migration locks `awa.cron_jobs` from start to end, so cron pauses while it runs and then follows each schedule's missed-fire policy.
- Leave the statement trigger on the runtime snapshots enabled. Retirement depends on it.

### Cron on 0.6 runtimes still running after v045

v045 adds columns to `awa.cron_jobs`. Workers up to 0.6.20 read that table with a prepared `SELECT *`, which PostgreSQL then rejects on every connection that ran it before the migration:

```
Failed to load cron jobs for evaluation error=... cached plan must not change result type
```

The error lasts until the pool replaces the connection, by default within 30 minutes. While such a worker leads maintenance, schedules fire late, and one that comes due more than once in the gap follows its missed-fire policy. Other work is not affected. The [upgrade guide](../upgrade-0.6-to-0.7/index.md#2-migrate) has a statement that closes the idle connections. A connection that was busy at that moment keeps its old plan, so check the log and run it again if the error continues. 0.6.21 and later don't have this problem.

## v046: wait-free admin dirty-key marks

v046 replaces two small tables, which triggers wrote with `ON CONFLICT`, by append-only ones, so a job's transition never waits for another transaction there. It copies pending marks and takes no lock that conflicts with jobs. The old tables stay until a later release.

## v047: replica identity for every table

v047 gives a replica identity to the tables that had no primary key, so that awa keeps working when its schema is part of a logical-replication publication. Without one, PostgreSQL rejects updates and deletes on a published table, and the maintenance leader stops. Four small internal tables and the terminal count tables use `REPLICA IDENTITY FULL`.

It needs a role that owns the tables. It reinstalls triggers, which takes `ACCESS EXCLUSIVE` locks on the ring state and queue heads until the migration commits. See [Logical replication and CDC](../deploying-on-managed-postgres/index.md#logical-replication-and-cdc).

## v048: claim cursor compatibility

v048 lets a claim advance a lane past jobs that an earlier claimer committed but didn't step over, for example because it stopped in between. The shape of the claim result is unchanged for older binaries. The locks are those of [v047](#v047-replica-identity-for-every-table).

## v049: restricted runtime roles

v049 refreshes the lane helpers so that lanes which already exist need no schema `CREATE`. From v053 runtimes can create lanes too, so `awa storage prepare-queue` is optional.

## v050: one lane index per ready partition

v050 drops `idx_<schema>_ready_<slot>_lane_shard` from every `ready_entries` partition. The primary key serves the same lookups. No rows are read.

- Each partition is locked until the migration commits. If you set no `lock_timeout`, this step waits at most 2 seconds for each lock.
- It takes about 60 locks per storage schema with 16 slots. With hundreds of schemas, raise `max_locks_per_transaction`. PostgreSQL 19 holds about half as many locks per unit of that setting, so double a value you bring from 18.
- On PostgreSQL 17 and earlier, 0.6 maintenance scans the ready partitions without this index, so don't leave 0.6 workers running for long.
- If you go back to 0.6 and need the index: `CREATE INDEX CONCURRENTLY idx_<schema>_ready_<slot>_lane_shard ON <schema>.ready_entries_<slot> (queue, priority, enqueue_shard, lane_seq)` for each partition.

## v051: per-slot claim functions

v051 splits the claim into one `claim_ready_slot_<N>` function per queue-ring slot, so that PostgreSQL can keep a cached plan. `claim_ready_runtime` keeps its signature. The step reinstalls each storage schema under `ACCESS EXCLUSIVE` locks. The runtime role needs `EXECUTE` on the new functions, which [default privileges](../security/database-roles/index.md#runtime-grants) cover.

## v052: job output columns

v052 adds the columns for [job output](../job-output/index.md) to `done_entries`, `receipt_completion_batches` and `terminal_jobs`. No rows are read or rewritten. The terminal tables are locked until the migration commits, and this step waits at most 2 seconds for each lock if you set no `lock_timeout`.

A 0.7 binary on a database without the columns drops outputs and counts them as `awa.job.output_dropped{awa.output.reason="schema_missing"}`. While both versions run, a 0.6 worker that retries a job sees a failed 0.7 attempt's output in `job.errors`.

## Lane ownership and v053

Before v053 a lane's sequences belonged to the role that used the lane first, and another role could fail with `permission denied for sequence`. From v053 the schema owner creates them, through `provision_lane` and `provision_lane_sequences`, whichever role asks. 0.6 binaries call the same helpers.

After the migration commits, `awa migrate` hands existing lane sequences to the schema owner, one short transaction each. It lists those it could not change. `awa storage lane-sequences` shows what is left, and [Check and repair lane ownership](../security/database-roles/index.md#check-and-repair-lane-ownership) explains how to finish.

## v054: claim batch job index

v054 adds a function that indexes compact claims by job id. The migration builds no index. Claim prune builds one on each partition right after emptying it, so all of them are there after one trip round the claim ring. Don't build it yourself on a partition that holds rows: that blocks claims for about half a minute per 100,000 batches. See [Claim batch index](../security/database-roles/index.md#claim-batch-index).

## v055: batch compatibility insert

v055 adds `awa.insert_jobs_compat_batch`, which inserts a batch and holds each lane's lock only from the point where it reaches that lane. `insert_many_copy` uses it when the role may execute it, and checks on every call. `insert_many` (Rust, and Python in a transaction) and `insert_many_skip_unique_conflicts` (Rust) need it.

New functions are executable by `PUBLIC` unless you revoked that. If you did, and have no default privileges for functions:

```sql
GRANT EXECUTE ON FUNCTION awa.insert_jobs_compat_batch(
    text[], text[], jsonb[], text[], smallint[], smallint[], timestamptz[],
    jsonb[], jsonb[], bytea[], text[], text[], boolean
) TO awa_runtime;
```

## v056: claim batch index recognition

v056 makes the v054 function accept only a full GIN index on `job_ids`. If something else already has the name `lease_claim_batches_<slot>_job_ids_idx`, it warns and leaves it alone. Drop or rename that object, and prune builds the index the next time it empties the slot. The step also resets who may execute the function to the roles that hold `TRUNCATE` on `lease_claim_batches`.

## v057: batch inserts give way to per-row producers

A batch insert and a per-row insert that share unique keys or lanes could deadlock (`40P01`). From v057 the batch waits at most 500 ms for a lock, or half its session's `deadlock_timeout` if that is lower, then releases what it holds and tries again. After 2 seconds of retries it makes one last attempt with ordinary waits.

A deadlock is still possible when:

- the per-row transaction holds a lane for longer than about 2.5 seconds before it inserts one of the batch's keys;
- the batch's own transaction took locks in an earlier statement;
- the per-row session's `deadlock_timeout` is 500 ms or less; or
- the batch has more than 10,000 to 20,000 unique keys, which take longer than 500 ms to claim. Split such batches.

A caller's `lock_timeout` applies to each wait, and ends the call with `55P03`.

## v058: lane row before lane lock

v058 makes `provision_lane` take its locks in the same order as producers, so two first uses of a new lane no longer deadlock.

### New queue lanes during the roll

0.6.15 and earlier still use the old order when they are the first to use a new queue and priority. Until those processes are upgraded, such a transaction can fail with `40P01`; retry it, or create the lanes first with `awa storage prepare-queue`.

## v059: wider retry jitter

`awa.backoff_duration` now returns `2^attempt` seconds times a random factor from 0.5 up to 1.5, capped at 24 hours. It used to add up to 25%. Jobs that fail together spread over a window four times as wide, so they don't return to a recovering service all at once. From attempt 18 every retry waits 24 hours. All workers call this function, so 0.6 workers use the new delays as soon as the migration commits. Jobs that already wait for a retry keep their time.

## v060: correlated claim tombstone checks

v060 makes the claim look up cancelled and moved rows through their index. For a small batch, PostgreSQL could choose to read the slot's whole tombstone partition on every claim. A database that comes from 0.6.17 or later already has this change.

## v061: claims cross rolled-back reservations

When the first jobs in a lane were cancelled, deleted, moved or already claimed, a claim stopped at each gap that a rolled-back insert had left between them, and returned nothing. It now crosses the gaps in one go, except where a row of another ring generation can sit.

v061 also fixes 0.6.19 and 0.6.20 on **PostgreSQL 15 and 16**, where a claim that meets such a job fails with `WindowFunc not found in subplan target lists`, and so does every other claim on that queue.

Databases that a build of `main` before 0.7.0-alpha.2 migrated past v061 still have the old query. Replay the step as the owner of the claim functions. It is safe on a live database:

```bash
awa migrate --sql --from 60 --to 61 | psql "$DATABASE_URL" -v ON_ERROR_STOP=1
```

## v062: ring generation floor

A producer in a `REPEATABLE READ` or `SERIALIZABLE` transaction could write a job into a ring slot that had already been passed, and prune then deleted the job without running it ([#847](https://github.com/hardbyte/awa/issues/847)). v062 adds a sequence and the function `enqueue_ring_cursor()`, which always gives a producer the newest slot. Runtime roles need no new grant.

- **While 0.6 producers still run,** keep producers on `READ COMMITTED`, or hold back those that use a higher level. The protection needs every producer of a lane to be on 0.7.
- Prune now counts rows of any generation as pending. If an old job sits in a slot that the ring has since reused, the ring stops there until the job is claimed, rather than deleting it.
- If the migration role can't act as the owner of `queue_ring_state`, the function is left out of that schema with a warning, and enqueues work as before.
- The migration refreshes the lane helpers too. If it lacks the privileges, it warns; run `SELECT awa.refresh_lane_sequence_helpers('<schema>')` as the owner of that schema's lane functions. That role needs `USAGE` on `awa` and `EXECUTE` on the function.

## v063: bulk-action batch operations

v063 allows the [batch operations](../adr/030-batch-operations/index.md#bulk-action-operations) `retry`, `cancel`, `discard`, `move_to_dlq`, `retry_from_dlq` and `purge_dlq`. It locks only `awa.batch_operations`. Submitting one is refused while a live worker is older than 0.7.0-alpha.2, because such a leader would mark it failed.

## v064: bounded claim reads

v064 makes a claim read a slot only up to the first job that belongs to another slot ([ADR-054](../adr/054-claim-target-bound/index.md)), so it can't skip jobs in a lane that [#847](https://github.com/hardbyte/awa/issues/847) left out of order. A claim function whose text isn't the released one is left as it is, with a warning that names it.

An older `prepare_schema` can put the old claim function back. Don't run one against a migrated database.

## v065: runtime attempt lists

v065 adds `awa.runtime_attempts`, where runtimes publish their long-running attempts ([ADR-055](../adr/055-attempt-instance/index.md)). The runtime role needs `SELECT, INSERT, UPDATE, DELETE` on it, which default privileges cover.

## v067: runtime controls

v067 adds the control to [halt maintenance pruning](../runtime-controls/index.md) and the record of runtimes that never lead. A database that has them from 0.6.16 or later keeps a current halt, its records and its grants.

**A runtime that can't read `awa.runtime_controls` does not prune, so storage grows.** Default privileges cover it. Without them, run the [runtime control grants](../security/database-roles/index.md#runtime-control-privileges) together with the migration. `awa control status` reports `running` once every live runtime can read the control.

If you later grant on all tables or all functions in `awa`, run the last three statements of the [runtime grants](../security/database-roles/index.md#runtime-grants) again. Otherwise runtimes can halt and resume pruning.

## v068: aged running jobs in `awa.jobs`

A job claimed at an aged priority now shows as `running` in the `awa.jobs` view. It was missing until it finished.

## v069: fleet rate limit overrides

v069 adds the columns for [fleet rate limits](../adr/056-fleet-rate-limits/index.md) to `awa.queue_meta`, a small table that is locked until the migration commits. Setting a fleet limit needs this version.

A worker from before this version ignores the limit. The others count its capacity when they divide the limit, but nothing limits its own starts. `awa queue overrides show` lists it as reporting no rate control.

## v070: repeat installs beside a live fleet

Preparing a storage schema that is already current used to lock nearly every table in it, and could deadlock with the fleet. It now locks a table only to make a change that is missing. Preparing a schema that does have changes to make still blocks, so do that at a quiet time.

## v073: who may create lanes

Only a role that may `INSERT` or `UPDATE` the lane head tables can now execute `provision_lane` and `provision_lane_sequences`. Before, any role with `USAGE` on the schema could. Existing roles need nothing. If you add a role later, grant it `EXECUTE` on both functions as well; the [runtime grants](../security/database-roles/index.md#runtime-grants) do that. Both functions refuse a priority outside 1 to 4.

## v074: long queue names

Inserting into a queue with a name longer than 59 bytes failed, because PostgreSQL limits a notification channel to 63 bytes. Longer names now use a shortened channel with a hash. A worker from before this version still picks up those jobs, by polling. If your own code listens on such a channel, get its name from `awa.queue_notify_channel(queue)`.

## v075: new databases start on queue storage

`awa migrate` puts a database that has no jobs and no live runtime on queue storage at once. Before, the first worker did, and an application that enqueued earlier left the database on the deprecated engine. A database already in use is not changed.

To use a custom storage schema in a new database, start a worker configured for it before anything enqueues. `awa storage prepare` answers that queue storage is already active on a new database.

## v077: faster reads of `awa.jobs`

Reading the `awa.jobs` view now takes time in proportion to the jobs that storage retains, where it could grow with their square. A count over 233,000 retained jobs took 3 seconds in one test; before, it timed out after 90. Every read still visits every retained job, whatever its `WHERE` clause, and holds back storage cleanup while it runs. On a busy database, prefer the Prometheus [dashboards and alerts](../grafana/index.md) to the Postgres-only ones.

A read-only role with grants on chosen tables needs two more before the migration, or its reads fail with `permission denied`. Use your storage schema in place of `awa`:

```sql
GRANT SELECT ON awa.receipt_completion_batches, awa.receipt_completion_tombstones TO awa_readonly;
```

## v078: attempt guard

v078 installs `<schema>.assert_attempt` in the default and every custom storage schema ([ADR-042](../adr/042-caller-owned-finalization-transactions/index.md#amendment-attempt-guard)). It creates one function per schema and grants `EXECUTE` on it to the roles that hold `UPDATE` on `leases`. It changes no table and takes no lock on one. If the owner of `leases` cannot read the claim and closure tables, the migration warns and leaves the function out of that schema. A guard also holds in a fleet that still has 0.6 workers: a 0.6 leader's rescue skips the guarded attempt, and a 0.6 worker's completion of it waits until the guard's transaction ends, along with the rest of that completion batch.

Binaries before v078 never call the function, and they respect a guard that another process holds. On storage without receipts, an older runtime that completes a guarded attempt holds up its whole completion batch until the guard's transaction ends; from this version it defers that one attempt. External migration runners apply `awa migrate --sql --from 77 --to 78`. See [database roles](../security/database-roles/index.md#attempt-guard) for granting the function to an application role.

## v079: new databases start with parked slots and claim routing

`awa migrate` turns on [parked slots and compact claim routing](../parked-slots-and-claim-routing/index.md) in a database that never held a job or a worker. A database that was used before is not changed: turn them on yourself once every worker runs 0.7.0 or later. A custom storage schema is not changed either.

An external migration tool has to run v079 in a `READ COMMITTED` transaction, PostgreSQL's default. Otherwise it warns and leaves both off.

Turning on claim routing now also grants the runtime roles what they need.

## v080: add jobs from SQL

v080 adds [`awa.insert_job`](../add-jobs-from-sql/index.md) and five functions it uses: `awa.compute_unique_key`, `awa.unique_key_json`, `awa.blake3`, `awa.blake3_node` and `awa.check_storable_json`. It changes no table and takes no lock on one, and older binaries never call them. `awa.insert_job` runs with its caller's privileges, so a producer role needs what it needs for `awa.insert_job_compat`. If you revoke `EXECUTE` on Awa's functions from `PUBLIC` and set no default privileges, grant it on these six.

## v081: add many jobs from SQL

v081 adds [`awa.insert_jobs`](../add-jobs-from-sql/index.md#add-many-jobs) and two functions it uses: `awa.resolve_job` and `awa.ordering_key_hash`. It replaces the body of `awa.insert_job`, which now calls `awa.resolve_job` and otherwise behaves the same. Like v080, it changes no table and takes no lock on one, and both functions run with their caller's privileges.

**If new functions in your database aren't executable by `PUBLIC` and you set no default privileges, `awa.insert_job` fails with `42501` after this migration** until each producer role has `EXECUTE` on `awa.resolve_job`. To leave no gap, set the [default privileges](../security/database-roles/index.md#runtime-grants) before you migrate. Otherwise grant the new functions straight after it:

```sql
GRANT EXECUTE ON FUNCTION
  awa.resolve_job(TEXT, TEXT, JSONB, JSONB),
  awa.insert_jobs(JSONB, JSONB),
  awa.ordering_key_hash(BYTEA)
  TO awa_runtime;  -- repeat for each role that adds jobs
```
