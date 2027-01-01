> For the complete AWA documentation index, see [`llms.txt`](../llms.txt).

# Upgrading from 0.6 to 0.7

This guide takes a running 0.6 fleet to 0.7 without downtime for your application. You migrate the database first, then roll the workers and producers. Jobs keep running throughout, apart from a pause while the migration holds its locks: a few seconds on a small, quiet database, and 19 seconds on one production database.

**We recommend going to [0.6.23](https://github.com/hardbyte/awa/releases/tag/v0.6.23) first**, every process and `awa migrate`. Before 0.6.23, a job cancelled at the moment it came due could still run. Workers up to 0.6.20 also have the [cron problem](#2-migrate) below.

The steps also work straight from 0.6.20 or later. If you start from a release before 0.6.23, also read the upgrade notes of the 0.6 releases you skip, because 0.7 includes their changes. For an older release, or if queue storage isn't active, start with [Other starting points](#other-starting-points).

!!! note "0.7 is in pre-release"
    Rehearse this on a copy of your database first.

## 1. Check before you migrate

**Storage is on the current engine.** This must report `state` as `active` and `current_engine` as `queue_storage`. Otherwise `awa migrate` refuses; see [Other starting points](#other-starting-points).

```bash
awa --database-url "$DATABASE_URL" storage status
```

**Your workers can use what the migration creates.** Skip this if one database role does everything. With a separate runtime role, the migration adds tables and functions that the *running* 0.6 workers need at once. If the role has no access to them, enqueues succeed but no job is claimed until you add the grants. Default privileges prevent that. Run this as a role that can act as the schema owner, with your role names:

```sql
ALTER DEFAULT PRIVILEGES FOR ROLE awa_owner IN SCHEMA awa
  GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON TABLES TO awa_runtime;
ALTER DEFAULT PRIVILEGES FOR ROLE awa_owner IN SCHEMA awa
  GRANT USAGE, SELECT, UPDATE ON SEQUENCES TO awa_runtime;
ALTER DEFAULT PRIVILEGES FOR ROLE awa_owner IN SCHEMA awa
  GRANT EXECUTE ON FUNCTIONS TO awa_runtime;
```

`FOR ROLE` must name the role that runs the migration's SQL. Repeat the statements for a custom storage schema. This query shows what is set, and should list tables (`r`), sequences (`S`) and functions (`f`):

```sql
SELECT pg_get_userbyid(defaclrole) AS creator, defaclobjtype AS kind, defaclacl
FROM pg_default_acl
WHERE defaclnamespace = 'awa'::regnamespace;
```

**The runtime role can't add objects.** `awa migrate` refuses, changing nothing, if a role other than the owner holds `CREATE` on the schema or `TRIGGER` on its tables, which `GRANT ALL` includes. First run `awa migrate` once with your 0.6 CLI, so that 0.6 no longer needs `CREATE`. Then:

```sql
REVOKE CREATE ON SCHEMA awa FROM awa_runtime;
REVOKE TRIGGER, REFERENCES ON ALL TABLES IN SCHEMA awa FROM awa_runtime;
```

**Your application doesn't migrate at startup.** After the 0.7 migration, a 0.6 process that calls `migrate()` when it starts fails with `schema not migrated: expected version 40, found …`. A 0.6 pod that restarts during the rollout would then not come back. Move the call to a deploy step first.

**Your code and scripts are ready.** Read [What changes for your code](#what-changes-for-your-code), above all if you use unique jobs. A few producers, mostly Rust builds with `serde_json`'s `preserve_order` feature, compute new unique keys in 0.7, so a job can be stored twice around the upgrade: [check whether yours is one](#unique-keys-that-change).

Take a backup. There is no schema downgrade.

## 2. Migrate

Pick a quiet moment. The migration is one transaction, and enqueues, claims and completions wait while it runs. It took about 5 seconds beside a live 0.6.20 worker on a small test database.

```bash
PGOPTIONS='-c role=awa_owner -c lock_timeout=5s' \
  awa --database-url "$AWA_MIGRATOR_DATABASE_URL" migrate
```

Use the 0.7 CLI. With a single database role, leave out `-c role=awa_owner`. If the command fails, nothing was applied, and you can run it again. A lock timeout means a long transaction, a report or a backup is in the way. For Flyway, Liquibase or plain `psql`, see [External migration tools](../migration-notes-0.7/index.md#external-migration-tools).

Then check:

```bash
awa --database-url "$DATABASE_URL" health
awa --database-url "$DATABASE_URL" control status            # state: running
awa --database-url "$DATABASE_URL" storage lane-sequences    # exit code 0
```

If jobs stop being claimed and the 0.6 workers log `permission denied`, the runtime role lacks access to the new objects. Run the [runtime grants](../security/database-roles/index.md#runtime-grants), including the statements that follow them.

**If you use cron and still run 0.6.20,** a worker can log `cached plan must not change result type` and fire schedules late, for up to 30 minutes, until its database connections are replaced. Roll the workers promptly. If some must stay up, close the idle connections of the runtime role once:

```sql
SELECT count(pg_terminate_backend(pid))
FROM pg_stat_activity
WHERE datname = current_database()
  AND usename = 'awa_runtime'  -- your runtime role
  AND state = 'idle'
  AND pid <> pg_backend_pid();
```

This needs membership in that role or `pg_signal_backend`, and closes idle connections of anything else that uses the role.

## 3. Roll the workers and producers

Deploy 0.7 as you would any release. 0.6 and 0.7 processes work side by side on the migrated database.

Migrating first matters: a 0.7 worker refuses to start on a 0.6 schema.

**You can go back to 0.6 until you switch the storage rings to their 0.7 bookkeeping.** That switch is the point of no return (see [Roll back](#roll-back)), and it waits for you: [Finish](#4-finish) has the command. Check the state at any time:

```bash
awa --database-url "$DATABASE_URL" storage flip-ring-authority --check
```

`authority=columns` means you can still roll back. `authority=ledger` means the switch has happened. The maintenance leader reports the same as the metric `awa.storage.ring_ledger`: 0 before the switch and 1 after it. Use its maximum, because a former leader repeats its last value.

Release candidates up to rc.3 switch by themselves 10 minutes after the last 0.6 worker is gone. If one may still lead maintenance, start it with `ring_authority_auto_flip(false)` (Python: `client.start(ring_authority_auto_flip=False)`).

## 4. Finish

1. Stop the last 0.6 worker. Roll your producers before the next step too, because its check counts only workers.
2. When you no longer need to go back to 0.6, run `awa storage flip-ring-authority` as the schema owner. It refuses while a 0.6 worker is live. Until you run it, each turn of the storage rings updates the same few rows, as in 0.6. Run it before you upgrade to 0.8. To have the maintenance leader do it, once every worker has run 0.7 for 10 minutes, start the workers with `ring_authority_auto_flip(true)` (Python: `client.start(ring_authority_auto_flip=True)`).
3. Build the indexes that make finding jobs by tag fast, as the migrator: `awa storage build-tag-index --wait`. See [Building the tag indexes](../finding-jobs/index.md#building-the-tag-indexes).
4. Import the 0.7 [Grafana dashboards and alert rules](../grafana/index.md).

You are done. We recommend one more step once every worker runs 0.7.0 or later: turn on [parked slots and compact claim routing](../parked-slots-and-claim-routing/index.md), which new databases have on from the start. They keep [one stalled queue or a long job from holding up storage cleanup](../troubleshooting/index.md#queue-ring-stops-wrapping-behind-an-unclaimed-lane) for the others, and make claims cheaper. An upgrade leaves both off, because a worker from before 0.7 can't clean up parked jobs.

## Roll back

| When | What you can do |
| --- | --- |
| Before the migration | Nothing has changed. |
| After the migration, `authority=columns` | Deploy your 0.6 release again. It runs on the migrated schema. Leave the schema as it is. |
| After the switch, `authority=ledger` | Go back only to another 0.7 build. |

**Start the 0.6 release without its migration step.** 0.6 can't migrate a database that is newer than it knows, so a deployment that runs `awa migrate`, `migrations::run` or `client.migrate()` first fails there. The workers themselves don't check the schema. They finish the jobs that 0.7 scheduled, set to retry, left waiting for a callback or was running when it stopped. You can upgrade again later in the same way.

Don't run a 0.6 worker after the switch. Releases up to 0.6.18 fail with an error when they write to the rings. **0.6.19 and later start and process jobs without an error, but they don't rotate the storage rings.** If one of them leads maintenance, storage grows until a 0.7 worker takes over.

## What changes for your code

### Unique jobs

A unique key is now released when its job is pruned, which on a busy queue can be seconds after the job finishes. In 0.6.20 the key of a pruned job stayed claimed for ever. 0.6.21 and later already behave this way.

If you rely on a finished job to block duplicates for a while, including with `by_period`, use `unique_for_period` (Rust) or `unique_opts={"period": ...}` (Python). The key is then held until the window ends. The hold is reliable from the first window that starts after every worker has been upgraded; a window that is open during the rollout can still accept a duplicate.

The maintenance leader deletes claims that earlier releases left behind. `awa storage release-unique-claims` does it at once, and `--dry-run` counts them.

#### Unique keys that change

A job that is unique by its args gets a different key in 0.7 in these cases:

- **A Rust build turns on `serde_json`'s `preserve_order` feature**, and the fields of the args aren't in alphabetical order.
- **A Rust build turns on `arbitrary_precision`**, and the args come from JSON text with a number in another spelling, such as `1e2` for `100.0`.
- **A Rust build uses `serde_json` 1.0.146 or earlier**, and the args hold a float of 1e16 or more, or of -1e16 or less. Applications on 1.0.147 or later already have the 0.7 key.
- **A Python producer's args hold an integer from 2^63 to 2^64 - 1.** 0.6 turned such an integer into a float, both for the key and in the stored args. 0.7.0-alpha.2 was the first release to keep it exact.

In a Rust application, any dependency can turn a feature on. Run this with the `-p`, `--target` and feature flags of your production build, since each of them can change the answer. If it prints nothing, that build has neither:

```bash
cargo tree -e features -i serde_json | grep -E 'preserve_order|arbitrary_precision'
```

All other keys stay the same.

A changed key doesn't match the key that a job from before the upgrade holds. The same job can then be added again under its new key, and `cancel_by_unique_key` finds only jobs with the new one. This can happen:

- **While old and new producers run side by side**, also when you roll producers back to 0.6.
- **As long as a job from before the upgrade still holds its key.** That can be after it has finished. With the default `states`, a completed job holds its key until it is pruned, and with a period the key is held until the period ends.

So draining the queue doesn't rule out a duplicate. If your handler can't take one, stop the old producers before the new ones start, and don't add a job again that 0.6 already added until its old key would have been released.

### Retries

Retry delays spread over a wider range: between half and one and a half times `2^attempt` seconds, where it was between 1 and 1.25 times. This applies to every worker as soon as the migration commits. `RetryAfter` and `Snooze` are unchanged.

### CLI and scripts

| 0.6 | 0.7 |
| --- | --- |
| `--batch-size` and `--limit` on `job retry-failed`, `job discard`, `queue drain`, `dlq retry-bulk`, `dlq move`, `dlq purge` | Removed; the command fails if you pass them. For large sets, submit a [batch operation](../configuration/index.md#bulk-actions-as-batch-operations), which works in chunks. |
| `batch-ops purge --batch-size` | Use `--limit`. |
| `dlq retry-bulk` and `dlq purge` finish the work and print a count | They submit a batch operation and print its id. Add `--wait` to wait for it. |
| A batch operation could filter by state alone | It also needs a kind, queue, tag, ids or created bound, or `allow_all`. |

### Admin UI

The admin API answers only the UI's own pages and clients that aren't browsers. If you serve the UI's files from another origin than `awa serve`, or call its API from a page of your own, put both behind one address. A proxy in front of it that rewrites `Host` must send `X-Forwarded-Host` if the UI is on plain HTTP.

### Python

- `batch_size=` is gone from `retry_failed`, `discard_failed`, `drain_queue`, `bulk_retry_from_dlq`, `bulk_move_failed_to_dlq` and `purge_dlq`. Passing it raises `TypeError`.
- `bulk_retry_from_dlq` and `purge_dlq` return the batch operation as a dict, not a count.
- `purge_dlq(before_id=..., before_dlq_at=...)` is now `purge_dlq_before(...)`.
- Adding a job through `awa.Client` or `awa.AsyncClient` raises `awa.ValidationError` if its args or metadata hold an integer below -2^63 or above 2^64 - 1, whether or not the job is unique. 0.6 rounded such an integer to a float. Send it as a string.
- `awa.schema_patches()` is gone. 0.7 has numbered migrations only.
- `insert_many` on a transaction sends its jobs as one batch instead of one at a time, so large batches are much faster. It needs the same function as [Rust's](#rust), and refuses a batch with more than 1 GB of payload: split it.

### Rust

- `insert_many` inserts its batch through `awa.insert_jobs_compat_batch` instead of one row at a time, so large batches are much faster. 0.6.15 and later already have that function, so 0.7 producers work before and after `awa migrate`. On an older schema `insert_many` returns an error that says to run `awa migrate`, and the transaction it ran in is aborted. A role without `EXECUTE` on the function gets `permission denied`.
- `PeriodicJob::cron_expr` and `PeriodicJob::timezone` are now `CronExpr` and `Timezone`, not `String`. `PeriodicJob::builder` takes the same arguments as before. To read either as text, call `as_str()`. If you fill in the struct yourself, parse them first with `CronExpr::new(..)?` and `Timezone::new(..)?`.
- awa uses sqlx 0.9.1, and `awa-seaorm` uses sea-orm 2.0. Upgrade them together with awa. sqlx accepts only `&'static str` as SQL; wrap a query you build at run time in `awa::audited_sql` after validating what you interpolate.
- `JobRow` and `callback_contract::CompletePayload` are `#[non_exhaustive]`, so struct literals of them no longer compile.
- `BatchOperationFilter` is now `JobFilter`, with `states` and `tags` lists.
- The `awa::bulk` module and the `*_batch` admin functions are gone. Use batch operations.
- Closures passed to `on_*_enqueue_with` return `Option<EnqueueRequest<_>>`. Wrap the existing result in `Some(...)`.
- `#[derive(JobArgs)]` rejects unknown `#[awa(...)]` keys.

### HTTP API

- `GET /api/jobs`, `/api/jobs/count` and `/api/dlq` answer 400 to a query parameter they don't know. 0.6 ignored it.
- `GET /api/jobs` and `GET /api/dlq` return only each job's latest 5 errors, as in 0.6.23. Read `/api/jobs/{id}` or `/api/dlq/{id}` for the whole history. The sample jobs in the preview of a batch operation are cut the same way, in every client.
- To retry or purge dead letters by any filter, use `POST /api/dlq/retry-matching` and `/api/dlq/purge-matching`. The old `/bulk-retry` and `/bulk-purge` accept only the fields they had in 0.6.

### Deprecated

`InsertOpts::deadline_duration` in Rust never had any effect. Set `deadline_duration` on the queue instead; jobs that need a different one go on a queue of their own.

Queue stripes (`queue_stripe_count`) still work and are removed in 0.8. See [Moving off queue stripes](../concepts/scaling-a-hot-queue/index.md#moving-off-queue-stripes). The old canonical storage engine is removed in 0.8 too.

The [changelog](https://github.com/hardbyte/awa/blob/main/CHANGELOG.md) lists every change.

## If the migration is refused

Nothing is applied when `awa migrate` refuses.

| Error | What to do |
| --- | --- |
| `storage transition not finalized` | Finalize on 0.6 first: [Other starting points](#other-starting-points). |
| `requires all live runtimes to be version 0.6.2 or newer` | Upgrade the workers it names to 0.6.23. |
| `unsafe ownership or privileges in the awa schema` | See the next section. |
| `unsafe configured queue-storage schema` | See the next section. |
| `could not lock …`, or `canceling statement due to lock timeout` | Run it again when the long transaction or backup has finished. |
| `deadlock detected` | The migration retries this itself. If it still fails, run it again at a quieter time. |

### Custom-schema discovery during migration

The migration checks that nobody but the schema owner could have planted code in the schemas it is about to change. The error names up to five objects and the rule each one breaks:

- **`TRIGGER granted to …`** or **`CREATE granted to …`:** revoke it, as in [step 1](#1-check-before-you-migrate). Also check default privileges that grant `ALL`.
- **An object owned by another role:** hand it to the owner of the `awa` schema with `ALTER SCHEMA … OWNER TO`, `ALTER TABLE … OWNER TO` or `ALTER FUNCTION … OWNER TO`. This happens when a worker or a DBA prepared a custom storage schema. Sequences may belong to another role.
- **A trigger of your own on an awa table:** drop it.

A schema that looks like awa storage but isn't in use is skipped with a warning. The full rules are in [Schema trust checks](../migration-notes-0.7/index.md#schema-trust-checks).

## Other starting points

**0.6.2 to 0.6.19.** Upgrade to 0.6.23 first, workers and `awa migrate` both, then follow this guide. 0.6.2 is the oldest release that 0.7 accepts beside it.

**0.6.0 or 0.6.1.** Upgrade every process to 0.6.23 before anything else. These two can damage a newer schema if they run `awa migrate` on it ([#392](https://github.com/hardbyte/awa/issues/392)).

**0.6 with the storage transition unfinished.** Finish it on 0.6, following [Upgrade 0.5 to 0.6](../upgrade-0.5-to-0.6/index.md#phase-2-06-rollout):

```bash
awa storage prepare --engine queue_storage
awa storage enter-mixed-transition
awa storage finalize --wait
```

**0.5.** Go through 0.6: upgrade to 0.6.23, finish the storage transition, then follow this guide. 0.7 does not migrate a 0.5 database that holds jobs.

**A new database.** Run `awa migrate`. None of this applies.

## Details

[0.7 migration notes](../migration-notes-0.7/index.md) describe each schema version from v041, the locks it takes and how it behaves beside older binaries.
