---
name: awa-jobs
description: Author, enqueue, and handle jobs with the Awa Postgres-native job queue in Rust or Python. Use when defining a job kind, registering a worker or handler, configuring queues, enqueuing transactionally, choosing retry versus snooze, scheduling cron jobs, wiring in-process or webhook callbacks, or reporting job progress.
license: MIT
compatibility: Requires the awa Rust crate or the awa-pg Python wheel. Written for the awa 0.7 API and semantics; install the skill version matching your awa release (pin to the release tag) because field availability and defaults change across minor versions.
---

# Awa Jobs

Use the awa version the project depends on and match its documentation. Awa is
Postgres-only: a job is a typed payload stored in Postgres and run by a worker
that claims it. Defaults across both languages: queue `"default"`, priority `2`
(1 = highest … 4 = lowest), `max_attempts` 25.

## Define A Job Kind

Every job kind has a stable string name and a serializable payload. Choose the
name deliberately — it is a durable identifier stored on every row.

**Rust** — implement `JobArgs`, or derive it. The derived `kind()` is the
snake_case of the struct name; override with `#[awa(kind = "...")]`. The `awa`
facade re-exports both the trait and the derive macro, so depending on `awa`
alone is enough — no separate `awa-model` dependency is needed. (If you only
enqueue and never run a worker, depend on `awa-model` directly instead.)

```rust
use awa::JobArgs;
use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct SendEmail { to: String, subject: String } // kind() == "send_email"
```

snake_case derivation splits acronyms in non-obvious ways (`SMTPEmail` →
`smtp_email`, `HTMLToPDF` → `html_to_pdf`). If the exact kind string matters,
set it explicitly.

**Python** — define a `@dataclass` (or Pydantic model) and register a handler
with `@client.task`. The kind defaults to the snake_cased class name.
For Python client and schedule arguments and metadata, use strings for integer
IDs outside `-2**63` through `2**64 - 1`. The serializer raises
`awa.ValidationError` for integers outside that range.

```python
@dataclass
class SendEmail:
    to: str
    subject: str

@client.task(SendEmail, queue="email")
async def handle_email(job):
    ...  # job.args is a reconstructed SendEmail
```

`client.worker(...)` is the deprecated alias for `client.task(...)`; it emits a
`DeprecationWarning`.

Regardless of language, job args and metadata must not contain NUL bytes (`\u0000`) in string values
or keys — they are rejected before reaching Postgres JSONB.

Every insert path enforces the same limits and returns a validation error outside them: priority 1–4,
`max_attempts` 1–1000, at most 20 tags, kind and queue names up to 200 characters, `metadata` a JSON
object, and `args` and `metadata` nested at most 100 levels deep. Progress metadata, job outputs and
callback payloads have the same nesting and NUL limits.

## Run A Worker

**Rust** uses a builder; `start()` spawns background tasks and returns
immediately, `shutdown(timeout)` drains gracefully.

```rust
let client = Client::builder(pool.clone())
    .queue("email", QueueConfig { max_workers: 2, ..Default::default() })
    .register::<SendEmail, _, _>(|args, _ctx| async move {
        Ok(JobResult::Completed)
    })
    .build()?;
client.start().await?;
```

`QueueConfig` defaults worth knowing: `max_workers` 50, `poll_interval` 200ms,
`deadline_duration` 300s, `claimers` 1, `claim_batch_size` 512. The trait form
(`impl Worker` + `.register_worker(w)`) is equivalent to the typed closure.
`max_workers` and `rate_limit` apply per worker process, not across the fleet;
`fleet_rate_limit` caps the whole fleet, each process enforcing its share.
To choose between separate queues, priority, claimers, enqueue shards and
`PartitionedQueue`, see
[queues, lanes and splitting work](../../docs/concepts/queues-lanes-and-splitting-work.md).

**Python** passes a queue list to `start`:

```python
client = awa.AsyncClient(DATABASE_URL)
# handlers registered via @client.task above
await client.start([("email", 2)])        # (name, max_workers)
```

Concurrency has two modes. **Hard-reserved** (the default) gives each queue its
own fixed `max_workers`. **Weighted** shares one pool: call `.global_max_workers(N)`
(Rust) or pass `global_max_workers=N` with dict-form queues (Python), then use
`min_workers` as a floor and `weight` to split overflow. Per-queue rate limiting
is a token bucket (`RateLimit { max_rate, burst }` / `rate_limit=(rate, burst)`),
per process for `rate_limit` and fleet-wide for `fleet_rate_limit` (Rust only so far).
A runtime shares one LISTEN connection across queues. Empty notification-backed queues poll with backoff up to 2s; poll-only runtimes retain `poll_interval`. `ClientBuilder::max_concurrent_claims` bounds concurrent claim round trips across queues, on queue and canonical storage (default pool size / 4, clamped to 4..=64). `ClientBuilder::max_concurrent_finalizes` bounds concurrent direct finalize transactions on queue storage (retries, snoozes, cancels, failures, DLQ moves, completions with follow-ups; same default), so a retry storm cannot take the pool. This controls database pressure separately from worker capacity; increase it only with measured pool headroom. Extra `claimers` share each queue's worker permits.

`awa queue overrides set <queue> --fleet-rate-limit N --reason ...` enables,
retunes or (with `clear`) removes a limit on a running fleet, including on a queue
built without one; `awa queue overrides show <queue>` reports how many runtimes
applied it. A handler that meets an upstream 429 should return
`JobResult::Snooze`, which does not spend an attempt.

## Enqueue

**Rust** — `insert(executor, &args)` or `insert_with(executor, &args, InsertOpts)`.
The executor is any `PgExecutor`, so pass `&pool` for a standalone enqueue or
`&mut *tx` to enqueue inside your own transaction — the job commits or rolls back
with your data. Batch inserts use `insert_many` / `insert_many_copy`.
From 0.7, `insert_many` (Rust, and Python on a transaction) and
`insert_many_skip_unique_conflicts` need migration v055 (0.6.15 and later). On
an older schema they return an error that asks for `awa migrate`, and PostgreSQL
aborts the caller's transaction, so migrate first or use `insert_many_copy`,
which falls back to inserting row by row. Keep a
batch to tens of megabytes: PostgreSQL needs 10 to 20 times its payload in
memory while it runs, and awa refuses more than 1 GB. `insert_many_copy` needs
far less for thousands of rows.

```rust
awa::insert_with(&mut *tx, &SendEmail { to, subject },
    InsertOpts { queue: "email".into(), priority: 1, ..Default::default() }).await?;
```

**Any other language** — from 0.7.0 (0.6 and 0.7.0-rc.1 don't have it), call
`awa.insert_job(kind, queue, args, opts)` through the application's own driver and transaction. `opts` is JSON
(`{"priority": 1, "run_at": "2027-01-31T09:00:00Z", "unique": {"period_seconds":
3600}}`) and takes `priority`, `max_attempts`, `run_at`, `metadata`, `tags`,
`unique`, `ordering_key` and `ordering_key_hex`. Any other key is an error,
including `queue`, which is its own argument, and `deadline_duration`, which SQL
can't set. Unique keys match Rust's and Python's, except for arguments with
floats from 1e16 up or `-0.0`: send those as text or integers. SQLSTATE `23505`
is a duplicate; class `22` is a wrong request. Don't call
`awa.insert_job_compat` in new code. The contract is
`docs/add-jobs-from-sql.md`. For many jobs in one transaction, call
`awa.insert_jobs(jobs, opts)` (from 0.8.0) instead, which deadlocks far less.
`jobs` is a JSON array of `{"kind", "queue", "args", "opts"}` objects.
One duplicate (`23505`) means none of them was added, unless `opts` is
`{"skip_duplicates": true}`, which leaves out duplicates: their rows have a null `id`.

Enqueues and retries that commit their own transaction (`QueueStorage::enqueue_batch`,
`enqueue_params_copy`, `retry_job`, DLQ retries) send their queue wake-ups in the
background after commit. A short-lived Rust producer calls
`awa::flush_wakeups(&pool, Duration::from_secs(1)).await` before it exits or closes its
pool; otherwise claimers find the jobs only at their next poll (up to 2 s).
`Client::shutdown`, Python `close()` and the CLI already flush, so a Python script
should close its client (or use `with awa.Client(...)`).

**Python** — `await client.insert(args, queue=..., priority=..., run_at=..., ...)`.
For transactional enqueue:

```python
async with await client.transaction() as tx:
    await tx.insert(args)
```

Or use `awa.bridge.insert_job(session, args, ...)` to enqueue inside an existing
asyncpg / psycopg3 / SQLAlchemy / Django transaction.

`InsertOpts` / keyword options: `queue`, `priority`, `max_attempts`, `run_at`
(a future time starts the job `Scheduled` rather than `Available`),
`deadline_duration`, `metadata`, `tags`, `unique`, `ordering_key`. On queue
storage, order holds only within a lane, one per `(queue, priority,
enqueue_shard)`: jobs in a lane come out in commit order, and a claim prefers
the lane whose head has the best effective priority. Priority aging improves a
waiting job's effective priority one level per aging interval (default 60s) so
low-priority work cannot starve indefinitely. Scheduled, retried and snoozed
jobs join their lane when promoted, not at their `run_at` position.

To find the jobs about something later, tag them at insert (`order:123`,
`tenant:acme`) and filter by tag: `admin::find_jobs` with `JobFilter`, Python
`client.find_jobs(tag="order:123")`, `awa job list --tag order:123`, or
`GET /api/jobs?tag=order:123`. Tags are indexed on queue storage, every tag
must match, and at most 20 are allowed per job. Keep secrets and personal data
out of tags: they are shown in the admin UI and logs.

**Unique jobs** deduplicate on a BLAKE3 key over kind + optionally queue + args +
a time-period bucket. Defaults: dedup by args, not by queue. Conflict handling
depends on the API: a duplicate makes a single-row `insert` / `insert_with`
**return `AwaError::UniqueConflict`**, and fails a whole `insert_many` batch, in
Rust as `AwaError::Database` with SQLSTATE `23505` (Python raises
`UniqueConflict` for both) — you must handle it, do not assume a silent no-op. Two batch paths skip duplicates instead: `insert_many_copy`
(needs a connection) and Rust `insert_many_skip_unique_conflicts`, which takes
any `PgExecutor`. Both return only the inserted rows, in input order; a job
whose key is already claimed is left out of the result.
Cancel without storing the id via `cancel_by_unique_key(kind, queue=, args=,
period_bucket=)` — the components must match those used at insert. It cancels
the oldest live job holding the key. On queue storage, a `by_queue` key is
looked up through that queue's ready rows, so a job moved to another queue
can't be cancelled by key while it is available there. A moved running or
waiting job can't be cancelled by key once its original ready row is pruned;
cancel it by id. Scheduled and retryable jobs are found by key wherever they
are.
Args-based uniqueness relies on canonical (sorted-key) JSON, pinned by
cross-language golden tests; the default state set includes `completed`, so a
still-retained completed job suppresses a re-insert with the same args. Queue
storage prunes completed jobs, on a busy queue within seconds, and pruning
releases the key. To refuse duplicates for a set time, use
`InsertOpts::default().unique_for_period(UniqueOpts::default(), period)` or Python
`unique_opts={"period": seconds_or_timedelta}`: one job per fixed UTC window,
held until the window ends even after the job is pruned. `by_period` only puts a
bucket number in the key and holds nothing. Drop `completed` from the state set
to allow a re-insert as soon as the job completes.
A state set that leaves out `running`, or the state a job waits in, lets a
newer job take the key. When the older job then snoozes, retries, falls due or
is rescued into a state the set includes, it would need the key back, so it is
cancelled as a duplicate instead (error `... as duplicate: unique claim held
by ...`) and the newer job keeps the key. A move into a state the set leaves
out, such as rescue into `failed`, takes no key and is not cancelled. Retrying
the cancelled job fails with a unique conflict until the newer one leaves a
claiming state.

## Retry, Snooze, Cancel

A handler's return value decides the outcome:

- **Completed** — Rust `Ok(JobResult::Completed)`; Python return `None`.
- **Retry after a delay** — `JobResult::RetryAfter(dur)` / `awa.RetryAfter(secs)`.
  This **consumes an attempt** and exhausts into the DLQ on the final one.
- **Snooze** — `JobResult::Snooze(dur)` / `awa.Snooze(secs)`. Reschedules
  **without** consuming an attempt and fires no lifecycle event.
- **Cancel** — `JobResult::Cancel(reason)` / `awa.Cancel(reason)`. Terminal, no
  DLQ, no failure event.

An uncaught error is retryable by default. Make it terminal with
`JobError::terminal(msg)` (Rust) or by raising a subclass of `awa.TerminalError`
(Python). Automatic backoff is `min(2^attempt seconds × a random factor in
[0.5, 1.5), 24h)` from schema v059 (0.7); earlier schemas use
`min(2^attempt seconds + up to 25% jitter, 24h)`.

**The key gotcha:** use `Snooze` — not `RetryAfter` — for "not ready yet" polling
or rate-limit waits, so `max_attempts` bounds genuine failures only.

Every way an attempt can end spends an attempt: a Rust panic (recorded as
`handler panicked: …`), a crashed or killed worker (stale heartbeat), and an
attempt past the queue's `deadline_duration`. A crash also ends every other
attempt in that process, so keep `max_attempts` above one for work that must
survive a node loss.

**Stopping a running handler.** Admin cancel, shutdown and deadline rescue first
set a flag: poll `ctx.is_cancelled()` (Rust) or `job.is_cancelled()` (Python) in
long loops and return. If a Python handler is still running after the deadline
grace, or when `shutdown(timeout_ms=)` expires, its task also gets one
`asyncio.CancelledError`. Release resources in `finally` and let the error
propagate: a handler that swallows it keeps running and can overlap the job's
next attempt. Shutdown then waits up to one more second for that cleanup, and
warns if handlers remain. Cancellation cannot stop blocking code, threads or
separately spawned tasks, so keep side effects idempotent.

## Cron / Periodic Jobs

Declare the schedule in code. It is UPSERT-synced to the database and evaluated
by the single elected maintenance leader; enqueue is atomic, so leader failover
cannot double-fire an occurrence.

```rust
let job = PeriodicJob::builder("nightly-report", "0 0 * * *")
    .timezone("Pacific/Auckland")
    .queue("reports")
    .build(&ReportArgs { region: "nz".into() })?;
// .periodic(job) on the client builder
```

```python
client.periodic("nightly-report", "0 0 * * *", ReportArgs, ReportArgs(...),
                timezone="Pacific/Auckland", queue="reports")
```

In Rust, `build()` rejects an invalid expression or timezone. The built job's
`cron_expr` and `timezone` are `CronExpr` and `Timezone`, not strings: read them
with `as_str()`, and check text early, such as from configuration, with
`CronExpr::new(text)?`.

Timezone is an IANA name (default UTC), validated eagerly. `missed_fire_policy`
is `coalesce` (default — enqueue only the latest missed fire after a delay) or
`catch_up` (enqueue each missed fire in order). Pause, resume, and trigger are
admin operations (the web UI and admin API, and the Python client), not part of
the code-defined builder; a paused schedule leaves `last_enqueued_at` untouched,
so `missed_fire_policy` governs catch-up on resume. Cron pause and queue pause
are independent. To purge in-flight cron work, pause the schedule, then
bulk-cancel its jobs by schedule name: the `cron_name` filter field
(`awa batch-ops submit --op-kind cancel --filter '{"cron_name":"nightly-report"}'`,
or `cron:nightly-report` in the admin UI's search).

### Schedules created at runtime (Python)

For schedules the application creates while running, such as one per tenant or
user, use `await client.upsert_cron_job(name, cron_expr, args, kind=..., timezone=...)`.
It is idempotent by name and fires on the leader's next evaluation without a
restart. `pause_cron_job`, `resume_cron_job`, `trigger_cron_job` and
`delete_cron_job` manage it afterwards. To commit a schedule with rows the
application writes on its own connection or ORM session, use
`awa.bridge.upsert_cron_job` / `delete_cron_job` on that connection, as with
`awa.bridge.insert_job`. Runtime schedules have no owner, so
an authoritative owner's reconciliation never retires them. Upserting a name an
owner holds raises `ValidationError`. A worker must still register a handler for
the schedule's kind. `awa.cron_next_fire_times(expr, tz, count=n)` previews fire
times with the leader's evaluation. When clocks go back, a repeated local time
fires only on its first occurrence.

### Complete owned schedule sets (v045+)

Default registration stays additive. Opt in with
`PeriodicReconciliation::authoritative(owner, revision, grace)?` passed to
Rust's `.periodic_reconciliation(config)`, or Python's
`client.periodic_reconciliation(owner, revision, grace_seconds=60)`. All periodic
registrations then form that owner's complete set; explicitly configuring this
with zero schedules means an authoritative empty set. Owner/revision must be
non-empty. Names stay globally unique. Never opt in for a partial declaration.

Existing unowned names require explicit adoption. Foreign ownership fails
startup. Retired names owned by this deployment allow startup but stay inert
and appear as plan conflicts; code registration cannot restore retirement.
During a rolling deploy, new names may be inserted immediately; existing
definitions change only after the capable live fleet agrees on one manifest.
Every runtime must support the protocol before absent owned schedules retire,
with matching live manifests through grace. Outage alone never removes schedules.
Restoration is an operator action and starts evaluation from now without catch-up
for retired time. Existing jobs/retries/DLQ work are unaffected.

## Callbacks

**In-process callbacks** park a job on an external event and resume the same
handler when it arrives.

- `ctx.register_callback(timeout)` (Rust) / `job.register_callback(timeout_seconds=)`
  (Python) writes the callback id to the database. Register it **before** handing
  the id to the external system, or the completion can race ahead of registration.
- For a long wait, return `JobResult::WaitForCallback(guard)` /
  `awa.WaitForCallback(token)` — this releases the worker permit while parked.
- `ctx.wait_for_callback(guard).await` suspends the handler in place but **holds
  the worker permit** while polling (from 200 ms, doubling to 5 s between
  checks, so a resolution can take up to 5 s to be seen); use it only for
  short waits.
- Resolve from a process holding the worker client so hooks fire:
  `resolve_callback(id, payload, default_action)`, or `complete_external` /
  `fail_external` / `retry_external` / `resume_external`. Resolving through the
  bare admin/CLI path transitions the job correctly but fires no hooks.
- If the job holds an external resource (sandbox, VM, volume) while parked,
  follow `docs/external-resources.md`: record the holder's `run_lease` in an
  application ledger, compare-and-set every write on it, release from the
  handler, a `Rescued` hook and a periodic reaper, and never reap a
  `waiting_external` job for idleness.

**Webhook callbacks** (Rust `http-worker` feature) dispatch a job to a serverless
function over HTTP and park it for an async callback. The receiver exposes
`POST {prefix}/{callback_id}/{complete,fail,heartbeat}`. The `X-Awa-Signature`
header is a BLAKE3 keyed hash of the callback-id string (not RFC HMAC, not over
the body); the secret is 32 bytes / 64 hex chars. Function responses map 2xx →
park, 5xx → retryable, 4xx → terminal. The HTTP `complete` endpoint completes the
job; it does not resume an in-process `wait_for_callback` handler.

**CEL filtering** (feature `cel`) gates and reshapes callback payloads via
`CallbackConfig` expressions (`filter`, `on_fail`, `on_complete`, `transform`),
with `DefaultAction` when nothing matches. Only the `payload` variable is
available; any other variable is rejected at registration rather than failing
open at resolve time.

## Writes That Depend On The Attempt

A rescued handler keeps running, so a write it makes after the rescue can land
next to the retry's. For rows that must only land while the attempt is current
(v078+, queue storage):

- Open a READ COMMITTED transaction, call `ctx.assert_attempt_in_tx(&mut tx)`
  (Rust) / `await job.assert_attempt(tx)` or `job.assert_attempt_sync(tx)`
  (Python), write the rows in `tx`, commit.
- `StaleAttempt` (`AwaError::StaleAttempt`, `awa.StaleAttempt`, SQLSTATE
  `WA001`) means the attempt was rescued, completed or superseded: write
  nothing. `55P03` means a closer held the attempt's row: run the transaction
  again.
- Rolling back to a savepoint set before the guard ends the guard.
- Keep provider calls outside the guarded transaction; it is bounded by
  `transaction_timeout` set to `min(staleness - 2 × heartbeat_interval - 2s,
  118s)`, 28 s with the defaults. When that is not positive the guard is
  refused. PostgreSQL 15 and 16 lack that setting: there the limit applies to
  each statement and each idle gap, so keep the whole transaction short.

## Progress And Lifecycle Hooks

Report progress from inside a handler: `set_progress(percent, message)` and
`update_metadata(obj)` buffer in memory; `flush_progress().await` writes durably
(only while the job is `running` with a matching run lease). Progress metadata
survives retries and snoozes, so read it back at the start of a handler to resume
from a checkpoint. Flush periodically, not every iteration.

Rust exposes two hook families on the client builder:

- **Observation hooks** (`.on_event` / `.on_event_kind`) fire best-effort in
  process for `Started`, `Completed`, `Retried`, `Exhausted`, `Cancelled`,
  `Rescued`, `WaitingForCallback`. They are **not** a durable workflow — they can
  be lost on crash and `shutdown()` does not wait for them. Each attempt's hooks
  hold one of the worker's finalizer slots until they return, so hooks slower
  than job throughput slow claiming. Keep them fast and move slow work into a
  job or a durable follow-up.
- **Durable follow-up hooks** (`on_completed_enqueue`, `on_exhausted_enqueue`,
  and the other `on_*_enqueue`) INSERT a follow-up job for side effects that must
  survive a crash. Atomicity depends on what triggered them:
  - Worker-driven outcomes (a handler returning `Ok`/`Err`) and callback
    resolution on the `Client` (`complete_external`, `resolve_callback`, …) commit
    the follow-up in the **same transaction** as the transition — exactly-once per
    committed outcome, unless the follow-up has unique options and its key
    already exists, in which case the insert is skipped (see below).
  - **`on_rescued_enqueue` is the exception: it is best-effort, not atomic.**
    Maintenance rescue (stale-heartbeat / deadline / expired-callback) commits the
    rescue first, then dispatches the follow-up in a separate transaction; a
    failure there leaves the rescue applied and is only logged. Do not build a
    rescue-notification workflow that assumes the follow-up cannot be lost — use an
    outbox/sweeper if you need zero-loss rescue signals.

  Every follow-up, once enqueued, is delivered at-least-once, so its handler must
  be safe to re-run.

  To collapse duplicates (several triggers producing the same downstream work),
  give the follow-up unique options via `on_*_enqueue_with`. A conflicting
  follow-up is skipped and the trigger still commits. With `UniqueOpts::default()`
  the key covers the follow-up's kind and args, so keep only the deduplication
  key in its args; `by_args: false` leaves args out of the key entirely.

  A `_with` closure returns `Option<EnqueueRequest<F>>`: return `None` to
  enqueue nothing for that trigger (the transition still commits). This is the
  way to make a follow-up conditional on paths with no handler, such as
  `complete_external`. Closures written for 0.6 wrap their result in `Some(...)`.

  When the follow-up needs a value the handler computes, stage it from the
  handler instead (ADR-046): `ctx.enqueue_on_completion(request)` in a `Worker`,
  `ctx.follow_ups()` for a `register` closure's `'static` future, or
  `job.enqueue_on_completion(args, **insert_opts)` in Python. Staged follow-ups
  commit only with the attempt's own `Completed` finalization, deduplicate the
  same way, and are discarded on every other outcome. A staging error
  (`StageError` / `awa.StagingError`) fails the attempt if the handler still
  returns `Completed`; at most 16 follow-ups and 64 KiB per attempt. Deploy the
  follow-up kind's workers before the code that stages it.

To keep what a job produced for people to inspect, record an **output**
(ADR-048): `ctx.set_output(&value)` (or `ctx.output_slot()` in a `register`
closure) and `job.set_output(value)` in Python, at most 4 KiB of JSON. A
completed job's output is `JobRow.output` / `job.output` from `get_job`; a
failed attempt's is under `output` in its entry in `errors`, and only the
latest entry keeps one. Outputs are queue-storage only, are pruned with the job,
and are never read by Awa. Never have one job read another's output: pass
values a follow-up needs in its args. A failed `set_output` clears the output
and does not fail the attempt in Rust (`OutputError` has no `?` conversion);
in Python the uncaught `awa.OutputError` is terminal, so record before side
effects or catch it.

Enqueues capture the current trace span into reserved metadata
(`awa:traceparent`) automatically; disable with `AWA_TRACE_CAPTURE=off`. To
propagate a trace onward from inside a handler, use the current span
(`awa_model::trace::current_traceparent()`), not the stored enqueue-site value.

## Version-Aware Notes

- The canonical (row-mutating) storage engine is deprecated in 0.7 and removed in
  0.8; queue-storage is the default. Coordinate storage transitions and upgrades
  with the operator — see the `awa-operations` skill.
- Partitioned FIFO (`enqueue_shards`, `ordering_key`) landed in 0.6; `ordering_key`
  is ignored while a queue's shard count is 1.
- Read the CHANGELOG for the exact version that introduced any field before using
  it against an older deployment.
