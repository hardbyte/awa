> For the complete AWA documentation index, see [`llms.txt`](../llms.txt).

# Troubleshooting

This guide covers the operational issues that come up most often in practice: stuck `running` jobs, leader-election delays, and heartbeat timeouts.

## Quick Checks

Start with these:

```bash
awa --database-url "$DATABASE_URL" queue stats
awa --database-url "$DATABASE_URL" job list --state running
awa --database-url "$DATABASE_URL" serve
```

The web UI is usually the fastest way to see queue depth, runtime health, and individual job details.

## Jobs Stuck In `running`

### What It Usually Means

A job staying in `running` is not automatically a bug. It usually means one of these:

- the handler is still genuinely working
- the process is draining during shutdown
- the worker stopped heartbeating and rescue has not fired yet
- the job hit a long deadline and is waiting for deadline rescue

### Inspect Running Jobs

With the default queue-storage backend, running attempts live in `{schema}.leases` (lease-materialized attempts) and unmaterialized short-job claims live in `{schema}.lease_claims`. The `{schema}` is `awa` unless the operator chose a different name; replace below as needed.

```sql
-- Materialized leases. heartbeat_at and deadline_at both populated.
SELECT
    job_id,
    queue,
    attempt,
    heartbeat_at,
    deadline_at,
    EXTRACT(EPOCH FROM (now() - heartbeat_at)) AS heartbeat_age_s,
    EXTRACT(EPOCH FROM (deadline_at - now())) AS deadline_remaining_s
FROM awa.leases
WHERE state = 'running'
ORDER BY heartbeat_at ASC;

-- Receipt-mode short-job claims that haven't materialized yet. No
-- heartbeat row; deadline_at lives on the claim if deadline_duration > 0
-- and the receipt-side deadline rescue (`rescue_expired_receipt_deadlines_tx`)
-- is what kicks in here. Anti-join with closure evidence to filter
-- "still open".
SELECT
    c.job_id,
    c.queue,
    c.attempt,
    c.claimed_at,
    c.deadline_at,
    EXTRACT(EPOCH FROM (now() - c.claimed_at)) AS claimed_age_s,
    EXTRACT(EPOCH FROM (c.deadline_at - now())) AS deadline_remaining_s
FROM awa.lease_claims c
WHERE NOT EXISTS (
    SELECT 1 FROM awa.lease_claim_closures cx
    WHERE cx.claim_slot = c.claim_slot
      AND cx.job_id = c.job_id
      AND cx.run_lease = c.run_lease
)
AND NOT EXISTS (
    SELECT 1 FROM awa.lease_claim_closure_batches cb
    WHERE cb.receipt_ranges @> c.receipt_id
)
ORDER BY c.claimed_at ASC;
```

Pre-0.6 / canonical-only deployments still query `awa.jobs` directly:

```sql
SELECT id, kind, queue, attempt, heartbeat_at, deadline_at
FROM awa.jobs
WHERE state = 'running'
ORDER BY heartbeat_at ASC;
```

Interpretation:

- low `heartbeat_age_s`: the worker is still alive. If its handler has already returned and its log shows `Another transaction holds this attempt's completion lock; still retrying`, see [a completion waits on an application's transaction](#a-completion-waits-on-an-applications-transaction)
- `heartbeat_age_s` well above `heartbeat_staleness` (default `90s`): stale-heartbeat rescue should pick it up on the next scan
- very negative `deadline_remaining_s`: deadline rescue should pick it up soon (lease side or receipt side, depending on which table the row lives in)

### Inspect Runtime Health

```sql
SELECT
    instance_id,
    hostname,
    pid,
    last_seen_at,
    healthy,
    postgres_connected,
    poll_loop_alive,
    heartbeat_alive,
    maintenance_alive,
    leader,
    shutting_down
FROM awa.runtime_instances
ORDER BY leader DESC, last_seen_at DESC;
```

If `heartbeat_alive` or `maintenance_alive` is false for the active runtime, fix that before manually changing job state.

### Recovery Options

- if the job is still making progress, leave it alone
- if the worker is gone, wait for rescue to move it back to `retryable`
- if you need operator intervention now, cancel it:

```bash
awa --database-url "$DATABASE_URL" job cancel <job-id>
```

Then investigate why the worker stopped.

### Admin Cancel Doesn't Wake A Running Worker

`awa job cancel <id>` writes the cancellation to the database and emits `pg_notify('awa:cancel', {job_id, run_lease})`. Each worker runtime runs a `CancelListener` (PgListener-based) that picks up the notification and fires the matching `Arc<AtomicBool>` cancel flag the handler's `JobContext` holds — so the handler sees `ctx.is_cancelled() == true` on its next check and can stop cleanly. If the notification arrives after the claim but before the attempt registers to run, the runtime keeps it for that attempt, for up to five minutes and at most 256 per registry shard, and does not run the handler; the worker logs `Skipping a handler whose attempt was cancelled before it started`. This depends on the notification arriving before the handler starts, not on the cancel's commit: a notification that arrives later, or never, leaves the handler running until it checks `is_cancelled()` or finishes, and the `run_lease` check then rejects its completion.

If the listener fails to start, it logs `Failed to start the admin cancel listener; retrying in the background` and retries with backoff from 250 ms up to 30 s until it connects, then logs `Admin cancel listener started after retrying`; if its connection drops, it logs `PG cancel listener connection lost; reconnecting` and listens again, and cancels committed while it was down do not wake their handlers. In both cases admin cancels fall back to heartbeat / deadline rescue for detection (i.e. the cancel does take effect on the next completion-time `run_lease` check, but the handler doesn't get the early wake-up). Symptoms: `awa job cancel` returns success and the database shows the job as `cancelled`, but a worker reports completing the cancelled `run_lease` long after the cancel was issued; the completion is rejected by `StaleCompleteRejected` so no harm done, just wasted work.

To diagnose:

- Search the worker logs for `Failed to start the admin cancel listener`. The runtime is in fallback mode until `Admin cancel listener started after retrying` follows it.
- Search for `PG cancel listener error; will retry` — the listener saw a transient error and is sleeping 1s before reconnecting; not a steady-state failure unless it spams the log.
- Confirm `pg_listener` works from outside the runtime: `psql -c "LISTEN \"awa:cancel\";"` and watch a separate session fire `SELECT pg_notify('awa:cancel', '{}');`.

To recover:

- The listener retries on its own; a restart is not needed once the database accepts its connection.
- If the failure is steady (e.g. a Postgres pool sized so all connections are saturated by claim/complete traffic and `LISTEN` can't acquire one), increase the pool max or dedicate a connection to listening.

In all cases the cancel itself is durable — only the early wake-up is lost. Long-running handlers that don't poll `ctx.is_cancelled()` between heartbeats won't notice the cancel until they finish or heartbeat-rescue fires.

## Claiming Slows While Handlers Are Idle

### What It Usually Means

Durable completion, or lifecycle hooks, are behind the handlers. A runtime lets only a bounded number of finished attempts wait for their completion to commit (see [completion settings](../configuration/index.md#hot-queue-claim-control)). Once that allowance is used up, finished handlers keep their worker slots, `awa_job_in_flight` sits at `max_workers` while handler CPU is idle, and the runtime claims only as fast as completions commit. Worker memory stays flat. 0.6 releases before 0.6.15 kept claiming instead, and their memory grew with every finished attempt until the process was killed.

### What To Check

- `awa_completion_flush_duration_seconds`: long flushes point at the database, usually lock waits on the completion or terminal tables. Look for long transactions and lock waits on the queue-storage schema, as in [Inspect Long Transactions](#inspect-long-transactions).
- `awa_completion_deadlock_retry_total`: a steady rate means completions are re-running after deadlocks.
- Lifecycle hooks (`on_event`, `on_event_kind`): a hook that waits on a slow service or on the same database holds its attempt's slot until it returns. Move slow work into a job or a follow-up.

### Fixes

Clear the lock contention or long transaction; claiming recovers as soon as completions commit again. Raising `max_workers` does not help while completion is the bottleneck. For jobs with large payloads, lowering `AWA_COMPLETION_BATCH_SIZE` reduces how much memory waiting attempts can hold.

### A Completion Waits On An Application's Transaction

A transaction that changes a running attempt, such as `admin::cancel_tx` run inside an application's own transaction, holds that attempt's completion lock until it commits or rolls back. If the attempt's handler returns meanwhile, its completion cannot proceed until then. Once the attempt has waited a second, the worker logs `Another transaction holds this attempt's completion lock; still retrying` with the attempt's `job_id` and `waited_ms`.

In queue storage with receipts on (the default), a successful attempt in that state is left out of its completion batch and retried with backoff, without holding a pool connection, so completions of other jobs carry on. It keeps its finalizer slot and its heartbeat while it retries; its worker slot was released when the attempt was handed to the finalizer. When the transaction commits, the retry sees the committed change: a cancelled attempt's completion is ignored as stale. If the lock is still held after two minutes of finalization budget (time spent waiting for an accepted completion to be acknowledged does not count), the worker gives up, logs `Failed to complete job`, stops heartbeating the attempt, and leaves it to stale-heartbeat rescue.

Releases before 0.6.17, and 0.7.0-alpha.1, waited on the lock inside the batch instead. Every completion the runtime sent through its completion batcher then waited behind that one transaction, and once the in-flight completion allowance filled, the runtime stopped claiming in every queue.

Not every completion is covered:

- Attempts that end in a retry, snooze, cancel, failure or callback wait, and successful attempts of a kind with follow-up enqueues or whose handler staged follow-ups, finalize one job at a time. They still wait on the lock while holding a pool connection, a finalizer slot and their heartbeat, but no other attempt waits with them.
- With receipts off (`lease_claim_receipts = false`, only possible on a non-default queue-storage schema), a successful attempt's batch still waits on the lock, and the rest of the batch waits with it.

Keep transactions that touch running jobs short, and commit or roll back before doing slow work in them.

## Rescue Fails With `idx_awa_jobs_unique`

Symptom: maintenance repeats, every tick (canonical engine — the queue-storage
engine wedges identically but logs `error: unique conflict` instead):

```text
Failed to rescue stale heartbeat jobs, error: ... duplicate key value violates unique constraint "idx_awa_jobs_unique"
Failed to rescue deadline-expired jobs, error: ... duplicate key value violates unique constraint "idx_awa_jobs_unique"
```

Cause: a unique job whose `unique_states` mask excludes `running` was running without a claim, a newer duplicate took the key, and the old attempt then tried to enter a claiming state. Rescue reports this as `rescued as duplicate`; from 0.7.0, an attempt that was the job's last is recorded as failed instead. During a storage transition, snooze/retry migration reports the same race as `rescheduled as duplicate`. A worker finalizing its own snooze, `RetryAfter` or retryable failure reports it as `snoozed as duplicate` or `retried as duplicate` ([#807](https://github.com/hardbyte/awa/issues/807)); before that fix the worker logged `Failed to complete job` with `unique conflict` and the attempt stayed running until rescue. In every fixed path the old attempt becomes cancelled terminal evidence, never executable work, and the newer claim holder wins. On queue storage, an attempt that finishes (completed, failed, moved to the DLQ or cancelled) keeps that outcome instead, and the newer job keeps the key; before 0.6.22 and 0.7.0 it stayed running until rescue recorded it as `rescued as duplicate` ([#809](https://github.com/hardbyte/awa/issues/809)). The deprecated canonical engine still behaves the old way. Since 0.6.1 rescue no longer aborts on the conflict: the canonical engine retries row at a time, and queue storage cancels the conflicted attempt in the same pass that rescues the others; the transition-time reschedule behavior is fixed by [#456](https://github.com/hardbyte/awa/issues/456). On affected older builds the whole rescue batch can abort every tick, or a migrated successor can lose its claim — upgrade rather than deleting a live claim by hand:

```sql
SELECT j.id AS stuck_job, j.kind, j.queue, j.unique_key,
       c.job_id AS claim_holder, h.state AS holder_state
FROM awa.jobs_hot j
JOIN awa.job_unique_claims c ON c.unique_key = j.unique_key AND c.job_id <> j.id
LEFT JOIN awa.jobs h ON h.id = c.job_id
WHERE j.state = 'running';
```

Cancel the `stuck_job` (cancelled is outside the default mask, so the transition succeeds). Delete a claim row only after proving its recorded holder no longer exists; deleting a live holder's claim admits a duplicate.

A claim meets it when a mask names `running` but leaves out `available`: identical jobs wait together, and only one can take the key. Before 0.6.22 and 0.7.0, queue storage then failed every claim of that queue (`Failed to claim queue storage jobs` with `unique conflict`), so none of its jobs ran. Name `available` in any mask that names `running`, and cancel the waiting duplicates to free a stuck queue. From 0.6.22 and 0.7.0 the job that loses the key is cancelled with `claimed as duplicate` and the rest are claimed ([#1019](https://github.com/hardbyte/awa/issues/1019)).

Promotion meets the same race when a scheduled or retryable job's mask leaves out the state it waits in: it holds no claim, a newer job takes the key, and the job then falls due. Up to 0.6.18 promotion failed on it every tick (`Failed to promote scheduled jobs` or `Failed to promote retryable jobs`, with `idx_awa_jobs_unique` or `unique conflict`), and the other due jobs in its batch (canonical storage) or in its lane and the lanes after it (queue storage) stayed scheduled. From 0.6.19 and 0.7.0 promotion cancels the job with `promoted as duplicate` and promotes the rest in the same pass. On an older build, find the due jobs whose mask claims `available` but not the state they wait in, while another job holds their key:

```sql
SELECT j.id AS stuck_job, j.kind, j.queue, j.state, j.unique_states,
       c.job_id AS claim_holder
FROM awa.jobs j
JOIN awa.job_unique_claims c ON c.unique_key = j.unique_key AND c.job_id <> j.id
WHERE j.state IN ('scheduled', 'retryable')
  AND j.run_at <= now()
  AND awa.job_state_in_bitmask(j.unique_states, 'available')
  AND NOT awa.job_state_in_bitmask(j.unique_states, j.state);
```

Cancel a `stuck_job` whose mask leaves out `cancelled`. When the mask claims `cancelled`, the cancellation conflicts the same way; upgrade instead and let promotion cancel it.

Prevention: choose `unique_states` masks that are *closed under runtime transitions* — retry/rescue move `running -> retryable`, snooze moves `running -> scheduled`, and promotion moves `retryable -> available` or `scheduled -> available`. A mask a transition can enter from outside (for example `{scheduled, available, retryable}` without `running`) intentionally permits a newer enqueue during execution, so the superseded old attempt can end in a fallback cancellation. `{}` (no dedup) and the full non-terminal set `{scheduled, available, running, retryable}` avoid that race; pair the full mask with a short `by_period` bucket if you need "a change during a run still gets a fresh run" semantics.

## Unique Insert Refused but No Job Holds the Key

Symptom: an insert fails with a unique conflict, and no job with that key exists.

Before 0.6.21 and 0.7.0-alpha.2, queue prune left the claim of each unique job it removed ([#577](https://github.com/hardbyte/awa/issues/577)). Once the maintenance leader runs one of those releases or later, it deletes those claims in the background. To see how many there are, or to delete them now:

```bash
awa storage release-unique-claims --dry-run
awa storage release-unique-claims
```

It is safe on a live fleet. If an older worker is still the maintenance leader, it goes on leaving claims behind, so finish the rollout first.

A row in `awa.job_unique_claims` with a negative `job_id` is not a leak. It holds a key inserted with `unique_for_period` until that epoch second.

## Producer Enqueue Is Slower Than Expected

### What It Usually Means

Producers are enqueuing well below the rate the application offers, batches are taking longer than expected, or the consumer fleet is permanently undersaturated despite plenty of producer concurrency.

### Reading The Producer Histograms

The direct queue-storage COPY path (`QueueStorage::enqueue_params_copy` in Rust, `Client.enqueue_many_copy` in Python) records two histograms per batch:

| Metric                   | What it measures              |
| ------------------------ | ----------------------------- |
| `awa.enqueue.batch_size` | Rows per COPY call            |
| `awa.enqueue.duration`   | Wall-clock time per COPY call |

Reading them together separates the two usual failure modes:

- **Batches are tiny.** `batch_size` p50 sits at a handful of rows when the upstream flow is bursty or chunked too aggressively. Throughput is bounded by the per-batch round-trip cost, not the COPY itself. Increase chunk size or batch the upstream side.
- **Batches are slow.** `batch_size` p50 is reasonable (say ≥100) but `duration` p99 is high. The COPY itself is contended on the DB side; see the diagnoses below.

### Diagnoses

**1. Producer is going through the compatibility insert path.**

Before migration v055, `insert_many_copy_from_pool` / `client.insert_many_copy` routes every row through `awa.insert_job_compat()` once per row, and a batch with unique jobs adds a savepoint round trip per row. On any database with non-trivial per-statement latency (auth-proxy hop, managed Postgres, network) the per-row cost dominates — measured at ~100–150 ms per row through an auth proxy, which caps a single producer at ~7 rows/sec regardless of batch or chunk size. Run `awa migrate` to install `awa.insert_jobs_compat_batch`; COPY then inserts the batch in one function call. From 0.7, Rust `insert_many` uses the function too and requires it.

Switch the producer to the direct queue-storage COPY entry point:

- Rust: `QueueStorage::enqueue_params_copy(pool, &jobs)`
- Python: `client.enqueue_many_copy(jobs)`

See [Producer path choice](../configuration/index.md#producer-path-choice).

**2. `enqueue_shards` is `1` for the contended queue.**

The default `enqueue_shards = 1` means every producer contends on a single enqueue-head row per `(queue, priority)`. Multi-producer enqueue serialises through that row. Check the live value:

```sql
SELECT queue, enqueue_shards FROM awa.queue_meta WHERE queue = '<queue>';
```

If no row is returned the queue is running with the default `1`. Raise it explicitly (a 16-producer same-queue reference sweep measured 1.0× → 1.60× → 2.75× → 3.69× at `S = 1/2/4/8`):

```sql
INSERT INTO awa.queue_meta (queue, enqueue_shards)
VALUES ('<queue>', 4)
ON CONFLICT (queue)
DO UPDATE SET enqueue_shards = EXCLUDED.enqueue_shards;
```

Use an upsert: first-enqueue may create lane rows before any operator inserts a `queue_meta` row, so a plain `UPDATE` quietly affects zero rows. Raising `enqueue_shards` is a semantic switch from strict to partitioned FIFO; see [ADR-025](../adr/025-sharded-enqueue-heads/index.md).

**3. Producers wait on one queue's enqueue lane.**

Many connections wait with `wait_event = 'advisory'` while the database is otherwise idle, batch inserts take seconds although the work per batch is milliseconds, and promotion into the same queue runs late while producers saturate it.

On queue storage every enqueue holds a transaction-scoped advisory lock on its `(queue, priority, shard)` lane until it commits, so concurrent producers for one lane run one at a time; a lane's ceiling is a batch's rows divided by the time the lock is held. Per-row COPY, and `insert_many` before 0.7, take the lock at the batch's first ready row and hold it while the rest of the batch is processed. From migration v055, `insert_many_copy`, `insert_many` (from 0.7) and `insert_many_skip_unique_conflicts` prepare the whole batch (job ids, unique claims, payloads) before they take any lane lock, and take each lane's lock when they write that lane; it is still held until the transaction ends.

- Run `awa migrate` and move hot producers to `insert_many_copy` or `insert_many_skip_unique_conflicts`.
- When `insert_many` fails on a unique conflict, retry with `insert_many_skip_unique_conflicts` rather than inserting the batch again row by row: each single-row insert queues for the lane separately.
- Keep producer transactions short after the enqueue: the lane stays locked until commit.
- Raise `enqueue_shards` (above) for a queue whose producers still saturate one lane.

**4. WAL or commit pressure on the database.**

If batch size and shard count both look healthy, sample `pg_stat_activity` for `LWLock:WALWrite` / `LWLock:WALSync` waits and confirm the database is sized for the offered rate. The per-vCPU sustained-completion and burst-enqueue numbers in [Managed Postgres sizing](../deploying-on-managed-postgres/index.md#pick-a-vcpu-size) are useful reference points.

## Leader Election Delays

### Expected Behavior

Only one instance runs maintenance tasks at a time. Non-leaders retry every `10s` by default.

That means failover is not instant by default. A short delay after a pod restart or network blip is normal.

### What To Check

From the runtime snapshot table or your app health endpoint, confirm:

- at least one live instance exists
- in steady state, one live instance reports `leader = true`
- the leader also reports `maintenance_alive = true`

During failover there may be a brief window with no leader before the next election retry succeeds.

If no leader appears:

- verify Postgres connectivity from worker pods
- confirm the worker process actually called `start()`
- make sure the pool is not exhausted

If the log shows `Maintenance can't get a connection from this runtime's pool; handing leadership to another runtime`, that runtime's pool had no free connection for 10 seconds. Look for what holds them: handlers that query the database, producers sharing the pool, or a server that is out of connections. Enlarge the pool, or start the runtime with `maintenance_leader(false)`.

### No Runtime May Lead

A runtime started with `maintenance_leader(false)` (Python `maintenance_leader=False`) never takes leadership. If every live runtime is started that way, leadership stays vacant: jobs that are already available still run, but scheduled and retryable jobs stop being promoted, abandoned attempts are not rescued, and queue storage stops rotating. An alert on a missing maintenance leader fires and does not clear on its own.

Signs:

- an opted-out runtime logs `no live runtime that may lead is visible`
- `awa.maintenance.leader_eligible_runtimes` is `0` on an opted-out runtime
- `awa control status` shows `"leader_eligible_runtimes": 0`, and each runtime shows `"maintenance_leader": false`
- the admin UI marks every runtime "Never leads"

Start or scale up a deployment that may lead (the default), and leadership is taken within one `leader_election_interval`. If leadership instead keeps moving between deployments, or lands on one you would rather keep it off, opt those deployments out and keep at least two runtimes that may lead, so a restart of one does not leave leadership vacant.

`awa control status` and the admin UI show opted-out runtimes only when the runtime role can write `awa.runtime_maintenance_eligibility` and the reader can read it. Otherwise every runtime reads as eligible. See [maintenance leader election](../configuration/index.md#leader-election).

### Tuning

If you want faster leader failover:

- Rust: lower `ClientBuilder::leader_election_interval(...)`
- Python: lower `leader_election_interval_ms=...` in `client.start(...)`

Use lower values carefully. Faster checks mean more advisory-lock traffic.

### A Maintenance Statement Waits On A Lock

The leader runs promotion and the three rescues (stale heartbeat, deadline, callback timeout) in one loop, ring rotation and prune in a second, and its other maintenance in a third: cleanup, cron sync, metadata, batch operations and terminal-count rollup. A statement in the third loop that waits on a lock, such as the cron sync upserting a schedule row another session holds, delays only that loop. Promotion, rescue and the rings keep running, and schedules already stored keep firing, because the cron evaluator runs on its own task.

Everything else in the third loop does wait, so while that statement waits, cleanup does not run. Shutdown also waits for it to finish.

A leader whose scheduled jobs are not promoted is therefore not blocked by its own cleanup or cron sync. Look instead at promotion's own lane locks (`awa.maintenance.promote.lane_contention`), at pool exhaustion, and at a long rescue pass. To find a stuck maintenance statement, list the sessions waiting on locks, and pick out the leader's by `application_name` or by its pid in `pg_locks`:

```sql
SELECT pid, application_name, wait_event_type, wait_event,
       now() - query_start AS waiting, left(query, 120)
FROM pg_stat_activity
WHERE wait_event_type = 'Lock' AND datname = current_database()
ORDER BY query_start;
```

0.6.16 and earlier, and 0.7 alpha builds, ran every branch in one loop, so there a single waiting statement stopped promotion, rescue and cron until its lock was released. See [ADR-051](../adr/051-maintenance-recovery-loop/index.md).

## Heartbeat Timeouts

### Defaults

Current runtime defaults:

- heartbeat interval: `30s`
- stale-heartbeat rescue tick: `30s`
- stale-heartbeat cutoff: about `90s`
- deadline duration: `5m`

### Common Causes

- the worker process crashed or was OOM-killed
- Postgres became unreachable
- the pod was terminated before graceful shutdown finished
- the pool was undersized and the runtime could not get connections reliably

For Python workers specifically, the heartbeat loop runs on the Rust runtime rather than the Python event loop. If heartbeats still stop, suspect process health or database connectivity first.

### Fixes

- increase container `terminationGracePeriodSeconds`
- make sure your app calls `shutdown(...)` on SIGTERM
- increase `deadline_duration` for legitimately long jobs
- increase pool size if the runtime is starved for DB connections

If long-running jobs are expected, remember:

- heartbeats keep the job alive
- they do not override `deadline_duration`

If a job really needs `20m`, set a longer deadline for that queue.

## Claim Ring Stops Rotating After A Runtime Is Killed

Symptoms on queue storage, usually after a high-throughput runtime was OOM-killed or lost without a graceful shutdown:

- `awa.maintenance.rotate.attempts` for the claim ring reports `skipped_busy` with blocker `claim.rows`, and `awa.ring.generation` for the claim ring stops advancing
- queue prune skips the slot those claims reference with reason `queue.unclosed_claim_refs`, and the queue ring stops wrapping too
- the current claim slot keeps growing
- jobs the dead runtime held wait well past `heartbeat_staleness` before they run again

The dead runtime's claims stay open until rescue closes them, and the ring cannot rotate back into a slot that still holds open claims. Rescue drains such a backlog in passes of 500-attempt batches ([Draining a backlog of abandoned claims](../configuration/index.md#rescue-backlog)). To see where it is:

- `awa.maintenance.rescue.oldest_attempt_age` by `awa.rescue.kind` shows how old the attempts rescue is closing are. It should fall towards `heartbeat_staleness` (or the queue's deadline) as the backlog drains.
- `awa.maintenance.rescue.pass_size` by `awa.rescue.pass_end` shows why passes stop. `time_budget` or `row_limit` means a drain is running at its configured rate. `owners_unconfirmed` means stale-heartbeat rescue is waiting for evidence that the claims' runtime is gone and is taking one batch per ordinary rescue interval.

If stale-heartbeat passes stay at `owners_unconfirmed`, look at the runtime snapshots:

```sql
SELECT instance_id, hostname, last_seen_at, snapshot_interval_ms, heartbeat_alive
FROM awa.runtime_instances
ORDER BY last_seen_at DESC;
```

A snapshot that is no longer fresh but is younger than `heartbeat_staleness` holds acceleration back, as does a fresh snapshot with `heartbeat_alive = false`. The unconfirmed phase requires `3 × max(runtime_snapshot_interval, 1s) < heartbeat_staleness` for every runtime; otherwise a stalled live runtime can pass directly from fresh to gone ([owner-evidence limits](../configuration/index.md#rescue-backlog)). The drain also needs `heartbeat_rescue_interval` below half of `heartbeat_staleness`. With the defaults, acceleration usually starts about 3–3.5 minutes after the last runtime snapshot, and a leadership change restarts the evidence window. Deadline rescue is not held back this way, so queues with a `deadline_duration` drain through it regardless.

To drain faster, raise `rescue_pass_budget` (at most half the rescue interval, so 15 s by default) and `rescue_pass_max_rows`, keeping in mind that a pass holds the maintenance leader for its budget and can exceed `rescue_pass_max_rows` by one final batch of closures and retry rows. The [measured rates](../configuration/index.md#rescue-backlog) show what to expect. Retry due times can cluster; this cap does not bound promotion throughput.

## Queue Ring Stops Wrapping Behind An Unclaimed Lane

Symptoms on queue storage, while claims, completions and the other queues stay healthy:

- `awa.maintenance.prune.attempts` for the queue ring reports `skipped_active` with reason `queue.pending_ready`, and once rotation reaches the same slot `awa.maintenance.rotate.attempts` reports `skipped_busy` with blocker `queue.ready_rows`
- `awa.ring.generation` for the queue ring stops advancing
- the current slot's `ready_entries_*`, `done_entries_*`, `ready_segments_*` and `ready_claim_attempt_batches_*` partitions grow at the cluster's enqueue rate, for every queue
- since 0.6.18, `awa.maintenance.prune.pinned_ready_age` reports the lane responsible, and the maintenance leader logs `Queue ring prune is pinned by unclaimed ready rows` with its `queue`, `priority`, `enqueue_shard` and `oldest_ready_age_secs`; since 0.6.21 the warning also carries `cause`, why that oldest lane is not being claimed (below)

Queue prune truncates the oldest sealed slot only once every lane's ready rows in it are behind that lane's claim cursor, and rotation cannot reuse a slot until prune has truncated it. A lane that nobody claims therefore holds the oldest slot, and with it storage reclamation for the whole ring, until it is claimed. The usual causes are:

- a paused queue with ready rows
- a queue no running worker serves, such as a deployment scaled to zero, or one rate-limited far below its arrival rate
- a lower priority under strict priority (`priority_aging_interval` of zero) while a higher priority of the same queue stays backlogged

The warning's `cause` field says which:

| `cause` | Meaning |
| --- | --- |
| `paused` | the lane's queue is paused (`awa.queue_meta.paused`) |
| `no_runtime` | the queue is not paused, but no live runtime on queue storage lists it among the queues it serves; a runtime still on canonical storage, or only draining it during a cutover, does not count |
| `advancing` | a runtime serves the queue and the lane's claim cursor moved between two reads of the same slot: it is being claimed, more slowly than rows arrive or the ring rotates |
| `starved` | a runtime serves the queue and the cursor did not move between two reads at least five seconds apart: a higher priority is taking every claim, or the queue is rate limited or out of workers, where nothing is claimed from any lane |
| `unknown` | there are not yet two such reads of the lane in this slot, or the cause could not be read |

The warning is logged when a lane first pins the ring and every five minutes after, so the first warning for a lane has no earlier read to compare with: it says `paused`, `no_runtime` or `unknown`, and `advancing` or `starved` appear on the repeats.

Since 0.6.21 and 0.7.0, a `starved` lane above priority 1 is claimed without operator action unless the queue has `ring_pin_aging_escalation` off or a runtime before 0.6.21 serves it. Once a runtime reads the lane as `starved` on two consecutive reads, about 10 to 20 seconds after the pin is first seen, the queue claims with an aging interval of the time since the lane's last write in the slot over its priority minus one (at least one second, and raised so the oldest pending segment of the queue stays within the claim's priority arithmetic; a claim that overflows on an older row is made again with the configured interval), until the lane no longer pins the slot. For a queue that is rate limited or out of workers, `starved` as well, escalation serves the queue oldest-first across priorities as capacity frees. See [escalation while a lane pins the queue ring](../configuration/index.md#escalation-while-a-lane-pins-the-queue-ring) for the details and cost. `awa.dispatch.ring_pin_escalated_claims` shows when it is active. A lane that is `advancing` is not escalated, and escalation does not help when a higher lane's head is older than the starved one's, or when the queue is paused, unserved, rate limited or out of workers.

If [parked slots](../parked-slots-and-claim-routing/index.md#parked-slots) are enabled (0.7; on in new databases), the leader contains this by itself: once the ring is full and the lane's claim cursor has stood still for a minute, it moves the lane's unclaimed rows out of the ring and logs `Parked unclaimed ready rows`. The warning can still appear for the time that takes. Check with `SELECT enabled FROM awa.ring_parking_state`; the table is absent until parking is first enabled.

A claim on the lane releases the slot:

- on a queue with strict priority, set a non-zero `priority_aging_interval`; the waiting lower-priority rows then age ahead of newer higher-priority work and are claimed. Since 0.6.21, escalation does this for a starved pinning lane on its own
- resume a paused queue
- start workers for the queue, or raise its rate limit

Since 0.6.18, so does making the stuck jobs unclaimable, in any order and through any command: move them to another queue (`move_queue`), change their priority (`set_priority`), or cancel them (`cancel`, `cancel_tx`, `bulk_cancel`, `drain_queue`). Those tombstone the old ready rows without always moving the lane's claim cursor past them. When the leader reads the lanes pinning the slot, after a prune that skips it and at least every 15 seconds while prune backs off, it moves the claim cursor of each pinning lane whose first pending row is tombstoned or already claimed over those rows, up to the lane's first row that can still be claimed. Once the lane no longer pins the slot, the leader logs `Queue ring prune is no longer pinned by this lane` with the lane's `queue`, `priority`, `enqueue_shard` and the cursor's `from_lane_seq` and `to_lane_seq`, and queue prune retries on the next queue rotation tick. Each read steps the pinning lanes over 1,000 positions at a time, one short transaction each. The lanes take those steps in turn, so a long run of cancelled rows in one lane does not hold back the others: each gets one step per read, unless that round takes more than two seconds, and no further one starts after 400 ms, or half the queue rotation interval if that is shorter. The step in flight finishes, so a read can overrun. A read that used all of that and moved a cursor is followed by another on the next queue rotation tick, not 15 seconds later. Reads run only on rotation ticks, so the advance gets about that budget per rotation interval: about 400 ms of every second at a 1 s interval, and 400 ms per minute at a 60 s interval. A long run of moved or cancelled rows takes a few reads in a row, and at a long rotation interval it takes correspondingly longer. The default ring cadence decides when a slot seals, not how often the leader ticks, so once a slot is sealed the advance runs at this pace under it too; the 1 s figures assume a 1 s `queue_rotate_interval`, as the tests using `RingRotationCadence::EAGER` do. A lane with a live first row is left to its claimers. `awa.maintenance.prune.claim_cursor_advances` counts the advances by lane, with `awa_ring_outcome` `advanced`, or `failed` for a lane the leader could not advance; it then logs `Failed to advance the claim cursor of a lane pinning the queue ring` at warn, at most every 5 minutes, and moves on to the other lanes. Before 0.6.18, only cancelling in lane order released the slot: `drain_queue`, one `bulk_cancel` of all the lane's waiting jobs, or `cancel` one job at a time in enqueue order.

The advance runs in short transactions that never wait for a lane a claim, cancel or move is using, or for a table prune holds; such a lane is retried on the next read. The query before them that finds lanes with a spent first row can wait up to 100 ms for a table prune holds, and then leaves every lane to the next read. Each transaction takes `ACCESS SHARE` on every partition of the ready, segment, tombstone and claim-attempt tables: four locks per queue slot plus the parents, about 70 on the default 16-slot ring, plus their indexes. Without lease-claim receipts it also locks every partition of `leases` and `done_entries`. Those come out of the shared lock table that `max_locks_per_transaction` sizes, as a claim's do; the default leaves room for them.

`awa.maintenance.prune.pinned_ready_age` is a gauge of the age of each pinning lane's first pending row, by `awa_job_queue`, `awa_job_priority` and `awa_queue_enqueue_shard`. The leader updates it when queue prune runs and, while a lane pins the slot, at least every 15 seconds or queue rotation tick, whichever is longer, even while prune backs off; it sets a lane to `0` once it stops pinning the slot or the runtime loses leadership. A short-lived value is normal while a backlog drains through a full ring. Alert when a lane stays old:

```yaml
- alert: AwaQueueRingPinnedByLane
  expr: max by (awa_job_queue, awa_job_priority) (awa_maintenance_prune_pinned_ready_age_seconds) > 3600
  for: 15m
  annotations:
    summary: "Queue {{ $labels.awa_job_queue }} priority {{ $labels.awa_job_priority }} keeps the queue ring from being reclaimed"
```

Pick the threshold above the longest time a healthy lane's oldest row waits to be claimed. To list the lanes from Rust, `QueueStorage::queue_ring_pin` returns the oldest sealed slot and each pinning lane with its first pending row's `lane_seq`, `run_at` and age.

The ring is shared by every queue in the database. To keep queues that are expected to sit paused, unserved or starved from holding back reclamation for the rest, serve them from a separate database; see [storage isolation](../deployment/index.md#storage-isolation). A separate queue-storage schema in the same database is not a boundary, since a database has one active queue-storage schema.

## Ring Stops Wrapping Behind A Long-Running Attempt

Symptoms on queue storage, while claims, completions and the other queues stay healthy:

- `awa.maintenance.prune.attempts` for the queue ring reports `skipped_active` with reason `queue.active_leases` or `queue.unclosed_claim_refs`, and for the claim ring with reason `claim.open`
- `awa.ring.generation` for those rings stops advancing, and the current slot's partitions grow at the cluster's write rate, for every queue
- `awa.maintenance.prune.pinned_ready_age` stays at zero, because no lane is waiting to be claimed

A running attempt needs its row in `ready_entries` for its arguments and its claim row for its identity, so prune keeps the queue slot the job was enqueued into and the claim slot it was claimed into until the attempt ends. An attempt that has a lease row (after a callback registration, for example) holds its lease slot too. A job in `waiting_external` is still in its attempt: it holds the same slots for as long as it waits.

Rings are shared by every queue, so one attempt that outlives a trip round the ring stops reclamation for all of them. With the default slots and `ring_rotation_cadence` that trip takes about 80 seconds for the queue ring and 40 for the claim ring when every slot holds at least 256 rows, and up to 16 and 8 minutes under a trickle of writes. A steady stream of such attempts doesn't stop the ring for good. It stretches it: retained storage settles near the write rate of every queue times the longest attempt.

To find the attempts, oldest first:

```sql
SELECT id, kind, queue, state, attempted_at
FROM awa.jobs
WHERE state IN ('running', 'waiting_external')
ORDER BY attempted_at
LIMIT 20;
```

If [parked slots](../parked-slots-and-claim-routing/index.md#parked-slots) are enabled (0.7; on in new databases), the leader contains this by itself: once a ring is full it moves every attempt older than a minute out of the rings, without interrupting it, and logs `Parked long-running attempts`. `awa.maintenance.prune.parked_attempts` counts them.

Without parked slots, the slots are released when the attempt completes, fails, is cancelled (`awa job cancel <id>`) or is rescued by its deadline. To avoid the stall:

- serve queues with long attempts from [their own database](../deployment/index.md#storage-isolation)
- split long work into a chain of shorter jobs, or have the callback receiver enqueue the next job instead of parking this one
- on a [custom queue-storage schema](../queue-storage-substrate/index.md#default-and-custom-schemas), choose a larger `queue_slot_count` and `claim_slot_count` when creating it, which lengthens the trip round each ring; the default schema has fixed slot counts
- snooze a job that is only waiting for time to pass: a snoozed job is in the deferred backlog and holds no slot

## Ring Prune Stays Blocked Under Claim Load

Symptoms on queue storage under sustained claim traffic from several runtimes ([#721](https://github.com/hardbyte/awa/issues/721)):

- `awa.maintenance.prune.attempts` for the queue ring, the claim ring or both keeps rising with outcome `blocked` (reason `none`), and `pruned` stops advancing; prune retries every tick, since a `blocked` outcome does not back it off
- `awa.maintenance.rotate.attempts` for the same ring reports `skipped_busy`, usually with several blockers at once (`queue.ready_rows`, `queue.ready_segments`, `queue.done_rows` and the other slot tables, or `claim.rows`, `claim.closure_rows` and `claim.closure_batch_rows`)
- `awa.ring.generation` for that ring stops advancing
- the current slot's `ready_entries_*` and `ready_segments_*` partitions keep growing, and `awa.dispatch.claim_duration` rises as they grow

No jobs are lost: a blocked prune rolls back and changes nothing. The cost is storage that is not reclaimed and claim latency that grows with the current slot.

Claims hold `AccessShareLock` on the ring partitions they read, which can include the slot prune wants to truncate. When claims from several runtimes overlap continuously, prune's lock request never finds the slot free within its wait, the ring cannot rotate into the unpruned slot, the current slot grows, and slower claims overlap more. The loop sustains itself without any other blocker.

A deployment with 14 runtimes serving about 13 queues on 0.6.16 kept its queue ring on one slot for about two days this way, with that slot's ready partition at about 55M rows (64 GB). Sampling `pg_locks` on the next slot's partitions every 25 ms never found them free: each sample showed four to six `AccessShareLock` holders, all short transactions running the claim function, including claims for a queue with no backlog.

Queue prune checks for live work before locking, then freezes writes to the sealed slot while readers continue. It checks receipt closures and computes terminal counts during that freeze. By default, queue prune waits up to 310 ms per exclusive request and claim prune up to 320 ms. Readers can restart together after a timeout. Queue prune leaves gaps of 310 and 450 ms before the last two requests. Varying the gaps helps when readers keep renewing at the same point in the retry cycle. Writers on that sealed slot can wait through the entire sequence. A busy child after `ready_segments` fails immediately with `NOWAIT`. During the upgrade, prune asks again for about 40 ms, then releases the exclusive locks and retries from the segment within the same budget. A periodic reader such as heartbeat or rescue can overlap every rotation tick. Compare the timing of lock samples with the maintenance intervals. A single failed lock request in the PostgreSQL log can be followed by a successful prune in the same tick.

### Confirm It

Tell it apart from the other ring stalls by the prune outcome:

| Fault | `awa.maintenance.prune.attempts` |
| --- | --- |
| Claims starve prune (this section) | `blocked`, reason `none` |
| [Unclaimed lane pins the slot](#queue-ring-stops-wrapping-behind-an-unclaimed-lane) | `skipped_active`, reason `queue.pending_ready` |
| [Abandoned claims after a killed runtime](#claim-ring-stops-rotating-after-a-runtime-is-killed) | `skipped_active`, reason `queue.unclosed_claim_refs` or `claim.open` |

Do not use `awa.maintenance.prune.pinned_ready_age` to rule this fault in or out. The leader updates the gauge only after a `skipped_active` prune and leaves it unchanged when prune is `blocked`, so during this fault it can keep showing a lane's age from an earlier pin, or `0`.

```promql
sum by (awa_ring, awa_ring_outcome) (increase(awa_maintenance_prune_attempts_total[15m]))
```

To see what holds the slots prune wants, list the locks on the oldest sealed slot of the queue ring and of the claim ring; the query picks each slot the way prune does, from the ring cursor that `ring_cursor` resolves for either cursor authority. Replace `<schema>` with the active `schema_name` from [Find the active queue-storage schema](#find-the-active-queue-storage-schema), and run it as a role that may execute `<schema>.ring_cursor`, such as the migration role, and that can see other roles' sessions (a superuser, or a member of `pg_read_all_stats`): without that, `pg_stat_activity` hides the query, `xact_start` and age of the runtime role's sessions, and the second query below leaves them out. The query reads catalog and lock views, the ring state rows and the rotation ledger only, and takes no lock on the partitions; run it several times, since one sample can miss a short claim. Look at the rows for the ring whose prune reports `blocked`.

```sql
WITH cursors AS (
    SELECT 'queue' AS ring, c.slot, c.generation, s.slot_count
    FROM <schema>.ring_cursor('queue') AS c, <schema>.queue_ring_state AS s
    WHERE s.singleton
    UNION ALL
    SELECT 'claim', c.slot, c.generation, s.slot_count
    FROM <schema>.ring_cursor('claim') AS c, <schema>.claim_ring_state AS s
    WHERE s.singleton
), oldest AS (
    SELECT ring,
           ((slot - (LEAST(generation + 1, slot_count) - 1)) % slot_count + slot_count) % slot_count AS slot
    FROM cursors
    WHERE LEAST(generation + 1, slot_count) > 1
), targets AS (
    SELECT o.ring, p.prefix || o.slot AS relname
    FROM oldest o
    CROSS JOIN (VALUES
        ('queue', 'ready_entries_'), ('queue', 'ready_segments_'), ('queue', 'done_entries_'),
        ('queue', 'ready_claim_attempt_batches_'), ('queue', 'ready_tombstones_'),
        ('queue', 'receipt_completion_batches_'), ('queue', 'receipt_completion_tombstones_'),
        ('queue', 'queue_terminal_count_deltas_'),
        ('claim', 'lease_claims_'), ('claim', 'lease_claim_batches_'),
        ('claim', 'lease_claim_closures_'), ('claim', 'lease_claim_closure_batches_')
    ) AS p(ring, prefix)
    WHERE p.ring = o.ring
)
SELECT t.ring, c.relname, l.mode, l.granted, a.pid, a.application_name,
       now() - a.xact_start AS xact_age, left(a.query, 80) AS query
FROM targets t
JOIN pg_class c ON c.relname = t.relname
JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = '<schema>'
JOIN pg_locks l ON l.relation = c.oid
  AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
JOIN pg_stat_activity a ON a.pid = l.pid
ORDER BY t.ring, c.relname, l.granted, a.xact_start;
```

This fault shows as a few holders in every sample, each a different short transaction: on the queue ring, `AccessShareLock` from `claim_ready_runtime` or a `claim_ready_slot_<N>` function; on the claim ring, statements that search the claim tables without knowing the claim slot, such as callback registration and completion, an admin cancel or a rescue. A worker's heartbeats, completions, retries and failures lock only the claim slots of the attempts they name. A single long `xact_age`, or a reader that is not a claim, points instead to the slow readers described under [`prune_lock_timeout`](../configuration/index.md#what-the-knobs-mean).

Long readers of the queue-storage tables stall prune the same way, without any claim load. A query that scans `leases`, `lease_claims`, `lease_claim_closures`, `done_entries`, `ready_entries` or another ring table through its parent holds `ACCESS SHARE` on every partition of that table, sealed slots included, until its transaction ends, and prune cannot truncate the oldest slot until it finishes. Monitoring and dashboard queries are the usual source: a count over these tables can run for minutes with millions of jobs in the ring, and polls issued back to back keep prune `blocked` and the ring from rotating for as long as they run. Awa's own long reads, from the admin UI, API and CLI and from bulk operations, give way: after two blocked prunes in a row the leader makes new ones wait, and prunes once those in progress end. It cannot do this for your own SQL, including the queries of the Postgres-only Grafana dashboard. The query above covers only the queue and claim rings' prune targets; this one lists every transaction older than five seconds that holds a lock on any table in the queue-storage schema, for every ring:

```sql
SELECT a.pid, a.application_name, now() - a.xact_start AS xact_age,
       count(DISTINCT l.relation) AS relations, left(a.query, 80) AS query
FROM pg_locks l
JOIN pg_class c ON c.oid = l.relation
  AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
JOIN pg_namespace n ON n.oid = c.relnamespace AND n.nspname = '<schema>'
JOIN pg_stat_activity a ON a.pid = l.pid
WHERE a.xact_start < now() - interval '5 seconds'
GROUP BY a.pid, a.application_name, a.xact_start, a.query
ORDER BY xact_age DESC;
```

Run such readers against a replica or with a short `statement_timeout`, poll them less often, or use Awa's metrics instead. A reader that finished its query but left its transaction open (`state = 'idle in transaction'`) keeps its locks until the transaction ends, which `statement_timeout` does not do: end it, or set `idle_in_transaction_session_timeout` for the reporting role.

### Mitigations

Change one at a time and watch `pruned`, `awa.ring.generation` and `awa.dispatch.claim_duration`.

- **Reduce overlapping claims.** Serve each queue from fewer runtimes, especially queues that are usually idle, since every runtime that serves a queue claims on it. A dispatcher whose fallback poll finds no ready jobs does not claim, so idle queues add fewer claims than busy ones.
- **Check the [lock wait budget](../configuration/index.md#what-the-knobs-mean) before tuning it.** Raising the base from 10 ms to 50 ms makes early waits longer and leaves the longest waits at 310 ms for queue prune and 320 ms for claim prune. New claims can queue behind a waiting exclusive request. Check p99 before and after any change.
- **Stop long readers of the ring tables.** If either lock query shows a monitoring, dashboard or reporting query rather than claims, bound or move that query instead; see above.
- **Do not lengthen the rotation interval for this fault.** It does not help prune get its lock, and it makes each slot larger.
- **Split workloads across databases.** Claims lock only their own database's ring partitions, so moving some queues and their runtimes to a [separate database](../deployment/index.md#storage-isolation) leaves fewer overlapping claims on each ring, at the cost of a second installation to migrate and operate.

Once prune gets its lock, for example when claim traffic drops, the ring rotates again and the oversized slot is reclaimed when the ring reaches it.

## Dead Tuples Growing In Queue Storage

### What It Usually Means

If queue throughput starts to sag while lease tables keep accumulating dead tuples, the usual cause is not duplicate dispatch. The more common pattern is:

- workers are still claiming and completing jobs
- the maintenance leader is still rotating and pruning
- one or more long-lived transactions on the primary are holding an old snapshot open or touching older segments
- prune cannot truncate old lease or terminal segments aggressively enough because the MVCC horizon is pinned or a reader still holds a lockable view of the segment

This is the same general failure mode described in PlanetScale's "Keeping a Postgres queue healthy" post.

### Find The Active Queue-Storage Schema

```sql
SELECT
    backend,
    schema_name,
    updated_at
FROM awa.runtime_storage_backends;
```

### Inspect Table Churn

Replace `<schema>` with the active `schema_name` from the previous query.

```sql
SELECT
    relname,
    n_live_tup,
    n_dead_tup,
    vacuum_count,
    autovacuum_count,
    last_vacuum,
    last_autovacuum
FROM pg_stat_user_tables
WHERE schemaname = '<schema>'
  AND (
      relname = 'attempt_state'
      OR relname = 'deferred_jobs'
      OR relname = 'dlq_entries'
      OR relname LIKE 'ready_segments_%'
      OR relname LIKE 'ready_entries%'
      OR relname LIKE 'ready_tombstones%'
      OR relname LIKE 'done_entries%'
      OR relname LIKE 'queue_terminal_count_deltas%'
      OR relname LIKE 'leases%'
  )
ORDER BY n_dead_tup DESC, relname;
```

Interpretation:

- `ready_entries%`, `ready_tombstones%`, and `queue_terminal_count_deltas%` should usually stay at or near zero dead tuples
- `ready_segments_*` is compact control-plane metadata; live rows should track retained ready lane ranges, and queue prune truncates reclaimed slot children with the rest of the ready family
- `leases%` can rise within the current rotation window, but should fall again after prune
- `attempt_state` should roughly match live long-running attempts, not total queue depth, and should return close to zero after drain
- `autovacuum_count` staying flat for a long time can indicate vacuum is not keeping up on churn-heavy lease partitions
- persistent dead tuples across many `leases%` tables usually means prune is blocked or the maintenance leader is unhealthy

### Inspect Long Transactions

```sql
SELECT
    pid,
    usename,
    application_name,
    client_addr,
    state,
    now() - xact_start AS xact_age,
    wait_event_type,
    query
FROM pg_stat_activity
WHERE datname = current_database()
  AND xact_start IS NOT NULL
ORDER BY xact_start ASC;
```

Pay particular attention to:

- sessions with large `xact_age`
- sessions in `idle in transaction`
- read-only / reporting tools that keep a snapshot open for a long time

### Recovery Options

- terminate or fix the long-lived transaction that is pinning the horizon
- move analytical reads to a replica
- shorten transaction scope in admin or reporting code
- confirm one maintenance leader is healthy; rotation and prune are leader-owned
- reduce terminal-row retention if the terminal history is much larger than needed; note that `failed_retention` is a floor — non-DLQ `failed` rows stay retryable for at least that long in both engines (queue storage carries in-floor failed rows forward at prune time), and the cumulative count of failed rows aged past the floor is visible as `QueueCounts.pruned_failed`
- review autovacuum settings if lease churn is expected continuously

If you want to reproduce the behavior locally before changing settings, run the MVCC benchmark documented in [Benchmarking](../benchmarking/index.md). Preventative guidance — reader placement, session timeouts, alerting, and autovacuum capacity flags — lives in [Managed Postgres: MVCC discipline](../deploying-on-managed-postgres/index.md#mvcc-discipline-long-running-readers-pin-the-whole-database).

## Cancel By Unique Key Is Slow

`cancel_by_unique_key` without a `queue` has to look through available jobs in every queue and through every open claim record, including those of finished jobs that cleanup has not removed yet. It gets slower as that history grows, and it can take seconds on a large backlog.

For a cancel that must be fast:

- **Cancel by job ID.** Store the ID that the insert returned, and pass it to `cancel`.
- **Or put the queue in the key.** Insert with `by_queue` and pass the same `queue` to `cancel_by_unique_key`. The cost then follows that queue's own rows, not the backlog of the others. The queue is part of the key, so the same job in another queue counts as a different one, and jobs inserted without `by_queue` are not found this way. Neither is a job that was moved to another queue while it was available: cancel it by ID. On the deprecated canonical engine, naming the queue does not make the lookup faster.

## Something's In The DLQ

The Dead Letter Queue is where terminal failures land when a queue has DLQ enabled. These rows are never claimed. Operators retry them, purge them, or let retention remove them.

Quick checks:

```bash
awa --database-url "$DATABASE_URL" dlq depth
awa --database-url "$DATABASE_URL" dlq list --limit 20
awa --database-url "$DATABASE_URL" dlq list --queue email
```

`dlq_reason` tells you how the row got there:

- `terminal_error`
- `max_attempts_exhausted`
- `heartbeat_stale`
- `deadline_exceeded`
- `callback_timeout`
- an operator-supplied reason from `awa dlq move`

A burst of `heartbeat_stale` or `deadline_exceeded` from one kind usually means a poison job: one that crashes or hangs its worker on every attempt. See [Poison jobs](../concepts/job-lifecycle/index.md#poison-jobs).

Useful actions:

```bash
awa --database-url "$DATABASE_URL" dlq retry <job-id>
awa --database-url "$DATABASE_URL" dlq retry-bulk --queue email
awa --database-url "$DATABASE_URL" dlq purge --queue email
awa --database-url "$DATABASE_URL" dlq move --queue email --reason backfill
```

If DLQ depth is growing quickly:

- inspect a few rows and compare `dlq_reason`
- sample `awa job dump <id>` for the full error/progress chain
- pause the upstream queue or producer if one failure mode is dominating
- tune `dlq_retention` or `RetentionPolicy.dlq` if forensic retention is too long for the incident volume

## Common Error Cases

### `SchemaNotMigrated`

Cause:

- application code is newer than the database schema

Fix:

```bash
awa --database-url "$DATABASE_URL" migrate
```

### `deadlock detected` while enqueueing

Cause:

- on queue storage every enqueue holds a transaction-scoped advisory lock on its `(queue, priority, shard)` lane until the transaction commits; the `DETAIL` names two 64-bit advisory keys, and two transactions that took lanes in opposite orders hold one each and wait on the other's
- `insert_many`, `insert_many_copy`, `insert_many_skip_unique_conflicts` and the `QueueStorage` batch enqueues register and lock their lanes one at a time in one canonical order, `(queue, priority, shard)` ascending with queue names compared bytewise, so two batch calls cannot hold each other's lanes in opposite orders
- a `QueueStorage` process (batch enqueue, or a worker promoting scheduled or retried jobs) from 0.6.15 or earlier, or from a 0.7 build before this fix, creates a new `(queue, priority)` lane by taking its provisioning lock before writing its `queue_lanes` row; every other producer, and current `QueueStorage`, writes the row first, so one of each that are both the first to use the lane can deadlock (#692). Upgrade those processes, or create a queue's lanes before traffic reaches it with `awa storage prepare-queue`
- from migration v055, `insert_many_copy`, `insert_many` (from 0.7) and `insert_many_skip_unique_conflicts` take all of a batch's unique claims before any lane lock, while per-row inserts (`insert_many` before 0.7, single-job inserts, and binaries that predate the batch function) take each job's claim and lane together. From migration v057, for 2 s the function waits at most 500 ms (or half of its session's `deadlock_timeout`, if lower) while it holds claims or lanes, then releases them and retries, so it gives way to a per-row transaction that holds a lane the batch needs and waits for one of its keys, provided that transaction's `deadlock_timeout` is above 500 ms (the default is 1 s) and the batch inserts its unique claims within 500 ms (10,000 to 20,000 keys on a fast server, fewer under load; split larger batches). Its last attempt waits as any statement does, so a per-row transaction that holds the lane for longer than the retries (about 2.5 s) before it inserts the key still deadlocks with it, and a cycle that retrying cannot break, for example through a lock the batch's own transaction took in an earlier statement, still ends in `40P01`, after 3 to 4 s and usually by aborting the batch's transaction. The v055 body of the function waited instead, and the two deadlocked; `awa migrate` replaces it
- a `QueueStorage` process from 0.6.18 or earlier, or from a 0.7 build before this change, re-enqueues a job by reserving its lane before claiming its unique key, while every insert claims the key first, so retrying a failed, cancelled or dead-lettered job, or promoting or resuming one whose `unique_states` leave out the state it is in, can deadlock with a producer inserting a job with the same unique key into the same lane. Current `QueueStorage` claims every re-enqueue's keys first, in key order; upgrade the workers, admin tools and services that retry jobs
- unique keys and the application's own locks can form other cycles
- a transaction that enqueues with several separate statements (`insert` per job, handler-staged follow-ups, `Transaction.insert` in a loop) takes locks in statement order and can deadlock against a `QueueStorage` batch enqueue or another such transaction that touches the same lanes in a different order; a batch through `awa.insert_jobs_compat_batch` normally gives way to it instead

Fix:

- enqueue every lane an application transaction touches with one `insert_many` call, or issue the single-job inserts in `(queue, priority)` order
- keep transactions that hold enqueue locks short, since the locks last until commit
- retry on `40P01`: Postgres aborts one of the two transactions and the other proceeds

Find the lane behind a key from the `DETAIL` line (`[database, high, low, 1]`, the key is `high << 32 | low`):

```sql
SELECT queue, priority, enqueue_shard
FROM <queue_storage_schema>.queue_enqueue_heads
WHERE hashtextextended(format('%I.%I', '<queue_storage_schema>', seq_name), 0)
      = (<high>::bigint << 32) | <low>::bigint;
```

### `relation "awa.job_id_seq" does not exist`

Cause:

- A producer started before the queue-storage substrate had been materialised on a fresh database, or the schema was dropped under a running fleet.

`awa.job_id_seq` is part of the queue-storage substrate created by the runtime's `prepare_schema` step the first time a worker boots against a schema — not by `awa migrate` alone, which builds the canonical surface. Migrations + worker startup together produce a usable schema.

Fix:

- Wait for the first consumer pod to log `Awa worker runtime started` before scaling up producers.
- If the schema was deliberately reset, re-run `awa migrate` **and** let one worker pod boot to completion before resuming producer traffic.
- If the error persists after both, the runtime may be pointing at a different schema than the producer. Confirm with:
  ```sql
  SELECT awa.active_queue_storage_schema();
  ```

### `cannot delete from table ... because it does not have a replica identity`

```text
cannot delete from table "queue_terminal_rollup_deltas" because it does not
have a replica identity and publishes deletes
```

The awa schema is in a logical-replication publication (`CREATE PUBLICATION
... FOR ALL TABLES`, which Debezium creates by default, or `FOR TABLES IN
SCHEMA awa`) and the database is on a schema older than v047, where some
tables had no primary key or replica identity. PostgreSQL then rejects every
UPDATE and DELETE on those tables, so maintenance fails on each tick and
dirty-mark drains, rollup folds and unique-claim releases stop.

Fix: run `awa migrate` to v047 or later, which gives every awa table a replica
identity. Independently, prefer keeping the awa schema out of the publication;
see [Logical replication and
CDC](../deploying-on-managed-postgres/index.md#logical-replication-and-cdc) for the
recommended publication shape and what to expect if the queue is published.

### `register at least one worker before starting the runtime`

Cause:

- `client.start()` was called before any worker registration

Fix:

- Rust: call `.register(...)` or `.register_worker(...)` before `.build()`
- Python: add `@client.worker(...)` handlers before `client.start(...)`

### `weighted mode requires explicit queue configs`

Cause:

- Python `client.start(global_max_workers=...)` was used without explicit queue config dicts

Fix:

```python
await client.start(
    [{"name": "email", "min_workers": 5, "weight": 2}],
    global_max_workers=20,
)
```

### Queue or job-kind shows "stale descriptor" in the UI

The descriptor catalog is refreshed by live workers on every runtime snapshot tick. A descriptor is flagged **stale** when no live runtime has touched `last_seen_at` within the snapshot window — typically because the code that declared it has been retired or no workers are currently running.

- If the queue/kind is genuinely retired, delete the row:
  ```sql
  DELETE FROM awa.queue_descriptors WHERE queue = 'retired-queue';
  DELETE FROM awa.job_kind_descriptors WHERE kind = 'retired_kind';
  ```
- If workers _should_ be running, check `/runtime` for missing instances.
- If the declaration moved to a different worker role that isn't deployed yet, the stale status will clear once that rollout completes.

### Queue or job-kind shows "descriptor drift" in the UI

Two or more live runtimes are reporting different BLAKE3 hashes for the same descriptor — i.e. they disagree on its fields.

- During a rolling deploy this is normal and clears when the old revision finishes draining.
- If it persists, two branches of your worker code are running simultaneously (e.g. a partial rollback or a split between the Rust and Python runtimes with different descriptor declarations). Reconcile the declaring code and re-deploy.

## When To Escalate

Escalate beyond normal operator actions when:

- `running` jobs are accumulating and no instance reports a healthy leader
- `last_seen_at` is stale for every runtime instance
- jobs repeatedly rescue and retry without making progress
- you need to change the schema state manually

At that point, inspect worker logs, Postgres health, and recent deployment events together.
