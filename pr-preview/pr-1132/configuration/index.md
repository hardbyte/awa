> For the complete AWA documentation index, see [`llms.txt`](../llms.txt).

# Configuration

AWA has three configuration surfaces: the **Rust runtime** (`ClientBuilder` + `QueueConfig`), the **Python runtime** (`client.start()`), and the **CLI** (`awa serve`, `awa job`, etc). This guide explains how they work rather than listing every option — use `--help`, IDE autocomplete, or the source for exhaustive reference.

Terms used throughout this guide:

- A **queue** is the worker subscription and capacity boundary.
- A **claim** is the act of reserving a ready job for one attempt.
- A **claim lease** (`run_lease`) is the monotonically increasing attempt guard on a job; stale completions with an old value are rejected.
- A **scheduled job** has a future `run_at` and waits outside the ready claim path. Retry backoff and snooze use the same deferred backlog until their `run_at` is due.
- A **lane** is one ordered `(queue, priority, enqueue_shard)` stream.
- A **segment** is a rotating partition that Awa eventually truncates.
- A **receipt** is the lightweight short-attempt claim record; a **lease row** is materialized when an attempt needs mutable execution state.

## How configuration flows

```
┌────────────────────────────────────┐
│  Worker process (Rust or Python)   │
│  ─ QueueConfig per queue           │
│  ─ ClientBuilder for runtime knobs │
│  ─ Connects directly to Postgres   │
└──────────────┬─────────────────────┘
               │
          PostgreSQL
               │
┌──────────────┴─────────────────────┐
│  awa serve  (admin UI + API)       │
│  ─ CLI flags / AWA_* env vars      │
│  ─ Read-only safe (auto-detected)  │
└────────────────────────────────────┘
```

Workers and the UI server are separate processes. Workers own all queue machinery — the UI is a read-mostly dashboard with optional admin actions.

## Worker scope: which queues and which kinds

A single worker process handles work for the **set of queues it was configured with** and the **set of job kinds it registered handlers for**. There is no implicit fan-out across queues, and no implicit filter on kinds within a queue — these are two separate concerns.

### Targeting specific queues

A worker only claims jobs from queues passed to its builder; everything else on the database is invisible to it. To run a worker dedicated to one queue, only declare that queue:

```rust
// Rust: this worker only ever processes the "email" queue.
let client = Client::builder(pool)
    .queue("email", QueueConfig::default())
    .register::<SendEmail, _, _>(handle_email)
    .build()?;
client.start().await?;
```

```python
# Python: same idea — only "email" is in the start list.
@client.task(SendEmail, queue="email")
async def handle(job): ...

await client.start([("email", 8)])
```

Run separate worker processes (or separate fleets) per queue when you want **isolation**: a stuck `etl` queue can't starve `email`, deployment of a slow handler doesn't pause unrelated queues, and per-queue scaling is just a deployment knob. Queues in one database still share queue-storage reclamation, so a paused or unserved queue can still hold back storage for the others; [storage isolation](../deployment/index.md#storage-isolation) covers separating them. Run **one worker process across multiple queues** with `global_max_workers` and weighted mode when you want elastic capacity sharing — see [Weighted mode](#weighted-mode).

### Targeting specific job kinds within a queue

`register::<SomeJob, _, _>` (Rust) or `@client.task(SomeJob, ...)` (Python) tells the worker how to execute one specific job kind. At execute time the worker looks up the kind on the claimed job and runs the matching handler.

**Sharp edge:** the claim path is per-queue, not per-kind. If a queue holds jobs of kinds the worker didn't register, the worker still claims those jobs (it can't tell ahead of time) and then **fails them terminally** with `unknown job kind: <name>`. There is no soft re- enqueue. So the supported patterns for "this worker only handles a subset of kinds" are:

1. **Recommended: put each kind set on its own queue.** Queues are cheap; this is the operator-shaped boundary. Workers with different kind responsibilities subscribe to different queues, and the queue boundary becomes the routing decision.
2. **Acceptable: every worker on the queue registers handlers for every kind that lands there.** Heterogeneous workloads on a single queue work fine as long as no worker is missing a registration.
3. **Not supported: have some workers on a queue claim jobs and silently leave kinds they don't know for someone else.** This will terminal-fail or DLQ jobs.

If kinds drift out of sync (e.g. a deploy lags), the descriptor catalog in the admin UI flags missing handlers; see [Queue and job-kind descriptors](#queue-and-job-kind-descriptors) below.

## Queue configuration

Every queue needs a `QueueConfig`. The two fundamental choices are:

1. **Hard-reserved mode** (default) — each queue gets a fixed `max_workers` slot count
2. **Weighted mode** — call `global_max_workers(N)` to share a pool, with `min_workers` as a floor and `weight` for overflow

### Rust

```rust
let client = Client::builder(pool.clone())
    .queue("email", QueueConfig {
        max_workers: 20,
        rate_limit: Some(RateLimit { max_rate: 50.0, burst: 50 }),
        ..Default::default()
    })
    .queue("reports", QueueConfig {
        max_workers: 5,
        deadline_duration: Duration::from_secs(600),
        ..Default::default()
    })
    .register::<SendEmail, _, _>(handle_email)
    .register::<GenerateReport, _, _>(handle_report)
    .build()?;
```

The key `QueueConfig` fields:

| Field | Default | When you'd change it |
| --- | --- | --- |
| `max_workers` | `50` | Always — this is your concurrency cap per queue in each worker process |
| `rate_limit` | `None` | A rate one worker process may not exceed, such as a per-host budget. The token bucket is per worker process |
| `fleet_rate_limit` | `None` | External API rate limits across the fleet. Each worker process enforces its share, weighted by its worker capacity for the queue ([ADR-056](../adr/056-fleet-rate-limits/index.md)) |
| `deadline_duration` | `5m` | Hard upper bound on a single attempt. Set to `Duration::ZERO` to skip the deadline rescue path; receipts mode (the 0.6 default storage) supports both shapes — the deadline lands on the claim batch's shared `lease_claim_batches.deadline_at` and the maintenance rescue path force-closes expired claims. |
| `poll_interval` | `200ms` | How often a claimer polls when no `NOTIFY` reaches it; with LISTEN available, empty polls back off to 2 s (see below). Wake-ups from the enqueue and retry paths awa commits itself are coalesced to at most one per queue per 50 ms from each pool; SQL-function inserts and the public `*_tx` methods still notify once per transaction ([ADR-053](../adr/053-coordination-off-the-commit-path/index.md)). |
| `min_workers` / `weight` | `0` / `1` | Only in weighted mode |
| `claimers` | `1` | Hot queue-storage queues that need more than one dispatcher/claimer loop inside a single runtime. Claimers share the queue's worker permits. |
| `claim_batch_size` | `512` | Maximum jobs each dispatcher tries to claim in one DB round-trip. Lower this for latency-sensitive small queues; benchmark before combining large batches with multiple claimers. |

Each worker process applies its `QueueConfig` on its own: `max_workers` is a semaphore and `rate_limit` a token bucket inside one runtime. Three replicas each configured with `max_workers: 20` and a `rate_limit` of 50 per second allow 60 concurrent jobs and 150 jobs per second across the fleet.

`fleet_rate_limit` is the fleet-wide cap. Each worker process takes a share of it, its worker capacity for the queue over the total capacity of the live processes serving the queue, recomputed on the override refresh (10 s by default). When both limits are set, each process enforces the lower of `rate_limit` and its share. Shares lag the fleet's membership:

- a process that starts can push the fleet over the limit by its own share until the others see its first snapshot, up to one snapshot interval plus one refresh interval (20 s by default);
- a process that shuts down or dies leaves the fleet under the limit until the others stop counting it, one refresh interval after a clean shutdown and up to the 30 s stale cutoff after a crash.

Each process holds at least one burst token, so with more processes than burst tokens the fleet can start one job per process at once.

A handler that meets an upstream 429 should return `JobResult::Snooze`, which waits without spending an attempt.

Defaults intentionally favor the smallest blast radius: `enqueue_shards = 1`, `claimers = 1`, and `claim_batch_size = 512`. Raise `enqueue_shards` only when the queue can accept partitioned FIFO semantics. For a single hot queue, a larger claim batch usually helps before extra claimers: it reduces claim round-trips without adding more concurrent head coordinators. Benchmark `claimers = 2` or `4` only when a single claimer cannot keep worker permits full.

A runtime with many queues or claimers also bounds how many claim round-trips it runs at once, on queue and canonical storage alike: `ClientBuilder::max_concurrent_claims` (default: a quarter of the pool, clamped to `4..=64`). Claims that find the gate full wait for a slot rather than opening another transaction, which keeps a large pool from turning hundreds of concurrently polling queues into Postgres lock-manager contention.

On queue storage a runtime also bounds how many direct finalize transactions it runs at once: `ClientBuilder::max_concurrent_finalizes` (default: a quarter of the pool, clamped to `4..=64`). A finalize is direct when the job is retried, snoozed, cancelled, parked for a callback, failed or sent to the DLQ, when it completes with follow-up enqueues (registered or staged by the handler), or when its completion batch fails and it is written on its own. Completions written by the completion batcher do not count against the gate. A finalize waits for a slot before it acquires a connection and holds the slot for one attempt; it keeps its heartbeat while it waits, and the wait does not count toward the finalize's two-minute retry budget. Claims and finalizes have separate gates, so neither can take the other's slots. The gate also caps how fast direct finalizes run, so raise it when most outcomes are retries, snoozes or callback waits and the pool has connections to spare. Canonical storage does not use the finalize gate.

With LISTEN available, consecutive empty polls back off to a 2 s cap (or `poll_interval` when larger). Notifications reset the backoff; periodic polling still recovers lost notifications. Poll-only runtimes retain `poll_interval`. The cap is internal, preserving existing `QueueConfig` struct literals. Shutdown bounds dispatcher exit and worker drain by the same timeout; a claim interrupted at expiry is recovered through the normal lease-rescue path.

### Partitioned Queues

A logical queue is the application concept: for example `email` or `customer-updates`. A physical queue is the queue name Awa stores in Postgres and workers claim from. Most applications use one physical queue per logical queue.

Very hot workloads can partition one logical queue over multiple physical queues when the ordering contract allows it. This creates independent claim and completion streams. It is the most direct way to reduce hot-head coordination without weakening durability: each job is still written, claimed, leased, completed, retried, and rescued through the normal Awa tables.

Rust producers and workers can share `PartitionedQueue`:

```rust
use awa::{Client, InsertOpts, QueueConfig, PartitionedQueue};

let customer_updates = PartitionedQueue::new("customer-updates", 4)?;

let client = Client::builder(pool.clone())
    .partitioned_queue(&customer_updates, QueueConfig {
        // Applied per physical queue in each worker process:
        // 4 × 32 = 128 hard-reserved workers per process.
        max_workers: 32,
        ..Default::default()
    })
    .register::<UpdateCustomer, _, _>(handle_update)
    .build()?;

let opts = customer_updates.route_opts_by_key(
    InsertOpts::default(),
    format!("customer-{customer_id}").into_bytes(),
);
```

With one partition, `PartitionedQueue::new("email", 1)` uses the plain `email` queue. With more than one partition, partition 0 remains the logical queue name and later partitions use stable suffixes: `email`, `email__p1`, `email__p2`, and so on. Key-based routing sets both the selected physical queue and `InsertOpts::ordering_key`, so related jobs keep per-key FIFO inside the selected partition even if each physical queue later raises `enqueue_shards`.

`partitioned_queue` applies the `QueueConfig` to each physical queue. In hard-reserved mode, each worker process's capacity for the logical queue is roughly `partitioned_queue.partitions() * max_workers`; `rate_limit` and `fleet_rate_limit` are also per physical queue. Divide them by the partition count when you need a total rate across the partitioned queue. `global_max_workers` can cap total concurrency instead, but not the combined rate.

Python exposes the same deterministic router through the `awa.PartitionedQueue` class:

```python
queue = awa.PartitionedQueue("customer-updates", 4)

@client.task(UpdateCustomer, queue=queue.physical_queues[0])
async def update_customer(job):
    ...

await client.start(
    queue.queue_configs(
        max_workers_per_partition=16,
        claim_batch_size=512,
    )
)

await client.insert(
    UpdateCustomer(customer_id=customer_id, payload=payload),
    **queue.route_by_key(f"customer-{customer_id}"),
)
```

Register the handler once and pass explicit partition queue configs to `start()`. Python handlers are dispatched by job kind; the queue name on `@client.task` gives `start()` a declared queue to validate.

`route_by_key()` returns `{"queue": ..., "ordering_key": ...}` and can be passed directly to `insert()`. For `insert_many_copy()` and `enqueue_many_copy()`, pass `opts=[queue.route_by_key(key) for ...]` when a batch contains jobs for multiple partitions. `route_by_index()` returns only a queue for round-robin partitioning when per-key FIFO is not needed.

### Choosing a throughput lever

Separate queues, priority, `claimers`, `enqueue_shards` and `PartitionedQueue` each solve a different problem and give up something different. [Queues, lanes and splitting work](../concepts/queues-lanes-and-splitting-work/index.md) explains when to use each and which combine, and [Scaling a hot queue](../concepts/scaling-a-hot-queue/index.md) gives the order to try them in for one busy queue.

### Python

Tuple form for simple cases, dict form for full control:

```python
# Hard-reserved — just (name, max_workers)
await client.start([("email", 10), ("reports", 5)])

# Dict form — rate limiting, deadlines, priority aging, retention
await client.start([
    {"name": "email", "max_workers": 10, "rate_limit": (50.0, 50)},
    {
        "name": "reports",
        "max_workers": 5,
        "deadline_duration_ms": 600_000,
        "priority_aging_interval_ms": 30_000,
        "retention": {"completed_hours": 12, "failed_hours": 168},
    },
])
```

Weighted mode requires dict form and `global_max_workers`:

```python
await client.start(
    [{"name": "email", "min_workers": 5, "weight": 2},
     {"name": "reports", "min_workers": 2, "weight": 1}],
    global_max_workers=20,
)
```

### Weighted mode

Enabled by `global_max_workers(N)` (Rust) or `global_max_workers=N` (Python). Each queue's `min_workers` is guaranteed; remaining capacity is distributed by `weight`. This is useful when queue load is unpredictable and you want elastic sharing rather than static partitioning.

### Sizing workers from utilization

A queue's utilization is the fraction of its worker slots that are busy: `awa.queue.worker.in_use` divided by `awa.queue.worker.capacity`, summed over runtimes (see [queue utilization](../grafana/index.md#queue-utilization)). Watch it per queue rather than for the whole fleet. In weighted mode the capacity counts the whole overflow pool, so while other queues hold overflow permits a queue can be saturated at a low ratio; read its backlog alongside utilization.

Waiting time does not grow in proportion to utilization. Kingman's approximation for a queue served by one worker puts the mean wait at roughly `ρ / (1 − ρ) × (Ca² + Cs²) / 2 × mean service time`, where `ρ` is utilization and `Ca` and `Cs` are the coefficients of variation of the arrival gaps and the service times. At 0.5 utilization the `ρ / (1 − ρ)` factor is 1, at 0.8 it is 4 and at 0.9 it is 9. A queue with many workers keeps waits short up to a higher utilization, but its wait still grows as `1 / (1 − ρ)` near 1, so a queue that runs above about 0.8 for long periods has waits that climb steeply with each further increase in load. Give it more workers or move part of its load elsewhere before it reaches that point. In hard-reserved mode that means a larger `max_workers`. In weighted mode, raise `global_max_workers` when the overflow pool is exhausted, or raise the queue's `min_workers` or `weight` when queues compete for the pool. A short burst to 1 is normal; sustained utilization near 1 means the backlog and `awa.job.wait_duration` keep growing.

The `(Ca² + Cs²) / 2` term means variable service times inflate waits at any utilization. A queue that mixes a job kind taking 10 ms with one taking 30 s has a large `Cs`, and the short jobs wait behind the long ones. Put job kinds with very different service times on separate queues, each with its own `max_workers`.

### What can be tuned per queue vs per job

Queue configuration is the normal way to express operational policy. Job kinds are primarily handler registrations and descriptor/catalog entries; if two kinds need different runtime policy, put them on different queues.

| Scope | Knobs | Notes |
| --- | --- | --- |
| Per queue | `max_workers`, `rate_limit`, `deadline_duration`, `priority_aging_interval`, `poll_interval`, `min_workers`, `weight` | Runtime dispatch policy, applied by each worker process: `max_workers` and `rate_limit` limit one process, not the fleet. `deadline_duration` is the hard per-attempt wall-clock timeout for every job claimed from that queue. |
| Per job enqueue | `queue`, `priority`, `max_attempts`, `run_at`, `tags`, `metadata`, `unique` | Stored with the job. Use this for routing, priority, retry budget, scheduling, identity, and operator context. |
| Per job kind | handler registration plus `JobKindDescriptor` | Descriptors cover display name, owner, docs link, tags, extra metadata and the declared [output type](../job-output/index.md#typed-outputs). They do not set dispatch limits or timeouts. |
| Per callback wait | callback `timeout` | Applies only to jobs that enter `wait_for_callback`; see [Callback timeout](#callback-timeout). |
| Per queue / global retention and DLQ policy | `completed_retention`, `failed_retention`, `queue_retention(...)`, `dlq_enabled_by_default`, `queue_dlq_enabled`, `dlq_retention` | Retention has global defaults with per-queue overrides. DLQ enablement is queue-scoped. Split job kinds across queues if only some kinds should DLQ. |
| Per runtime / fleet | heartbeat timings, rescue scan intervals, cleanup batch size, descriptor retention, queue-storage slots and rotation | Process or storage-engine policy, not job-kind policy. |

There is no active per-job-kind hard timeout today. The hard timeout is the queue's `deadline_duration`; moving long-running kinds onto their own queue is the intended way to give them a different timeout without making every job on a busy queue slower to rescue.

## Scheduled jobs and deferred promotion

Set `run_at` when enqueueing a job that should not be claimable yet. Awa stores that row in the deferred backlog and the maintenance leader promotes it to the ready ring once `run_at <= now()`.

Retry backoff and `Snooze` use the same mechanism: the current attempt closes, a deferred row is written with its next `run_at` (`retryable` for backoff and `RetryAfter`, `scheduled` for a snooze), and promotion makes it ready again later. Cron schedules are producers on top of the same enqueue path; a cron fire atomically records the schedule fire and inserts the resulting job.

Operational knobs:

- `promote_interval` controls how often maintenance checks for due deferred rows.
- A queue whose enqueue lane is kept busy by producers does not delay promotion of other queues or the leader's rescue: promotion waits 50 ms for a lane's lock, then hands the lane to a dedicated waiter that is served in turn. Each waiter holds one connection from the worker's pool while it waits, on top of the leader's own: its lock session, one connection for each of its two maintenance loops, and one for the cron evaluator. The leader runs at most one waiter per eight pool connections, never fewer than one or more than four, so a 10-connection pool gives up at most one extra connection to a busy lane. `awa_maintenance_promote_lane_contention_total` counts those hand-offs by queue. A steady `waiter_limit` rate means more lanes are saturated than the waiters cover, and a larger pool allows more waiters. `waiter_timed_out` means a waiter's promotion transaction waited longer than 30 s for one of its locks, usually the lane lock behind the producers queued ahead of it.
- Per-job `run_at` controls the due time.
- Periodic schedules are declared in worker code with `periodic()` and managed through the CLI/UI `cron` surface.

## Job priority and aging

Every job carries a **priority** (`i16`, lower number = higher priority). The default is `2`. Conventional usage:

| Priority | Typical meaning                         |
| -------- | --------------------------------------- |
| `1`      | Urgent / customer-facing / SLA-critical |
| `2`      | Default                                 |
| `3`      | Background work                         |
| `4`      | Batch / catch-up / bulk reprocess       |

Values outside `1..=4` are rejected by the insert path.

Priority enters the queue at insert time:

```rust
// Rust
awa::insert_with(
    &pool,
    &SendEmail { to: "alice@example.com".into(), subject: "Welcome".into() },
    awa::InsertOpts {
        queue: "email".into(),
        priority: 1, // urgent
        ..Default::default()
    },
).await?;
```

```python
# Python — kwargs on insert
await client.insert(
    SendEmail(to="alice@example.com", subject="Welcome"),
    queue="email",
    priority=1,
)
```

### Priority aging (escalation for fairness)

Without aging, a steady stream of priority-1 work can starve every priority-2 job behind it. AWA escalates priority over time — the longer a job has been waiting, the higher (numerically lower) its **effective priority** becomes at claim time. A priority-4 job that has waited `3 × aging_interval` ages all the way down to priority 1 and is no longer starvable.

The cadence is per-queue via `QueueConfig.priority_aging_interval` (default `60s`):

```rust
// Rust
.queue("etl", QueueConfig {
    max_workers: 8,
    // Drop one priority level every 30 seconds of waiting.
    priority_aging_interval: Duration::from_secs(30),
    ..Default::default()
})
```

```python
# Python — same semantics, dict form
await client.start([
    {
        "name": "etl",
        "max_workers": 8,
        "priority_aging_interval_ms": 30_000,
    }
])
```

Aging is computed at claim time on queue-storage runtimes: ready rows keep their stored lane priority, and the claim SQL compares candidate lanes by effective priority. When a job is claimed, the live attempt records the effective priority used for that claim. In canonical storage, the maintenance leader physically rewrites waiting rows from priority N to N-1 and preserves the enqueue priority in `metadata._awa_original_priority`.

The admin UI shows the priority on the current job snapshot and, when `_awa_original_priority` is present, the original enqueue priority as `(enqueued as N)`. Set the value to `Duration::ZERO` (Rust) or `priority_aging_interval_ms: 0` (Python) to disable escalation entirely (strict static priority).

Under queue storage, strict priority on a queue whose higher priorities stay backlogged leaves its lower-priority rows unclaimed, and unclaimed rows keep queue prune from reclaiming the oldest ring slot for every queue. Keep aging on for queues that mix priorities under sustained backlog; see [queue ring stops wrapping behind an unclaimed lane](../troubleshooting/index.md#queue-ring-stops-wrapping-behind-an-unclaimed-lane).

#### Escalation while a lane pins the queue ring

Since 0.6.21 and 0.7.0, a queue claims with a shorter aging interval while one of its lanes is starved and keeps prune from reclaiming the oldest ring slot. This is on by default. A lane that is merely backlogged, and is being claimed, is never escalated.

**When it starts.** A lane is escalated once a runtime reads it as `starved` on two consecutive reads. That needs all of:

- the lane has pending rows in the oldest sealed ring slot, so it is in the pin that `awa.maintenance.prune.pinned_ready_age` reports
- the queue is not paused and a live runtime on queue storage lists it
- the lane's claim cursor did not move between two reads of the same slot at least five seconds apart

Every runtime with escalation enabled reads the pin every 10 seconds, and the maintenance leader's own reads count too, so escalation starts about 10 to 20 seconds after the pin is first seen at the defaults. A lane above priority 1 is the only kind that can be escalated. A lane whose cursor moves between two reads is `advancing` and is left alone.

`starved` means only that the cursor did not move. It also covers a queue that is rate limited or out of workers, where no lane's cursor moves because nothing is claimed. Escalation then changes which lane is claimed first as capacity frees: the queue is served oldest-first across priorities, instead of strictly by priority, until the lane has drained.

**What interval it uses.** How long ago the lane's last ready segment in the pinned slot was written, divided by the lane's priority minus one, rounded down to a millisecond and at least one second. No row of the lane in the slot is younger than that write: a ready row is due when written, and a row promoted from deferred keeps the older `run_at` it had then. Every row of the lane in the slot is therefore at least that old, so each reaches effective priority 1 and the slot drains in consecutive claims instead of one row per read. The age is of the write, not of the last row's `run_at`, so a retry promoted late behind younger rows does not lengthen the interval. With several escalated lanes in a queue the shortest interval applies.

The interval is raised, if needed, to the age of the queue's oldest pending ready segment divided by 16,384, rounded up to a whole second. Before schema v081 the claim computes `priority - floor(age / interval)` as a `smallint` for the first segment of every lane of the queue and for every row it claims, and it fails if that passes 32,767. The floor covers the first pending segment of each lane as of the last read, which keeps those at half of that limit. It cannot see a row far older than the rest of its lane, such as a retry promoted after a long outage, until a claim reaches it, nor a head that changes after the read.

From schema v081 a claim takes a job of any age, so this paragraph applies only until you run `awa migrate`. When a claim made with an escalated interval fails with `numeric_value_out_of_range`, the dispatcher makes the same claim again at once with the configured interval and leaves the queue unescalated until the pin is next read. The failed claim moved no cursor, so nothing is lost. The queue is then escalated again no shorter than twice the interval that overflowed, and each further overflow doubles that, for as long as the pin stays in the same slot, so escalation gets past an old row in a few readings, about 10 seconds apart. If the interval reaches the configured one, the queue stays unescalated. Each overflow is counted in `awa.dispatch.ring_pin_escalation_overflows`, by `awa_job_queue`, and logged as `A claim with the escalated aging interval overflowed on an old row`, at most once a minute for each queue.

The escalated interval is used only when it is shorter than the configured `priority_aging_interval`, or the configured interval is zero. If the floor is at or above the configured interval, the queue is not escalated.

**When it stops.** The lane is escalated until it no longer pins that slot, whether or not claims have since moved its cursor, so a slot drains once started. It also stops when the queue is paused or no runtime on queue storage lists it, when the pin moves to another slot or clears, and, on a runtime that cannot read the pin, 45 seconds after its last read. The configured interval then applies again. A lane that pins a new slot has to be read as `starved` again.

**What it costs.** While escalated, rows of the queue older than the lane's last write are served oldest-first across priorities, a bounded priority inversion that strict-priority queues may not want. It helps only when the starved rows are older than the heads of the lanes above them; if a higher lane's head is older, that lane is claimed first, as under strict priority. It does nothing for a paused or unserved queue, and rate limits, permits and `max_workers` apply as before. Each runtime that serves a queue with escalation enabled reads the pin every 10 seconds. While a lane pins the ring, the read is three queries: the pin itself, which probes each lane's rows in the slot by index (about 17 ms warm for 256 lanes over 2 million ready rows), whether the pinned queues are served, and the age of each queue's oldest pending segment, an index probe per lane (about 4 ms for the same lanes). `awa.dispatch.ring_pin_escalated_claims` counts the claims that returned jobs with an escalated interval, by `awa_job_queue`.

No schema change. Runtimes on 0.6 before 0.6.21, or on 0.7 before 0.7.0-alpha.2, do not escalate.

To turn escalation off for a queue, call `ClientBuilder::queue_ring_pin_aging_escalation(queue, false)` (Rust), or set `"ring_pin_aging_escalation": False` in a Python queue dict or pass `ring_pin_aging_escalation=False` to `PartitionedQueue.queue_configs`. The queue then always claims with `priority_aging_interval`. See [queue ring stops wrapping behind an unclaimed lane](../troubleshooting/index.md#queue-ring-stops-wrapping-behind-an-unclaimed-lane).

There is a separate top-level `ClientBuilder::priority_aging_interval` that controls the legacy canonical-storage maintenance pass that physically rewrites stored priorities. With queue storage (the 0.6 default) it is a no-op; the per-queue setting above is the one to tune.

### Changing priority after enqueue

Queued jobs can be reprioritized through durable batch operations. In queue storage, priority is part of the physical lane key (`queue`, `priority`, `enqueue_shard`, `lane_seq`), so changing an already-queued job's priority means tombstoning the old lane and appending a replacement ready row with a fresh lane sequence. That is a semantic operation, not a metadata update.

Use one of these patterns:

- Choose the priority when inserting the job, periodic schedule, or direct-COPY batch.
- Tune `priority_aging_interval` when the goal is fairness under sustained high-priority load.
- For DLQ recovery, use `retry_from_dlq(..., priority=...)` (Python) or `RetryFromDlqOpts { priority: Some(...) }` (Rust/model API) to revive a DLQ row at a different priority.
- For pending `available` or `scheduled` jobs, submit `op_kind = "set_priority"` through `/api/batch-ops` or `awa batch-ops submit`. The operation snapshots matching job ids, previews/counts the eligible population, and then applies changes asynchronously from the maintenance leader.

Plain `retry` of a failed/cancelled/waiting job keeps the job's existing priority. Running, waiting, terminal, and DLQ rows are not reprioritized by batch operations; use cancel/retry semantics if an in-flight attempt must be interrupted.

```bash
awa batch-ops preview \
  --op-kind set_priority \
  --filter '{"queue":"default"}' \
  --spec '{"priority":1}'

awa batch-ops submit \
  --op-kind set_priority \
  --filter '{"queue":"default"}' \
  --spec '{"priority":1}'
```

Python clients expose the same durable control-plane operation. Async and sync clients use the same method names; omit `await` when using `awa.Client`:

```python
preview = await client.preview_set_priority(
    1,
    filter={"queue": "default", "state": "available"},
)
print(preview["total_matched"])

operation = await client.set_priority(
    1,
    filter={"queue": "default"},
    submitted_by="ops@example.com",
)

operation = await client.cancel_batch_operation(operation["id"])
```

The generic Python envelope is also available when you want exact parity with the HTTP API:

```python
operation = await client.submit_batch_operation(
    "move_queue",
    spec={"queue": "escalations", "priority": 1},
    filter={"tag": "incident-123"},
)
```

### Bulk actions as batch operations

Retrying, cancelling, discarding and dead-lettering jobs by filter are batch operation kinds too: `retry` (failed and cancelled jobs), `cancel` (available, scheduled, retryable, running and waiting jobs), `discard` (failed jobs), `move_to_dlq` (failed jobs, with an optional `reason`), `retry_from_dlq` and `purge_dlq` (dead-lettered jobs). Each applies a chunk of jobs per transaction, where `awa job retry-failed`, `awa job discard` and `awa dlq move` act on the whole set in one; `awa dlq retry-bulk` and `awa dlq purge` submit `retry_from_dlq` and `purge_dlq` operations. A filter naming a state the kind does not act on is refused. See [ADR-030](../adr/030-batch-operations/index.md#bulk-action-operations).

```bash
awa batch-ops preview --op-kind retry --filter '{"kind":"send_email","state":"failed"}'
awa batch-ops submit --op-kind retry --filter '{"kind":"send_email","state":"failed"}'
awa batch-ops submit --op-kind cancel --filter '{"queue":"imports","tag":"batch:42"}'
```

```python
operation = await client.submit_batch_operation(
    "move_to_dlq",
    spec={"reason": "triage"},
    filter={"queue": "billing"},
)
```

Batch-operation history is retained for `AWA_BATCH_OP_RETENTION_DAYS` days (default `90`). Use `awa batch-ops purge --before <timestamp>` for explicit cleanup of finalized operations.

## Queue and job-kind descriptors

Queues and job kinds can carry operator-facing metadata: display names, descriptions, owners, docs links, tags, and arbitrary JSON `extra`. This is separate from runtime scheduling config and drives the labels the admin UI / API surface.

The runtime catalogs and propagates these — see [Architecture → Descriptors And Runtime Liveness](../architecture/index.md#descriptors-and-runtime-liveness) for how sync, staleness, and drift detection work.

### Rust

```rust
use awa::{Client, JobArgs, JobKindDescriptor, QueueConfig, QueueDescriptor};

let client = Client::builder(pool)
    .queue("email", QueueConfig::default())
    .queue_descriptor(
        "email",
        QueueDescriptor::new()
            .display_name("Email")
            .description("Transactional outbound email")
            .owner("messaging")
            .tag("customer-facing"),
    )
    .job_kind_descriptor::<SendEmail>(
        JobKindDescriptor::new()
            .display_name("Send email")
            .description("Deliver a single transactional email"),
    )
    .register::<SendEmail, _, _>(handle_email)
    .build()?;
```

### Python

```python
client = awa.AsyncClient(database_url)

@client.task(SendEmail, queue="email")
async def handle(job):
    ...

client.queue_descriptor(
    "email",
    display_name="Email",
    description="Transactional outbound email",
    owner="messaging",
    tags=["customer-facing"],
)
client.job_kind_descriptor(
    "send_email",
    display_name="Send email",
    description="Deliver a single transactional email",
)

await client.start([("email", 8)])
```

Both surfaces must be called before `start()` / `build()`. Declaring a descriptor for a queue the client doesn't run is an error, so dead references show up at startup instead of silently producing stale rows.

## Maintenance leader election { #leader-election }

One runtime at a time is the maintenance leader. It promotes scheduled and retryable jobs, rescues stale heartbeats and expired deadlines and callbacks, rotates and prunes queue storage, cleans up retained rows and evaluates cron schedules. Leadership is a PostgreSQL session advisory lock: every runtime tries to take it, the one that does leads until its session ends, and the others retry.

| Setting | Default | Effect |
| --- | --- | --- |
| `ClientBuilder::leader_election_interval` (Rust) / `leader_election_interval_ms` (Python) | `10s` | How often a runtime that does not lead retries the lock. Lower values fail over faster. |
| `ClientBuilder::leader_check_interval` (Rust) | `30s` | How long the leader goes without a successful read on its lock session before it probes it. The leader reads the [prune control](../runtime-controls/index.md) there about every second and gives up leadership at once if the connection is gone; after three failed probes it gives up too. |
| `ClientBuilder::maintenance_leader` (Rust) / `maintenance_leader` (Python) | `true` | Whether the runtime contends for leadership at all. |

Any runtime can win the lock. A leader with no free pool connection for 10 seconds [hands over](../deployment/index.md#connection-pool-sizing). To keep leadership off some deployments, such as GPU or bulk workers whose pools are sized for their jobs, start them with `maintenance_leader(false)`:

```rust
let client = Client::builder(pool)
    .queue("bulk", QueueConfig::default())
    .register::<BulkExport, _, _>(handle_bulk_export)
    .maintenance_leader(false)
    .build()?;
```

```python
await client.start([("bulk", 8)], maintenance_leader=False)
```

A runtime started this way never tries the lock, even when it is the only runtime. Everything else it does is unchanged: it claims and executes jobs, heartbeats them, publishes runtime snapshots, reports runtime-control observations and syncs its own periodic job declarations to `awa.cron_jobs`, where whichever runtime leads evaluates them.

- **Keep at least one runtime that may lead.** With none live, nothing promotes scheduled or retryable jobs, rescues abandoned attempts or rotates queue storage; jobs that are already available still run. An opted-out runtime logs a warning when it sees no other live runtime that may lead, and records the count it sees as `awa.maintenance.leader_eligible_runtimes`. Every runtime records `awa.maintenance.leader_eligible` (`1` or `0`).
- **Register rescue follow-ups on the runtimes that may lead.** Rescue runs on the leader, so `Rescued` lifecycle hooks and `Rescued` enqueue specs fire from the leader's registrations. One registered only on an opted-out runtime never fires. This already holds for any runtime that is not leading; opting out makes it permanent.
- **Keep periodic job declarations identical across runtimes that declare the same name.** Every opted-out runtime writes its own declarations each `cron_sync_interval`, as the leader does. An unchanged declaration writes nothing, but two runtimes that declare one name differently, as during a rolling deploy that changes a schedule, overwrite each other until the old runtimes are gone.
- **Configure maintenance on the runtimes that may lead.** Settings that only the leader uses, such as retention, rescue intervals, per-queue retention overrides and the queue-storage prune lock timeout, have no effect on an opted-out runtime.
- **Reporting needs access to `awa.runtime_maintenance_eligibility`.** Migration v067 adds the table, which opted-out runtimes write to and `awa control status`, the admin API (`leader_eligible_instances`, and `maintenance_leader` per instance) and the admin UI read. The runtime role needs `SELECT, INSERT, DELETE` on it, which the default privileges in [Database roles](../security/database-roles/index.md#runtime-grants) grant. Without the grants, an opted-out runtime still never leads but is shown as eligible, and it logs a warning at startup. Runtimes from before the option always contend and are shown as eligible.

## Reliability timings: heartbeat, deadline, rescue

These knobs control **how fast a stuck or crashed handler is noticed and rescued**. They live on `ClientBuilder` (Rust) and `client.start()` kwargs (Python). Python kwargs end in `_ms`, e.g. `heartbeat_interval_ms=15000`.

### Heartbeat — detecting crashed workers

A running job updates a heartbeat row periodically while its handler is alive. If the heartbeat goes stale, the maintenance leader rescues the job. The rescued attempt counts against `max_attempts`: the job is re-enqueued while attempts remain, and otherwise fails or moves to the DLQ ([Poison jobs](../concepts/job-lifecycle/index.md#poison-jobs)). Three knobs participate:

| Knob | Default | What it does |
| --- | --- | --- |
| `heartbeat_interval` | `30s` | How often each running handler refreshes its heartbeat row. |
| `heartbeat_staleness` | `90s` | How long the row may go un-refreshed before the maintenance leader treats the job as crashed. |
| `heartbeat_rescue_interval` | `30s` | How often the maintenance leader scans for stale heartbeats. |

Pick them in this order:

1. **Decide your detection target.** "Crashes should be noticed within X seconds." That target is roughly `heartbeat_staleness + heartbeat_rescue_interval` in the worst case.
2. **Set `heartbeat_staleness` to at least `3× heartbeat_interval`.** The 3× rule absorbs scheduler hiccups, GC pauses, and the rescue scan's own jitter; tighter ratios produce false rescues. The builder logs a warning if you violate it.
3. **`heartbeat_rescue_interval`** can match `heartbeat_interval` for low-latency rescue, or be higher to reduce maintenance load on big fleets.

For a 5-second crash detection target: `heartbeat_interval=1s`, `heartbeat_staleness=4s`, `heartbeat_rescue_interval=1s`. For a 1-minute target with the cheapest possible maintenance: keep all the defaults.

A finished handler retains its result and retries durable finalization for up to 120 s
from the first finalize attempt when database writes are unavailable. This includes
pool-acquire timeouts and read-only-session errors during failover, as well as
connection errors. A writable endpoint and usable pooled connections are required
for recovery; changing DNS alone does not redirect existing read-only sessions.
The retry budget is independent of heartbeat staleness. Rescue uses the last
heartbeat or claim stamp, so it can become eligible before the 120 s expires;
the next rescue sweep or an attempt deadline may claim a newer lease first.
Keep handlers idempotent. Monitor `awa.completion.reconnect_retry` alongside
pool waits and database errors; a retry count does not prove recovery.

### Deadline — bounding a single attempt

Each queue has a `deadline_duration` (default `5m` on `QueueConfig`). At claim time the runtime stamps `now() + deadline_duration` onto the claim, and a maintenance scan force-closes attempts that pass it without completing. This bounds a single attempt's wall-clock time independently of heartbeats — if a handler is hanging, looping forever, or wedged in a sync wait, the deadline rescues it even if its heartbeat is fresh. A rescued attempt counts against `max_attempts` like a failed one, so a job that hangs every time ends in `failed` or the DLQ ([Poison jobs](../concepts/job-lifecycle/index.md#poison-jobs)).

A handler that ignores cancellation and is still running two `deadline_rescue_interval`s (one minute by default) past its deadline is dropped at its next `.await`, which returns its worker slot so the rescued retry can run. Code that never yields, such as a blocking call or a CPU loop on the async runtime, cannot be dropped and keeps its slot until it returns. A Python coroutine stops being awaited but keeps running on its event loop until it finishes.

A retry can therefore overlap the attempt it replaces. Rescue cancels the old attempt but does not wait for it to stop, so a handler that is slow to clean up after cancellation, such as a Python `TaskGroup` waiting for its tasks, can still be running when the retry starts. The old attempt can no longer complete the job, but its external side effects still happen, so make them idempotent.

| Knob | Default | What it does |
| --- | --- | --- |
| `QueueConfig.deadline_duration` (Rust) / `deadline_duration_ms` (Python dict form) | `5m` | Per-queue hard upper bound on one attempt. `Duration::ZERO` / `0` skips deadline rescue for that queue. |
| `ClientBuilder::deadline_rescue_interval` (Rust) / `deadline_rescue_interval_ms` (Python kwarg) | `30s` | How often the maintenance leader scans for expired deadlines. |

Receipts mode (the 0.6 default storage) supports both shapes: the deadline lands on the claim batch's shared `lease_claim_batches.deadline_at` and is rescued there for short claims, or carried onto `leases.deadline_at` if the claim materializes for a long-running attempt. See [Queue storage tuning](#queue-storage-tuning) and ADR-023.

### Callback timeout — bounding `wait_for_callback` { #callback-timeout }

If you suspend a handler with `wait_for_callback()` and the external system never resumes, a callback-timeout rescue brings the job back to ready (or DLQ if attempts are exhausted).

While it waits, the handler checks the callback's state after 200 ms, then at doubling intervals up to 5 seconds, so a resolved callback can take up to 5 seconds to be noticed. A cancel of the waiting job is still noticed within 200 ms.

| Knob | Default | What it does |
| --- | --- | --- |
| `ClientBuilder::callback_rescue_interval` | `30s` | How often the maintenance leader scans for `callback_timeout_at < now()`. The per-callback timeout itself is set when registering the callback in the handler. |

### Draining a backlog of abandoned claims { #rescue-backlog }

A runtime that is killed (OOM, `SIGKILL`, a lost node) leaves every attempt it had claimed open. On queue storage those open claims also stop the claim ring from rotating back into their slot, so a large backlog has to be rescued quickly, not 500 attempts per rescue interval.

Each stale-heartbeat, deadline or callback-timeout rescue therefore runs as a pass of batches. A batch scans a bounded claim window and rescues up to 500 attempts per source (lease rows and receipt claims) in its own short transaction. The pass keeps starting batches while a scan window or rescue batch came back full, until its time budget is spent or it has rescued `rescue_pass_max_rows`. While a backlog remains, the next pass of that kind runs one second later instead of after its interval, so a drain proceeds at up to about `rescue_pass_max_rows` attempts per second per rescue kind.

| Knob | Default | What it does |
| --- | --- | --- |
| `ClientBuilder::rescue_pass_budget` (Rust) / `rescue_pass_budget_ms` (Python kwarg) | `1s` | How long one pass keeps starting batches. Capped at half the rescue interval. `Duration::ZERO` / `0` keeps every pass to one batch. |
| `ClientBuilder::rescue_pass_max_rows` (Rust) / `rescue_pass_max_rows` (Python kwarg) | `5000` | How many attempts one pass rescues before it stops. Bounds the write burst (closures, retry rows, WAL, replica and CDC traffic), with up to one final batch beyond the cap. `0` keeps one batch per ordinary interval without early re-arms. |

In practice the database sets the rate, not the cap. The figures in this paragraph were measured on 0.6.16 with PostgreSQL 17, where each claim with a deadline has its own claim row; 0.7 writes those claims as compact batches, and the same drain has not been measured on it. A batch of 500 such claims spent about 0.1–0.2 s in its rescue statements and wrote about 0.3 MB of WAL for its closures, so a default pass took several batches before its second of rest. With default intervals, 1.6 million abandoned claims past their deadlines drained in about 17 minutes (1,600 a second), against about 33 a second (500 per kind per interval) without passes. Rescue kinds run one after another on the leader, not in parallel. Raising `rescue_pass_budget` towards its cap and `rescue_pass_max_rows` keeps rescue running for more of each second, but each pass holds the leader for its whole budget, so promotion, rotation and prune wait as long. After a large drain the rings take a minute or two to move past the slots the backlog pinned, while promotion admits the rescued retries.

How a pass chooses and paces its work:

- **Oldest claims first.** Batches visit claim slots from the oldest to the current one, because the ring cannot rotate back into the oldest slot until its claims are closed. Every fourth batch visits the other slots first, so a long drain of one slot does not starve the rest. A slot a batch found nothing in is skipped for the rest of the pass.
- **Stale-heartbeat acceleration uses runtime evidence.** A stale heartbeat cannot distinguish a dead runtime from a stalled one. Extra batches and early passes require every snapshot in `awa.runtime_instances` to be either fresh with its heartbeat loop alive or silent for at least `heartbeat_staleness`, with that condition observed for a full staleness window. Accelerated batches also require the claim's last heartbeat to precede the latest gone-runtime cutoff. The per-attempt staleness condition is unchanged.
  This is a bounded heuristic, not proof that an owner has exited. To expose an unconfirmed phase between fresh and gone, each runtime needs `3 × max(runtime_snapshot_interval, 1s) < heartbeat_staleness`. With 5-second snapshots and 12-second staleness, a stalled live runtime goes directly from fresh to gone; steady evidence may predate the stall, so acceleration can rescue its stale claims faster than the ordinary one-batch cadence. The leader must also sample frequently enough: gaps longer than half the staleness reset the evidence window, and short stalls between samples can be missed. The defaults (10-second snapshots, 90-second staleness, 30-second rescue interval) provide an unconfirmed phase; after a runtime stops reporting, acceleration usually begins after about 3–3.5 minutes. A new maintenance leader resets the evidence window. Deadline and callback rescues use their expired deadline and do not need owner evidence.
- **Retries retain their backoff.** Rescue bounds closures and retry writes per pass. Backoffs and promotion delays can make retries become due together; `rescue_pass_max_rows` does not cap the rate at which promotion admits them to the ready lanes.
- **Exhausted attempts are dead-lettered in the same batches.** On a DLQ-enabled queue an attempt rescued on its last try goes to the DLQ in its batch's transaction (reason `heartbeat_stale`, `deadline_exceeded` or `callback_timeout`), so a drain can move many jobs to the DLQ at once. `awa.job.dlq_moved` counts them by reason.

A pass holds the leader's recovery loop for up to its budget plus one batch, so promotion and the other rescues can wait about that long while a backlog drains. Ring upkeep and the hygiene branches run in two more loops ([ADR-051](../adr/051-maintenance-recovery-loop/index.md)). Claim prune still waits for the rescue batch holding its slot. Watch a drain with `awa.maintenance.rescue.pass_size` (attempts per pass, by `awa.rescue.kind` and `awa.rescue.pass_end`: `drained`, `time_budget`, `row_limit`, `owners_unconfirmed` or `error`) and `awa.maintenance.rescue.oldest_attempt_age` (the age of the oldest attempt the latest pass rescued, `0` when it rescued nothing). An `oldest_attempt_age` far above `heartbeat_staleness` or the queue's deadline means rescue is behind.

### Retention and cleanup

Retention depends on the storage path.

Queue storage is the worker engine: ordinary terminal history (`completed`, non-DLQ `failed`, and `cancelled`) is reclaimed by queue-ring prune after the matching ready segment is no longer live. Successful receipt completions can live in compact `receipt_completion_batches_*` rows; failed, cancelled, non-receipt, and wide terminal snapshots live in `done_entries_*`. Custom metadata, tags, errors, and unique-key state make a successful completion wide; Awa-owned provenance metadata from priority aging or queue/priority moves stays eligible for compact receipt completion. Both physical histories hydrate through `{schema}.terminal_jobs` while immutable job-body fields remain in the retained `ready_entries_*` row until queue prune reclaims the segment. Direct SQL against `done_entries` should therefore expect nullable body columns and should not assume all completed jobs are present there. Use `{schema}.terminal_jobs` for read-only SQL inspection.

Ready rows are not deleted for unclaimed cancellation, priority aging, or SQL compatibility deletes through `awa.jobs`. Those paths append to `{schema}.ready_tombstones_*`; claim treats tombstoned lanes as spent evidence, exact-count queries skip the tombstone ledger, and queue prune truncates it with the matching ready/done segment.

`failed_retention` is a retention floor for non-DLQ `failed` terminal rows in **both** storage engines: a failed terminal row stays retryable for at least `failed_retention` past the moment it failed. On the canonical compatibility path the floor is enforced by row cleanup leaving recent `failed` rows in place. In queue storage the floor is enforced by carry-forward at prune time: when a queue slot is reclaimed, `failed` rows still inside the floor are widened into self-contained terminal rows and re-inserted into the live segment before the old slot is truncated, so they survive rotation regardless of how fast the ring turns over. Failed rows that have aged past the floor are pruned; their count is recorded in `queue_terminal_rollups.pruned_failed_count` and surfaced as `QueueCounts.pruned_failed`, a cumulative, monotonic count of failed rows no longer retryable. See [ADR-032](../adr/032-failed-terminal-retention/index.md). `cancelled` rows are not held by the floor — cancellation is an explicit decision and cancelled rows are reclaimed with their segment.

`completed_retention` is canonical-only: it bounds how long completed jobs stay queryable on the compatibility path. Queue storage keeps ordinary completed terminal history in the rotating ring and reclaims it by queue-ring prune; use the queue-ring sizing and rotation knobs below to control how much remains queryable.

Retention also decides how long a unique key stays claimed. A job holds its key while it is retained in a state its `unique_states` names, so on queue storage the default options refuse a duplicate of a completed job only until prune reclaims it, on a busy queue within seconds. To refuse duplicates for a set time, use `InsertOpts::default().unique_for_period(UniqueOpts::default(), Duration::from_secs(3600))` in Rust or `unique_opts={"period": 3600}` in Python (seconds, or a `timedelta`). The key then stays claimed until the current window ends, even after the job is pruned. Windows are fixed and count from the Unix epoch: an hour runs from one UTC hour to the next. `by_period` only puts a number of your choosing in the key and holds nothing. See [ADR-057](../adr/057-unique-claim-lifetime/index.md).

DLQ rows are different: `dlq_entries` is a separate hold table and the maintenance leader deletes rows older than `dlq_retention` in bounded cleanup passes.

| Knob | Default | What it does |
| --- | --- | --- |
| `completed_retention` | `24h` | Canonical compatibility path only: how long completed jobs stay queryable before row cleanup deletes them. Queue storage reclaims completed history by queue-ring prune instead. |
| `failed_retention` | `72h` | Both engines: a non-DLQ `failed` terminal row stays retryable for at least this long past failure. Canonical enforces it by leaving recent failed rows in place; queue storage enforces it by carry-forward at prune time. Does not apply to `cancelled` rows or to the DLQ. |
| `dlq_retention` | `30d` | How long DLQ rows stay in `dlq_entries` before bounded cleanup deletes them. |
| `descriptor_retention` | `30d` | How long stale queue/kind descriptor catalog rows survive. |
| `cleanup_interval` | `60s` | How often the cleanup pass runs. |
| `cleanup_batch_size` | `1000` | Max rows deleted per pass. Raise for very high throughput; lower if you want gentler IO. |
| `dlq_cleanup_batch_size` | `1000` | DLQ-specific batch size. |
| `ClientBuilder::terminal_count_rollup_interval` (Rust) / `terminal_count_rollup_interval_ms` (Python kwarg) | `30s` | Queue storage only: how often maintenance folds pending `done_entries` terminal-count deltas for sealed queue slots into compact live counters. Exact reads include pending deltas and retained compact receipt batches, so this affects compaction/WAL pressure rather than correctness. |

## Queue storage tuning

Queue storage is the runtime engine in `0.6`, and most deployments can keep the defaults. Queue-storage tables live in the canonical `awa` schema; the main knobs are there for large fleets, very bursty queues, or operators who want to trade off the partition-reclaim window against rotation churn.

### Producer path choice

For bulk producers on queue storage, prefer direct queue-storage COPY: Python `enqueue_many_copy()` or Rust `QueueStorage::enqueue_params_copy()`. Those paths write straight into `ready_entries` / `deferred_jobs` and use the queue-storage enqueue heads directly. In 0.7, each ready or deferred write group uses array-backed INSERT below 2,048 rows and CSV COPY at or above that cutoff; the API and transactional enqueue semantics are unchanged.

`queue_stripe_count` (Python `queue_storage_queue_stripe_count`) is deprecated; [drain striped queues](../concepts/scaling-a-hot-queue/index.md#moving-off-queue-stripes) and leave it at `1`. Until then, give direct-copy producers the workers' stripe count. Striped workers also claim from the plain queue, so jobs from a producer with another count still run, but jobs with one `ordering_key` keep their order only when every producer uses the same count.

The SQL compatibility insert path (`insert`, `insert_many`, `insert_many_copy`, cron, follow-up jobs enqueued by handlers, and the Python equivalents) does not stripe: it writes the logical `queue`. Before 0.6.18 and 0.7.0-alpha.2, striped workers did not read that queue, so jobs inserted this way were never claimed when `queue_stripe_count` was above 1 ([#749](https://github.com/hardbyte/awa/issues/749)).

`insert_many_copy()` is the compatibility insert API. It is still useful when a caller needs the canonical insert surface, but in queue-storage mode it routes through the compatibility function rather than being the primary producer fast path.

### Terminal count rollup

Queue storage keeps exact terminal counts without updating mutable counter rows on the completion hot path. `done_entries` terminal inserts append positive rows to `queue_terminal_count_deltas_*`; retry, discard, DLQ move, and compatibility delete of `done_entries` rows append negative rows. Compact receipt completions do not write count deltas: exact count reads add retained `receipt_completion_batches_*` counts and subtract retained `receipt_completion_tombstones_*`.

A queue slot is one partition in queue storage's rotating ready/done ring. A sealed slot is no longer the current write slot, so maintenance can fold its terminal-count deltas without touching the active completion segment.

The maintenance leader folds pending `done_entries` deltas from sealed queue slots every `terminal_count_rollup_interval` (default `30s`) and processes at most four slots per tick. Rollup is MVCC-horizon aware: if another backend is holding a visible snapshot open, or is idle in a transaction with an assigned transaction id, maintenance leaves pending delta rows append-only and tries again on a later tick. Exact counts remain correct because they read folded counters, pending deltas, retained compact batches, compact tombstones, and permanent rollups.

Raising the interval reduces folded-counter churn but leaves more pending delta rows for exact reads to sum. Lowering it folds counters sooner, which can help if exact-count reads are frequent and the `done_entries` delta ledger is growing faster than maintenance drains it. Under long reader transactions, lowering the interval does not force rollup; the useful fix is to release the pinned snapshot or let queue prune reclaim the whole sealed segment. Compact receipt successes are already retained as compact batch rows, so this interval does not change their hot-path write count.

### Rust

```rust
let client = Client::builder(pool.clone())
    .queue("email", QueueConfig::default())
    .queue_storage(
        QueueStorageConfig {
            queue_slot_count: 16,
            lease_slot_count: 8,
            claim_slot_count: 8,
            ..Default::default()
        },
        Duration::from_millis(1_000),
        Duration::from_millis(1_000),
    )
    .claim_rotate_interval(Duration::from_millis(1_000))
    .prune_lock_timeout(Duration::from_millis(10))
    .build()?;
```

### Python

```python
await client.start(
    [("email", 8)],
    queue_storage_schema="awa",
    queue_storage_queue_slot_count=16,
    queue_storage_lease_slot_count=8,
    queue_storage_claim_slot_count=8,
    queue_storage_queue_rotate_interval_ms=1000,
    queue_storage_lease_rotate_interval_ms=1000,
    queue_storage_claim_rotate_interval_ms=1000,
    queue_storage_prune_lock_timeout_ms=10,
)
```

### What the knobs mean

| Knob | Default | What it controls |
| --- | --- | --- |
| `queue_slot_count` | `16` | Number of rotating ready, claim-attempt, tombstone, and terminal queue partitions. Together with queue rotation cadence and how quickly segments become prunable, this bounds ordinary terminal-history visibility in queue storage. Ready-backed terminal rows and claim-attempt evidence rely on the matching ready partition until queue prune reclaims the segment. |
| `lease_slot_count` | `8` | Number of rotating lease partitions, at most 1,000. From 0.7, a worker configured with more does not start |
| `claim_slot_count` | `8` | Number of rotating ADR-023 claim-ring partitions (`lease_claims`, `lease_claim_closures`, and `lease_claim_closure_batches` children). All three tables share the same `claim_slot` so each partition's claims and closure evidence are reclaimed together by `TRUNCATE`; compact closure batches also carry ready segment metadata so prune can prove sealed segments by counts and skip conservatively when counts do not prove closure. Each slot has tiny stale-rescue and deadline-rescue cursors in `claim_ring_slots`. |
| `queue_stripe_count` / `queue_storage_queue_stripe_count` | `1` | Number of physical stripes behind each logical queue. `1` is the normal unstriped path. Deprecated in 0.7 in favour of `enqueue_shards` and `PartitionedQueue` ([#752](https://github.com/hardbyte/awa/issues/752)); a value above `1` logs a warning. A direct queue-storage enqueue picks the stripe by `ordering_key`, else by unique key, else in rotation. Workers claim from every stripe and from the plain queue. Workers with a lower count do not read the higher stripes, so drain those before lowering the count. |
| `lease_claim_receipts` | `true` | Use the receipt-plane short path (claim writes compact attempt-emission range evidence into `ready_claim_attempt_batches` and receipt evidence into row-local `lease_claims` or compact `lease_claim_batches`; successful compact completion validates the returned receipt identity, writes `receipt_completion_batches` terminal history, and writes `lease_claim_closure_batches` closure evidence; non-success exits write explicit closures into `lease_claim_closures`; receipt tables are reclaimed by claim-ring prune, and attempt-emission evidence is reclaimed by queue-ring prune). Receipts mode supports per-claim deadlines: when `QueueConfig.deadline_duration > 0`, the claim writes `clock_timestamp() + interval` onto the batch's `lease_claim_batches.deadline_at` and the maintenance rescue path force-closes expired claims with a `'deadline_expired'` closure. Set to `false` to force every claim through the legacy `leases` materialization path. See ADR-023. |
| `queue_rotate_interval` | `1000ms` | How often ready/terminal segments rotate |
| `lease_rotate_interval` | `1000ms` | How often lease segments rotate |
| `claim_rotate_interval` | matches `queue_rotate_interval` | How often the ADR-023 claim-ring rotates. Set with `ClientBuilder::claim_rotate_interval` (Rust) or `queue_storage_claim_rotate_interval_ms` (Python). Test harnesses sometimes set this to a long interval to pin claim-ring layout for deterministic count assertions. |
| `prune_lock_timeout` | `10ms` | Base PostgreSQL lock wait for ring prune and terminal-delta rollup. Queue and claim prune retry exclusive locks with increasing waits. Set with `ClientBuilder::prune_lock_timeout` (Rust) or `queue_storage_prune_lock_timeout_ms` (Python). Must be positive and at most `2147483647` ms. See [ring prune stays blocked under claim load](../troubleshooting/index.md#ring-prune-stays-blocked-under-claim-load). |
| `ring_rotation_cadence` | 5 s / 2 MiB target / 256 rows / 60 s | A non-empty slot becomes eligible after `min_slot_age` since the first non-empty observation once it holds `min_slot_rows`, when `target_slot_bytes` is reached, or after `max_slot_age` regardless of rows (so a trickle of writes neither seals a nearly empty slot every window nor keeps one open indefinitely). Python: `queue_storage_rotate_min_slot_rows`, `queue_storage_rotate_max_slot_age_ms`. Counts total physical storage, including indexes and TOAST. Empty slots bypass the cadence. The minimum age uses a monotonic clock and resets on an empty observation or leader change; `max_slot_age` also counts from when the slot opened on the database clock, so a leader change does not restart it, except under compat (pre-flip) authority when an older rotator left no ledger row for the slot. `max_slot_age` makes a slot eligible to seal; the busy and reuse checks still decide when it is reclaimed. Configure with `ClientBuilder::ring_rotation_cadence` (Rust) or `queue_storage_rotate_min_slot_age_ms` / `queue_storage_rotate_target_slot_bytes` (Python). A zero byte target disables the size trigger, a zero `min_slot_rows` disables the row floor, and a zero `max_slot_age` disables the ceiling. A row floor needs a size target or a ceiling, and a queue-storage client refuses to build without one, because lease rows are deleted as attempts finish and a lease slot may never reach the floor. A zero `min_slot_age`, or `RingRotationCadence::EAGER`, permits sealing on every tick whatever the other settings. The target is sampled and does not bound retained storage. |

Rust builder overrides for cadence, claim rotation interval and prune lock timeout may be set before
or after `queue_storage`; reconfiguring storage preserves those overrides. With
no claim interval override, the claim ring uses the queue decision interval.

Slot counts are fixed when a schema is created: 16, 8 and 8 in the default `awa` schema, or your choice in a [custom schema](../queue-storage-substrate/index.md#default-and-custom-schemas). A runtime configured with other counts refuses to start.

Use the defaults unless you have a reason not to:

- Increase `queue_slot_count` if queue partitions stay unprunable for too long because readers, active leases, or pending ready rows keep old segments live.
- Increase `lease_slot_count` if lease churn is high enough that dead tuples in the lease ring stop collapsing promptly.
- Increase `claim_slot_count` if the rotation cadence (`claim_rotate_interval`) plus the slot count combine to a partition retention window shorter than your longest in-flight zero-deadline short job; running out of empty slots forces `rotate_claims` to return `SkippedBusy` and the receipt-plane churn falls back onto a smaller working set of partitions.
- Leave `queue_stripe_count` at `1`. It is deprecated ([#752](https://github.com/hardbyte/awa/issues/752)); for a hot queue, use `enqueue_shards` or `PartitionedQueue` instead (see [Scaling a hot queue](../concepts/scaling-a-hot-queue/index.md)). Deployments already using it should [drain the stripes](../concepts/scaling-a-hot-queue/index.md#moving-off-queue-stripes).
- Start with the default `prune_lock_timeout`. Each acquisition gets a separate timeout. Queue prune doubles the exclusive wait up to 310 ms and claim prune up to 320 ms. A longer base takes precedence. If the base is below 310 ms, queue prune can retry twice at the ceiling after a segment timeout or a busy child, with reader gaps of 310 and 450 ms. Queue prune waits only on `ready_segments` during partition locking. The other seven partitions use `NOWAIT` in both phases. A conflict during the writer freeze ends the prune. During the exclusive upgrade, prune asks for a busy child up to four more times over about 40 ms while it holds the segment, then gives up that attempt. Prune releases all exclusive partition locks before the gap and starts again at the segment. Increasing the timeout does not make a `NOWAIT` request wait.
- The default queue waits are 10, 20, 40, 80, 160, 310, 310 and 310 ms. The gaps are 10, 10, 10, 20, 40, 310 and 450 ms. On one continuously contended segment this adds up to 1,240 ms waiting and 850 ms between attempts, excluding database and scheduling overhead. A reader queued behind an exclusive request can start when that request times out. The writer freeze stays in place across retries, so a writer to the sealed slot can wait through several attempts. Check claim p99 alongside successful prunes.
- Keep the longest wait below `deadlock_timeout` and allow room under any enabled `statement_timeout`. Claim prune can wait separately for four partitions in one statement (up to 1,280 ms of lock waits by default). Startup warns if either budget reaches the corresponding PostgreSQL setting. Neither budget bounds the whole prune. Statement cancellation counts as an error.
- Check `awa_maintenance_prune_attempts_total` by ring and outcome. A `blocked` prune rolls back and retries on a later tick. If `pruned` stops advancing, look for long transactions before increasing the timeout. A `skipped_active` outcome names the data keeping the slot live in `awa_ring_reason`. Repeated active skips can lead to `backed_off`.
- Consider increasing rotation intervals before raising `prune_lock_timeout`: longer intervals can reduce how often prune requests exclusive locks, while a longer timeout lets each request wait longer. Confirm the effect with workload measurements. This does not apply when overlapping claims keep prune `blocked`; see [ring prune stays blocked under claim load](../troubleshooting/index.md#ring-prune-stays-blocked-under-claim-load).
- Decrease rotation intervals to tighten dead-tuple bounds at the cost of more frequent rotate/prune work.

Longer rotation intervals accumulate more work in each slot. `queue_rotate_interval` is how often the leader decides whether to rotate, not how long a slot stays open: a non-empty slot rotates at the first decision after a `ring_rotation_cadence` gate passes, so with the default cadence it stays open about 5 s once it holds 256 rows, less if it reaches 2 MiB first, and up to 60 s under a trickle of writes. Only with `RingRotationCadence::EAGER` does the slot rotate on every decision. At a steady enqueue rate, ready rows per queue slot are roughly the enqueue rate multiplied by that rotation period; retries and blocked recycling can increase the retained footprint. Budget for larger partitions and indexes. Queue-ring history becomes coarser and generally spans about `queue_slot_count` rotation periods; active or blocked slots can retain it longer. The independent `claim_rotate_interval` changes claim-evidence retention, not completed-job history in the ready/terminal ring.

A longer interval does not remove the locks required by each prune.

### Sharding the enqueue head per queue

Each queue's `awa.queue_meta.enqueue_shards` (default `1`, range `1..=64`) governs how many independent enqueue head rows the queue has. With the default value, the queue uses a single head row and the ordering contract is strict FIFO per `(queue, priority)` — identical to v016.

Raising `enqueue_shards` is a **semantic mode switch**, not a hidden performance knob. The queue's contract becomes **partitioned FIFO** — strict order within `(queue, priority, enqueue_shard)`, no order promised across shards. It is the same kind of decision as choosing SQS Standard over SQS FIFO, raising Kafka partition count, or using Pub/Sub ordering keys.

```sql
-- Opt a contended queue into 4 shards.
INSERT INTO awa.queue_meta (queue, enqueue_shards)
VALUES ('my_hot_queue', 4)
ON CONFLICT (queue)
DO UPDATE SET enqueue_shards = EXCLUDED.enqueue_shards;
```

Use an upsert rather than a plain `UPDATE`: the first enqueue can create queue-storage lane rows before an operator-owned `queue_meta` row exists, so a plain `UPDATE` may quietly affect zero rows.

A 16-producer same-queue reference sweep measured 1.0× / 1.60× / 2.75× / 3.69× at S=1/2/4/8. Application authors who need per-key FIFO at S>1 (per-customer, per-order, per-account) pass `InsertOpts::ordering_key` (Rust) or `ordering_key=...` (Python) on insert — jobs sharing the key always land on the same shard regardless of which producer batch emitted them.

Observability: the `awa.job.claimed` OTel counter carries an `awa.enqueue.shard` attribute on the queue-storage claim path. Dashboards can sum by that attribute to confirm the claim ordering is rotating fairly across shards.

Lowering the value never strands jobs: workers still claim the jobs on shards above the new count. Changing the value in either direction moves ordering keys to different shards, so a key's jobs enqueued before and after the change can run out of order until the older ones drain. Producers that enqueue directly into queue storage cache the count and read the new value only after a restart; the SQL insert path reads it on every insert. See [ADR-025](../adr/025-sharded-enqueue-heads/index.md) for the full design and contract.

### Hot-Queue Claim Control

Queue storage also uses a bounded-claimer control plane (`queue_claimer_state` / `queue_claimer_leases`) so not every replica hammers a hot queue's claim path at once. In 0.7, each instance may reuse its claimer lease and target check for up to 250 ms, bypassing the cache within one second of lease expiry. Target reductions constrain new acquisition; existing owned slots remain valid. These are coordination hints: job ownership still comes from the database claim transaction. Reset clears the local cache after truncating the coordination leases. For a single hot queue, raising `QueueConfig.claimers` lets one runtime run multiple dispatcher/claimer loops while still sharing the queue's `max_workers` / `min_workers` permits.

Keep `claimers` modest. In the hot-queue reference shape, `enqueue_shards = 4` is the change that turns overload into bounded end-to-end throughput; raising `claimers` to `4` increases transaction pressure and worsens tail latency in that shape. For extreme single-queue workloads, raise `enqueue_shards` first when the ordering contract allows partitioned FIFO. Benchmark `claimers = 2` or `4` only for a workload-specific reason, and judge the result by durable completion rate, p99 end-to-end latency, queue depth, WAL bytes per completed job, transaction commits per completed job, and dead tuples. Lower `claim_batch_size` from `512` for small or latency-sensitive queues; raise claimers only with workload-specific evidence.

Queue storage defaults `AWA_COMPLETION_SHARDS` to `1` for ordinary runtimes and `4` when the configured runtime worker capacity is at least `512` (`8` on canonical storage). Extra completion flushers can improve large single-process shapes, but they also multiply terminal-write contention across a worker fleet. Override this only after measuring the same north-star metrics for the target topology.

`AWA_COMPLETION_BATCH_SIZE` defaults to `512` and `AWA_COMPLETION_FLUSH_MS` defaults to `1`. A completion shard writes its batch when it holds `AWA_COMPLETION_BATCH_SIZE` attempts or `AWA_COMPLETION_FLUSH_MS` after the first of them arrived, whichever comes first. The queue-storage short-job path fuses receipt closure and terminal insertion into one statement, so the lower flush interval reduces the worker capacity tied up waiting for durable completion while the batch size still amortises the claim/complete path under load. That pairing is what moves the lower WAL budget into durable throughput.

A runtime lets at most the larger of its worker capacity and `2 × AWA_COMPLETION_BATCH_SIZE × AWA_COMPLETION_SHARDS` finished attempts wait for their completion to commit: 1,024 with the queue-storage defaults below 512 workers. Each attempt's lifecycle hooks run within that allowance. A handler that finishes while it is used up keeps its worker slot until a completion commits, so a runtime whose completions or hooks fall behind claims more slowly instead of holding the backlog in memory. Each waiting attempt holds its job, payload included; for large payloads, lower `AWA_COMPLETION_BATCH_SIZE` to lower the bound in proportion.

For very high-throughput no-op queues, size `max_workers` for durable completion latency, not handler CPU alone. The `10k/s` offered-rate reference shape needs 1,024 in-flight worker permits to absorb the load consistently; real jobs with non-trivial handler time need workload-specific sizing.

The terminal write path is already narrow for running/waiting jobs: successful receipt completions use compact `receipt_completion_batches_*` rows, and other retained terminal facts use `done_entries_*` without duplicating immutable ready body fields when the ready row is still retained. Both surfaces hydrate through `terminal_jobs`, so the default completion settings stay conservative without giving up durable terminal history.

## Live tuning: per-queue runtime overrides

The dispatch knobs can be changed on a **running fleet** ([ADR-038](../adr/038-queue-runtime-overrides/index.md)) — no restart:

```console
$ awa queue overrides set email --poll-interval-ms 1000 --claim-batch-size 64
$ awa queue overrides show email
$ awa queue overrides clear email
```

Overridable: `poll_interval`, `claim_batch_size`, `rate_limit` and its burst, `fleet_rate_limit` and its burst, and `deadline_duration` (must stay on the same side of zero — the claim mode is fixed at startup). A rate override enables a limit on a queue built without one, and clearing it removes the limit again. Retuning keeps the tokens a bucket holds, capped at the new burst, so it never grants a fresh burst. Semantics: the builder value is the default, a set override wins, clearing reverts. `set` replaces the whole override state, so `show` first when adjusting a single knob. Each worker reads the overrides of all its queues in one query every 10s (`AWA_OVERRIDE_REFRESH_MS` tunes it) and applies changes as soon as it reads them.

To throttle a queue during an incident:

```console
$ awa queue overrides set email --fleet-rate-limit 50 --reason "provider 429s" --by alice
$ awa queue overrides show email
```

Every write records who made it and why, and advances the queue's override revision. `show` prints the overrides, who last changed them, and how many of the live runtimes report the current revision applied, with each runtime's share and the rate it enforces. `--json` prints the same as JSON.

## Worker health listener

Set `AWA_HEALTH_ADDR` (or `ClientBuilder::health_addr`) to serve `GET /healthz` and
`GET /readyz` from the worker runtime for infrastructure probes:

```bash
AWA_HEALTH_ADDR=0.0.0.0:8321
```

Port `0` binds an ephemeral port (read it back with `Client::health_listener_addr()`).
Unset means no listener. Endpoint semantics, response fields, and Kubernetes probe
examples live in [Deployment](../deployment/index.md#health-checks); `awa health` covers
probe-less environments from the CLI.

## Distributed tracing

When a producer enqueues inside an OpenTelemetry span (any `tracing` span under a
`tracing-opentelemetry` layer), awa captures the W3C `traceparent` into the job's
metadata under the reserved `awa:traceparent` key and reconnects it at execution
([ADR-039](../adr/039-trace-propagation/index.md)):

- **First attempt** — the `job.execute` span joins the producer's trace as a
  remote child: enqueue → execute reads as one trace.
- **Retries** — each retry starts a fresh root trace carrying a span *link*
  back to the enqueue site, so a job retried hours later doesn't stretch the
  original trace across its backoff schedule or inherit its sampling decision.

Both sides carry OTel [messaging semantic conventions](https://opentelemetry.io/docs/specs/semconv/messaging/)
(`messaging.system = "awa"`, producer/consumer span kinds, `send {queue}` /
`job.execute {kind}` names). To propagate onward from a Rust handler
(outgoing HTTP headers), use the ambient context —
`awa_model::trace::current_traceparent()` — so downstream spans nest under
the execution span; `ctx.traceparent()` (Rust) and `job.traceparent`
(Python) return the stored *enqueue-site* context for inspection or for
continuing the trace where no ambient context exists.

### Worker-side traces

The dispatcher's own poll and the heartbeat tick are **`debug`-level root
spans** — `receive {queue}` (consumer kind, with the messaging attributes and
`messaging.batch.message_count`) and `heartbeat.tick`. Neither loop is
instrumented as a whole: a span covering a loop that lives as long as the worker
never closes, and every child accumulates under it until the trace exceeds what
a backend will accept ([#449](https://github.com/hardbyte/awa/issues/449)).

They are `debug` rather than `info` because they tick whether or not there is
work: at the default 200 ms `poll_interval`, an info-level poll span would open
~5 traces/s per queue-claimer, nearly all of them recording "claimed nothing".
A pipeline filtering at `info` — the usual production setting — creates neither
span, and nothing is allocated or exported. Raise your filter to `debug` for the
dispatcher target when you want them.

What you keep either way: empty and non-empty polls alike are counted by
`awa.dispatch.empty_claims` and timed by the claim-duration histogram, which are
metrics and unaffected by span filtering. With no poll span at `info`, a job
enqueued *without* trace context executes under its own root span instead of
nesting into the poll that claimed it; a job carrying `awa:traceparent` still
joins its producer's trace as before.

Capture costs well under a microsecond per enqueue and is on by default;
`AWA_TRACE_CAPTURE=off` disables ambient capture process-wide (Rust and
Python alike). Python producers are captured at the binding layer whenever
`opentelemetry-api` is importable, and Python handlers get the job's trace
context attached as their ambient OpenTelemetry context — see the
[Python guide](../getting-started-python/index.md#distributed-tracing). An explicit
`metadata["awa:traceparent"]` supplied at enqueue always wins — that is also
the participation path for SQL-native producers.

## Dead Letter Queue

The DLQ is the **separate, durable hold-table for jobs that exhausted retries or hit a non-retryable terminal failure**. Without it, terminal failures live in ordinary queue-storage `done_entries_*` partitions and are reclaimed when queue-ring prune can safely truncate their segment. With DLQ enabled, those rows land in `dlq_entries`, are visible to the admin UI / API as a discrete backlog, and can be retried or purged by an operator.

### When to enable

- **Enable DLQ for queues whose terminal failures need an operator decision.** Payment, notification, billing — anything where you'd rather a human triages a failure than have the job silently age out.
- **Leave DLQ disabled for high-throughput queues whose failures are fire-and-forget.** Logging, telemetry, ETL retries that get re-driven from upstream — accumulating dead rows here is just storage cost.
- **Default to disabled** unless you've decided either way; the builder's `dlq_enabled_by_default` is the global switch and `queue_dlq_enabled` is the per-queue override.

### Configuring

```rust
use std::time::Duration;

let client = Client::builder(pool.clone())
    .dlq_enabled_by_default(true)            // default for every queue
    .queue_dlq_enabled("metrics_flush", false) // exception: this one stays off
    .dlq_retention(Duration::from_secs(60 * 60 * 24 * 30))  // 30 days
    .dlq_cleanup_batch_size(1000)
    .build()
    .await?;
```

DLQ policy is per-queue, not per-job-kind. If you need a single queue to handle some kinds with DLQ and some without, split them onto two queues (the same shape recommended for [worker scope by kind](#targeting-specific-job-kinds-within-a-queue)).

Per-queue retention overrides go through `RetentionPolicy.dlq` on `queue_retention(queue, policy)` — handy if one queue's failures need to live longer than the global `dlq_retention`.

### Operator workflow

Once DLQ is on, operators interact with it through:

- **Web UI** — Dead letters page (and a Dead letters tab on each queue) with retry, purge, and per-row failure detail.
- **CLI** — `awa dlq list`, `awa dlq retry <id>`, `awa dlq purge`.
- **REST** — `/api/dlq/*` endpoints (same actions as the UI).
- **Python / Rust** — `client.dlq_*` admin methods for programmatic retry / purge.

Queue-policy declaration is still a runtime-side concern; the UI / API report state but don't toggle DLQ on/off (that's a code-level decision so it doesn't drift between deployments). See [ADR-020](../adr/020-dead-letter-queue/index.md).

## CLI and `awa serve`

The CLI resolves its database target in this order: `--database-url` > `--context`/`AWA_CONTEXT` > the `DATABASE_URL` environment variable > `default_context` from the config file (see [Named contexts](#named-contexts) below). The resolved target is echoed, password-stripped, to stderr before any command acts. All subcommands except `serve` use a single database connection.

`awa serve` starts the admin UI and API. It has its own connection pool and response cache, configurable via CLI flags or environment variables:

```
awa serve --pool-max 10 --cache-ttl 5
```

Every flag has a corresponding `AWA_*` environment variable (shown in `--help`):

| Flag | Env var | Default | Purpose |
| --- | --- | --- | --- |
| `--pool-max` | `AWA_POOL_MAX` | `10` | Max database connections |
| `--pool-min` | `AWA_POOL_MIN` | `2` | Min idle connections |
| `--pool-idle-timeout` | `AWA_POOL_IDLE_TIMEOUT` | `300` | Idle connection timeout (seconds) |
| `--pool-max-lifetime` | `AWA_POOL_MAX_LIFETIME` | `1800` | Max connection lifetime (seconds) |
| `--pool-acquire-timeout` | `AWA_POOL_ACQUIRE_TIMEOUT` | `10` | Connection acquire timeout (seconds) |
| `--statement-timeout` | `AWA_STATEMENT_TIMEOUT` | `60` | Longest any one UI statement may run (seconds); `0` leaves the server's setting |
| `--cache-ttl` | `AWA_CACHE_TTL` | `5` | Dashboard query cache TTL (seconds) |

### Abandoned requests

When a browser closes a tab or a proxy times out, Postgres keeps running the request's query, and holds its pool connection, until the statement timeout ends it. On Postgres 14 and later the pool also sets `client_connection_check_interval`, so a query stops within 5 s when its connection closes, for example when `awa serve` restarts. Raise `--statement-timeout` if a bulk action from the UI, such as purging a very large DLQ, needs longer.

When long reads keep ring prune blocked, the leader holds back new ones, waits up to 30 s for those in progress, then prunes. If it logs `Admin reads outlasted the wait for a gated ring prune` often, set `--statement-timeout` below 30 s.

### Dashboard cache

The cache deduplicates repeated poll requests — multiple browser tabs or rapid refresh cycles within the TTL window hit memory rather than the database. The frontend polling interval is derived from the cache TTL (minimum 5s) and served via `/api/capabilities`, so clients automatically back off to match the server's refresh rate.

If you're connecting to a read replica, increase `--cache-ttl` to reduce load. The dashboard will feel slightly less real-time but won't overwhelm the replica.

### Read-only mode

`awa serve` disables mutation endpoints (retry, cancel, pause, drain) whenever the server is running in read-only mode. `/api/capabilities` reports `read_only: true` and the frontend shows the corresponding actions disabled, with the reason. Mutation requests against a read-only server return `503 Service Unavailable` with a clear error body.

There are two ways to opt in:

| Mode | Trigger | When to use |
| --- | --- | --- |
| Auto-detect (default) | Server probes `current_setting('transaction_read_only')` on startup | Pointed at a read replica or a Postgres role without write grants |
| Forced | `--read-only` flag or `AWA_READ_ONLY=1` env var | Writable DB but you want mutations off — incident read-outs, shared debugging instances, less-trusted public UI sessions |

```bash
# Auto-detect (current behaviour)
awa --database-url "$DATABASE_URL" serve

# Explicit — force read-only regardless of DB privileges
awa --database-url "$DATABASE_URL" serve --read-only

# Same via env var
AWA_READ_ONLY=1 awa --database-url "$DATABASE_URL" serve
```

Once forced, there is no way for a frontend user to flip back to writable without restarting the server — that's the whole point.

### Instance identity

The UI is single-backend by design — run one `awa serve` per database ([#437](https://github.com/hardbyte/awa/issues/437)). When you operate several databases (say Cloud SQL and AlloyDB production instances), give each UI a name so open tabs — and mutation targets — are distinguishable at a glance:

```bash
awa --database-url "$AWA_CLOUDSQL_URL" serve \
  --instance-name cloudsql-prod \
  --instance-color '#0ea5e9' \
  --peer alloydb=https://awa-alloydb.internal
```

| Flag | Env var | Purpose |
| --- | --- | --- |
| `--instance-name` | `AWA_INSTANCE_NAME` | Name rendered in the header badge and browser tab title |
| `--instance-color` | `AWA_INSTANCE_COLOR` | Accent color (CSS hex, e.g. `#0ea5e9`) tinting the header badge and favicon |
| `--peer NAME=URL` (repeatable) | — | Plain links to peer Awa UIs in the header — a zero-data-plane "switcher" |

![Awa UI with an instance identity configured: tinted header badge naming the instance, a peer link beside it, and the instance name in the tab title](../images/awa-ui-instance-identity.png)

The identity is exposed via `/api/capabilities` (`instance_name`, `instance_color`, `peers`). There is deliberately no multi-database mode: every identifier in the UI (job ids, queue names, kinds) is database-scoped, so a merged view would need a backend qualifier on every route and mutation — and would double the consequence of a mis-click. Two labeled tabs fail into confusion; one merged UI fails into mutating the wrong production database.

If peers are reachable from less-trusted networks, pair this with read-only mode (above) so instance links don't encourage exposing writable UIs.

### Named contexts

Operating several Awa databases from one workstation with a bare `DATABASE_URL` is a foot-gun: nothing tells you *which* database `awa migrate` or `awa dlq purge` is about to hit. Named contexts ([#437](https://github.com/hardbyte/awa/issues/437)) fix that with a kubectl-style config file at `~/.config/awa/config.toml` (override with `$AWA_CONFIG`; `$XDG_CONFIG_HOME` is honored) — but deliberately **without** a sticky "use-context" for mutations, because a sticky current context is exactly how people mutate the wrong production cluster:

```toml
default_context = "cloudsql"   # honored by read-only commands only

[contexts.cloudsql]
url_env = "AWA_CLOUDSQL_URL"   # indirection: no secret in the file
production = true

[contexts.alloydb]
url_env = "AWA_ALLOYDB_URL"
production = true

[contexts.local]
url = "postgres://postgres:test@localhost:15432/awa_test"
```

Each context sets exactly one of `url` (inline) or `url_env` (the named environment variable is read at resolution time — fits Cloud SQL / AlloyDB IAM connector auth, and keeps secrets out of the file). If a plaintext `url` embeds a password and the file is group/other-readable, the CLI warns and suggests `chmod 600` or `url_env`.

Resolution order: `--database-url` > `--context`/`AWA_CONTEXT` > `DATABASE_URL` env > `default_context`. Three safety rules carry the weight:

1. **Read/write asymmetry.** Read-only commands (`job list`, `queue stats`, `dlq depth`, `health`, `storage status`, …) may fall back to `DATABASE_URL` or `default_context`. Mutating commands (`migrate`, storage transitions and flips, `dlq retry`/`purge`/`move`, `queue drain`/`pause`, `batch-ops submit`, `cron remove`, and every other write) require an explicit `--context` or `--database-url` whenever more than one context is defined.
2. **Target echo.** The password-stripped target is printed to stderr before any command acts: `target: context 'alloydb' [production] — postgres://app@10.0.0.9:5432/awa`.
3. **Production gate.** Mutating commands against a context marked `production = true` prompt for interactive y/N confirmation; pass `--yes` for automation (a non-interactive stdin without `--yes` refuses rather than hanging).

Inspect the config with `awa context list` (marks the default and production contexts, shows password-stripped targets) and `awa context show [name]`. With no config file, behaviour is unchanged: `--database-url` and `DATABASE_URL` work exactly as before.

## Next

- [Deployment guide](../deployment/index.md)
- [Migration guide](../migrations/index.md)
- [Troubleshooting](../troubleshooting/index.md)


## Owner-scoped periodic reconciliation

Default `periodic()` registration is additive: removing code does not remove
its database schedule. Opt in only when a client declares an owner's **complete**
desired set. Owners are stable deployment identifiers; revisions are opaque
release labels. Schedule names remain globally unique across owners.

```rust
use awa::PeriodicReconciliation;
use std::time::Duration;

let ownership = PeriodicReconciliation::authoritative(
    "billing-workers", "release-2026-09", Duration::from_secs(60),
)?;
// Client::builder(pool).periodic_reconciliation(ownership).periodic(invoice)
```

```python
client.periodic_reconciliation("billing-workers", "release-2026-09", grace_seconds=60)
client.periodic("invoice", "0 9 * * *", Invoice, Invoice(...))
```

Calling `periodic_reconciliation` with no schedules deliberately declares an
empty complete set. Omitting it never authorizes retirement. Rust validates the
configuration at construction/build; Python rejects invalid owner, revision,
and grace values when configured. Both fail startup on foreign ownership
conflicts. Existing unowned schedules require explicit adoption. A retired name
owned by this deployment allows startup but stays inert and appears as an
`ownership_or_retirement_conflict` until explicitly restored.

Every runtime reports capability. Authoritative runtimes also publish a hash of
the complete normalized definitions, including args/metadata, independently of
leadership. Identical manifests are stored once per owner/hash. New names can
be inserted during a rollout, but existing definitions change in one batch only
when fresh, capable runtimes agree on one manifest with no ownership or retirement
conflicts. Definition updates do not wait for retirement grace. Mixed revisions
retain the last agreed definitions rather than alternating on each heartbeat.
Unchanged snapshots do not rewrite the schedule table. The leader checks all owners every cron sync pass
(60 seconds), using only database evidence.

Automatic retirement requires a fresh capable fleet, at least one live
complete declaration, a common manifest, and agreement through every
participant's grace period. Freshness uses database time and the larger of
30 seconds or three runtime snapshot intervals. A brief conflicting declaration
resets the grace clock even between leader passes. Evidence gaps reset it too.
Zero live declarations never decommission an owner. Grace is not a guarantee of
instant retirement: the next leader sync pass applies the decision.

```bash
awa cron plan billing-workers
# Optional JSON array of full PeriodicJob definitions; does not publish it:
awa cron plan billing-workers --manifest desired-schedules.json
awa cron adopt invoice billing-workers                 # preview
awa cron adopt invoice billing-workers --apply         # explicit adoption
awa cron adopt invoice new-owner --expected-owner billing-workers --apply
awa cron retire invoice                               # preview
awa cron retire invoice --apply
awa cron retire-owner billing-workers --apply          # explicit decommission
awa cron restore invoice --apply
awa cron restore-owner billing-workers --apply          # restore all retired owned names
```

Owner operations print JSON and default to dry-run; `--apply` commits after
rechecking current state. `--actor` records an operator label. Plan output reports
additions, updates, retirement candidates, conflicts, blocking instances,
revision/hash evidence, agreement time, and remaining grace. Blocker codes are
`unsupported_runtime_protocol`, `zero_live_declarations`,
`mixed_desired_manifests`, `ownership_or_retirement_conflict`, `grace_period`, and
(for an unpublished preview) `manifest_not_published`.

Retired rows remain indefinitely and cannot fire automatically or through the
current manual-trigger API. Old additive UPSERTs cannot resurrect them. Restore
is explicit and sets the next-fire boundary to database time; it does not replay
retired time as a catch-up pause would. Pause remains independent and survives
restore. Already accepted jobs, their retries and DLQ entries continue normally.
`cron remove` remains available for unowned, non-retired schedules; owned or
retired rows must use lifecycle operations so their tombstones survive.

Python exposes `cron_reconciliation_plan(owner)` and
`cron_owner_action(action, actor="python", apply=False)` on async and sync
clients. The action object uses `action: adopt | retire | retire_owner | restore | restore_owner`,
with `name` or `owner_id`; adoption also supplies `expected_owner` (null for
unowned). Async methods are awaited.

Read-only plans use a consistent committed snapshot without acquiring the
evidence writer lock. Apply always rechecks under that lock. Operator actions
reset agreement only for the affected owner(s); transfers reset both sides.
Unowned retired registrations are quiet skips.

Metrics: `awa.cron.reconciliation.decisions` counts decisions with a bounded
`outcome` label (a blocker code or `converged`); `awa.cron.retired` counts
automatically retired schedules. Owner/revision/instance details are in plans
and structured logs, not unbounded metric labels.

Authoritative clients prepare the canonical manifest once when built and share it
across snapshot reports. Repeated publication sends the stored hash; unchanged
manifest bodies are neither re-encoded under the protocol lock nor rewritten.
