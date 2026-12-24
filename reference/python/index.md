> For the complete AWA documentation index, see [`llms.txt`](../../llms.txt).

# Python API

Install `awa-pg` for the Python clients and worker runtime:

```bash
uv add awa-pg
```

The package ships type information for its public surface. This page is a map; use Python help and your editor against the installed version for exact signatures.

## Clients

`awa.AsyncClient`
: Async migrations, workers, enqueue, admin queries, callbacks, and graceful shutdown.

`awa.Client`
: Synchronous counterpart for scripts, workers, and producers.

`awa.RawClient`
: Lower-level access when an application needs untyped job operations.

`awa.PartitionedQueue`
: Deterministic routing across physical queues for a partitioned logical queue.

## Settings of `start()`

`client.start()` takes the settings of Rust's `ClientBuilder` as keyword arguments, with the unit in the name. Leave one out to keep the default. [Configuration](../../configuration/index.md) explains what each does.

| Python | Setting |
| --- | --- |
| `poll_interval_ms` | `poll_interval`, for every queue |
| `promote_interval_ms` | `promote_interval` |
| `heartbeat_interval_ms`, `heartbeat_staleness_ms`, `heartbeat_rescue_interval_ms` | [Heartbeat](../../configuration/index.md#reliability-timings-heartbeat-deadline-rescue) timings |
| `deadline_rescue_interval_ms`, `callback_rescue_interval_ms` | How often the leader looks for attempts past their deadline or callback timeout |
| `completed_retention_hours`, `failed_retention_hours` | `completed_retention`, `failed_retention` |
| `dlq_enabled_by_default`, or `dlq_enabled` in a queue's dict | `dlq_enabled_by_default`, `queue_dlq_enabled`: whether failed jobs go to the [dead-letter queue](../../dead-letter-queue/index.md) |
| `descriptor_retention_days` | `descriptor_retention`; `0` turns the cleanup off |

## Common values

- `Job` and `JobState` describe hydrated job state.
- `HealthCheck`, `QueueHealth`, and `QueueStat` expose operational status.
- `CallbackToken`, `WaitForCallback`, and `ResolveResult` model callback waits.
- `RetryAfter`, `Snooze`, and `Cancel` are handler outcomes.
- `DlqEntry` and `RetryFailedResult` support failure administration.

## Transaction bridges

`awa.bridge` inserts jobs through application-owned asyncpg, psycopg 3, SQLAlchemy, and Django transactions. See [Bridge adapters](../../bridge-adapters/index.md) before using a framework session: the application, not AWA, remains responsible for commit and rollback.

For a complete runnable program, follow the [Python getting started guide](../../getting-started-python/index.md).
