# Python Getting Started

This guide takes you from `pip install` to a job reaching `completed`.

## Mental Model

Before the code, here is the operational model Awa is built around:

- inserting a job writes durable job state to Postgres, so enqueuing can live inside the same transaction as your application write
- workers claim runnable jobs, heartbeat while they execute, and rescue them if the worker dies
- retries, callback waits, and progress checkpoints are persisted in Postgres and exposed as one hydrated job snapshot instead of being held only in memory
- when you debug or operate the system, inspect the job first; the CLI and UI are designed around that read-only inspection path

That means “what happened?” is usually a database inspection question, not a worker-log archaeology exercise.

## Prerequisites

- PostgreSQL running locally or remotely
- Python 3.10+
- A database URL exported as `DATABASE_URL`

Example local URL:

```bash
export DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test
```

## 1. Install Packages

```bash
python -m venv .venv
source .venv/bin/activate

pip install awa-pg
```

## 2. Run Migrations

```bash
python -m awa --database-url "$DATABASE_URL" migrate
```

## 3. Create a Worker

Create `quickstart.py`:

```python
import asyncio
import os
from dataclasses import dataclass

import awa

DATABASE_URL = os.environ["DATABASE_URL"]


@dataclass
class SendEmail:
    to: str
    subject: str


async def main() -> None:
    client = awa.AsyncClient(DATABASE_URL)

    @client.task(SendEmail, queue="email")
    async def handle_email(job):
        print(f"sending email to {job.args.to}: {job.args.subject}")

    await client.start([("email", 2)])

    job = await client.insert(
        SendEmail(to="alice@example.com", subject="Welcome"),
        queue="email",
    )

    await asyncio.sleep(1)

    result = await client.get_job(job.id)
    print(f"job {result.id} state = {result.state}")

    await client.shutdown()


asyncio.run(main())
```

## 4. Run It

```bash
python quickstart.py
```

Expected output is similar to:

```text
sending email to alice@example.com: Welcome
job 1 state = completed
```

## 5. Inspect the Queue

```bash
python -m awa --database-url "$DATABASE_URL" job list --queue email
python -m awa --database-url "$DATABASE_URL" job dump 1
python -m awa --database-url "$DATABASE_URL" job dump-run 1
python -m awa --database-url "$DATABASE_URL" queue stats
```

`job dump` gives you the whole job snapshot as JSON. `job dump-run` focuses on one attempt: the current attempt uses live row data, while historical attempts are reconstructed from the stored `errors[]` history.

## 6. Web UI (optional)

The dashboard ships in a separate wheel so the default `awa-pg` install stays small for workers and producers. Install the `[ui]` extra to bring in the `awa-cli` binary that hosts it:

```bash
pip install 'awa-pg[ui]'
python -m awa --database-url "$DATABASE_URL" serve
# → http://127.0.0.1:3000
```

`python -m awa serve` delegates to the `awa serve` binary (you can also call `awa serve` directly once the extra is installed). The UI is read-only when the database reports `transaction_read_only = on` (e.g. on a replica) or when `--read-only` is passed.

## Useful Variants

- `await client.migrate()` runs migrations from Python instead of the CLI.
- The Python client and schedule bridge preserve integers from `-2**63` through
  `2**64 - 1` in arguments and metadata. Use strings for larger identifiers
  to avoid `awa.ValidationError`.
- `awa.Client` provides a synchronous API for worker/admin/direct-producer code — all methods are plain (e.g., `client.insert(...)`, `client.migrate()`).
- A script that enqueues and exits should close its client (`client.close()`, or `with awa.Client(...) as client:`): closing sends the queue wake-ups still pending, so workers pick the jobs up at once rather than at their next poll.
- `client.start()` accepts tuple queue configs for hard-reserved mode and dict configs for weighted mode. See [Configuration reference](configuration.md).
- `awa.PartitionedQueue` helps one hot logical queue use several physical queues while keeping routing deterministic. See [Partitioned queues](configuration.md#partitioned-queues).

## Schedules created at runtime

`client.periodic(...)` declares a schedule in code before `start()`. To create
or change a cron schedule while the application is running, upsert it directly:

```python
@dataclass
class NightlyReport:
    region: str

await client.upsert_cron_job(
    "nightly-report-nz",
    "0 2 * * *",
    NightlyReport(region="nz"),
    timezone="Pacific/Auckland",
    queue="reports",
)

await client.pause_cron_job("nightly-report-nz")
await client.resume_cron_job("nightly-report-nz")
job = await client.trigger_cron_job("nightly-report-nz")  # enqueue one job now

# Preview when a schedule will fire, using the same evaluation as the scheduler.
fire_times = awa.cron_next_fire_times(
    "0 2 * * *", "Pacific/Auckland", count=3
)  # timezone-aware UTC datetimes
```

The row is written to `awa.cron_jobs` immediately and the elected maintenance
leader evaluates it on its next pass; no restart is needed. `upsert_cron_job` is
idempotent by name, validates the cron expression and timezone, and is also
available on transactions (`tx.upsert_cron_job(...)`), so the schedule commits
or rolls back with the rest of the transaction. `Client` has the same methods
without `await`.

- The job kind comes from the class of `args` (or the `kind=` argument). A
  worker in the fleet must register that args type with `client.task(...)` for
  the fired jobs to run.
- Do not also declare the name with `client.periodic(...)`. The leader writes its
  declared schedules again on every sync, so the declaration replaces the
  runtime definition even though `upsert_cron_job` succeeded.
- Changing a schedule's expression or timezone makes it take effect from the
  change: the evaluation cursor moves to the update time, so neither `catch_up`
  nor `coalesce` fires times from before the change. Changing only arguments,
  queue or other fields keeps the cursor, as do pause and resume.
- When clocks go back, the leader and `cron_next_fire_times` use the first
  occurrence of each repeated local time. A daily 01:30 schedule fires once
  on a day with two 01:30s.
- A schedule is removed with `delete_cron_job(name)`.

To change a schedule in the same transaction as your own tables, use
`awa.bridge` on that connection or session (see [ORM Transaction
Bridging](#orm-transaction-bridging)):

```python
from awa.bridge import delete_cron_job, upsert_cron_job

async with session.begin():  # SQLAlchemy AsyncSession; asyncpg and psycopg work too
    session.add(report)
    await session.flush()
    schedule = f"report:{report.id}"  # the commit expires report.id
    await upsert_cron_job(session, schedule, report.cron, BuildReport(report.id))

async with session.begin():
    await session.delete(report)
    await delete_cron_job(session, schedule)
```

They take the same arguments, validate the same way and run the same statement
as the client methods. Sync forms are `upsert_cron_job_sync` and
`delete_cron_job_sync`.

## ORM Transaction Bridging

Most applications should keep using their normal database stack for business tables. Use `AsyncClient`/`Client` for workers, admin calls, migrations, and queue-only producers; when a web request already has a transaction, enqueue through `awa.bridge` on that same connection/session.

Install the app database libraries you already use, for example:

```bash
pip install 'sqlalchemy[asyncio]' asyncpg
```

Then enqueue in the same SQLAlchemy transaction as your application write:

```python
from dataclasses import dataclass

from awa.bridge import insert_job
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


@dataclass
class SendEmail:
    to: str
    subject: str


async def create_order(session: AsyncSession, order_id: str, email: str) -> int:
    async with session.begin():
        await session.execute(
            text("INSERT INTO orders (id, email) VALUES (:id, :email)"),
            {"id": order_id, "email": email},
        )
        job = await insert_job(
            session,
            SendEmail(to=email, subject="Order confirmed"),
            queue="email",
        )
    return job["id"]
```

The same bridge supports asyncpg, psycopg3, SQLAlchemy, and Django; see [Bridge Adapters](bridge-adapters.md) for driver-specific examples.

### Routing related jobs to the same shard

By default, a queue is strict FIFO per `(queue, priority)`. Operators can opt a contended queue into **partitioned FIFO** by raising `awa.queue_meta.enqueue_shards` — order is then preserved within each shard, but not across shards. If your producer enqueues jobs that must be processed in order (per-customer events, sequential workflow steps), pass `ordering_key` so they all land on one shard:

```python
await client.insert(
    UpdateCustomer(customer_id=42, payload=...),
    queue="customer-updates",
    ordering_key=b"customer-42",  # str also accepted; UTF-8 encoded
)
```

At the default `enqueue_shards = 1` the key is ignored (everything is on shard 0 anyway). See [ADR-025](adr/025-sharded-enqueue-heads.md) for the partitioned-FIFO contract and [`docs/upgrade-0.5-to-0.6.md`](upgrade-0.5-to-0.6.md#raising-enqueue_shards) for the operator-side knob.

### Exporting OpenTelemetry metrics

awa records 20+ metrics (throughput, pickup latency, in-flight jobs, rescues, …) on the Rust side. Python workers enable OTLP export by calling `awa.init_telemetry(...)` once before the worker starts:

```python
import os
import awa

awa.init_telemetry(
    os.environ["OTEL_EXPORTER_OTLP_ENDPOINT"],   # e.g. http://localhost:4317
    os.environ.get("OTEL_SERVICE_NAME", "my-service"),
)
# ... then build the client and start workers as normal.
```

`init_telemetry` is idempotent; only the first call installs a provider. Call `awa.shutdown_telemetry()` at the end of short-lived scripts to flush pending metrics. See [`awa-python/examples/telemetry.py`](../awa-python/examples/telemetry.py) for a runnable example.

## More Examples

- [Bundled quickstart example](../awa-python/examples/quickstart.py)
- [ETL pipeline example](../examples/python/etl_pipeline.py)
- [Webhook callback example](../examples/python/webhook_payments.py)
- [Deployment guide](deployment.md)
- [Troubleshooting](troubleshooting.md)
