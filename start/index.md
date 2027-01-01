> For the complete AWA documentation index, see [`llms.txt`](../llms.txt).

# Choose a client

All AWA clients use the same PostgreSQL schema and job model. Choose by where the code runs, not by a separate server protocol.

| You are building… | Start with | Why |
| --- | --- | --- |
| A Rust producer and worker | [`awa`](../getting-started-rust/index.md) | Typed arguments, worker runtime, admin API, and migrations in one facade crate |
| A Rust producer only | [`awa-model`](../reference/rust/index.md#producers-without-workers) | Enqueue and inspect jobs without the worker runtime |
| A Python producer and worker | [`awa-pg`](../getting-started-python/index.md) | Async and sync clients plus the compiled worker runtime |
| A Python web request with an open transaction | [`awa.bridge`](../bridge-adapters/index.md) | Enqueue on the application's asyncpg, psycopg, SQLAlchemy, or Django transaction |
| A producer in any other language | [`awa.insert_job`](../add-jobs-from-sql/index.md) | One SQL function, from 0.7.0, called through your own PostgreSQL driver and transaction |
| A worker in any other language | [`HttpWorker`](../http-callbacks/index.md) | A small Rust program claims each job and posts it to your URL |
| An operator or migration job | [`awa-cli`](cli/index.md) | Migrations, health checks, queue/job inspection, DLQ administration, and the web UI |
| A producer in TypeScript or JavaScript | [`awa-typescript`](../getting-started-typescript/index.md) | Early preview: adds jobs only, and may change or be removed in any release |
| A producer in Blood | [`awa-blood`](../getting-started-blood/index.md) | Early preview: adds jobs only, and may change or be removed in any release |

A client marked early preview carries no compatibility promise. [ADR-059](../adr/059-clients-in-other-languages/index.md) says what that means, and what a client for another language needs. Without one, a producer can call [`awa.insert_job`](../add-jobs-from-sql/index.md) directly, or the [batch function](../reference/sql-producer-contract/index.md#add-many-jobs) for many jobs at once.

## What every deployment needs

1. A PostgreSQL 15 or newer database and credentials.
2. A migration owner that can create or upgrade the `awa` schema.
3. One or more producers that insert jobs.
4. One or more workers registered for the queues and kinds they process.

The migration owner and runtime role can be separate. See [Security](../security/index.md) for the privilege model and [Deployment](../deployment/index.md) for rollout and shutdown guidance.

!!! tip "Start locally, keep the production boundary explicit"
    The quickstarts use one database role for clarity. Production deployments should use the least-privilege role split described in the security guide.
