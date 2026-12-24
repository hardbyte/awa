> For the complete AWA documentation index, see [`llms.txt`](../../llms.txt).

# ADR-017: Python Insert-Only Transaction Bridging

## Status

Accepted

## Context

ADR-006 chose `AwaTransaction` as a narrow sqlx-backed transaction surface for Python instead of trying to integrate directly with psycopg3, asyncpg, SQLAlchemy, or Django.

That decision rejected two things:

- sharing a live database connection between different drivers
- growing Awa into a general ORM abstraction

Those constraints still hold. What changed is the shape of the problem.

Python users already have application transactions managed by raw drivers or ORM/session layers. Forcing them onto `AwaTransaction` creates adoption friction for the common case where they already have:

- an `asyncpg` transaction in a FastAPI service
- a `psycopg` connection in a sync app
- a SQLAlchemy `Session` / `AsyncSession`
- a Django `transaction.atomic()` block

The question is whether Awa should support transactional enqueue within those existing transactions, and if so, how far that support extends.

## Decision

Expose a public Python bridge module, `awa.bridge`, with insert-only helpers that execute on the caller's existing transactional connection or session:

- `insert_job(conn_or_session, args, ...)`
- `insert_job_sync(conn_or_session, args, ...)`

### Supported surfaces

- `asyncpg.Connection`
- `psycopg.AsyncConnection`
- `psycopg.Connection`
- SQLAlchemy `AsyncConnection`
- SQLAlchemy `AsyncSession`
- SQLAlchemy `Connection`
- SQLAlchemy `Session`
- Django database connection inside `transaction.atomic()`

### Design constraints

- **Insert-only.** The bridge inserts jobs; it does not expose a general query API. Schedules are the one addition: see [Amendment: schedule writes](#amendment-schedule-writes).
- **No connection sharing.** Awa does not share protocol state with another driver. The bridge executes SQL through the caller's own driver/session object.
- **Participates in the caller's transaction.** Commit/rollback semantics are owned by the application framework or driver already in use.
- **Runtime detection is acceptable in Python.** The bridge may inspect the passed object and dispatch to the appropriate adapter path.
- **Parity with core insert semantics is required.** Validation, state determination, and insert defaults must match the main Awa insert path, with dedicated tests guarding that parity.

## Scope boundaries

- **No worker/runtime bridging.** Polling, dispatch, heartbeating, retries, and admin operations remain on Awa's own runtime/client surfaces.
- **No transaction lifecycle management.** The bridge does not begin, commit, roll back, or manage savepoints for external transactions.
- **No ORM abstraction layer.** We support specific widely used connection/session types, not arbitrary ORM adapters.
- **No batch/COPY bridge.** The bridge is for app-owned transactional enqueue of one or a few jobs. Awa's high-throughput bulk path is a driver-specific staging-and-COPY implementation, not a thin adapter surface, so bulk ingestion remains on Awa's native sqlx-backed APIs until there is a clear need for per-driver, explicitly tested bulk adapters.
- **No promise of every wrapper working.** Wrapper compatibility is explicit and test-backed, not implicit.

## Amendment: schedule writes

The bridge also has `upsert_cron_job` and `delete_cron_job`, with `_sync` forms. An application whose users create schedules has to commit a schedule together with its own row, for the same reason it has to commit a job with one, and it can't do that through a client that uses its own connections. Each runs the same SQL as the client method, with the same validation.

The bridge has no function that reads, pauses or resumes a schedule:

- **Reads.** `awa.cron_jobs` is an internal table under the [stability policy](../../stability/index.md), and a function that returned its rows would turn their shape into a public contract. Who owns a schedule, how many an owner may have and who changed it belong to the application, so it keeps them in its own table.
- **Pause and resume.** These are operator actions and stay on the client. An application that lets its users pause a schedule records that in its own row and deletes the schedule in the same transaction. Resuming upserts it again, and the new schedule doesn't catch up on fires from before the last minute. An operator's own pause is lost when the schedule is deleted.

## Consequences

- Python teams can adopt Awa incrementally without rewriting application data access around `AwaTransaction`.
- The supported bridge surfaces become a compatibility commitment and must stay exercised in CI.
- ADR-006 remains valid for the core principle that Awa should not share database connections across drivers or become an ORM integration layer.
- The bridge has a broader support matrix than `AwaTransaction`, so semantic drift is the main maintenance risk; parity tests are the primary mitigation.

## Relationship to ADR-016

ADR-016 applies the same insert-only bridge principle to Rust driver integrations. Rust adapters use the public `awa::adapter::postgres` preparation and SQL contract; Python bridges keep their Python-facing API but must preserve the same validation, state selection, uniqueness, and transaction-participation semantics.
