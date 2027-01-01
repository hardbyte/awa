"""
Pythonic client wrappers for awa.

Provides ``Client`` (sync, for producers) and ``AsyncClient`` (async, for
workers and async applications). Both delegate to the underlying PyO3
``_awa.Client`` but present a clean, un-suffixed API.

The raw ``_awa.Client`` remains available as ``RawClient`` for advanced
use or for legacy code that uses the ``_sync`` method suffixes directly.
"""

from __future__ import annotations

import json

import datetime as dt
import warnings
from typing import Any, Awaitable, Callable, Literal, TypedDict, TypeVar

from awa._awa import (
    CallbackToken,
    Client as RawClient,
    DlqEntry,
    HealthCheck,
    Job,
    QueueStat,
    ResolveResult,
    RetryFailedResult,
    SyncTransaction,
    Transaction,
)

from . import _trace
from ._migrate import log_migration

T = TypeVar("T")

DEFAULT_QUEUE_STORAGE_SCHEMA = "awa"
DEFAULT_QUEUE_STORAGE_QUEUE_SLOT_COUNT = 16
DEFAULT_QUEUE_STORAGE_LEASE_SLOT_COUNT = 8
DEFAULT_QUEUE_STORAGE_CLAIM_SLOT_COUNT = 8
DEFAULT_QUEUE_STORAGE_QUEUE_STRIPE_COUNT = 1

BatchOperationKind = Literal[
    "set_priority",
    "move_queue",
    "retry",
    "cancel",
    "discard",
    "move_to_dlq",
    "retry_from_dlq",
    "purge_dlq",
]
BatchOperationState = Literal[
    "pending",
    "scanning",
    "running",
    "cancelling",
    "completed",
    "cancelled",
    "failed",
]


class JobFilter(TypedDict, total=False):
    """Which jobs (ADR-049): every key set narrows the population.

    ``tag`` takes one tag or a list, all of which a job must carry;
    ``state`` takes one state or a list, any of which matches.
    ``cron_name`` is the cron schedule that enqueued the job, and
    ``dlq_reason`` the reason it was dead-lettered, which implies
    ``dead_lettered``. An unknown key is an error.
    """

    kind: str
    queue: str
    ids: list[int]
    tag: str | list[str]
    state: str | list[str]
    dead_lettered: bool
    created_at_gte: dt.datetime | str
    created_at_lt: dt.datetime | str
    cron_name: str
    dlq_reason: str


#: Batch operations take the shared job filter.
BatchOperationFilter = JobFilter


class JobCount(TypedDict):
    """``exact`` is false when more than ``count`` jobs match."""

    count: int
    exact: bool


def _warn_queue_stripes(count: int) -> None:
    if count > 1:
        warnings.warn(
            "queue_storage_queue_stripe_count is deprecated and will be removed in "
            "0.8; use enqueue shards or PartitionedQueue, and drain "
            "the striped queues first (see the 0.6 to 0.7 upgrade guide)",
            DeprecationWarning,
            stacklevel=3,
        )


def _merge_filter(filter: JobFilter | None, fields: dict[str, Any]) -> JobFilter | None:
    """Layer keyword filter fields over a filter dict.

    Every field narrows, so a keyword that disagrees with the dict is an
    error rather than a replacement.
    """
    if not fields:
        return filter
    merged: dict[str, Any] = dict(filter or {})
    for key, value in fields.items():
        if value is None:
            continue
        if merged.get(key) is not None and merged[key] != value:
            raise ValueError(f"{key}={value!r} conflicts with the filter's {key} {merged[key]!r}")
        merged[key] = value
    return merged  # type: ignore[return-value]


class BatchOperationPreview(TypedDict, total=False):
    total_matched: int
    sample: list[dict[str, Any]]


class BatchOperation(TypedDict, total=False):
    id: str
    op_kind: str
    filter: dict[str, Any]
    spec: dict[str, Any]
    state: str
    submitted_by: str | None
    submitted_at: str
    started_at: str | None
    finalized_at: str | None
    cursor: dict[str, Any] | None
    total_matched: int | None
    processed: int
    skipped: int
    errored: int
    last_error: str | None
    runner_instance: str | None
    retention_until: str | None
    updated_at: str


def _output_descriptor(output: Any) -> dict[str, Any]:
    """The kind descriptor's output entry for a declared output type: its
    name, and its JSON Schema when pydantic can produce one."""
    name = output.__name__ if isinstance(output, type) else repr(output)
    descriptor: dict[str, Any] = {"type": name}
    try:
        if hasattr(output, "model_json_schema"):
            descriptor["schema"] = output.model_json_schema()
        else:
            from pydantic import TypeAdapter

            descriptor["schema"] = TypeAdapter(output).json_schema()
    except Exception:
        # No pydantic, or a type it cannot describe: publish the name alone.
        pass
    return descriptor


class AsyncClient:
    """Async client for workers and async applications.

    Use this when your application runs in an async context (FastAPI,
    Starlette, standalone async scripts, worker processes).

    Supports ``async with`` for automatic pool cleanup::

        async with awa.AsyncClient("postgres://localhost/mydb") as client:
            await client.migrate()
            await client.insert(SendEmail(to="alice@example.com", subject="Hi"))
            # pool is closed automatically on exit

    For worker processes::

        client = awa.AsyncClient("postgres://localhost/mydb")
        await client.migrate()

        @client.task(SendEmail, queue="email")
        async def handle(job):
            print(f"Sending to {job.args.to}")

        await client.start([("email", 2)])
        ...
        await client.shutdown()
        await client.close()
    """

    def periodic_reconciliation(self, owner: str, revision: str, *, grace_seconds: float = 60.0) -> None:
        """Declare all registered schedules as this owner's complete desired set.

        Calling this with no schedules explicitly declares an empty desired set.
        Omit this method to retain additive registration.
        """
        self._raw.periodic_reconciliation(owner, revision, grace_seconds=grace_seconds)

    async def cron_reconciliation_plan(self, owner: str) -> dict[str, Any]:
        """Explain the current declaration agreement and retirement blockers."""
        return json.loads(await self._raw.cron_reconciliation_plan(owner))

    async def cron_owner_action(self, action: dict[str, Any], *, actor: str = "python", apply: bool = False) -> dict[str, Any]:
        """Preview an adopt, retire, retire_owner, restore, or restore_owner action; apply explicitly."""
        return json.loads(await self._raw.cron_owner_action(json.dumps(action), actor=actor, apply=apply))

    def __init__(
        self,
        database_url: str,
        max_connections: int = 10,
        *,
        max_lifetime_seconds: float | None = 1800.0,
    ) -> None:
        """Connect a pool of up to ``max_connections`` to ``database_url``.

        ``max_lifetime_seconds`` closes a pooled connection once it has been
        open that long. ``None`` disables the lifetime.
        """
        self._raw = RawClient(
            database_url, max_connections, max_lifetime_seconds=max_lifetime_seconds
        )

    async def __aenter__(self) -> "AsyncClient":
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.close()

    # ── Job operations (async) ──────────────────────────────────

    async def insert(
        self,
        args: Any,
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        run_at: Any | None = None,
        unique_opts: dict[str, Any] | None = None,
        ordering_key: bytes | str | None = None,
    ) -> Job:
        """Insert a job. Returns a ``Job`` object."""
        return await self._raw.insert(
            args,
            kind=kind,
            queue=queue,
            priority=priority,
            max_attempts=max_attempts,
            tags=tags if tags is not None else [],
            metadata=_trace.inject_traceparent(metadata),
            run_at=run_at,
            unique_opts=unique_opts,
            ordering_key=ordering_key,
        )

    async def insert_many_copy(
        self,
        jobs: list[Any],
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        run_at: Any | None = None,
        unique_opts: dict[str, Any] | None = None,
        ordering_key: bytes | str | None = None,
        opts: list[dict[str, Any] | None] | None = None,
    ) -> list[Job]:
        """Bulk insert jobs through the compatibility COPY surface.

        Batch-level keyword arguments are defaults. ``opts`` can override
        ``queue`` and ``ordering_key`` per job.
        """
        return await self._raw.insert_many_copy(
            jobs,
            kind=kind,
            queue=queue,
            priority=priority,
            max_attempts=max_attempts,
            tags=tags if tags is not None else [],
            metadata=_trace.inject_traceparent(metadata),
            run_at=run_at,
            unique_opts=unique_opts,
            ordering_key=ordering_key,
            opts=opts,
        )

    async def enqueue_many_copy(
        self,
        jobs: list[Any],
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        run_at: Any | None = None,
        unique_opts: dict[str, Any] | None = None,
        ordering_key: bytes | str | None = None,
        opts: list[dict[str, Any] | None] | None = None,
        queue_storage_queue_stripe_count: int = DEFAULT_QUEUE_STORAGE_QUEUE_STRIPE_COUNT,
    ) -> int:
        """Enqueue jobs into active queue storage using direct COPY.

        Batch-level keyword arguments are defaults. ``opts`` can override
        ``queue`` and ``ordering_key`` per job.

        ``queue_storage_queue_stripe_count`` is deprecated. Leave it at 1 and
        use enqueue shards for a hot queue.
        """
        _warn_queue_stripes(queue_storage_queue_stripe_count)
        return await self._raw.enqueue_many_copy(
            jobs,
            kind=kind,
            queue=queue,
            priority=priority,
            max_attempts=max_attempts,
            tags=tags if tags is not None else [],
            metadata=_trace.inject_traceparent(metadata),
            run_at=run_at,
            unique_opts=unique_opts,
            ordering_key=ordering_key,
            opts=opts,
            queue_storage_queue_stripe_count=queue_storage_queue_stripe_count,
        )

    async def migrate(self) -> None:
        """Run database migrations.

        Logs the schema versions and the time taken to the ``awa.migrations``
        logger at ``INFO``.
        """
        with log_migration() as done:
            done(await self._raw.migrate())

    async def install_queue_storage(
        self,
        *,
        schema: str = DEFAULT_QUEUE_STORAGE_SCHEMA,
        queue_slot_count: int = DEFAULT_QUEUE_STORAGE_QUEUE_SLOT_COUNT,
        lease_slot_count: int = DEFAULT_QUEUE_STORAGE_LEASE_SLOT_COUNT,
        reset: bool = False,
    ) -> None:
        """Install and activate a queue-storage backend schema.

        This is a low-level helper for tests and explicit queue-storage-only
        setups. It prepares the schema and selects it as the active backend
        immediately. For the staged storage transition (existing canonical
        clusters moving to queue storage), use the dedicated
        storage-transition commands instead.
        """
        return await self._raw.install_queue_storage(
            schema=schema,
            queue_slot_count=queue_slot_count,
            lease_slot_count=lease_slot_count,
            reset=reset,
        )

    async def prepare_queue_storage_schema(
        self,
        *,
        schema: str = DEFAULT_QUEUE_STORAGE_SCHEMA,
        queue_slot_count: int = DEFAULT_QUEUE_STORAGE_QUEUE_SLOT_COUNT,
        lease_slot_count: int = DEFAULT_QUEUE_STORAGE_LEASE_SLOT_COUNT,
    ) -> None:
        """Materialize the queue-storage schema's tables / indexes /
        functions without changing the storage transition state.

        Mirrors ``awa storage prepare-queue-storage-schema`` on the CLI.
        Pairs with ``awa.storage_prepare(...)`` for a staged
        storage transition: call ``storage_prepare`` to flip the
        transition state to ``prepared``, call this method to create
        the actual tables, then start workers. For the all-in-one
        "install and activate" path, see :meth:`install_queue_storage`.
        """
        return await self._raw.prepare_queue_storage_schema(
            schema=schema,
            queue_slot_count=queue_slot_count,
            lease_slot_count=lease_slot_count,
        )

    async def transaction(self) -> Transaction:
        """Start an async transaction (use as async context manager)."""
        return await self._raw.transaction()

    async def get_job(self, job_id: int) -> Job:
        """Fetch a job by ID."""
        return await self._raw.get_job(job_id)

    async def retry(self, job_id: int) -> Job | None:
        """Retry a failed/cancelled job."""
        return await self._raw.retry(job_id)

    async def cancel(self, job_id: int) -> Job | None:
        """Cancel a job.

        Pending/waiting jobs transition to ``cancelled`` immediately.
        Running jobs are cancelled in storage and, if the exact attempt is
        still in-flight on a worker process, the handler can observe
        ``job.is_cancelled()`` and exit cooperatively.
        """
        return await self._raw.cancel(job_id)

    async def cancel_by_unique_key(
        self,
        kind: str,
        *,
        queue: str | None = None,
        args: Any | None = None,
        period_bucket: int | None = None,
    ) -> Job | None:
        """Cancel a job by its unique key components."""
        return await self._raw.cancel_by_unique_key(
            kind, queue=queue, args=args, period_bucket=period_bucket
        )

    async def retry_failed(
        self, *, kind: str | None = None, queue: str | None = None
    ) -> RetryFailedResult:
        """Retry all failed jobs matching the filter.

        Returns a :class:`RetryFailedResult` with ``jobs`` (the rows moved
        back to available), ``matched`` (unique failed jobs the filter scanned;
        ``matched - len(jobs)`` raced or were pruned past retention), and
        ``pruned_failed_count`` (cumulative failed rows pruned past retention
        for the queue, or ``None`` when filtering by kind).
        """
        return await self._raw.retry_failed(kind=kind, queue=queue)

    async def discard_failed(self, kind: str) -> int:
        """Delete all failed jobs of a given kind."""
        return await self._raw.discard_failed(kind)

    async def pause_queue(self, queue: str, paused_by: str | None = None) -> None:
        """Pause a queue."""
        return await self._raw.pause_queue(queue, paused_by)

    async def resume_queue(self, queue: str) -> None:
        """Resume a paused queue."""
        return await self._raw.resume_queue(queue)

    async def drain_queue(self, queue: str) -> int:
        """Cancel all pending jobs in a queue."""
        return await self._raw.drain_queue(queue)

    async def flush_admin_metadata(self) -> None:
        """Drain dirty keys and recompute cached admin counters.

        Call before ``queue_stats()`` in tests without a running
        maintenance leader to ensure the cache is fresh.
        """
        return await self._raw.flush_admin_metadata()

    async def dump_job(self, job_id: int) -> str:
        """Return a pretty JSON snapshot of a job and its lifecycle metadata.

        Identical shape to ``awa job dump <id>`` in the Rust CLI.
        """
        return await self._raw.dump_job(job_id)

    async def dump_run(self, job_id: int, attempt: int | None = None) -> str:
        """Return a pretty JSON snapshot of a single attempt run.

        Identical shape to ``awa job dump-run <id> [--attempt N]``.
        """
        return await self._raw.dump_run(job_id, attempt)

    async def storage_status(self) -> str:
        """Return a pretty JSON storage-transition status report."""
        return await self._raw.storage_status()

    async def list_cron_jobs(self) -> list[dict[str, Any]]:
        """Return the registered cron/periodic schedules."""
        import json
        return json.loads(await self._raw.list_cron_jobs())

    async def delete_cron_job(self, name: str) -> bool:
        """Delete a cron schedule by name. Returns ``True`` if it existed."""
        return await self._raw.delete_cron_job(name)

    async def upsert_cron_job(
        self,
        name: str,
        cron_expr: str,
        args: Any,
        *,
        kind: str | None = None,
        timezone: str = "UTC",
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        missed_fire_policy: str = "coalesce",
    ) -> None:
        """Create or update a cron schedule while the application runs.

        Unlike :py:meth:`periodic`, the row is written to ``awa.cron_jobs``
        immediately and the maintenance leader evaluates it without a
        restart. ``args`` is a dataclass, pydantic model or dict; the job
        kind comes from its class name as in :py:meth:`insert`, or from
        ``kind``. Idempotent by ``name``. The row has no owner, so owner
        reconciliation never retires it, and it cannot replace a schedule
        owned by an authoritative owner (raises ``ValidationError``).
        """
        return await self._raw.upsert_cron_job(
            name,
            cron_expr,
            args,
            kind=kind,
            timezone=timezone,
            queue=queue,
            priority=priority,
            max_attempts=max_attempts,
            tags=tags if tags is not None else [],
            metadata=metadata,
            missed_fire_policy=missed_fire_policy,
        )

    async def pause_cron_job(self, name: str, *, paused_by: str | None = None) -> bool:
        """Pause a cron schedule. Returns ``True`` if it existed."""
        return await self._raw.pause_cron_job(name, paused_by=paused_by)

    async def resume_cron_job(self, name: str) -> bool:
        """Resume a paused cron schedule. Returns ``True`` if it existed."""
        return await self._raw.resume_cron_job(name)

    async def trigger_cron_job(self, name: str) -> Job:
        """Enqueue one job from a schedule now, without moving its next fire.

        Works on paused schedules. Raises ``ValidationError`` if the
        schedule does not exist.
        """
        return await self._raw.trigger_cron_job(name)

    async def queue_stats(self) -> list[QueueStat]:
        """Per-queue statistics."""
        return await self._raw.queue_stats()

    async def list_jobs(
        self,
        *,
        state: str | None = None,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        before_id: int | None = None,
        limit: int = 100,
    ) -> list[Job]:
        """List jobs newest first. ``find_jobs`` takes the full filter."""
        return await self._raw.list_jobs(
            state=state,
            kind=kind,
            queue=queue,
            tag=tag,
            before_id=before_id,
            limit=limit,
        )

    async def find_jobs(
        self,
        filter: JobFilter | None = None,
        *,
        before_id: int | None = None,
        limit: int = 100,
        **fields: Any,
    ) -> list[Job]:
        """Jobs matching a filter, newest first (ADR-049).

        Filter fields may be passed as a dict, as keywords, or both, as
        long as they agree. Pass the last job's id as ``before_id`` for the next
        page.
        """
        return await self._raw.find_jobs(
            _merge_filter(filter, fields), before_id=before_id, limit=limit
        )

    async def count_jobs(self, filter: JobFilter | None = None, **fields: Any) -> JobCount:
        """How many jobs a filter selects, exact up to 10,000."""
        return await self._raw.count_jobs(_merge_filter(filter, fields))

    # --- Durable batch operations -----------------------------------------
    #
    # Batch operations are maintenance-led admin mutations. They snapshot an
    # eligible job set, apply changes in small chunks, and keep progress /
    # cancellation state in `awa.batch_operations`.

    async def preview_batch_operation(
        self,
        op_kind: BatchOperationKind,
        *,
        spec: dict[str, Any] | None = None,
        filter: BatchOperationFilter | None = None,
    ) -> BatchOperationPreview:
        """Preview a durable batch operation without submitting it."""
        return await self._raw.preview_batch_operation(
            op_kind, spec or {}, filter=filter
        )

    async def submit_batch_operation(
        self,
        op_kind: BatchOperationKind,
        *,
        spec: dict[str, Any] | None = None,
        filter: BatchOperationFilter | None = None,
        submitted_by: str | None = None,
        allow_all: bool = False,
    ) -> BatchOperation:
        """Submit a durable batch operation for maintenance-led execution."""
        return await self._raw.submit_batch_operation(
            op_kind,
            spec or {},
            filter=filter,
            submitted_by=submitted_by,
            allow_all=allow_all,
        )

    async def preview_set_priority(
        self,
        priority: int,
        *,
        filter: BatchOperationFilter | None = None,
    ) -> BatchOperationPreview:
        """Preview reprioritizing queued `available` / `scheduled` jobs."""
        return await self.preview_batch_operation(
            "set_priority", spec={"priority": priority}, filter=filter
        )

    async def set_priority(
        self,
        priority: int,
        *,
        filter: BatchOperationFilter | None = None,
        submitted_by: str | None = None,
        allow_all: bool = False,
    ) -> BatchOperation:
        """Submit a durable batch operation that changes queued job priority."""
        return await self.submit_batch_operation(
            "set_priority",
            spec={"priority": priority},
            filter=filter,
            submitted_by=submitted_by,
            allow_all=allow_all,
        )

    async def preview_move_queue(
        self,
        queue: str,
        *,
        priority: int | None = None,
        filter: BatchOperationFilter | None = None,
    ) -> BatchOperationPreview:
        """Preview moving queued `available` / `scheduled` jobs to another queue."""
        spec: dict[str, Any] = {"queue": queue}
        if priority is not None:
            spec["priority"] = priority
        return await self.preview_batch_operation(
            "move_queue", spec=spec, filter=filter
        )

    async def move_queue(
        self,
        queue: str,
        *,
        priority: int | None = None,
        filter: BatchOperationFilter | None = None,
        submitted_by: str | None = None,
        allow_all: bool = False,
    ) -> BatchOperation:
        """Submit a durable batch operation that moves queued jobs to another queue."""
        spec: dict[str, Any] = {"queue": queue}
        if priority is not None:
            spec["priority"] = priority
        return await self.submit_batch_operation(
            "move_queue",
            spec=spec,
            filter=filter,
            submitted_by=submitted_by,
            allow_all=allow_all,
        )

    async def list_batch_operations(
        self,
        *,
        state: BatchOperationState | None = None,
        limit: int = 100,
    ) -> list[BatchOperation]:
        """List recent durable batch operations."""
        return await self._raw.list_batch_operations(state=state, limit=limit)

    async def get_batch_operation(self, operation_id: str) -> BatchOperation:
        """Fetch one durable batch operation by UUID."""
        return await self._raw.get_batch_operation(operation_id)

    async def cancel_batch_operation(self, operation_id: str) -> BatchOperation:
        """Request cooperative cancellation for an active batch operation."""
        return await self._raw.cancel_batch_operation(operation_id)

    async def purge_batch_operations(
        self,
        before: dt.datetime,
        *,
        limit: int = 1000,
    ) -> int:
        """Purge finalized batch operations whose `finalized_at` is before `before`."""
        return await self._raw.purge_batch_operations(before, limit=limit)

    # --- Dead Letter Queue -------------------------------------------------
    #
    # DLQ rows live in `dlq_entries`, outside the hot claim path. These
    # methods expose the operator-level admin surface: inspect, retry,
    # move failed jobs in, and purge.

    async def list_dlq(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: JobFilter | None = None,
        before_id: int | None = None,
        before_dlq_at: dt.datetime | None = None,
        limit: int = 100,
    ) -> list["DlqEntry"]:
        """List DLQ entries, newest first. Use `(before_dlq_at, before_id)` as the cursor."""
        return await self._raw.list_dlq(
            kind=kind,
            queue=queue,
            tag=tag,
            filter=filter,
            before_id=before_id,
            before_dlq_at=before_dlq_at,
            limit=limit,
        )

    async def get_dlq_job(self, job_id: int) -> "DlqEntry | None":
        """Fetch a DLQ entry by id. Returns None if not in the DLQ."""
        return await self._raw.get_dlq_job(job_id)

    async def dlq_depth(self, *, queue: str | None = None) -> int:
        """Total DLQ row count, optionally filtered by queue."""
        return await self._raw.dlq_depth(queue=queue)

    async def dlq_depth_by_queue(self) -> list[tuple[str, int]]:
        """DLQ row counts grouped by queue (descending)."""
        return await self._raw.dlq_depth_by_queue()

    async def retry_from_dlq(
        self,
        job_id: int,
        *,
        run_at: dt.datetime | None = None,
        priority: int | None = None,
        queue: str | None = None,
    ) -> Job | None:
        """Revive a DLQ'd job back to `available` (or `scheduled` if run_at is future)."""
        return await self._raw.retry_from_dlq(
            job_id, run_at=run_at, priority=priority, queue=queue
        )

    async def bulk_retry_from_dlq(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: JobFilter | None = None,
        allow_all: bool = False,
    ) -> BatchOperation:
        """Submit a `retry_from_dlq` batch operation for the DLQ rows matching
        the filter and return it; the maintenance leader applies it."""
        return await self._raw.bulk_retry_from_dlq(
            kind=kind, queue=queue, tag=tag, filter=filter, allow_all=allow_all
        )

    async def move_failed_to_dlq(
        self, job_id: int, reason: str
    ) -> "DlqEntry | None":
        """Move an already-failed job into the DLQ."""
        return await self._raw.move_failed_to_dlq(job_id, reason)

    async def bulk_move_failed_to_dlq(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        reason: str = "manual",
        allow_all: bool = False,
    ) -> int:
        """Bulk-move failed jobs into the DLQ."""
        return await self._raw.bulk_move_failed_to_dlq(
            kind=kind, queue=queue, reason=reason, allow_all=allow_all
        )

    async def purge_dlq_job(self, job_id: int) -> bool:
        """Delete a single DLQ row. Returns True if it was deleted."""
        return await self._raw.purge_dlq_job(job_id)

    async def purge_dlq(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: JobFilter | None = None,
        allow_all: bool = False,
    ) -> BatchOperation:
        """Submit a `purge_dlq` batch operation for the DLQ rows matching the
        filter and return it; the maintenance leader applies it."""
        return await self._raw.purge_dlq(
            kind=kind, queue=queue, tag=tag, filter=filter, allow_all=allow_all
        )

    async def purge_dlq_before(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: JobFilter | None = None,
        before_id: int | None = None,
        before_dlq_at: dt.datetime | None = None,
        allow_all: bool = False,
    ) -> int:
        """Delete, in one transaction, the DLQ rows matching the filter that
        sort before the `(before_dlq_at, before_id)` cursor. Needs at least
        one of `before_id` / `before_dlq_at`. Returns the deleted count."""
        return await self._raw.purge_dlq_before(
            kind=kind,
            queue=queue,
            tag=tag,
            filter=filter,
            before_id=before_id,
            before_dlq_at=before_dlq_at,
            allow_all=allow_all,
        )

    async def health_check(self) -> HealthCheck:
        """Runtime health check."""
        return await self._raw.health_check()

    async def shutdown(self, timeout_ms: int = 2000) -> None:
        """Graceful shutdown: stop workers and drain in-flight jobs.

        Running jobs first observe ``job.is_cancelled()``. When the timeout
        expires, abandoned Python handlers receive an asyncio cancellation
        request. Use ``finally`` for resource cleanup and allow
        ``asyncio.CancelledError`` to propagate. Cancellation is cooperative;
        it cannot stop blocking code, threads, or separately spawned tasks.
        After the worker timeout, shutdown allows up to one additional second
        for Python cancellation cleanup. It warns and returns if handlers
        still have not finished. Cancelling the shutdown waiter does not stop
        the accepted shutdown or its cleanup.

        The connection pool remains open so you can still query the
        database after shutdown (e.g. to verify final state). Call
        :meth:`close` when you're done to release all connections.
        """
        return await self._raw.shutdown(timeout_ms)

    async def close(self) -> None:
        """Close the connection pool, releasing all database connections.

        After ``close()`` any attempt to use the client raises
        ``DatabaseError``. Call this when you're done with the client
        to avoid leaking connections.
        """
        return await self._raw.close()

    # ── External callbacks (async) ──────────────────────────────

    async def complete_external(
        self,
        callback_id: str,
        payload: dict[str, Any] | None = None,
        *,
        output: Any = None,
    ) -> Job:
        """Complete a waiting job via external callback.

        The payload is not stored. ``output``, when given, is stored as the
        job's output (ADR-048); an invalid one raises ``OutputError`` and
        completes nothing.
        """
        return await self._raw.complete_external(callback_id, payload, output=output)

    async def fail_external(self, callback_id: str, error: str) -> Job:
        """Fail a waiting job via external callback."""
        return await self._raw.fail_external(callback_id, error)

    async def retry_external(self, callback_id: str) -> Job:
        """Retry a waiting job via external callback."""
        return await self._raw.retry_external(callback_id)

    async def resume_external(
        self, callback_id: str, payload: dict[str, Any] | None = None
    ) -> Job:
        """Resume a waiting job via external callback, returning it to running.

        Use this for sequential callback patterns where the handler needs to
        continue execution with the callback payload.
        """
        return await self._raw.resume_external(callback_id, payload)

    async def heartbeat_callback(
        self, callback_id: str, timeout_seconds: float = 3600.0
    ) -> Job:
        """Reset the callback timeout for a long-running external operation.

        Call periodically to signal "still working" without completing the job.
        Resets the timeout deadline to ``now() + timeout_seconds``.
        """
        return await self._raw.heartbeat_callback(callback_id, timeout_seconds)

    async def resolve_callback(
        self,
        callback_id: str,
        payload: dict[str, Any] | None = None,
        default_action: str = "ignore",
    ) -> ResolveResult:
        """Resolve a callback with optional CEL expression evaluation."""
        return await self._raw.resolve_callback(
            callback_id, payload=payload, default_action=default_action
        )

    # ── Worker lifecycle (sync — called from async context) ─────

    def task(
        self,
        args_type: type[T],
        *,
        kind: str | None = None,
        queue: str = "default",
        output: Any = None,
    ) -> Callable[[Callable[[Job[T]], Awaitable[Any]]], Callable[[Job[T]], Awaitable[Any]]]:
        """Register a task handler (decorator).

        ``output`` declares the type the handler records with
        ``job.set_output`` (ADR-048). ``set_output`` then refuses an instance
        of another class, and the kind's descriptor publishes the type's name,
        with its JSON Schema when it is a pydantic model or pydantic is
        installed. Read it back with ``job.output_as(output)``.

        Handlers can check ``job.is_cancelled()`` for graceful cancellation.
        If an attempt outlives its deadline grace, or shutdown aborts it after
        its timeout, Awa also requests asyncio task cancellation. Release
        resources in ``finally`` and propagate ``asyncio.CancelledError``.
        This is cooperative: blocking code, spawned threads and child tasks
        require their own lifetime management.

        Example::

            @client.task(SendEmail, queue="email", output=Delivery)
            async def handle(job):
                receipt = send_email(job.args.to, job.args.subject)
                job.set_output(Delivery(message_id=receipt.id))
        """
        if output is None:
            return self._raw.worker(args_type, kind=kind, queue=queue)
        return self._raw.worker(
            args_type,
            kind=kind,
            queue=queue,
            output=output,
            output_descriptor=_output_descriptor(output),
        )

    def worker(
        self,
        args_type: type[T],
        *,
        kind: str | None = None,
        queue: str = "default",
    ) -> Callable[[Callable[[Job[T]], Awaitable[Any]]], Callable[[Job[T]], Awaitable[Any]]]:
        """Deprecated: use ``task()`` instead."""
        warnings.warn(
            "client.worker() is deprecated, use client.task() instead",
            DeprecationWarning,
            stacklevel=2,
        )
        return self.task(args_type, kind=kind, queue=queue)

    def periodic(
        self,
        name: str,
        cron_expr: str,
        args_type: type[T],
        args: T,
        *,
        timezone: str = "UTC",
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        missed_fire_policy: str = "coalesce",
    ) -> None:
        """Register a periodic (cron) job schedule.

        ``missed_fire_policy`` controls delayed evaluation: ``"coalesce"``
        enqueues only the latest due fire, while ``"catch_up"`` enqueues each
        missed fire in order.
        """
        return self._raw.periodic(
            name,
            cron_expr,
            args_type,
            args,
            timezone=timezone,
            queue=queue,
            priority=priority,
            max_attempts=max_attempts,
            tags=tags if tags is not None else [],
            metadata=metadata,
            missed_fire_policy=missed_fire_policy,
        )

    def queue_descriptor(
        self,
        queue: str,
        *,
        display_name: str | None = None,
        description: str | None = None,
        owner: str | None = None,
        docs_url: str | None = None,
        tags: list[str] | None = None,
        extra: dict[str, Any] | None = None,
    ) -> None:
        """Attach descriptive metadata to a queue.

        The display name, description, owner, docs URL, tags, and any extra
        JSON you provide show up on the admin UI's queue views and in the
        admin API. This is how operators understand what a queue is for
        without reading the worker source.

        Call before :py:meth:`start`. The queue must also appear in the
        ``queues=`` argument of :py:meth:`start` — you can't describe a
        queue this client doesn't run.

        Example::

            client.queue_descriptor(
                "email",
                display_name="Outbound email",
                owner="growth@company.com",
                docs_url="https://runbook/email",
                tags=["user-facing"],
            )
        """
        return self._raw.queue_descriptor(
            queue,
            display_name=display_name,
            description=description,
            owner=owner,
            docs_url=docs_url,
            tags=tags,
            extra=extra,
        )

    def job_kind_descriptor(
        self,
        kind: str,
        *,
        display_name: str | None = None,
        description: str | None = None,
        owner: str | None = None,
        docs_url: str | None = None,
        tags: list[str] | None = None,
        extra: dict[str, Any] | None = None,
    ) -> None:
        """Attach descriptive metadata to a job kind.

        Same shape as :py:meth:`queue_descriptor`, but for a job kind (the
        string ``@client.task(...)`` publishes — by default the snake_cased
        class name of the args type).

        Call before :py:meth:`start`. The kind must be registered with
        :py:meth:`task` or referenced from a periodic schedule.

        Example::

            @client.task(SendEmail, queue="email")
            async def send(job): ...

            client.job_kind_descriptor(
                "send_email",
                display_name="Send user email",
                description="Renders a template and hands off to SES.",
            )
        """
        return self._raw.job_kind_descriptor(
            kind,
            display_name=display_name,
            description=description,
            owner=owner,
            docs_url=docs_url,
            tags=tags,
            extra=extra,
        )

    async def start(
        self,
        queues: list[tuple[str, int]] | list[dict[str, Any]] | None = None,
        *,
        poll_interval_ms: int = 200,
        global_max_workers: int | None = None,
        completed_retention_hours: float | None = None,
        failed_retention_hours: float | None = None,
        dlq_enabled_by_default: bool = False,
        descriptor_retention_days: float | None = None,
        cleanup_batch_size: int | None = None,
        leader_election_interval_ms: int | None = None,
        maintenance_leader: bool = True,
        heartbeat_interval_ms: int | None = None,
        promote_interval_ms: int | None = None,
        heartbeat_rescue_interval_ms: int | None = None,
        heartbeat_staleness_ms: int | None = None,
        deadline_rescue_interval_ms: int | None = None,
        callback_rescue_interval_ms: int | None = None,
        rescue_pass_budget_ms: int | None = None,
        rescue_pass_max_rows: int | None = None,
        terminal_count_rollup_interval_ms: int | None = None,
        ring_authority_auto_flip: bool = False,
        queue_storage_schema: str | None = None,
        queue_storage_queue_slot_count: int = DEFAULT_QUEUE_STORAGE_QUEUE_SLOT_COUNT,
        queue_storage_lease_slot_count: int = DEFAULT_QUEUE_STORAGE_LEASE_SLOT_COUNT,
        queue_storage_claim_slot_count: int = DEFAULT_QUEUE_STORAGE_CLAIM_SLOT_COUNT,
        queue_storage_queue_stripe_count: int = DEFAULT_QUEUE_STORAGE_QUEUE_STRIPE_COUNT,
        queue_storage_queue_rotate_interval_ms: int = 1000,
        queue_storage_lease_rotate_interval_ms: int = 250,
        queue_storage_claim_rotate_interval_ms: int | None = None,
        queue_storage_prune_lock_timeout_ms: int | None = None,
        queue_storage_rotate_min_slot_age_ms: int | None = None,
        queue_storage_rotate_target_slot_bytes: int | None = None,
        queue_storage_rotate_min_slot_rows: int | None = None,
        queue_storage_rotate_max_slot_age_ms: int | None = None,
        storage_transition_role: Literal[
            "auto", "canonical_drain", "queue_storage_target"
        ] = "auto",
    ) -> None:
        """Start the worker runtime.

        ``descriptor_retention_days`` controls how long a declared queue
        or job-kind descriptor can sit un-refreshed before the maintenance
        leader deletes it from ``awa.queue_descriptors`` /
        ``awa.job_kind_descriptors``. Defaults to 30 days; pass ``0`` to
        disable retention (useful if you manage the catalog externally).

        ``dlq_enabled_by_default`` moves jobs that end in failure to the
        dead-letter queue, where they wait for an operator, instead of leaving
        them as ``failed`` rows. A ``dlq_enabled`` key in a queue dict sets it
        for that queue. Give every worker of a queue the same setting.

        Workers are queue-storage-capable by default, but during a storage
        transition ``storage_transition_role`` controls how this runtime
        participates:

        - ``"auto"`` follows ``awa.storage_status()`` and stays canonical
          until queue-storage routing becomes active
        - ``"canonical_drain"`` keeps draining canonical backlog even after
          the routing flip
        - ``"queue_storage_target"`` prepares and runs the queue-storage
          executor immediately so new work can start executing as soon as the
          cluster enters mixed transition

        Set ``queue_storage_schema`` to override the schema name; all workers
        participating in the same storage transition should agree on that
        target schema.

        ``terminal_count_rollup_interval_ms`` controls how often queue-storage
        maintenance folds pending terminal-count deltas into compact live
        counters. Exact reads include pending deltas, so the default favors
        fewer hot counter updates over immediate folding.

        ``rescue_pass_budget_ms`` (default 1000) and ``rescue_pass_max_rows``
        (default 5000) bound how long one queue-storage rescue pass keeps
        taking 500-attempt batches and how many attempts it rescues; see the
        configuration guide's "Draining a backlog of abandoned claims".

        ``queue_storage_prune_lock_timeout_ms`` sets the base lock wait for
        ring prune (default 10 ms, must be positive). Queue prune doubles the
        exclusive wait up to 310 ms and claim prune up to 320 ms. A longer
        base takes precedence. If the base is below 310 ms, queue prune can
        retry twice at the ceiling with reader gaps of 310 and 450 ms.
        Queue prune waits on ``ready_segments`` and takes other partitions
        with ``NOWAIT``. On a segment timeout or busy child during upgrade,
        it releases the exclusive locks before retrying from the segment.
        Claim prune can wait for four
        partitions in one statement. Startup warns if one wait reaches
        ``deadlock_timeout`` or the statement's lock waits can reach
        ``statement_timeout``. Neither limit bounds the entire prune.

        An upgraded database can go back to 0.6 until the ring cursors move to
        a form that 0.6 workers cannot advance. Run
        ``awa storage flip-ring-authority`` for that when you no longer need to
        roll back. With ``ring_authority_auto_flip=True`` the maintenance leader
        does it once every live runtime has been on 0.7 for 10 minutes.

        ``maintenance_leader=False`` keeps this runtime from ever contending
        for maintenance leadership. It still claims and runs jobs, heartbeats,
        publishes runtime snapshots and keeps its own periodic job
        declarations synced, but never promotes, rescues or cleans up for the
        fleet, and maintenance settings passed here only apply on a runtime
        that leads. At least one live runtime must keep the default ``True``;
        an opted-out runtime logs a warning while it sees none.

        Queue dicts also accept ``claimers`` and ``claim_batch_size`` for hot
        queue-storage queues. ``claimers`` adds dispatcher/claimer loops that
        share the queue's worker permits; benchmark ``2`` or ``4`` before
        raising it further.

        Queue dicts also accept ``ring_pin_aging_escalation`` (default
        ``True``). While a lane of the queue is starved and keeps queue prune
        from reclaiming the oldest sealed ring slot, the queue claims with a
        shorter priority-aging interval so that the lane's rows in that slot
        are served; ``False`` always claims with
        ``priority_aging_interval_ms``.

        ``queue_storage_queue_stripe_count`` is deprecated. Leave it at 1 and
        use enqueue shards or ``PartitionedQueue`` for a hot queue.
        """
        _warn_queue_stripes(queue_storage_queue_stripe_count)
        return await self._raw.start(
            queues,
            poll_interval_ms=poll_interval_ms,
            global_max_workers=global_max_workers,
            completed_retention_hours=completed_retention_hours,
            failed_retention_hours=failed_retention_hours,
            dlq_enabled_by_default=dlq_enabled_by_default,
            descriptor_retention_days=descriptor_retention_days,
            cleanup_batch_size=cleanup_batch_size,
            leader_election_interval_ms=leader_election_interval_ms,
            maintenance_leader=maintenance_leader,
            heartbeat_interval_ms=heartbeat_interval_ms,
            promote_interval_ms=promote_interval_ms,
            heartbeat_rescue_interval_ms=heartbeat_rescue_interval_ms,
            heartbeat_staleness_ms=heartbeat_staleness_ms,
            deadline_rescue_interval_ms=deadline_rescue_interval_ms,
            callback_rescue_interval_ms=callback_rescue_interval_ms,
            rescue_pass_budget_ms=rescue_pass_budget_ms,
            rescue_pass_max_rows=rescue_pass_max_rows,
            terminal_count_rollup_interval_ms=terminal_count_rollup_interval_ms,
            ring_authority_auto_flip=ring_authority_auto_flip,
            queue_storage_schema=queue_storage_schema,
            queue_storage_queue_slot_count=queue_storage_queue_slot_count,
            queue_storage_lease_slot_count=queue_storage_lease_slot_count,
            queue_storage_claim_slot_count=queue_storage_claim_slot_count,
            queue_storage_queue_stripe_count=queue_storage_queue_stripe_count,
            queue_storage_queue_rotate_interval_ms=queue_storage_queue_rotate_interval_ms,
            queue_storage_lease_rotate_interval_ms=queue_storage_lease_rotate_interval_ms,
            queue_storage_claim_rotate_interval_ms=queue_storage_claim_rotate_interval_ms,
            queue_storage_prune_lock_timeout_ms=queue_storage_prune_lock_timeout_ms,
            queue_storage_rotate_min_slot_age_ms=queue_storage_rotate_min_slot_age_ms,
            queue_storage_rotate_target_slot_bytes=queue_storage_rotate_target_slot_bytes,
            queue_storage_rotate_min_slot_rows=queue_storage_rotate_min_slot_rows,
            queue_storage_rotate_max_slot_age_ms=queue_storage_rotate_max_slot_age_ms,
            storage_transition_role=storage_transition_role,
        )


class Client:
    """Synchronous client for producers (Django, Flask, scripts).

    Use this when your application is synchronous — web frameworks
    like Django/Flask, management commands, data pipelines.

    Example::

        client = awa.Client("postgres://localhost/mydb")
        client.migrate()
        job = client.insert(SendEmail(to="alice@example.com", subject="Hi"))
        print(f"Enqueued job {job.id}")
    """

    def periodic_reconciliation(self, owner: str, revision: str, *, grace_seconds: float = 60.0) -> None:
        """Declare all registered schedules as this owner's complete desired set.

        Calling this with no schedules explicitly declares an empty desired set.
        Omit this method to retain additive registration.
        """
        self._raw.periodic_reconciliation(owner, revision, grace_seconds=grace_seconds)

    def cron_reconciliation_plan(self, owner: str) -> dict[str, Any]:
        """Explain the current declaration agreement and retirement blockers."""
        return json.loads(self._raw.cron_reconciliation_plan_sync(owner))

    def cron_owner_action(self, action: dict[str, Any], *, actor: str = "python", apply: bool = False) -> dict[str, Any]:
        """Preview an adopt, retire, retire_owner, restore, or restore_owner action; apply explicitly."""
        return json.loads(self._raw.cron_owner_action_sync(json.dumps(action), actor=actor, apply=apply))

    def __init__(
        self,
        database_url: str,
        max_connections: int = 10,
        *,
        max_lifetime_seconds: float | None = 1800.0,
    ) -> None:
        """Connect a pool of up to ``max_connections`` to ``database_url``.

        ``max_lifetime_seconds`` closes a pooled connection once it has been
        open that long. ``None`` disables the lifetime.
        """
        self._raw = RawClient(
            database_url, max_connections, max_lifetime_seconds=max_lifetime_seconds
        )

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def close(self) -> None:
        """Close the connection pool, releasing all database connections."""
        return self._raw.close_sync()

    def insert(
        self,
        args: Any,
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        run_at: Any | None = None,
        unique_opts: dict[str, Any] | None = None,
        ordering_key: bytes | str | None = None,
    ) -> Job:
        """Insert a job. Returns a ``Job`` object."""
        return self._raw.insert_sync(
            args,
            kind=kind,
            queue=queue,
            priority=priority,
            max_attempts=max_attempts,
            tags=tags if tags is not None else [],
            metadata=_trace.inject_traceparent(metadata),
            run_at=run_at,
            unique_opts=unique_opts,
            ordering_key=ordering_key,
        )

    def insert_many_copy(
        self,
        jobs: list[Any],
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        run_at: Any | None = None,
        unique_opts: dict[str, Any] | None = None,
        ordering_key: bytes | str | None = None,
        opts: list[dict[str, Any] | None] | None = None,
    ) -> list[Job]:
        """Bulk insert jobs through the compatibility COPY surface.

        Batch-level keyword arguments are defaults. ``opts`` can override
        ``queue`` and ``ordering_key`` per job.
        """
        return self._raw.insert_many_copy_sync(
            jobs,
            kind=kind,
            queue=queue,
            priority=priority,
            max_attempts=max_attempts,
            tags=tags if tags is not None else [],
            metadata=_trace.inject_traceparent(metadata),
            run_at=run_at,
            unique_opts=unique_opts,
            ordering_key=ordering_key,
            opts=opts,
        )

    def enqueue_many_copy(
        self,
        jobs: list[Any],
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        run_at: Any | None = None,
        unique_opts: dict[str, Any] | None = None,
        ordering_key: bytes | str | None = None,
        opts: list[dict[str, Any] | None] | None = None,
        queue_storage_queue_stripe_count: int = DEFAULT_QUEUE_STORAGE_QUEUE_STRIPE_COUNT,
    ) -> int:
        """Enqueue jobs into active queue storage using direct COPY.

        Batch-level keyword arguments are defaults. ``opts`` can override
        ``queue`` and ``ordering_key`` per job.

        ``queue_storage_queue_stripe_count`` is deprecated. Leave it at 1 and
        use enqueue shards for a hot queue.
        """
        _warn_queue_stripes(queue_storage_queue_stripe_count)
        return self._raw.enqueue_many_copy_sync(
            jobs,
            kind=kind,
            queue=queue,
            priority=priority,
            max_attempts=max_attempts,
            tags=tags if tags is not None else [],
            metadata=_trace.inject_traceparent(metadata),
            run_at=run_at,
            unique_opts=unique_opts,
            ordering_key=ordering_key,
            opts=opts,
            queue_storage_queue_stripe_count=queue_storage_queue_stripe_count,
        )

    def migrate(self) -> None:
        """Run database migrations.

        Logs the schema versions and the time taken to the ``awa.migrations``
        logger at ``INFO``.
        """
        with log_migration() as done:
            done(self._raw.migrate_sync())

    def install_queue_storage(
        self,
        *,
        schema: str = DEFAULT_QUEUE_STORAGE_SCHEMA,
        queue_slot_count: int = DEFAULT_QUEUE_STORAGE_QUEUE_SLOT_COUNT,
        lease_slot_count: int = DEFAULT_QUEUE_STORAGE_LEASE_SLOT_COUNT,
        reset: bool = False,
    ) -> None:
        """Install and activate a queue-storage backend schema.

        This is a low-level helper for tests and explicit queue-storage-only
        setups. It prepares the schema and selects it as the active backend
        immediately. For the staged storage transition (existing canonical
        clusters moving to queue storage), use the dedicated
        storage-transition commands instead.
        """
        return self._raw.install_queue_storage_sync(
            schema=schema,
            queue_slot_count=queue_slot_count,
            lease_slot_count=lease_slot_count,
            reset=reset,
        )

    def transaction(self) -> SyncTransaction:
        """Start a sync transaction (use as context manager)."""
        return self._raw.transaction_sync()

    def get_job(self, job_id: int) -> Job:
        """Fetch a job by ID."""
        return self._raw.get_job_sync(job_id)

    def retry(self, job_id: int) -> Job | None:
        """Retry a failed/cancelled job."""
        return self._raw.retry_sync(job_id)

    def cancel(self, job_id: int) -> Job | None:
        """Cancel a job.

        Pending/waiting jobs transition to ``cancelled`` immediately.
        Running jobs are cancelled in storage and, if the exact attempt is
        still in-flight on a worker process, the handler can observe
        ``job.is_cancelled()`` and exit cooperatively.
        """
        return self._raw.cancel_sync(job_id)

    def cancel_by_unique_key(
        self,
        kind: str,
        *,
        queue: str | None = None,
        args: Any | None = None,
        period_bucket: int | None = None,
    ) -> Job | None:
        """Cancel a job by its unique key components."""
        return self._raw.cancel_by_unique_key_sync(
            kind, queue=queue, args=args, period_bucket=period_bucket
        )

    def retry_failed(
        self, *, kind: str | None = None, queue: str | None = None
    ) -> RetryFailedResult:
        """Retry all failed jobs matching the filter.

        Returns a :class:`RetryFailedResult` with ``jobs`` (the rows moved
        back to available), ``matched`` (unique failed jobs the filter scanned;
        ``matched - len(jobs)`` raced or were pruned past retention), and
        ``pruned_failed_count`` (cumulative failed rows pruned past retention
        for the queue, or ``None`` when filtering by kind).
        """
        return self._raw.retry_failed_sync(kind=kind, queue=queue)

    def discard_failed(self, kind: str) -> int:
        """Delete all failed jobs of a given kind."""
        return self._raw.discard_failed_sync(kind)

    def pause_queue(self, queue: str, paused_by: str | None = None) -> None:
        """Pause a queue."""
        return self._raw.pause_queue_sync(queue, paused_by)

    def resume_queue(self, queue: str) -> None:
        """Resume a paused queue."""
        return self._raw.resume_queue_sync(queue)

    def drain_queue(self, queue: str) -> int:
        """Cancel all pending jobs in a queue."""
        return self._raw.drain_queue_sync(queue)

    def flush_admin_metadata(self) -> None:
        """Drain dirty keys and recompute cached admin counters."""
        return self._raw.flush_admin_metadata_sync()

    def dump_job(self, job_id: int) -> str:
        """Return a pretty JSON snapshot of a job and its lifecycle metadata."""
        return self._raw.dump_job_sync(job_id)

    def dump_run(self, job_id: int, attempt: int | None = None) -> str:
        """Return a pretty JSON snapshot of a single attempt run."""
        return self._raw.dump_run_sync(job_id, attempt)

    def storage_status(self) -> str:
        """Return a pretty JSON storage-transition status report."""
        return self._raw.storage_status_sync()

    def list_cron_jobs(self) -> list[dict[str, Any]]:
        """Return the registered cron/periodic schedules."""
        import json
        return json.loads(self._raw.list_cron_jobs_sync())

    def delete_cron_job(self, name: str) -> bool:
        """Delete a cron schedule by name. Returns ``True`` if it existed."""
        return self._raw.delete_cron_job_sync(name)

    def upsert_cron_job(
        self,
        name: str,
        cron_expr: str,
        args: Any,
        *,
        kind: str | None = None,
        timezone: str = "UTC",
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        missed_fire_policy: str = "coalesce",
    ) -> None:
        """Create or update a cron schedule while the application runs.

        Unlike :py:meth:`periodic`, the row is written to ``awa.cron_jobs``
        immediately and the maintenance leader evaluates it without a
        restart. ``args`` is a dataclass, pydantic model or dict; the job
        kind comes from its class name as in :py:meth:`insert`, or from
        ``kind``. Idempotent by ``name``. The row has no owner, so owner
        reconciliation never retires it, and it cannot replace a schedule
        owned by an authoritative owner (raises ``ValidationError``).
        """
        return self._raw.upsert_cron_job_sync(
            name,
            cron_expr,
            args,
            kind=kind,
            timezone=timezone,
            queue=queue,
            priority=priority,
            max_attempts=max_attempts,
            tags=tags if tags is not None else [],
            metadata=metadata,
            missed_fire_policy=missed_fire_policy,
        )

    def pause_cron_job(self, name: str, *, paused_by: str | None = None) -> bool:
        """Pause a cron schedule. Returns ``True`` if it existed."""
        return self._raw.pause_cron_job_sync(name, paused_by=paused_by)

    def resume_cron_job(self, name: str) -> bool:
        """Resume a paused cron schedule. Returns ``True`` if it existed."""
        return self._raw.resume_cron_job_sync(name)

    def trigger_cron_job(self, name: str) -> Job:
        """Enqueue one job from a schedule now, without moving its next fire.

        Works on paused schedules. Raises ``ValidationError`` if the
        schedule does not exist.
        """
        return self._raw.trigger_cron_job_sync(name)

    def queue_stats(self) -> list[QueueStat]:
        """Per-queue statistics."""
        return self._raw.queue_stats_sync()

    def list_jobs(
        self,
        *,
        state: str | None = None,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        before_id: int | None = None,
        limit: int = 100,
    ) -> list[Job]:
        """List jobs newest first. ``find_jobs`` takes the full filter."""
        return self._raw.list_jobs_sync(
            state=state,
            kind=kind,
            queue=queue,
            tag=tag,
            before_id=before_id,
            limit=limit,
        )

    def find_jobs(
        self,
        filter: JobFilter | None = None,
        *,
        before_id: int | None = None,
        limit: int = 100,
        **fields: Any,
    ) -> list[Job]:
        """Jobs matching a filter, newest first (ADR-049)."""
        return self._raw.find_jobs_sync(
            _merge_filter(filter, fields), before_id=before_id, limit=limit
        )

    def count_jobs(self, filter: JobFilter | None = None, **fields: Any) -> JobCount:
        """How many jobs a filter selects, exact up to 10,000."""
        return self._raw.count_jobs_sync(_merge_filter(filter, fields))

    # --- Durable batch operations (sync) ----------------------------------

    def preview_batch_operation(
        self,
        op_kind: BatchOperationKind,
        *,
        spec: dict[str, Any] | None = None,
        filter: BatchOperationFilter | None = None,
    ) -> BatchOperationPreview:
        """Preview a durable batch operation without submitting it."""
        return self._raw.preview_batch_operation_sync(op_kind, spec or {}, filter=filter)

    def submit_batch_operation(
        self,
        op_kind: BatchOperationKind,
        *,
        spec: dict[str, Any] | None = None,
        filter: BatchOperationFilter | None = None,
        submitted_by: str | None = None,
        allow_all: bool = False,
    ) -> BatchOperation:
        """Submit a durable batch operation for maintenance-led execution."""
        return self._raw.submit_batch_operation_sync(
            op_kind,
            spec or {},
            filter=filter,
            submitted_by=submitted_by,
            allow_all=allow_all,
        )

    def preview_set_priority(
        self,
        priority: int,
        *,
        filter: BatchOperationFilter | None = None,
    ) -> BatchOperationPreview:
        """Preview reprioritizing queued `available` / `scheduled` jobs."""
        return self.preview_batch_operation(
            "set_priority", spec={"priority": priority}, filter=filter
        )

    def set_priority(
        self,
        priority: int,
        *,
        filter: BatchOperationFilter | None = None,
        submitted_by: str | None = None,
        allow_all: bool = False,
    ) -> BatchOperation:
        """Submit a durable batch operation that changes queued job priority."""
        return self.submit_batch_operation(
            "set_priority",
            spec={"priority": priority},
            filter=filter,
            submitted_by=submitted_by,
            allow_all=allow_all,
        )

    def preview_move_queue(
        self,
        queue: str,
        *,
        priority: int | None = None,
        filter: BatchOperationFilter | None = None,
    ) -> BatchOperationPreview:
        """Preview moving queued `available` / `scheduled` jobs to another queue."""
        spec: dict[str, Any] = {"queue": queue}
        if priority is not None:
            spec["priority"] = priority
        return self.preview_batch_operation("move_queue", spec=spec, filter=filter)

    def move_queue(
        self,
        queue: str,
        *,
        priority: int | None = None,
        filter: BatchOperationFilter | None = None,
        submitted_by: str | None = None,
        allow_all: bool = False,
    ) -> BatchOperation:
        """Submit a durable batch operation that moves queued jobs to another queue."""
        spec: dict[str, Any] = {"queue": queue}
        if priority is not None:
            spec["priority"] = priority
        return self.submit_batch_operation(
            "move_queue",
            spec=spec,
            filter=filter,
            submitted_by=submitted_by,
            allow_all=allow_all,
        )

    def list_batch_operations(
        self,
        *,
        state: BatchOperationState | None = None,
        limit: int = 100,
    ) -> list[BatchOperation]:
        """List recent durable batch operations."""
        return self._raw.list_batch_operations_sync(state=state, limit=limit)

    def get_batch_operation(self, operation_id: str) -> BatchOperation:
        """Fetch one durable batch operation by UUID."""
        return self._raw.get_batch_operation_sync(operation_id)

    def cancel_batch_operation(self, operation_id: str) -> BatchOperation:
        """Request cooperative cancellation for an active batch operation."""
        return self._raw.cancel_batch_operation_sync(operation_id)

    def purge_batch_operations(
        self,
        before: dt.datetime,
        *,
        limit: int = 1000,
    ) -> int:
        """Purge finalized batch operations whose `finalized_at` is before `before`."""
        return self._raw.purge_batch_operations_sync(before, limit=limit)

    def health_check(self) -> HealthCheck:
        """Runtime health check."""
        return self._raw.health_check_sync()

    # ── External callbacks (sync) ───────────────────────────────

    def complete_external(
        self,
        callback_id: str,
        payload: dict[str, Any] | None = None,
        *,
        output: Any = None,
    ) -> Job:
        """Complete a waiting job via external callback.

        The payload is not stored. ``output``, when given, is stored as the
        job's output (ADR-048); an invalid one raises ``OutputError`` and
        completes nothing.
        """
        return self._raw.complete_external_sync(callback_id, payload, output=output)

    def fail_external(self, callback_id: str, error: str) -> Job:
        """Fail a waiting job via external callback."""
        return self._raw.fail_external_sync(callback_id, error)

    def retry_external(self, callback_id: str) -> Job:
        """Retry a waiting job via external callback."""
        return self._raw.retry_external_sync(callback_id)

    def resume_external(
        self, callback_id: str, payload: dict[str, Any] | None = None
    ) -> Job:
        """Resume a waiting job via external callback, returning it to running."""
        return self._raw.resume_external_sync(callback_id, payload)

    def heartbeat_callback(
        self, callback_id: str, timeout_seconds: float = 3600.0
    ) -> Job:
        """Reset the callback timeout for a long-running external operation."""
        return self._raw.heartbeat_callback_sync(callback_id, timeout_seconds)

    def resolve_callback(
        self,
        callback_id: str,
        payload: dict[str, Any] | None = None,
        default_action: str = "ignore",
    ) -> ResolveResult:
        """Resolve a callback with optional CEL expression evaluation."""
        return self._raw.resolve_callback_sync(
            callback_id, payload=payload, default_action=default_action
        )

    # --- Dead Letter Queue (sync) -----------------------------------------

    def list_dlq(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: JobFilter | None = None,
        before_id: int | None = None,
        before_dlq_at: dt.datetime | None = None,
        limit: int = 100,
    ) -> list[DlqEntry]:
        """List DLQ entries, newest first. Use `(before_dlq_at, before_id)` as the cursor."""
        return self._raw.list_dlq_sync(
            kind=kind,
            queue=queue,
            tag=tag,
            filter=filter,
            before_id=before_id,
            before_dlq_at=before_dlq_at,
            limit=limit,
        )

    def get_dlq_job(self, job_id: int) -> DlqEntry | None:
        """Fetch a DLQ entry by id."""
        return self._raw.get_dlq_job_sync(job_id)

    def dlq_depth(self, *, queue: str | None = None) -> int:
        """Total DLQ depth, optionally filtered by queue."""
        return self._raw.dlq_depth_sync(queue=queue)

    def dlq_depth_by_queue(self) -> list[tuple[str, int]]:
        """DLQ depth grouped by queue."""
        return self._raw.dlq_depth_by_queue_sync()

    def retry_from_dlq(
        self,
        job_id: int,
        *,
        run_at: dt.datetime | None = None,
        priority: int | None = None,
        queue: str | None = None,
    ) -> Job | None:
        """Revive a DLQ'd job."""
        return self._raw.retry_from_dlq_sync(
            job_id, run_at=run_at, priority=priority, queue=queue
        )

    def bulk_retry_from_dlq(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: JobFilter | None = None,
        allow_all: bool = False,
    ) -> BatchOperation:
        """Submit a `retry_from_dlq` batch operation for the DLQ rows matching
        the filter and return it; the maintenance leader applies it."""
        return self._raw.bulk_retry_from_dlq_sync(
            kind=kind, queue=queue, tag=tag, filter=filter, allow_all=allow_all
        )

    def move_failed_to_dlq(self, job_id: int, reason: str) -> DlqEntry | None:
        """Move an already-failed job into the DLQ."""
        return self._raw.move_failed_to_dlq_sync(job_id, reason)

    def bulk_move_failed_to_dlq(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        reason: str = "manual",
        allow_all: bool = False,
    ) -> int:
        """Bulk-move failed jobs into the DLQ."""
        return self._raw.bulk_move_failed_to_dlq_sync(
            kind=kind, queue=queue, reason=reason, allow_all=allow_all
        )

    def purge_dlq_job(self, job_id: int) -> bool:
        """Delete a single DLQ row."""
        return self._raw.purge_dlq_job_sync(job_id)

    def purge_dlq(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: JobFilter | None = None,
        allow_all: bool = False,
    ) -> BatchOperation:
        """Submit a `purge_dlq` batch operation for the DLQ rows matching the
        filter and return it; the maintenance leader applies it."""
        return self._raw.purge_dlq_sync(
            kind=kind, queue=queue, tag=tag, filter=filter, allow_all=allow_all
        )

    def purge_dlq_before(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: JobFilter | None = None,
        before_id: int | None = None,
        before_dlq_at: dt.datetime | None = None,
        allow_all: bool = False,
    ) -> int:
        """Delete, in one transaction, the DLQ rows matching the filter that
        sort before the `(before_dlq_at, before_id)` cursor. Needs at least
        one of `before_id` / `before_dlq_at`. Returns the deleted count."""
        return self._raw.purge_dlq_before_sync(
            kind=kind,
            queue=queue,
            tag=tag,
            filter=filter,
            before_id=before_id,
            before_dlq_at=before_dlq_at,
            allow_all=allow_all,
        )
