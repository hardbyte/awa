"""Type stubs for awa._awa (PyO3 extension module)."""

from __future__ import annotations

import datetime
from enum import IntEnum
from typing import Any, Awaitable, Callable, Generic, Sequence, TypeVar

from typing_extensions import Self

T = TypeVar("T")
O = TypeVar("O")

class JobState(IntEnum):
    Scheduled = ...
    Available = ...
    Running = ...
    Completed = ...
    Retryable = ...
    Failed = ...
    Cancelled = ...
    WaitingExternal = ...
    def __str__(self) -> str: ...

class PartitionedQueue:
    """Deterministic physical queue partitions for one hot logical queue."""

    def __new__(cls, logical_queue: str, partitions: int) -> Self: ...
    @classmethod
    def from_physical_queues(
        cls, logical_queue: str, physical_queues: Sequence[str]
    ) -> PartitionedQueue: ...
    @property
    def logical_queue(self) -> str: ...
    @property
    def physical_queues(self) -> list[str]: ...
    @property
    def partitions(self) -> int: ...
    def queue_for_key(self, key: bytes | str) -> str: ...
    def queue_for_index(self, index: int) -> str: ...
    def route_by_key(self, key: bytes | str) -> dict[str, str | bytes]: ...
    def route_by_index(self, index: int) -> dict[str, str]: ...
    def queue_configs(
        self,
        max_workers_per_partition: int | None = None,
        *,
        min_workers_per_partition: int | None = None,
        weight: int = 1,
        rate_limit_per_partition: tuple[float, int] | None = None,
        priority_aging_interval_ms: int | None = None,
        deadline_duration_ms: int | None = None,
        claimers: int | None = None,
        claim_batch_size: int | None = None,
        ring_pin_aging_escalation: bool | None = None,
    ) -> list[dict[str, Any]]: ...
    def __len__(self) -> int: ...
    def __repr__(self) -> str: ...

class QueueStat:
    @property
    def queue(self) -> str: ...
    @property
    def total_queued(self) -> int: ...
    @property
    def scheduled(self) -> int: ...
    @property
    def available(self) -> int: ...
    @property
    def available_is_estimate(self) -> bool: ...
    @property
    def retryable(self) -> int: ...
    @property
    def running(self) -> int: ...
    @property
    def failed(self) -> int: ...
    @property
    def waiting_external(self) -> int: ...
    @property
    def completed_last_hour(self) -> int: ...
    @property
    def lag_seconds(self) -> float | None: ...
    @property
    def paused(self) -> bool: ...

class CallbackToken:
    @property
    def id(self) -> str: ...

class DlqEntry:
    """An entry in the Dead Letter Queue.

    Combines the original `Job` snapshot with DLQ-specific metadata (reason
    for moving, timestamp, and the run_lease of the final attempt).
    """

    @property
    def job(self) -> Job[dict[str, Any]]: ...
    @property
    def reason(self) -> str: ...
    @property
    def dlq_at(self) -> datetime.datetime: ...
    @property
    def original_run_lease(self) -> int: ...

class Job(Generic[T]):
    @property
    def id(self) -> int: ...
    @property
    def kind(self) -> str: ...
    @property
    def queue(self) -> str: ...
    @property
    def state(self) -> JobState: ...
    @property
    def priority(self) -> int: ...
    @property
    def attempt(self) -> int: ...
    @property
    def run_lease(self) -> int: ...
    @property
    def max_attempts(self) -> int: ...
    @property
    def tags(self) -> list[str]: ...
    @property
    def args(self) -> T: ...
    @property
    def metadata(self) -> dict[str, Any]: ...
    @property
    def traceparent(self) -> str | None: ...
    @property
    def errors(self) -> list[dict[str, Any]]: ...
    @property
    def run_at(self) -> str: ...
    @property
    def deadline(self) -> str | None: ...
    @property
    def created_at(self) -> str: ...
    @property
    def finalized_at(self) -> str | None: ...
    @property
    def progress(self) -> dict[str, Any] | None: ...
    @property
    def output(self) -> Any: ...
    def set_output(self, value: Any) -> None: ...
    def clear_output(self) -> None: ...
    def output_as(self, tp: type[O]) -> O | None: ...
    def error_output_as(self, tp: type[O]) -> O | None: ...
    def enqueue_on_completion(
        self,
        args: Any,
        *,
        kind: str | None = None,
        queue: str | None = None,
        priority: int | None = None,
        max_attempts: int | None = None,
        tags: list[str] | None = None,
        metadata: dict[str, Any] | None = None,
        run_at: datetime.datetime | None = None,
        unique_opts: dict[str, Any] | None = None,
        ordering_key: bytes | str | None = None,
    ) -> None: ...
    def is_cancelled(self) -> bool: ...
    def set_progress(self, percent: int, message: str | None = None) -> None: ...
    def update_metadata(self, updates: dict[str, Any]) -> None: ...
    async def flush_progress(self) -> None: ...
    def flush_progress_sync(self) -> None: ...
    async def register_callback(
        self,
        timeout_seconds: float = 3600.0,
        filter: str | None = None,
        on_complete: str | None = None,
        on_fail: str | None = None,
        transform: str | None = None,
    ) -> CallbackToken: ...
    async def wait_for_callback(self, token: CallbackToken) -> Any: ...
    @property
    def attempt_token(self) -> dict[str, int | None] | None: ...
    async def assert_attempt(self, tx: Transaction) -> JobState: ...
    def assert_attempt_sync(self, tx: SyncTransaction) -> JobState: ...

class ResolveResult:
    @property
    def outcome(self) -> str: ...
    @property
    def job(self) -> Job[dict[str, Any]] | None: ...
    @property
    def payload(self) -> Any: ...
    @property
    def reason(self) -> str | None: ...
    def is_completed(self) -> bool: ...
    def is_failed(self) -> bool: ...
    def is_ignored(self) -> bool: ...

class RetryFailedResult:
    @property
    def jobs(self) -> list[Job[dict[str, Any]]]: ...
    @property
    def matched(self) -> int: ...
    @property
    def pruned_failed_count(self) -> int | None: ...

class QueueHealth:
    @property
    def in_flight(self) -> int: ...
    @property
    def available(self) -> int: ...
    @property
    def max_workers(self) -> int | None: ...
    @property
    def min_workers(self) -> int | None: ...
    @property
    def weight(self) -> int | None: ...
    @property
    def overflow_held(self) -> int | None: ...

class HealthCheck:
    @property
    def healthy(self) -> bool: ...
    @property
    def postgres_connected(self) -> bool: ...
    @property
    def poll_loop_alive(self) -> bool: ...
    @property
    def heartbeat_alive(self) -> bool: ...
    @property
    def shutting_down(self) -> bool: ...
    @property
    def leader(self) -> bool: ...
    @property
    def queues(self) -> dict[str, QueueHealth]: ...

class RetryAfter:
    """Retry this failed attempt after a caller-chosen delay.

    Increments ``attempt`` and counts against ``max_attempts``: a retry
    requested on the final attempt exhausts the job into failed/DLQ. For
    indefinite rescheduling that must not consume the attempt budget,
    return ``Snooze`` instead.
    """

    seconds: float
    def __new__(cls, seconds: float) -> Self: ...

class Snooze:
    """Reschedule without counting a failed attempt (``attempt`` unchanged)."""

    seconds: float
    def __new__(cls, seconds: float) -> Self: ...

class Cancel:
    reason: str
    def __new__(cls, reason: str = "cancelled by handler") -> Self: ...

class WaitForCallback:
    callback_id: str
    def __new__(cls, token: CallbackToken) -> Self: ...

class Transaction:
    async def execute(self, query: str, *args: Any) -> int: ...
    async def fetch_one(self, query: str, *args: Any) -> dict[str, Any]: ...
    async def fetch_optional(self, query: str, *args: Any) -> dict[str, Any] | None: ...
    async def fetch_all(self, query: str, *args: Any) -> list[dict[str, Any]]: ...
    async def insert(
        self,
        args: Any,
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] = [],
        metadata: dict[str, Any] | None = None,
        run_at: datetime.datetime | None = None,
        unique_opts: dict[str, Any] | None = None,
        ordering_key: bytes | str | None = None,
    ) -> Job[dict[str, Any]]: ...
    async def insert_many(
        self,
        jobs: list[Any],
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] = [],
        metadata: dict[str, Any] | None = None,
        run_at: datetime.datetime | None = None,
        ordering_key: bytes | str | None = None,
    ) -> list[Job[dict[str, Any]]]: ...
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
        tags: list[str] = [],
        metadata: dict[str, Any] | None = None,
        missed_fire_policy: str = "coalesce",
    ) -> None: ...
    async def commit(self) -> None: ...
    async def rollback(self) -> None: ...
    async def __aenter__(self) -> Transaction: ...
    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any | None,
    ) -> bool: ...

class SyncTransaction:
    def execute(self, query: str, *args: Any) -> int: ...
    def fetch_one(self, query: str, *args: Any) -> dict[str, Any]: ...
    def fetch_optional(self, query: str, *args: Any) -> dict[str, Any] | None: ...
    def fetch_all(self, query: str, *args: Any) -> list[dict[str, Any]]: ...
    def insert(
        self,
        args: Any,
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] = [],
        metadata: dict[str, Any] | None = None,
        run_at: datetime.datetime | None = None,
        unique_opts: dict[str, Any] | None = None,
        ordering_key: bytes | str | None = None,
    ) -> Job[dict[str, Any]]: ...
    def insert_many(
        self,
        jobs: list[Any],
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] = [],
        metadata: dict[str, Any] | None = None,
        run_at: datetime.datetime | None = None,
        ordering_key: bytes | str | None = None,
    ) -> list[Job[dict[str, Any]]]: ...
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
        tags: list[str] = [],
        metadata: dict[str, Any] | None = None,
        missed_fire_policy: str = "coalesce",
    ) -> None: ...
    def commit(self) -> None: ...
    def rollback(self) -> None: ...
    def __enter__(self) -> SyncTransaction: ...
    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc_val: BaseException | None,
        exc_tb: Any | None,
    ) -> bool: ...

class Client:
    def periodic_reconciliation(self, owner: str, revision: str, *, grace_seconds: float = 60.0) -> None: ...
    async def cron_reconciliation_plan(self, owner: str) -> str: ...
    def cron_reconciliation_plan_sync(self, owner: str) -> str: ...
    async def cron_owner_action(self, action_json: str, *, actor: str = "python", apply: bool = False) -> str: ...
    def cron_owner_action_sync(self, action_json: str, *, actor: str = "python", apply: bool = False) -> str: ...
    def __new__(
        cls,
        database_url: str,
        max_connections: int = 10,
        *,
        max_lifetime_seconds: float | None = 1800.0,
    ) -> Self: ...
    # Async methods
    async def insert(
        self,
        args: Any,
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] = [],
        metadata: dict[str, Any] | None = None,
        run_at: datetime.datetime | None = None,
        unique_opts: dict[str, Any] | None = None,
        ordering_key: bytes | str | None = None,
    ) -> Job[dict[str, Any]]: ...
    async def migrate(self) -> None: ...
    # The raw client takes every argument; `awa.AsyncClient` and `awa.Client`
    # supply the defaults.
    async def install_queue_storage(
        self,
        schema: str,
        queue_slot_count: int,
        lease_slot_count: int,
        reset: bool,
    ) -> None: ...
    async def prepare_queue_storage_schema(
        self,
        schema: str,
        queue_slot_count: int,
        lease_slot_count: int,
    ) -> None: ...
    async def transaction(self) -> Transaction: ...
    def worker(
        self,
        args_type: type[T],
        *,
        kind: str | None = None,
        queue: str = "default",
        output: Any = None,
        output_descriptor: dict[str, Any] | None = None,
    ) -> Callable[[Callable[[Job[T]], Awaitable[Any]]], Callable[[Job[T]], Awaitable[Any]]]: ...
    async def retry(self, job_id: int) -> Job[dict[str, Any]] | None: ...
    async def cancel(self, job_id: int) -> Job[dict[str, Any]] | None: ...
    async def cancel_by_unique_key(
        self,
        kind: str,
        *,
        queue: str | None = None,
        args: Any | None = None,
        period_bucket: int | None = None,
    ) -> Job[dict[str, Any]] | None: ...
    async def retry_failed(
        self, *, kind: str | None = None, queue: str | None = None
    ) -> RetryFailedResult: ...
    async def discard_failed(self, kind: str) -> int: ...
    async def pause_queue(
        self, queue: str, paused_by: str | None = None
    ) -> None: ...
    async def resume_queue(self, queue: str) -> None: ...
    async def drain_queue(self, queue: str) -> int: ...
    async def flush_admin_metadata(self) -> None: ...
    async def dump_job(self, job_id: int) -> str: ...
    async def dump_run(self, job_id: int, attempt: int | None = None) -> str: ...
    async def storage_status(self) -> str: ...
    async def list_cron_jobs(self) -> str: ...
    async def delete_cron_job(self, name: str) -> bool: ...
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
        tags: list[str] = [],
        metadata: dict[str, Any] | None = None,
        missed_fire_policy: str = "coalesce",
    ) -> None: ...
    async def pause_cron_job(self, name: str, *, paused_by: str | None = None) -> bool: ...
    async def resume_cron_job(self, name: str) -> bool: ...
    async def trigger_cron_job(self, name: str) -> Job[dict[str, Any]]: ...
    async def queue_stats(self) -> list[QueueStat]: ...
    async def list_jobs(
        self,
        *,
        state: str | None = None,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        before_id: int | None = None,
        limit: int = 100,
    ) -> list[Job[dict[str, Any]]]: ...
    async def find_jobs(
        self,
        filter: dict[str, Any] | None = None,
        *,
        before_id: int | None = None,
        limit: int = 100,
    ) -> list[Job[dict[str, Any]]]: ...
    async def count_jobs(self, filter: dict[str, Any] | None = None) -> dict[str, Any]: ...
    async def get_job(self, job_id: int) -> Job[dict[str, Any]]: ...
    async def preview_batch_operation(
        self,
        op_kind: str,
        spec: dict[str, Any],
        *,
        filter: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    async def submit_batch_operation(
        self,
        op_kind: str,
        spec: dict[str, Any],
        *,
        filter: dict[str, Any] | None = None,
        submitted_by: str | None = None,
        allow_all: bool = False,
    ) -> dict[str, Any]: ...
    async def list_batch_operations(
        self,
        *,
        state: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]: ...
    async def get_batch_operation(self, id: str) -> dict[str, Any]: ...
    async def cancel_batch_operation(self, id: str) -> dict[str, Any]: ...
    async def purge_batch_operations(
        self,
        before: datetime.datetime,
        *,
        limit: int = 1000,
    ) -> int: ...
    async def list_dlq(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: dict[str, Any] | None = None,
        before_id: int | None = None,
        before_dlq_at: datetime.datetime | None = None,
        limit: int = 100,
    ) -> list[DlqEntry]: ...
    def list_dlq_sync(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: dict[str, Any] | None = None,
        before_id: int | None = None,
        before_dlq_at: datetime.datetime | None = None,
        limit: int = 100,
    ) -> list[DlqEntry]: ...
    async def get_dlq_job(self, job_id: int) -> DlqEntry | None: ...
    def get_dlq_job_sync(self, job_id: int) -> DlqEntry | None: ...
    async def dlq_depth(self, *, queue: str | None = None) -> int: ...
    def dlq_depth_sync(self, *, queue: str | None = None) -> int: ...
    async def dlq_depth_by_queue(self) -> list[tuple[str, int]]: ...
    def dlq_depth_by_queue_sync(self) -> list[tuple[str, int]]: ...
    async def retry_from_dlq(
        self,
        job_id: int,
        *,
        run_at: datetime.datetime | None = None,
        priority: int | None = None,
        queue: str | None = None,
    ) -> Job[dict[str, Any]] | None: ...
    def retry_from_dlq_sync(
        self,
        job_id: int,
        *,
        run_at: datetime.datetime | None = None,
        priority: int | None = None,
        queue: str | None = None,
    ) -> Job[dict[str, Any]] | None: ...
    async def bulk_retry_from_dlq(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: dict[str, Any] | None = None,
        allow_all: bool = False,
    ) -> dict[str, Any]: ...
    def bulk_retry_from_dlq_sync(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: dict[str, Any] | None = None,
        allow_all: bool = False,
    ) -> dict[str, Any]: ...
    async def move_failed_to_dlq(self, job_id: int, reason: str) -> DlqEntry | None: ...
    def move_failed_to_dlq_sync(self, job_id: int, reason: str) -> DlqEntry | None: ...
    async def bulk_move_failed_to_dlq(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        reason: str = "manual",
        allow_all: bool = False,
    ) -> int: ...
    def bulk_move_failed_to_dlq_sync(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        reason: str = "manual",
        allow_all: bool = False,
    ) -> int: ...
    async def purge_dlq_job(self, job_id: int) -> bool: ...
    def purge_dlq_job_sync(self, job_id: int) -> bool: ...
    async def purge_dlq(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: dict[str, Any] | None = None,
        allow_all: bool = False,
    ) -> dict[str, Any]: ...
    async def purge_dlq_before(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: dict[str, Any] | None = None,
        before_id: int | None = None,
        before_dlq_at: datetime.datetime | None = None,
        allow_all: bool = False,
    ) -> int: ...
    def purge_dlq_sync(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: dict[str, Any] | None = None,
        allow_all: bool = False,
    ) -> dict[str, Any]: ...
    def purge_dlq_before_sync(
        self,
        *,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        filter: dict[str, Any] | None = None,
        before_id: int | None = None,
        before_dlq_at: datetime.datetime | None = None,
        allow_all: bool = False,
    ) -> int: ...
    async def health_check(self) -> HealthCheck: ...
    async def insert_many_copy(
        self,
        jobs: list[Any],
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] = [],
        metadata: dict[str, Any] | None = None,
        run_at: datetime.datetime | None = None,
        unique_opts: dict[str, Any] | None = None,
        ordering_key: bytes | str | None = None,
        opts: list[dict[str, Any] | None] | None = None,
    ) -> list[Job[dict[str, Any]]]: ...
    async def enqueue_many_copy(
        self,
        jobs: list[Any],
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] = [],
        metadata: dict[str, Any] | None = None,
        run_at: datetime.datetime | None = None,
        unique_opts: dict[str, Any] | None = None,
        ordering_key: bytes | str | None = None,
        opts: list[dict[str, Any] | None] | None = None,
        queue_storage_queue_stripe_count: int = 1,
    ) -> int: ...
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
        tags: list[str] = [],
        metadata: dict[str, Any] | None = None,
        missed_fire_policy: str = "coalesce",
    ) -> None: ...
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
    ) -> None: ...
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
    ) -> None: ...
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
        ring_authority_auto_flip: bool = True,
        queue_storage_schema: str | None = None,
        queue_storage_queue_slot_count: int = 16,
        queue_storage_lease_slot_count: int = 8,
        queue_storage_claim_slot_count: int = 8,
        queue_storage_queue_stripe_count: int = 1,
        queue_storage_queue_rotate_interval_ms: int = 1000,
        queue_storage_lease_rotate_interval_ms: int = 1000,
        queue_storage_claim_rotate_interval_ms: int | None = None,
        queue_storage_prune_lock_timeout_ms: int | None = None,
        queue_storage_rotate_min_slot_age_ms: int | None = None,
        queue_storage_rotate_target_slot_bytes: int | None = None,
        queue_storage_rotate_min_slot_rows: int | None = None,
        queue_storage_rotate_max_slot_age_ms: int | None = None,
        storage_transition_role: str | None = None,
    ) -> None: ...
    async def shutdown(self, timeout_ms: int = 2000) -> None: ...
    async def close(self) -> None: ...
    # External callback completion (async)
    async def complete_external(
        self,
        callback_id: str,
        payload: dict[str, Any] | None = None,
        *,
        output: Any = None,
    ) -> Job[dict[str, Any]]: ...
    async def fail_external(
        self, callback_id: str, error: str
    ) -> Job[dict[str, Any]]: ...
    async def retry_external(
        self, callback_id: str
    ) -> Job[dict[str, Any]]: ...
    async def resume_external(
        self,
        callback_id: str,
        payload: dict[str, Any] | None = None,
    ) -> Job[dict[str, Any]]: ...
    async def heartbeat_callback(
        self,
        callback_id: str,
        timeout_seconds: float = 3600.0,
    ) -> Job[dict[str, Any]]: ...
    async def resolve_callback(
        self,
        callback_id: str,
        payload: dict[str, Any] | None = None,
        default_action: str = "ignore",
    ) -> ResolveResult: ...
    # Sync methods
    def insert_sync(
        self,
        args: Any,
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] = [],
        metadata: dict[str, Any] | None = None,
        run_at: datetime.datetime | None = None,
        unique_opts: dict[str, Any] | None = None,
        ordering_key: bytes | str | None = None,
    ) -> Job[dict[str, Any]]: ...
    def close_sync(self) -> None: ...
    def migrate_sync(self) -> None: ...
    def install_queue_storage_sync(
        self,
        schema: str,
        queue_slot_count: int,
        lease_slot_count: int,
        reset: bool,
    ) -> None: ...
    def transaction_sync(self) -> SyncTransaction: ...
    def retry_sync(self, job_id: int) -> Job[dict[str, Any]] | None: ...
    def cancel_sync(self, job_id: int) -> Job[dict[str, Any]] | None: ...
    def cancel_by_unique_key_sync(
        self,
        kind: str,
        *,
        queue: str | None = None,
        args: Any | None = None,
        period_bucket: int | None = None,
    ) -> Job[dict[str, Any]] | None: ...
    def retry_failed_sync(
        self, *, kind: str | None = None, queue: str | None = None
    ) -> RetryFailedResult: ...
    def discard_failed_sync(self, kind: str) -> int: ...
    def pause_queue_sync(
        self, queue: str, paused_by: str | None = None
    ) -> None: ...
    def resume_queue_sync(self, queue: str) -> None: ...
    def drain_queue_sync(self, queue: str) -> int: ...
    def flush_admin_metadata_sync(self) -> None: ...
    def dump_job_sync(self, job_id: int) -> str: ...
    def dump_run_sync(self, job_id: int, attempt: int | None = None) -> str: ...
    def storage_status_sync(self) -> str: ...
    def list_cron_jobs_sync(self) -> str: ...
    def delete_cron_job_sync(self, name: str) -> bool: ...
    def upsert_cron_job_sync(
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
        tags: list[str] = [],
        metadata: dict[str, Any] | None = None,
        missed_fire_policy: str = "coalesce",
    ) -> None: ...
    def pause_cron_job_sync(self, name: str, *, paused_by: str | None = None) -> bool: ...
    def resume_cron_job_sync(self, name: str) -> bool: ...
    def trigger_cron_job_sync(self, name: str) -> Job[dict[str, Any]]: ...
    def queue_stats_sync(self) -> list[QueueStat]: ...
    def list_jobs_sync(
        self,
        *,
        state: str | None = None,
        kind: str | None = None,
        queue: str | None = None,
        tag: str | None = None,
        before_id: int | None = None,
        limit: int = 100,
    ) -> list[Job[dict[str, Any]]]: ...
    def find_jobs_sync(
        self,
        filter: dict[str, Any] | None = None,
        *,
        before_id: int | None = None,
        limit: int = 100,
    ) -> list[Job[dict[str, Any]]]: ...
    def count_jobs_sync(self, filter: dict[str, Any] | None = None) -> dict[str, Any]: ...
    def get_job_sync(self, job_id: int) -> Job[dict[str, Any]]: ...
    def preview_batch_operation_sync(
        self,
        op_kind: str,
        spec: dict[str, Any],
        *,
        filter: dict[str, Any] | None = None,
    ) -> dict[str, Any]: ...
    def submit_batch_operation_sync(
        self,
        op_kind: str,
        spec: dict[str, Any],
        *,
        filter: dict[str, Any] | None = None,
        submitted_by: str | None = None,
        allow_all: bool = False,
    ) -> dict[str, Any]: ...
    def list_batch_operations_sync(
        self,
        *,
        state: str | None = None,
        limit: int = 100,
    ) -> list[dict[str, Any]]: ...
    def get_batch_operation_sync(self, id: str) -> dict[str, Any]: ...
    def cancel_batch_operation_sync(self, id: str) -> dict[str, Any]: ...
    def purge_batch_operations_sync(
        self,
        before: datetime.datetime,
        *,
        limit: int = 1000,
    ) -> int: ...
    def health_check_sync(self) -> HealthCheck: ...
    def insert_many_copy_sync(
        self,
        jobs: list[Any],
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] = [],
        metadata: dict[str, Any] | None = None,
        run_at: datetime.datetime | None = None,
        unique_opts: dict[str, Any] | None = None,
        ordering_key: bytes | str | None = None,
        opts: list[dict[str, Any] | None] | None = None,
    ) -> list[Job[dict[str, Any]]]: ...
    def enqueue_many_copy_sync(
        self,
        jobs: list[Any],
        *,
        kind: str | None = None,
        queue: str = "default",
        priority: int = 2,
        max_attempts: int = 25,
        tags: list[str] = [],
        metadata: dict[str, Any] | None = None,
        run_at: datetime.datetime | None = None,
        unique_opts: dict[str, Any] | None = None,
        ordering_key: bytes | str | None = None,
        opts: list[dict[str, Any] | None] | None = None,
        queue_storage_queue_stripe_count: int = 1,
    ) -> int: ...
    # External callback completion (sync)
    def complete_external_sync(
        self,
        callback_id: str,
        payload: dict[str, Any] | None = None,
        *,
        output: Any = None,
    ) -> Job[dict[str, Any]]: ...
    def fail_external_sync(
        self, callback_id: str, error: str
    ) -> Job[dict[str, Any]]: ...
    def retry_external_sync(
        self, callback_id: str
    ) -> Job[dict[str, Any]]: ...
    def resume_external_sync(
        self,
        callback_id: str,
        payload: dict[str, Any] | None = None,
    ) -> Job[dict[str, Any]]: ...
    def heartbeat_callback_sync(
        self,
        callback_id: str,
        timeout_seconds: float | None,
    ) -> Job[dict[str, Any]]: ...
    def resolve_callback_sync(
        self,
        callback_id: str,
        payload: dict[str, Any] | None = None,
        default_action: str = "ignore",
    ) -> ResolveResult: ...

# Functions
def _shutdown_async_bridge() -> None: ...
def derive_kind(name: str) -> str: ...
CRON_UPSERT_SQL: str
CRON_DELETE_SQL: str

def cron_job_bind_values(
    name: str,
    cron_expr: str,
    args: Any,
    *,
    kind: str | None = None,
    timezone: str = "UTC",
    queue: str = "default",
    priority: int = 2,
    max_attempts: int = 25,
    tags: list[str] = ...,
    metadata: Any | None = None,
    missed_fire_policy: str = "coalesce",
) -> tuple[str, str, str, str, str, str, int, int, list[str], str, str]: ...
def cron_next_fire_times(
    cron_expr: str,
    timezone: str = "UTC",
    *,
    after: datetime.datetime | str | None = None,
    count: int = 1,
) -> list[datetime.datetime]: ...
async def migrate(database_url: str) -> None: ...
def migrations() -> list[tuple[int, str, str]]: ...
def migrations_range(from_version: int, to_version: int) -> list[tuple[int, str, str]]: ...
def migration_lock_key() -> int: ...
def current_migration_version() -> int: ...
def init_telemetry(
    endpoint: str,
    service_name: str,
    export_interval_ms: int = 5000,
    traces: bool = True,
) -> bool: ...
def shutdown_telemetry() -> None: ...

# Callback receiver contract (see awa.callback_contract for the friendly
# wrapper module, and ADR-027 / docs/callback-receivers.md for usage).
CALLBACK_SIGNATURE_HEADER: str
CALLBACK_DEFAULT_HEARTBEAT_TIMEOUT_SECS: float
CALLBACK_DEFAULT_PATH_PREFIX: str

def _check_run_at(value: Any) -> None: ...
def sign_callback(secret: bytes, callback_id: str) -> str: ...
def verify_callback(secret: bytes, callback_id: str, signature: str) -> bool: ...
def build_callback_url(
    base: str, prefix: str, callback_id: str, action: str
) -> str: ...

# Exceptions
class AwaError(Exception): ...
class UniqueConflict(AwaError): ...
class SchemaNotMigrated(AwaError): ...
class StorageNotFinalized(AwaError): ...
class LiveRuntimesRequireExclusiveWindow(AwaError): ...
class RuntimeVersionFloorNotMet(AwaError): ...
class UnknownJobKind(AwaError): ...
class SerializationError(AwaError): ...
class ValidationError(AwaError): ...
class TerminalError(AwaError): ...
class StagingError(TerminalError): ...
class OutputError(TerminalError): ...

MAX_STAGED_FOLLOW_UPS: int
MAX_STAGED_BYTES: int
MAX_OUTPUT_BYTES: int
def _validate_output(value: Any, output_type: Any = None) -> Any: ...
def _decode_output(tp: type[O], value: Any) -> O | None: ...
class DatabaseError(AwaError): ...
class CallbackNotFound(AwaError): ...
class StaleAttempt(AwaError): ...
