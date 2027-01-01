"""Tests for the Python worker dispatch loop (client.start / client.shutdown)."""

import asyncio
import os
from dataclasses import dataclass

import pytest

import awa

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgres://postgres:test@localhost:15432/awa_test"
)
RUNTIME_START_KWARGS = {
    "leader_election_interval_ms": 100,
    "queue_storage_queue_rotate_interval_ms": 60_000,
}


@pytest.fixture
async def client():
    c = awa.AsyncClient(DATABASE_URL)
    await c.migrate()
    await c.install_queue_storage(reset=True)
    tx = await c.transaction()
    await tx.execute("DELETE FROM awa.queue_meta WHERE queue LIKE 'dispatch_%'")
    await tx.commit()
    try:
        yield c
    finally:
        await c.shutdown()
        await c.close()


@dataclass
class DispatchEmail:
    to: str
    subject: str


@dataclass
class DispatchFailing:
    should_fail: bool


@pytest.mark.asyncio
async def test_worker_dispatch_completes_jobs(client):
    """Worker dispatch loop claims and completes jobs."""
    queue = "dispatch_complete"

    # Track completed jobs
    completed = []

    @client.task(DispatchEmail, queue=queue)
    async def handle_email(job):
        completed.append(job.args.to)
        return None  # Completed

    # Insert jobs
    for i in range(5):
        await client.insert(
            DispatchEmail(to=f"user{i}@test.com", subject="Test"),
            queue=queue,
        )

    # Start workers and let them run briefly
    await client.start([(queue, 5)], **RUNTIME_START_KWARGS)
    await asyncio.sleep(1.0)  # Give workers time to process
    await client.shutdown()

    # Verify all jobs completed
    jobs = await client.list_jobs(queue=queue, state="completed")
    assert len(jobs) == 5, f"Expected 5 completed, got {len(jobs)}"


@pytest.mark.asyncio
async def test_worker_dispatch_retries_on_error(client):
    """Handler exceptions cause jobs to become retryable."""
    queue = "dispatch_retry"

    @client.task(DispatchFailing, queue=queue)
    async def handle_failing(job):
        raise ValueError("transient failure")

    await client.insert(
        DispatchFailing(should_fail=True),
        queue=queue,
    )

    await client.start([(queue, 2)], poll_interval_ms=50, **RUNTIME_START_KWARGS)
    await asyncio.sleep(0.5)
    await client.shutdown()

    deadline = asyncio.get_running_loop().time() + 2.0
    while True:
        tx = await client.transaction()
        row = await tx.fetch_one(
            "SELECT count(*)::bigint AS cnt FROM awa.jobs WHERE queue = $1 AND state::text = 'retryable'",
            queue,
        )
        await tx.commit()
        if row["cnt"] >= 1:
            break
        if asyncio.get_running_loop().time() >= deadline:
            raise AssertionError("Failed job should be retryable")
        await asyncio.sleep(0.05)


@pytest.mark.asyncio
async def test_worker_dispatch_handles_cancel(client):
    """Handler returning Cancel marks job as cancelled."""
    queue = "dispatch_cancel"

    @client.task(DispatchEmail, queue=queue)
    async def handle_cancel(job):
        return awa.Cancel(reason="not needed")

    await client.insert(
        DispatchEmail(to="cancel@test.com", subject="Cancel"),
        queue=queue,
    )

    await client.start([(queue, 2)], poll_interval_ms=50, **RUNTIME_START_KWARGS)
    await asyncio.sleep(0.5)
    await client.shutdown()

    tx = await client.transaction()
    row = await tx.fetch_one(
        "SELECT count(*)::bigint AS cnt FROM awa.jobs WHERE queue = $1 AND state::text = 'cancelled'",
        queue,
    )
    await tx.commit()
    assert row["cnt"] == 1


@pytest.mark.asyncio
async def test_worker_dispatch_shutdown_is_clean(client):
    """Shutdown stops the dispatch loop without errors."""
    queue = "dispatch_shutdown"

    @client.task(DispatchEmail, queue=queue)
    async def handle(job):
        return None

    await client.start([(queue, 2)], poll_interval_ms=50, **RUNTIME_START_KWARGS)
    await asyncio.sleep(0.1)
    await client.shutdown()  # Should not raise


@pytest.mark.asyncio
async def test_worker_dispatch_requires_registered_workers(client):
    """start fails fast when no Python handlers are registered."""
    with pytest.raises(
        awa.AwaError, match="register at least one worker before starting the runtime"
    ):
        await client.start([("dispatch_missing_worker", 1)], **RUNTIME_START_KWARGS)


@pytest.mark.asyncio
async def test_worker_dispatch_shutdown_signals_cancellation(client):
    """Shutdown flips job.is_cancelled() for an in-flight Python handler."""
    queue = "dispatch_cancel_signal"
    started = asyncio.Event()
    observed = asyncio.Event()

    @client.task(DispatchEmail, queue=queue)
    async def handle(job):
        started.set()
        while not job.is_cancelled():
            await asyncio.sleep(0.02)
        observed.set()
        return awa.Cancel(reason="shutdown")

    await client.insert(
        DispatchEmail(to="signal@test.com", subject="Signal"),
        queue=queue,
    )

    await client.start([(queue, 1)], **RUNTIME_START_KWARGS)
    await asyncio.wait_for(started.wait(), timeout=1.0)
    await client.shutdown(timeout_ms=500)
    await asyncio.wait_for(observed.wait(), timeout=1.0)


@pytest.mark.asyncio
async def test_worker_dispatch_admin_cancel_signals_cancellation(client):
    """Admin cancel flips job.is_cancelled() for an in-flight Python handler."""
    queue = "dispatch_admin_cancel_signal"
    started = asyncio.Event()
    observed = asyncio.Event()

    @client.task(DispatchEmail, queue=queue)
    async def handle(job):
        started.set()
        while not job.is_cancelled():
            await asyncio.sleep(0.02)
        observed.set()
        return awa.Cancel(reason="admin cancel")

    await client.start([(queue, 1)], **RUNTIME_START_KWARGS)
    job = await client.insert(
        DispatchEmail(to="admin-cancel@test.com", subject="Signal"),
        queue=queue,
    )

    await asyncio.wait_for(started.wait(), timeout=1.0)
    cancelled = await client.cancel(job.id)
    assert cancelled.state == awa.JobState.Cancelled
    await asyncio.wait_for(observed.wait(), timeout=1.0)

    stored = await client.get_job(job.id)
    assert stored.state == awa.JobState.Cancelled


@pytest.mark.asyncio
async def test_worker_dispatch_health_check(client):
    """Health check reflects the Rust runtime state while workers are running."""
    queue = "dispatch_health"

    @client.task(DispatchEmail, queue=queue)
    async def handle(job):
        await asyncio.sleep(0.05)
        return None

    await client.start([(queue, 2)], **RUNTIME_START_KWARGS)
    health = await client.health_check()
    await client.shutdown()

    assert health.postgres_connected is True
    assert health.poll_loop_alive is True
    assert health.heartbeat_alive is True
    assert queue in health.queues
    assert health.queues[queue].max_workers == 2


@pytest.mark.asyncio
async def test_worker_dispatch_validates_registered_queue(client):
    """start() rejects configurations that ignore @client.task queue declarations."""

    @client.task(DispatchEmail, queue="dispatch_declared")
    async def handle(job):
        return None

    with pytest.raises(ValueError):
        await client.start([("different_queue", 1)], **RUNTIME_START_KWARGS)


@pytest.mark.asyncio
async def test_migrate_logs_the_versions(caplog):
    version = awa.current_migration_version()
    c = awa.AsyncClient(DATABASE_URL)
    with caplog.at_level("INFO", logger="awa.migrations"):
        try:
            assert await c.migrate() is None
        finally:
            await c.close()
        assert await awa.migrate(DATABASE_URL) is None
    assert [r.getMessage() for r in caplog.records if r.name == "awa.migrations"] == [
        "running awa migrations",
        f"awa schema is at version {version}; nothing to migrate",
    ] * 2
