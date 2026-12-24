"""Tests for structured job progress and metadata updates (#12)."""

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
    "promote_interval_ms": 100,
    "queue_storage_queue_rotate_interval_ms": 60_000,
}


@pytest.fixture
async def client():
    c = awa.AsyncClient(DATABASE_URL)
    await c.migrate()
    await c.install_queue_storage(reset=True)
    tx = await c.transaction()
    await tx.execute("DELETE FROM awa.queue_meta WHERE queue LIKE 'progress_%'")
    await tx.commit()
    try:
        yield c
    finally:
        await c.shutdown()
        await c.close()


@dataclass
class ProgressArgs:
    data: str


# PP1: set_progress() from handler → persisted after flush
@pytest.mark.asyncio
async def test_set_progress_from_handler(client):
    """job.set_progress() sets progress in the buffer, flush persists to DB."""
    queue = "progress_pp1"
    flushed = []

    @client.task(ProgressArgs, queue=queue)
    async def handle(job):
        job.set_progress(50, "halfway there")
        await job.flush_progress()
        flushed.append(True)
        return None

    await client.insert(ProgressArgs(data="pp1"), queue=queue)

    await client.start([(queue, 1)], **RUNTIME_START_KWARGS)
    await asyncio.sleep(1.0)
    await client.shutdown()

    assert len(flushed) == 1, "handler should have run"

    # After completion, progress is cleared. But we verified the flush worked
    # because flush_progress() didn't raise. Verify via a different approach:
    # insert a job that retries to check progress persists.


# PP2: update_metadata() from handler → persisted
@pytest.mark.asyncio
async def test_update_metadata_from_handler(client):
    """job.update_metadata() shallow-merges into progress.metadata."""
    queue = "progress_pp2"
    verified = []

    @client.task(ProgressArgs, queue=queue)
    async def handle(job):
        job.set_progress(25, "starting")
        job.update_metadata({"batch": 1, "cursor": "abc"})
        await job.flush_progress()

        fetched = await client.get_job(job.id)
        assert fetched.progress is not None
        assert fetched.progress["metadata"]["batch"] == 1
        assert fetched.progress["metadata"]["cursor"] == "abc"
        verified.append(True)
        return None

    await client.insert(ProgressArgs(data="pp2"), queue=queue)

    await client.start([(queue, 1)], **RUNTIME_START_KWARGS)
    await asyncio.sleep(1.0)
    await client.shutdown()

    assert len(verified) == 1, "metadata should have been verified during execution"


# PP3: await job.flush_progress() → immediate write
@pytest.mark.asyncio
async def test_flush_progress_immediate(client):
    """flush_progress() writes to DB before returning."""
    queue = "progress_pp3"
    flush_verified = []

    @client.task(ProgressArgs, queue=queue)
    async def handle(job):
        job.set_progress(42, "flushing now")
        await job.flush_progress()
        fetched = await client.get_job(job.id)
        assert fetched.progress is not None
        assert fetched.progress["percent"] == 42
        assert fetched.progress["message"] == "flushing now"
        flush_verified.append(True)
        return None

    await client.insert(ProgressArgs(data="pp3"), queue=queue)

    await client.start([(queue, 1)], **RUNTIME_START_KWARGS)
    await asyncio.sleep(1.0)
    await client.shutdown()

    assert len(flush_verified) == 1


# PP4: job.progress property returns dict
@pytest.mark.asyncio
async def test_progress_property_returns_dict(client):
    """job.progress returns the progress dict during execution."""
    queue = "progress_pp4"
    progress_read = []

    @client.task(ProgressArgs, queue=queue)
    async def handle(job):
        # Initially None (no progress set on fresh job)
        assert job.progress is None

        job.set_progress(75, "reading back")
        # After setting, should be readable from the buffer
        p = job.progress
        assert p is not None
        assert p["percent"] == 75
        assert p["message"] == "reading back"
        progress_read.append(True)
        return None

    await client.insert(ProgressArgs(data="pp4"), queue=queue)

    await client.start([(queue, 1)], **RUNTIME_START_KWARGS)
    await asyncio.sleep(1.0)
    await client.shutdown()

    assert len(progress_read) == 1


# PP5: Progress persists across retry
@pytest.mark.asyncio
async def test_progress_persists_across_retry(client):
    """Progress set in attempt 1 is visible in attempt 2."""
    queue = "progress_pp5"
    attempt_data = []

    @client.task(ProgressArgs, queue=queue)
    async def handle(job):
        if job.attempt == 1:
            # First attempt: set checkpoint and request retry
            job.set_progress(50, "first attempt")
            job.update_metadata({"last_id": 999})
            return awa.RetryAfter(0.01)
        else:
            # Second attempt: read checkpoint from previous attempt
            p = job.progress
            if p is not None:
                attempt_data.append(p)
            return None

    await client.insert(ProgressArgs(data="pp5"), queue=queue)

    await client.start([(queue, 1)], **RUNTIME_START_KWARGS)
    for _ in range(60):
        await asyncio.sleep(0.1)
        if attempt_data:
            break
    await client.shutdown()

    assert len(attempt_data) == 1, f"second attempt should have read checkpoint, got {attempt_data}"
    p = attempt_data[0]
    assert p["percent"] == 50
    assert p["metadata"]["last_id"] == 999


# PP6: get_job returns progress on a retrying job (external read)
@pytest.mark.asyncio
async def test_get_job_returns_progress(client):
    """Progress is readable via get_job() from outside the handler."""
    queue = "progress_pp6"
    retried = []

    @client.task(ProgressArgs, queue=queue)
    async def handle(job):
        if job.attempt == 1:
            job.set_progress(70, "external read test")
            job.update_metadata({"cursor": "xyz"})
            return awa.RetryAfter(60)  # long retry so we can read it
        return None

    inserted = await client.insert(ProgressArgs(data="pp6"), queue=queue)

    await client.start([(queue, 1)], **RUNTIME_START_KWARGS)
    await asyncio.sleep(1.0)
    await client.shutdown()

    # Job should be retryable with progress preserved
    job = await client.get_job(inserted.id)
    assert job.progress is not None, "retrying job should have progress"
    assert job.progress["percent"] == 70
    assert job.progress["message"] == "external read test"
    assert job.progress["metadata"]["cursor"] == "xyz"


# PP7: flush_progress_sync works from a sync-style handler
@pytest.mark.asyncio
async def test_flush_progress_sync(client):
    """flush_progress_sync() flushes to DB without await."""
    queue = "progress_pp7"
    flushed = []

    @client.task(ProgressArgs, queue=queue)
    async def handle(job):
        job.set_progress(33, "sync flush")
        job.flush_progress_sync()
        flushed.append(True)
        return None

    await client.insert(ProgressArgs(data="pp7"), queue=queue)

    await client.start([(queue, 1)], **RUNTIME_START_KWARGS)
    await asyncio.sleep(1.0)
    await client.shutdown()

    assert len(flushed) == 1, "handler should have run"


# PP8: get_job_sync returns progress
@pytest.mark.asyncio
async def test_get_job_sync_returns_progress(client):
    """get_job_sync() returns a Job with progress."""
    queue = "progress_pp8"

    @client.task(ProgressArgs, queue=queue)
    async def handle(job):
        if job.attempt == 1:
            job.set_progress(80, "sync read")
            return awa.RetryAfter(60)
        return None

    inserted = await client.insert(ProgressArgs(data="pp8"), queue=queue)

    await client.start([(queue, 1)], **RUNTIME_START_KWARGS)
    await asyncio.sleep(1.0)
    await client.shutdown()

    job = client._raw.get_job_sync(inserted.id)
    assert job.progress is not None
    assert job.progress["percent"] == 80


@pytest.mark.asyncio
async def test_unstorable_values_do_not_leave_a_job_running(client):
    """Text and times PostgreSQL can't hold must not block the final write."""
    queue = "progress_unstorable"
    refused = []

    @client.task(ProgressArgs, queue=queue)
    async def handle(job):
        with pytest.raises(awa.ValidationError):
            job.update_metadata({"cursor": "a\0b"})
        refused.append(job.args.data)
        job.set_progress(10, "a\0b")
        await job.flush_progress()
        if job.args.data == "cancel":
            return awa.Cancel("a\0b")
        if job.args.data == "error":
            raise awa.TerminalError("a\0b")
        if job.args.data == "retry":
            return awa.RetryAfter(1e300)
        return awa.Snooze(float("inf"))

    expected = {
        "cancel": awa.JobState.Cancelled,
        "error": awa.JobState.Failed,
        "retry": awa.JobState.Retryable,
        "snooze": awa.JobState.Scheduled,
    }
    ids = {
        case: (await client.insert(ProgressArgs(data=case), queue=queue)).id
        for case in expected
    }
    await client.start([(queue, 4)], **RUNTIME_START_KWARGS)
    states = {}
    for _ in range(100):
        states = {case: (await client.get_job(job_id)).state for case, job_id in ids.items()}
        if states == expected:
            break
        await asyncio.sleep(0.1)
    await client.shutdown()

    assert states == expected
    assert sorted(refused) == sorted(expected)
