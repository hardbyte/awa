"""The attempt guard from a Python handler (ADR-042, #920)."""

import asyncio
import os
from dataclasses import dataclass

import pytest

import awa

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgres://postgres:test@localhost:15432/awa_test"
)
QUEUE = "attempt_guard_py"


@pytest.fixture
async def client():
    c = awa.AsyncClient(DATABASE_URL)
    try:
        await c.migrate()
        await c.install_queue_storage(reset=True)
        tx = await c.transaction()
        await tx.execute("DROP TABLE IF EXISTS public.py_guarded_effects")
        await tx.execute(
            "CREATE TABLE public.py_guarded_effects (job_id BIGINT, run_lease BIGINT, state TEXT)"
        )
        await tx.commit()
        yield c
    finally:
        try:
            await c.shutdown()
            tx = await c.transaction()
            await tx.execute("DROP TABLE IF EXISTS public.py_guarded_effects")
            await tx.commit()
        finally:
            await c.close()


@dataclass
class GuardedArgs:
    n: int


@pytest.mark.asyncio
async def test_handler_guards_its_attempt_then_the_token_goes_stale(client):
    handled = []

    @client.task(GuardedArgs, queue=QUEUE)
    async def handle(job):
        token = job.attempt_token
        tx = await client.transaction()
        state = await job.assert_attempt(tx)
        await tx.execute(
            "INSERT INTO public.py_guarded_effects VALUES ($1, $2, $3)",
            token["job_id"],
            token["run_lease"],
            str(state),
        )
        await tx.commit()
        handled.append(job)
        return None

    inserted = await client.insert(GuardedArgs(n=1), queue=QUEUE)
    await client.start(
        [(QUEUE, 1)],
        leader_election_interval_ms=100,
        promote_interval_ms=100,
        queue_storage_queue_rotate_interval_ms=60_000,
    )
    for _ in range(200):
        if handled and (await client.get_job(inserted.id)).state == awa.JobState.Completed:
            break
        await asyncio.sleep(0.1)
    await client.shutdown()

    assert len(handled) == 1
    assert (await client.get_job(inserted.id)).state == awa.JobState.Completed
    job = handled[0]
    token = job.attempt_token
    assert token["job_id"] == inserted.id
    assert token["run_lease"] == job.run_lease
    assert token["receipt_id"] is not None or token["batch_id"] is not None

    tx = await client.transaction()
    row = await tx.fetch_one("SELECT job_id, state FROM public.py_guarded_effects")
    assert row["job_id"] == inserted.id
    assert "RUNNING" in row["state"].upper()
    with pytest.raises(awa.StaleAttempt):
        await job.assert_attempt(tx)
    await tx.rollback()


@pytest.mark.asyncio
async def test_a_queried_job_has_no_attempt_to_guard(client):
    inserted = await client.insert(GuardedArgs(n=2), queue=QUEUE)
    assert inserted.attempt_token is None
    tx = await client.transaction()
    with pytest.raises(RuntimeError):
        await inserted.assert_attempt(tx)
    await tx.rollback()
