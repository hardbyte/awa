"""A Python worker on the jobs that a client in another language added.

`AWA_CLIENT_EXAMPLE` names the client's example program, as in
`awa/tests/other_language_client_test.rs`, which lists the jobs it adds.
"""

import asyncio
import os
import uuid
from dataclasses import dataclass

import pytest

import awa

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgres://postgres:test@localhost:15432/awa_test"
)
EXAMPLE = os.environ.get("AWA_CLIENT_EXAMPLE")

pytestmark = pytest.mark.skipif(
    EXAMPLE is None, reason="needs AWA_CLIENT_EXAMPLE, a client's example program"
)


@dataclass
class SendEmail:
    to: str
    template: str


async def test_a_python_worker_finishes_the_jobs_a_client_adds():
    queue = f"client_{uuid.uuid4().hex[:12]}"
    client = awa.AsyncClient(DATABASE_URL)
    try:
        await client.migrate()
        example = await asyncio.create_subprocess_exec(
            EXAMPLE, queue, env={**os.environ, "DATABASE_URL": DATABASE_URL}
        )
        assert await example.wait() == 0

        # The key the client computed must stop the same job from Python.
        with pytest.raises(awa.UniqueConflict):
            await client.insert(
                SendEmail("unique@example.com", "welcome"),
                queue=queue,
                unique_opts={"by_queue": True},
            )

        runs: asyncio.Queue[SendEmail] = asyncio.Queue()

        @client.task(SendEmail, queue=queue)
        async def handle(job):
            await runs.put(job.args)

        await client.start([(queue, 4)])
        expected = {f"batch{i}@example.com" for i in range(10)} | {
            f"{name}@example.com" for name in ("committed", "unique", "scheduled")
        }
        handled = set()
        while handled < expected:
            args = await asyncio.wait_for(runs.get(), timeout=60)
            assert args.template == "welcome"
            assert args.to not in handled, f"{args.to} ran twice"
            handled.add(args.to)
        assert handled == expected
        await client.shutdown()
        assert runs.empty()
    finally:
        try:
            await client.shutdown()
        finally:
            await client.close()
