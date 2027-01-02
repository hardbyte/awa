"""awa 0.7 moves the storage rings to its own bookkeeping once. After that a 0.6
worker refuses to start, and one that is running stops and says so in the log."""

import asyncio
import logging
import os
from dataclasses import dataclass

import pytest

import awa

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgres://postgres:test@localhost:15432/awa_test"
)
QUEUE = "ring_ledger_guard"
RINGS = ("queue", "lease", "claim")


@dataclass
class RingLedgerProbe:
    n: int


async def set_cursors(client, cursors):
    tx = await client.transaction()
    for ring, (slot, generation) in cursors.items():
        await tx.execute(
            f"UPDATE awa.{ring}_ring_state SET current_slot = {slot}, generation = {generation}"
        )
    await tx.commit()


@pytest.fixture
async def rings():
    """Moves the cursors the way 0.7 does, and puts them back afterwards."""
    client = awa.AsyncClient(DATABASE_URL)
    await client.migrate()
    saved = {}

    async def move():
        # In one transaction, so no rotation falls between the read and the write.
        tx = await client.transaction()
        for ring in RINGS:
            row = await tx.fetch_one(
                f"SELECT current_slot, generation FROM awa.{ring}_ring_state FOR UPDATE"
            )
            saved[ring] = (row["current_slot"], row["generation"])
            await tx.execute(
                f"UPDATE awa.{ring}_ring_state SET current_slot = -1, generation = -1"
            )
        await tx.commit()

    try:
        yield move
    finally:
        await set_cursors(client, saved)
        await client.close()


@pytest.fixture
async def worker():
    client = awa.AsyncClient(DATABASE_URL)

    @client.task(RingLedgerProbe, queue=QUEUE)
    async def handle(job):
        return None

    try:
        yield client
    finally:
        await client.shutdown()
        await client.close()


async def test_start_refuses_ledger_rings(rings, worker):
    await rings()
    with pytest.raises(awa.ValidationError, match=r"Use awa 0\.7 or later"):
        await worker.start()


async def test_running_worker_stops_and_logs(rings, worker, caplog):
    await worker.start()
    with caplog.at_level(logging.ERROR, logger="awa"):
        await rings()
        # The worker looks every 10 seconds.
        for _ in range(300):
            if caplog.records:
                break
            await asyncio.sleep(0.1)
    (record,) = caplog.records
    assert record.name == "awa"
    assert record.levelno == logging.ERROR
    assert "Use awa 0.7 or later" in record.getMessage()
    health = await worker.health_check()
    assert not health.healthy
    assert not health.leader
