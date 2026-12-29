"""Tests for unique job insert from Python.

Covers: unique_opts parameter on insert(), by_queue, by_args, by_period,
duplicate rejection, cross-language hash consistency, and edge cases with
various hashable arg types (unicode, nested dicts, empty args, large args).
"""

import os
from dataclasses import dataclass
from datetime import timedelta

import pytest

import awa
from storage_reset import reset_async, reset_sync

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgres://postgres:test@localhost:15432/awa_test"
)


@pytest.fixture
async def client():
    c = awa.AsyncClient(DATABASE_URL)
    # Everything after construction goes inside the try: a failure in
    # migrate/reset would otherwise skip close() and park pooled
    # connections, which is the exact failure this file's guard exists for.
    try:
        await c.migrate()
        await reset_async(c)
        tx = await c.transaction()
        await tx.execute("DELETE FROM awa.jobs WHERE queue LIKE 'uniq_%'")
        await tx.commit()
        yield c
    finally:
        await c.close()


@pytest.fixture
def sync_client():
    c = awa.Client(DATABASE_URL)
    try:
        c.migrate()
        reset_sync(c)
        yield c
    finally:
        c.close()


@dataclass
class SendEmail:
    to: str
    subject: str


@dataclass
class SimpleJob:
    value: int


# ── Happy path: first insert succeeds ────────────────────────────────


@pytest.mark.asyncio
async def test_unique_insert_first_succeeds(client):
    """First insert with unique_opts succeeds and returns a job."""
    job = await client.insert(
        SendEmail(to="alice@example.com", subject="Hello"),
        queue="uniq_happy",
        unique_opts={"by_args": True},
    )
    assert job.id > 0
    assert job.state == awa.JobState.Available


# ── Duplicate rejected ───────────────────────────────────────────────


@pytest.mark.asyncio
async def test_unique_duplicate_rejected(client):
    """Second insert with same unique key raises UniqueConflict."""
    await client.insert(
        SendEmail(to="bob@example.com", subject="Hi"),
        queue="uniq_dup",
        unique_opts={"by_args": True},
    )

    with pytest.raises(awa.UniqueConflict):
        await client.insert(
            SendEmail(to="bob@example.com", subject="Hi"),
            queue="uniq_dup",
            unique_opts={"by_args": True},
        )


# ── by_queue: same args, different queue ─────────────────────────────


@pytest.mark.asyncio
async def test_unique_by_queue_different_queues_allowed(client):
    """With by_queue=True, same args in different queues are distinct."""
    await client.insert(
        SendEmail(to="carol@example.com", subject="A"),
        queue="uniq_q1",
        unique_opts={"by_queue": True, "by_args": True},
    )

    # Same args, different queue — should succeed
    job2 = await client.insert(
        SendEmail(to="carol@example.com", subject="A"),
        queue="uniq_q2",
        unique_opts={"by_queue": True, "by_args": True},
    )
    assert job2.id > 0


@pytest.mark.asyncio
async def test_unique_by_queue_same_queue_rejected(client):
    """With by_queue=True, same args in same queue are rejected."""
    await client.insert(
        SendEmail(to="dave@example.com", subject="B"),
        queue="uniq_q_same",
        unique_opts={"by_queue": True, "by_args": True},
    )

    with pytest.raises(awa.UniqueConflict):
        await client.insert(
            SendEmail(to="dave@example.com", subject="B"),
            queue="uniq_q_same",
            unique_opts={"by_queue": True, "by_args": True},
        )


# ── by_args: different args allowed ──────────────────────────────────


@pytest.mark.asyncio
async def test_unique_by_args_different_args_allowed(client):
    """With by_args=True, different args in same queue are distinct."""
    await client.insert(
        SendEmail(to="eve@example.com", subject="X"),
        queue="uniq_args",
        unique_opts={"by_args": True},
    )

    job2 = await client.insert(
        SendEmail(to="frank@example.com", subject="Y"),
        queue="uniq_args",
        unique_opts={"by_args": True},
    )
    assert job2.id > 0


# ── by_period: time-bucketed uniqueness ──────────────────────────────


@pytest.mark.asyncio
async def test_unique_by_period_same_bucket_rejected(client):
    """With by_period, same args in same time bucket are rejected."""
    import time

    # Use a large bucket so both inserts land in the same period
    period = 3600  # 1 hour
    bucket = int(time.time()) // period

    await client.insert(
        SimpleJob(value=1),
        queue="uniq_period",
        unique_opts={"by_args": True, "by_period": bucket},
    )

    with pytest.raises(awa.UniqueConflict):
        await client.insert(
            SimpleJob(value=1),
            queue="uniq_period",
            unique_opts={"by_args": True, "by_period": bucket},
        )


@pytest.mark.asyncio
async def test_unique_by_period_different_bucket_allowed(client):
    """With by_period, same args in different buckets are allowed."""
    await client.insert(
        SimpleJob(value=2),
        queue="uniq_period_diff",
        unique_opts={"by_args": True, "by_period": 1000},
    )

    job2 = await client.insert(
        SimpleJob(value=2),
        queue="uniq_period_diff",
        unique_opts={"by_args": True, "by_period": 1001},
    )
    assert job2.id > 0


# ── period: a key held until the period ends ─────────────────────────


@pytest.mark.asyncio
async def test_unique_period_records_when_it_ends(client):
    """`period` puts the window in the key and its end in the metadata."""
    import time

    period = 365 * 86_400
    opts = {"period": period}
    job = await client.insert(
        SimpleJob(value=3), queue="uniq_window", metadata={"a": 1}, unique_opts=opts
    )
    assert job.metadata["a"] == 1
    assert job.metadata["awa:unique_until"] == (int(time.time()) // period + 1) * period

    with pytest.raises(awa.UniqueConflict):
        await client.insert(
            SimpleJob(value=3),
            queue="uniq_window",
            unique_opts={"period": timedelta(seconds=period)},
        )
    # The window is the same key component as an explicit bucket.
    cancelled = await client.cancel_by_unique_key(
        "simple_job",
        args={"value": 3},
        period_bucket=int(time.time()) // period,
    )
    assert cancelled.id == job.id
    async with await client.transaction() as tx:
        again = await tx.insert(
            SimpleJob(value=3), queue="uniq_window", unique_opts=opts
        )
    assert "awa:unique_until" in again.metadata


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "opts",
    [
        {"period": 0},
        {"period": None},
        {"period": 2**63},
        {"period": -1},
        {"period": "day"},
        {"period": 1.5},
        {"period": timedelta(milliseconds=1500)},
        {"period": 60, "by_period": 1},
    ],
)
async def test_unique_period_rejects_bad_values(client, opts):
    from awa.testing import _check_unique_opts

    with pytest.raises(awa.ValidationError):
        await client.insert(SimpleJob(value=4), unique_opts=opts)
    with pytest.raises(awa.StagingError):
        _check_unique_opts(opts)


@pytest.mark.asyncio
async def test_unique_period_needs_dict_metadata(client):
    with pytest.raises(awa.ValidationError, match="dict"):
        await client.insert(
            SimpleJob(value=5), metadata=[1], unique_opts={"period": 60}
        )


# ── Args with various hashable types ─────────────────────────────────


@dataclass
class UnicodeJob:
    emoji: str
    cjk: str


@pytest.mark.asyncio
async def test_unique_unicode_args(client):
    """Unicode args hash consistently — duplicate detected."""
    await client.insert(
        UnicodeJob(emoji="🎉🚀", cjk="日本語テスト"),
        queue="uniq_unicode",
        unique_opts={"by_args": True},
    )

    with pytest.raises(awa.UniqueConflict):
        await client.insert(
            UnicodeJob(emoji="🎉🚀", cjk="日本語テスト"),
            queue="uniq_unicode",
            unique_opts={"by_args": True},
        )


@dataclass
class NestedJob:
    config: dict


@pytest.mark.asyncio
async def test_unique_nested_dict_args(client):
    """Nested dict args hash consistently — duplicate detected."""
    nested = {"level1": {"level2": {"key": "value", "list": [1, 2, 3]}}}

    await client.insert(
        NestedJob(config=nested),
        queue="uniq_nested",
        unique_opts={"by_args": True},
    )

    with pytest.raises(awa.UniqueConflict):
        await client.insert(
            NestedJob(config=nested),
            queue="uniq_nested",
            unique_opts={"by_args": True},
        )


@dataclass
class EmptyJob:
    pass


@pytest.mark.asyncio
async def test_unique_empty_args(client):
    """Empty args hash consistently — duplicate detected."""
    await client.insert(
        EmptyJob(),
        queue="uniq_empty",
        unique_opts={"by_args": True},
    )

    with pytest.raises(awa.UniqueConflict):
        await client.insert(
            EmptyJob(),
            queue="uniq_empty",
            unique_opts={"by_args": True},
        )


@dataclass
class LargePayloadJob:
    data: str


@pytest.mark.asyncio
async def test_unique_large_args(client):
    """Large args (~100KB) hash consistently without error."""
    large_data = "x" * 100_000

    await client.insert(
        LargePayloadJob(data=large_data),
        queue="uniq_large",
        unique_opts={"by_args": True},
    )

    with pytest.raises(awa.UniqueConflict):
        await client.insert(
            LargePayloadJob(data=large_data),
            queue="uniq_large",
            unique_opts={"by_args": True},
        )


# ── Without unique_opts: no dedup ───────────────────────────────────


@pytest.mark.asyncio
async def test_no_unique_opts_allows_duplicates(client):
    """Without unique_opts, duplicate args are allowed."""
    job1 = await client.insert(
        SendEmail(to="grace@example.com", subject="Z"),
        queue="uniq_none",
    )
    job2 = await client.insert(
        SendEmail(to="grace@example.com", subject="Z"),
        queue="uniq_none",
    )
    assert job1.id != job2.id


# ── Sync variant ─────────────────────────────────────────────────────


def test_unique_insert_sync(sync_client):
    """Sync insert with unique_opts works."""
    c = sync_client
    tx = c.transaction()
    tx.execute("DELETE FROM awa.jobs WHERE queue = 'uniq_sync'")
    tx.commit()

    job = c.insert(
        SendEmail(to="heidi@example.com", subject="Sync"),
        queue="uniq_sync",
        unique_opts={"by_args": True},
    )
    assert job.id > 0

    with pytest.raises(awa.UniqueConflict):
        c.insert(
            SendEmail(to="heidi@example.com", subject="Sync"),
            queue="uniq_sync",
            unique_opts={"by_args": True},
        )


# ── Transactional unique insert ──────────────────────────────────────


@pytest.mark.asyncio
async def test_unique_insert_in_transaction(client):
    """Unique insert within a transaction works."""
    tx = await client.transaction()
    await tx.execute("DELETE FROM awa.jobs WHERE queue = 'uniq_tx'")

    job = await tx.insert(
        SendEmail(to="tx@example.com", subject="Tx"),
        queue="uniq_tx",
        unique_opts={"by_args": True},
    )
    assert job.id > 0
    await tx.commit()

    # Outside the transaction, duplicate should be rejected
    with pytest.raises(awa.UniqueConflict):
        await client.insert(
            SendEmail(to="tx@example.com", subject="Tx"),
            queue="uniq_tx",
            unique_opts={"by_args": True},
        )


@pytest.mark.asyncio
async def test_unique_insert_transaction_rollback(client):
    """Unique insert in a rolled-back transaction doesn't block future inserts."""
    tx = await client.transaction()
    await tx.execute("DELETE FROM awa.jobs WHERE queue = 'uniq_tx_rb'")
    await tx.commit()

    # Insert inside a transaction that will be rolled back
    tx = await client.transaction()
    await tx.insert(
        SendEmail(to="rollback@example.com", subject="Rollback"),
        queue="uniq_tx_rb",
        unique_opts={"by_args": True},
    )
    await tx.rollback()

    # After rollback, the same unique key should be available
    job = await client.insert(
        SendEmail(to="rollback@example.com", subject="Rollback"),
        queue="uniq_tx_rb",
        unique_opts={"by_args": True},
    )
    assert job.id > 0


def test_unique_insert_in_sync_transaction(sync_client):
    """Sync transactional unique insert works."""
    c = sync_client
    tx = c.transaction()
    tx.execute("DELETE FROM awa.jobs WHERE queue = 'uniq_stx'")
    tx.commit()

    tx = c.transaction()
    job = tx.insert(
        SendEmail(to="stx@example.com", subject="SyncTx"),
        queue="uniq_stx",
        unique_opts={"by_args": True},
    )
    assert job.id > 0
    tx.commit()

    with pytest.raises(awa.UniqueConflict):
        c.insert(
            SendEmail(to="stx@example.com", subject="SyncTx"),
            queue="uniq_stx",
            unique_opts={"by_args": True},
        )


@pytest.mark.parametrize(
    "unique_opts, sql_unique",
    [
        ({"by_args": True}, "{}"),
        ({"by_queue": True, "by_args": False}, '{"by_queue": true, "by_args": false}'),
        ({"period": 3155760000}, '{"period_seconds": 3155760000}'),
    ],
)
def test_python_and_sql_refuse_each_other_s_duplicate(sync_client, unique_opts, sql_unique):
    """`awa.insert_job` computes the key that Python does, whoever comes first."""
    c = sync_client
    job = SendEmail(to="zoë@example.com", subject='"tab\t" 1.5')
    insert_sql = (
        "SELECT id FROM awa.insert_job('send_email', 'uniq_sql', "
        "jsonb_build_object('to', 'zoë@example.com', 'subject', E'\"tab\\t\" 1.5'), "
        f"'{{\"unique\": {sql_unique}}}')"
    )

    def insert_from_sql():
        tx = c.transaction()
        try:
            tx.execute(insert_sql)
            tx.commit()
        except Exception:
            tx.rollback()
            raise

    def clear():
        tx = c.transaction()
        tx.execute("DELETE FROM awa.jobs WHERE queue = 'uniq_sql'")
        tx.commit()

    clear()
    insert_from_sql()
    with pytest.raises(awa.UniqueConflict):
        c.insert(job, queue="uniq_sql", unique_opts=unique_opts)

    clear()
    c.insert(job, queue="uniq_sql", unique_opts=unique_opts)
    with pytest.raises(awa.UniqueConflict):
        insert_from_sql()
