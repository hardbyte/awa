"""Integration tests for ORM/driver transaction bridging.

Tests insert_job() with asyncpg and psycopg3 (async + sync),
verifying that jobs inserted via external connections are visible
to Awa and that transactional atomicity is preserved.
"""

import os
from dataclasses import dataclass
from urllib.parse import urlparse

import pytest

import awa
from awa.bridge import (
    delete_cron_job,
    delete_cron_job_sync,
    insert_job,
    insert_job_sync,
    upsert_cron_job,
    upsert_cron_job_sync,
)
from storage_reset import reset_sync

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgres://postgres:test@localhost:15432/awa_test"
)

# Parse components for asyncpg (which doesn't accept full URLs with ?params)
_DSN = DATABASE_URL.split("?")[0]
_SQLALCHEMY_SYNC_DSN = DATABASE_URL.replace("postgres://", "postgresql+psycopg://", 1)
_SQLALCHEMY_ASYNC_DSN = DATABASE_URL.replace("postgres://", "postgresql+asyncpg://", 1)


@dataclass
class BridgeEmail:
    to: str
    subject: str


@dataclass
class BridgePayment:
    order_id: str
    amount_cents: int


# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------

@pytest.fixture
def awa_client():
    """Awa sync client for verifying job insertion."""
    c = awa.Client(DATABASE_URL)
    try:
        c.migrate()
        reset_sync(c)
        yield c
    finally:
        c.close()


def _configure_django():
    import django
    from django.conf import settings

    if settings.configured:
        return

    parsed = urlparse(DATABASE_URL)
    settings.configure(
        SECRET_KEY="awa-test",
        INSTALLED_APPS=[],
        DATABASES={
            "default": {
                "ENGINE": "django.db.backends.postgresql",
                "NAME": parsed.path.lstrip("/"),
                "USER": parsed.username,
                "PASSWORD": parsed.password,
                "HOST": parsed.hostname,
                "PORT": parsed.port or 5432,
            }
        },
    )
    django.setup()


# ---------------------------------------------------------------------------
# asyncpg tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_asyncpg_insert_job(awa_client):
    """Insert a job via asyncpg connection and verify with Awa client."""
    import asyncpg

    conn = await asyncpg.connect(_DSN)
    try:
        async with conn.transaction():
            row = await insert_job(
                conn,
                BridgeEmail(to="asyncpg@example.com", subject="Hello"),
                queue="bridge_asyncpg",
                tags=["bridge", "asyncpg"],
                metadata={"source": "test"},
            )

        assert row["id"] > 0
        assert row["kind"] == "bridge_email"
        assert row["queue"] == "bridge_asyncpg"
        assert row["state"] == "available"

        # Verify via Awa client
        job = awa_client.get_job(row["id"])
        assert job.kind == "bridge_email"
        assert job.queue == "bridge_asyncpg"
        assert job.state == awa.JobState.Available
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_bridge_ordering_key_routes_to_same_shard_asyncpg(awa_client):
    """Pure-Python bridge forwards ordering_key bytes to insert_job_compat."""
    import asyncpg

    schema = "awa_py_bridge_ordering_key"
    queue = "bridge_ordering_key"
    awa_client.install_queue_storage(schema=schema, reset=True)
    tx = awa_client.transaction()
    tx.execute(
        """
        INSERT INTO awa.queue_meta (queue, enqueue_shards)
        VALUES ($1, 4)
        ON CONFLICT (queue) DO UPDATE SET enqueue_shards = EXCLUDED.enqueue_shards
        """,
        queue,
    )
    tx.commit()

    conn = await asyncpg.connect(_DSN)
    try:
        async with conn.transaction():
            first = await insert_job(
                conn,
                BridgeEmail(to="bridge-key-1@example.com", subject="One"),
                queue=queue,
                ordering_key=b"account-42",
            )
        async with conn.transaction():
            second = await insert_job(
                conn,
                BridgeEmail(to="bridge-key-2@example.com", subject="Two"),
                queue=queue,
                ordering_key="account-42",
            )

        rows = await conn.fetch(
            f"""
            SELECT enqueue_shard
            FROM {schema}.ready_entries
            WHERE job_id = ANY($1::bigint[])
            ORDER BY job_id
            """,
            [first["id"], second["id"]],
        )
        assert len(rows) == 2
        assert len({row["enqueue_shard"] for row in rows}) == 1
    finally:
        reset_sync(awa_client)
        cleanup = awa_client.transaction()
        cleanup.execute("DELETE FROM awa.runtime_storage_backends WHERE backend = 'queue_storage'")
        cleanup.execute(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
        cleanup.commit()
        await conn.close()


@pytest.mark.asyncio
async def test_asyncpg_transaction_rollback(awa_client):
    """Jobs inserted in a rolled-back asyncpg transaction should not exist."""
    import asyncpg

    conn = await asyncpg.connect(_DSN)
    job_id = None
    try:
        try:
            async with conn.transaction():
                row = await insert_job(
                    conn,
                    BridgeEmail(to="rollback@example.com", subject="Gone"),
                    queue="bridge_rollback",
                )
                job_id = row["id"]
                raise ValueError("force rollback")
        except ValueError:
            pass

        # Job should NOT exist
        assert job_id is not None
        count = await conn.fetchval(
            "SELECT count(*) FROM awa.jobs WHERE id = $1", job_id
        )
        assert count == 0
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_asyncpg_insert_with_custom_kind(awa_client):
    """Explicit kind parameter overrides auto-derivation."""
    import asyncpg

    conn = await asyncpg.connect(_DSN)
    try:
        async with conn.transaction():
            row = await insert_job(
                conn,
                BridgeEmail(to="custom@example.com", subject="Kind"),
                kind="custom_email_kind",
            )

        assert row["kind"] == "custom_email_kind"
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_asyncpg_insert_dict_args(awa_client):
    """Dict args work with explicit kind."""
    import asyncpg

    conn = await asyncpg.connect(_DSN)
    try:
        async with conn.transaction():
            row = await insert_job(
                conn,
                {"to": "dict@example.com", "urgent": True},
                kind="dict_email",
                queue="bridge_dict",
            )

        assert row["kind"] == "dict_email"
        assert row["queue"] == "bridge_dict"
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_asyncpg_mixed_with_app_sql(awa_client):
    """Insert app data and Awa job in the same asyncpg transaction."""
    import asyncpg

    conn = await asyncpg.connect(_DSN)
    try:
        # Create a temp table for app data
        await conn.execute(
            "CREATE TABLE IF NOT EXISTS bridge_test_orders "
            "(id SERIAL PRIMARY KEY, email TEXT NOT NULL)"
        )

        async with conn.transaction():
            # App insert
            order_id = await conn.fetchval(
                "INSERT INTO bridge_test_orders (email) VALUES ($1) RETURNING id",
                "mixed@example.com",
            )
            # Awa job insert in same transaction
            row = await insert_job(
                conn,
                BridgePayment(order_id=str(order_id), amount_cents=4999),
                queue="bridge_mixed",
                metadata={"order_id": order_id},
            )

        assert row["kind"] == "bridge_payment"
        job = awa_client.get_job(row["id"])
        assert job.state == awa.JobState.Available
    finally:
        await conn.execute("DROP TABLE IF EXISTS bridge_test_orders")
        await conn.close()


# ---------------------------------------------------------------------------
# psycopg3 async tests
# ---------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_psycopg_async_insert_job(awa_client):
    """Insert a job via psycopg3 AsyncConnection."""
    import psycopg

    async with await psycopg.AsyncConnection.connect(_DSN) as conn:
        async with conn.transaction():
            row = await insert_job(
                conn,
                BridgeEmail(to="psycopg-async@example.com", subject="Hello"),
                queue="bridge_psycopg_async",
                tags=["bridge", "psycopg"],
            )

    assert row["id"] > 0
    assert row["kind"] == "bridge_email"
    assert row["queue"] == "bridge_psycopg_async"
    assert row["state"] == "available"

    job = awa_client.get_job(row["id"])
    assert job.kind == "bridge_email"


@pytest.mark.asyncio
async def test_psycopg_async_rollback(awa_client):
    """Jobs inserted in a rolled-back psycopg async transaction should not exist."""
    import psycopg

    job_id = None
    async with await psycopg.AsyncConnection.connect(_DSN) as conn:
        try:
            async with conn.transaction():
                row = await insert_job(
                    conn,
                    BridgeEmail(to="rollback@example.com", subject="Gone"),
                    queue="bridge_psycopg_rollback",
                )
                job_id = row["id"]
                raise ValueError("force rollback")
        except ValueError:
            pass

        # Verify rolled back
        async with conn.transaction():
            cur = await conn.execute(
                "SELECT count(*)::bigint AS cnt FROM awa.jobs WHERE id = %s", (job_id,)
            )
            row = await cur.fetchone()
            assert row[0] == 0


# ---------------------------------------------------------------------------
# psycopg3 sync tests
# ---------------------------------------------------------------------------


def test_psycopg_sync_insert_job(awa_client):
    """Insert a job via psycopg3 sync Connection."""
    import psycopg

    with psycopg.Connection.connect(_DSN) as conn:
        with conn.transaction():
            row = insert_job_sync(
                conn,
                BridgeEmail(to="psycopg-sync@example.com", subject="Hello"),
                queue="bridge_psycopg_sync",
                tags=["bridge", "psycopg-sync"],
            )

    assert row["id"] > 0
    assert row["kind"] == "bridge_email"
    assert row["queue"] == "bridge_psycopg_sync"
    assert row["state"] == "available"

    job = awa_client.get_job(row["id"])
    assert job.kind == "bridge_email"


def test_psycopg_sync_rollback(awa_client):
    """Jobs inserted in a rolled-back psycopg sync transaction should not exist."""
    import psycopg

    job_id = None
    with psycopg.Connection.connect(_DSN) as conn:
        try:
            with conn.transaction():
                row = insert_job_sync(
                    conn,
                    BridgeEmail(to="rollback@example.com", subject="Gone"),
                    queue="bridge_sync_rollback",
                )
                job_id = row["id"]
                raise ValueError("force rollback")
        except ValueError:
            pass

        # Verify rolled back
        with conn.transaction():
            cur = conn.execute(
                "SELECT count(*)::bigint AS cnt FROM awa.jobs WHERE id = %s", (job_id,)
            )
            assert cur.fetchone()[0] == 0


def test_psycopg_sync_mixed_with_app_sql(awa_client):
    """Insert app data and Awa job in the same psycopg3 sync transaction."""
    import psycopg

    with psycopg.Connection.connect(_DSN) as conn:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS bridge_test_sync_orders "
            "(id SERIAL PRIMARY KEY, email TEXT NOT NULL)"
        )
        conn.commit()

        with conn.transaction():
            cur = conn.execute(
                "INSERT INTO bridge_test_sync_orders (email) VALUES (%s) RETURNING id",
                ("sync-mixed@example.com",),
            )
            order_id = cur.fetchone()[0]

            row = insert_job_sync(
                conn,
                BridgePayment(order_id=str(order_id), amount_cents=1299),
                queue="bridge_sync_mixed",
                metadata={"order_id": order_id},
            )

        assert row["kind"] == "bridge_payment"

        # Commit so the Awa client (separate connection) can see the row
        conn.commit()

        verify_client = awa.Client(DATABASE_URL)
        try:
            job = verify_client.get_job(row["id"])
            assert job.state == awa.JobState.Available
        finally:
            verify_client.close()

        conn.execute("DROP TABLE IF EXISTS bridge_test_sync_orders")
        conn.commit()


# ---------------------------------------------------------------------------
# Edge cases / validation
# ---------------------------------------------------------------------------


def test_unsupported_connection_type():
    """Passing an unsupported connection type raises TypeError."""
    with pytest.raises(TypeError, match="Unsupported connection type"):
        insert_job_sync("not a connection", BridgeEmail(to="x", subject="y"))


def test_dict_args_without_kind():
    """Dict args without a kind raises TypeError."""
    with pytest.raises(TypeError, match="Dict args require"):
        awa.bridge._derive_kind({"foo": "bar"}, None)


def test_serialize_null_bytes():
    """Null bytes in args are rejected."""
    with pytest.raises(ValueError, match="null bytes"):
        awa.bridge._serialize_args({"key": "val\x00ue"})


def test_metadata_null_bytes_are_rejected():
    """Null bytes in metadata should fail before hitting Postgres."""
    import psycopg

    with psycopg.Connection.connect(_DSN) as conn:
        with conn.transaction():
            with pytest.raises(ValueError, match="null bytes"):
                insert_job_sync(
                    conn,
                    BridgeEmail(to="meta@example.com", subject="Nope"),
                    metadata={"bad": "val\x00ue"},
                )


@pytest.mark.asyncio
async def test_asyncpg_insert_scheduled_job():
    """A job with future run_at should be in 'scheduled' state."""
    import asyncpg

    conn = await asyncpg.connect(_DSN)
    try:
        async with conn.transaction():
            row = await insert_job(
                conn,
                BridgeEmail(to="sched@example.com", subject="Later"),
                queue="bridge_scheduled",
                run_at="2099-01-01T00:00:00+00:00",
            )

        assert row["state"] == "scheduled"
    finally:
        await conn.close()


def test_psycopg_sync_past_run_at_matches_client_semantics():
    """Explicit run_at should stay scheduled even when already in the past."""
    import psycopg

    with psycopg.Connection.connect(_DSN) as conn:
        with conn.transaction():
            row = insert_job_sync(
                conn,
                BridgeEmail(to="past@example.com", subject="Already due"),
                run_at="2000-01-01T00:00:00+00:00",
            )

    assert row["state"] == "scheduled"


@pytest.mark.asyncio
async def test_asyncpg_insert_priority_and_max_attempts():
    """Custom priority and max_attempts are respected."""
    import asyncpg

    conn = await asyncpg.connect(_DSN)
    try:
        async with conn.transaction():
            row = await insert_job(
                conn,
                BridgeEmail(to="prio@example.com", subject="Priority"),
                priority=1,
                max_attempts=5,
            )

        assert row["priority"] == 1
        assert row["max_attempts"] == 5
    finally:
        await conn.close()


# ---------------------------------------------------------------------------
# SQLAlchemy tests
# ---------------------------------------------------------------------------


def test_sqlalchemy_sync_connection_insert_job(awa_client):
    """Insert a job via SQLAlchemy sync Connection."""
    sqlalchemy = pytest.importorskip("sqlalchemy")

    engine = sqlalchemy.create_engine(_SQLALCHEMY_SYNC_DSN)
    try:
        with engine.begin() as conn:
            row = insert_job_sync(
                conn,
                BridgeEmail(to="sa-conn@example.com", subject="Hello"),
                queue="bridge_sa_conn",
            )

        job = awa_client.get_job(row["id"])
        assert job.queue == "bridge_sa_conn"
    finally:
        engine.dispose()


def test_sqlalchemy_sync_session_insert_job(awa_client):
    """Insert a job via SQLAlchemy sync Session."""
    sqlalchemy = pytest.importorskip("sqlalchemy")
    orm = pytest.importorskip("sqlalchemy.orm")

    engine = sqlalchemy.create_engine(_SQLALCHEMY_SYNC_DSN)
    Session = orm.Session
    try:
        with Session(engine) as session, session.begin():
            row = insert_job_sync(
                session,
                BridgeEmail(to="sa-session@example.com", subject="Hello"),
                queue="bridge_sa_session",
            )

        job = awa_client.get_job(row["id"])
        assert job.queue == "bridge_sa_session"
    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_sqlalchemy_async_connection_insert_job(awa_client):
    """Insert a job via SQLAlchemy AsyncConnection."""
    sqlalchemy_asyncio = pytest.importorskip("sqlalchemy.ext.asyncio")

    engine = sqlalchemy_asyncio.create_async_engine(_SQLALCHEMY_ASYNC_DSN)
    try:
        async with engine.begin() as conn:
            row = await insert_job(
                conn,
                BridgeEmail(to="sa-async-conn@example.com", subject="Hello"),
                queue="bridge_sa_async_conn",
            )

        job = awa_client.get_job(row["id"])
        assert job.queue == "bridge_sa_async_conn"
    finally:
        await engine.dispose()


@pytest.mark.asyncio
async def test_sqlalchemy_async_session_insert_job(awa_client):
    """Insert a job via SQLAlchemy AsyncSession."""
    sqlalchemy_asyncio = pytest.importorskip("sqlalchemy.ext.asyncio")

    engine = sqlalchemy_asyncio.create_async_engine(_SQLALCHEMY_ASYNC_DSN)
    AsyncSession = sqlalchemy_asyncio.AsyncSession
    try:
        async with AsyncSession(engine) as session, session.begin():
            row = await insert_job(
                session,
                BridgeEmail(to="sa-async-session@example.com", subject="Hello"),
                queue="bridge_sa_async_session",
            )

        job = awa_client.get_job(row["id"])
        assert job.queue == "bridge_sa_async_session"
    finally:
        await engine.dispose()


# ---------------------------------------------------------------------------
# Django tests
# ---------------------------------------------------------------------------


def test_django_atomic_insert_job(awa_client):
    """Insert a job inside Django's transaction.atomic()."""
    pytest.importorskip("django")
    _configure_django()

    from django.db import connection, transaction

    with transaction.atomic():
        row = insert_job_sync(
            connection,
            BridgeEmail(to="django@example.com", subject="Hello"),
            queue="bridge_django",
        )

    job = awa_client.get_job(row["id"])
    assert job.queue == "bridge_django"


def test_django_atomic_rollback():
    """Jobs inserted in a rolled-back Django atomic block should not persist."""
    pytest.importorskip("django")
    _configure_django()

    from django.db import connection, transaction

    job_id = None
    try:
        with transaction.atomic():
            row = insert_job_sync(
                connection,
                BridgeEmail(to="django-rollback@example.com", subject="Gone"),
                queue="bridge_django_rollback",
            )
            job_id = row["id"]
            raise ValueError("force rollback")
    except ValueError:
        pass

    with connection.cursor() as cursor:
        cursor.execute("SELECT count(*) FROM awa.jobs WHERE id = %s", (job_id,))
        assert cursor.fetchone()[0] == 0


# ---------------------------------------------------------------------------
# Runtime schedules
# ---------------------------------------------------------------------------


@dataclass
class BridgeReport:
    report_id: int


def _schedule(awa_client, name):
    return next((row for row in awa_client.list_cron_jobs() if row["name"] == name), None)


async def _asyncpg_session():
    import asyncpg

    return await asyncpg.connect(_DSN)


@pytest.mark.asyncio
@pytest.mark.parametrize("driver", ["asyncpg", "psycopg_async", "sqlalchemy_async"])
async def test_async_drivers_write_schedules_in_the_callers_transaction(awa_client, driver):
    import uuid

    name = f"bridge_schedule_{driver}_{uuid.uuid4().hex[:8]}"

    async def write(operation):
        if driver == "asyncpg":
            conn = await _asyncpg_session()
            try:
                async with conn.transaction():
                    return await operation(conn)
            finally:
                await conn.close()
        if driver == "psycopg_async":
            import psycopg

            async with await psycopg.AsyncConnection.connect(DATABASE_URL) as conn:
                async with conn.transaction():
                    return await operation(conn)
        from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

        engine = create_async_engine(_SQLALCHEMY_ASYNC_DSN)
        try:
            async with AsyncSession(engine) as session, session.begin():
                return await operation(session)
        finally:
            await engine.dispose()

    await write(
        lambda conn: upsert_cron_job(
            conn,
            name,
            "0 9 * * 1",
            BridgeReport(report_id=2**63 + 1),
            timezone="Pacific/Auckland",
            queue="bridge_schedules",
            tags=["bridge"],
            metadata={"source": driver, "account": 2**64 - 1},
        )
    )
    row = _schedule(awa_client, name)
    assert row["cron_expr"] == "0 9 * * 1"
    assert row["timezone"] == "Pacific/Auckland"
    assert row["kind"] == "bridge_report"
    assert row["args"] == {"report_id": 2**63 + 1}
    assert row["tags"] == ["bridge"]
    assert row["metadata"] == {"source": driver, "account": 2**64 - 1}

    assert await write(lambda conn: delete_cron_job(conn, name)) is True
    assert _schedule(awa_client, name) is None
    assert await write(lambda conn: delete_cron_job(conn, name)) is False


@pytest.mark.parametrize("driver", ["psycopg_sync", "sqlalchemy_sync", "django_sync"])
def test_sync_drivers_write_schedules_in_the_callers_transaction(awa_client, driver):
    import uuid

    name = f"bridge_schedule_{driver}_{uuid.uuid4().hex[:8]}"

    def write(operation):
        if driver == "psycopg_sync":
            import psycopg

            with psycopg.Connection.connect(DATABASE_URL) as conn, conn.transaction():
                return operation(conn)
        if driver == "sqlalchemy_sync":
            from sqlalchemy import create_engine
            from sqlalchemy.orm import Session

            engine = create_engine(_SQLALCHEMY_SYNC_DSN)
            try:
                with Session(engine) as session, session.begin():
                    return operation(session)
            finally:
                engine.dispose()
        _configure_django()
        from django.db import connection, transaction

        try:
            with transaction.atomic():
                return operation(connection)
        finally:
            connection.close()

    write(lambda conn: upsert_cron_job_sync(conn, name, "*/5 * * * *", BridgeReport(report_id=7)))
    assert _schedule(awa_client, name)["args"] == {"report_id": 7}
    assert write(lambda conn: delete_cron_job_sync(conn, name)) is True
    assert _schedule(awa_client, name) is None


@pytest.mark.asyncio
async def test_schedule_rolls_back_with_the_callers_transaction(awa_client):
    import uuid

    name = f"bridge_schedule_rollback_{uuid.uuid4().hex[:8]}"
    conn = await _asyncpg_session()
    try:
        with pytest.raises(RuntimeError):
            async with conn.transaction():
                await upsert_cron_job(conn, name, "0 9 * * *", BridgeReport(report_id=1))
                raise RuntimeError("roll back")
    finally:
        await conn.close()
    assert _schedule(awa_client, name) is None


@pytest.mark.asyncio
async def test_bridge_upsert_validates_and_rejects_retired_schedules(awa_client):
    import uuid

    name = f"bridge_schedule_retired_{uuid.uuid4().hex[:8]}"
    conn = await _asyncpg_session()
    try:
        with pytest.raises(awa.ValidationError):
            await upsert_cron_job(conn, name, "not a cron", BridgeReport(report_id=1))
        with pytest.raises(awa.ValidationError):
            await upsert_cron_job(
                conn, name, "0 9 * * *", BridgeReport(report_id=1), timezone="Mars/Olympus"
            )

        await upsert_cron_job(conn, name, "0 9 * * *", BridgeReport(report_id=1))
        awa_client.cron_owner_action({"action": "retire", "name": name}, apply=True)
        with pytest.raises(awa.ValidationError):
            await upsert_cron_job(conn, name, "0 10 * * *", BridgeReport(report_id=2))
    finally:
        await conn.close()
    assert _schedule(awa_client, name)["cron_expr"] == "0 9 * * *"


@pytest.mark.asyncio
async def test_schedules_ignore_the_callers_json_codec(awa_client):
    import json
    import uuid

    name = f"bridge_schedule_codec_{uuid.uuid4().hex[:8]}"
    conn = await _asyncpg_session()
    try:
        await conn.set_type_codec(
            "jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog"
        )
        await upsert_cron_job(
            conn, name, "0 9 * * *", BridgeReport(report_id=1), metadata={"source": "codec"}
        )
    finally:
        await conn.close()
    row = _schedule(awa_client, name)
    assert row["args"] == {"report_id": 1}
    assert row["metadata"] == {"source": "codec"}


@pytest.mark.asyncio
async def test_schedules_ignore_the_callers_row_factory(awa_client):
    import uuid

    import psycopg
    from psycopg.rows import dict_row

    name = f"bridge_schedule_dict_row_{uuid.uuid4().hex[:8]}"
    async with await psycopg.AsyncConnection.connect(DATABASE_URL, row_factory=dict_row) as conn:
        await upsert_cron_job(conn, name, "0 9 * * *", BridgeReport(report_id=1))
        assert await delete_cron_job(conn, name) is True
    with psycopg.connect(DATABASE_URL, row_factory=dict_row) as conn:
        upsert_cron_job_sync(conn, name, "0 9 * * *", BridgeReport(report_id=1))
        assert delete_cron_job_sync(conn, name) is True
