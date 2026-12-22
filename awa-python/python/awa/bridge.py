"""ORM/driver transaction bridging for Awa.

Insert Awa jobs within existing psycopg3 or asyncpg transactions — no separate
Awa connection required.

Usage with psycopg (async)::

    import psycopg
    import awa
    from awa.bridge import insert_job

    async with await psycopg.AsyncConnection.connect(dsn) as conn:
        async with conn.transaction():
            await conn.execute("INSERT INTO orders ...")
            job = await insert_job(conn, SendEmail(to="a@b.com", subject="Hi"))

Usage with asyncpg::

    import asyncpg
    from awa.bridge import insert_job

    conn = await asyncpg.connect(dsn)
    async with conn.transaction():
        await conn.execute("INSERT INTO orders ...")
        job = await insert_job(conn, SendEmail(to="a@b.com", subject="Hi"))

Usage with psycopg (sync)::

    import psycopg
    from awa.bridge import insert_job_sync

    with psycopg.Connection.connect(dsn) as conn:
        with conn.transaction():
            conn.execute("INSERT INTO orders ...")
            job = insert_job_sync(conn, SendEmail(to="a@b.com", subject="Hi"))

Usage with SQLAlchemy::

    from sqlalchemy import create_engine
    from sqlalchemy.orm import Session
    from awa.bridge import insert_job_sync

    engine = create_engine("postgresql+psycopg://...")
    with Session(engine) as session, session.begin():
        session.execute(...)
        job = insert_job_sync(session, SendEmail(to="a@b.com", subject="Hi"))

Schedules created at runtime can be written the same way, so a schedule
commits or rolls back with the application's own rows::

    async with conn.transaction():
        await conn.execute("INSERT INTO reports ...")
        await upsert_cron_job(conn, "report:42", "0 9 * * 1", BuildReport(report_id=42))

``upsert_cron_job`` and ``delete_cron_job`` (and their ``_sync`` forms) take
the same arguments and give the same results as the ``Client`` methods.

Usage with Django::

    from django.db import connection, transaction
    from awa.bridge import insert_job_sync

    with transaction.atomic():
        with connection.cursor() as cursor:
            cursor.execute("INSERT INTO orders ...")
        job = insert_job_sync(connection, SendEmail(to="a@b.com", subject="Hi"))
"""

from __future__ import annotations

import dataclasses
import json
import re
from datetime import datetime, timezone
from typing import Any

from awa._awa import (
    CRON_DELETE_SQL,
    CRON_UPSERT_SQL,
    ValidationError,
    cron_job_bind_values,
    derive_kind,
)

from . import _trace

# ---------------------------------------------------------------------------
# SQL
# ---------------------------------------------------------------------------

# $-style placeholders (asyncpg, native PostgreSQL)
_INSERT_SQL_DOLLAR = """\
SELECT id, kind, queue, args, state, priority, attempt, max_attempts,
       run_at, created_at, metadata, tags
FROM awa.insert_job_compat(
    $1,
    $2,
    $3::jsonb,
    $4::awa.job_state,
    $5::smallint,
    $6::smallint,
    $7::timestamptz,
    $8::jsonb,
    $9::text[],
    NULL,
    NULL::bit(8),
    $10::bytea
)
"""

# %s-style placeholders (psycopg3)
_INSERT_SQL_PERCENT = """\
SELECT id, kind, queue, args, state, priority, attempt, max_attempts,
       run_at, created_at, metadata, tags
FROM awa.insert_job_compat(
    %s,
    %s,
    %s::jsonb,
    %s::awa.job_state,
    %s::smallint,
    %s::smallint,
    %s::timestamptz,
    %s::jsonb,
    %s::text[],
    NULL,
    NULL::bit(8),
    %s::bytea
)
"""

# Named parameters for SQLAlchemy.
_INSERT_SQL_NAMED = """\
SELECT id, kind, queue, args, state, priority, attempt, max_attempts,
       run_at, created_at, metadata, tags
FROM awa.insert_job_compat(
    :kind,
    :queue,
    CAST(:args AS jsonb),
    CAST(:state AS awa.job_state),
    CAST(:priority AS smallint),
    CAST(:max_attempts AS smallint),
    CAST(:run_at AS timestamptz),
    CAST(:metadata AS jsonb),
    :tags,
    NULL,
    CAST(NULL AS bit(8)),
    :ordering_key
)
"""


# ---------------------------------------------------------------------------
# Arg serialization (pure Python, no PyO3 dependency)
# ---------------------------------------------------------------------------

def _reject_null_bytes(obj: Any) -> None:
    """Recursively check for null bytes in string values."""
    if isinstance(obj, str):
        if "\x00" in obj:
            raise ValueError(
                "Job args must not contain null bytes (\\u0000): "
                "Postgres JSONB does not support them"
            )
    elif isinstance(obj, dict):
        for key, value in obj.items():
            _reject_null_bytes(key)
            _reject_null_bytes(value)
    elif isinstance(obj, (list, tuple)):
        for item in obj:
            _reject_null_bytes(item)


def _coerce_job_data(args: Any) -> Any:
    """Convert supported job args to plain JSON-compatible Python data."""
    if dataclasses.is_dataclass(args) and not isinstance(args, type):
        data = dataclasses.asdict(args)
    elif hasattr(args, "model_dump"):
        # Pydantic BaseModel
        data = args.model_dump(mode="json")
    elif isinstance(args, dict):
        data = args
    else:
        raise TypeError(
            f"Job args must be a dataclass, pydantic BaseModel, or dict, "
            f"got {type(args).__name__}"
        )

    return data


def _serialize_args(args: Any) -> str:
    """Serialize job args to a JSON string."""
    data = _coerce_job_data(args)

    # Check for null bytes in raw string values before JSON encoding
    # (json.dumps escapes \x00 to \u0000, so check the source data)
    _reject_null_bytes(data)
    return json.dumps(data, default=str)


def _derive_kind(args: Any, kind: str | None) -> str:
    """Derive the job kind from args type or use the explicit kind."""
    if kind is not None:
        return kind
    if isinstance(args, dict):
        if "kind" in args:
            return args["kind"]
        raise TypeError(
            "Dict args require an explicit 'kind' parameter or a 'kind' key"
        )
    class_name = type(args).__name__
    return derive_kind(class_name)


def _determine_state(run_at: str | datetime | None) -> str:
    """Match Awa insert semantics: any explicit run_at starts as scheduled."""
    return "scheduled" if run_at is not None else "available"


def _normalize_run_at(run_at: str | datetime | None) -> datetime | None:
    """Convert run_at to a datetime object, or None.

    asyncpg requires native datetime objects for timestamptz params.
    """
    if run_at is None:
        return None
    if isinstance(run_at, str):
        dt = datetime.fromisoformat(run_at)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt
    if isinstance(run_at, datetime):
        if run_at.tzinfo is None:
            run_at = run_at.replace(tzinfo=timezone.utc)
        return run_at
    raise TypeError(f"run_at must be a string or datetime, got {type(run_at).__name__}")


def _normalize_ordering_key(ordering_key: bytes | str | None) -> bytes | None:
    if ordering_key is None:
        return None
    if isinstance(ordering_key, str):
        return ordering_key.encode()
    if isinstance(ordering_key, (bytes, bytearray, memoryview)):
        return bytes(ordering_key)
    raise TypeError(
        f"ordering_key must be bytes-like or str, got {type(ordering_key).__name__}"
    )


def _prepare_values(
    args: Any,
    *,
    kind: str | None = None,
    queue: str = "default",
    priority: int = 2,
    max_attempts: int = 25,
    tags: list[str] | None = None,
    metadata: dict[str, Any] | None = None,
    run_at: str | datetime | None = None,
    ordering_key: bytes | str | None = None,
) -> dict[str, Any]:
    """Prepare shared insert values for all bridge backends."""
    args_data = _coerce_job_data(args)
    metadata_data = _trace.inject_traceparent(metadata) or {}
    _reject_null_bytes(args_data)
    _reject_null_bytes(metadata_data)

    resolved_kind = _derive_kind(args, kind)
    state = _determine_state(run_at)
    run_at_dt = _normalize_run_at(run_at)
    ordering_key_bytes = _normalize_ordering_key(ordering_key)
    resolved_tags = tags if tags is not None else []

    return {
        "kind": resolved_kind,
        "queue": queue,
        "args_data": args_data,
        "args_json": json.dumps(args_data, default=str),
        "state": state,
        "priority": priority,
        "max_attempts": max_attempts,
        "run_at": run_at_dt,
        "metadata_data": metadata_data,
        "metadata_json": json.dumps(metadata_data, default=str),
        "tags": resolved_tags,
        "ordering_key": ordering_key_bytes,
    }


# ---------------------------------------------------------------------------
# Row → dict helper
# ---------------------------------------------------------------------------

def _row_to_dict(row: Any, driver: str) -> dict[str, Any]:
    """Convert a database row to a plain dict."""
    if driver == "asyncpg":
        # asyncpg.Record supports dict()
        return dict(row)
    # psycopg3 returns rows with column access via index or .column_name
    if hasattr(row, "_asdict"):
        return row._asdict()
    if hasattr(row, "keys"):
        return {k: row[k] for k in row.keys()}
    # Fallback: already a dict
    return dict(row)


def _row_from_cursor(cursor: Any, row: Any) -> dict[str, Any]:
    """Convert a DB-API/psycopg row using cursor metadata when needed."""
    if hasattr(row, "_asdict"):
        return row._asdict()
    if hasattr(row, "keys"):
        return {k: row[k] for k in row.keys()}
    if cursor.description is not None:
        columns = [getattr(col, "name", col[0]) for col in cursor.description]
        return dict(zip(columns, row, strict=False))
    return dict(row)


# ---------------------------------------------------------------------------
# Driver detection
# ---------------------------------------------------------------------------

def _detect_driver(conn: Any) -> str:
    """Detect the database driver from a connection object.

    Returns 'asyncpg', 'psycopg_async', or 'psycopg_sync'.
    """
    module = type(conn).__module__ or ""

    if module.startswith("asyncpg"):
        return "asyncpg"

    if module.startswith("psycopg"):
        # Distinguish async vs sync psycopg connections
        cls_name = type(conn).__name__
        if "Async" in cls_name:
            return "psycopg_async"
        return "psycopg_sync"

    if module.startswith("sqlalchemy"):
        cls_name = type(conn).__name__
        if "Async" in cls_name:
            return "sqlalchemy_async"
        return "sqlalchemy_sync"

    if module.startswith("django") or (
        hasattr(conn, "cursor")
        and hasattr(conn, "vendor")
        and getattr(conn, "vendor", None) == "postgresql"
    ):
        return "django_sync"

    raise TypeError(
        f"Unsupported connection type: {type(conn).__qualname__} "
        f"(module={module}). Supported drivers: asyncpg, psycopg3, "
        f"SQLAlchemy, and Django."
    )


def _sqlalchemy_text() -> Any:
    """Build the typed SQLAlchemy text statement lazily."""
    from sqlalchemy import bindparam, text
    from sqlalchemy.dialects.postgresql import ARRAY, JSONB
    from sqlalchemy.types import DateTime, LargeBinary, String

    return text(_INSERT_SQL_NAMED).bindparams(
        bindparam("args", type_=JSONB),
        bindparam("metadata", type_=JSONB),
        bindparam("tags", type_=ARRAY(String())),
        bindparam("run_at", type_=DateTime(timezone=True)),
        bindparam("ordering_key", type_=LargeBinary),
    )


def _sqlalchemy_params(values: dict[str, Any]) -> dict[str, Any]:
    return {
        "kind": values["kind"],
        "queue": values["queue"],
        "args": values["args_data"],
        "state": values["state"],
        "priority": values["priority"],
        "max_attempts": values["max_attempts"],
        "run_at": values["run_at"],
        "metadata": values["metadata_data"],
        "tags": values["tags"],
        "ordering_key": values["ordering_key"],
    }


# ---------------------------------------------------------------------------
# Public API: async
# ---------------------------------------------------------------------------

async def insert_job(
    conn: Any,
    args: Any,
    *,
    kind: str | None = None,
    queue: str = "default",
    priority: int = 2,
    max_attempts: int = 25,
    tags: list[str] | None = None,
    metadata: dict[str, Any] | None = None,
    run_at: str | datetime | None = None,
    ordering_key: bytes | str | None = None,
) -> dict[str, Any]:
    """Insert an Awa job using an existing database connection.

    Works with asyncpg connections/transactions and psycopg3
    AsyncConnection objects. The caller is responsible for transaction
    management — call this within your existing transaction block.

    Returns a dict with the inserted job's columns (id, kind, queue,
    state, args, etc.).
    """
    values = _prepare_values(
        args,
        kind=kind,
        queue=queue,
        priority=priority,
        max_attempts=max_attempts,
        tags=tags,
        metadata=metadata,
        run_at=run_at,
        ordering_key=ordering_key,
    )

    driver = _detect_driver(conn)

    if driver == "asyncpg":
        row = await conn.fetchrow(
            _INSERT_SQL_DOLLAR,
            values["kind"],
            values["queue"],
            values["args_json"],
            values["state"],
            values["priority"],
            values["max_attempts"],
            values["run_at"],
            values["metadata_json"],
            values["tags"],
            values["ordering_key"],
        )
        return _row_to_dict(row, driver)

    if driver == "psycopg_async":
        cursor = await conn.execute(
            _INSERT_SQL_PERCENT,
            (
                values["kind"],
                values["queue"],
                values["args_json"],
                values["state"],
                values["priority"],
                values["max_attempts"],
                values["run_at"],
                values["metadata_json"],
                values["tags"],
                values["ordering_key"],
            ),
        )
        row = await cursor.fetchone()
        return _row_from_cursor(cursor, row)

    if driver == "sqlalchemy_async":
        result = await conn.execute(_sqlalchemy_text(), _sqlalchemy_params(values))
        return dict(result.mappings().one())

    raise TypeError(
        f"insert_job() requires an async connection. "
        f"For sync psycopg3/SQLAlchemy/Django connections, use "
        f"insert_job_sync(). "
        f"Got: {type(conn).__qualname__}"
    )


# ---------------------------------------------------------------------------
# Public API: sync
# ---------------------------------------------------------------------------

def insert_job_sync(
    conn: Any,
    args: Any,
    *,
    kind: str | None = None,
    queue: str = "default",
    priority: int = 2,
    max_attempts: int = 25,
    tags: list[str] | None = None,
    metadata: dict[str, Any] | None = None,
    run_at: str | datetime | None = None,
    ordering_key: bytes | str | None = None,
) -> dict[str, Any]:
    """Insert an Awa job using a synchronous psycopg3 connection.

    The caller is responsible for transaction management — call this
    within your existing ``with conn.transaction():`` block.

    Returns a dict with the inserted job's columns.
    """
    values = _prepare_values(
        args,
        kind=kind,
        queue=queue,
        priority=priority,
        max_attempts=max_attempts,
        tags=tags,
        metadata=metadata,
        run_at=run_at,
        ordering_key=ordering_key,
    )

    driver = _detect_driver(conn)

    if driver == "psycopg_sync":
        cursor = conn.execute(
            _INSERT_SQL_PERCENT,
            (
                values["kind"],
                values["queue"],
                values["args_json"],
                values["state"],
                values["priority"],
                values["max_attempts"],
                values["run_at"],
                values["metadata_json"],
                values["tags"],
                values["ordering_key"],
            ),
        )
        row = cursor.fetchone()
        return _row_from_cursor(cursor, row)

    if driver == "sqlalchemy_sync":
        result = conn.execute(_sqlalchemy_text(), _sqlalchemy_params(values))
        return dict(result.mappings().one())

    if driver == "django_sync":
        with conn.cursor() as cursor:
            cursor.execute(
                _INSERT_SQL_PERCENT,
                (
                    values["kind"],
                    values["queue"],
                    values["args_json"],
                    values["state"],
                    values["priority"],
                    values["max_attempts"],
                    values["run_at"],
                    values["metadata_json"],
                    values["tags"],
                    values["ordering_key"],
                ),
            )
            row = cursor.fetchone()
            return _row_from_cursor(cursor, row)

    raise TypeError(
        f"insert_job_sync() requires a sync psycopg3/SQLAlchemy/Django "
        f"connection. For async connections, use insert_job(). "
        f"Got: {type(conn).__qualname__}"
    )


# ---------------------------------------------------------------------------
# Runtime schedules
# ---------------------------------------------------------------------------

_PLACEHOLDER = re.compile(r"\$(\d+)")

# args and metadata are serialized already. Binding them as text keeps a jsonb
# codec registered on the caller's connection from encoding them again.
_CRON_UPSERT_SQL = re.sub(
    r"\$(6|10)\b", r"CAST(CAST($\1 AS text) AS jsonb)", CRON_UPSERT_SQL
)


def _pyformat(sql: str) -> str:
    """``$N`` placeholders as psycopg/Django named ``%(pN)s``."""
    return _PLACEHOLDER.sub(r"%(p\1)s", sql)


def _named(sql: str) -> str:
    """``$N`` placeholders as SQLAlchemy ``:pN``."""
    return _PLACEHOLDER.sub(r":p\1", sql)


def _by_name(values: tuple[Any, ...]) -> dict[str, Any]:
    return {f"p{position}": value for position, value in enumerate(values, start=1)}


def _sqlalchemy_statement(sql: str, values: tuple[Any, ...]) -> Any:
    from sqlalchemy import bindparam, text
    from sqlalchemy.dialects.postgresql import ARRAY
    from sqlalchemy.types import String

    statement = text(_named(sql))
    array_params = [
        bindparam(f"p{position}", type_=ARRAY(String()))
        for position, value in enumerate(values, start=1)
        if isinstance(value, list)
    ]
    return statement.bindparams(*array_params) if array_params else statement


def _upsert_values(
    name: str,
    cron_expr: str,
    args: Any,
    *,
    kind: str | None,
    timezone: str,
    queue: str,
    priority: int,
    max_attempts: int,
    tags: list[str] | None,
    metadata: dict[str, Any] | None,
    missed_fire_policy: str,
) -> tuple[Any, ...]:
    reject_retired = True
    return (
        *cron_job_bind_values(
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
        ),
        reject_retired,
    )


def _check_accepted(name: str, accepted: bool) -> None:
    if not accepted:
        raise ValidationError(
            f"cron schedule {name} is owned by another manager or retired; "
            "explicit adoption, restoration or matching owner required"
        )


async def _scalar_async(conn: Any, sql: str, values: tuple[Any, ...], caller: str) -> Any:
    driver = _detect_driver(conn)
    if driver == "asyncpg":
        return await conn.fetchval(sql, *values)
    if driver == "psycopg_async":
        from psycopg.rows import tuple_row

        async with conn.cursor(row_factory=tuple_row) as cursor:
            await cursor.execute(_pyformat(sql), _by_name(values))
            return (await cursor.fetchone())[0]
    if driver == "sqlalchemy_async":
        result = await conn.execute(_sqlalchemy_statement(sql, values), _by_name(values))
        return result.scalar_one()
    raise TypeError(
        f"{caller}() requires an async connection; use {caller}_sync() for "
        f"sync psycopg3/SQLAlchemy/Django connections. Got: {type(conn).__qualname__}"
    )


def _scalar_sync(conn: Any, sql: str, values: tuple[Any, ...], caller: str) -> Any:
    driver = _detect_driver(conn)
    if driver == "psycopg_sync":
        from psycopg.rows import tuple_row

        with conn.cursor(row_factory=tuple_row) as cursor:
            cursor.execute(_pyformat(sql), _by_name(values))
            return cursor.fetchone()[0]
    if driver == "sqlalchemy_sync":
        return conn.execute(_sqlalchemy_statement(sql, values), _by_name(values)).scalar_one()
    if driver == "django_sync":
        with conn.cursor() as cursor:
            cursor.execute(_pyformat(sql), _by_name(values))
            return cursor.fetchone()[0]
    caller_async = caller.removesuffix("_sync")
    raise TypeError(
        f"{caller}() requires a sync psycopg3/SQLAlchemy/Django connection; "
        f"use {caller_async}() for async connections. Got: {type(conn).__qualname__}"
    )


async def upsert_cron_job(
    conn: Any,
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
    """Create or replace a runtime schedule within the caller's transaction.

    Same arguments, validation and result as ``AsyncClient.upsert_cron_job``.
    The schedule is visible to the leader once the caller commits.
    """
    values = _upsert_values(
        name,
        cron_expr,
        args,
        kind=kind,
        timezone=timezone,
        queue=queue,
        priority=priority,
        max_attempts=max_attempts,
        tags=tags,
        metadata=metadata,
        missed_fire_policy=missed_fire_policy,
    )
    _check_accepted(name, await _scalar_async(conn, _CRON_UPSERT_SQL, values, "upsert_cron_job"))


def upsert_cron_job_sync(
    conn: Any,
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
    """Sync form of :func:`upsert_cron_job`."""
    values = _upsert_values(
        name,
        cron_expr,
        args,
        kind=kind,
        timezone=timezone,
        queue=queue,
        priority=priority,
        max_attempts=max_attempts,
        tags=tags,
        metadata=metadata,
        missed_fire_policy=missed_fire_policy,
    )
    _check_accepted(name, _scalar_sync(conn, _CRON_UPSERT_SQL, values, "upsert_cron_job_sync"))


async def delete_cron_job(conn: Any, name: str) -> bool:
    """Delete a schedule within the caller's transaction. Returns whether one existed."""
    return await _scalar_async(conn, CRON_DELETE_SQL, (name,), "delete_cron_job")


def delete_cron_job_sync(conn: Any, name: str) -> bool:
    """Sync form of :func:`delete_cron_job`."""
    return _scalar_sync(conn, CRON_DELETE_SQL, (name,), "delete_cron_job_sync")
