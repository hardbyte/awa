"""Tests for periodic (cron) job registration and execution from Python."""

import asyncio
import os
from dataclasses import dataclass
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

import pytest

import awa

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgres://postgres:test@localhost:15432/awa_test"
)
RUNTIME_START_KWARGS = {
    "leader_election_interval_ms": 100,
    "heartbeat_interval_ms": 100,
    "queue_storage_queue_rotate_interval_ms": 60_000,
}


@pytest.fixture
async def client():
    c = awa.AsyncClient(DATABASE_URL)
    await c.migrate()
    await c.install_queue_storage(reset=True)
    tx = await c.transaction()
    # Owned and retired rows cannot be deleted (the cron fence refuses it);
    # tests that leave them behind use unique names.
    await tx.execute(
        "DELETE FROM awa.cron_jobs WHERE name LIKE 'test_%'"
        " AND owner_id IS NULL AND retired_at IS NULL"
    )
    await tx.commit()
    try:
        yield c
    finally:
        await c.shutdown()
        await c.close()


@pytest.fixture
async def schedule_client():
    """Client for schedule-row tests that start no workers."""
    c = awa.AsyncClient(DATABASE_URL)
    await c.migrate()
    for row in await c.list_cron_jobs():
        if (
            row["name"].startswith("test_")
            and row.get("owner_id") is None
            and row.get("retired_at") is None
        ):
            await c.delete_cron_job(row["name"])
    try:
        yield c
    finally:
        await c.close()


async def _wait_for_cron_job(client, name: str, timeout_seconds: float = 5.0):
    deadline = asyncio.get_running_loop().time() + timeout_seconds
    while asyncio.get_running_loop().time() < deadline:
        tx = await client.transaction()
        row = await tx.fetch_optional(
            "SELECT name, cron_expr, timezone, kind, queue, args, priority, max_attempts, tags, metadata, missed_fire_policy "
            "FROM awa.cron_jobs WHERE name = $1",
            name,
        )
        await tx.commit()
        if row is not None:
            return row
        await asyncio.sleep(0.1)
    raise AssertionError(f"Timed out waiting for cron job {name}")


@dataclass
class DailyReport:
    format: str


@dataclass
class HourlySync:
    source: str


# ── Registration ──────────────────────────────────────────────────────


@pytest.mark.asyncio
async def test_periodic_registration(client):
    """periodic() registers a cron schedule that appears in cron_jobs table."""
    queue = "periodic_reg"

    @client.task(DailyReport, queue=queue)
    async def handle(job):
        return None

    client.periodic(
        name="test_daily_report",
        cron_expr="0 9 * * *",
        args_type=DailyReport,
        args=DailyReport(format="pdf"),
        timezone="Pacific/Auckland",
        queue=queue,
    )

    # Start briefly to trigger cron sync
    await client.start([(queue, 1)], **RUNTIME_START_KWARGS)
    row = await _wait_for_cron_job(client, "test_daily_report")
    await client.shutdown()

    assert row is not None, "cron job should be synced to database"
    assert row["cron_expr"] == "0 9 * * *"
    assert row["timezone"] == "Pacific/Auckland"
    assert row["missed_fire_policy"] == "coalesce"
    assert row["kind"] == "daily_report"
    assert row["queue"] == queue


@pytest.mark.asyncio
async def test_periodic_with_metadata_and_tags(client):
    """periodic() propagates metadata and tags to the cron_jobs table."""
    queue = "periodic_meta"

    @client.task(HourlySync, queue=queue)
    async def handle(job):
        return None

    client.periodic(
        name="test_hourly_sync",
        cron_expr="0 * * * *",
        args_type=HourlySync,
        args=HourlySync(source="api"),
        queue=queue,
        priority=1,
        max_attempts=3,
        tags=["sync", "hourly"],
        metadata={"team": "platform"},
        missed_fire_policy="catch_up",
    )

    await client.start([(queue, 1)], **RUNTIME_START_KWARGS)
    row = await _wait_for_cron_job(client, "test_hourly_sync")
    await client.shutdown()

    assert row is not None
    assert row["priority"] == 1
    assert row["max_attempts"] == 3
    assert row["tags"] == ["sync", "hourly"]
    assert row["metadata"]["team"] == "platform"
    assert row["missed_fire_policy"] == "catch_up"


@pytest.mark.asyncio
async def test_periodic_invalid_cron_expr(client):
    """periodic() with invalid cron expression raises an error."""
    queue = "periodic_invalid"

    @client.task(DailyReport, queue=queue)
    async def handle(job):
        return None

    with pytest.raises(awa.ValidationError):
        client.periodic(
            name="test_bad_cron",
            cron_expr="not a cron expression",
            args_type=DailyReport,
            args=DailyReport(format="csv"),
            queue=queue,
        )


@pytest.mark.asyncio
async def test_periodic_invalid_timezone(client):
    """periodic() with invalid timezone raises an error."""
    queue = "periodic_bad_tz"

    @client.task(DailyReport, queue=queue)
    async def handle(job):
        return None

    with pytest.raises(awa.ValidationError):
        client.periodic(
            name="test_bad_tz",
            cron_expr="0 9 * * *",
            args_type=DailyReport,
            args=DailyReport(format="csv"),
            timezone="Not/A/Timezone",
            queue=queue,
        )


# ── Execution ─────────────────────────────────────────────────────────


@pytest.mark.asyncio
@pytest.mark.slow
async def test_periodic_fires_and_executes(client):
    """A periodic job with a per-minute schedule fires and the handler runs.

    Uses '* * * * *' (every minute). The cron evaluator finds the most
    recent past fire time and enqueues immediately once the leader is
    elected. Leader election takes up to 10s (default interval).
    """
    queue = "periodic_fire"
    executed = []

    @client.task(DailyReport, queue=queue)
    async def handle(job):
        executed.append(job.args)
        return None

    client.periodic(
        name="test_every_minute",
        cron_expr="* * * * *",
        args_type=DailyReport,
        args=DailyReport(format="html"),
        queue=queue,
    )

    # Use fast leader election so the cron job fires promptly.
    # Default 10s election interval makes this test timing-dependent.
    await client.start(
        [(queue, 1)],
        **RUNTIME_START_KWARGS,
    )

    # Poll until the job fires or timeout.
    for _ in range(60):
        await asyncio.sleep(0.5)
        if len(executed) >= 1:
            break

    await client.shutdown()

    assert len(executed) >= 1, (
        f"periodic job should have fired at least once, got {len(executed)}"
    )
    # args comes through as the deserialized dataclass from the dispatch bridge
    args = executed[0]
    if isinstance(args, dict):
        assert args["format"] == "html"
    else:
        assert args.format == "html"

@pytest.mark.asyncio
async def test_authoritative_owner_and_operator_actions(client):
    import uuid
    owner = "owner481_" + uuid.uuid4().hex
    name = "owned481_" + uuid.uuid4().hex
    @client.task(DailyReport, queue="owner481")
    async def handle(job):
        return None

    client.periodic_reconciliation(owner, "python-test", grace_seconds=0)
    client.periodic(name, "0 9 * * *", DailyReport, DailyReport("pdf"), queue="owner481")
    await client.start([("owner481", 1)], **RUNTIME_START_KWARGS)
    plan = await client.cron_reconciliation_plan(owner)
    assert plan["declarations"][0]["revision"] == "python-test"
    assert plan["desired_hash"]
    preview = await client.cron_owner_action({"action": "retire", "name": name})
    assert not preview["applied"]
    assert preview["schedules"] == [name]
    row = next(row for row in await client.list_cron_jobs() if row["name"] == name)
    assert row["owner_id"] == owner and row["retired_at"] is None
    await client.cron_owner_action({"action": "retire", "name": name}, apply=True)
    row = next(row for row in await client.list_cron_jobs() if row["name"] == name)
    assert row["retired_at"] is not None
    restore = {"action": "restore_owner", "owner_id": owner}
    preview = await client.cron_owner_action(restore)
    assert not preview["applied"] and preview["schedules"] == [name]
    await client.cron_owner_action(restore, apply=True)
    row = next(row for row in await client.list_cron_jobs() if row["name"] == name)
    assert row["retired_at"] is None and row["last_enqueued_at"] is not None

@pytest.mark.asyncio
async def test_authoritative_configuration_rejects_invalid_values(client):
    for owner, revision, grace in [("", "rev", 0), ("owner", "", 0), ("owner", "rev", -1), ("owner", "rev", float("nan"))]:
        with pytest.raises(Exception, match="cron"):
            client.periodic_reconciliation(owner, revision, grace_seconds=grace)


def test_sync_owner_api_parity():
    import uuid
    c = awa.Client(DATABASE_URL)
    try:
        owner = "sync481_" + uuid.uuid4().hex
        c.periodic_reconciliation(owner, "sync-revision", grace_seconds=0)
        plan = c.cron_reconciliation_plan(owner)
        assert "zero_live_declarations" in plan["blockers"]
        result = c.cron_owner_action({"action": "retire_owner", "owner_id": owner})
        assert not result["applied"] and result["schedules"] == []
        restored = c.cron_owner_action({"action": "restore_owner", "owner_id": owner})
        assert not restored["applied"] and restored["schedules"] == []
    finally:
        c.close()


# ── Runtime schedules ─────────────────────────────────────────────────


async def _cron_row(client, name: str):
    return next((r for r in await client.list_cron_jobs() if r["name"] == name), None)


@pytest.mark.asyncio
async def test_upsert_cron_job_fires_while_running(client):
    queue = "runtime_cron_fire"
    executed = []

    @client.task(HourlySync, queue=queue)
    async def handle(job):
        executed.append(job.args)
        return None

    await client.start([(queue, 1)], **RUNTIME_START_KWARGS)
    await client.upsert_cron_job(
        "test_runtime_fire",
        "* * * * * *",
        HourlySync(source="runtime"),
        queue=queue,
        tags=["runtime"],
        metadata={"team": "ops"},
    )

    row = await _cron_row(client, "test_runtime_fire")
    assert row is not None
    assert row["kind"] == "hourly_sync"
    assert row["owner_id"] is None
    assert row["tags"] == ["runtime"]
    assert row["metadata"] == {"team": "ops"}

    for _ in range(60):
        if executed:
            break
        await asyncio.sleep(0.25)
    await client.shutdown()

    assert executed, "runtime schedule should fire without a restart"
    args = executed[0]
    assert (args["source"] if isinstance(args, dict) else args.source) == "runtime"


@pytest.mark.asyncio
async def test_upsert_cron_job_is_idempotent_by_name(schedule_client):
    await schedule_client.upsert_cron_job(
        "test_runtime_upsert", "0 9 * * *", HourlySync(source="a")
    )
    await schedule_client.upsert_cron_job(
        "test_runtime_upsert",
        "30 10 * * *",
        HourlySync(source="b"),
        timezone="Pacific/Auckland",
        priority=3,
    )

    rows = [r for r in await schedule_client.list_cron_jobs() if r["name"] == "test_runtime_upsert"]
    assert len(rows) == 1
    assert rows[0]["cron_expr"] == "30 10 * * *"
    assert rows[0]["timezone"] == "Pacific/Auckland"
    assert rows[0]["priority"] == 3
    assert rows[0]["args"] == {"source": "b"}


@pytest.mark.asyncio
async def test_upsert_cron_job_accepts_dict_with_kind(schedule_client):
    await schedule_client.upsert_cron_job(
        "test_runtime_dict", "0 9 * * *", {"source": "x"}, kind="hourly_sync"
    )
    assert (await _cron_row(schedule_client, "test_runtime_dict"))["kind"] == "hourly_sync"


@pytest.mark.asyncio
async def test_schedule_integer_precision(schedule_client):
    name = "test_runtime_integers"
    args = {"ids": [-(2**63), 2**63 + 1, 2**64 - 1]}
    metadata = {"owner": 2**63 + 3}
    await schedule_client.upsert_cron_job(
        name, "0 9 * * *", args, kind="report", metadata=metadata
    )
    job = await schedule_client.trigger_cron_job(name)
    assert job.args == args
    assert job.metadata["owner"] == metadata["owner"]

    with pytest.raises(awa.ValidationError, match="JSON integer"):
        await schedule_client.upsert_cron_job(name, "0 10 * * *", {"ids": [2**64]}, kind="report")
    with pytest.raises(awa.ValidationError, match="JSON integer"):
        await schedule_client.upsert_cron_job(
            name, "0 10 * * *", args, kind="report", metadata={"owner": -(2**63) - 1}
        )
    assert (await _cron_row(schedule_client, name))["cron_expr"] == "0 9 * * *"


@pytest.mark.asyncio
async def test_pause_resume_trigger_cron_job(schedule_client):
    name = "test_runtime_pause"
    queue = "runtime_cron_pause"
    await schedule_client.upsert_cron_job(name, "0 9 * * *", HourlySync(source="p"), queue=queue)

    assert await schedule_client.pause_cron_job(name, paused_by="tester") is True
    row = await _cron_row(schedule_client, name)
    assert row["paused_at"] is not None and row["paused_by"] == "tester"

    # Trigger works on a paused schedule and does not move last_enqueued_at.
    job = await schedule_client.trigger_cron_job(name)
    assert job.kind == "hourly_sync"
    assert job.queue == queue
    assert job.metadata["cron_name"] == name
    assert (await _cron_row(schedule_client, name))["last_enqueued_at"] is None

    assert await schedule_client.resume_cron_job(name) is True
    row = await _cron_row(schedule_client, name)
    assert row["paused_at"] is None and row["paused_by"] is None

    assert await schedule_client.pause_cron_job("test_runtime_missing") is False
    assert await schedule_client.resume_cron_job("test_runtime_missing") is False
    with pytest.raises(awa.ValidationError):
        await schedule_client.trigger_cron_job("test_runtime_missing")


@pytest.mark.asyncio
async def test_paused_runtime_schedule_does_not_fire(client):
    queue = "runtime_cron_paused_idle"
    name = "test_runtime_paused_idle"

    @client.task(HourlySync, queue=queue)
    async def handle(job):
        return None

    await client.upsert_cron_job(name, "* * * * * *", HourlySync(source="x"), queue=queue)
    await client.pause_cron_job(name)
    await client.start([(queue, 1)], **RUNTIME_START_KWARGS)
    await asyncio.sleep(3)
    await client.shutdown()

    assert (await _cron_row(client, name))["last_enqueued_at"] is None


@pytest.mark.asyncio
async def test_upsert_cron_job_in_transaction(schedule_client):
    tx = await schedule_client.transaction()
    await tx.upsert_cron_job("test_runtime_rollback", "0 9 * * *", HourlySync(source="r"))
    await tx.rollback()
    assert await _cron_row(schedule_client, "test_runtime_rollback") is None

    tx = await schedule_client.transaction()
    await tx.upsert_cron_job("test_runtime_commit", "0 9 * * *", HourlySync(source="c"))
    await tx.commit()
    assert await _cron_row(schedule_client, "test_runtime_commit") is not None


@pytest.mark.asyncio
async def test_upsert_cron_job_rejects_invalid_values(schedule_client):
    with pytest.raises(awa.ValidationError):
        await schedule_client.upsert_cron_job("test_bad", "not a cron", HourlySync(source="x"))
    with pytest.raises(awa.ValidationError):
        await schedule_client.upsert_cron_job(
            "test_bad", "0 9 * * *", HourlySync(source="x"), timezone="Not/A/Zone"
        )
    with pytest.raises(awa.ValidationError):
        await schedule_client.upsert_cron_job(
            "test_bad", "0 9 * * *", HourlySync(source="x"), missed_fire_policy="nope"
        )
    tx = await schedule_client.transaction()
    with pytest.raises(awa.ValidationError):
        await tx.upsert_cron_job("test_bad", "not a cron", HourlySync(source="x"))
    await tx.rollback()
    assert await _cron_row(schedule_client, "test_bad") is None


@pytest.mark.asyncio
async def test_owner_reconciliation_leaves_runtime_schedule_alone(client):
    import uuid

    owner = "runtime_owner_" + uuid.uuid4().hex
    owned = "test_owned_" + uuid.uuid4().hex
    runtime = "test_runtime_unowned_" + uuid.uuid4().hex
    queue = "runtime_cron_owner"

    @client.task(HourlySync, queue=queue)
    async def handle(job):
        return None

    await client.upsert_cron_job(runtime, "0 9 * * *", HourlySync(source="u"), queue=queue)

    client.periodic_reconciliation(owner, "rev", grace_seconds=0)
    client.periodic(owned, "0 9 * * *", HourlySync, HourlySync(source="o"), queue=queue)
    await client.start([(queue, 1)], **RUNTIME_START_KWARGS)
    for _ in range(50):
        row = await _cron_row(client, owned)
        if row is not None:
            break
        await asyncio.sleep(0.1)
    await client.cron_owner_action({"action": "retire_owner", "owner_id": owner}, apply=True)
    await client.shutdown()

    assert (await _cron_row(client, owned))["owner_id"] == owner
    row = await _cron_row(client, runtime)
    assert row["owner_id"] is None and row["retired_at"] is None

    # A runtime upsert cannot take over a schedule an owner holds.
    with pytest.raises(awa.ValidationError):
        await client.upsert_cron_job(owned, "0 10 * * *", HourlySync(source="x"))


@pytest.mark.asyncio
async def test_upsert_rejects_retired_runtime_schedule(schedule_client):
    import uuid

    name = "test_retired_" + uuid.uuid4().hex
    await schedule_client.upsert_cron_job(name, "0 9 * * *", HourlySync(source="a"))
    await schedule_client.cron_owner_action({"action": "retire", "name": name}, apply=True)

    with pytest.raises(awa.ValidationError):
        await schedule_client.upsert_cron_job(name, "0 10 * * *", HourlySync(source="b"))
    tx = await schedule_client.transaction()
    with pytest.raises(awa.ValidationError):
        await tx.upsert_cron_job(name, "0 10 * * *", HourlySync(source="b"))
    await tx.rollback()

    row = await _cron_row(schedule_client, name)
    assert row["cron_expr"] == "0 9 * * *"


def test_sync_runtime_cron_api():
    c = awa.Client(DATABASE_URL)
    name = "test_sync_runtime_cron"
    try:
        c.migrate()
        c.delete_cron_job(name)
        c.upsert_cron_job(name, "0 9 * * *", HourlySync(source="s"), queue="runtime_sync")
        assert any(r["name"] == name for r in c.list_cron_jobs())
        assert c.pause_cron_job(name) is True
        assert c.resume_cron_job(name) is True
        job = c.trigger_cron_job(name)
        assert job.kind == "hourly_sync"

        with c.transaction() as tx:
            tx.upsert_cron_job(name + "_tx", "0 9 * * *", HourlySync(source="t"))
        assert any(r["name"] == name + "_tx" for r in c.list_cron_jobs())

        tx = c.transaction()
        tx.upsert_cron_job(name + "_rb", "0 9 * * *", HourlySync(source="t"))
        tx.rollback()
        assert not any(r["name"] == name + "_rb" for r in c.list_cron_jobs())
    finally:
        for suffix in ("", "_tx", "_rb"):
            c.delete_cron_job(name + suffix)
        c.close()


# ── cron_next_fire_times ──────────────────────────────────────────────


def test_cron_next_fire_times_count_and_order():
    after = datetime(2026, 1, 1, 0, 0, tzinfo=timezone.utc)
    times = awa.cron_next_fire_times("0 * * * *", after=after, count=3)
    assert times == [
        datetime(2026, 1, 1, 1, 0, tzinfo=timezone.utc),
        datetime(2026, 1, 1, 2, 0, tzinfo=timezone.utc),
        datetime(2026, 1, 1, 3, 0, tzinfo=timezone.utc),
    ]
    assert all(t.tzinfo is not None and t.utcoffset().total_seconds() == 0 for t in times)
    # Strictly after `after`: a time exactly on a fire is not repeated.
    assert awa.cron_next_fire_times("0 * * * *", after=times[0])[0] == times[1]
    assert len(awa.cron_next_fire_times("* * * * *")) == 1


def test_cron_next_fire_times_dst_gap():
    # Pacific/Auckland springs forward on 2026-09-27 (02:00 -> 03:00), so a
    # daily 02:30 local time does not exist that day.
    after = datetime(2026, 9, 24, 0, 0, tzinfo=timezone.utc)
    times = awa.cron_next_fire_times(
        "30 2 * * *", "Pacific/Auckland", after=after, count=6
    )
    assert len(times) == 6
    assert all(t.tzinfo is not None for t in times)
    assert times == sorted(set(times))
    zone = ZoneInfo("Pacific/Auckland")
    local_days = [t.astimezone(zone).date() for t in times]
    assert len(set(local_days)) == len(local_days), "at most one fire per local day"
    # Outside the gap the fire is at 02:30 local time.
    assert times[0].astimezone(zone).strftime("%H:%M") == "02:30"
    assert times[-1].astimezone(zone).strftime("%H:%M") == "02:30"
    # Pins today's gap-day instant (croner moves it to the first valid minute);
    # this change does not define that mapping, it only exposes it.
    assert times[2] == datetime(2026, 9, 26, 14, 0, tzinfo=timezone.utc)


def test_cron_next_fire_times_dst_fall_back_moves_forward():
    # New York falls back on 2026-11-01: 01:30 local happens at 05:30Z (EDT)
    # and again at 06:30Z (EST). From 06:15Z the next fire is the next day.
    after = datetime(2026, 11, 1, 6, 15, tzinfo=timezone.utc)
    times = awa.cron_next_fire_times(
        "30 1 * * *", "America/New_York", after=after, count=3
    )
    assert all(t > after for t in times)
    assert times == sorted(set(times))
    zone = ZoneInfo("America/New_York")
    assert [t.astimezone(zone).strftime("%H:%M") for t in times] == ["01:30"] * 3


def test_cron_next_fire_times_does_not_skip_fires_after_fall_back():
    # From inside the repeated hour, the next minute fire is 02:00 EST (07:00Z).
    after = datetime(2026, 11, 1, 6, 15, tzinfo=timezone.utc)
    times = awa.cron_next_fire_times(
        "* * * * *", "America/New_York", after=after, count=2
    )
    assert times == [
        datetime(2026, 11, 1, 7, 0, tzinfo=timezone.utc),
        datetime(2026, 11, 1, 7, 1, tzinfo=timezone.utc),
    ]


def test_cron_next_fire_times_of_a_schedule_that_never_fires():
    assert awa.cron_next_fire_times("0 0 30 2 *", count=3) == []


@pytest.mark.parametrize(
    "kwargs",
    [
        {"cron_expr": "not a cron"},
        {"cron_expr": "0 9 * * *", "timezone": "Not/A/Zone"},
        {"cron_expr": "0 9 * * *", "count": 0},
        {"cron_expr": "0 9 * * *", "count": 1001},
        {"cron_expr": "0 9 * * *", "count": -1},
    ],
)
def test_cron_next_fire_times_rejects_invalid(kwargs):
    with pytest.raises(awa.ValidationError):
        awa.cron_next_fire_times(**kwargs)


def test_cron_next_fire_times_accepts_naive_after_as_utc():
    naive = datetime(2026, 1, 1, 0, 0)
    aware = naive.replace(tzinfo=timezone.utc)
    assert awa.cron_next_fire_times("0 * * * *", after=naive) == awa.cron_next_fire_times(
        "0 * * * *", after=aware
    )
