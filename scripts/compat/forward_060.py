"""A pinned awa-pg 0.6.x wheel runs the full lifecycle on the newest schema."""

import asyncio
import os
import sys
from dataclasses import dataclass

import awa


@dataclass
class CompatJob:
    marker: str


async def main() -> int:
    client = awa.AsyncClient(os.environ["DATABASE_URL"])
    try:
        version = os.environ["COMPAT_VERSION"]
        queue = os.environ["COMPAT_QUEUE"]
        done = asyncio.Event()
        from_sql = asyncio.Event()

        @client.task(CompatJob, queue=queue)
        async def handle(job: CompatJob):
            if job.args.marker == "lifecycle":
                done.set()
            if job.args.marker == "sql":
                from_sql.set()

        inserted = await client.insert(CompatJob(marker="lifecycle"), queue=queue)
        print(f"inserted job {inserted.id}")

        # A job from the newest schema's SQL function is an ordinary one here:
        # the old client computes the same unique key, and the old worker runs it.
        tx = await client.transaction()
        await tx.execute(
            "SELECT id FROM awa.insert_job('compat_job', $1, $2, $3)",
            queue,
            {"marker": "sql"},
            {"unique": {"by_queue": True}},
        )
        await tx.commit()
        try:
            await client.insert(
                CompatJob(marker="sql"), queue=queue, unique_opts={"by_queue": True}
            )
        except awa.UniqueConflict:
            print("awa.insert_job and the old client agree on the unique key")
        else:
            print(f"FAIL: {version} accepted a duplicate of a job from SQL", file=sys.stderr)
            return 1

        # A parked job to exercise admin cancel against the new schema.
        import datetime

        parked = await client.insert(
            CompatJob(marker="parked"),
            queue=f"{queue}_parked",
            run_at=datetime.datetime.now(datetime.timezone.utc)
            + datetime.timedelta(hours=1),
        )

        await client.start([(queue, 2)])
        try:
            await asyncio.wait_for(done.wait(), timeout=60)
            await asyncio.wait_for(from_sql.wait(), timeout=60)
        except asyncio.TimeoutError:
            print(f"FAIL: {version} worker never completed both jobs", file=sys.stderr)
            return 1
        print(f"lifecycle and SQL jobs completed by {version} worker")

        cancelled = await client.cancel(parked.id)
        if cancelled is None or str(cancelled.state) not in ("JobState.CANCELLED", "cancelled"):
            print(f"FAIL: cancel returned {cancelled}", file=sys.stderr)
            return 1
        print("parked job cancelled")

        # Keep the pinned worker alive across several maintenance ticks so the
        # mixed-version compat path exercises old-style ring rotation too.
        await asyncio.sleep(3)

        return 0
    finally:
        # shutdown() drains workers but deliberately leaves the pool open.
        # Finish both lifecycles before asyncio and CPython tear down.
        try:
            await client.shutdown()
        finally:
            await client.close()


result = asyncio.run(main())
if result == 0:
    print(f"FORWARD-{os.environ['COMPAT_VERSION']} PASS")
sys.exit(result)
