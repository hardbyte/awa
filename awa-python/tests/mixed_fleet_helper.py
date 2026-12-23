import asyncio
import math
import os
from dataclasses import dataclass

import awa
from _subprocess_exit import run_async_main_without_finalizers


@dataclass
class ChaosProbe:
    marker: str


@dataclass
class SimpleChaosJob:
    seq: int


def _staleness_ms(nominal_ms: int) -> int:
    """Scale a heartbeat-staleness window by the runner-contention
    multiplier the Rust side resolved and passed down.

    Unscaled, a contended runner can stall this process's event loop past
    the window and have the runtime rescue a *live* attempt, producing a
    genuine duplicate completion in a mixed-fleet test. Mirrors
    `awa/tests/ci_timing.rs::scaled_staleness`, including its refusal of
    non-finite or oversized values.
    """
    raw = os.environ.get("AWA_CHAOS_TIMEOUT_MULTIPLIER")
    try:
        multiplier = float(raw) if raw is not None else 1.0
    except ValueError:
        multiplier = 1.0
    if not math.isfinite(multiplier):
        multiplier = 1.0
    multiplier = min(max(multiplier, 1.0), 100.0)
    return int(nominal_ms * multiplier)


async def main() -> None:
    database_url = os.environ["DATABASE_URL"]
    queue = os.environ["MIXED_QUEUE"]
    mode = os.environ["MIXED_MODE"]

    client = awa.AsyncClient(database_url)
    # A released artifact refuses to migrate a schema newer than it knows;
    # the rehearsal sets this once the current migrations have run.
    if not os.environ.get("MIXED_SKIP_MIGRATE"):
        await client.migrate()

    if mode == "worker_chaos_probe":
        worker_count = int(os.environ.get("MIXED_QUEUE_WORKERS", "1"))

        @client.task(ChaosProbe, queue=queue)
        async def handle(job):
            print(
                f"START mode={mode} pid={os.getpid()} job_id={job.id} marker={job.args.marker}",
                flush=True,
            )
            await asyncio.sleep(0.02)
            print(
                f"COMPLETE mode={mode} pid={os.getpid()} job_id={job.id} marker={job.args.marker}",
                flush=True,
            )
            return None

        await client.start(
            [(queue, worker_count)],
            leader_election_interval_ms=100,
            heartbeat_interval_ms=50,
            promote_interval_ms=50,
            heartbeat_rescue_interval_ms=100,
            heartbeat_staleness_ms=_staleness_ms(250),
        )
        print(f"READY mode={mode} pid={os.getpid()}", flush=True)
        await asyncio.Event().wait()
        return

    if mode == "worker_simple_chaos_job":
        sleep_ms = int(os.environ.get("MIXED_SIMPLE_SLEEP_MS", "250"))
        deadline_duration_ms = int(
            os.environ.get("MIXED_DEADLINE_DURATION_MS", "0")
        )
        leader_election_interval_ms = int(
            os.environ.get("MIXED_LEADER_ELECTION_INTERVAL_MS", "60000")
        )
        # Optional: register as queue_storage-capable so the rolling
        # transition rehearsal's mixed_transition gate (which counts
        # canonical-only runtimes) is satisfied. Tests that don't need
        # this leave MIXED_QS_SCHEMA unset and the worker stays
        # canonical-only.
        qs_schema = os.environ.get("MIXED_QS_SCHEMA") or None
        transition_role = os.environ.get("MIXED_TRANSITION_ROLE") or None

        @client.task(SimpleChaosJob, queue=queue)
        async def handle(job):
            print(
                f"START mode={mode} pid={os.getpid()} job_id={job.id} seq={job.args.seq}",
                flush=True,
            )
            await asyncio.sleep(sleep_ms / 1000)
            print(
                f"COMPLETE mode={mode} pid={os.getpid()} job_id={job.id} seq={job.args.seq}",
                flush=True,
            )
            return None

        start_kwargs = dict(
            leader_election_interval_ms=leader_election_interval_ms,
            heartbeat_interval_ms=50,
            promote_interval_ms=50,
        )
        if qs_schema:
            start_kwargs["queue_storage_schema"] = qs_schema
        if transition_role:
            start_kwargs["storage_transition_role"] = transition_role
        queue_rotate_interval_ms = os.environ.get("MIXED_QUEUE_ROTATE_INTERVAL_MS")
        if queue_rotate_interval_ms:
            start_kwargs["queue_storage_queue_rotate_interval_ms"] = int(
                queue_rotate_interval_ms
            )
        claim_rotate_interval_ms = os.environ.get("MIXED_CLAIM_ROTATE_INTERVAL_MS")
        if claim_rotate_interval_ms:
            start_kwargs["queue_storage_claim_rotate_interval_ms"] = int(
                claim_rotate_interval_ms
            )
        # "0" keeps this runtime out of maintenance leader election, so a
        # rehearsal can run released claimers beside one chosen leader.
        if os.environ.get("MIXED_MAINTENANCE_LEADER") == "0":
            start_kwargs["maintenance_leader"] = False
        # An explicit staleness is used as given, unscaled. A rehearsal sets a
        # very long one on a released leader that must not rescue anything.
        heartbeat_staleness_ms = os.environ.get("MIXED_HEARTBEAT_STALENESS_MS")
        queue_config = {"name": queue, "max_workers": 1}
        if deadline_duration_ms:
            queue_config["deadline_duration_ms"] = deadline_duration_ms
        await client.start(
            [queue_config],
            heartbeat_rescue_interval_ms=100,
            heartbeat_staleness_ms=(
                int(heartbeat_staleness_ms)
                if heartbeat_staleness_ms
                else _staleness_ms(500)
            ),
            deadline_rescue_interval_ms=100,
            **start_kwargs,
        )
        print(
            f"READY mode={mode} pid={os.getpid()} sleep_ms={sleep_ms} "
            f"deadline_duration_ms={deadline_duration_ms} "
            f"leader_election_interval_ms={leader_election_interval_ms}",
            flush=True,
        )
        await asyncio.Event().wait()
        return

    if mode == "insert_chaos_probe_batch":
        prefix = os.environ["MIXED_PREFIX"]
        count = int(os.environ["MIXED_COUNT"])
        for idx in range(count):
            await client.insert(ChaosProbe(marker=f"{prefix}-{idx}"), queue=queue)
        print(f"INSERTED mode={mode} prefix={prefix} count={count}", flush=True)
        return

    if mode == "admin_read_and_retry":
        # Reads rows a newer runtime wrote, then retries some of them, so a
        # released admin surface is exercised against columns and error
        # entries it predates.
        read_ids = [int(i) for i in os.environ.get("MIXED_READ_IDS", "").split(",") if i]
        retry_ids = [int(i) for i in os.environ.get("MIXED_RETRY_IDS", "").split(",") if i]
        for job_id in read_ids:
            job = await client.get_job(job_id)
            await client.dump_job(job_id)
            print(
                f"READ mode={mode} job_id={job.id} state={job.state} errors={len(job.errors or [])}",
                flush=True,
            )
        listed = await client.list_jobs(queue=queue, limit=1000)
        print(f"LISTED mode={mode} count={len(listed)}", flush=True)
        for job_id in retry_ids:
            retried = await client.retry(job_id)
            assert retried is not None, f"retry({job_id}) returned None"
            print(f"RETRIED mode={mode} job_id={job_id}", flush=True)
        return

    raise SystemExit(f"unknown MIXED_MODE={mode}")


if __name__ == "__main__":
    # PyO3/tokio teardown can segfault while Python unloads modules. These
    # helpers run in single-purpose subprocesses, so skip finalizers after a
    # clean run or an external stop signal.
    run_async_main_without_finalizers(main)
