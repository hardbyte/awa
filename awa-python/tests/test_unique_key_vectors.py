"""Python computes the unique keys that every awa client must (ADR-002).

The vectors are the ones that awa-model/tests/unique_key_vectors_test.rs
checks. Python arguments reach the hash two ways, on insert and on cancel by
key, so both are held to them.
"""

import json
import os
from pathlib import Path

import pytest

import awa
from storage_reset import reset_sync

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgres://postgres:test@localhost:15432/awa_test"
)
FIXTURES = Path(__file__).parents[2] / "awa-model" / "tests" / "fixtures"


def read_integer(text):
    """An integer that JSON text can hold and `insert` refuses is a float."""
    value = int(text)
    return value if -(2**63) <= value < 2**64 else float(text)


VECTORS = [
    json.loads(line) | {"file": name}
    for name in ("unique_key_vectors", "unique_key_edge_cases")
    for line in (FIXTURES / f"{name}.jsonl").read_text("utf-8").split("\n")
    if line
]
for vector in VECTORS:
    vector["args"] = json.loads(vector["args"], parse_int=read_integer)
    by_queue = vector["queue"] is not None
    vector["in_queue"] = vector["queue"] if by_queue else "vectors"


@pytest.fixture
def client():
    c = awa.Client(DATABASE_URL)
    try:
        c.migrate()
        reset_sync(c)
        yield c
    finally:
        c.close()


def test_insert_computes_the_shared_keys(client):
    checked = 0
    for vector in VECTORS:
        args = vector["args"]
        if not isinstance(args, dict):
            if vector["by_args"]:
                continue  # `insert` takes only objects
            args = {}
        unique_opts = {
            "by_queue": vector["queue"] is not None,
            "by_args": vector["by_args"],
        }
        if vector["bucket"] is not None:
            unique_opts["by_period"] = vector["bucket"]
        tx = client.transaction()
        job = tx.insert(
            args,
            kind=vector["kind"],
            queue=vector["in_queue"],
            unique_opts=unique_opts,
        )
        row = tx.fetch_one(
            "SELECT encode(unique_key, 'hex') AS key FROM awa.jobs WHERE id = $1",
            job.id,
        )
        tx.rollback()
        assert row["key"] == vector["key"], vector
        checked += 1
    assert checked > 100


def test_cancel_by_unique_key_computes_the_shared_keys(client):
    for vector in VECTORS:
        if vector["by_args"] and vector["args"] is None:
            continue  # `args=None` leaves the arguments out of the key
        tx = client.transaction()
        inserted = tx.fetch_one(
            """
            SELECT id FROM awa.insert_job_compat(
                $1, $2, p_unique_key => decode($3, 'hex'), p_unique_states => B'11111000')
            """,
            vector["kind"],
            vector["in_queue"],
            vector["key"],
        )
        tx.commit()
        cancelled = client.cancel_by_unique_key(
            vector["kind"],
            queue=vector["queue"],
            args=vector["args"] if vector["by_args"] else None,
            period_bucket=vector["bucket"],
        )
        assert cancelled is not None, vector
        assert cancelled.id == inserted["id"], vector
