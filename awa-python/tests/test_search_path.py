"""Inserts return what they stored whatever the session's search_path is.

A role named `awa` has the `awa` schema on its default path, and PostgreSQL
then calls the state type `job_state`. awa/tests/search_path_test.rs covers
the Rust client; the Python client has insert SQL of its own.
"""

import os

import pytest

import awa
from storage_reset import reset_sync

DATABASE_URL = os.environ.get(
    "DATABASE_URL", "postgres://postgres:test@localhost:15432/awa_test"
)


@pytest.fixture
def client():
    separator = "&" if "?" in DATABASE_URL else "?"
    c = awa.Client(f"{DATABASE_URL}{separator}options=-csearch_path%3Dawa")
    try:
        c.migrate()
        reset_sync(c)
        with c.transaction() as tx:
            tx.execute("DELETE FROM awa.jobs WHERE queue = 'search_path'")
        yield c
    finally:
        c.close()


def test_inserts_return_the_jobs_they_store(client):
    opts = {"kind": "search_path_job", "queue": "search_path"}
    returned = [client.insert({"n": 0}, **opts)]
    returned += client.insert_many_copy([{"n": 1}, {"n": 2}], **opts)
    with client.transaction() as tx:
        returned.append(tx.insert({"n": 3}, **opts))
        returned += tx.insert_many([{"n": 4}, {"n": 5}], **opts)
        path = tx.fetch_one("SELECT current_setting('search_path') AS path")
        stored = tx.fetch_all("SELECT id FROM awa.jobs WHERE queue = 'search_path'")

    assert path["path"] == "awa"
    assert all(job.state == awa.JobState.Available for job in returned)
    assert {job.id for job in returned} == {row["id"] for row in stored}
    assert len(stored) == 6
