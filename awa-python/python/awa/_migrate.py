"""Run migrations and log what they did."""

from __future__ import annotations

import logging
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager

from ._awa import migrate as _migrate

_log = logging.getLogger("awa.migrations")


@contextmanager
def log_migration() -> Iterator[Callable[[tuple[int, int]], None]]:
    """Log the start of a migration, and its result given to the callable."""
    _log.info("running awa migrations")
    started = time.monotonic()

    def done(versions: tuple[int, int]) -> None:
        before, after = versions
        elapsed = time.monotonic() - started
        if before == after:
            _log.info("awa schema is at version %d; nothing to migrate", after)
        else:
            _log.info(
                "migrated the awa schema from version %d to %d in %.1f s",
                before,
                after,
                elapsed,
            )

    yield done


async def migrate(database_url: str) -> None:
    """Run database migrations.

    Logs the schema versions and the time taken to the ``awa.migrations``
    logger at ``INFO``.
    """
    with log_migration() as done:
        done(await _migrate(database_url))
