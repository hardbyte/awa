"""Large inserts give the memory they free back to the operating system."""

import subprocess
import sys
import textwrap

import pytest

from awa import _memory

pytestmark = pytest.mark.skipif(
    _memory._malloc_trim is None, reason="only glibc keeps freed memory per thread"
)

# Several large batches at once, so that many threads' pools fill.
PROGRAM = textwrap.dedent(
    """
    import asyncio, os, re, sys
    from dataclasses import dataclass

    import awa
    from awa import _memory


    @dataclass
    class MemoryProbe:
        text: str


    def anonymous_mib():
        status = open("/proc/self/status").read()
        return int(re.search(r"RssAnon:\\s+(\\d+)", status)[1]) / 1024


    async def main():
        client = awa.AsyncClient(os.environ["DATABASE_URL"])
        await client.migrate()
        jobs = [MemoryProbe("x" * 100) for _ in range(6_500)]

        async def insert():
            async with await client.transaction() as tx:
                await tx.insert_many(jobs, queue="memory_probe")
                await tx.rollback()

        if sys.argv[1] == "off":
            _memory._malloc_trim = None
        for _ in range(4):
            await asyncio.gather(*(insert() for _ in range(4)))
        await asyncio.sleep(3)
        print(anonymous_mib())
        await client.close()


    asyncio.run(main())
    """
)


def memory_after_inserts(release: str) -> float:
    result = subprocess.run(
        [sys.executable, "-c", PROGRAM, release],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stderr
    return float(result.stdout.split()[-1])


def test_large_inserts_return_freed_memory():
    kept, released = memory_after_inserts("off"), memory_after_inserts("on")
    assert released < kept / 2, f"{released:.0f} MiB held, {kept:.0f} without releasing"
