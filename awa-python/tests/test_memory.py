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


def run_program(program: str, *args: str) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        [sys.executable, "-c", program, *args],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stderr
    return result


def memory_after_inserts(release: str) -> float:
    return float(run_program(PROGRAM, release).stdout.split()[-1])


def test_large_inserts_return_freed_memory():
    kept, released = memory_after_inserts("off"), memory_after_inserts("on")
    assert released < kept / 2, f"{released:.0f} MiB held, {kept:.0f} without releasing"


def test_slow_pass_is_the_last_one():
    program = """
import os, sys, time
from datetime import timedelta
from dataclasses import dataclass

import awa
from awa import _memory


@dataclass
class MemoryProbe:
    n: int


passes = []


def slow():
    passes.append(1)
    return timedelta(milliseconds=int(sys.argv[1]))


_memory.release_freed_memory = slow
client = awa.Client(os.environ["DATABASE_URL"])
client.migrate()
for _ in range(2):
    with client.transaction() as tx:
        tx.insert_many([MemoryProbe(n) for n in range(600)], queue="memory_probe")
        tx.rollback()
    time.sleep(2)
print(len(passes))
"""
    for milliseconds, expected in ("1", 2), ("101", 1):
        result = run_program(program, milliseconds)
        assert int(result.stdout) == expected


@pytest.mark.filterwarnings("ignore::DeprecationWarning")
@pytest.mark.parametrize("during_pass", ["", "during_pass"])
def test_child_forked_after_a_large_insert_exits(during_pass):
    program = """
import os, sys, threading, time
from datetime import timedelta
from dataclasses import dataclass

import awa
from awa import _memory


@dataclass
class MemoryProbe:
    n: int


started = threading.Event()


def slow():
    started.set()
    time.sleep(1)
    return timedelta(0)


_memory.release_freed_memory = slow
client = awa.Client(os.environ["DATABASE_URL"])
client.migrate()
with client.transaction() as tx:
    tx.insert_many([MemoryProbe(n) for n in range(600)], queue="memory_probe")
    tx.rollback()
if sys.argv[1]:
    assert started.wait(10)
child = os.fork()
if child == 0:
    sys.exit(0)
deadline = time.monotonic() + 15
while time.monotonic() < deadline:
    if os.waitpid(child, os.WNOHANG)[0]:
        print("child exited")
        break
    time.sleep(0.05)
else:
    os.kill(child, 9)
    os.waitpid(child, 0)
    print("child hung")
"""
    assert run_program(program, during_pass).stdout.strip() == "child exited"
